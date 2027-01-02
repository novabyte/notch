// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/novabyte/notch/internal/link"
)

type namedScalarScratch struct {
	fams []*family
	work []*series
	vals []float64
}

var namedScalarPool = sync.Pool{
	New: func() any { return new(namedScalarScratch) },
}

func acquireSlot(ctx context.Context, slot chan struct{}) bool {
	// Done may allocate, so a scrape that doesn't wait doesn't call it.
	select {
	case slot <- struct{}{}:
		return true
	default:
		select {
		case slot <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	}
}

func (r *Registry) runOnCollect(ctx context.Context, fn func(context.Context)) {
	defer func() {
		if rec := recover(); rec != nil {
			r.reportCallbackPanic("", rec)
		}
	}()
	fn(ctx)
}

func (r *Registry) evalScalarFunc(ctx context.Context, f *family, s *series) (v float64, ok bool) {
	m := s.extra.more
	p := m.fn.Load()
	if p == nil {
		return 0, false
	}
	if !acquireSlot(ctx, m.evalSlot) {
		return 0, false
	}
	defer func() {
		<-m.evalSlot
	}()
	p = m.fn.Load()
	if p == nil {
		return 0, false
	}
	defer func() {
		if rec := recover(); rec != nil {
			r.reportCallbackPanic(f.name, rec)
			ok = false
		}
	}()
	v = (*p)(ctx)
	if f.kind == kindCounterFunc && (v < 0 || math.IsNaN(v)) {
		r.invalidSamples.Add(1)
		return 0, false
	}
	return v, true
}

func scrapeStopped(ctx context.Context, stop func() bool) bool {
	return ctx.Err() != nil || (stop != nil && stop())
}

// scrapeFamilies is the scrape every format goes through. An export can
// also stop once the scrape is underway (see link.CollectUntil). If want
// isn't nil, it calls fn only for the families whose names want accepts,
// sweeps only them, runs only the hooks that update them and no OnCollect
// function, and doesn't count as a scrape (see link.CollectNamed).
func (r *Registry) scrapeFamilies(ctx context.Context, stop func() bool, want func(string) bool, fn func(f *family, list []*series)) (completed bool) {
	r.mustInit()
	if r.discard {
		return !scrapeStopped(ctx, stop)
	}
	if want != nil {
		return r.scrapeNamed(ctx, stop, want, fn)
	}
	if !acquireSlot(ctx, r.collectSlot) {
		return false
	}
	defer func() { <-r.collectSlot }()
	if scrapeStopped(ctx, stop) {
		return false
	}
	var start int64
	if r.timeScrapes.Load() {
		start = r.now()
		defer func() {
			if completed {
				r.countScrape(start)
			}
		}()
	}
	r.mu.Lock()
	hooks := r.hooks
	r.mu.Unlock()
	for _, h := range hooks {
		if scrapeStopped(ctx, stop) {
			return false
		}
		if h.collect != nil {
			r.runOnCollect(ctx, h.collect)
		}
	}
	if scrapeStopped(ctx, stop) {
		return false
	}

	// Run collector updates and vec funcs before taking scrapeSlot so slow
	// callbacks never block unrelated link.CollectNamed reads.
	r.mu.Lock()
	hooks = r.hooks
	r.mu.Unlock()
	for _, h := range hooks {
		if scrapeStopped(ctx, stop) {
			return false
		}
		if h.collect != nil {
			continue
		}
		if h.updateCtx != nil {
			h.updateCtx(ctx)
		} else if h.update != nil {
			h.update()
		}
		if scrapeStopped(ctx, stop) {
			return false
		}
	}

	r.mu.Lock()
	r.fams = append(r.fams[:0], r.sorted...)
	r.mu.Unlock()

	if !acquireSlot(ctx, r.scrapeSlot) {
		return false
	}
	holdingScrape := true
	defer func() {
		if holdingScrape {
			<-r.scrapeSlot
		}
	}()
	if scrapeStopped(ctx, stop) {
		return false
	}
	r.resyncWall()

	// Each full-scrape family reuses r.shown from the start, so a shorter
	// list leaves the series of a longer one after it. The clear is deferred
	// so a panicking fn doesn't leave them either.
	shown := 0 // the longest list of shown series
	r.maxLabelBuf = 0
	defer func() {
		clear(r.fams)
		clear(r.shown[:shown])
		if cap(r.shown) > largeSeriesList && shown <= cap(r.shown)/8 {
			r.shown = nil
		}
		if cap(r.scalarVals) > largeSeriesList && shown <= cap(r.scalarVals)/8 {
			r.scalarVals = nil
		}
		if cap(r.labelBuf) > 64<<10 && r.maxLabelBuf <= cap(r.labelBuf)/8 {
			r.labelBuf = nil
		}
	}()
	for _, f := range r.fams {
		if scrapeStopped(ctx, stop) {
			return false
		}
		if f.idle > 0 {
			f.sweep()
		}
		// mayHide is set before a hidden series is added, so loading it
		// after listing the series sees it for every hidden one. A hidden
		// series keeps flagHidden until it's shown or deleted.
		list := f.list()
		if f.mayHide.Load() {
			r.shown = r.shown[:0]
			for _, s := range list {
				if !s.is(flagHidden) {
					r.shown = append(r.shown, s)
				}
			}
			list = r.shown
			shown = max(shown, len(list))
		}
		if (f.kind == kindCounterFunc || f.kind == kindGaugeFunc) && len(list) > 0 {
			// Scalar CounterFunc/GaugeFunc series carry extra.more; VecFunc
			// series already have their values in series.bits. Release
			// scrapeSlot while evaluating user callbacks so a slow func
			// never starves unrelated link.CollectNamed reads.
			hasScalar := false
			for _, s := range list {
				if s.extra != nil && s.extra.more != nil {
					hasScalar = true
					break
				}
			}
			if hasScalar {
				r.shown = append(r.shown[:0], list...)
				shown = max(shown, len(r.shown))
				r.scalarVals = r.scalarVals[:0]
				<-r.scrapeSlot
				holdingScrape = false
				n := 0
				for _, s := range r.shown {
					if scrapeStopped(ctx, stop) {
						return false
					}
					var val float64
					if s.extra != nil && s.extra.more != nil {
						var ok bool
						val, ok = r.evalScalarFunc(ctx, f, s)
						if !ok {
							continue
						}
					}
					r.shown[n] = s
					r.scalarVals = append(r.scalarVals, val)
					n++
					if scrapeStopped(ctx, stop) {
						return false
					}
				}
				if !acquireSlot(ctx, r.scrapeSlot) {
					return false
				}
				holdingScrape = true
				if scrapeStopped(ctx, stop) {
					return false
				}
				// Commit scalar results under scrapeSlot so concurrent
				// collections cannot clobber each other's s.bits.
				for i := range n {
					if s := r.shown[i]; s.extra != nil && s.extra.more != nil {
						s.bits.Store(math.Float64bits(r.scalarVals[i]))
					}
				}
				list = r.shown[:n]
			}
		}
		if len(list) > 0 {
			fn(f, list)
			if scrapeStopped(ctx, stop) {
				return false
			}
		}
	}
	return !scrapeStopped(ctx, stop)
}

func (r *Registry) scrapeNamed(ctx context.Context, stop func() bool, want func(string) bool, fn func(f *family, list []*series)) bool {
	r.mu.Lock()
	hooks := r.hooks
	r.mu.Unlock()
	for _, h := range hooks {
		if scrapeStopped(ctx, stop) {
			return false
		}
		if h.collect != nil || !slices.ContainsFunc(h.families, want) {
			continue
		}
		if h.updateCtx != nil {
			h.updateCtx(ctx)
		} else if h.update != nil {
			h.update()
		}
		if scrapeStopped(ctx, stop) {
			return false
		}
	}

	if !acquireSlot(ctx, r.scrapeSlot) {
		return false
	}
	holdingScrape := true
	defer func() {
		if holdingScrape {
			<-r.scrapeSlot
		}
	}()
	if scrapeStopped(ctx, stop) {
		return false
	}
	r.resyncWall()

	r.namedFams = r.namedFams[:0]
	r.mu.Lock()
	for _, f := range r.sorted {
		if want(f.name) {
			r.namedFams = append(r.namedFams, f)
		}
	}
	r.mu.Unlock()
	fams := r.namedFams
	var sc *namedScalarScratch
	namedShownPeak := 0
	defer func() {
		if holdingScrape {
			clear(r.namedFams)
			clear(r.namedShown[:namedShownPeak])
			if cap(r.namedShown) > largeSeriesList && namedShownPeak <= cap(r.namedShown)/8 {
				r.namedShown = nil
			}
		}
		if sc != nil {
			clear(sc.fams)
			clear(sc.work)
			if cap(sc.fams) > largeSeriesList {
				sc.fams = nil
			} else {
				sc.fams = sc.fams[:0]
			}
			if cap(sc.work) > largeSeriesList {
				sc.work = nil
			} else {
				sc.work = sc.work[:0]
			}
			if cap(sc.vals) > largeSeriesList {
				sc.vals = nil
			} else {
				sc.vals = sc.vals[:0]
			}
			namedScalarPool.Put(sc)
		}
	}()
	for i := 0; i < len(fams); i++ {
		f := fams[i]
		if scrapeStopped(ctx, stop) {
			return false
		}
		if f.idle > 0 {
			f.sweep()
		}
		list := f.list()
		if f.mayHide.Load() {
			r.namedShown = r.namedShown[:0]
			for _, s := range list {
				if !s.is(flagHidden) {
					r.namedShown = append(r.namedShown, s)
				}
			}
			list = r.namedShown
			namedShownPeak = max(namedShownPeak, len(list))
		}
		if (f.kind == kindCounterFunc || f.kind == kindGaugeFunc) && len(list) > 0 {
			hasScalar := false
			for _, s := range list {
				if s.extra != nil && s.extra.more != nil {
					hasScalar = true
					break
				}
			}
			if hasScalar {
				if sc == nil {
					sc = namedScalarPool.Get().(*namedScalarScratch)
					sc.fams = append(sc.fams[:0], fams...)
					fams = sc.fams
				}
				sc.work = append(sc.work[:0], list...)
				sc.vals = sc.vals[:0]
				// Clean shared namedShown before releasing scrapeSlot so
				// another named collection can safely resize or nil it.
				if namedShownPeak > 0 {
					clear(r.namedShown[:namedShownPeak])
					namedShownPeak = 0
				}
				<-r.scrapeSlot
				holdingScrape = false
				n := 0
				for _, s := range sc.work {
					if scrapeStopped(ctx, stop) {
						return false
					}
					var val float64
					if s.extra != nil && s.extra.more != nil {
						var ok bool
						val, ok = r.evalScalarFunc(ctx, f, s)
						if !ok {
							continue
						}
					}
					sc.work[n] = s
					sc.vals = append(sc.vals, val)
					n++
					if scrapeStopped(ctx, stop) {
						return false
					}
				}
				if !acquireSlot(ctx, r.scrapeSlot) {
					return false
				}
				holdingScrape = true
				if scrapeStopped(ctx, stop) {
					return false
				}
				for j := range n {
					if s := sc.work[j]; s.extra != nil && s.extra.more != nil {
						s.bits.Store(math.Float64bits(sc.vals[j]))
					}
				}
				list = sc.work[:n]
			}
		}
		if len(list) > 0 {
			fn(f, list)
			if scrapeStopped(ctx, stop) {
				return false
			}
		}
	}
	return !scrapeStopped(ctx, stop)
}

// collect visits the series selected by link.CollectUntil or link.CollectNamed.
func (r *Registry) collect(ctx context.Context, stop func() bool, want func(string) bool, v link.Visitor, lf *link.Family, ls *link.Series) {
	r.scrapeFamilies(ctx, stop, want, func(f *family, list []*series) {
		f.fill(lf)
		v.Family(lf)
		for i, s := range list {
			if (stop != nil && stop()) || (i&1023 == 1023 && ctx.Err() != nil) {
				return
			}
			f.fillSeries(ls, s)
			v.Series(ls)
		}
	})
}

func (f *family) fill(lf *link.Family) {
	switch f.kind {
	case kindCounter:
		lf.Kind = link.Counter
	case kindFloatCounter, kindCounterFunc:
		lf.Kind = link.FloatCounter
	case kindGauge, kindGaugeFunc:
		lf.Kind = link.Gauge
	case kindIntGauge:
		lf.Kind = link.IntGauge
	case kindHistogram:
		lf.Kind = link.Histogram
	}
	lf.Name = f.name
	lf.Help = f.validHelp
	lf.Unit = f.unit
	lf.LabelNames = f.labelNames
	lf.Bounds = f.bounds
	lf.Func = f.kind == kindCounterFunc || f.kind == kindGaugeFunc
	lf.NoStart = f.noStart
	lf.Native = f.hasNative
}

func (f *family) fillSeries(ls *link.Series, s *series) {
	ls.LabelValues = s.values
	ls.HasNegative = false
	ls.Counts = ls.Counts[:0]
	ls.Positive = ls.Positive[:0]
	ls.Negative = ls.Negative[:0]
	ls.Exemplars = ls.Exemplars[:0]
	switch f.kind {
	case kindCounter:
		ls.Uint = s.counter().Value()
	case kindFloatCounter:
		ls.Float = s.floatCounter().Value()
	case kindGauge:
		ls.Float = s.gauge().Value()
	case kindIntGauge:
		ls.Int = s.intGauge().Value()
	case kindCounterFunc, kindGaugeFunc:
		ls.Float = math.Float64frombits(s.bits.Load())
	case kindHistogram:
		if f.hasNative {
			s.readNative(ls)
			break
		}
		ls.Counts = s.appendCounts(ls.Counts[:0])
		ls.Count = 0
		for _, n := range ls.Counts {
			ls.Count += n
		}
		ls.Sum = s.histSum()
		ls.HasNegative = s.is(flagHasNegative)
	}
	if !f.hasNative {
		ls.Created = time.Duration(s.created)
	}
	if f.exemplars {
		ls.Exemplars = f.appendExemplars(ls.Exemplars[:0], s)
	} else if len(ls.Exemplars) > 0 {
		ls.Exemplars = ls.Exemplars[:0]
	}
}
