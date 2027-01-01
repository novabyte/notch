// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// scrapeContext runs the OnCollect functions with ctx, then calls fn for
// every family with at least one series scrapes show, with those series
// sorted by labels. Families come sorted by name. It gives up if ctx is
// done before the scrape starts, while it waits for the scrapes before it,
// and reports whether it scraped. Scrapes are serialized, and fn must not
// scrape the registry; list is only valid during the call.
func (r *Registry) scrapeContext(ctx context.Context, fn func(f *family, list []*series)) bool {
	return r.scrapeFamilies(ctx, nil, nil, fn)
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
	p := s.extra.more.fn.Load()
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

// scrapeFamilies is the scrape every format goes through. An export can
// also stop once the scrape is underway (see link.CollectUntil). If want
// isn't nil, it calls fn only for the families whose names want accepts,
// sweeps only them, runs only the hooks that update them and no OnCollect
// function, and doesn't count as a scrape (see link.CollectNamed).
func (r *Registry) scrapeFamilies(ctx context.Context, stop func() bool, want func(string) bool, fn func(f *family, list []*series)) bool {
	r.mustInit()
	if r.discard {
		return ctx.Err() == nil
	}
	var start int64
	if want == nil {
		if !acquireSlot(ctx, r.collectSlot) {
			return false
		}
		defer func() { <-r.collectSlot }()
		if ctx.Err() != nil {
			return false
		}
		if r.timeScrapes.Load() {
			start = r.now()
			defer r.countScrape(start)
		}
		r.mu.Lock()
		hooks := r.hooks
		r.mu.Unlock()
		for _, h := range hooks {
			if stop != nil && stop() {
				return false
			}
			if h.collect != nil {
				r.runOnCollect(ctx, h.collect)
			}
		}
		if stop != nil && stop() {
			return false
		}
	}

	if want == nil {
		r.scrapeSlot <- struct{}{}
		defer func() { <-r.scrapeSlot }()
	} else {
		if !acquireSlot(ctx, r.scrapeSlot) {
			return false
		}
		defer func() { <-r.scrapeSlot }()
		if ctx.Err() != nil {
			return false
		}
	}
	r.resyncWall()

	r.mu.Lock()
	hooks := r.hooks
	r.mu.Unlock()
	var skipped []*family
	defer func() {
		for _, f := range skipped {
			f.skipScrape = false
		}
	}()
	for _, h := range hooks {
		if stop != nil && stop() {
			return false
		}
		if h.collect != nil {
			continue
		}
		if want != nil && !slices.ContainsFunc(h.families, want) {
			continue
		}
		if h.updateCtx != nil {
			if h.updateCtx(ctx) && h.fam != nil && !h.fam.skipScrape {
				h.fam.skipScrape = true
				skipped = append(skipped, h.fam)
			}
		} else if h.update != nil {
			h.update()
		}
	}

	if stop != nil && stop() {
		return false
	}
	r.mu.Lock()
	r.fams = append(r.fams[:0], r.sorted...)
	r.mu.Unlock()
	// Each family's list reuses r.shown from the start, so a shorter list
	// leaves the series of a longer one after it. The clear is deferred so
	// a panicking fn doesn't leave them either.
	shown := 0 // the longest list of shown series
	defer func() {
		clear(r.fams)
		clear(r.shown[:shown])
	}()
	for _, f := range r.fams {
		if stop != nil && stop() {
			return false
		}
		if want != nil && !want(f.name) {
			continue
		}
		if f.skipScrape {
			continue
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
			// series already have their values in series.bits.
			hasScalar := false
			for _, s := range list {
				if s.extra != nil && s.extra.more != nil {
					hasScalar = true
					break
				}
			}
			if hasScalar {
				r.shown = r.shown[:0]
				for _, s := range list {
					if stop != nil && stop() {
						return false
					}
					if s.extra != nil && s.extra.more != nil {
						v, ok := r.evalScalarFunc(ctx, f, s)
						if !ok {
							continue
						}
						s.bits.Store(math.Float64bits(v))
					}
					r.shown = append(r.shown, s)
				}
				list = r.shown
				shown = max(shown, len(list))
			}
		}
		if len(list) > 0 {
			fn(f, list)
		}
	}
	return true
}

// collect visits the series selected by link.CollectUntil or link.CollectNamed.
func (r *Registry) collect(ctx context.Context, stop func() bool, want func(string) bool, v link.Visitor, lf *link.Family, ls *link.Series) {
	r.scrapeFamilies(ctx, stop, want, func(f *family, list []*series) {
		f.fill(lf)
		v.Family(lf)
		for _, s := range list {
			if stop != nil && stop() {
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
