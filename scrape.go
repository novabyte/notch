// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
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
	return r.scrapeFamilies(ctx, true, nil, fn)
}

// scrapeFamilies is the scrape every format goes through: scrapeContext,
// which waits for its turn whatever ctx unless abandon is set. If want
// isn't nil, it calls fn only for the families whose names want accepts,
// sweeps only them, runs only the hooks that update them and no OnCollect
// function, and doesn't count as a scrape (see link.CollectNamed).
func (r *Registry) scrapeFamilies(ctx context.Context, abandon bool, want func(string) bool, fn func(f *family, list []*series)) bool {
	r.mustInit()
	if !abandon {
		r.scrapeSlot <- struct{}{}
	} else {
		// Done may allocate, so a scrape that doesn't wait doesn't call it.
		select {
		case r.scrapeSlot <- struct{}{}:
		default:
			select {
			case r.scrapeSlot <- struct{}{}:
			case <-ctx.Done():
				return false
			}
		}
	}
	defer func() { <-r.scrapeSlot }()
	if abandon && ctx.Err() != nil {
		return false
	}
	if want == nil && r.timeScrapes.Load() {
		defer r.countScrape(r.now())
	}

	r.mu.Lock()
	hooks := r.hooks
	r.mu.Unlock()
	for _, h := range hooks {
		switch {
		case want == nil:
			h.run(ctx)
		case h.update != nil && slices.ContainsFunc(h.families, want):
			h.update()
		}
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
	now := r.now()
	for _, f := range r.fams {
		if want != nil && !want(f.name) {
			continue
		}
		if f.idle > 0 {
			f.sweep(now)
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
		if len(list) > 0 {
			fn(f, list)
		}
	}
	return true
}

// collect scrapes the registry for another format. See link.Collect.
func (r *Registry) collect(ctx context.Context, v link.Visitor, lf *link.Family, ls *link.Series) {
	r.scrapeFamilies(ctx, false, nil, func(f *family, list []*series) {
		f.fill(lf)
		v.Family(lf)
		for _, s := range list {
			f.fillSeries(ls, s)
			v.Series(ls)
		}
	})
}

// collectNamed reads the families whose names want accepts. See
// link.CollectNamed.
func (r *Registry) collectNamed(want func(string) bool, v link.Visitor, lf *link.Family, ls *link.Series) {
	r.scrapeFamilies(context.Background(), false, want, func(f *family, list []*series) {
		f.fill(lf)
		v.Family(lf)
		for _, s := range list {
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
	lf.Help = f.help
	lf.Unit = f.unit
	lf.LabelNames = f.labelNames
	lf.Bounds = f.bounds
	lf.Func = f.kind == kindCounterFunc || f.kind == kindGaugeFunc
	lf.Collector = f.collector
	lf.NoStart = f.noStart
	lf.Native = f.hasNative
}

func (f *family) fillSeries(ls *link.Series, s *series) {
	ls.LabelValues = s.values
	ls.Ref = s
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
		ls.Float = s.extra.more.fn()
	case kindHistogram:
		// A reset changes the counts and the created time of a histogram
		// with native buckets, so readNative reads them together.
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
