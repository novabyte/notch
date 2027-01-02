// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// paddedCount is a counter on a cache line of its own.
type paddedCount struct {
	atomic.Uint64
	_ [cacheLine - 8]byte
}

// countScrape counts a scrape that started at start. The caller holds
// the collect slot.
func (r *Registry) countScrape(start int64) {
	r.scrapeNanos.Add(uint64(max(r.now()-start, 0)))
	r.scrapes.Add(1)
}

// readStats fills st with the counts the self metrics show. See
// link.ReadStats.
func (r *Registry) readStats(st *link.Stats) {
	if !r.timeScrapes.Load() {
		r.timeScrapes.Store(true)
	}
	st.Scrapes = r.scrapes.Load()
	st.ScrapeTime = time.Duration(r.scrapeNanos.Load())
	st.ScrapesRejected = r.scrapesRejected.Load()
	st.CallbackPanics = r.callbackPanics.Load()
	st.InvalidSamples = r.invalidSamples.Load()
	st.Families = st.Families[:0]
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.sorted {
		if !f.vec() {
			continue
		}
		var overflows uint64
		if f.overflows != nil {
			overflows = f.overflows.Load()
		}
		fs := link.FamilyStats{
			Name:      f.name,
			Series:    f.live.Load(),
			Capped:    f.maxSeries > 0 || overflows > 0,
			Overflows: overflows,
			Idle:      f.idle > 0,
			Expired:   f.expired.Load(),
		}
		st.Families = append(st.Families, fs)
	}
}
