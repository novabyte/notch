// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"math"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// temporalityDelta is AGGREGATION_TEMPORALITY_DELTA.
const temporalityDelta = 1

// deltas holds the state of delta temporality: the values of each series
// that the last successful export sent, from which the next deltas count.
type deltas struct {
	// async is set if the asynchronous counters, counter funcs and the
	// collectors' counters, are deltas too.
	async bool
	// stage is set while an export encodes its request. staged holds the
	// series it found, and at its time. exports numbers the exports that
	// staged values.
	stage   bool
	staged  []*deltaSeries
	at      uint64
	exports uint64
	// Exemplars are sent once: an encoding sends those recorded from
	// exLast, when the last successful export began on the registry's
	// clock, until exNow, when it began itself, which it reads before the
	// series. One recorded at exNow, as on a clock that moves on only every
	// few milliseconds, waits for the next. exAt is exNow of the export in
	// flight, which commit makes exLast.
	exLast, exNow, exAt time.Duration
}

// deltaSeries is the state of one series whose values are deltas, the
// delta of its seriesState.
type deltaSeries struct {
	// ref returns the series the values belong to while it's in memory
	// (see link.Weak), and created is its link.Series.Created, which a
	// native histogram's reset changes. seen is when, on the registry's
	// clock, an encoding that found that series under the state's key
	// began (see same).
	ref     func() any
	created time.Duration
	seen    time.Duration
	// staged is the number of the export that staged next, or 0 once a
	// reset cleared them.
	staged uint64
	// last holds the values of the last successful export, and next the
	// values of the export in flight, committed if it succeeds.
	last, next deltaValues
	// native holds the native buckets of a histogram that has them, apart
	// so the state of other series doesn't grow.
	native *deltaNative
}

// deltaNative holds the native buckets of a histogram's last and next
// values.
type deltaNative struct {
	last, next nativeValues
}

type deltaValues struct {
	// time is when an export was encoded, or the start of the series if
	// none succeeded yet: the start of the next delta. In next, it's
	// unused.
	time   uint64
	uint   uint64
	float  float64
	counts []uint64
	sum    float64
}

func newDeltas(async bool) *deltas {
	return &deltas{async: async, exLast: math.MinInt64}
}

// family reports whether the points of the family f are deltas: with
// Delta those of every sum and histogram, and with LowMemory all but the
// asynchronous counters'. With cumulative temporality, d is nil.
func (d *deltas) family(f *link.Family) bool {
	switch {
	case d == nil:
		return false
	case f.Kind == link.Counter || f.Kind == link.FloatCounter:
		return d.async || (!f.Func && !f.Collector)
	}
	return f.Kind == link.Histogram
}

// begin starts an encoding at now, elapsed on the registry's clock. stage
// is set for an export's.
func (d *deltas) begin(now uint64, elapsed time.Duration, stage bool) {
	d.stage = stage
	d.exNow = elapsed
	if stage {
		d.discard()
		d.at = now
		d.exAt = elapsed
		d.exports++
	}
}

// exemplar reports whether an exemplar recorded at t, on the registry's
// clock, goes in the encoding: if it was recorded since the last
// successful export began, and before this encoding did.
func (d *deltas) exemplar(t time.Duration) bool {
	return t >= d.exLast && t < d.exNow
}

// end ends an encoding.
func (d *deltas) end() {
	d.stage = false
}

// commit makes the values of the export in flight the base of the next
// deltas, once it succeeded.
func (d *deltas) commit() {
	for _, ds := range d.staged {
		// Another encoding may have found a new series under the key.
		if ds.staged != d.exports {
			continue
		}
		ds.last.time = d.at
		ds.last.uint, ds.last.float, ds.last.sum = ds.next.uint, ds.next.float, ds.next.sum
		copy(ds.last.counts, ds.next.counts)
		if n := ds.native; n != nil {
			n.last.set(&n.next)
		}
	}
	d.exLast = d.exAt
	d.discard()
}

// discard forgets the values of the export in flight, once it failed.
func (d *deltas) discard() {
	clear(d.staged)
	d.staged = d.staged[:0]
}

// delta replaces the cumulative values of s, a series of the family f
// whose state is st, by their changes since the last successful export,
// and returns the start time of the changes. A value lower than the one
// last sent is a reset of its source: it's sent as it is, as if counted
// from the last export. The first export of a series, or of a series
// created again under the same labels, counts from start, its start time,
// or 0 if that's unknown.
func (d *deltas) delta(st *seriesState, f *link.Family, s *link.Series, start uint64) uint64 {
	ds := st.delta
	if ds == nil {
		ds = new(deltaSeries)
		st.delta = ds
	}
	hist := f.Kind == link.Histogram
	// Another series under the key is created only once that one is gone,
	// so one created before an encoding that found that one began is that
	// one, whatever the clock's resolution. Only a series created since
	// needs the weak pointer (see same).
	if ds.ref == nil || ds.created != s.Created || (s.Created >= ds.seen && !ds.same(s, d.exNow)) || (hist && len(ds.last.counts) != len(s.Counts)) {
		ds.reset(s, hist, start, d.exNow)
	}
	if hist && f.Native && ds.native == nil {
		ds.native = &deltaNative{last: nativeValues{schema: s.Schema}}
	}
	if d.stage {
		ds.staged = d.exports
		ds.next.uint, ds.next.float, ds.next.sum = s.Uint, s.Float, s.Sum
		// A NaN is sent, but the next delta counts from the last number.
		if math.IsNaN(s.Float) {
			ds.next.float = ds.last.float
		}
		if math.IsNaN(s.Sum) {
			ds.next.sum = ds.last.sum
		}
		copy(ds.next.counts, s.Counts)
		if f.Native {
			ds.native.next.set(&nativeValues{count: s.Count, zero: s.ZeroCount, schema: s.Schema, pos: s.Positive, neg: s.Negative})
		}
		d.staged = append(d.staged, ds)
	}

	last := &ds.last
	switch {
	case f.Kind == link.Counter:
		if s.Uint >= last.uint {
			s.Uint -= last.uint
		}
	case f.Kind == link.FloatCounter:
		if s.Float >= last.float {
			s.Float -= last.float
		}
	case f.Native:
		if ds.native.last.subtract(s) {
			s.Sum -= last.sum
		}
	case f.Kind == link.Histogram:
		for i, n := range s.Counts {
			if n < last.counts[i] {
				return last.time
			}
		}
		// The count is the sum of the counts, so the last one is the sum
		// of the last counts.
		var count uint64
		for i := range s.Counts {
			s.Counts[i] -= last.counts[i]
			count += last.counts[i]
		}
		s.Count -= count
		s.Sum -= last.sum
	}
	return last.time
}

// same reports whether s, created at the time the values' series was, is
// that series, for an encoding that began at now on the registry's clock,
// and if so, records that an encoding found it then.
func (ds *deltaSeries) same(s *link.Series, now time.Duration) bool {
	if ds.ref() != s.Ref {
		return false
	}
	ds.seen = now
	return true
}

// reset starts the state of a series from zero at start, for an encoding
// that began at now on the registry's clock.
func (ds *deltaSeries) reset(s *link.Series, hist bool, start uint64, now time.Duration) {
	n := 0
	if hist {
		n = len(s.Counts)
	}
	if cap(ds.last.counts) < n {
		ds.last.counts = make([]uint64, n)
		ds.next.counts = make([]uint64, n)
	}
	counts := ds.last.counts[:n]
	clear(counts)
	ds.last = deltaValues{time: start, counts: counts}
	if n := ds.native; n != nil {
		n.last = nativeValues{schema: s.Schema, pos: n.last.pos[:0], neg: n.last.neg[:0]}
	}
	ds.next.counts = ds.next.counts[:n]
	ds.ref = link.Weak(s.Ref)
	ds.created = s.Created
	ds.seen = now
	ds.staged = 0
}
