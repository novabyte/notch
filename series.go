// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"unsafe"
)

// cacheLine is the size padded cells are rounded up to. 128 bytes covers
// the 128-byte lines of Apple silicon and the adjacent-line prefetch of
// x86.
const cacheLine = 128

// cellWords is the number of words in a cache line.
const cellWords = cacheLine / 8

// series is the storage of one series of any kind. The exported metric
// types wrap it (type Counter struct{ s series }), so a series converts to
// its handle without an allocation (see counter). It takes 112 bytes, one of the
// allocator's size classes (TestSeriesSize checks it), so what only some
// series need is in extra.
type series struct {
	// bits holds a Counter's count, an IntGauge's value, or the float64
	// bits of a FloatCounter or Gauge, when the series isn't striped.
	bits atomic.Uint64
	// extra is set for the series of families with an idle timeout, which
	// touch tracks, of funcs, and of histograms with native buckets, where
	// it points into their nativeBuckets. It never changes.
	extra *seriesExtra
	// touched is set by updates and cleared by each idle sweep.
	touched atomic.Uint32
	// flags holds flagDetached, flagHidden, flagOverflow, flagLinked and
	// flagListed.
	flags atomic.Uint32

	// cells holds a striped Counter's or FloatCounter's stripes, each on
	// its own cache line (cellWords words), or a Histogram's stripes, each
	// fam.histStride words: a count per bucket (the last one is +Inf),
	// then the sum of observations as float64 bits.
	cells []atomic.Uint64

	fam    *family
	hash   uint64
	values []string // constant then variable label values, valid UTF-8
	labels string   // rendered label pairs: a="x",b="y"

	// created is when the series was created, as an offset from the
	// registry's immutable startUnixNano (capturing wallOffset at creation
	// so subsequent wall-clock steps do not shift existing cumulative
	// start times).
	created int64
}

// seriesExtra holds the fields of a series that most series don't need.
type seriesExtra struct {
	// lastActive is when an idle sweep last saw the series updated, as
	// returned by the registry's now.
	lastActive atomic.Int64
	// more is set for the series of funcs and of histograms with native
	// buckets, so the series of other families with an idle timeout don't
	// take more memory for it.
	more *extraMore
}

// extraMore holds the fields of the series of funcs and of histograms with
// native buckets.
type extraMore struct {
	fn       atomic.Pointer[func(context.Context) float64] // CounterFunc or GaugeFunc
	evalSlot chan struct{}                                 // serializes fn without blocking unrelated scrapes
	// nat is the nativeBuckets the series' seriesExtra and extraMore are
	// part of, in a histogram series with native buckets.
	nat *nativeBuckets
}

const (
	// flagDetached is set while an idle series is out of its family.
	flagDetached uint32 = 1 << iota
	// flagHidden is set while scrapes leave the series out: a collector's
	// series until the collector first updates it.
	flagHidden
	// flagOverflow marks the series that collects writes past max series.
	// It never changes.
	flagOverflow
	// flagLinked is set while the series is in its family's index. It
	// changes under the family's lock.
	flagLinked
	// flagListed is set while the series is in its family's sorted list.
	// It changes under the registry's scrape slot (see family.list).
	flagListed
	// flagDiscard marks a series of NewDiscard whose updates are no-ops.
	// It never changes.
	flagDiscard
	// flagHasNegative is set once a histogram series observes a value < 0.
	flagHasNegative
)

// counter, floatCounter, gauge, intGauge and histogram return the handle
// of s. A handle is a struct with s as its only field, so the conversion
// changes neither the address nor the layout.
func (s *series) counter() *Counter           { return (*Counter)(unsafe.Pointer(s)) }
func (s *series) floatCounter() *FloatCounter { return (*FloatCounter)(unsafe.Pointer(s)) }
func (s *series) gauge() *Gauge               { return (*Gauge)(unsafe.Pointer(s)) }
func (s *series) intGauge() *IntGauge         { return (*IntGauge)(unsafe.Pointer(s)) }
func (s *series) histogram() *Histogram       { return (*Histogram)(unsafe.Pointer(s)) }

// is reports whether flag is set.
func (s *series) is(flag uint32) bool {
	return s.flags.Load()&flag != 0
}

// set sets or clears flag.
func (s *series) set(flag uint32, on bool) {
	if on {
		s.flags.Or(flag)
	} else {
		s.flags.And(^flag)
	}
}

// settle sets flagListed if flagLinked is set, or clears it if it isn't,
// in one compare-and-swap, and returns 1 if it set it, -1 if it cleared
// it, and 0 if it was right already. Listings call it, under the
// registry's scrape slot. link and unlink change flagLinked before they
// read flagListed, so they track the series whenever a later settle would
// change its flags: a listing never lists a series an unlink didn't
// track, or drops one a link didn't track.
func (s *series) settle() int {
	for {
		old := s.flags.Load()
		linked, listed := old&flagLinked != 0, old&flagListed != 0
		if linked == listed {
			return 0
		}
		if s.flags.CompareAndSwap(old, old^flagListed) {
			if linked {
				return 1
			}
			return -1
		}
	}
}

// settled reports whether flagListed matches flagLinked, so a listing has
// nothing to do for s.
func (s *series) settled() bool {
	f := s.flags.Load()
	return (f&flagLinked != 0) == (f&flagListed != 0)
}

// touch records an update for idle expiry. It's on every hot path, so the
// common case is one predictable branch.
func (s *series) touch() {
	if s.extra != nil && (s.touched.Load() == 0 || s.is(flagDetached)) {
		s.touchSlow()
	}
}

func (s *series) touchSlow() {
	s.touched.Store(1)
	if s.is(flagDetached) {
		s.fam.reattach(s)
	}
}

// expired reports whether s has been idle for ttl, and if so marks it
// detached. Non-zero Gauge and IntGauge series do not expire until they
// return to zero. The caller holds the family's lock. An update racing
// with this either sees detached and reattaches s once the lock is
// released, or is seen here and keeps s.
func (s *series) expired(now, ttl int64) bool {
	if s.extra == nil {
		return false
	}
	// Loading first spares untouched series a write to their cache line.
	if s.touched.Load() != 0 {
		s.touched.Swap(0)
		s.extra.lastActive.Store(now)
		return false
	}
	switch s.fam.kind {
	case kindGauge:
		if math.Float64frombits(s.bits.Load()) != 0 {
			s.extra.lastActive.Store(now)
			return false
		}
	case kindIntGauge:
		if int64(s.bits.Load()) != 0 {
			s.extra.lastActive.Store(now)
			return false
		}
	}
	if now-s.extra.lastActive.Load() < ttl {
		return false
	}
	s.set(flagDetached, true)
	if s.touched.Load() != 0 {
		s.set(flagDetached, false)
		s.extra.lastActive.Store(now)
		return false
	}
	return true
}

// matches reports whether the series has the given constant and variable
// label values.
func (s *series) matches(cv, vv []string) bool {
	n := len(cv)
	if len(s.values) != n+len(vv) {
		return false
	}
	for i, v := range cv {
		if s.values[i] != v {
			return false
		}
	}
	for i, v := range vv {
		if s.values[n+i] != v {
			return false
		}
	}
	return true
}

// bucketCount returns a histogram's count in bucket i, summed over its
// stripes.
func (s *series) bucketCount(i int) uint64 {
	var n uint64
	for j := i; j < len(s.cells); j += s.fam.histStride {
		n += s.cells[j].Load()
	}
	return n
}

// appendCounts appends to counts the bucket counts of s, a histogram,
// each summed over its stripes, +Inf last.
func (s *series) appendCounts(counts []uint64) []uint64 {
	for i := range len(s.fam.bounds) + 1 {
		counts = append(counts, s.bucketCount(i))
	}
	return counts
}

// histSum returns a histogram's sum, summed over its stripes.
func (s *series) histSum() float64 {
	var v float64
	for j := len(s.fam.bounds) + 1; j < len(s.cells); j += s.fam.histStride {
		v += math.Float64frombits(s.cells[j].Load())
	}
	return v
}

// stripe returns a pseudo-random index below n, a power of two. The
// top-level math/rand/v2 functions use per-thread runtime state, so
// goroutines on different threads don't contend for it.
func stripe(n int) int {
	return int(rand.Uint32() & uint32(n-1))
}

// alignedCells returns n cells of a striped series, a multiple of
// cellWords, starting on a cache line, with room for ex words after them.
// It rounds the size up to a multiple of the cache line, which the
// allocator's size classes align to it, and starts at the first aligned
// word of a larger allocation only if they didn't.
func alignedCells(n, ex int) []atomic.Uint64 {
	size := (n + ex + cellWords - 1) / cellWords * cellWords
	c := make([]atomic.Uint64, size)
	if off := misalignment(c); off != 0 {
		c = make([]atomic.Uint64, size+cellWords-1)
		c = c[misalignment(c):]
	}
	return c[: n : n+ex]
}

// misalignment returns the number of words from the start of c to the
// next cache line, 0 if c starts on one.
func misalignment(c []atomic.Uint64) int {
	return int(-uintptr(unsafe.Pointer(&c[0]))%cacheLine) / 8
}
