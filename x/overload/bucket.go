// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math"
	"sync/atomic"
	"time"
)

// A bucket is a token bucket kept in one atomic word by the generic cell
// rate algorithm (GCRA): tat, the theoretical arrival time of the next
// request at the bucket's rate, in nanoseconds since base. A request at t
// is admitted if tat is at most tolerance ahead of t, and moves tat one
// interval forward with a compare-and-swap; a shed request only loads
// atomics. tolerance plays the part of the bucket's size: a bucket that
// stayed idle admits 1 + tolerance / interval requests at once. While open,
// the bucket admits without touching tat. stepped is when the bucket's
// throttle last stepped, in nanoseconds since base.
type bucket struct {
	open      atomic.Bool
	interval  atomic.Int64
	tolerance atomic.Int64
	stepped   atomic.Int64
	base      time.Time
	_         [128]byte
	tat       atomic.Int64
	_         [120]byte
}

func newBucket(base time.Time) *bucket {
	b := &bucket{base: base}
	b.open.Store(true)
	return b
}

// since returns t in nanoseconds since the bucket's base.
func (b *bucket) since(t time.Time) int64 {
	return int64(t.Sub(b.base))
}

// allow reports whether to admit a request at t, the bucket being closed.
func (b *bucket) allow(t int64) bool {
	return admit(&b.tat, t, b.interval.Load(), b.tolerance.Load())
}

// set changes the rate to limit requests per second, with a tolerance of
// burst, at most maxTolerance. Rates above a billion per second count as a
// billion, and below one in maxInterval as one in maxInterval. A bucket
// that was open starts empty, and one further behind than an empty bucket
// at the new rate, as after a cut from a high rate or a rise from a low
// one, is empty at the new rate: it neither owes requests at the old rate
// nor makes a higher one wait for them.
func (b *bucket) set(now time.Time, limit float64, burst time.Duration) {
	if math.IsInf(limit, 1) {
		b.open.Store(true)
		return
	}
	t := b.since(now)
	interval := intervalOf(limit)
	tolerance := min(int64(burst), maxTolerance)
	b.interval.Store(interval)
	b.tolerance.Store(tolerance)
	empty := t + interval + tolerance
	if b.open.Load() {
		b.tat.Store(empty)
		b.open.Store(false)
		return
	}
	for {
		tat := b.tat.Load()
		if tat <= empty || b.tat.CompareAndSwap(tat, empty) {
			return
		}
	}
}

// maxInterval and maxTolerance bound a bucket's interval and tolerance, in
// nanoseconds (146 and 36 years), so that a theoretical arrival time, at
// most an interval and a tolerance ahead of a throttle's uptime, doesn't
// overflow.
const (
	maxInterval  = 1 << 62
	maxTolerance = 1 << 60
)

// intervalOf returns the nanoseconds between requests at limit requests per
// second, at least 1 and at most maxInterval.
func intervalOf(limit float64) int64 {
	switch iv := math.Round(1e9 / limit); {
	case iv < 1:
		return 1
	case iv < maxInterval:
		return int64(iv)
	}
	return maxInterval
}

// admit admits a request at t to the GCRA whose theoretical arrival time is
// tat, at one request per interval with tolerance, all in nanoseconds.
func admit(tat *atomic.Int64, t, interval, tolerance int64) bool {
	for {
		old := tat.Load()
		next := max(old, t)
		if next-t > tolerance {
			return false
		}
		if tat.CompareAndSwap(old, next+interval) {
			return true
		}
	}
}
