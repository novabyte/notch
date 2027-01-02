// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

const (
	// bucketShards is the number of GCRA sub-buckets used at high rates to
	// avoid single-word CAS contention across CPU cores. Must be a power of 2.
	bucketShards = 8
	// bucketShardMinRate is the minimum rate (requests/sec) at which sharding
	// activates. Below this rate, a single shard gives exact pacing.
	bucketShardMinRate = 2000
)

type bucketShard struct {
	tat atomic.Int64
	_   [120]byte
}

// A bucket is a token bucket kept in atomic words by the generic cell
// rate algorithm (GCRA): tat, the theoretical arrival time of the next
// request at the bucket's rate, in nanoseconds since base. A request at t
// is admitted if tat is at most tolerance ahead of t, and moves tat one
// interval forward with a compare-and-swap; a shed request only loads
// atomics. At high rates with non-zero burst, the bucket splits its rate
// across bucketShards cache-line-padded shards to scale across cores.
type bucket struct {
	open          atomic.Bool
	interval      atomic.Int64
	tolerance     atomic.Int64
	nshards       atomic.Int32
	stepped       atomic.Int64
	base          time.Time
	deterministic bool
	_             [56]byte
	shards        [bucketShards]bucketShard
}

func newBucket(base time.Time, deterministic bool) *bucket {
	b := &bucket{base: base, deterministic: deterministic}
	b.open.Store(true)
	b.nshards.Store(1)
	return b
}

// since returns t in nanoseconds since the bucket's base.
func (b *bucket) since(t time.Time) int64 {
	return int64(t.Sub(b.base))
}

// allow reports whether to admit a request at t, the bucket being closed.
func (b *bucket) allow(t int64) bool {
	iv := b.interval.Load()
	tol := b.tolerance.Load()
	n := b.nshards.Load()
	if n <= 1 {
		return admit(&b.shards[0].tat, t, iv, tol)
	}
	i := rand.Uint32() & (bucketShards - 1)
	if admit(&b.shards[i].tat, t, iv, tol) {
		return true
	}
	return admit(&b.shards[(i+1)&(bucketShards-1)].tat, t, iv, tol)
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
	n := int32(1)
	if !b.deterministic && burst > 0 && limit >= bucketShardMinRate && limit*burst.Seconds() >= float64(bucketShards) {
		n = bucketShards
	}
	iv := intervalOf(limit / float64(n))
	tol := min(int64(burst), maxTolerance)
	wasOpen := b.open.Load()
	oldN := b.nshards.Load()
	empty := addClamped(addClamped(t, iv), tol)

	for i := range int(n) {
		if wasOpen || int32(i) >= oldN {
			b.shards[i].tat.Store(empty)
			continue
		}
		for {
			tat := b.shards[i].tat.Load()
			if tat <= empty || b.shards[i].tat.CompareAndSwap(tat, empty) {
				break
			}
		}
	}
	b.interval.Store(iv)
	b.tolerance.Store(tol)
	b.nshards.Store(n)
	if wasOpen {
		b.open.Store(false)
	}
}

// clamp lowers any shard TAT exceeding t + iv + tol back to the empty-bucket
// boundary so a non-monotonic clock jump between steps cannot leave the bucket
// wedged waiting for a future TAT. On monotonic clocks this is a load-only no-op.
func (b *bucket) clamp(t int64) {
	if b.open.Load() {
		return
	}
	iv := b.interval.Load()
	tol := b.tolerance.Load()
	empty := addClamped(addClamped(t, iv), tol)
	n := int(b.nshards.Load())
	for i := range n {
		for {
			tat := b.shards[i].tat.Load()
			if tat <= empty || b.shards[i].tat.CompareAndSwap(tat, empty) {
				break
			}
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
		if tat.CompareAndSwap(old, addClamped(next, interval)) {
			return true
		}
	}
}

func addClamped(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func subClamped(a, b int64) int64 {
	if b > 0 && a < math.MinInt64+b {
		return math.MinInt64
	}
	if b < 0 && a > math.MaxInt64+b {
		return math.MaxInt64
	}
	return a - b
}
