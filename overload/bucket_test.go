// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math"
	"sync"
	"testing"
	"time"
)

// TestBucketRate checks that a bucket admits its rate, plus its tolerance,
// of more requests offered, and that shed requests change nothing.
func TestBucketRate(t *testing.T) {
	c := newClock()
	b := newBucket(c.Now(), false)
	if !b.open.Load() {
		t.Fatal("a new bucket is closed")
	}
	b.set(c.Now(), 1000, 50*time.Millisecond)
	admitted := 0
	for range 20000 {
		c.Add(500 * time.Microsecond)
		var before [bucketShards]int64
		for i := range before {
			before[i] = b.shards[i].tat.Load()
		}
		if b.allow(b.since(c.Now())) {
			admitted++
		} else {
			for i := range before {
				if b.shards[i].tat.Load() != before[i] {
					t.Fatal("a shed request moved the bucket")
				}
			}
		}
	}
	// 2000 per second offered for 10s, 1000 per second allowed, from an
	// empty bucket (within ±bucketShards of 10000 across sharded sub-buckets).
	if admitted < 9950 || admitted > 10050 {
		t.Errorf("admitted %d of 20000, want ~10000", admitted)
	}
	b.set(c.Now(), math.Inf(1), 0)
	if !b.open.Load() {
		t.Error("an infinite rate didn't open the bucket")
	}
}

// TestBucketBurst checks that an empty bucket admits its first request
// after one interval, and an idle one 1 + tolerance / interval requests at
// once.
func TestBucketBurst(t *testing.T) {
	c := newClock()
	b := newBucket(c.Now(), false)
	b.set(c.Now(), 100, 50*time.Millisecond)
	if b.allow(b.since(c.Now())) {
		t.Error("an empty bucket admitted a request")
	}
	c.Add(10 * time.Millisecond)
	if !b.allow(b.since(c.Now())) {
		t.Error("an empty bucket shed a request an interval later")
	}
	c.Add(time.Second)
	n := 0
	for b.allow(b.since(c.Now())) {
		n++
	}
	if n != 6 {
		t.Errorf("an idle bucket admitted %d requests at once, want 6", n)
	}
}

// TestBucketSet checks that a cut leaves no debt beyond an empty bucket at
// the new rate, and that a rise applies at once.
func TestBucketSet(t *testing.T) {
	c := newClock()
	b := newBucket(c.Now(), false)
	b.set(c.Now(), 1, 50*time.Millisecond)
	c.Add(2 * time.Second)
	for b.allow(b.since(c.Now())) {
	}
	// Empty at 1 per second, the next request is a second away; at 1000
	// per second across shards, within one shard interval.
	b.set(c.Now(), 1000, 50*time.Millisecond)
	c.Add(10 * time.Millisecond)
	if !b.allow(b.since(c.Now())) {
		t.Error("a rise from 1 to 1000 per second waited for the old rate")
	}
	for b.allow(b.since(c.Now())) {
	}
	b.set(c.Now(), 10, 50*time.Millisecond)
	c.Add(100 * time.Millisecond)
	if !b.allow(b.since(c.Now())) {
		t.Error("a cut from 1000 to 10 per second left a debt beyond an empty bucket")
	}
}

// TestBucketConcurrent checks that goroutines admitting at once admit
// exactly what the bucket holds.
func TestBucketConcurrent(t *testing.T) {
	c := newClock()
	b := newBucket(c.Now(), false)
	b.set(c.Now(), 1000, time.Second)
	c.Add(2 * time.Second)
	now := b.since(c.Now())
	var mu sync.Mutex
	admitted := 0
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			n := 0
			for range 1000 {
				if b.allow(now) {
					n++
				}
			}
			mu.Lock()
			admitted += n
			mu.Unlock()
		})
	}
	wg.Wait()
	if admitted < 1000 || admitted > 1000+bucketShards {
		t.Errorf("admitted %d at once, want 1000..%d", admitted, 1000+bucketShards)
	}
}

// TestBucketTinyRate checks that rates whose intervals don't fit in an
// int64 of nanoseconds, and huge tolerances, shed rather than overflow the
// arrival times and admit every request.
func TestBucketTinyRate(t *testing.T) {
	for _, burst := range []time.Duration{50 * time.Millisecond, math.MaxInt64} {
		c := newClock()
		b := newBucket(c.Now(), false)
		b.set(c.Now(), 1e-11, burst)
		admitted := 0
		for range 100 {
			c.Add(time.Hour)
			if b.allow(b.since(c.Now())) {
				admitted++
			}
		}
		if admitted != 0 {
			t.Errorf("burst %v: admitted %d requests in 100 hours at 1e-11 per second, want 0", burst, admitted)
		}
	}
}

func TestBucketShardedHighRate(t *testing.T) {
	c := newClock()
	b := newBucket(c.Now(), false)
	b.set(c.Now(), 8000, 50*time.Millisecond)
	if got := b.nshards.Load(); got != bucketShards {
		t.Fatalf("nshards = %d, want %d at 8000 rps", got, bucketShards)
	}
	c.Add(time.Second)
	now := b.since(c.Now())
	var mu sync.Mutex
	admitted := 0
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			n := 0
			for range 200 {
				if b.allow(now) {
					n++
				}
			}
			mu.Lock()
			admitted += n
			mu.Unlock()
		})
	}
	wg.Wait()
	// 8000 * 50ms = 400 burst tokens (+1 per shard initial).
	if admitted < 400 || admitted > 400+bucketShards {
		t.Errorf("sharded burst admitted %d, want 400..%d", admitted, 400+bucketShards)
	}
	// Dropping below bucketShardMinRate collapses cleanly back to 1 shard.
	b.set(c.Now(), 100, 50*time.Millisecond)
	if got := b.nshards.Load(); got != 1 {
		t.Errorf("nshards after cut = %d, want 1", got)
	}
}
