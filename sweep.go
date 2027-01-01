// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"cmp"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"weak"
)

const (
	// sweepChunk is the number of index slots a sweep checks before it
	// releases the family's lock, so creating series, Delete and Reset
	// don't wait for a sweep of a huge family.
	sweepChunk = 4096
	// sweepFloor is the fewest live series with which a series creation
	// sweeps a family (see trySweep).
	sweepFloor = 1024
)

// sweepState holds the sweeps of a family with an idle timeout. mu is held
// by a sweep, so one runs at a time; last is when the last one started,
// and swept the live series it left (see trySweep).
type sweepState struct {
	mu          sync.Mutex
	last, swept atomic.Int64
}

// sweep detaches the series that weren't updated for the idle timeout,
// and forgets detached series nothing references anymore. It waits for a
// sweep that's running. It releases the lock between chunks of the index;
// a series added meanwhile was just updated, so it isn't idle.
func (f *family) sweep() {
	f.sweeps.mu.Lock()
	defer f.sweeps.mu.Unlock()
	now := f.reg.now()
	f.sweepLocked(max(now, f.sweeps.last.Load()))
}

// trySweep samples a growing family after a creation. New series survive
// their first sample, so waiting for the population to double would let
// each new generation replace the entire previous one before expiry.
func (f *family) trySweep() {
	live := f.live.Load()
	previous := f.sweeps.swept.Load()
	if live >= cmp.Or(f.reg.sweepFloor, sweepFloor) && live >= previous+(previous+3)/4 {
		f.sweepIfDue()
	}
}

func (f *family) sweepIfDue() bool {
	sw := f.sweeps
	now := f.reg.now()
	if now-sw.last.Load() < int64(f.idle) || !sw.mu.TryLock() {
		return false
	}
	defer sw.mu.Unlock()
	// Another sweep may have run since the check.
	if now-sw.last.Load() < int64(f.idle) {
		return false
	}
	f.sweepLocked(now)
	return true
}

// sweepLocked is sweep. The caller holds f.sweeps.mu.
func (f *family) sweepLocked(now int64) {
	f.sweeps.last.Store(now)
	ttl := int64(f.idle)
	f.mu.Lock()
	defer f.mu.Unlock()
	expired := 0
	expire := func(s *series) {
		if !s.expired(now, ttl) {
			return
		}
		if f.detached == nil {
			f.detached = make(map[uint64][]weak.Pointer[series])
		}
		f.detached[s.hash] = append(f.detached[s.hash], weak.Make(s))
		if len(f.detached) > f.detachedPeak {
			f.detachedPeak = len(f.detached)
		}
		f.unlink(s)
		expired++
	}
	chunk := cmp.Or(f.reg.sweepChunk, sweepChunk)
	resizes := 0
	for t, i := f.index.table.Load(), 0; t != nil; {
		j := min(i+chunk, len(t.slots))
		t.each(i, j, expire)
		if j == len(t.slots) {
			break
		}
		i = j
		f.mu.Unlock()
		runtime.Gosched()
		f.mu.Lock()
		if curNow := f.reg.now(); curNow > now {
			now = curNow
			f.sweeps.last.Store(now)
		}
		if cur := f.index.table.Load(); cur != t {
			resizes++
			t, i = cur, 0
			if resizes > 2 {
				chunk = len(cur.slots)
			}
		}
	}
	if expired > 0 {
		f.expired.Add(uint64(expired))
	}
	f.index.compact()
	f.sweeps.swept.Store(f.live.Load())
	if len(f.detached) > 0 {
		visited := 0
		for h, ws := range f.detached {
			f.setDetached(h, slices.DeleteFunc(ws, func(w weak.Pointer[series]) bool {
				return w.Value() == nil
			}))
			visited++
			if visited >= chunk {
				visited = 0
				f.mu.Unlock()
				runtime.Gosched()
				f.mu.Lock()
				if f.detached == nil {
					break
				}
			}
		}
		f.compactDetached()
	}
}
