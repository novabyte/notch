// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math/bits"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// defaultFusePolicy is the fixed fuse configuration used by Throttle: blow
// after 19 melting steps in a 20-step window, and heal 5s later.
var defaultFusePolicy = fusePolicy{
	Melts:  19,
	Window: 20,
	Reset:  5 * time.Second,
}

// A fusePolicy says when a Throttle gives up cutting its limit: its fuse
// blows at the step that makes Melts of the last Window steps melt it, and
// heals Reset later.
type fusePolicy struct {
	// Melts is how many of the last Window steps must melt the fuse for
	// it to blow (at least 1).
	Melts int

	// Window is how many of the last steps the fuse counts (1..64).
	Window int

	// Reset is how long a blown fuse holds the limit before it heals.
	Reset time.Duration
}

// A fuse remembers which of the last Window steps melted it, one bit each,
// the latest lowest. Its throttle's Step drives it, under the throttle's
// mutex; blown and blows are atomic for Throttle.Blown and metrics.
type fuse struct {
	policy fusePolicy
	melts  uint64
	healAt time.Time
	blown  atomic.Bool
	blows  atomic.Uint64
}

// step records whether the step at now melted the fuse, and reports
// whether the fuse blew or healed then. A blown fuse ignores melts, and
// when it heals it forgets prior melts and returns without re-blowing on
// pre-heal readings.
func (f *fuse) step(now time.Time, melt bool) (blew, healed bool) {
	if f.blown.Load() {
		if now.Before(f.healAt) {
			return false, false
		}
		f.blown.Store(false)
		f.melts = 0
		return false, true
	}
	f.melts <<= 1
	if melt {
		f.melts |= 1
	}
	f.melts &= 1<<f.policy.Window - 1
	if bits.OnesCount64(f.melts) < f.policy.Melts {
		return false, false
	}
	f.blown.Store(true)
	f.blows.Add(1)
	f.healAt = now.Add(f.policy.Reset)
	return true, false
}

// healsIn returns how long a blown fuse stays blown after now.
func (f *fuse) healsIn(now time.Time) time.Duration {
	if !f.blown.Load() {
		return 0
	}
	return max(0, f.healAt.Sub(now))
}

// reset heals the fuse and forgets its melts.
func (f *fuse) reset() {
	f.melts = 0
	f.blown.Store(false)
}

// stripes is the number of cells of a counter.
const stripes = 16

// A counter counts events from many goroutines at once, in cells on cache
// lines of their own, each event in a cell picked at random.
type counter struct {
	cells [stripes]struct {
		n atomic.Uint64
		_ [120]byte
	}
}

func (c *counter) inc() {
	c.cells[rand.Uint32()&(stripes-1)].n.Add(1)
}

func (c *counter) load() uint64 {
	var n uint64
	for i := range c.cells {
		n += c.cells[i].n.Load()
	}
	return n
}

// swap returns the count and starts it again from 0.
func (c *counter) swap() uint64 {
	var n uint64
	for i := range c.cells {
		n += c.cells[i].n.Swap(0)
	}
	return n
}
