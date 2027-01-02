// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"fmt"
	"math/bits"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
)

// A FusePolicy says when a Throttle gives up cutting its limit: its fuse
// blows at the step that makes Melts of the last Window steps melt it, and
// heals Reset later. Each field picks its default when it's 0.
type FusePolicy struct {
	// Melts is how many of the last Window steps must melt the fuse for
	// it to blow. Default Window - 1 (19), at least 1.
	Melts int

	// Window is how many of the last steps the fuse counts, at most 64.
	// Default 20, or Melts if more.
	Window int

	// Reset is how long a blown fuse holds the limit before it heals.
	// Default 5s.
	Reset time.Duration
}

func (p *FusePolicy) defaults() error {
	if p.Window == 0 {
		p.Window = max(20, p.Melts)
	}
	if p.Melts == 0 {
		p.Melts = max(1, p.Window-1)
	}
	if p.Reset == 0 {
		p.Reset = 5 * time.Second
	}
	switch {
	case p.Window < 1 || p.Window > 64:
		return fmt.Errorf("%w: overload Fuse.Window %d", notch.ErrInvalid, p.Window)
	case p.Melts < 1 || p.Melts > p.Window:
		return fmt.Errorf("%w: overload Fuse.Melts %d", notch.ErrInvalid, p.Melts)
	case p.Reset < 0:
		return fmt.Errorf("%w: overload Fuse.Reset %v", notch.ErrInvalid, p.Reset)
	}
	return nil
}

// A fuse remembers which of the last Window steps melted it, one bit each,
// the latest lowest. Its throttle's Step drives it, under the throttle's
// mutex; blown and blows are atomic for Throttle.Blown and metrics.
type fuse struct {
	policy FusePolicy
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

// clamp caps a blown fuse's heal time at now + Reset so a backward clock
// step cannot wedge the fuse blown.
func (f *fuse) clamp(now time.Time) {
	if f.blown.Load() {
		if maxHeal := now.Add(f.policy.Reset); f.healAt.After(maxHeal) {
			f.healAt = maxHeal
		}
	}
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
