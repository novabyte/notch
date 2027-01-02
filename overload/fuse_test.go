// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"testing"
	"time"
)

func TestFuseMeltsOneHeal(t *testing.T) {
	p := fusePolicy{Melts: 1, Window: 1, Reset: 2 * time.Second}
	if err := p.defaults(); err != nil {
		t.Fatal(err)
	}
	var f fuse
	f.policy = p
	now := time.Unix(1_700_000_000, 0)

	blew, healed := f.step(now, true)
	if !blew || healed || !f.blown.Load() || f.blows.Load() != 1 {
		t.Fatalf("blow step: blew=%v healed=%v blown=%v blows=%d", blew, healed, f.blown.Load(), f.blows.Load())
	}
	if rem := f.healsIn(now.Add(500 * time.Millisecond)); rem != 1500*time.Millisecond {
		t.Errorf("healsIn = %v, want 1.5s", rem)
	}

	// Still blown before Reset elapses.
	blew, healed = f.step(now.Add(time.Second), true)
	if blew || healed || !f.blown.Load() {
		t.Fatalf("mid-reset step: blew=%v healed=%v blown=%v", blew, healed, f.blown.Load())
	}

	// Once Reset elapses, heal immediately without re-blowing even if melt=true.
	blew, healed = f.step(now.Add(2*time.Second), true)
	if blew || !healed || f.blown.Load() || f.blows.Load() != 1 {
		t.Fatalf("heal step: blew=%v healed=%v blown=%v blows=%d", blew, healed, f.blown.Load(), f.blows.Load())
	}
	if rem := f.healsIn(now.Add(2 * time.Second)); rem != 0 {
		t.Errorf("healsIn after heal = %v, want 0", rem)
	}
}

func TestFusePolicyValidation(t *testing.T) {
	for _, p := range []fusePolicy{
		{Melts: -1},
		{Window: -1},
		{Melts: 5, Window: 3},
		{Window: 65},
		{Reset: -time.Second},
	} {
		if err := p.defaults(); err == nil {
			t.Errorf("defaults(%+v) = nil, want error", p)
		}
	}
	for _, c := range []struct {
		in, want fusePolicy
	}{
		{fusePolicy{}, fusePolicy{Melts: 19, Window: 20, Reset: 5 * time.Second}},
		{fusePolicy{Reset: time.Second}, fusePolicy{Melts: 19, Window: 20, Reset: time.Second}},
		{fusePolicy{Melts: 3}, fusePolicy{Melts: 3, Window: 20, Reset: 5 * time.Second}},
		{fusePolicy{Window: 8}, fusePolicy{Melts: 7, Window: 8, Reset: 5 * time.Second}},
		{fusePolicy{Window: 1}, fusePolicy{Melts: 1, Window: 1, Reset: 5 * time.Second}},
		{fusePolicy{Melts: 30}, fusePolicy{Melts: 30, Window: 30, Reset: 5 * time.Second}},
	} {
		got := c.in
		if err := got.defaults(); err != nil || got != c.want {
			t.Errorf("fuse policy %+v: %+v, %v, want %+v", c.in, got, err, c.want)
		}
	}
}
