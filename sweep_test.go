// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFullFamilyWithoutScrapes(t *testing.T) {
	reg := NewRegistry()
	now := fakeClock(reg)
	vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(2), WithIdleTimeout(time.Minute)))
	active, idle := vec.With("active"), vec.With("idle")
	idle.Add(3)
	now.Add(int64(time.Minute))
	overflow := vec.With(overflowValue)
	if vec.With("first") != overflow {
		t.Fatal("the first sampling dropped a touched series")
	}
	active.Inc()
	now.Add(int64(time.Minute - 1))
	if vec.With("early") != overflow {
		t.Fatal("reclaimed a slot before the timeout")
	}
	now.Add(1)
	fresh, err := vec.TryWith("fresh")
	if err != nil || fresh == overflow {
		t.Fatalf("lookup after idle timeout: got %p, %v, want a new series", fresh, err)
	}
	if vec.With("active") != active || vec.With("idle") != overflow {
		t.Fatal("expected only the idle series to lose its slot")
	}
	if got := vec.v.fam.overflows.Load(); got != 3 {
		t.Errorf("got %d overflow lookups, want 3", got)
	}
	idle.Inc()
	if vec.With("idle") != idle || idle.Value() != 4 {
		t.Fatal("updating a retained handle did not restore its series")
	}
}

func TestUnscrapedPopulationStaysBounded(t *testing.T) {
	reg := NewRegistry()
	reg.sweepFloor = 64
	now := fakeClock(reg)
	vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
	active := vec.With("active")
	for seq := range 10000 {
		if seq%8 == 0 {
			now.Add(int64(time.Second))
			active.Inc()
		}
		vec.With(strconv.Itoa(seq)).Inc()
		if live := vec.v.fam.live.Load(); live > 2*reg.sweepFloor {
			t.Fatalf("after %d creations, %d series still live", seq+1, live)
		}
	}
	if seriesOf(active).is(flagDetached) || vec.With("active") != active {
		t.Fatal("active series expired during churn")
	}
}

func TestUnscrapedBurstThenTrickle(t *testing.T) {
	reg := NewRegistry()
	now := fakeClock(reg)
	vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
	const burst = 4096
	for seq := range burst {
		vec.With(strconv.Itoa(seq)).Inc()
	}
	for seq := range 1 + burst/4 {
		now.Add(int64(time.Second))
		vec.With(strconv.Itoa(burst + seq)).Inc()
	}
	if expired := vec.v.fam.expired.Load(); expired != 0 {
		t.Fatalf("expired %d series before growth reached 25%%", expired)
	}
	now.Add(int64(time.Second))
	vec.With("next").Inc()
	if live := vec.v.fam.live.Load(); live != burst/4+2 {
		t.Fatalf("after 25%% growth, got %d live series, want %d", live, burst/4+2)
	}
	vec.Reset()
	if pending := vec.v.fam.changes.Load(); pending != nil && len(*pending) != 0 {
		t.Errorf("reset retained %d series awaiting their first scrape", len(*pending))
	}
}

func TestIdleBurstReleasesStorage(t *testing.T) {
	reg := NewRegistry()
	now := fakeClock(reg)
	vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
	fam := vec.v.fam
	active := vec.With("active")
	for seq := range 4096 {
		vec.With(strconv.Itoa(seq)).Inc()
	}
	held := vec.With("0")
	reg.AppendText(nil)
	now.Add(int64(time.Second))
	active.Inc()
	if got := samplesOnly(scrape(reg)); got != "requests_total{route=\"active\"} 1\n" {
		t.Fatalf("after expiry: %q", got)
	}
	if slots := len(fam.index.table.Load().slots); slots > 64 {
		t.Errorf("retained %d index slots for one series", slots)
	}
	if capacity := cap(fam.sorted); capacity > 64 {
		t.Errorf("retained %d sorted slots for one series", capacity)
	}
	held.Inc()
	if vec.With("0") != held || held.Value() != 2 {
		t.Fatal("compaction lost the detached handle")
	}
	vec.Reset()
	if fam.detached != nil {
		t.Errorf("reset retained the detached map with %d keys", len(fam.detached))
	}
}

func TestMergeChangesDuplicateSeries(t *testing.T) {
	for _, n := range []int{4, 40} {
		t.Run("n="+strconv.Itoa(n), func(t *testing.T) {
			reg := NewRegistry()
			now := fakeClock(reg)
			vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(n), WithIdleTimeout(time.Second)))
			fam := vec.v.fam

			target := vec.With("target")
			target.Inc()
			active := make([]*Counter, n-1)
			for i := range active {
				active[i] = vec.With("a" + strconv.Itoa(i))
				active[i].Inc()
			}
			// Populate f.sorted so target is listed.
			reg.AppendText(nil)

			// Cycle target through detach -> reattach -> detach before the next
			// scrape so fam.changes holds multiple entries for target.
			detachTarget := func() {
				for range 2 {
					now.Add(int64(time.Second))
					for _, c := range active {
						c.Inc()
					}
					vec.With("overflow_probe")
				}
			}
			for range 3 {
				detachTarget()
				target.Inc()
			}
			detachTarget()
			if p := fam.changes.Load(); p == nil || len(*p) < 2 {
				t.Fatalf("expected duplicate pending changes before merge, got %v", p)
			}

			// Concurrently reattach and churn while scrapes merge changes.
			var stop atomic.Bool
			var wg sync.WaitGroup
			wg.Go(func() {
				for !stop.Load() {
					target.Inc()
					detachTarget()
				}
			})
			for range 300 {
				out := scrape(reg)
				if count := strings.Count(out, `route="target"`); count > 1 {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("duplicate target series (%d occurrences):\n%s", count, out)
				}
			}
			stop.Store(true)
			wg.Wait()

			vec.Reset()
			if got := scrape(reg); got != "" {
				t.Fatalf("after Reset, got leftover series:\n%s", got)
			}
		})
	}
}
