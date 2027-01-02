// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestFullFamilyWithoutScrapes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(2), WithIdleTimeout(time.Minute)))
		active, idle := vec.With("active"), vec.With("idle")
		idle.Add(3)
		time.Sleep(time.Minute)
		overflow := vec.With(overflowValue)
		if vec.With("first") != overflow {
			t.Fatal("the first sampling dropped a touched series")
		}
		active.Inc()
		time.Sleep(time.Minute - time.Nanosecond)
		if vec.With("early") != overflow {
			t.Fatal("reclaimed a slot before the timeout")
		}
		time.Sleep(time.Nanosecond)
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
	})
}

func TestUnscrapedPopulationStaysBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		reg.sweepFloor = 64
		vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
		active := vec.With("active")
		for seq := range 10000 {
			if seq%8 == 0 {
				time.Sleep(time.Second)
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
	})
}

func TestUnscrapedBurstThenTrickle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
		const burst = 4096
		for seq := range burst {
			vec.With(strconv.Itoa(seq)).Inc()
		}
		for seq := range 1 + burst/4 {
			time.Sleep(time.Second)
			vec.With(strconv.Itoa(burst + seq)).Inc()
		}
		if expired := vec.v.fam.expired.Load(); expired != 0 {
			t.Fatalf("expired %d series before growth reached 25%%", expired)
		}
		time.Sleep(time.Second)
		vec.With("next").Inc()
		if live := vec.v.fam.live.Load(); live != burst/4+2 {
			t.Fatalf("after 25%% growth, got %d live series, want %d", live, burst/4+2)
		}
		vec.Reset()
		if pending := vec.v.fam.changes.Load(); pending != nil && len(*pending) != 0 {
			t.Errorf("reset retained %d series awaiting their first scrape", len(*pending))
		}
	})
}

func TestIdleBurstReleasesStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := NewRegistry()
		vec := Must(reg.Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(0), WithIdleTimeout(time.Second)))
		fam := vec.v.fam
		active := vec.With("active")
		for seq := range 4096 {
			vec.With(strconv.Itoa(seq)).Inc()
		}
		held := vec.With("0")
		reg.AppendText(nil)
		time.Sleep(time.Second)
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
	})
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

func TestNonZeroGaugeDoesNotExpire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		g := Must(r.Scope().GaugeVec("g", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		ig := Must(r.Scope().IntGaugeVec("ig", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		g.With("busy").Set(3)
		g.With("idle").Set(0)
		ig.With("busy").Set(-2)
		ig.With("idle").Set(0)

		scrape(r)
		time.Sleep(2 * time.Minute)
		out := scrape(r)
		if !strings.Contains(out, `g{k="busy"} 3`) || !strings.Contains(out, `ig{k="busy"} -2`) {
			t.Errorf("non-zero gauges expired:\n%s", out)
		}
		if strings.Contains(out, `k="idle"`) {
			t.Errorf("zero-valued gauges did not expire:\n%s", out)
		}

		g.With("busy").Set(0)
		ig.With("busy").Set(0)
		scrape(r)
		time.Sleep(2 * time.Minute)
		if out := scrape(r); out != "" {
			t.Errorf("gauges returned to zero did not expire:\n%s", out)
		}
	})
}

func TestReattachSetsTouchedAndVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		cv := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		h := cv.With("a")
		h.Inc()
		scrape(r)

		time.Sleep(2 * time.Minute)
		if out := scrape(r); out != "" {
			t.Fatalf("expected series to expire, got %q", out)
		}
		if !seriesOf(h).is(flagDetached) {
			t.Fatal("expected series to be detached")
		}

		h.Inc()
		if seriesOf(h).is(flagDetached) {
			t.Fatal("series remained detached after update")
		}
		if seriesOf(h).touched.Load() != 1 {
			t.Fatal("reattached series did not mark touched=1")
		}
		time.Sleep(30 * time.Second)
		if out := scrape(r); !strings.Contains(out, `c_total{k="a"} 2`) {
			t.Errorf("reattached series missing from scrape: %q", out)
		}
	})
}
