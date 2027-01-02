// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"math/bits"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/notchtest"
	"github.com/novabyte/notch/rpcmetrics"
)

// A rig drives a throttle in virtual time, recording the latency of the
// requests it admits as httpmetrics would.
type rig struct {
	reg      *notch.Registry
	lat      *notch.Histogram
	th       *Throttle
	admitted int
}

func newRig(t *testing.T, cfg ThrottleConfig) *rig {
	t.Helper()
	r := &rig{reg: notch.NewRegistry()}
	r.lat = notch.Must(r.reg.Scope().Histogram("http_server_request_duration_seconds", "", notch.DefaultBuckets()))
	if cfg.Heuristics == nil {
		cfg.Heuristics = []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1}}
		cfg.Throughput = HTTPThroughput()
	}
	var err error
	if r.th, err = NewThrottle(r.reg.Scope(), cfg); err != nil {
		t.Fatal(err)
	}
	r.th.Step()
	return r
}

// run offers requests evenly over a second, records the latency of up to
// served of those admitted (all with served < 0), then steps.
func (r *rig) run(t *testing.T, offered, served int, latency float64) Report {
	t.Helper()
	admitted := 0
	start := time.Now()
	for i := range offered {
		if d := time.Until(start.Add(time.Duration(i+1) * time.Second / time.Duration(offered))); d > 0 {
			time.Sleep(d)
		}
		if r.th.Allow() {
			admitted++
		}
	}
	if d := time.Until(start.Add(time.Second)); d > 0 {
		time.Sleep(d)
	}
	r.admitted = admitted
	if served < 0 || served > admitted {
		served = admitted
	}
	for range served {
		r.lat.Observe(latency)
	}
	return r.th.Step()
}

// melts returns the melts in the window of the throttle's fuse.
func (r *rig) melts() int {
	r.th.stepMu.Lock()
	defer r.th.stepMu.Unlock()
	return bits.OnesCount64(r.th.fuse.melts)
}

// ramping reports whether the throttle doubles its limit at the steps that
// don't cut it, as after its fuse heals.
func (r *rig) ramping() bool {
	r.th.stepMu.Lock()
	defer r.th.stepMu.Unlock()
	return r.th.ramp
}

// TestThrottleOpen checks that a throttle doesn't limit a healthy server,
// nor one whose heuristics it has no registry to read, with a nil scope.
func TestThrottleOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		for range 5 {
			rep := r.run(t, 1000, -1, 0.01)
			if rep.Hot || rep.Limit != math.Inf(1) || r.admitted != 1000 || rep.Shed != 0 || rep.Admitted != 1000 {
				t.Fatalf("healthy step: %+v", rep)
			}
		}
		if v := value(t, r.reg, "overload_limit", nil); v != 0 {
			t.Errorf("overload_limit = %v, want 0 while unlimited", v)
		}
		th := notch.Must(NewThrottle(nil, ThrottleConfig{Heuristics: SaturationHeuristics(time.Second, "wait_seconds", "workers"), Throughput: HTTPThroughput()}))
		for range 3 {
			if !th.Allow() {
				t.Fatal("a throttle without a scope shed")
			}
			if rep := th.Step(); rep.Hot || rep.Limit != math.Inf(1) {
				t.Fatalf("a throttle without a scope: Step = %+v", rep)
			}
		}
	})
}

// TestThrottleAdapts checks the control loop on one graded heuristic: a hot
// step cuts the limit to the throughput times the ratio of the threshold to
// the heuristic's value, between Backoff and 0.95, and a step that isn't
// hot regains half the distance to the capacity the throttle remembers, or
// grows by Increase times the square of the headroom minus 1, whichever is
// more.
func TestThrottleAdapts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		// The server completes 500 of 1000 requests, slowly: the p99 is far
		// above the threshold, so the cut is Backoff's.
		rep := r.run(t, 1000, 500, 0.2)
		if !rep.Hot || r.admitted != 1000 || rep.Throughput != 500 || !near(rep.Limit, 0.7*500) {
			t.Fatalf("overload step: %+v, want hot, admitted 1000, a cut to Backoff times the throughput of 500", rep)
		}
		// The bucket starts empty and fills at the limit. A step that sheds but
		// isn't hot regains half the distance to the throughput of the hot step,
		// more than Increase times the headroom (the p99 is about half the
		// threshold).
		limit := rep.Limit
		rep = r.run(t, 1000, -1, 0.05)
		if math.Abs(float64(r.admitted)-limit) > 0.02*limit || rep.Shed != float64(1000-r.admitted) {
			t.Fatalf("limited step: %+v, admitted %d, want about %v admitted, the others shed", rep, r.admitted, limit)
		}
		if want := limit + (500-limit)/2; rep.Hot || !near(rep.Limit, want) {
			t.Fatalf("healthy step that shed: %+v, want limit %v", rep, want)
		}
		// Near the remembered capacity, the headroom (the p99 is about a
		// quarter of the threshold) grows the limit about as much.
		limit = rep.Limit
		rep = r.run(t, 1000, -1, 0.025)
		h := rep.Readings[0].Threshold/rep.Readings[0].Value - 1
		if want := max(limit*(1+0.01*h*h), limit+(500-limit)/2); rep.Hot || !near(rep.Limit, want) {
			t.Fatalf("healthy step near capacity: %+v, want limit %v", rep, want)
		}
		// A slight overload cuts the limit to the throughput multiplied by the
		// ratio of the threshold to the p99.
		for range 5 {
			r.lat.Observe(0.2)
		}
		rep = r.run(t, 395, -1, 0.05)
		ratio := rep.Readings[0].Threshold / rep.Readings[0].Value
		if !rep.Hot || r.admitted != 395 || ratio < 0.7 || ratio > 0.95 || !near(rep.Limit, rep.Throughput*ratio) {
			t.Fatalf("slight overload: %+v, want a cut to the throughput times %v, between Backoff and 0.95", rep, ratio)
		}
	})
}

// TestThrottleEasing checks that a hot step that follows a cut doesn't cut
// again if the heuristic clearly improved, as the requests queued before the
// cut complete, but does if it improved only a little, as a quantile does
// between steps of the same observations.
func TestThrottleEasing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{{Name: "load", Signal: Gauge("load"), Threshold: 1}}, Throughput: HTTPThroughput()})
		load := notch.Must(r.reg.Scope().Gauge("load", ""))
		limit := math.Inf(1)
		for i, c := range []struct {
			load float64
			cut  bool
		}{{2.5, true}, {2.49, true}, {1.5, false}, {1.45, true}, {1.44, true}} {
			load.Set(c.load)
			rep := r.run(t, 1000, 500, 0.01)
			if cut := rep.Limit < limit; !rep.Hot || cut != c.cut {
				t.Fatalf("step %d at %v: %+v after limit %v, want cut %v", i, c.load, rep, limit, c.cut)
			}
			limit = rep.Limit
		}
	})
}

// TestThrottleSkipped checks that a step less than half an Interval after
// the last one only reports: it reads nothing, and neither stops limiting,
// though nothing was admitted since, nor counts as a step toward the fuse.
func TestThrottleSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		rep := r.run(t, 1000, 500, 0.2)
		limit := rep.Limit
		if !rep.Hot || math.IsInf(limit, 1) {
			t.Fatalf("overload step: %+v, want a cut", rep)
		}
		for _, d := range []time.Duration{time.Millisecond, 0, 100 * time.Millisecond} {
			if d > 0 {
				time.Sleep(d)
			}
			rep = r.th.Step()
			if !rep.Skipped || rep.Readings != nil || rep.Limit != limit || rep.Blown || r.th.Limit() != limit || r.melts() != 1 {
				t.Fatalf("step %v later: %+v, %d melts, want it skipped, limit %v kept, 1 melt", d, rep, r.melts(), limit)
			}
		}
		admitted := 0
		for range 100 {
			if r.th.Allow() {
				admitted++
			}
		}
		if burst := 1 + limit*r.th.cfg.Burst.Seconds(); float64(admitted) > burst {
			t.Errorf("admitted %d requests at once after skipped steps, want at most %v", admitted, burst)
		}
		time.Sleep(30 * time.Millisecond)
		if rep = r.th.Step(); rep.Skipped || rep.Readings == nil {
			t.Errorf("step half an Interval later: %+v, want it read", rep)
		}
	})
}

func TestThrottleBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MinLimit: 100, MaxLimit: 300})
		rep := r.run(t, 1000, 10, 1)
		if rep.Limit != 100 {
			t.Fatalf("limit %v, want MinLimit 100", rep.Limit)
		}
		for range 20 {
			rep = r.run(t, 1000, -1, 0.01)
		}
		if rep.Limit != 300 {
			t.Fatalf("limit %v, want MaxLimit 300", rep.Limit)
		}
	})
}

// TestThrottleFuse checks that the fuse blows at the step that makes Melts
// of the last Window steps melt it, that it then holds the limit at Backoff
// times the upper quartile of the window's throughput until it heals, and
// that the throttle then doubles its limit from there.
func TestThrottleFuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{
			Heuristics: []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(600), Threshold: 0.1}},
			Throughput: HTTPThroughput(),
			Interval:   time.Second,
			MinLimit:   5,
		})
		if rep := r.run(t, 1000, 700, 0.2); rep.Blown || !near(rep.Limit, 490) {
			t.Fatalf("hot step: %+v", rep)
		}
		// Steps without readings keep the hot verdict for the fuse, and hold
		// the limit until the 19th melting step blows the fuse.
		for i := range defaultFusePolicy.Melts - 3 {
			if rep := r.run(t, 1000, 0, 0); rep.Blown || !near(rep.Limit, 490) {
				t.Fatalf("step %d without readings: %+v, want ok, limit 490", i+2, rep)
			}
		}
		if rep := r.run(t, 1000, 300, 0); rep.Blown || !near(rep.Limit, 490) {
			t.Fatalf("step 18 without readings: %+v, want ok, limit 490", rep)
		}
		// The non-zero throughputs of the window are 700, 300 and 200: the
		// fuse holds the limit at 0.7 × 700.
		if rep := r.run(t, 1000, 200, 0); !rep.Blown || !near(rep.Limit, 490) {
			t.Fatalf("19th melt: %+v, want blown, limit 490", rep)
		}
		for range 4 {
			if rep := r.run(t, 1000, -1, 0.01); !rep.Blown || !near(rep.Limit, 490) {
				t.Fatalf("blown step: %+v, want limit 490 held", rep)
			}
		}
		if !r.th.Blown() {
			t.Error("Blown = false, want true")
		}
		// A healed fuse keeps the limit it held, then ramps back toward
		// remembered capacity without blindly doubling past it, and opens to
		// unlimited after consecutive healthy steps well above throughput.
		if rep := r.run(t, 1000, -1, 0.01); rep.Blown || !near(rep.Limit, 490) {
			t.Fatalf("healed step: %+v, want ok, limit 490", rep)
		}
		rep := r.run(t, 600, -1, 0.01)
		if rep.Hot || rep.Limit <= 490 {
			t.Fatalf("ramp step 1: %+v, want limit raised above 490", rep)
		}
		for range 8 {
			rep = r.run(t, 300, -1, 0.01)
			if math.IsInf(rep.Limit, 1) {
				break
			}
		}
		if !math.IsInf(rep.Limit, 1) {
			t.Fatalf("post-heal recovery: %+v, want unlimited after healthy steps", rep)
		}
	})
}

// TestThrottleBrownout checks a server whose heuristic is hot however few
// requests it admits, as when a dependency slows down: the cuts spiral down
// with the throughput they lower, the fuse blows, and the throttle holds its
// limit at Backoff times what the server completed before the cuts, rather
// than at a fraction of the spiral, or at MinLimit. After the heal it
// doubles its limit, and a hot step that keeps the held limit ends the
// doubling.
func TestThrottleBrownout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		// An overload the throttle handles, at 1000 requests per second.
		r.run(t, 2000, 1000, 0.2)
		// Then the server completes 100 requests per second, all slow.
		var rep Report
		steps := 0
		for !rep.Blown {
			if steps == 30 {
				t.Fatalf("%+v, want the fuse blown", rep)
			}
			rep = r.run(t, 1000, 100, 0.5)
			steps++
		}
		// The step of the first overload melted the fuse too.
		if steps != 18 {
			t.Errorf("the fuse blew at the %dth overload step, want the 19th", steps+1)
		}
		if !near(rep.Limit, 70) {
			t.Fatalf("blown: %+v, want the limit held at 0.7 × 100", rep)
		}
		for range 5 {
			if rep = r.run(t, 1000, 100, 0.5); !near(rep.Limit, 70) {
				t.Fatalf("%+v, want the limit held at 70", rep)
			}
		}
		if rep.Blown {
			t.Fatalf("%+v, want the fuse healed", rep)
		}
		// The healed throttle reads afresh: the first step has no reading and
		// ramps toward remembered capacity; the next, hot, holds at 70 and ends
		// the ramp.
		if rep = r.run(t, 1000, 0, 0); rep.Limit <= 70 || !r.ramping() {
			t.Fatalf("first step after the heal: %+v, want limit ramped above 70", rep)
		}
		if rep = r.run(t, 1000, 50, 0.5); !rep.Hot || !near(rep.Limit, 70) || r.ramping() {
			t.Fatalf("hot step after the heal: %+v, ramping %v, want the limit held at 70, and no more ramping", rep, r.ramping())
		}
	})
}

// TestHoldRate checks the throughput a blown fuse holds its limit at a
// fraction of: the upper quartile of the window's throughput, or the
// throughput of the latest step whose server completed under 90% of what
// the throttle admitted, if higher.
func TestHoldRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		th := r.th
		th.stepMu.Lock()
		defer th.stepMu.Unlock()
		set := func(steps [][2]float64) {
			th.rates, th.admits, th.steps = [64]float64{}, [64]float64{}, 0
			for _, s := range steps {
				th.steps++
				slot := th.steps % uint64(len(th.rates))
				th.rates[slot], th.admits[slot] = s[0], s[1]
			}
		}
		for _, c := range []struct {
			name  string
			steps [][2]float64 // throughput, admitted
			want  float64
		}{
			{"none", nil, 0},
			{"quartile", [][2]float64{{10, 10}, {20, 20}, {30, 30}, {40, 40}}, 40},
			// 89 of 100 is under 90%, so the server was saturated; 91 isn't.
			{"just saturated", [][2]float64{{89, 100}}, 89},
			{"not saturated", [][2]float64{{91, 100}}, 5},
			// The latest saturated step counts, not an earlier one.
			{"latest saturated", [][2]float64{{800, 1000}, {300, 400}}, 300},
		} {
			// Seven steps of 5 after them keep the quartile at 5.
			for range 7 {
				if c.name != "none" && c.name != "quartile" {
					c.steps = append(c.steps, [2]float64{5, 5})
				}
			}
			set(c.steps)
			if got := th.holdRate(); got != c.want {
				t.Errorf("%s: holdRate() = %v, want %v", c.name, got, c.want)
			}
		}
	})
}

// TestThrottleIdle checks that a stale hot verdict doesn't melt the fuse of
// a server without requests, and that the verdict expires after the fuse's
// window.
func TestThrottleIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(20), Threshold: 0.1}}, Throughput: HTTPThroughput()})
		if rep := r.run(t, 1000, 500, 0.2); !rep.Hot || rep.Limit != 350 {
			t.Fatalf("hot step: %+v", rep)
		}
		for i := range 40 {
			time.Sleep(250 * time.Millisecond)
			rep := r.th.Step()
			if rep.Blown || r.melts() > 1 {
				t.Fatalf("idle for %v: %+v, want the fuse ok", time.Duration(i+1)*250*time.Millisecond, rep)
			}
			// The verdict holds the limit for the fuse's window (5s), then
			// expires, and after resetHealthySteps consecutive idle steps the
			// throttle returns to unlimited.
			if want := float64(350); i >= 20+resetHealthySteps {
				if rep.Limit != math.Inf(1) {
					t.Fatalf("idle for %v: %+v, want unlimited", time.Duration(i+1)*250*time.Millisecond, rep)
				}
			} else if i < 19 && rep.Limit != want {
				t.Fatalf("idle for %v: %+v, want limit %v held", time.Duration(i+1)*250*time.Millisecond, rep, want)
			}
		}
	})
}

// TestThrottleSlow checks that hot graded heuristics without a hot Binary
// one, slow requests that don't queue, neither cut the limit nor melt the
// fuse, that they regain the remembered capacity and probe past it, and
// that the throttle stops limiting once the server completes well under
// the limit, though they're still hot.
func TestThrottleSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{
			{Name: "wait", Signal: Gauge("wait"), Threshold: 0.05, Binary: true},
			{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
		}, Throughput: HTTPThroughput()})
		wait := notch.Must(r.reg.Scope().Gauge("wait", ""))
		wait.Set(0.2)
		rep := r.run(t, 1000, 500, 0.2)
		if !rep.Hot || rep.Slow || !near(rep.Limit, 0.7*500) {
			t.Fatalf("queueing step: %+v, want hot, a cut to 0.7 × 500", rep)
		}
		wait.Set(0)
		limit := rep.Limit
		for i := range 60 {
			rep = r.run(t, 400, -1, 0.2)
			if !rep.Hot || !rep.Slow || rep.Blown || i < 10 && r.melts() != 1 {
				t.Fatalf("slow step %d: %+v, %d melts, want hot, slow, and no melt but the queueing step's", i, rep, r.melts())
			}
			if math.IsInf(rep.Limit, 1) {
				break
			}
			if want := max(limit*1.01, limit+(500-limit)/2); !near(rep.Limit, want) {
				t.Fatalf("slow step %d: %+v, want limit %v", i, rep, want)
			}
			limit = rep.Limit
		}
		if !math.IsInf(rep.Limit, 1) || limit < 1.5*400 {
			t.Fatalf("%+v after a limit of %v, want unlimited once the limit is 1.5 times the 400 requests per second", rep, limit)
		}
	})
}

// TestThrottleStale checks that a heuristic without a reading keeps its
// last verdict, even while others have readings: a hot one melts the fuse
// and holds the limit.
func TestThrottleStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(100), Threshold: 0.1},
				{Name: "load", Signal: Gauge("load"), Threshold: 10},
			},
			Throughput: HTTPThroughput(),
		})
		if _, err := r.reg.Scope().GaugeFunc("load", "", func(context.Context) float64 { return 1 }); err != nil {
			t.Fatal(err)
		}
		if rep := r.run(t, 1000, 500, 0.2); !rep.Hot || rep.Limit != 350 {
			t.Fatalf("hot step: %+v", rep)
		}
		for range 2 {
			rep := r.run(t, 1000, 30, 0.2)
			if rep.Hot || !rep.Readings[1].Valid || rep.Readings[0].Valid || rep.Limit != 350 {
				t.Fatalf("step without a p99: %+v, want it held at 350", rep)
			}
		}
		if n := r.melts(); n != 3 {
			t.Errorf("%d melts, want 3", n)
		}
		// Once the p99 has a reading again, the limit is cut.
		if rep := r.run(t, 1000, 40, 0.2); !rep.Hot || rep.Limit >= 350 {
			t.Fatalf("hot step with 100 observations: %+v, want a cut", rep)
		}
	})
}

// TestThrottleBinary checks that Binary heuristics don't count in the
// headroom: with only those, the limit grows by Increase beyond the
// remembered capacity, and with a graded one too, by the graded one's
// headroom alone, though the Binary one is far below its threshold.
func TestThrottleBinary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, c := range []struct {
			name   string
			graded bool
		}{
			{"binary only", false},
			{"binary and graded", true},
		} {
			hs := []Heuristic{{Name: "wait", Signal: Gauge("wait"), Threshold: 0.05, Binary: true}}
			if c.graded {
				hs = append(hs, Heuristic{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1})
			}
			r := newRig(t, ThrottleConfig{Heuristics: hs, Throughput: HTTPThroughput()})
			wait := notch.Must(r.reg.Scope().Gauge("wait", ""))
			wait.Set(0.2)
			if rep := r.run(t, 1000, 500, 0.025); !rep.Hot || rep.Limit >= 500 {
				t.Fatalf("%s: overload step: %+v, want hot, a cut", c.name, rep)
			}
			wait.Set(0.001)
			// The limit regains half the distance to the capacity at every
			// step, until it's past it.
			var rep Report
			for range 20 {
				if rep = r.run(t, 1000, -1, 0.025); rep.Limit > 500 {
					break
				}
			}
			if rep.Hot || rep.Limit <= 500 {
				t.Fatalf("%s: %+v, want the limit past the capacity, 500", c.name, rep)
			}
			limit := rep.Limit
			rep = r.run(t, 1000, -1, 0.025)
			growth := 1.01
			if c.graded {
				h := rep.Readings[1].Threshold/rep.Readings[1].Value - 1
				growth = 1 + 0.01*h*h
			}
			if !near(rep.Limit, limit*growth) {
				t.Errorf("%s: limit %v beyond the capacity, want %v times %v", c.name, rep.Limit, growth, limit)
			}
		}
	})
}

// TestThrottleMetrics checks the metrics a throttle records: its limit,
// capacity and heuristics, the requests it admits by priority, those it
// sheds by priority and reason, and the time its steps take.
func TestThrottleMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{
			{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
			{Name: "typo", Signal: Gauge("http_server_requests_in_flight"), Threshold: 10},
		}, Throughput: HTTPThroughput()})
		r.run(t, 1000, 500, 0.2)
		// A step without readings holds the limit.
		r.run(t, 1000, 0, 0)
		r.th.Admit(Request{Priority: Critical})
		r.th.Admit(Request{Priority: Low})
		want := `# HELP overload_admitted_total Requests the throttle admitted.
# TYPE overload_admitted_total counter
overload_admitted_total{priority="critical"} 1
overload_admitted_total{priority="low"} 0
overload_admitted_total{priority="normal"} ADMITTED
# HELP overload_capacity The server's capacity the throttle remembers, in requests per second, 0 without one.
# TYPE overload_capacity gauge
overload_capacity 500
# HELP overload_heuristic_threshold The value above which each heuristic of overload is hot.
# TYPE overload_heuristic_threshold gauge
overload_heuristic_threshold{heuristic="p99"} 0.1
overload_heuristic_threshold{heuristic="typo"} 10
# HELP overload_heuristic_unresolved 1 while the signal of each heuristic of overload names a metric the registry doesn't have, 0 otherwise.
# TYPE overload_heuristic_unresolved gauge
overload_heuristic_unresolved{heuristic="p99"} 0
overload_heuristic_unresolved{heuristic="typo"} 1
# HELP overload_heuristic_value The value of each heuristic of overload at the last step, NaN without one.
# TYPE overload_heuristic_value gauge
overload_heuristic_value{heuristic="p99"} NaN
overload_heuristic_value{heuristic="typo"} NaN
# HELP overload_limit Requests per second the throttle admits, 0 while unlimited.
# TYPE overload_limit gauge
overload_limit 350
# HELP overload_shed_total Requests the throttle shed.
# TYPE overload_shed_total counter
overload_shed_total{priority="low",reason="inflight"} 0
overload_shed_total{priority="low",reason="limit"} 0
overload_shed_total{priority="low",reason="priority"} 1
overload_shed_total{priority="low",reason="share"} 0
overload_shed_total{priority="normal",reason="inflight"} 0
overload_shed_total{priority="normal",reason="limit"} SHED
overload_shed_total{priority="normal",reason="priority"} 0
overload_shed_total{priority="normal",reason="share"} 0
# HELP overload_throughput_unresolved 1 while the throttle's throughput signal names a metric the registry doesn't have, 0 otherwise.
# TYPE overload_throughput_unresolved gauge
overload_throughput_unresolved 0
`
		want = strings.NewReplacer("ADMITTED", strconv.Itoa(1000+r.admitted), "SHED", strconv.Itoa(1000-r.admitted)).Replace(want)
		if err := notchtest.Compare(r.reg, want, "overload_admitted_total", "overload_capacity", "overload_limit", "overload_heuristic_value",
			"overload_heuristic_threshold", "overload_heuristic_unresolved", "overload_shed_total", "overload_throughput_unresolved"); err != nil {
			t.Error(err)
		}
		if n := value(t, r.reg, "overload_step_duration_seconds_count", nil); n != 3 {
			t.Errorf("overload_step_duration_seconds_count = %v, want 3", n)
		}
	})
}

// TestThrottleConflict checks that a scope holds one throttle: a second one
// is ErrConflict until the first is closed, and throttles in scopes with
// their own constant labels don't share their counts.
func TestThrottleConflict(t *testing.T) {
	reg := notch.NewRegistry()
	cfg := ThrottleConfig{MaxLimit: 10}
	scope := reg.Scope().Tagged(notch.Labels{"throttle": "a"})
	a := notch.Must(NewThrottle(scope, cfg))
	if _, err := NewThrottle(scope, cfg); !errors.Is(err, notch.ErrConflict) {
		t.Fatalf("second throttle in a scope: %v, want notch.ErrConflict", err)
	}
	if _, err := NewThrottle(scope, ThrottleConfig{Mode: ModeDryRun}); !errors.Is(err, notch.ErrConflict) {
		t.Fatalf("second throttle in a scope, in a dry run: %v, want notch.ErrConflict", err)
	}
	b := notch.Must(NewThrottle(reg.Scope().Tagged(notch.Labels{"throttle": "b"}), cfg))
	for range 100 {
		a.Allow()
	}
	a.Step()
	b.Step()
	if rep := b.Step(); rep.Shed != 0 || rep.Admitted != 0 {
		t.Errorf("throttle b: %+v, want none of a's requests", rep)
	}
	if v := value(t, reg, "overload_shed_total", notch.Labels{"throttle": "a", "priority": "normal", "reason": "limit"}); v < 80 {
		t.Errorf("overload_shed_total = %v, want about 90", v)
	}
	a.Close()
	c := notch.Must(NewThrottle(scope, cfg))
	c.Close()
}

// TestThrottleUnresolved checks that signals that name metrics the
// registry doesn't have are reported, and that a throttle whose throughput
// is unresolved, or that has none, cuts from the rate it admits rather than
// not at all.
func TestThrottleUnresolved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
				{Name: "typo", Signal: Quantile("http_server_request_duraton_seconds", 0.99), Threshold: 0.1},
				{Name: "label", Signal: Rate("http_server_request_duration_seconds_count").Where(notch.Labels{"route": "/"}), Threshold: 1},
				{Name: "ratio", Signal: Ratio(Gauge("missing"), HTTPThroughput()), Threshold: 1},
			},
			Throughput: Rate("http_server_requests_total"),
		})
		rep := r.run(t, 1000, 500, 0.2)
		for i, want := range []bool{false, true, true, true} {
			if rep.Readings[i].Unresolved != want {
				t.Errorf("%s: unresolved %v, want %v", rep.Readings[i].Name, rep.Readings[i].Unresolved, want)
			}
		}
		if !rep.Hot || !rep.ThroughputUnresolved || !math.IsNaN(rep.Throughput) || rep.Admitted != 1000 || rep.Limit != 700 {
			t.Fatalf("hot step with an unresolved throughput: %+v, want a cut to 0.7 × the 1000 admitted", rep)
		}
		if v := value(t, r.reg, "overload_throughput_unresolved", nil); v != 1 {
			t.Errorf("overload_throughput_unresolved = %v, want 1", v)
		}
		if v := value(t, r.reg, "overload_heuristic_unresolved", notch.Labels{"heuristic": "typo"}); v != 1 {
			t.Errorf("overload_heuristic_unresolved{heuristic=\"typo\"} = %v, want 1", v)
		}
		// The metric shows up: it's resolved.
		notch.Must(r.reg.Scope().Gauge("missing", "")).Set(1)
		if rep = r.run(t, 1000, -1, 0.01); rep.Readings[3].Unresolved {
			t.Errorf("ratio: %+v, want it resolved", rep.Readings[3])
		}

		r = newRig(t, ThrottleConfig{Heuristics: []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1}}})
		rep = r.run(t, 1000, 500, 0.2)
		if !rep.Hot || rep.Admitted != 1000 || !math.IsNaN(rep.Throughput) || rep.ThroughputUnresolved || rep.Limit != 700 {
			t.Fatalf("hot step without a throughput: %+v, want a cut to 0.7 × the 1000 admitted", rep)
		}
		r.run(t, 1000, -1, 0.01)
		if v := value(t, r.reg, "overload_admitted_total", notch.Labels{"priority": "normal"}); v != float64(1000+r.admitted) {
			t.Errorf("overload_admitted_total = %v, want %d", v, 1000+r.admitted)
		}
	})
}

// TestThrottleFunc checks a throttle whose signals are funcs, which reads
// no registry: one without a scope limits too.
func TestThrottleFunc(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue, completed := 0.0, 0.0
		th := notch.Must(NewThrottle(nil, ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "queue", Signal: Func(func() (float64, bool) { return queue, true }), Threshold: 10},
				{Name: "none", Signal: Func(func() (float64, bool) { return math.NaN(), true }), Threshold: 10},
			},
			Throughput: Func(func() (float64, bool) { return completed, completed > 0 }),
		}))
		th.Step()
		time.Sleep(time.Second)
		queue, completed = 50, 400
		rep := th.Step()
		if !rep.Hot || rep.Limit != 280 || rep.Throughput != 400 || rep.Readings[1].Valid || rep.Readings[0].Unresolved || rep.ThroughputUnresolved {
			t.Fatalf("%+v, want hot, a cut to 280, no value for the NaN", rep)
		}
		if _, err := NewThrottle(nil, ThrottleConfig{Heuristics: []Heuristic{{Name: "nil", Signal: Func(nil)}}}); !errors.Is(err, notch.ErrInvalid) {
			t.Errorf("Func(nil): %v, want notch.ErrInvalid", err)
		}
	})
}

// TestThrottleValidation checks that NewThrottle rejects invalid
// configurations, and that each field of the fuse's policy picks its
// default on its own.
func TestThrottleValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		cfg  ThrottleConfig
	}{
		{"Interval", ThrottleConfig{Interval: -1}},
		{"Interval<1ms", ThrottleConfig{Interval: time.Microsecond}},
		{"MinLimit", ThrottleConfig{MinLimit: -1}},
		{"MaxLimit", ThrottleConfig{MinLimit: 10, MaxLimit: 5}},
		{"Burst", ThrottleConfig{Burst: -1}},
		{"Backoff", ThrottleConfig{Backoff: 1}},
		{"Backoff>max", ThrottleConfig{Backoff: 0.99}},
		{"Increase", ThrottleConfig{Increase: -1}},
		{"Increase+Inf", ThrottleConfig{Increase: math.Inf(1)}},
		{"MaxInFlight", ThrottleConfig{MaxInFlight: -1}},
		{"MaxClients", ThrottleConfig{MaxClients: -1}},
		{"Mode", ThrottleConfig{Mode: Mode(99)}},
		{"Heuristic", ThrottleConfig{Heuristics: []Heuristic{{Name: "x"}}}},
		{"MinSamples", ThrottleConfig{Heuristics: []Heuristic{{Name: "h", Signal: Quantile("x", 0.9).MinSamples(-1), Threshold: 1}}}},
		{"Throughput", ThrottleConfig{Throughput: Quantile("x", 2)}},
		{"InFlight", ThrottleConfig{Heuristics: []Heuristic{{Name: "x", Signal: InFlight("a", "b_total", -1)}}}},
	} {
		if _, err := NewThrottle(nil, tc.cfg); !errors.Is(err, notch.ErrInvalid) {
			t.Errorf("%s: NewThrottle = %v, want notch.ErrInvalid", tc.name, err)
		}
	}
	if _, err := NewThrottle(&notch.Scope{}, ThrottleConfig{}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("zero scope: NewThrottle = %v, want notch.ErrInvalid", err)
	}
}

// TestThrottleRun runs the control loop on the real clock, faked by
// synctest, with a heuristic that's always hot: while no requests arrive,
// the throttle neither limits nor melts its fuse, which then blows at the
// 19th step with requests, and holds a limit near what it admitted.
func TestThrottleRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		reg.Scope().GaugeFunc("load", "", func(context.Context) float64 { return 2 })
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			Heuristics: []Heuristic{{Name: "load", Signal: Gauge("load"), Threshold: 1}},
			Interval:   100 * time.Millisecond,
			MinLimit:   10,
		}))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			th.Run(ctx)
			close(done)
		}()
		time.Sleep(2050 * time.Millisecond)
		if th.Blown() || th.Limit() != math.Inf(1) {
			t.Fatalf("after 20 steps without requests: blown %v, limit %v, want ok and unlimited", th.Blown(), th.Limit())
		}
		// 100 requests per second from now on.
		stop := make(chan struct{})
		go func() {
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					th.Allow()
				}
			}
		}()
		time.Sleep(1800 * time.Millisecond)
		if th.Blown() || th.Limit() >= 100 {
			t.Fatalf("after 18 steps with requests: blown %v, limit %v, want ok and cut", th.Blown(), th.Limit())
		}
		time.Sleep(100 * time.Millisecond)
		if limit := th.Limit(); !th.Blown() || limit < 10 || limit > 100 {
			t.Fatalf("after 19 steps with requests: blown %v, limit %v, want blown, between MinLimit and 100", th.Blown(), limit)
		}
		close(stop)
		cancel()
		<-done
	})
}

// TestThrottleNoTraffic checks that a heuristic that's hot while no
// requests arrive neither limits nor melts the fuse, and that a fuse that
// blows over steps without throughput holds the limit where it was, rather
// than at MinLimit.
func TestThrottleNoTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{
			Heuristics: []Heuristic{{Name: "load", Signal: Gauge("load"), Threshold: 1}},
			Throughput: HTTPThroughput(),
		})
		load := notch.Must(r.reg.Scope().Gauge("load", ""))
		load.Set(2)
		for range 10 {
			time.Sleep(250 * time.Millisecond)
			if rep := r.th.Step(); !rep.Hot || rep.Blown || !math.IsInf(rep.Limit, 1) || r.melts() != 0 {
				t.Fatalf("hot step without requests: %+v, %d melts, want the fuse ok, unlimited", rep, r.melts())
			}
		}
		if rep := r.run(t, 1000, 500, 0.01); rep.Blown || rep.Limit != 350 {
			t.Fatalf("hot step: %+v, want a cut to 350", rep)
		}
		// The server completes nothing from now on while requests still arrive
		// (active stall): hot steps cut the limit by Backoff and melt the fuse.
		load.Set(0)
		limit := r.run(t, 1000, 0, 0).Limit
		load.Set(2)
		rep := r.run(t, 1000, 0, 0)
		if rep.Blown || !near(rep.Limit, limit*0.7) {
			t.Fatalf("active stall without throughput: %+v, want cut to %v", rep, limit*0.7)
		}
		for range defaultFusePolicy.Melts - 2 {
			rep = r.run(t, 1000, 0, 0)
		}
		if !rep.Blown {
			t.Fatalf("blown on sustained active stall: %+v, want blown", rep)
		}
	})
}

// TestThrottleNaN checks that signals whose values aren't finite, a gauge
// at NaN, the mean of a histogram that observed a NaN or a Func at +Inf,
// have no value, and that the limit stays a positive number, with InFlight
// at +Inf under a threshold of +Inf too: a NaN limit made the throttle
// admit every request.
func TestThrottleNaN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{
			{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
			{Name: "mean", Signal: Mean("http_server_request_duration_seconds"), Threshold: 0.1},
			{Name: "load", Signal: Gauge("load"), Threshold: 1},
			{Name: "func", Signal: Func(func() (float64, bool) { return math.Inf(1), true }), Threshold: 1},
			{Name: "inflight", Signal: InFlight("active", "done_total", 0), Threshold: math.Inf(1)},
		}, Throughput: HTTPThroughput()})
		notch.Must(r.reg.Scope().Gauge("load", "")).Set(math.NaN())
		// Requests in flight, none completed: +Inf, under a threshold of +Inf.
		notch.Must(r.reg.Scope().IntGauge("active", "")).Set(5)
		notch.Must(r.reg.Scope().Counter("done_total", ""))
		r.lat.Observe(math.NaN())
		rep := r.run(t, 1000, 500, 0.2)
		if !rep.Hot || !rep.Readings[0].Valid || rep.Readings[1].Valid || rep.Readings[2].Valid || rep.Readings[3].Valid || !(rep.Limit > 0) || math.IsInf(rep.Limit, 1) {
			t.Fatalf("hot step: %+v, want a cut, and no value but the p99", rep)
		}
		for range 10 {
			rep = r.run(t, 1000, -1, 0.01)
			if !(rep.Limit > 0) || rep.Readings[1].Valid || rep.Readings[2].Valid {
				t.Fatalf("step: %+v, want a positive limit, and no value for the mean nor the gauge", rep)
			}
		}
		if v := value(t, r.reg, "overload_limit", nil); !(v >= 0) || math.IsNaN(v) || math.IsInf(v, 0) {
			t.Errorf("overload_limit = %v, want finite >= 0", v)
		}
	})
}

// TestThrottleCallbacks checks that Func signals, which steps call, and the
// registry's OnCollect functions, which scrapes call, can read the throttle
// without deadlocking it, and that the throttle's gauges, funcs that read
// it, can be read by a heuristic and scraped while it steps.
func TestThrottleCallbacks(t *testing.T) {
	reg := notch.NewRegistry()
	var th *Throttle
	reg.Scope().OnCollect(func(context.Context) { th.Limit() })
	th = notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{Heuristics: []Heuristic{
		{Name: "limit", Signal: Gauge("overload_limit"), Threshold: math.Inf(1)},
		{Name: "func", Signal: Func(func() (float64, bool) { return th.Limit(), th.Blown() }), Threshold: 1},
	}}))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 {
			th.Step()
			reg.AppendText(nil)
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a step whose callbacks read the throttle's limit deadlocked")
	}
}

// TestThrottleSaturationCPU checks that SaturationHeuristics cut the limit
// of a CPU-bound server, whose requests queue for the CPUs rather than for
// the resource: only sched_p99 is hot, and it's Binary there.
func TestThrottleSaturationCPU(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Heuristics: SaturationHeuristics(100*time.Millisecond, "wait_seconds", "workers"), Throughput: HTTPThroughput()})
		wait := notch.Must(r.reg.Scope().Histogram("wait_seconds", "", notch.DefaultBuckets()))
		notch.Must(r.reg.Scope().IntGauge("workers", "")).Set(2)
		sched := notch.Must(r.reg.Scope().Histogram("go_sched_latencies_seconds", "", notch.DefaultBuckets()))
		for range 500 {
			wait.Observe(0.001)
			sched.Observe(0.2)
		}
		rep := r.run(t, 1000, 500, 0.01)
		for i, hot := range []bool{false, false, true} {
			if rd := rep.Readings[i]; !rd.Valid || rd.Hot != hot {
				t.Errorf("%s = %+v, want hot %v", rd.Name, rd, hot)
			}
		}
		if !rep.Hot || rep.Slow || rep.Limit != 350 {
			t.Fatalf("%+v, want a cut to 350", rep)
		}
	})
}

// TestThrottleClose checks that Close removes every series the throttle
// recorded, so that a new throttle in the scope starts from none of the
// old one's, that the old one keeps working without recording anything,
// and that closing it again leaves the new one's series alone.
func TestThrottleClose(t *testing.T) {
	reg := notch.NewRegistry()
	scope := reg.Scope().Tagged(notch.Labels{"throttle": "a"})
	notch.Must(reg.Scope().Gauge("load", "")).Set(2)
	a := notch.Must(NewThrottle(scope, ThrottleConfig{Heuristics: []Heuristic{{Name: "load", Signal: Gauge("load"), Threshold: 1}}, MaxLimit: 10}))
	for range 3 {
		a.Allow()
		a.Step()
	}
	families := func() []string {
		var names []string
		for line := range strings.Lines(string(reg.AppendText(nil))) {
			if name, ok := strings.CutPrefix(line, "# TYPE overload_"); ok {
				names = append(names, strings.Fields(name)[0])
			}
		}
		return names
	}
	if n := len(families()); n != 18 {
		t.Fatalf("%d families of the throttle: %v, want 18", n, families())
	}
	a.Close()
	if names := families(); len(names) != 0 {
		t.Fatalf("families %v after Close, want none", names)
	}
	if !a.Allow() {
		t.Error("closed throttle still shed requests")
	}
	b := notch.Must(NewThrottle(scope, ThrottleConfig{Heuristics: []Heuristic{{Name: "other", Signal: Gauge("load"), Threshold: 3}}}))
	defer b.Close()
	a.Close()
	a.Step()
	want := `# HELP overload_heuristic_threshold The value above which each heuristic of overload is hot.
# TYPE overload_heuristic_threshold gauge
overload_heuristic_threshold{throttle="a",heuristic="other"} 3
# HELP overload_limit Requests per second the throttle admits, 0 while unlimited.
# TYPE overload_limit gauge
overload_limit{throttle="a"} 0
`
	if err := notchtest.Compare(reg, want, "overload_heuristic_threshold", "overload_limit"); err != nil {
		t.Error(err)
	}
	if n := value(t, reg, "overload_step_duration_seconds_count", notch.Labels{"throttle": "a"}); n != 0 {
		t.Errorf("overload_step_duration_seconds_count = %v, want 0: the closed throttle's steps", n)
	}
	if n := value(t, reg, "overload_admitted_total", notch.Labels{"throttle": "a", "priority": "normal"}); n != 0 {
		t.Errorf("overload_admitted_total = %v, want 0: the closed throttle's requests", n)
	}
}

// TestThrottleFailOpen checks that a throttle stops limiting when it can no
// longer adapt its limit: when Run returns, when a step panics, as when a
// Func signal or a func of the registry does, and while nothing steps it.
func TestThrottleFailOpen(t *testing.T) {
	t.Run("Run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := notch.NewRegistry()
			notch.Must(reg.Scope().Gauge("load", "")).Set(2)
			th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
				Heuristics: []Heuristic{{Name: "load", Signal: Gauge("load"), Threshold: 1}},
				Interval:   100 * time.Millisecond,
				MinLimit:   10,
			}))
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				th.Run(ctx)
				close(done)
			}()
			for range 30 {
				th.Allow()
				time.Sleep(10 * time.Millisecond)
			}
			if th.Limit() >= 100 {
				t.Fatalf("limit %v while Run steps, want a cut", th.Limit())
			}
			cancel()
			<-done
			if th.Limit() != math.Inf(1) || !th.Allow() {
				t.Errorf("limit %v once Run returned, want unlimited", th.Limit())
			}
		})
	})
	t.Run("Panic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs bytes.Buffer
			defer slog.SetDefault(slog.Default())
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			var boom, bad bool
			r := newRig(t, ThrottleConfig{Heuristics: []Heuristic{
				{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
				{Name: "boom", Signal: Func(func() (float64, bool) {
					if boom {
						panic("boom")
					}
					return 0, true
				}), Threshold: 1},
				{Name: "bad", Signal: Gauge("bad"), Threshold: 1},
			}, Throughput: HTTPThroughput()})
			r.reg.Scope().GaugeFunc("bad", "", func(context.Context) float64 {
				if bad {
					panic("bad")
				}
				return 0
			})
			// A panicking Func signal fails open the throttle and logs it.
			if rep := r.run(t, 1000, 500, 0.2); !rep.Hot || math.IsInf(rep.Limit, 1) {
				t.Fatalf("hot step: %+v, want a cut", rep)
			}
			boom = true
			if rep := r.run(t, 1000, 500, 0.2); !math.IsInf(rep.Limit, 1) || !math.IsInf(r.th.Limit(), 1) || r.th.Blown() {
				t.Fatalf("step that panicked: %+v, want unlimited", rep)
			}
			boom = false
			r.run(t, 1000, 500, 0.2)
			// A panicking GaugeFunc is isolated by Notch without crashing the step.
			bad = true
			rep := r.run(t, 1000, 500, 0.2)
			if rep.Readings[2].Valid {
				t.Fatalf("panicking GaugeFunc produced valid reading: %+v", rep.Readings[2])
			}
			bad = false
			if v := value(t, r.reg, "overload_step_panics_total", nil); v != 1 {
				t.Errorf("overload_step_panics_total = %v, want 1", v)
			}
			if out := logs.String(); !strings.Contains(out, "panic=boom") {
				t.Errorf("logs %q, want boom panic", out)
			}
		})
	})
	t.Run("Logger", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var custom, global bytes.Buffer
			defer slog.SetDefault(slog.Default())
			slog.SetDefault(slog.New(slog.NewTextHandler(&global, nil)))
			r := newRig(t, ThrottleConfig{
				Logger: slog.New(slog.NewTextHandler(&custom, nil)),
				Heuristics: []Heuristic{{
					Name: "boom", Threshold: 1,
					Signal: Func(func() (float64, bool) { panic("custom-boom") }),
				}},
			})
			r.run(t, 100, 100, 0.01)
			if !strings.Contains(custom.String(), "panic=custom-boom") {
				t.Errorf("custom logger got %q, want panic=custom-boom", custom.String())
			}
			if global.Len() != 0 {
				t.Errorf("global logger got %q, want empty", global.String())
			}
		})
	})
	t.Run("AtomicRegister", func(t *testing.T) {
		reg := notch.NewRegistry()
		// Conflict on the third vector metric so a non-atomic register would
		// leak overload_step_duration_seconds and overload_heuristic_value.
		notch.Must(reg.Scope().Gauge("overload_heuristic_threshold", "existing")).Set(1)
		if _, err := NewThrottle(reg.Scope(), ThrottleConfig{
			Heuristics: []Heuristic{{Name: "h", Signal: Gauge("g"), Threshold: 1}},
		}); !errors.Is(err, notch.ErrConflict) {
			t.Fatalf("got %v, want ErrConflict", err)
		}
		// None of the vector families may have been registered.
		for _, name := range []string{"overload_step_duration_seconds", "overload_heuristic_value", "overload_heuristic_unresolved"} {
			if _, err := reg.Scope().Gauge(name, "probe"); err != nil {
				t.Errorf("failed NewThrottle leaked family %s: %v", name, err)
			}
		}
		if out := string(reg.AppendText(nil)); strings.Contains(out, "overload_admitted_total") {
			t.Errorf("failed NewThrottle left overload_admitted_total active:\n%s", out)
		}
	})
	t.Run("RefundExactInterval", func(t *testing.T) {
		cs := newClients(10, time.Second)
		cs.share.Store(math.Float64bits(10))
		cs.interval.Store(int64(100 * time.Millisecond))
		c, dt, ok := cs.allow("a", 0)
		if !ok || c == nil || dt != int64(100*time.Millisecond) {
			t.Fatalf("allow = (%v, %v, %v)", c, dt, ok)
		}
		// Rate changes between allow and refund.
		cs.interval.Store(int64(10 * time.Millisecond))
		cs.refund(c, dt, 0)
		// New client created while capped started at clientBurst (250ms),
		// advanced by 100ms, and refunded exact 100ms back to clientBurst.
		if got := c.tat.Load(); got != int64(clientBurst) {
			t.Errorf("tat after refund across rate change = %d, want %d", got, int64(clientBurst))
		}
	})
	t.Run("Stale", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, ThrottleConfig{})
			r.run(t, 1000, 500, 0.2)
			burst := func() int {
				n := 0
				for range 100 {
					if r.th.Allow() {
						n++
					}
				}
				return n
			}
			time.Sleep(time.Duration(r.th.openAfter))
			if n := burst(); n == 100 {
				t.Fatalf("admitted all of a burst of 100 %v after the last step, want a limit", time.Duration(r.th.openAfter))
			}
			time.Sleep(time.Nanosecond)
			if n := burst(); n != 100 || math.IsInf(r.th.Limit(), 1) {
				t.Fatalf("admitted %d of a burst of 100 once the throttle stopped stepping, want all, the limit kept", n)
			}
			r.th.Step()
			if n := burst(); n == 100 {
				t.Error("admitted all of a burst of 100 after a step, want a limit")
			}
		})
	})
	t.Run("UncappedHeuristics", func(t *testing.T) {
		reg := notch.NewRegistry(notch.WithDefaultMaxSeries(1))
		th, err := NewThrottle(reg.Scope(), ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "h1", Signal: Func(func() (float64, bool) { return 1, true }), Threshold: 2},
				{Name: "h2", Signal: Func(func() (float64, bool) { return 3, true }), Threshold: 4},
				{Name: "h3", Signal: Func(func() (float64, bool) { return 5, true }), Threshold: 6},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer th.Close()
		th.Step()
		for _, tc := range []struct {
			name     string
			val, thr float64
		}{{"h1", 1, 2}, {"h2", 3, 4}, {"h3", 5, 6}} {
			if got := value(t, reg, "overload_heuristic_value", notch.Labels{"heuristic": tc.name}); got != tc.val {
				t.Errorf("overload_heuristic_value{%s} = %v, want %v", tc.name, got, tc.val)
			}
			if got := value(t, reg, "overload_heuristic_threshold", notch.Labels{"heuristic": tc.name}); got != tc.thr {
				t.Errorf("overload_heuristic_threshold{%s} = %v, want %v", tc.name, got, tc.thr)
			}
		}
	})
	t.Run("PanickingLoggerStillFailsOpen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var boom bool
			r := newRig(t, ThrottleConfig{
				Logger: slog.New(panicHandler{}),
				Heuristics: []Heuristic{
					{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1},
					{Name: "boom", Threshold: 1, Signal: Func(func() (float64, bool) {
						if boom {
							panic("step-boom")
						}
						return 0, true
					})},
				},
				Throughput: HTTPThroughput(),
			})
			// Trigger limiting first so Limit is finite before the panic.
			r.run(t, 1000, 500, 0.2)
			if math.IsInf(r.th.Limit(), 1) {
				t.Fatal("expected finite limit before panic")
			}
			boom = true
			time.Sleep(time.Second)
			r.th.Step()
			if !math.IsInf(r.th.Limit(), 1) {
				t.Errorf("limit after panicking logger = %v, want +Inf", r.th.Limit())
			}
		})
	})
}

type panicHandler struct{}

func (panicHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (panicHandler) Handle(context.Context, slog.Record) error { panic("logger-boom") }
func (panicHandler) WithAttrs([]slog.Attr) slog.Handler        { return panicHandler{} }
func (panicHandler) WithGroup(string) slog.Handler             { return panicHandler{} }

func TestThrottleAcquireAndMaxInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			MaxInFlight: 2,
		}))
		defer th.Close()

		l1, d1 := th.Acquire(Request{})
		l2, d2 := th.Acquire(Request{})
		if !d1.Admitted || !d2.Admitted || th.InFlight() != 2 {
			t.Fatalf("first two acquires: d1=%+v d2=%+v inflight=%d", d1, d2, th.InFlight())
		}
		if got := value(t, reg, "overload_inflight", nil); got != 2 {
			t.Errorf("overload_inflight = %v, want 2", got)
		}
		// Third Normal request hits MaxInFlight.
		l3, d3 := th.Acquire(Request{})
		if d3.Admitted || d3.Reason != ReasonInFlight || d3.RetryAfter <= 0 {
			t.Fatalf("third acquire: %+v, want shed ReasonInFlight", d3)
		}
		// Zero Lease Done/DoneError is a safe no-op.
		l3.Done()
		l3.DoneError()
		// Critical bypasses MaxInFlight.
		lc, dc := th.Acquire(Request{Priority: Critical})
		if !dc.Admitted || th.InFlight() != 3 {
			t.Fatalf("Critical acquire: %+v inflight=%d", dc, th.InFlight())
		}
		lc.Done()
		// Idempotent Done/DoneError.
		l1.Done()
		l1.Done()
		l2.DoneError()
		l2.DoneError()
		if th.InFlight() != 0 {
			t.Fatalf("InFlight after releases = %d, want 0", th.InFlight())
		}
		if got := value(t, reg, "overload_shed_total", notch.Labels{"priority": "normal", "reason": "inflight"}); got != 1 {
			t.Errorf("overload_shed_total{reason=inflight} = %v, want 1", got)
		}
	})
}

func TestThrottleModeLiveSwitch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 10})
		if r.th.Mode() != ModeEnforce {
			t.Fatalf("initial mode = %v, want ModeEnforce", r.th.Mode())
		}
		if got := value(t, r.reg, "overload_state", notch.Labels{"state": "limiting"}); got != 1 {
			t.Errorf("overload_state{limiting} = %v, want 1", got)
		}
		// Switch live to ModeDryRun: admits all and counts would_shed_total.
		r.th.SetMode(ModeDryRun)
		if dec := r.th.Admit(Request{}); !dec.Admitted || dec.Reason != ReasonLimit {
			t.Fatalf("ModeDryRun admit = %+v, want Admitted=true Reason=limit", dec)
		}
		// Switch live to ModeOff: opens immediately, no would-shed.
		r.th.SetMode(ModeOff)
		if got := value(t, r.reg, "overload_state", notch.Labels{"state": "off"}); got != 1 {
			t.Errorf("overload_state{off} = %v, want 1", got)
		}
		if dec := r.th.Admit(Request{}); !dec.Admitted || dec.Reason != ReasonNone {
			t.Fatalf("ModeOff admit = %+v, want Admitted=true Reason=none", dec)
		}
		if rep := r.th.Step(); !rep.Skipped {
			t.Errorf("Step in ModeOff: %+v, want Skipped=true", rep)
		}
	})
}

func TestThrottleStaleFailOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		r.run(t, 1000, 500, 0.2)
		time.Sleep(time.Duration(r.th.openAfter) + time.Second)
		if got := value(t, r.reg, "overload_state", notch.Labels{"state": "stale"}); got != 1 {
			t.Errorf("overload_state{stale} = %v, want 1", got)
		}
		for range 100 {
			if !r.th.Allow() {
				t.Fatal("stale throttle rejected request, want fail open")
			}
		}
	})
}

func TestThrottleBottleneckGroupsAndUnknownBinary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var poolWait, poolIF, cpuSched float64
		var poolWaitOK, cpuSchedOK bool
		th := notch.Must(NewThrottle(nil, ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "wait_p99", Signal: Func(func() (float64, bool) { return poolWait, poolWaitOK }), Threshold: 0.05, Binary: true, Group: "pool"},
				{Name: "pool_inflight", Signal: Func(func() (float64, bool) { return poolIF, true }), Threshold: 0.05, Group: "pool"},
				{Name: "sched_p99", Signal: Func(func() (float64, bool) { return cpuSched, cpuSchedOK }), Threshold: 0.1, Binary: true, Group: "cpu"},
			},
		}))
		th.Step()

		// Case 1: wait_p99 is UNKNOWN (not yet valid), sched_p99 in group "cpu"
		// is cool, pool_inflight in group "pool" is hot -> MUST cut (unknown
		// Binary never vetoes, and "cpu" group does not veto "pool" group).
		poolWaitOK, poolIF = false, 0.2
		cpuSchedOK, cpuSched = true, 0.001
		for range 200 {
			th.Allow()
		}
		time.Sleep(time.Second)
		rep := th.Step()
		if !rep.Hot || rep.Slow || math.IsInf(rep.Limit, 1) {
			t.Fatalf("unknown Binary / cross-group: %+v, want hot, not slow, cut", rep)
		}

		// Case 2: wait_p99 in group "pool" is KNOWN & COOL -> slow dependency,
		// does NOT cut!
		poolWaitOK, poolWait = true, 0.001
		prev := rep.Limit
		for range 100 {
			th.Allow()
		}
		time.Sleep(time.Second)
		rep = th.Step()
		if !rep.Hot || !rep.Slow || rep.Limit < prev {
			t.Fatalf("known cool Binary in same group: %+v (prev=%v), want Slow=true and no cut", rep, prev)
		}
	})
}

func TestThrottleSkippedStepsDoNotRefreshStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Timed-out steps must not refresh lastStepped.
		reg := notch.NewRegistry()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			Heuristics: []Heuristic{{Name: "g", Signal: Gauge("g"), Threshold: 1}},
		}))
		defer th.Close()
		notch.Must(reg.Scope().Gauge("g", "")).Set(0)
		th.Step()
		for range 12 {
			time.Sleep(th.cfg.Interval)
			rep := th.stepContext(ctx)
			if !rep.Skipped {
				t.Fatalf("canceled step not skipped: %+v", rep)
			}
		}
		if got := value(t, reg, "overload_state", notch.Labels{"state": "stale"}); got != 1 {
			t.Errorf("overload_state{stale} after timed-out steps = %v, want 1", got)
		}
	})
}

func TestThrottleDoublePanicAndFiniteMaxLimitFailOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			MaxLimit: 10,
			Logger:   slog.New(panicHandler{}),
			Heuristics: []Heuristic{{
				Name:      "boom",
				Signal:    Func(func() (float64, bool) { panic("signal-boom") }),
				Threshold: 1,
			}},
			Classify: func(*http.Request) Request { panic("classify-boom") },
		}))
		defer th.Close()
		// Double panic (Func + Logger) must not escape Step, Run, or Wrap and must fail fully open.
		th.Step()
		if !math.IsInf(th.Limit(), 1) {
			t.Errorf("limit after panic with finite MaxLimit = %v, want +Inf (fail open)", th.Limit())
		}
		ctx, cancel := context.WithCancel(t.Context())
		runDone := make(chan struct{})
		go func() {
			defer close(runDone)
			th.Run(ctx)
		}()
		time.Sleep(300 * time.Millisecond)
		cancel()
		<-runDone
		time.Sleep(time.Second)

		// Classify panic + panicking Logger in Wrap must not crash and must admit under normal limits.
		served := false
		h := th.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			served = true
			w.WriteHeader(http.StatusOK)
		}))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if !served || rec.Code != http.StatusOK {
			t.Fatalf("Wrap with panicking Classify + Logger: served=%v code=%d, want true/200", served, rec.Code)
		}
		// stepMu must be unlocked so SetMode/Close do not deadlock.
		th.SetMode(ModeOff)
		if th.Mode() != ModeOff {
			t.Fatalf("SetMode after double panic failed: %v", th.Mode())
		}
	})
}

func TestThrottleOverflowFallbackModeOffFairResetAndSlowFuncClock(t *testing.T) {
	t.Run("ThroughputOverflowFallsBackToDirectGoodput", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := notch.NewRegistry()
			// Cap the HTTP duration histogram at 1 series so additional routes land in __overflow__.
			h := notch.Must(reg.Scope().HistogramVec(
				"http_server_request_duration_seconds", "Duration.",
				[]string{"route", "error_type"}, []float64{1}, notch.WithMaxSeries(1),
			))
			th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
				Interval:   time.Second,
				Throughput: HTTPThroughput(),
			}))
			defer th.Close()

			// Step 1: prime with one healthy series.
			h.With("/a", "").Observe(0.01)
			l, dec := th.Acquire(Request{})
			if !dec.Admitted {
				t.Fatal("initial Acquire shed")
			}
			l.Done()
			th.Step()

			// Step 2: overflow the histogram with new routes while completing 5 direct leases.
			time.Sleep(time.Second)
			for i := range 5 {
				h.With("/overflow-"+strconv.Itoa(i), "").Observe(0.01)
				l, dec := th.Acquire(Request{})
				if !dec.Admitted {
					t.Fatal("Acquire shed")
				}
				l.Done()
			}
			rep := th.Step()
			if !rep.ThroughputUnresolved {
				t.Fatalf("ThroughputUnresolved = false when histogram overflow grew, want true")
			}
			if rep.Throughput < 4.5 || rep.Throughput > 5.5 {
				t.Fatalf("Throughput = %v, want ~5 from direct goodput fallback", rep.Throughput)
			}
		})
	})

	t.Run("ModeOffResetsFairShareState", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newRig(t, ThrottleConfig{MaxLimit: 100})
			r.run(t, 500, 100, 0.2)
			for range 20 {
				r.th.Admit(Request{Key: "heavy"})
			}
			if r.th.clients.n.Load() == 0 {
				t.Fatal("expected tracked client before ModeOff")
			}
			r.th.SetMode(ModeOff)
			if got := r.th.clients.n.Load(); got != 0 {
				t.Fatalf("clients.n after ModeOff = %d, want 0", got)
			}
			if !math.IsInf(math.Float64frombits(r.th.clients.share.Load()), 1) {
				t.Fatal("clients.share after ModeOff not +Inf")
			}
		})
	})

	t.Run("SlowFuncCallbackDoesNotSkewDirectGoodput", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := notch.NewRegistry()
			call := 0
			th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
				Interval: 250 * time.Millisecond,
				Heuristics: []Heuristic{{
					Name: "slow_probe",
					Signal: Func(func() (float64, bool) {
						call++
						if call == 2 {
							time.Sleep(250 * time.Millisecond)
						}
						return 0, true
					}),
					Threshold: 1,
				}},
			}))
			defer th.Close()
			th.Step()
			// Complete 50 requests over 250ms, then Step (which sleeps 250ms in Func = 500ms total elapsed).
			time.Sleep(250 * time.Millisecond)
			for range 50 {
				l, dec := th.Acquire(Request{})
				if dec.Admitted {
					l.Done()
				}
			}
			rep := th.Step()
			// Elapsed between counter snapshots is 500ms (250ms + 250ms Func sleep), so 50 / 0.5s = 100 RPS,
			// NOT 50 / 0.25s = 200 RPS.
			if rep.Throughput < 90 || rep.Throughput > 110 {
				t.Fatalf("direct goodput skewed by slow Func: got %v, want ~100", rep.Throughput)
			}
		})
	})

	t.Run("SlowMiddleScalarFuncDoesNotSkewLaterRegistryRate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			reg := notch.NewRegistry()
			// Alphabetical order: a_fast < m_slow < z_counter_total.
			aFast := notch.Must(reg.Scope().Gauge("a_fast", ""))
			aFast.Set(1)
			zCtr := notch.Must(reg.Scope().Counter("z_counter_total", ""))
			calls := 0
			notch.Must(reg.Scope().GaugeFunc("m_slow", "", func(context.Context) float64 {
				calls++
				if calls == 2 {
					time.Sleep(250 * time.Millisecond)
					// Work arrives during the slow callback before z_counter_total is visited.
					zCtr.Add(25)
				}
				return 0
			}))
			th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
				Interval: 500 * time.Millisecond,
				Heuristics: []Heuristic{
					{Name: "fast", Signal: Gauge("a_fast"), Threshold: 10},
					{Name: "slow", Signal: Gauge("m_slow"), Threshold: 10},
				},
				Throughput: Rate("z_counter_total"),
			}))
			defer th.Close()
			th.Step()
			time.Sleep(500 * time.Millisecond)
			zCtr.Add(50)
			// Total elapsed before z_counter_total is visited: 500ms + 250ms = 750ms; 75 completions = 100 RPS
			// (without per-selector timestamps, 75 / 0.5s would be skewed to 150 RPS).
			rep := th.Step()
			if rep.Throughput < 95 || rep.Throughput > 105 {
				t.Fatalf("registry throughput skewed by earlier slow GaugeFunc: got %v, want ~100", rep.Throughput)
			}
		})
	})
}

func TestThrottleFairShareDoesNotStarveLow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 350})
		perClient := map[string]int{"heavy": 1000}
		for i := range 50 {
			perClient["light"+strconv.Itoa(i)] = 4
		}
		offer(r, perClient)
		if rep := r.th.Step(); !near(rep.Share, 115) {
			t.Fatalf("want share ~115, got %+v", rep)
		}
		// Let the priming ReasonLimit window expire before testing ReasonShare isolation.
		time.Sleep(r.th.cfg.Interval + time.Millisecond)
		// Exhaust noisy client "heavy" via ReasonShare (share=115 rps, global=350 rps).
		shareShed := false
		for range 200 {
			time.Sleep(5 * time.Millisecond) // 200 rps < 350 global, > 115 share
			dec := r.th.Admit(Request{Key: "heavy", Priority: Normal})
			if !dec.Admitted && dec.Reason == ReasonShare {
				shareShed = true
				break
			}
		}
		if !shareShed {
			t.Fatal("noisy client heavy did not hit ReasonShare")
		}
		// Low from well-behaved client "light0" must not be starved by ReasonPriority.
		time.Sleep(5 * time.Millisecond)
		dec := r.th.Admit(Request{Key: "light0", Priority: Low})
		if !dec.Admitted {
			t.Errorf("Low priority from well-behaved client shed after another client's ReasonShare: %+v", dec)
		}
	})
}

func TestRPCThroughput(t *testing.T) {
	// Cross-package integration: RPCThroughput() with real rpcmetrics.Server
	// counts ok and client-error codes (not_found, invalid_argument) as goodput
	// while excluding server-fault codes (internal, unavailable, panic).
	reg := notch.NewRegistry()
	srv := notch.Must(rpcmetrics.NewServer(reg.Scope(), rpcmetrics.Config{System: rpcmetrics.SystemGRPC}))
	obs := notch.Must(newObserver(reg, Heuristic{Name: "tp", Signal: RPCThroughput().In(srv.Scope()), Threshold: 1}))
	t0 := time.Unix(1_700_000_000, 0)
	c := srv.Start("/acme.v1.S/M")
	c.End(t.Context(), rpcmetrics.CodeOK)
	obs.Observe(t0)

	for _, code := range []string{rpcmetrics.CodeOK, "NOT_FOUND", "INVALID_ARGUMENT", "INTERNAL", "UNAVAILABLE"} {
		call := srv.Start("/acme.v1.S/M")
		call.End(t.Context(), code)
	}
	pcall := srv.Start("/acme.v1.S/M")
	pcall.EndPanic(t.Context())

	rs := obs.Observe(t0.Add(time.Second))
	if !rs[0].Valid || rs[0].Value != 3 {
		t.Errorf("RPCThroughput = %+v, want 3 (ok + not_found + invalid_argument, excluding internal/unavailable/panic)", rs[0])
	}
}

func TestDrainingQueueDoesNotOvercut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hot := true
		tput := 1000.0
		th := notch.Must(NewThrottle(notch.NewRegistry().Scope(), ThrottleConfig{
			Heuristics: []Heuristic{{
				Name:      "wait",
				Signal:    Func(func() (float64, bool) { return boolVal(hot, 2.0, 0.0), true }),
				Threshold: 1.0,
			}},
			Throughput: Func(func() (float64, bool) { return tput, true }),
			Interval:   250 * time.Millisecond,
		}))
		defer th.Close()

		// Step 0: baseline; Step 1: initial overload cut at 1000 RPS -> limit 700.
		th.Step()
		time.Sleep(250 * time.Millisecond)
		for range 250 {
			th.Admit(Request{})
		}
		rep := th.Step()
		if !near(rep.Limit, 700) {
			t.Fatalf("initial cut limit = %v, want ~700", rep.Limit)
		}

		// Step 2: draining queue — low admission (100 RPS < 700*0.7) while
		// leftover completions drain at 200 RPS (tput > adm). Must hold limit
		// instead of slashing to 0.7 * 200 = 140.
		tput = 200
		for range 25 {
			time.Sleep(10 * time.Millisecond)
			th.Admit(Request{})
		}
		rep = th.Step()
		if !near(rep.Limit, 700) {
			t.Fatalf("draining step cut limit to %v, want ~700 held", rep.Limit)
		}

		// Step 3: genuine capacity collapse — steady admission (400 RPS)
		// exceeds completions (200 RPS), so queue is growing. Must cut to 140.
		for range 100 {
			time.Sleep(2500 * time.Microsecond)
			th.Admit(Request{})
		}
		rep = th.Step()
		if !near(rep.Limit, 140) {
			t.Fatalf("capacity collapse limit = %v, want ~140", rep.Limit)
		}
	})
}

func TestThrottleModeSwitchNoUnderflowAndSkippedBeforeFirstStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			Mode:     ModeOff,
			MaxLimit: 10,
			Interval: 250 * time.Millisecond,
		}))
		defer th.Close()

		// Skipped report before any completed step must report zero rates.
		th.Admit(Request{})
		rep := th.Step()
		if !rep.Skipped || rep.Admitted != 0 || rep.Shed != 0 {
			t.Fatalf("ModeOff skipped report before first step = %+v, want Skipped=true Admitted=0 Shed=0", rep)
		}

		// Accumulate would-shed counts in ModeDryRun, then switch live to ModeEnforce.
		th.SetMode(ModeDryRun)
		th.Step() // baseline
		time.Sleep(250 * time.Millisecond)
		for range 50 {
			th.Admit(Request{})
		}
		repDry := th.Step()
		if repDry.Shed <= 0 || repDry.Shed > 1e6 {
			t.Fatalf("dry-run rep.Shed = %v, want small positive rate", repDry.Shed)
		}

		// Switch live to ModeEnforce with zero new sheds: must NOT uint64-underflow.
		th.SetMode(ModeEnforce)
		time.Sleep(250 * time.Millisecond)
		repEnf := th.Step()
		if repEnf.Shed != 0 {
			t.Fatalf("enforce after dry-run idle rep.Shed = %v, want 0 (no underflow)", repEnf.Shed)
		}

		// Accumulate real sheds in ModeEnforce, then switch back to ModeDryRun.
		for range 50 {
			th.Admit(Request{})
		}
		time.Sleep(250 * time.Millisecond)
		repEnf2 := th.Step()
		if repEnf2.Shed <= 0 || repEnf2.Shed > 1e6 {
			t.Fatalf("enforce rep.Shed = %v, want small positive rate", repEnf2.Shed)
		}
		th.SetMode(ModeDryRun)
		time.Sleep(250 * time.Millisecond)
		repDry2 := th.Step()
		if repDry2.Shed != 0 {
			t.Fatalf("dry-run after enforce idle rep.Shed = %v, want 0 (no underflow)", repDry2.Shed)
		}
	})
}

func TestThrottleReentrantCallbackSetModeAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		var th *Throttle
		action := 0
		th = notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			MaxLimit: 100,
			Interval: 250 * time.Millisecond,
			Heuristics: []Heuristic{{
				Name: "reentrant",
				Signal: Func(func() (float64, bool) {
					switch action {
					case 1:
						th.SetMode(ModeOff)
					case 2:
						th.Close()
					}
					return 2, true
				}),
				Threshold: 1,
			}},
		}))
		defer th.Close()

		// Reentrant SetMode(ModeOff) from Func signal must not deadlock and must
		// keep the throttle open.
		action = 1
		rep := th.Step()
		if !rep.Skipped || th.Mode() != ModeOff {
			t.Fatalf("reentrant SetMode(ModeOff): rep=%+v mode=%v", rep, th.Mode())
		}

		// Reentrant Close() from Func signal must not deadlock.
		th.SetMode(ModeEnforce)
		action = 2
		time.Sleep(250 * time.Millisecond)
		rep2 := th.Step()
		if !rep2.Skipped || th.Limit() != 100 {
			t.Fatalf("reentrant Close(): rep=%+v limit=%v, want Skipped=true limit=100", rep2, th.Limit())
		}
	})
}

func TestThrottleCriticalExcludedFromDirectGoodput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			Interval: 250 * time.Millisecond,
		}))
		defer th.Close()

		th.Step()
		time.Sleep(250 * time.Millisecond)
		for range 100 {
			lease, dec := th.Acquire(Request{Priority: Critical})
			if !dec.Admitted {
				t.Fatal("Critical request rejected")
			}
			lease.Done()
		}
		for range 10 {
			lease, dec := th.Acquire(Request{Priority: Normal})
			if !dec.Admitted {
				t.Fatal("Normal request rejected")
			}
			lease.Done()
		}
		rep := th.Step()
		if !near(rep.Throughput, 40) {
			t.Errorf("direct goodput = %v, want ~40 (10 Normal/0.25s, excluding 100 Critical)", rep.Throughput)
		}
	})
}

func boolVal(cond bool, hi, lo float64) float64 {
	if cond {
		return hi
	}
	return lo
}
