// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch/internal/race"
	"github.com/novabyte/notch/overload"
)

var simSeeds = flag.Int("sim.seeds", 30, "number of randomized chaos seeds for TestSimLivenessProperty")

const slo = 100 * time.Millisecond

// run runs a simulation. A simulation runs on one goroutine, in virtual
// time, so the race detector has nothing to check in it, and only makes it
// slow: the tests skip under it.
func run(t *testing.T, cfg Config) []Result {
	t.Helper()
	if race.Enabled {
		t.Skip("a simulation runs on one goroutine")
	}
	var rs []Result
	synctest.Test(t, func(t *testing.T) {
		var err error
		rs, err = Run(cfg)
		if err != nil {
			t.Fatal(err)
		}
	})
	return rs
}

// TestUnprotected checks that the simulated server collapses without a
// throttle: its queue grows until clients give up on everything it serves.
func TestUnprotected(t *testing.T) {
	rs := run(t, Overload(1, nil))
	t.Logf("unprotected:\n%s", table(rs))
	if rs[0].Good < 0.99*rs[0].Offered {
		t.Errorf("normal: %+v, want everything served within the SLO", rs[0])
	}
	for _, r := range rs[1:4] {
		if r.Good > 0.05*1600 {
			t.Errorf("%s: %.0f good per second, want a collapse", r.Phase, r.Good)
		}
	}
}

// TestThrottled checks that the throttle, with either set of heuristics,
// keeps the simulated server near its capacity and its latency near the SLO
// under overload, sheds what's left fast, and lets the traffic through
// again once the overload is over, for several seeds. In the brownout,
// whose requests miss the SLO however few there are, the latency throttle
// blows its fuse and holds its limit under what the slowed workers
// complete, while the saturation throttle, which sees the slow requests
// don't queue, keeps serving about what they complete without blowing it.
// The latency throttle's recovery depends on when its fuse heals: when it
// heals in the brownout's last seconds, the first readings of the recovery
// are hot, so its recovery is checked on average, as is what it serves in
// the brownout, about 85 requests per second.
func TestThrottled(t *testing.T) {
	for _, c := range []struct {
		name string
		th   func(time.Duration) *overload.ThrottleConfig
	}{{"latency", Protection}, {"saturation", Saturation}} {
		recovered, browned := 0.0, 0.0
		const seeds = 5
		for seed := range uint64(seeds) {
			rs := run(t, Overload(seed, c.th(slo)))
			if seed == 0 {
				t.Logf("%s:\n%s", c.name, table(rs))
			}
			normal, spike, slow, brownout, recovery := rs[0], rs[1], rs[2], rs[3], rs[4]
			if normal.Shed > 0 || normal.Good < 0.99*normal.Offered {
				t.Errorf("%s, seed %d: normal: %+v, want nothing shed", c.name, seed, normal)
			}
			for _, p := range []struct {
				r        Result
				capacity float64
			}{{spike, 1600}, {slow, 800}} {
				r := p.r
				if r.Served < 0.85*p.capacity || r.Good < 0.8*p.capacity || r.TimedOut > 0 {
					t.Errorf("%s, seed %d: %s: %+v, want 85%% of %.0f served, 80%% within the SLO", c.name, seed, r.Phase, r, p.capacity)
				}
				if r.Settled > slo*3/2 {
					t.Errorf("%s, seed %d: %s: settled p99 %v, want at most %v", c.name, seed, r.Phase, r.Settled, slo*3/2)
				}
			}
			switch c.name {
			case "latency":
				if brownout.Blown < 0.25 || brownout.Served < 0.5*16/0.15 {
					t.Errorf("%s, seed %d: brownout: %+v, want the fuse blown, half of what the workers complete, 107 per second, served", c.name, seed, brownout)
				}
			case "saturation":
				if brownout.Served < 0.5*16/0.15 || brownout.Blown > 0 {
					t.Errorf("%s, seed %d: brownout: %+v, want half of what the workers complete, 107 per second, served, the fuse ok", c.name, seed, brownout)
				}
				if recovery.Served < 0.85*recovery.Offered {
					t.Errorf("%s, seed %d: recovery: %+v, want 85%% of the requests served", c.name, seed, recovery)
				}
			}
			if recovery.Settled > slo {
				t.Errorf("%s, seed %d: recovery: settled p99 %v, want at most %v", c.name, seed, recovery.Settled, slo)
			}
			recovered += recovery.Served / recovery.Offered / seeds
			browned += brownout.Served / seeds
		}
		if recovered < 0.6 {
			t.Errorf("%s: %.0f%% of the recovery's requests served on average, want 60%%", c.name, 100*recovered)
		}
		if c.name == "latency" && browned < 75 {
			t.Errorf("%s: %.0f requests per second served in the brownout on average, want about 85", c.name, browned)
		}
	}
}

// TestSlowClients checks the probe: slow clients that take none of the
// workers make the latency heuristic shed most legitimate requests, while
// the attack lasts for clients that hold requests briefly and after it for
// those that hold them long, and make httpmetrics' requests in flight shed
// them once they hold enough at once; the saturation heuristics shed none.
func TestSlowClients(t *testing.T) {
	inflight := &overload.ThrottleConfig{
		Heuristics: []overload.Heuristic{{
			Name:      "inflight",
			Signal:    overload.InFlight("http_server_active_requests", "http_server_request_duration_seconds_count", 20),
			Threshold: (slo / 4).Seconds(),
		}},
		Throughput: overload.HTTPThroughput(),
	}
	for _, c := range []struct {
		name      string
		th        *overload.ThrottleConfig
		share     float64
		slowFor   time.Duration
		harmed    bool
		describes string
	}{
		{"latency", Protection(slo), 0.02, 300 * time.Millisecond, true, "16 per second for 300ms"},
		{"latency", Protection(slo), 0.005, 30 * time.Second, true, "4 per second for 30s"},
		{"inflight", inflight, 0.02, 300 * time.Millisecond, false, "16 per second for 300ms"},
		{"inflight", inflight, 0.005, 30 * time.Second, true, "4 per second for 30s"},
		{"saturation", Saturation(slo), 0.02, 300 * time.Millisecond, false, "16 per second for 300ms"},
		{"saturation", Saturation(slo), 0.005, 30 * time.Second, false, "4 per second for 30s"},
	} {
		rs := run(t, SlowClients(1, c.th, c.share, c.slowFor))
		during, after := rs[1], rs[2]
		t.Logf("%s, %s: legitimate shed during %.1f%%, after %.1f%%", c.name, c.describes,
			100*during.Shed/during.Offered, 100*after.Shed/after.Offered)
		if c.name == "saturation" && (during.Shed != 0 || after.Shed != 0 || during.Blown != 0 || after.Blown != 0) {
			t.Errorf("slow clients without queueing should not cause cuts:\n%s", table(rs))
		}
		served := min(during.Served/during.Offered, after.Served/after.Offered)
		if harmed := served < 0.8; harmed != c.harmed || !c.harmed && served < 0.99 {
			t.Errorf("%s, slow clients %s: %.0f%% of the legitimate requests served during the attack, %.0f%% after it",
				c.name, c.describes, 100*during.Served/during.Offered, 100*after.Served/after.Offered)
		}
	}
}

// A slow dependency can put the latency and pool time over target even
// with spare workers. At 200/s and 150ms of service about 30 of 64 are
// busy. The latency-only throttle cuts; saturation should report Slow
// without imposing a limit. Check both histogram representations.
func TestSlowDependency(t *testing.T) {
	for _, native := range []bool{false, true} {
		for _, c := range []struct {
			name string
			th   *overload.ThrottleConfig
		}{{"latency", Protection(slo)}, {"saturation", Saturation(slo)}} {
			cfg := Overload(1, c.th)
			cfg.Native, cfg.Workers, cfg.Timeout = native, 64, 2*time.Second
			cfg.Phases = []Phase{
				{Name: "normal", Duration: 10 * time.Second, Rate: 200, Service: 10 * time.Millisecond},
				{Name: "dependency", Duration: 30 * time.Second, Rate: 200, Service: 150 * time.Millisecond},
				{Name: "after", Duration: 20 * time.Second, Rate: 200, Service: 10 * time.Millisecond},
			}
			slow, limited := 0, 0
			cfg.Trace = func(at time.Duration, r overload.Report) {
				if r.Slow && at > 10*time.Second && at <= 40*time.Second {
					slow++
				}
				if !math.IsInf(r.Limit, 1) {
					limited++
				}
			}
			rs := run(t, cfg)
			during, after := rs[1], rs[2]
			t.Logf("%s, native=%v, slow steps %d, limited steps %d:\n%s", c.name, native, slow, limited, table(rs))
			if during.P99 <= slo || after.Settled == 0 || after.Settled > slo || after.Good < 0.9*after.Offered {
				t.Errorf("expected a dependency slowdown followed by recovery")
			}
			if c.name == "saturation" {
				if slow == 0 || limited != 0 || during.Shed != 0 || during.TimedOut != 0 || during.Served < 0.99*during.Offered || after.Shed != 0 {
					t.Errorf("spare workers: expected Slow steps with no false shedding")
				}
			} else if during.Shed == 0 {
				t.Errorf("latency control should shed when p99 exceeds the target")
			}
		}
	}
}

func TestDeterministic(t *testing.T) {
	a := run(t, Overload(7, Protection(slo)))
	b := run(t, Overload(7, Protection(slo)))
	if !reflect.DeepEqual(a, b) {
		t.Errorf("two runs with the same seed differ:\n%s\n%s", table(a), table(b))
	}
}

// TestIdle checks that a throttle doesn't blow its fuse while the server
// is idle after an overload, and lets the traffic through when it returns.
func TestIdle(t *testing.T) {
	for _, c := range []struct {
		name string
		th   *overload.ThrottleConfig
	}{{"latency", Protection(slo)}, {"saturation", Saturation(slo)}} {
		rs := run(t, Idle(1, c.th))
		idle, after := rs[2], rs[3]
		if idle.Blown > 0 || after.Served < 0.99*after.Offered || !math.IsInf(after.Limit, 1) {
			t.Errorf("%s: idle %+v, after %+v, want the fuse ok, then everything served, unlimited", c.name, idle, after)
		}
	}
}

// TestFlood checks that fairness keeps an attacker's heavy client from
// crowding out the legitimate ones, which then get nearly all they ask for,
// and that it can't tell a botnet's clients from legitimate ones.
func TestFlood(t *testing.T) {
	for _, c := range []struct {
		name   string
		fair   bool
		bots   int
		served float64
		atMost bool
	}{
		{"heavy client, unfair", false, 0, 0.5, true},
		{"heavy client, fair", true, 0, 0.95, false},
		{"botnet, fair", true, 1000, 0.5, true},
	} {
		rs := run(t, Flood(1, Saturation(slo), c.fair, c.bots))
		attack, after := rs[1], rs[2]
		t.Logf("%s: legitimate %.1f/%.1f per second, attacker %.1f/%.1f, after %.1f/%.1f, after limit %v",
			c.name, attack.Served, attack.Offered, attack.AttackServed, attack.Attack, after.Served, after.Offered, after.Limit)
		if after.Good < 0.95*after.Offered || after.Settled > slo || !math.IsInf(after.Limit, 1) {
			t.Errorf("%s: legitimate clients did not recover: %+v", c.name, after)
		}
		if attack.Served+attack.AttackServed < 0.8*1600 {
			t.Errorf("%s: less than 80%% of capacity used: %+v", c.name, attack)
		}
		share := attack.Served / attack.Offered
		if c.atMost && share > c.served || !c.atMost && share < c.served {
			t.Errorf("%s: %.0f%% of the legitimate requests served during the attack: %+v", c.name, 100*share, attack)
		}
	}
}

// TestPriorities checks that Low requests are shed before Normal ones: the
// Normal ones get nearly all the saturation throttle serves of the
// capacity in a spike, about 90%.
func TestPriorities(t *testing.T) {
	spike := run(t, Priorities(1, Saturation(slo)))[1]
	if spike.Served < 0.8*spike.Offered || spike.LowServed > 0.2*spike.LowOffered {
		t.Errorf("spike: %.0f%% of the Normal requests served, %.0f%% of the Low ones: %+v",
			100*spike.Served/spike.Offered, 100*spike.LowServed/spike.LowOffered, spike)
	}
}

// TestSlowService checks the server whose requests take a third of the SLO
// (SlowService) with the saturation throttle, whose pool_inflight sits near
// its threshold in normal operation: the throttle sheds nothing then,
// serves 85% of the capacity during the spike and the slowdown, in the
// brownout half of what the slowed workers complete without blowing its
// fuse, and recovers cleanly afterward.
func TestSlowService(t *testing.T) {
	for seed := range uint64(5) {
		cfg := SlowService(seed, Saturation(slo))
		// Give recovery 45s to climb from the brownout's ~95 rps floor back to
		// full 800 rps without stalling (before the Increase floor fix, this
		// stalled for 14-29 minutes).
		cfg.Phases[4].Duration = 45 * time.Second
		lastLimit := math.NaN()
		cfg.Trace = func(_ time.Duration, rep overload.Report) { lastLimit = rep.Limit }
		rs := run(t, cfg)
		if seed == 0 {
			t.Logf("saturation:\n%s", table(rs))
		}
		normal, spike, slow, brownout, recovery := rs[0], rs[1], rs[2], rs[3], rs[4]
		if normal.Shed > 0 || spike.Served < 0.85*1600 || slow.Served < 0.85*800 || brownout.Served < 0.5*48/0.45 || brownout.Blown > 0 {
			t.Errorf("seed %d:\n%s", seed, table(rs))
		}
		if recovery.Served < 0.6*recovery.Offered || !math.IsInf(lastLimit, 1) {
			t.Errorf("seed %d: recovery stalled (served %.0f/%.0f, lastLimit=%v):\n%s", seed, recovery.Served, recovery.Offered, lastLimit, table(rs))
		}
	}
}

// TestTransient checks that the saturation throttle lets the traffic
// through again after a transient slowdown (Transient), for several seeds:
// it sheds nothing before, serves 85% of what the slowed workers complete
// during it (800 per second), where its steps are Slow, and once the
// service time is restored, serves 90% of the requests within the SLO, and
// ends unlimited. The latency throttle doesn't recover here: the server's
// p99 sits near the SLO even unloaded (see TestSlowService), so the limit
// it cut to in the slowdown has too little headroom to grow by, and it
// sheds most of the minute that follows, which a target several times what
// requests take would avoid.
func TestTransient(t *testing.T) {
	for seed := range uint64(5) {
		cfg := Transient(seed, Saturation(slo))
		last := math.NaN()
		cfg.Trace = func(_ time.Duration, rep overload.Report) { last = rep.Limit }
		rs := run(t, cfg)
		if seed == 0 {
			t.Logf("saturation:\n%s", table(rs))
		}
		normal, slow, restored := rs[0], rs[1], rs[2]
		if normal.Shed > 0 || slow.Served < 0.85*800 {
			t.Errorf("seed %d: normal %+v, slowdown %+v, want nothing shed, then 85%% of 800 served", seed, normal, slow)
		}
		if restored.Good < 0.9*restored.Offered || restored.Settled > slo || !math.IsInf(last, 1) {
			t.Errorf("seed %d: restored: %+v, last limit %v, want 90%% served within the SLO, unlimited at the end", seed, restored, last)
		}
	}
}

// table formats results as a Markdown table, for the tests' logs.
func table(results []Result) string {
	var b strings.Builder
	b.WriteString("| phase | offered/s | shed/s | served/s | good/s | timed out/s | p50 | p99 | p99 after 2s | median limit/s | blown |\n")
	b.WriteString("|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|\n")
	for _, r := range results {
		limit, blown, p50, p99, settled := "-", "-", "-", "-", "-"
		if r.Served > 0 {
			p50, p99 = r.P50.Round(time.Millisecond).String(), r.P99.Round(time.Millisecond).String()
		}
		if r.Settled > 0 {
			settled = r.Settled.Round(time.Millisecond).String()
		}
		if !math.IsNaN(r.Limit) {
			limit = "unlimited"
			if !math.IsInf(r.Limit, 1) {
				limit = fmt.Sprintf("%.0f", r.Limit)
			}
			blown = fmt.Sprintf("%.0f%%", 100*r.Blown)
		}
		fmt.Fprintf(&b, "| %s | %.0f | %.0f | %.0f | %.0f | %.0f | %s | %s | %s | %s | %s |\n",
			r.Phase, r.Offered, r.Shed, r.Served, r.Good, r.TimedOut, p50, p99, settled, limit, blown)
	}
	return b.String()
}

// TestTotalHang checks that a complete dependency stall (workers hang past
// the timeout so completions drop to 0) engages shedding under
// SaturationHeuristics rather than leaving unlimited admission open, and
// recovers once workers unhang.
func TestTotalHang(t *testing.T) {
	cfg := Config{
		Workers: 16,
		Timeout: 2 * time.Second,
		SLO:     slo,
		Seed:    1,
		Phases: []Phase{
			{Name: "normal", Duration: 5 * time.Second, Rate: 400, Service: 10 * time.Millisecond},
			{Name: "hang", Duration: 10 * time.Second, Rate: 400, Service: 5 * time.Second},
			{Name: "drain", Duration: 10 * time.Second, Rate: 400, Service: 10 * time.Millisecond},
			{Name: "recovery", Duration: 25 * time.Second, Rate: 400, Service: 10 * time.Millisecond},
		},
		Throttle: Saturation(slo),
	}
	rs := run(t, cfg)
	t.Logf("total hang:\n%s", table(rs))
	if rs[0].Shed > 0 {
		t.Errorf("normal phase shed %.1f/s", rs[0].Shed)
	}
	if rs[1].Shed < 0.5*rs[1].Offered {
		t.Errorf("hang phase did not shed under total stall: shed %.1f/%.1f", rs[1].Shed, rs[1].Offered)
	}
	if rs[3].Good < 0.75*rs[3].Offered {
		t.Errorf("recovery phase did not recover after workers unhung: good %.1f/%.1f", rs[3].Good, rs[3].Offered)
	}
}

// TestLowRPS checks that a low-throughput service (~60 rps normal, 200 rps
// spike) stays stable without oscillation and recovers cleanly.
func TestLowRPS(t *testing.T) {
	cfg := Config{
		Workers: 4,
		Timeout: time.Second,
		SLO:     200 * time.Millisecond,
		Seed:    1,
		Phases: []Phase{
			{Name: "normal", Duration: 10 * time.Second, Rate: 28, Service: 50 * time.Millisecond},
			{Name: "spike", Duration: 20 * time.Second, Rate: 200, Service: 50 * time.Millisecond},
			{Name: "recovery", Duration: 20 * time.Second, Rate: 28, Service: 50 * time.Millisecond},
		},
		Throttle: Saturation(200 * time.Millisecond),
	}
	rs := run(t, cfg)
	t.Logf("low rps:\n%s", table(rs))
	if rs[0].Shed > 0 {
		t.Errorf("normal phase shed %.1f/s", rs[0].Shed)
	}
	if rs[1].Good < 0.6*80 {
		t.Errorf("spike phase good=%.1f/s, want >= 48/s", rs[1].Good)
	}
	if rs[2].Served < 0.85*rs[2].Offered {
		t.Errorf("recovery served %.1f/%.1f", rs[2].Served, rs[2].Offered)
	}
}

// TestRetryStorm checks that closed-loop client retries during a spike do
// not collapse the saturation throttle.
func TestRetryStorm(t *testing.T) {
	cfg := Config{
		Workers: 16,
		Timeout: time.Second,
		SLO:     slo,
		Seed:    1,
		Phases: []Phase{
			{Name: "normal", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
			{Name: "retry storm", Duration: 20 * time.Second, Rate: 2400, Service: 10 * time.Millisecond, RetryProb: 0.5, RetryDelay: 100 * time.Millisecond},
			{Name: "recovery", Duration: 15 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
		},
		Throttle: Saturation(slo),
	}
	rs := run(t, cfg)
	t.Logf("retry storm:\n%s", table(rs))
	if rs[1].Good < 0.75*1600 || rs[2].Good < 0.85*rs[2].Offered {
		t.Errorf("retry storm degraded:\n%s", table(rs))
	}
}

// TestFuseMeltsOne checks that FusePolicy{Melts: 1, Window: 1} heals
// cleanly after a brownout instead of permanently re-blowing on the heal
// step.
func TestFuseMeltsOne(t *testing.T) {
	th := Protection(slo)
	th.Fuse = overload.FusePolicy{Melts: 1, Window: 1, Reset: 2 * time.Second}
	cfg := Config{
		Workers: 16,
		Timeout: time.Second,
		SLO:     slo,
		Seed:    1,
		Phases: []Phase{
			{Name: "normal", Duration: 5 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
			{Name: "brownout", Duration: 6 * time.Second, Rate: 800, Service: 150 * time.Millisecond},
			{Name: "recovery", Duration: 15 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
		},
		Throttle: th,
	}
	rs := run(t, cfg)
	t.Logf("melts=1:\n%s", table(rs))
	if rs[1].Blows == 0 {
		t.Errorf("expected fuse blow during brownout:\n%s", table(rs))
	}
	if rs[2].Served < 0.8*rs[2].Offered {
		t.Errorf("melts=1 failed to recover after heal:\n%s", table(rs))
	}
}

// TestConfigValidation checks that Run rejects invalid simulation configs.
func TestConfigValidation(t *testing.T) {
	if _, err := Run(Config{}); err == nil {
		t.Error("empty Config succeeded, want error")
	}
	if _, err := Run(Config{Workers: 1, Phases: []Phase{{Duration: -time.Second}}}); err == nil {
		t.Error("negative phase duration succeeded, want error")
	}
}

// TestMaxInFlightAndDryRun checks hard MaxInFlight concurrency bounding
// and ModeDryRun non-shedding shadow operation under overload.
func TestMaxInFlightAndDryRun(t *testing.T) {
	th := Saturation(slo)
	th.MaxInFlight = 32
	cfg := Config{
		Workers: 16,
		Timeout: time.Second,
		SLO:     slo,
		Seed:    1,
		Phases: []Phase{
			{Name: "normal", Duration: 5 * time.Second, Rate: 400, Service: 10 * time.Millisecond},
			{Name: "spike", Duration: 15 * time.Second, Rate: 2400, Service: 10 * time.Millisecond},
			{Name: "recovery", Duration: 10 * time.Second, Rate: 400, Service: 10 * time.Millisecond},
		},
		Throttle: th,
	}
	rs := run(t, cfg)
	t.Logf("max inflight:\n%s", table(rs))
	if rs[1].P99 > 2*slo {
		t.Errorf("MaxInFlight spike p99 = %v, want <= %v", rs[1].P99, 2*slo)
	}
	if rs[2].Good < 0.9*rs[2].Offered {
		t.Errorf("MaxInFlight recovery good = %.1f/%.1f", rs[2].Good, rs[2].Offered)
	}

	dry := Saturation(slo)
	dry.Mode = overload.ModeDryRun
	cfg.Throttle = dry
	rsDry := run(t, cfg)
	if rsDry[1].Shed != 0 {
		t.Errorf("ModeDryRun shed %.1f/s, want 0", rsDry[1].Shed)
	}
}

// TestFairShareWithLowPriority checks that under a single noisy client
// attack, well-behaved clients including Low-priority traffic are not
// starved server-wide by the abuser's fair-share sheds.
func TestFairShareWithLowPriority(t *testing.T) {
	cfg := Config{
		Workers: 16,
		Timeout: time.Second,
		SLO:     slo,
		Seed:    1,
		Fair:    true,
		Phases: []Phase{
			{Name: "before", Duration: 5 * time.Second, Rate: 600, Service: 10 * time.Millisecond, Clients: 50, LowShare: 0.25},
			{Name: "attack", Duration: 20 * time.Second, Rate: 600, Service: 10 * time.Millisecond, Clients: 50, LowShare: 0.25, Heavy: 2400},
			{Name: "after", Duration: 10 * time.Second, Rate: 600, Service: 10 * time.Millisecond, Clients: 50, LowShare: 0.25},
		},
		Throttle: Saturation(slo),
	}
	rs := run(t, cfg)
	t.Logf("fair share + low:\n%s", table(rs))
	if rs[1].AttackServed > 0.5*rs[1].Attack {
		t.Errorf("bot not shed enough: served %.1f/%.1f", rs[1].AttackServed, rs[1].Attack)
	}
	if rs[1].Good < 0.7*rs[1].Offered {
		t.Errorf("legitimate traffic starved during bot attack: good=%.1f/%.1f", rs[1].Good, rs[1].Offered)
	}
	if rs[1].LowServed < 0.5*rs[1].LowOffered {
		t.Errorf("low-priority legitimate traffic starved during bot attack: %.1f/%.1f", rs[1].LowServed, rs[1].LowOffered)
	}
}

// TestSimLivenessProperty runs randomized multi-phase chaos schedules
// (spikes, retry storms, brownouts, total hangs, heavy attackers, botnets,
// slow clients, idle lulls) across Protection/Saturation, classic/native
// histograms, fair-share, Low priority, MaxInFlight, and varied FusePolicy,
// then asserts that every schedule fully recovers to open (+Inf limit, 0
// shedding, 0 blown steps, >=99% Normal and Low goodput).
func TestSimLivenessProperty(t *testing.T) {
	if race.Enabled {
		t.Skip("a simulation runs on one goroutine")
	}
	seeds := *simSeeds
	if testing.Short() && seeds == 30 {
		seeds = 10
	}
	for i := range seeds {
		seed := uint64(i + 1)
		r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		workers := []int{8, 16}[r.IntN(2)]
		serviceBase := 10 * time.Millisecond
		capacity := float64(workers) / serviceBase.Seconds()
		normalRate := capacity * (0.25 + 0.30*r.Float64())

		fair := r.IntN(2) == 0
		clients := 0
		if fair {
			clients = 20 + r.IntN(40)
		}
		lowShare := 0.0
		if r.IntN(2) == 0 {
			lowShare = 0.2
		}

		useSaturation := r.IntN(2) == 0
		var th *overload.ThrottleConfig
		flavor := "protection"
		if useSaturation {
			th = Saturation(slo)
			flavor = "saturation"
		} else {
			th = Protection(slo)
		}
		melts := 1 + r.IntN(5)
		th.Fuse = overload.FusePolicy{
			Melts:  melts,
			Window: melts + r.IntN(5),
			Reset:  time.Duration(2+r.IntN(4)) * time.Second,
		}
		th.MinLimit = []float64{1, 5, 20}[r.IntN(3)]
		if r.IntN(2) == 0 {
			th.MaxInFlight = workers * (3 + r.IntN(3))
		}

		phases := []Phase{
			{
				Name:     "normal",
				Duration: 4 * time.Second,
				Rate:     normalRate,
				Service:  serviceBase,
				Clients:  clients,
				LowShare: lowShare,
			},
		}

		numChaos := 1 + r.IntN(3)
		for k := range numChaos {
			dur := time.Duration(6+r.IntN(7)) * time.Second
			p := Phase{
				Duration: dur,
				Rate:     normalRate,
				Service:  serviceBase,
				Clients:  clients,
				LowShare: lowShare,
			}
			switch r.IntN(8) {
			case 0:
				p.Name = fmt.Sprintf("spike-%d", k)
				p.Rate = capacity * (2.0 + 2.0*r.Float64())
			case 1:
				p.Name = fmt.Sprintf("retry-%d", k)
				p.Rate = capacity * (1.5 + 1.5*r.Float64())
				p.RetryProb = 0.3 + 0.4*r.Float64()
				p.RetryDelay = time.Duration(50+r.IntN(150)) * time.Millisecond
			case 2:
				p.Name = fmt.Sprintf("brownout-%d", k)
				p.Service = time.Duration(120+r.IntN(130)) * time.Millisecond
			case 3:
				p.Name = fmt.Sprintf("hang-%d", k)
				p.Service = time.Duration(3+r.IntN(3)) * time.Second
			case 4:
				p.Name = fmt.Sprintf("heavy-%d", k)
				p.Heavy = capacity * 2.0
			case 5:
				p.Name = fmt.Sprintf("botnet-%d", k)
				p.BotRate = capacity * 2.0
				p.Bots = 20 + r.IntN(60)
			case 6:
				p.Name = fmt.Sprintf("slow-%d", k)
				p.SlowShare = 0.15 + 0.15*r.Float64()
				p.SlowFor = time.Duration(500+r.IntN(1000)) * time.Millisecond
			case 7:
				p.Name = fmt.Sprintf("idle-%d", k)
				p.Rate = 0
			}
			phases = append(phases, p)
		}

		// Drain allows hung requests (<=5s), blown fuses (<=5s), and limit climb
		// to settle cleanly before steady-state recovery verification.
		phases = append(phases,
			Phase{
				Name:     "drain",
				Duration: 20 * time.Second,
				Rate:     normalRate,
				Service:  serviceBase,
				Clients:  clients,
				LowShare: lowShare,
			},
			Phase{
				Name:     "steady",
				Duration: 10 * time.Second,
				Rate:     normalRate,
				Service:  serviceBase,
				Clients:  clients,
				LowShare: lowShare,
			},
		)

		var steadyStart time.Duration
		for _, p := range phases[:len(phases)-1] {
			steadyStart += p.Duration
		}
		steadyNonOpen := 0
		steadyBlown := 0

		cfg := Config{
			Workers:  workers,
			Timeout:  2 * time.Second,
			SLO:      slo,
			Seed:     seed,
			Native:   r.IntN(2) == 0,
			Fair:     fair,
			Phases:   phases,
			Throttle: th,
			Trace: func(at time.Duration, rep overload.Report) {
				if at >= steadyStart {
					if rep.Blown {
						steadyBlown++
					}
					if !math.IsInf(rep.Limit, 1) {
						steadyNonOpen++
					}
				}
			},
		}

		var rs []Result
		synctest.Test(t, func(t *testing.T) {
			var err error
			rs, err = Run(cfg)
			if err != nil {
				t.Fatalf("seed %d (%s): Run failed: %v", seed, flavor, err)
			}
		})
		steady := rs[len(rs)-1]
		if steady.Shed > 0 || steady.Blown > 0 || !math.IsInf(steady.Limit, 1) ||
			steadyNonOpen > 0 || steadyBlown > 0 ||
			steady.Good < 0.99*steady.Offered ||
			(lowShare > 0 && steady.LowOffered > 0 && steady.LowServed < 0.99*steady.LowOffered) {
			t.Fatalf("seed %d (%s native=%v fair=%v maxIF=%d fuse=%+v minLimit=%v) failed liveness recovery (nonOpen=%d blown=%d):\n%s",
				seed, flavor, cfg.Native, cfg.Fair, th.MaxInFlight, th.Fuse, th.MinLimit,
				steadyNonOpen, steadyBlown, table(rs))
		}
	}
}
