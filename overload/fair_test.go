// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

func TestFairShare(t *testing.T) {
	inf := math.Inf(1)
	for _, c := range []struct {
		demands []float64
		limit   float64
		want    float64
	}{
		{[]float64{1, 2, 3}, 10, inf},
		{[]float64{100, 1}, 10, 9},
		{[]float64{5, 100, 5}, 12, 4},
		{[]float64{1, 100, 2, 100}, 20, 8.5},
		{[]float64{100}, inf, inf},
		{[]float64{100}, 10, inf},
		{nil, 10, inf},
	} {
		if got := fairShare(append([]float64(nil), c.demands...), c.limit); got != c.want {
			t.Errorf("fairShare(%v, %v) = %v, want %v", c.demands, c.limit, got, c.want)
		}
	}
}

// offer offers the requests of the clients over a second of the rig's
// clock, each client's evenly spread, the clients' staggered, and returns
// how many of each it admitted.
func offer(r *rig, perClient map[string]int) map[string]int {
	type arrival struct {
		at  time.Duration
		key string
	}
	keys := slices.Sorted(maps.Keys(perClient))
	var arrivals []arrival
	for j, key := range keys {
		n := perClient[key]
		for i := range n {
			at := (float64(i) + float64(j+1)/float64(len(keys))) / float64(n)
			arrivals = append(arrivals, arrival{time.Duration(at * float64(time.Second)), key})
		}
	}
	slices.SortFunc(arrivals, func(a, b arrival) int { return cmp.Or(cmp.Compare(a.at, b.at), strings.Compare(a.key, b.key)) })
	start := time.Now()
	admitted := map[string]int{}
	for _, a := range arrivals {
		if d := time.Until(start.Add(a.at)); d > 0 {
			time.Sleep(d)
		}
		if r.th.Admit(Request{Key: a.key}).Admitted {
			admitted[a.key]++
			r.lat.Observe(0.01)
		}
	}
	if d := time.Until(start.Add(time.Second)); d > 0 {
		time.Sleep(d)
	}
	return admitted
}

// TestThrottleFair checks that, while the throttle limits requests, a
// client asking for more than its fair share gets only that share, and the
// others all they ask for.
func TestThrottleFair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 350})
		perClient := map[string]int{"heavy": 1000}
		for i := range 50 {
			perClient[fmt.Sprintf("light%d", i)] = 4
		}
		offer(r, perClient)
		rep := r.th.Step()
		// The light clients ask for 200 of the 315 requests per second the
		// shares add up to, 90% of the limit: the heavy one gets the other 115.
		if !near(rep.Share, 115) {
			t.Fatalf("share: %+v, want 115", rep)
		}
		for range 2 {
			admitted := offer(r, perClient)
			rep = r.th.Step()
			light := 0
			for key, n := range admitted {
				if key != "heavy" {
					light += n
				}
			}
			if light < 196 || admitted["heavy"] < 110 || admitted["heavy"] > 150 {
				t.Errorf("admitted %d of the light clients' 200 requests and %d of the heavy one's 1000, want about all 200 and 115", light, admitted["heavy"])
			}
		}
		if v := value(t, r.reg, "overload_client_share", nil); !near(v, 115) {
			t.Errorf("overload_client_share = %v, want 115", v)
		}
		if v := value(t, r.reg, "overload_clients", nil); v != 51 {
			t.Errorf("overload_clients = %v, want 51", v)
		}
		// Clients without requests for 8 Intervals are forgotten, however
		// often the throttle steps: 100 steps in 100ms, which read nothing,
		// then 12 in 1.56s, forget none.
		for range 100 {
			time.Sleep(time.Millisecond)
			r.th.Step()
		}
		for range 12 {
			time.Sleep(130 * time.Millisecond)
			r.th.Step()
		}
		if n := r.th.clients.n.Load(); n != 51 {
			t.Errorf("after 112 steps in 1.66s: %d clients, want 51", n)
		}
		// Once forgotten, the share is uncapped, since the limit covers what
		// they ask for.
		for range 4 {
			time.Sleep(250 * time.Millisecond)
			rep = r.th.Step()
		}
		if n := r.th.clients.n.Load(); n != 0 || !math.IsInf(rep.Share, 1) {
			t.Errorf("after 2.66s without requests: %d clients, share %v, want none, +Inf", n, rep.Share)
		}
	})
}

// TestThrottleMaxClients checks that clients beyond MaxClients are routed
// to overflow buckets, counted in overload_clients_overflow_total, and capped.
func TestThrottleMaxClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 100, MaxClients: 10})
		perClient := map[string]int{}
		for i := range 20 {
			perClient[fmt.Sprintf("c%d", i)] = 20
		}
		offer(r, perClient)
		rep := r.th.Step()
		if n := r.th.clients.n.Load(); n != 10 || math.IsInf(rep.Share, 1) || rep.Share <= 0 || rep.Share > 90.0/11+0.5 {
			t.Errorf("%d clients, share %v, want 10 and finite share <= %v", n, rep.Share, 90.0/11)
		}
		if ov := value(t, r.reg, "overload_clients_overflow_total", nil); ov == 0 {
			t.Errorf("overload_clients_overflow_total = %v, want > 0", ov)
		}
	})
}

// TestThrottlePriorities checks that Critical requests are always admitted,
// that Low ones are shed for an Interval after a Normal one is, and not
// during the first Interval of a throttle, before it shed any Normal one.
func TestThrottlePriorities(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !(Low < Normal && Normal < Critical) {
			t.Fatalf("priority order: Low=%d Normal=%d Critical=%d, want Low < Normal < Critical", Low, Normal, Critical)
		}
		if (Request{}).Priority != Normal {
			t.Fatalf("zero Request priority = %v, want Normal", (Request{}).Priority)
		}

		r := newRig(t, ThrottleConfig{MaxLimit: 100})
		time.Sleep(60 * time.Millisecond)
		if !r.th.Admit(Request{Priority: Low}).Admitted {
			t.Error("Low request shed with tokens in the bucket, before any Normal one was")
		}

		r = newRig(t, ThrottleConfig{MaxLimit: 100})
		if dec := r.th.Admit(Request{}); dec.Admitted || dec.Reason != ReasonLimit {
			t.Fatalf("Normal request from empty bucket: %+v, want shed ReasonLimit", dec)
		}
		time.Sleep(100 * time.Millisecond)
		if dec := r.th.Admit(Request{Priority: Low}); dec.Admitted || dec.Reason != ReasonPriority {
			t.Errorf("Low request 100ms after Normal shed: %+v, want shed ReasonPriority", dec)
		}
		if !r.th.Admit(Request{}).Admitted {
			t.Error("Normal request shed with tokens in the bucket")
		}
		time.Sleep(200 * time.Millisecond)
		if !r.th.Admit(Request{Priority: Low}).Admitted {
			t.Error("Low request shed an Interval after the last Normal one was")
		}
		var rep Report
		for range defaultFusePolicy.Melts {
			rep = r.run(t, 1000, 500, 0.2)
		}
		if !rep.Blown {
			t.Fatalf("%+v, want the fuse blown", rep)
		}
		for range 100 {
			if !r.th.Admit(Request{Priority: Critical}).Admitted {
				t.Fatal("Critical request shed")
			}
		}
	})
}

// TestWrapClassify checks that Wrap admits requests as Classify describes
// them.
func TestWrapClassify(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 1, Classify: func(req *http.Request) Request {
			if req.URL.Path == "/healthz" {
				return Request{Priority: Critical}
			}
			return Request{Key: req.Header.Get("X-Client")}
		}})
		h := r.th.Wrap(http.NotFoundHandler())
		statuses := map[string]int{}
		for range 10 {
			for _, path := range []string{"/healthz", "/work"} {
				w := &statusWriter{h: http.Header{}}
				req, _ := http.NewRequest("GET", path, nil)
				req.Header.Set("X-Client", "a")
				h.ServeHTTP(w, req)
				statuses[fmt.Sprint(path, " ", w.status)]++
			}
		}
		if statuses["/healthz 404"] != 10 || statuses["/work 503"] < 9 {
			t.Errorf("statuses %v, want every /healthz passed through, /work shed", statuses)
		}
		if n := r.th.clients.n.Load(); n != 1 {
			t.Errorf("%d clients, want 1", n)
		}
	})
}

// TestAdmitConcurrent admits requests of many clients and priorities from
// several goroutines, a set number each, while the throttle steps, evicts
// idle clients and recomputes the fair share, and the registry is scraped,
// for the race detector. Half the goroutines record slow requests, so some
// step reads a hot p99 and cuts the limit, which caps the fair share; once
// only the fast ones run, the limit rightly goes back to unlimited, so the
// test checks every step's.
func TestAdmitConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		lat := notch.Must(reg.Scope().Histogram("http_server_request_duration_seconds", "", notch.DefaultBuckets()))
		th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
			Heuristics: []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1}},
			Throughput: HTTPThroughput(),
			MinLimit:   1000,
			MaxClients: 50,
		}))
		step := func() float64 {
			time.Sleep(th.cfg.Interval)
			return th.Step().Limit
		}
		keys := make([]string, 100)
		for i := range keys {
			keys[i] = fmt.Sprint("client", i)
		}
		th.Step()
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Go(func() {
				for i := range 2000 {
					if th.Admit(Request{Key: keys[(i*7+g)%(len(keys)-g*10)], Priority: Priority(i%4 - 1)}).Admitted {
						lat.Observe(float64(g%2) * 0.2)
					}
				}
			})
		}
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		cut := false
		for running := true; running; {
			select {
			case <-done:
				running = false
			default:
			}
			cut = cut || !math.IsInf(step(), 1)
			reg.AppendText(nil)
		}
		cut = cut || !math.IsInf(step(), 1)
		if !cut {
			t.Error("the limit never dropped under a hot p99")
		}
		if n := th.clients.n.Load(); n < 0 || n > 50 {
			t.Errorf("%d clients tracked, want at most 50", n)
		}
	})
}

// TestThrottleAnonymous checks that the requests without a Key are one
// anonymous client's: a flood of them can't crowd out a client with a key,
// while alone they aren't capped below the limit.
func TestThrottleAnonymous(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 40})
		perClient := map[string]int{"": 1000, "a": 10}
		offer(r, perClient)
		// The shares add up to 36: client a asks for 10, the anonymous client
		// gets the other 26.
		if rep := r.th.Step(); !near(rep.Share, 26) {
			t.Fatalf("%+v, want a share of 26", rep)
		}
		for range 2 {
			admitted := offer(r, perClient)
			r.th.Step()
			if admitted["a"] < 9 || admitted[""] > 35 {
				t.Errorf("admitted %d of client a's 10 requests and %d of the anonymous flood, want about 10 and 26", admitted["a"], admitted[""])
			}
		}
		// Alone, the anonymous client gets the whole limit.
		offer(r, map[string]int{"": 1000})
		if rep := r.th.Step(); !math.IsInf(rep.Share, 1) {
			t.Fatalf("%+v, want the share uncapped", rep)
		}
		if admitted := offer(r, map[string]int{"": 1000}); admitted[""] < 39 {
			t.Errorf("admitted %d of the anonymous client's requests, want 40", admitted[""])
		}
	})
}

// TestThrottleRefund checks that a request its client's share admits but
// the throttle's limit sheds doesn't spend the client's share.
func TestThrottleRefund(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{MaxLimit: 100})
		r.th.clients.share.Store(math.Float64bits(10))
		r.th.clients.interval.Store(intervalOf(10))
		// The bucket starts empty: the limit sheds them all.
		for range 10 {
			if r.th.Admit(Request{Key: "a"}).Admitted {
				t.Fatal("admitted from an empty bucket")
			}
		}
		time.Sleep(60 * time.Millisecond)
		if !r.th.Admit(Request{Key: "a"}).Admitted {
			t.Error("shed once the bucket has a token: the shed requests spent the client's share")
		}
		if v := r.th.shed[priorityIndex(Normal)][reasonIndex(ReasonLimit)].load(); v != 10 {
			t.Errorf("%d shed by the limit, want 10", v)
		}
	})
}

func TestFairShareRisingClampsDebt(t *testing.T) {
	cs := newClients(100, 2*time.Second)
	// Step 1: cap share very low (2 rps -> interval 500ms, tol 1s).
	for range 10 {
		cs.allow("a", 0)
		cs.allow("b", 0)
	}
	share := cs.step(1.0, 4.0, 0)
	if math.IsInf(share, 1) {
		t.Fatalf("expected capped share, got %v", share)
	}
	// Client a spends its quota, accumulating tat far ahead.
	for range 5 {
		cs.allow("a", 0)
	}
	// Step 2: limit rises sharply so share jumps to 200 rps (interval 5ms).
	for range 400 {
		cs.allow("a", int64(250*time.Millisecond))
		cs.allow("b", int64(250*time.Millisecond))
	}
	now := int64(250 * time.Millisecond)
	share = cs.step(0.25, 400.0, now)
	if share < 100 {
		t.Fatalf("expected raised share, got %v", share)
	}
	// Client a must be clamped and able to admit promptly after one interval.
	if _, _, ok := cs.allow("a", now+int64(20*time.Millisecond)); !ok {
		t.Error("client a remained locked out after fair share rose")
	}
}

func TestFairShareNewKeyRotatingBurst(t *testing.T) {
	cs := newClients(100, 2*time.Second)
	cs.share.Store(math.Float64bits(4))
	cs.interval.Store(intervalOf(4)) // 250ms
	cs.tolerance.Store(int64(time.Second))
	// A brand-new key created while capped starts at tat = t + tol, so it
	// gets 1 request immediately and cannot burst 4x by rotating keys.
	if _, _, ok := cs.allow("rot-1", 0); !ok {
		t.Fatal("first request of new key shed")
	}
	if _, _, ok := cs.allow("rot-1", 0); ok {
		t.Error("second immediate request of new key admitted while capped, want shed")
	}
}

func TestFairShareMapShrink(t *testing.T) {
	cs := newClients(2000, time.Second)
	// Populate one shard past 64 keys.
	for i := range 500 {
		cs.allow(fmt.Sprintf("churn-%d", i), 0)
	}
	cs.step(1.0, 1000, 0)
	if cs.n.Load() != 500 {
		t.Fatalf("clients = %d, want 500", cs.n.Load())
	}
	// Evict all after idle timeout and verify peak resets after shrink.
	cs.step(2.0, 1000, int64(2*time.Second))
	if cs.n.Load() != 0 {
		t.Fatalf("clients after eviction = %d, want 0", cs.n.Load())
	}
	for i := range cs.shards {
		s := &cs.shards[i]
		s.mu.Lock()
		if len(s.m) != 0 {
			t.Errorf("shard %d len = %d, want 0", i, len(s.m))
		}
		s.mu.Unlock()
	}
}
