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
	start := r.c.Now()
	admitted := map[string]int{}
	for _, a := range arrivals {
		r.c.Add(start.Add(a.at).Sub(r.c.Now()))
		if r.th.Admit(Request{Key: a.key}) {
			admitted[a.key]++
			r.lat.Observe(0.01)
		}
	}
	r.c.Add(start.Add(time.Second).Sub(r.c.Now()))
	return admitted
}

// TestThrottleFair checks that, while the throttle limits requests, a
// client asking for more than its fair share gets only that share, and the
// others all they ask for.
func TestThrottleFair(t *testing.T) {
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
		r.c.Add(time.Millisecond)
		r.th.Step()
	}
	for range 12 {
		r.c.Add(130 * time.Millisecond)
		r.th.Step()
	}
	if n := r.th.clients.n.Load(); n != 51 {
		t.Errorf("after 112 steps in 1.66s: %d clients, want 51", n)
	}
	// Once forgotten, the share is uncapped, since the limit covers what
	// they ask for.
	for range 4 {
		r.c.Add(250 * time.Millisecond)
		rep = r.th.Step()
	}
	if n := r.th.clients.n.Load(); n != 0 || !math.IsInf(rep.Share, 1) {
		t.Errorf("after 2.66s without requests: %d clients, share %v, want none, +Inf", n, rep.Share)
	}
}

// TestThrottleMaxClients checks that the clients the throttle has no room
// for share one client's fair share.
func TestThrottleMaxClients(t *testing.T) {
	r := newRig(t, ThrottleConfig{MaxLimit: 100, MaxClients: 10})
	perClient := map[string]int{}
	for i := range 20 {
		perClient[fmt.Sprintf("c%d", i)] = 20
	}
	offer(r, perClient)
	rep := r.th.Step()
	// 10 tracked clients and the overflow one ask for 20 and 200 requests
	// per second: 11 shares of 90.
	if n := r.th.clients.n.Load(); n != 10 || !near(rep.Share, 90.0/11) {
		t.Errorf("%d clients, share %v, want 10 and %v", n, rep.Share, 90.0/11)
	}
}

// TestThrottlePriorities checks that Critical requests are always admitted,
// that Low ones are shed for an Interval after a Normal one is, and not
// during the first Interval of a throttle, before it shed any Normal one.
func TestThrottlePriorities(t *testing.T) {
	r := newRig(t, ThrottleConfig{MaxLimit: 100})
	r.c.Add(60 * time.Millisecond)
	if !r.th.Admit(Request{Priority: Low}) {
		t.Error("Low request shed with tokens in the bucket, before any Normal one was")
	}

	r = newRig(t, ThrottleConfig{MaxLimit: 100, Fuse: FusePolicy{Melts: 1, Reset: time.Minute}})
	// The bucket starts empty: a Normal request is shed, then Low ones for
	// the Interval, even once tokens are back.
	if r.th.Admit(Request{}) {
		t.Fatal("Normal request admitted from an empty bucket")
	}
	r.c.Add(100 * time.Millisecond)
	if r.th.Admit(Request{Priority: Low}) {
		t.Error("Low request admitted 100ms after a Normal one was shed")
	}
	if !r.th.Admit(Request{}) {
		t.Error("Normal request shed with tokens in the bucket")
	}
	r.c.Add(200 * time.Millisecond)
	if !r.th.Admit(Request{Priority: Low}) {
		t.Error("Low request shed an Interval after the last Normal one was")
	}
	// A blown fuse sheds, but never Critical requests.
	if rep := r.run(t, 1000, 500, 0.2); !rep.Blown {
		t.Fatalf("%+v, want the fuse blown", rep)
	}
	for range 100 {
		if !r.th.Admit(Request{Priority: Critical}) {
			t.Fatal("Critical request shed")
		}
	}
}

// TestWrapClassify checks that Wrap admits requests as Classify describes
// them.
func TestWrapClassify(t *testing.T) {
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
}

// TestAdmitConcurrent admits requests of many clients and priorities from
// several goroutines, a set number each, while the throttle steps, evicts
// idle clients and recomputes the fair share, and the registry is scraped,
// for the race detector. Half the goroutines record slow requests, so some
// step reads a hot p99 and cuts the limit, which caps the fair share; once
// only the fast ones run, the limit rightly goes back to unlimited, so the
// test checks every step's.
func TestAdmitConcurrent(t *testing.T) {
	reg := notch.NewRegistry()
	lat := notch.Must(reg.Scope().Histogram("http_server_request_duration_seconds", "", notch.DefaultBuckets()))
	c := newClock()
	th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
		Heuristics: []Heuristic{{Name: "p99", Signal: Quantile("http_server_request_duration_seconds", 0.99), Threshold: 0.1}},
		Throughput: HTTPThroughput(),
		MinLimit:   1000,
		MaxClients: 50,
		Now:        c.Now,
	}))
	step := func() float64 {
		c.Add(th.cfg.Interval)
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
				if th.Admit(Request{Key: keys[(i*7+g)%(len(keys)-g*10)], Priority: Priority(i % 4)}) {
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
}

// TestThrottleAnonymous checks that the requests without a Key are one
// anonymous client's: a flood of them can't crowd out a client with a key,
// while alone they aren't capped below the limit.
func TestThrottleAnonymous(t *testing.T) {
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
}

// TestThrottleRefund checks that a request its client's share admits but
// the throttle's limit sheds doesn't spend the client's share.
func TestThrottleRefund(t *testing.T) {
	r := newRig(t, ThrottleConfig{MaxLimit: 100})
	r.th.clients.share.Store(math.Float64bits(10))
	r.th.clients.interval.Store(intervalOf(10))
	// The bucket starts empty: the limit sheds them all.
	for range 10 {
		if r.th.Admit(Request{Key: "a"}) {
			t.Fatal("admitted from an empty bucket")
		}
	}
	r.c.Add(60 * time.Millisecond)
	if !r.th.Admit(Request{Key: "a"}) {
		t.Error("shed once the bucket has a token: the shed requests spent the client's share")
	}
	if v := r.th.shed[Normal][shedLimit].load(); v != 10 {
		t.Errorf("%d shed by the limit, want 10", v)
	}
}
