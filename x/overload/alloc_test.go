// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/internal/race"
)

// TestAdmitAllocations checks that the per-request paths don't allocate:
// admission while unlimited, admitted and shed, of a known client or of any
// priority, with a capped fair share or not, and once the throttle stopped
// stepping, the shed response in each protocol, of any codec and case, and
// Wrap with Classify and of OPTIONS requests.
func TestAdmitAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector allocates")
	}
	check := func(name string, fn func()) {
		t.Helper()
		if n := testing.AllocsPerRun(1000, fn); n != 0 {
			t.Errorf("%s: %v allocations, want 0", name, n)
		}
	}
	r := newRig(t, ThrottleConfig{})
	check("Allow unlimited", func() { r.th.Allow() })
	r.run(t, 1000, 500, 0.2)
	check("Allow limited", func() {
		r.c.Add(time.Millisecond)
		r.th.Allow()
	})
	check("Allow shed", func() { r.th.Allow() })
	h := r.th.Wrap(http.NotFoundHandler())
	w := &statusWriter{h: http.Header{}}
	req, _ := http.NewRequest("GET", "/", nil)
	check("Wrap shed", func() { h.ServeHTTP(w, req) })
	for _, ct := range []string{"application/grpc+proto", "Application/GRPC", "application/grpc+msgpack", "application/grpc-web", "application/connect+proto"} {
		rpcReq, _ := http.NewRequest("POST", "/greet.v1.GreetService/Greet", nil)
		rpcReq.Header.Set("Content-Type", ct)
		check("Wrap shed "+ct, func() { h.ServeHTTP(w, rpcReq) })
	}
	req, _ = http.NewRequest("POST", "/greet.v1.GreetService/Greet", nil)
	req.Header.Set("Content-Type", "application/proto")
	req.Header.Set("Connect-Protocol-Version", "1")
	check("Wrap shed Connect unary", func() { h.ServeHTTP(w, req) })
	req, _ = http.NewRequest("GET", "/greet.v1.GreetService/Greet?encoding=proto&message=&connect=v1", nil)
	check("Wrap shed Connect GET", func() { h.ServeHTTP(w, req) })

	r = newRig(t, ThrottleConfig{MaxLimit: 1e9, Classify: func(req *http.Request) Request {
		return Request{Key: req.Header.Get("X-Client"), Priority: Low}
	}})
	perClient := map[string]int{"a": 10, "b": 1000}
	offer(r, perClient)
	r.th.Step()
	r.th.stepMu.Lock()
	r.th.setLimit(r.c.Now(), 100)
	r.th.stepMu.Unlock()
	offer(r, perClient)
	if rep := r.th.Step(); math.IsInf(rep.Share, 1) {
		t.Fatalf("%+v, want a capped share", rep)
	}
	check("Admit with a key", func() { r.th.Admit(Request{Key: "b"}) })
	check("Admit anonymous", func() { r.th.Admit(Request{}) })
	check("Admit Low", func() { r.th.Admit(Request{Priority: Low}) })
	check("Admit Critical", func() { r.th.Admit(Request{Priority: Critical}) })
	check("Admit refunded", func() {
		r.c.Add(time.Millisecond)
		for range 20 {
			r.th.Admit(Request{Key: "a"})
		}
	})
	h = r.th.Wrap(http.NotFoundHandler())
	req, _ = http.NewRequest("GET", "/", nil)
	req.Header.Set("X-Client", "b")
	check("Wrap with Classify", func() { h.ServeHTTP(w, req) })
	h = r.th.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req, _ = http.NewRequest("OPTIONS", "/", nil)
	check("Wrap OPTIONS", func() { h.ServeHTTP(w, req) })
	r.c.Add(time.Duration(r.th.openAfter) + time.Nanosecond)
	check("Admit without steps", func() { r.th.Admit(Request{Key: "b"}) })
}

// TestObserveAllocations checks that an observation of a server's
// heuristics doesn't allocate once its buffers have grown, with native
// histograms too, whose series have different schemas.
func TestObserveAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector allocates")
	}
	reg := notch.NewRegistry()
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(reg.Scope()); err != nil {
		t.Fatal(err)
	}
	lat := notch.Must(reg.Scope().HistogramVec("http_server_request_duration_seconds", "", []string{"route"}, notch.DefaultBuckets()))
	lat.With("/a").Observe(0.1)
	lat.With("/b").Observe(0.2)
	wait := notch.Must(reg.Scope().Histogram("wait_seconds", "", notch.DefaultBuckets()))
	workers := notch.Must(reg.Scope().IntGauge("workers", ""))
	active := notch.Must(reg.Scope().IntGauge("http_server_active_requests", ""))
	native := notch.Must(reg.Scope().Tagged(notch.Labels{"pool": "db"}).HistogramVec("queue_wait_seconds", "", []string{"queue"}, nil, notch.WithNativeBuckets(0, 4)))
	nativeValues := []float64{1e-4, 0.003, 0.1, 2, 50, -1, 0}
	observeNative := func() {
		for _, v := range nativeValues {
			native.With("wide").Observe(v)
			native.With("narrow").Observe(0.1 + v/1e6)
		}
	}
	observeNative()
	hs := append(ServerHeuristics(time.Second),
		Heuristic{Name: "gc_cpu", Signal: Ratio(Rate("go_cpu_classes_gc_total_cpu_seconds_total"), Rate("go_cpu_classes_total_cpu_seconds_total")), Threshold: 1},
		Heuristic{Name: "route", Signal: Mean("http_server_request_duration_seconds").Where(notch.Labels{"route": "/b"}), Threshold: 1},
		ConcurrencyHeuristic(time.Second, 20),
		Heuristic{Name: "native", Signal: Quantile("queue_wait_seconds", 0.9), Threshold: 1},
		Heuristic{Name: "narrow", Signal: Quantile("queue_wait_seconds", 0.5).Where(notch.Labels{"pool": "db", "queue": "narrow"}), Threshold: 1},
		Heuristic{Name: "native count", Signal: Rate("queue_wait_seconds_count"), Threshold: 1},
		Heuristic{Name: "native le", Signal: Rate("queue_wait_seconds_bucket").Where(notch.Labels{"le": "+Inf"}), Threshold: 1},
	)
	hs = append(hs, SaturationHeuristics(time.Second, "wait_seconds", "workers")[:2]...)
	o := notch.Must(newObserver(reg, hs...))
	now := time.Now()
	for range 3 {
		now = now.Add(time.Second)
		o.Observe(now)
	}
	if n := testing.AllocsPerRun(100, func() {
		now = now.Add(time.Second)
		lat.With("/b").Observe(0.2)
		wait.Observe(0.01)
		workers.Add(1)
		active.Add(1)
		observeNative()
		o.Observe(now)
	}); n != 0 {
		t.Errorf("Observe: %v allocations, want 0", n)
	}
}
