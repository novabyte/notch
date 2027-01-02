// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bufio"
	"context"
	"math"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/internal/race"
)

type flushHijackStatusWriter struct {
	statusWriter
}

func (w *flushHijackStatusWriter) Flush() {}
func (w *flushHijackStatusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, nil
}

// TestAdmitAllocations checks that the per-request paths don't allocate:
// admission while unlimited, admitted and shed, of a known client or of any
// priority, with a capped fair share or not, and once the throttle stopped
// stepping, the shed response in each protocol, of any codec and case, and
// Wrap with Classify and of OPTIONS requests.
func TestAdmitAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector allocates")
	}
	synctest.Test(t, func(t *testing.T) {
		check := func(name string, fn func()) {
			t.Helper()
			if n := testing.AllocsPerRun(1000, fn); n != 0 {
				t.Errorf("%s: %v allocations, want 0", name, n)
			}
		}
		r := newRig(t, ThrottleConfig{})
		check("Allow unlimited", func() { r.th.Allow() })
		check("Acquire unlimited", func() {
			lease, _ := r.th.Acquire(Request{})
			lease.Done()
		})
		r.run(t, 1000, 500, 0.2)
		r.th.stepMu.Lock()
		r.th.setLimit(time.Now(), 1e9)
		r.th.stepMu.Unlock()
		time.Sleep(time.Millisecond)
		check("Allow limited", func() { r.th.Allow() })
		r.th.stepMu.Lock()
		r.th.setLimit(time.Now(), 1)
		r.th.stepMu.Unlock()
		check("Allow shed", func() { r.th.Allow() })
		check("Acquire shed", func() {
			lease, _ := r.th.Acquire(Request{})
			lease.Done()
		})

		r = newRig(t, ThrottleConfig{MaxLimit: 1e9, Classify: func(req *http.Request) Request {
			return Request{Key: req.Header.Get("X-Client"), Priority: Low}
		}})
		perClient := map[string]int{"a": 10, "b": 1000}
		offer(r, perClient)
		r.th.Step()
		r.th.stepMu.Lock()
		r.th.setLimit(time.Now(), 100)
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
			for range 20 {
				r.th.Admit(Request{Key: "a"})
			}
		})
		h := r.th.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		w := &statusWriter{h: http.Header{}}
		checkMax := func(name string, maxAllocs float64, fn func()) {
			t.Helper()
			if n := testing.AllocsPerRun(1000, fn); n > maxAllocs {
				t.Errorf("%s: %v allocations, want <= %v", name, n, maxAllocs)
			}
		}
		// Wrap admitted allocates 1 wrapWriter per request (not pooled, preventing
		// cross-request writes from leaked handler goroutines).
		openRig := newRig(t, ThrottleConfig{})
		openH := openRig.th.Wrap(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		req, _ := http.NewRequest("GET", "/", nil)
		checkMax("Wrap admitted", 1, func() { openH.ServeHTTP(w, req) })
		fhw := &flushHijackStatusWriter{statusWriter: statusWriter{h: http.Header{}}}
		checkMax("Wrap admitted Flusher+Hijacker", 1, func() { openH.ServeHTTP(fhw, req) })
		// Wrap shed allocates at most 1 packed backing array for response headers
		// across every protocol (avoiding shared mutable global header slices).
		for _, tc := range []struct {
			name   string
			method string
			target string
			ct     string
			hdr    map[string]string
		}{
			{"Wrap shed HTTP", "GET", "/", "", nil},
			{"Wrap shed ConnectUnary", "POST", "/svc/M", "application/json", map[string]string{"Connect-Protocol-Version": "1"}},
			{"Wrap shed ConnectStream", "POST", "/svc/M", "application/connect+proto", nil},
			{"Wrap shed gRPC", "POST", "/svc/M", "application/grpc+proto", nil},
			{"Wrap shed gRPC-Web", "POST", "/svc/M", "application/grpc-web+proto", nil},
			{"Wrap shed gRPC mixed case", "POST", "/svc/M", "APPLICATION/GRPC+PROTO", nil},
			{"Wrap shed OPTIONS", "OPTIONS", "/", "", map[string]string{"Origin": "https://example.com", "Access-Control-Request-Method": "POST"}},
		} {
			rq, _ := http.NewRequest(tc.method, tc.target, nil)
			rq.Header.Set("X-Client", "b")
			if tc.ct != "" {
				rq.Header.Set("Content-Type", tc.ct)
			}
			for k, v := range tc.hdr {
				rq.Header.Set(k, v)
			}
			checkMax(tc.name, 1, func() {
				clear(w.h)
				h.ServeHTTP(w, rq)
			})
		}
		time.Sleep(time.Duration(r.th.openAfter) + time.Nanosecond)
		check("Admit without steps", func() { r.th.Admit(Request{Key: "b"}) })
	})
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
	notch.Must(reg.Scope().GaugeFunc("scalar_probe", "", func(context.Context) float64 { return 1 }))
	native := notch.Must(reg.Scope().Tagged(notch.Labels{"pool": "db"}).HistogramVec("queue_wait_seconds", "", []string{"queue"}, nil, notch.WithNativeMaxBuckets(4)))
	nativeValues := []float64{1e-4, 0.003, 0.1, 2, 50, -1, 0}
	observeNative := func() {
		for _, v := range nativeValues {
			native.With("wide").Observe(v)
			native.With("narrow").Observe(0.1 + v/1e6)
		}
	}
	observeNative()
	hs := append(SaturationHeuristics(time.Second, "wait_seconds", "workers"),
		Heuristic{Name: "http_p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15), Threshold: 1},
		Heuristic{Name: "gc_cpu", Signal: Ratio(Rate("go_cpu_classes_gc_total_cpu_seconds_total"), Rate("go_cpu_classes_total_cpu_seconds_total")), Threshold: 1},
		Heuristic{Name: "route", Signal: Mean("http_server_request_duration_seconds").Where(notch.Labels{"route": "/b"}), Threshold: 1},
		Heuristic{Name: "inflight", Signal: InFlight("http_server_active_requests", "http_server_request_duration_seconds_count", 20), Threshold: 1},
		Heuristic{Name: "native", Signal: Quantile("queue_wait_seconds", 0.9), Threshold: 1},
		Heuristic{Name: "narrow", Signal: Quantile("queue_wait_seconds", 0.5).Where(notch.Labels{"pool": "db", "queue": "narrow"}), Threshold: 1},
		Heuristic{Name: "native count", Signal: Rate("queue_wait_seconds_count"), Threshold: 1},
		Heuristic{Name: "native le", Signal: Rate("queue_wait_seconds_bucket").Where(notch.Labels{"le": "+Inf"}), Threshold: 1},
		Heuristic{Name: "scalar", Signal: Gauge("scalar_probe"), Threshold: 10},
	)
	o := notch.Must(newObserver(reg, hs...))
	now := time.Now()
	for range 3 {
		now = now.Add(time.Second)
		o.ObserveContext(context.Background(), now)
	}
	if n := testing.AllocsPerRun(100, func() {
		now = now.Add(time.Second)
		lat.With("/b").Observe(0.2)
		wait.Observe(0.01)
		workers.Add(1)
		active.Add(1)
		observeNative()
		o.ObserveContext(context.Background(), now)
	}); n != 0 {
		t.Errorf("Observe: %v allocations, want 0", n)
	}
}
