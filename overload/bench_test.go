// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
)

// BenchmarkAllow measures admission from all the benchmark's goroutines at
// once: while unlimited, admitting under a limit that's never reached, and
// shedding.
func BenchmarkAllow(b *testing.B) {
	for _, c := range []struct {
		name  string
		limit float64
	}{
		{"Unlimited", math.Inf(1)},
		{"Admit", 1e12},
		{"Shed", 1},
	} {
		b.Run(c.name, func(b *testing.B) {
			th := notch.Must(NewThrottle(notch.NewRegistry().Scope(), ThrottleConfig{Throughput: HTTPThroughput(), Interval: time.Hour}))
			th.stepMu.Lock()
			th.setLimit(time.Now(), c.limit)
			th.stepMu.Unlock()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					th.Allow()
				}
			})
		})
	}
}

// BenchmarkAdmit measures admission of keyed requests from all the
// benchmark's goroutines, under a capped fair share, against Allow.
func BenchmarkAdmit(b *testing.B) {
	for _, keys := range []int{0, 1, 1000} {
		b.Run(fmt.Sprintf("Keys=%d", keys), func(b *testing.B) {
			th := notch.Must(NewThrottle(notch.NewRegistry().Scope(), ThrottleConfig{Throughput: HTTPThroughput(), MaxLimit: 1e12, Interval: time.Hour}))
			names := make([]string, max(keys, 1))
			for i := range names {
				names[i] = fmt.Sprint("client", i)
			}
			th.clients.share.Store(math.Float64bits(1e12))
			th.clients.interval.Store(intervalOf(1e12))
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					req := Request{}
					if keys > 0 {
						req.Key = names[i%len(names)]
					}
					th.Admit(req)
					i++
				}
			})
		})
	}
}

// BenchmarkWrapShed measures Wrap's answer to a request it sheds, in each
// protocol's format.
func BenchmarkWrapShed(b *testing.B) {
	for _, c := range []struct {
		name    string
		header  http.Header
		method  string
		rawPath string
	}{
		{"HTTP", http.Header{}, "GET", "/"},
		{"GRPC", http.Header{"Content-Type": {"application/grpc+proto"}}, "POST", "/greet.v1.GreetService/Greet"},
		{"GRPCWeb", http.Header{"Content-Type": {"application/grpc-web+proto"}}, "POST", "/greet.v1.GreetService/Greet"},
		{"ConnectUnary", http.Header{"Content-Type": {"application/proto"}, "Connect-Protocol-Version": {"1"}}, "POST", "/greet.v1.GreetService/Greet"},
		{"ConnectStream", http.Header{"Content-Type": {"application/connect+proto"}}, "POST", "/greet.v1.GreetService/Greet"},
	} {
		b.Run(c.name, func(b *testing.B) {
			th := notch.Must(NewThrottle(notch.NewRegistry().Scope(), ThrottleConfig{Throughput: HTTPThroughput(), Interval: time.Hour}))
			th.stepMu.Lock()
			th.setLimit(time.Now(), 1e-9)
			th.stepMu.Unlock()
			h := th.Wrap(http.NotFoundHandler())
			req, err := http.NewRequest(c.method, c.rawPath, nil)
			if err != nil {
				b.Fatal(err)
			}
			req.Header = c.header
			w := &statusWriter{h: http.Header{}}
			b.ReportAllocs()
			for b.Loop() {
				h.ServeHTTP(w, req)
			}
		})
	}
}

// BenchmarkWrapAdmit measures Wrap on a request it admits, against the bare
// handler: while unlimited, under a limit, and under a limit with fairness
// by a key that Classify reads from a header.
func BenchmarkWrapAdmit(b *testing.B) {
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, c := range []struct {
		name  string
		wrap  bool
		limit float64
		keyed bool
	}{
		{"Bare", false, 0, false},
		{"Unlimited", true, math.Inf(1), false},
		{"Admit", true, 1e12, false},
		{"AdmitKeyed", true, 1e12, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			var h http.Handler = next
			if c.wrap {
				cfg := ThrottleConfig{Throughput: HTTPThroughput(), MaxLimit: 1e12, Interval: time.Hour}
				if c.keyed {
					cfg.Classify = func(r *http.Request) Request { return Request{Key: r.Header.Get("X-Api-Key")} }
				}
				th := notch.Must(NewThrottle(notch.NewRegistry().Scope(), cfg))
				th.stepMu.Lock()
				th.setLimit(time.Now(), c.limit)
				th.stepMu.Unlock()
				if c.keyed {
					th.clients.share.Store(math.Float64bits(1e12))
					th.clients.interval.Store(intervalOf(1e12))
				}
				h = th.Wrap(next)
			}
			req, err := http.NewRequest("GET", "/", nil)
			if err != nil {
				b.Fatal(err)
			}
			req.Header.Set("X-Api-Key", "client1")
			w := &statusWriter{h: http.Header{}}
			h.ServeHTTP(w, req)
			if w.status != http.StatusNoContent {
				b.Fatalf("status %d, want the request admitted", w.status)
			}
			b.ReportAllocs()
			for b.Loop() {
				h.ServeHTTP(w, req)
			}
		})
	}
}

// BenchmarkObserve measures an observation of ServerHeuristics in a
// registry with the Go runtime collectors and an HTTP latency histogram of
// 50 series: with the default classic buckets, with native buckets too,
// whose quantile it reads from them, and with the request and response
// size histograms of 50 series each that httpmetrics records too, which the
// observation doesn't read. NativeMean replaces the latency quantile
// with a mean. Each series counts observations between the
// observations, so that the quantiles have values.
func BenchmarkObserve(b *testing.B) {
	for _, c := range []struct {
		name   string
		opts   []notch.Option
		unread bool
		mean   bool
	}{
		{"Classic", nil, false, false},
		{"Native", []notch.Option{notch.WithNativeBuckets()}, false, false},
		{"NativeMean", []notch.Option{notch.WithNativeBuckets()}, false, true},
		{"Unread", nil, true, false},
	} {
		b.Run(c.name, func(b *testing.B) {
			reg, observe := benchServer(b, c.opts, c.unread)
			observe()
			hs := []Heuristic{
				{Name: "http_p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15), Threshold: 1},
				{Name: "sched_p99", Signal: Quantile("go_sched_latencies_seconds", 0.99).MinSamples(100), Threshold: 0.5},
			}
			if c.mean {
				hs[0].Signal = Mean("http_server_request_duration_seconds")
			}
			o := notch.Must(newObserver(reg, hs...))
			now := time.Now()
			o.ObserveContext(context.Background(), now)
			b.ReportAllocs()
			for b.Loop() {
				observe()
				now = now.Add(time.Second)
				o.ObserveContext(context.Background(), now)
			}
		})
	}
}

// BenchmarkStep measures a whole step of a throttle with ServerHeuristics
// and HTTPThroughput, on BenchmarkObserve's registry, in virtual time one
// Interval apart, so that every step reads the heuristics rather than
// being skipped. A step allocates the Readings of its Report.
func BenchmarkStep(b *testing.B) {
	for _, c := range []struct {
		name string
		opts []notch.Option
	}{
		{"Classic", nil},
		{"Native", []notch.Option{notch.WithNativeBuckets()}},
	} {
		b.Run(c.name, func(b *testing.B) {
			reg, observe := benchServer(b, c.opts, false)
			now := time.Now()
			th := notch.Must(NewThrottle(reg.Scope(), ThrottleConfig{
				Heuristics: []Heuristic{
					{Name: "http_p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15), Threshold: 1},
					{Name: "sched_p99", Signal: Quantile("go_sched_latencies_seconds", 0.99).MinSamples(100), Threshold: 0.5},
				},
				Throughput: HTTPThroughput(),
				Now:        func() time.Time { return now },
			}))
			b.Cleanup(th.Close)
			observe()
			th.Step()
			b.ReportAllocs()
			for b.Loop() {
				observe()
				now = now.Add(250 * time.Millisecond)
				if th.Step().Skipped {
					b.Fatal("a step one Interval after the last was skipped")
				}
			}
		})
	}
}

// benchServer returns the registry of BenchmarkObserve, with an HTTP
// latency histogram of 50 series registered with opts, and the request and
// response size histograms too if unread is set, and a function that
// observes a latency in each series.
func benchServer(b *testing.B, opts []notch.Option, unread bool) (*notch.Registry, func()) {
	b.Helper()
	reg := notch.NewRegistry()
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		b.Fatal(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(reg.Scope()); err != nil {
		b.Fatal(err)
	}
	lat := notch.Must(reg.Scope().HistogramVec("http_server_request_duration_seconds", "", []string{"route", "code"}, notch.DefaultBuckets(), opts...))
	var series []*notch.Histogram
	for i := range 10 {
		for _, code := range []string{"200", "201", "400", "404", "500"} {
			series = append(series, lat.With(fmt.Sprintf("/route/%d", i), code))
		}
	}
	if unread {
		for _, name := range []string{"http_server_request_body_size_bytes", "http_server_response_body_size_bytes"} {
			size := notch.Must(reg.Scope().HistogramVec(name, "", []string{"route", "code"}, notch.ExponentialBuckets(64, 4, 8)))
			for i := range 10 {
				for _, code := range []string{"200", "201", "400", "404", "500"} {
					size.With(fmt.Sprintf("/route/%d", i), code).Observe(1000)
				}
			}
		}
	}
	return reg, func() {
		for i, s := range series {
			s.Observe(0.001 * float64(i+1))
		}
	}
}
