// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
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

// BenchmarkObserve measures an observation of ServerHeuristics in a
// registry with the Go runtime collectors and an HTTP latency histogram of
// 50 series: with the default classic buckets, with native buckets too,
// whose quantile it reads from them, and with the request and response
// size histograms of 50 series each that httpmetrics records too, which the
// observation doesn't read. Each series counts observations between the
// observations, so that the quantiles have values.
func BenchmarkObserve(b *testing.B) {
	for _, c := range []struct {
		name   string
		opts   []notch.Option
		unread bool
	}{
		{"Classic", nil, false},
		{"Native", []notch.Option{notch.WithNativeBuckets(0, 0)}, false},
		{"Unread", nil, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			reg := notch.NewRegistry()
			if err := collectors.RegisterGo(reg.Scope()); err != nil {
				b.Fatal(err)
			}
			if err := collectors.RegisterGoRuntimeMetrics(reg.Scope()); err != nil {
				b.Fatal(err)
			}
			lat := notch.Must(reg.Scope().HistogramVec("http_server_request_duration_seconds", "", []string{"route", "code"}, notch.DefaultBuckets(), c.opts...))
			var series []*notch.Histogram
			for i := range 10 {
				for _, code := range []string{"200", "201", "400", "404", "500"} {
					series = append(series, lat.With(fmt.Sprintf("/route/%d", i), code))
				}
			}
			if c.unread {
				for _, name := range []string{"http_server_request_body_size_bytes", "http_server_response_body_size_bytes"} {
					size := notch.Must(reg.Scope().HistogramVec(name, "", []string{"route", "code"}, notch.ExponentialBuckets(64, 4, 8)))
					for i := range 10 {
						for _, code := range []string{"200", "201", "400", "404", "500"} {
							size.With(fmt.Sprintf("/route/%d", i), code).Observe(1000)
						}
					}
				}
			}
			observe := func() {
				for i, s := range series {
					s.Observe(0.001 * float64(i+1))
				}
			}
			observe()
			o := notch.Must(newObserver(reg, ServerHeuristics(time.Second)...))
			now := time.Now()
			o.Observe(now)
			b.ReportAllocs()
			for b.Loop() {
				observe()
				now = now.Add(time.Second)
				o.Observe(now)
			}
		})
	}
}
