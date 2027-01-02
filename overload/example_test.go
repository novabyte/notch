// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/httpmetrics"
	"github.com/novabyte/notch/overload"
)

// ExampleThrottle steps a throttle after a burst of slow requests: when p99
// latency exceeds the threshold, the throttle cuts its limit.
func ExampleThrottle() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("http_server_request_duration_seconds", "Request latency.", notch.DefaultBuckets()))
	throttle, err := overload.NewThrottle(reg.Scope(), overload.ThrottleConfig{
		Heuristics: []overload.Heuristic{{
			Name:      "p99",
			Signal:    overload.Quantile("http_server_request_duration_seconds", 0.99),
			Threshold: 0.1,
		}},
		Throughput: overload.HTTPThroughput(),
		Interval:   20 * time.Millisecond,
	})
	if err != nil {
		panic(err)
	}
	throttle.Step()
	for range 1000 {
		if throttle.Allow() {
			latency.Observe(0.5)
		}
	}
	time.Sleep(25 * time.Millisecond)
	rep := throttle.Step()
	fmt.Printf("hot=%v limiting=%v\n", rep.Hot, rep.Limit < 1e9)
	// Output: hot=true limiting=true
}

// ExampleThrottle_Wrap protects a server instrumented with httpmetrics,
// a bounded worker semaphore, and the Go runtime collectors. Its health checks
// are Critical, so the throttle never sheds them, and its clients are the API
// keys of their requests.
func ExampleThrottle_Wrap() {
	reg := notch.NewRegistry()
	scope := reg.Scope()
	if err := collectors.RegisterGo(scope); err != nil {
		panic(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(scope); err != nil {
		panic(err)
	}
	wait := notch.Must(scope.Histogram("worker_wait_seconds", "Time requests waited for a worker.", notch.DefaultBuckets()))
	inPool := notch.Must(scope.IntGauge("worker_requests", "Requests waiting for a worker or holding one."))
	workers := make(chan struct{}, 16)
	server := notch.Must(httpmetrics.NewServer(scope, httpmetrics.ServerConfig{}))
	throttle := notch.Must(overload.NewThrottle(scope, overload.ThrottleConfig{
		Heuristics: overload.SaturationHeuristics(100*time.Millisecond, "worker_wait_seconds", "worker_requests"),
		Throughput: overload.HTTPThroughput(),
		Classify: func(r *http.Request) overload.Request {
			if r.URL.Path == "/healthz" {
				return overload.Request{Priority: overload.Critical}
			}
			// Key must come from an authenticated identity or verified peer address,
			// never from an untrusted client header.
			return overload.Request{Key: authenticatedTenant(r)}
		},
	}))
	defer throttle.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go throttle.Run(ctx)

	// Serve /metrics on a separate internal/admin listener, not the public mux.
	adminMux := http.NewServeMux()
	adminMux.Handle("GET /metrics", reg.Handler())
	_ = adminMux

	mux := http.NewServeMux()
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, r *http.Request) {
		inPool.Inc()
		defer inPool.Dec()
		start := time.Now()
		select {
		case workers <- struct{}{}:
			wait.ObserveSince(start)
			defer func() { <-workers }()
		case <-r.Context().Done():
			wait.ObserveSince(start)
			http.Error(w, "canceled", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "hello")
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {})
	ts := httptest.NewServer(throttle.Wrap(server.Wrap(mux)))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/hello")
	if err != nil {
		panic(err)
	}
	resp.Body.Close()
	fmt.Println(resp.Status)
	// Output: 200 OK
}

func authenticatedTenant(*http.Request) string { return "tenant-a" }

// ExampleSaturationHeuristics records the metrics of a server's pool of
// workers that SaturationHeuristics reads: the time each request waited for
// a worker, and the requests waiting for one or holding one. The handler
// reads a bounded request before it waits and releases the worker before
// writing the response, so slow clients hold no worker.
func ExampleSaturationHeuristics() {
	reg := notch.NewRegistry()
	scope := reg.Scope()
	wait := notch.Must(scope.Histogram("worker_wait_seconds", "Time requests waited for a worker.", notch.DefaultBuckets()))
	inPool := notch.Must(scope.IntGauge("worker_requests", "Requests waiting for a worker or holding one."))
	workers := make(chan struct{}, 16)
	process := func(r *http.Request, body []byte) (string, bool) {
		inPool.Inc()
		defer inPool.Dec()
		start := time.Now()
		select {
		case workers <- struct{}{}:
			wait.ObserveSince(start)
		case <-r.Context().Done():
			wait.ObserveSince(start)
			return "", false
		}
		defer func() { <-workers }()
		return fmt.Sprintf("%d bytes\n", len(body)), true
	}
	work := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, "cannot read request", http.StatusBadRequest)
			return
		}
		if reply, ok := process(r, body); ok {
			io.WriteString(w, reply)
		}
	})
	server := notch.Must(httpmetrics.NewServer(scope, httpmetrics.ServerConfig{}))
	throttle := notch.Must(overload.NewThrottle(scope, overload.ThrottleConfig{
		Heuristics: overload.SaturationHeuristics(100*time.Millisecond, "worker_wait_seconds", "worker_requests"),
		Throughput: overload.HTTPThroughput(),
	}))
	defer throttle.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go throttle.Run(ctx)
	ts := httptest.NewServer(throttle.Wrap(server.Wrap(work)))
	defer ts.Close()

	resp, err := http.Post(ts.URL, "text/plain", strings.NewReader("hello"))
	if err != nil {
		panic(err)
	}
	io.Copy(os.Stdout, resp.Body)
	resp.Body.Close()
	for _, h := range overload.SaturationHeuristics(100*time.Millisecond, "worker_wait_seconds", "worker_requests")[:2] {
		fmt.Printf("%s: %v above %v\n", h.Name, h.Signal, h.Threshold)
	}
	// Output:
	// 5 bytes
	// wait_p99: quantile(0.99, worker_wait_seconds) above 0.025
	// pool_inflight: inflight(gauge(worker_requests), rate(worker_wait_seconds_count), 20) above 0.025
}

// ExampleFunc steps a throttle whose heuristic is the length of a queue the
// server keeps, read by a function rather than from a registry: with a nil
// scope, the throttle reads no registry and records nothing.
func ExampleFunc() {
	var queue atomic.Int64
	throttle := notch.Must(overload.NewThrottle(nil, overload.ThrottleConfig{
		Heuristics: []overload.Heuristic{{
			Name:      "queue",
			Signal:    overload.Func(func() (float64, bool) { return float64(queue.Load()), true }),
			Threshold: 100,
		}},
		Interval: 20 * time.Millisecond,
	}))
	throttle.Step()
	for range 500 {
		throttle.Allow()
	}
	queue.Store(200)
	time.Sleep(25 * time.Millisecond)
	rep := throttle.Step()
	fmt.Printf("hot=%v limiting=%v\n", rep.Hot, rep.Limit < 1e9)
	// Output: hot=true limiting=true
}
