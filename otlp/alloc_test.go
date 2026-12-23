// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/internal/race"
)

func TestEncodeAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	r := allocRegistry(t)
	e := mustExporter(t, r, Config{})
	buf := e.AppendRequest(nil)
	if n := testing.AllocsPerRun(100, func() { buf = e.AppendRequest(buf[:0]) }); n != 0 {
		t.Errorf("AppendRequest: %v allocations, want 0", n)
	}
	buf = e.AppendJSON(buf[:0])
	if n := testing.AllocsPerRun(100, func() { buf = e.AppendJSON(buf[:0]) }); n != 0 {
		t.Errorf("AppendJSON: %v allocations, want 0", n)
	}
	// The two encodings alternate without allocating.
	if n := testing.AllocsPerRun(100, func() {
		buf = e.AppendRequest(buf[:0])
		buf = e.AppendJSON(buf[:0])
	}); n != 0 {
		t.Errorf("AppendRequest and AppendJSON: %v allocations, want 0", n)
	}
}

// TestDeltaEncodeAllocations checks that, once the state of every series
// exists, delta encodings and the commits of exports don't allocate, with
// delta and low memory temporality (which sends the counter funcs and the
// Go collector's counters cumulative).
func TestDeltaEncodeAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	for _, temporality := range []Temporality{Delta, LowMemory} {
		t.Run(temporality.String(), func(t *testing.T) {
			testDeltaEncodeAllocations(t, temporality)
		})
	}
}

func testDeltaEncodeAllocations(t *testing.T, temporality Temporality) {
	r := allocRegistry(t)
	e := mustExporter(t, r, Config{Temporality: temporality})
	export := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.buf, _ = e.enc.encode(context.Background(), e.buf[:0], r, time.Now(), true)
		e.enc.deltas.commit()
	}
	exportJSON := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.buf, _ = e.enc.encodeJSON(context.Background(), e.buf[:0], r, time.Now(), true)
		e.enc.deltas.commit()
	}
	export()
	if n := testing.AllocsPerRun(100, export); n != 0 {
		t.Errorf("export: %v allocations, want 0", n)
	}
	exportJSON()
	if n := testing.AllocsPerRun(100, exportJSON); n != 0 {
		t.Errorf("JSON export: %v allocations, want 0", n)
	}
	buf := e.AppendRequest(nil)
	if n := testing.AllocsPerRun(100, func() { buf = e.AppendRequest(buf[:0]) }); n != 0 {
		t.Errorf("AppendRequest: %v allocations, want 0", n)
	}
	buf = e.AppendJSON(buf[:0])
	if n := testing.AllocsPerRun(100, func() { buf = e.AppendJSON(buf[:0]) }); n != 0 {
		t.Errorf("AppendJSON: %v allocations, want 0", n)
	}
	if n := testing.AllocsPerRun(100, func() {
		export()
		exportJSON()
	}); n != 0 {
		t.Errorf("alternating exports: %v allocations, want 0", n)
	}
}

// allocRegistry returns a registry with a series of every kind, with and
// without stripes, labels, limits and expiry, and the Go collector.
func allocRegistry(t *testing.T) *notch.Registry {
	t.Helper()
	r := notch.NewRegistry()
	s := r.Scope().Sub("app").Tagged(notch.Labels{"service": "api"})
	notch.Must(s.Counter("c_total", "")).Inc()
	notch.Must(s.Counter("cs_total", "", notch.WithStripes(4))).Inc()
	notch.Must(s.FloatCounter("f_total", "Invalid \xff help.")).Add(1)
	notch.Must(s.Gauge("g", "")).Set(1)
	notch.Must(s.IntGauge("ig", "")).Set(-1)
	notch.Must(s.Gauge("g_bytes", "", notch.WithUnit("bytes"))).Set(1)
	notch.Must(s.Gauge("g_items", "", notch.WithUnit("items"))).Set(1)
	notch.Must(s.Histogram("h", "", notch.DefaultBuckets())).Observe(1)
	notch.Must(s.Histogram("hs", "", notch.ExponentialBuckets(1e-6, 2, 30), notch.WithStripes(4))).Observe(1)
	notch.Must(s.CounterVec("cv_total", "", []string{"method", "code"})).With("Get", "ok").Inc()
	notch.Must(s.HistogramVec("hv", "", []string{"method"}, notch.DefaultBuckets(), notch.WithIdleTimeout(time.Hour))).With("Get").Observe(1)
	nh := notch.Must(s.HistogramVec("nh", "", []string{"method"}, nil, notch.WithNativeBuckets(0, 0), notch.WithIdleTimeout(time.Hour))).With("Get")
	for _, v := range []float64{0, 0.5, 1, 2, -3, 1e-9, 1e9} {
		nh.Observe(v)
	}
	notch.Must(s.Histogram("nhb", "", notch.DefaultBuckets(), notch.WithNativeBuckets(1.2, 0), notch.WithStripes(1))).Observe(0.3)
	// Exemplars, recorded again before every encoding, so delta encodings
	// send them.
	tc := notch.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}}
	exc := notch.Must(s.Counter("exc_total", "", notch.WithExemplars()))
	exf := notch.Must(s.FloatCounter("exf_total", "", notch.WithExemplars()))
	exh := notch.Must(s.Histogram("exh", "", notch.DefaultBuckets(), notch.WithExemplars()))
	exn := notch.Must(s.Histogram("exn", "", nil, notch.WithNativeBuckets(0, 0), notch.WithExemplars()))
	r.OnCollect(func(context.Context) {
		exc.AddWithExemplar(1, tc)
		exf.AddWithExemplar(1, tc)
		exh.ObserveWithExemplar(0.3, tc)
		exn.ObserveWithExemplar(0.3, tc)
	})
	gv := notch.Must(s.GaugeVec("gv", "", []string{"k"}, notch.WithMaxSeries(1)))
	gv.With("a").Set(1)
	gv.With("b").Set(1)
	if _, err := s.GaugeFunc("gf", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CounterFunc("cf_total", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(r.Scope()); err != nil {
		t.Fatal(err)
	}
	return r
}

// benchRegistry returns the registry of BenchmarkAppendText in package
// notch: 200 counter series and 20 histograms with the 11 default
// buckets.
func benchRegistry() *notch.Registry {
	r := notch.NewRegistry()
	cv := notch.Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}))
	for i := range 200 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/4), fmt.Sprint(i%4)).Add(uint64(i))
	}
	hv := notch.Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure"}, notch.DefaultBuckets()))
	for i := range 20 {
		hv.With(fmt.Sprintf("/svc/Method%d", i)).Observe(float64(i) / 10)
	}
	return r
}

// benchRegistryLarge returns the registry of BenchmarkAppendTextLarge in
// package notch: 10,000 counter series.
func benchRegistryLarge() *notch.Registry {
	r := notch.NewRegistry()
	cv := notch.Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, notch.WithMaxSeries(0)))
	for i := range 10000 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	return r
}

// BenchmarkEncode compares the OTLP encoding with the text format, on the
// registries of the text format's benchmarks.
func BenchmarkEncode(b *testing.B) {
	for _, tc := range []struct {
		name string
		reg  *notch.Registry
	}{{"", benchRegistry()}, {"Large", benchRegistryLarge()}} {
		b.Run("Text"+tc.name, func(b *testing.B) {
			buf := tc.reg.AppendText(nil)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = tc.reg.AppendText(buf[:0])
			}
		})
		b.Run("OTLP"+tc.name, func(b *testing.B) {
			e := mustExporter(b, tc.reg, Config{})
			buf := e.AppendRequest(nil)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = e.AppendRequest(buf[:0])
			}
		})
		b.Run("OTLPDelta"+tc.name, func(b *testing.B) {
			e := mustExporter(b, tc.reg, Config{Temporality: Delta})
			buf, _ := e.enc.encode(context.Background(), nil, tc.reg, time.Now(), true)
			e.enc.deltas.commit()
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf, _ = e.enc.encode(context.Background(), buf[:0], tc.reg, time.Now(), true)
				e.enc.deltas.commit()
			}
		})
		b.Run("JSON"+tc.name, func(b *testing.B) {
			e := mustExporter(b, tc.reg, Config{})
			buf := e.AppendJSON(nil)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = e.AppendJSON(buf[:0])
			}
		})
		b.Run("JSONDelta"+tc.name, func(b *testing.B) {
			e := mustExporter(b, tc.reg, Config{Temporality: Delta})
			buf, _ := e.enc.encodeJSON(context.Background(), nil, tc.reg, time.Now(), true)
			e.enc.deltas.commit()
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf, _ = e.enc.encodeJSON(context.Background(), buf[:0], tc.reg, time.Now(), true)
				e.enc.deltas.commit()
			}
		})
	}
}

// BenchmarkExport measures an export, with the HTTP client's work but
// without a network.
func BenchmarkExport(b *testing.B) {
	r := benchRegistry()
	for _, tc := range []struct{ name, protocol, compression string }{
		{"Plain", "http/protobuf", "none"},
		{"Gzip", "http/protobuf", "gzip"},
		{"JSON", "http/json", "none"},
		{"JSONGzip", "http/json", "gzip"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e := mustExporter(b, r, Config{
				Protocol:    tc.protocol,
				Compression: tc.compression,
				Client:      &http.Client{Transport: &stubTransport{status: http.StatusOK}},
			})
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := e.Export(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
