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
	buf, err := e.AppendRequest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() { buf, _ = e.AppendRequest(context.Background(), buf[:0]) }); n != 0 {
		t.Errorf("AppendRequest: %v allocations, want 0", n)
	}

	// A large histogram followed alphabetically by a small histogram must not
	// discard and reallocate the Counts scratch buffer on every export.
	mixed := notch.NewRegistry()
	largeBounds := notch.LinearBuckets(1, 1, largeStateOrder+64)
	notch.Must(mixed.Scope().Histogram("a_large", "", largeBounds)).Observe(1)
	notch.Must(mixed.Scope().Histogram("z_small", "", notch.DefaultBuckets())).Observe(1)
	em := mustExporter(t, mixed, Config{})
	mbuf, err := em.AppendRequest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(20, func() { mbuf, _ = em.AppendRequest(context.Background(), mbuf[:0]) }); n != 0 {
		t.Errorf("AppendRequest mixed large/small histograms: %v allocations, want 0", n)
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
	nh := notch.Must(s.HistogramVec("nh", "", []string{"method"}, nil, notch.WithNativeBuckets(), notch.WithIdleTimeout(time.Hour))).With("Get")
	for _, v := range []float64{0, 0.5, 1, 2, -3, 1e-9, 1e9} {
		nh.Observe(v)
	}
	notch.Must(s.Histogram("nhb", "", notch.DefaultBuckets(), notch.WithNativeBucketFactor(1.2), notch.WithoutStripes())).Observe(0.3)
	// Exemplars, recorded again before every encoding, so delta encodings
	// send them.
	tc := notch.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}}
	exc := notch.Must(s.Counter("exc_total", "", notch.WithExemplars()))
	exf := notch.Must(s.FloatCounter("exf_total", "", notch.WithExemplars()))
	exh := notch.Must(s.Histogram("exh", "", notch.DefaultBuckets(), notch.WithExemplars()))
	exn := notch.Must(s.Histogram("exn", "", nil, notch.WithNativeBuckets(), notch.WithExemplars()))
	r.Scope().OnCollect(func(context.Context) {
		exc.AddWithExemplar(1, tc)
		exf.AddWithExemplar(1, tc)
		exh.ObserveWithExemplar(0.3, tc)
		exn.ObserveWithExemplar(0.3, tc)
	})
	gv := notch.Must(s.GaugeVec("gv", "", []string{"k"}, notch.WithMaxSeries(1)))
	gv.With("a").Set(1)
	gv.With("b").Set(1)
	if _, err := s.GaugeFunc("gf", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CounterFunc("cf_total", "", func(context.Context) float64 { return 1 }); err != nil {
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
			buf, err := e.AppendRequest(b.Context(), nil)
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf, _ = e.AppendRequest(context.Background(), buf[:0])
			}
		})
	}
}

// BenchmarkExport measures an export, with the HTTP client's work but
// without a network.
func BenchmarkExport(b *testing.B) {
	r := benchRegistry()
	for _, tc := range []struct {
		name        string
		compression Compression
	}{
		{"Plain", CompressionNone},
		{"Gzip", CompressionGzip},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e := mustExporter(b, r, Config{
				Compression: tc.compression,
				Transport:   &stubTransport{status: http.StatusOK},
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
