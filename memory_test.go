// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"unsafe"
)

// TestSeriesSize keeps a series in the allocator's 112-byte size class on
// 64-bit systems; the next ones are 128 and 144 bytes.
func TestSeriesSize(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("sizes differ on 32-bit systems")
	}
	if n := unsafe.Sizeof(series{}); n != 112 {
		t.Errorf("series takes %d bytes, want 112", n)
	}
}

// TestHandleTypes checks that every handle wraps a series without adding
// to it, so a series converts to its handle and back without an
// allocation, and that the handle types don't convert to each other.
func TestHandleTypes(t *testing.T) {
	handles := []reflect.Type{
		reflect.TypeFor[Counter](),
		reflect.TypeFor[FloatCounter](),
		reflect.TypeFor[Gauge](),
		reflect.TypeFor[IntGauge](),
		reflect.TypeFor[Histogram](),
	}
	for _, h := range handles {
		if f, ok := h.FieldByName("s"); !ok || f.Offset != 0 || h.Size() != unsafe.Sizeof(series{}) {
			t.Errorf("%v isn't a series", h)
		}
		for _, o := range handles {
			if h != o && reflect.PointerTo(h).ConvertibleTo(reflect.PointerTo(o)) {
				t.Errorf("*%v converts to *%v", h, o)
			}
		}
	}
	vecs := []reflect.Type{
		reflect.TypeFor[CounterVec](),
		reflect.TypeFor[FloatCounterVec](),
		reflect.TypeFor[GaugeVec](),
		reflect.TypeFor[IntGaugeVec](),
		reflect.TypeFor[HistogramVec](),
	}
	for _, v := range vecs {
		for _, o := range vecs {
			if v != o && reflect.PointerTo(v).ConvertibleTo(reflect.PointerTo(o)) {
				t.Errorf("*%v converts to *%v", v, o)
			}
		}
	}
}

// heapAlloc returns the bytes allocated on the heap after a full
// collection.
func heapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// nativeLatencies are the observations of each native series in
// BenchmarkSeriesMemory, made before its first reading.
var nativeLatencies []float64

// BenchmarkSeriesMemory reports the heap bytes a registry keeps per series,
// once every series was created and scraped. The label values are created
// before the first reading, so only what the registry keeps counts (it may
// keep references to them).
func BenchmarkSeriesMemory(b *testing.B) {
	const n = 10000
	procedures := make([]string, n)
	codes := make([]string, n)
	names := make([]string, n)
	for i := range n {
		procedures[i] = fmt.Sprintf("/svc/Method%d", i/10)
		codes[i] = fmt.Sprint(200 + i%10)
		names[i] = fmt.Sprintf("requests%d_total", i)
	}
	nativeLatencies = latencies(1000)
	for _, tc := range []struct {
		name   string
		series int
		create func(r *Registry, n int)
	}{
		{"CounterVec", n, func(r *Registry, n int) {
			v := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}))
			for i := range n {
				v.With(procedures[i], codes[i]).Inc()
			}
		}},
		{"CounterVecOneLabel", n, func(r *Registry, n int) {
			v := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure"}))
			for i := range n {
				v.With(names[i]).Inc()
			}
		}},
		{"GaugeVec", n, func(r *Registry, n int) {
			v := Must(r.Scope().GaugeVec("in_flight", "In flight.", []string{"procedure", "code"}))
			for i := range n {
				v.With(procedures[i], codes[i]).Set(1)
			}
		}},
		{"CounterVecIdle", n, func(r *Registry, n int) {
			v := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithIdleTimeout(1<<40)))
			for i := range n {
				v.With(procedures[i], codes[i]).Inc()
			}
		}},
		// Counters without labels, one family each, so the family's
		// memory counts too.
		{"Counter", n, func(r *Registry, n int) {
			for i := range n {
				Must(r.Scope().Counter(names[i], "Requests.")).Inc()
			}
		}},
		{"HistogramVecStriped", 1000, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, DefaultBuckets(), WithStripes(16)))
			for i := range n {
				v.With(procedures[i], codes[i]).Observe(0.1)
			}
		}},
		// The default for a labeled family: up to 4 stripes.
		{"HistogramVecDefault", 1000, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, DefaultBuckets()))
			for i := range n {
				v.With(procedures[i], codes[i]).Observe(0.1)
			}
		}},
		{"HistogramVecUnstriped", n, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, DefaultBuckets(), WithStripes(1)))
			for i := range n {
				v.With(procedures[i], codes[i]).Observe(0.1)
			}
		}},
		// Exemplars in every slot: one per counter, one per bucket.
		{"CounterVecExemplars", n, func(r *Registry, n int) {
			v := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithExemplars()))
			tc := TraceContext{TraceID: [16]byte{1}}
			for i := range n {
				v.With(procedures[i], codes[i]).AddWithExemplar(1, tc)
			}
		}},
		{"HistogramVecUnstripedExemplars", n, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, DefaultBuckets(), WithStripes(1), WithExemplars()))
			tc := TraceContext{TraceID: [16]byte{1}}
			for i := range n {
				h := v.With(procedures[i], codes[i])
				for _, b := range DefaultBuckets() {
					h.ObserveWithExemplar(b, tc)
				}
				h.ObserveWithExemplar(100, tc)
			}
		}},
		// Native buckets with 1,000 request latencies per series, from
		// about 1ms to 9s: about 100 buckets in 3 chunks at schema 3.
		{"HistogramVecNative", 1000, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, nil, WithNativeBuckets(0, 0), WithStripes(1)))
			for i := range n {
				h := v.With(procedures[i], codes[i])
				for _, l := range nativeLatencies {
					h.Observe(l)
				}
			}
		}},
		{"HistogramVecNativeStriped", 1000, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, nil, WithNativeBuckets(0, 0), WithStripes(16)))
			for i := range n {
				h := v.With(procedures[i], codes[i])
				for _, l := range nativeLatencies {
					h.Observe(l)
				}
			}
		}},
		// One observation each, so one chunk.
		{"HistogramVecNativeOne", n, func(r *Registry, n int) {
			v := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure", "code"}, nil, WithNativeBuckets(0, 0), WithStripes(1)))
			for i := range n {
				v.With(procedures[i], codes[i]).Observe(0.1)
			}
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var perSeries float64
			for b.Loop() {
				before := heapAlloc()
				r := NewRegistry(WithDefaultMaxSeries(0))
				tc.create(r, tc.series)
				_ = r.AppendText(nil)
				after := heapAlloc()
				perSeries = (float64(after) - float64(before)) / float64(tc.series)
				runtime.KeepAlive(r)
			}
			b.ReportMetric(perSeries, "B/series")
		})
	}
	runtime.KeepAlive(procedures)
	runtime.KeepAlive(nativeLatencies)
	runtime.KeepAlive(codes)
	runtime.KeepAlive(names)
}

// TestCellsAligned checks that each stripe of a striped series starts on a
// cache line of its own, whatever its layout, and that its exemplar slots
// follow its cells. Objects of most sizes start on a cache line only now
// and then, so it checks many series of each layout.
func TestCellsAligned(t *testing.T) {
	s := NewRegistry().Scope()
	k := []string{"k"}
	for _, tc := range []struct {
		name string
		with func(v string) *series
	}{
		{"counter", vecSeries(Must(s.CounterVec("a_total", "", k, WithStripes(2))))},
		{"counter with exemplars", vecSeries(Must(s.CounterVec("b_total", "", k, WithStripes(4), WithExemplars())))},
		{"float counter with exemplars", vecSeries(Must(s.FloatCounterVec("c_total", "", k, WithStripes(2), WithExemplars())))},
		{"histogram", vecSeries(Must(s.HistogramVec("d", "", k, DefaultBuckets(), WithStripes(4))))},
		{"native histogram with exemplars", vecSeries(Must(s.HistogramVec("e", "", k, []float64{1}, WithNativeBuckets(0, 0), WithExemplars(), WithStripes(2))))},
		{"native histogram with more exemplars", vecSeries(Must(s.HistogramVec("f", "", k, []float64{1, 2, 3}, WithNativeBuckets(0, 0), WithExemplars(), WithStripes(8))))},
	} {
		for i := range 64 {
			ser := tc.with(strconv.Itoa(i))
			c, f := ser.cells, ser.fam
			stride := cellWords
			if f.kind == kindHistogram {
				stride = f.histStride
			}
			if len(c) != f.nstripes*stride || cap(c)-len(c) != exemplarSlots(&f.desc)*exemplarWords {
				t.Fatalf("%s: %d cells with room for %d words, want %d and %d", tc.name, len(c), cap(c)-len(c), f.nstripes*stride, exemplarSlots(&f.desc)*exemplarWords)
			}
			for j := 0; j < len(c); j += stride {
				if addr := uintptr(unsafe.Pointer(&c[j])); addr%cacheLine != 0 {
					t.Fatalf("%s: stripe %d of series %d at %#x, not on a cache line", tc.name, j/stride, i, addr)
				}
			}
		}
	}
}
