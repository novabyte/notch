// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func scrapeProto(t *testing.T, r *Registry) []pbFamily {
	t.Helper()
	return decodeProto(t, r.appendProto(nil))
}

func TestProto(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	api := r.Scope().Sub("myapp").Tagged(Labels{"service": "api", "zone": ""})
	requests := Must(api.CounterVec("requests_total", "Requests handled.", []string{"code"}))
	requests.With("ok").Add(3)
	clock.Store(int64(1500 * time.Millisecond))
	requests.With("error").Inc()
	Must(r.Scope().Counter("huge_total", "")).Add(math.MaxUint64)
	Must(r.Scope().FloatCounter("busy_seconds_total", "Invalid \xff\xfe UTF-8.", WithUnit("seconds"), WithStripes(4))).Add(0.25)
	Must(r.Scope().Gauge("temperature", "")).Set(-1.5)
	Must(r.Scope().IntGauge("big", "")).Set(-7)
	h := Must(api.Histogram("latency_seconds", "Latency.", []float64{0.1, 1}, WithUnit("seconds")))
	h.Observe(0.0625)
	h.Observe(0.5)
	h.Observe(2)
	Must(r.Scope().Histogram("only_inf", "", []float64{})).Observe(3)
	Must(r.Scope().GaugeVec("escape", "", []string{"v"})).With("a\"b\nc\xff").Set(1)
	if _, err := r.Scope().GaugeFunc("up", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterFunc("ticks_total", "", func(context.Context) float64 { return 2.5 }); err != nil {
		t.Fatal(err)
	}
	Must(r.Scope().CounterVec("unused_total", "No series yet.", []string{"a"}))
	n := Must(r.Scope().Histogram("native_seconds", "", nil, WithNativeBuckets(), WithUnit("seconds")))
	for _, v := range []float64{0, 1, 2, 3, -1, math.NaN()} {
		n.Observe(v)
	}
	both := Must(r.Scope().HistogramVec("both", "", []string{"k"}, []float64{1, 2}, WithNativeBucketFactor(2)))
	for _, v := range []float64{0.5, 1.5, 3} {
		both.With("a").Observe(v)
	}

	got := renderProto(scrapeProto(t, r))
	want := `big type=1 ""
  {} gauge -7 created=-
both type=4 ""
  {k=a} histogram count=3 sum=5 buckets=[1:1 2:2] schema=0 zt=2.938735877055719e-39 zero=0 pos=[-1:4][1 0 1 1] created=1700000001.500000000
busy_seconds_total type=0 "Invalid ` + "\uFFFD" + ` UTF-8." unit=seconds
  {} counter 0.25 created=1700000001.500000000
escape type=1 ""
  {v=a"b
c` + "\uFFFD" + `} gauge 1 created=-
huge_total type=0 ""
  {} counter 1.8446744073709552e+19 created=1700000001.500000000
myapp_latency_seconds type=4 "Latency." unit=seconds
  {service=api,zone=} histogram count=3 sum=2.5625 buckets=[0.1:1 1:2] created=1700000001.500000000
myapp_requests_total type=0 "Requests handled."
  {service=api,zone=,code=error} counter 1 created=1700000001.500000000
  {service=api,zone=,code=ok} counter 3 created=1700000000.000000000
native_seconds type=4 "" unit=seconds
  {} histogram count=6 sum=NaN schema=3 zt=2.938735877055719e-39 zero=1 neg=[0:1][1] pos=[0:1 7:1 4:1][1 1 1] created=1700000001.500000000
only_inf type=4 ""
  {} histogram count=1 sum=3 created=1700000001.500000000
temperature type=1 ""
  {} gauge -1.5 created=-
ticks_total type=0 ""
  {} counter 2.5 created=-
up type=1 ""
  {} gauge 1 created=-
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestProtoBytes compares the encoding with the bytes the Prometheus Go
// client writes for the same messages: fields in the order of their
// numbers, every field it sets written even when it's 0, and repeated
// numbers not packed (metrics.proto is proto2). The native histogram is its
// test case "factor 1.1 results in schema 3".
func TestProtoBytes(t *testing.T) {
	r := NewRegistry()
	fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	Must(r.Scope().Counter("c_total", "")).Inc()
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBucketFactor(1.1), WithoutStripes()))
	for _, v := range []float64{0, 1, 2, 3} {
		h.Observe(v)
	}
	// Timestamp{seconds: 1700000000}
	created := "1a06" + "0880e2cfaa06"
	// A MetricFamily of 34 bytes, then one of 67.
	want := "22" +
		"0a07" + hex.EncodeToString([]byte("c_total")) + "1200" + "1800" +
		"2213" + "1a11" + "09000000000000f03f" + created +
		"43" +
		"0a0168" + "1200" + "1804" +
		"223a" + "3a38" +
		"0804" + "110000000000001840" + // sample_count 4, sample_sum 6
		"2806" + "31000000000000f037" + "3801" + // schema 3, zero_threshold 2^-128, zero_count 1
		"620408001001" + "6204080e1001" + "620408081001" + // spans 0:1, 7:1, 4:1
		"6802" + "6800" + "6800" + // deltas 1, 0, 0
		"7a06" + "0880e2cfaa06" // created_timestamp
	if got := hex.EncodeToString(r.appendProto(nil)); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

// TestProtoFieldNumbers pins the bytes of the fields TestProtoBytes doesn't
// write, derived by hand from the field numbers of client_model's
// io/prometheus/client/metrics.proto rather than from the encoder's
// constants, which decodeProto shares: a tag is the field number times 8
// plus the wire type (0 varint, 1 fixed64, 2 length-delimited).
func TestProtoFieldNumbers(t *testing.T) {
	tc := TraceContext{TraceID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}}
	// Exemplar.label (1): LabelPair{name (1): "trace_id", value (2): the
	// trace ID in hex}.
	traceID := "0a2c" + "0a08" + hex.EncodeToString([]byte("trace_id")) +
		"1220" + hex.EncodeToString([]byte("0102030405060708090a0b0c0d0e0f10"))
	// Timestamp{seconds (1): 1700000000}
	seconds := "0880e2cfaa06"
	for _, c := range []struct {
		name     string
		register func(r *Registry, clock *atomic.Int64)
		want     string
	}{
		{"gauge", func(r *Registry, _ *atomic.Int64) {
			Must(r.Scope().GaugeVec("g", "Help.", []string{"k"})).With("v").Set(1.5)
		}, "21" + // a MetricFamily of 33 bytes
			"0a0167" + // name (1): "g"
			"1205" + hex.EncodeToString([]byte("Help.")) + // help (2)
			"1801" + // type (3): GAUGE (1)
			"2213" + // metric (4)
			"0a06" + "0a016b" + "120176" + // Metric.label (1): LabelPair{name (1): "k", value (2): "v"}
			"1209" + "09000000000000f83f", // Metric.gauge (2): Gauge{value (1): 1.5}
		},
		{"counter", func(r *Registry, clock *atomic.Int64) {
			clock.Store(int64(250 * time.Millisecond))
			c := Must(r.Scope().Counter("c_seconds_total", "", WithUnit("seconds"), WithExemplars()))
			clock.Store(int64(500 * time.Millisecond))
			c.AddWithExemplar(2, tc)
		}, "7f" + // a MetricFamily of 127 bytes
			"0a0f" + hex.EncodeToString([]byte("c_seconds_total")) + // name (1)
			"1200" + // help (2): ""
			"1800" + // type (3): COUNTER (0)
			"225f" + // metric (4)
			"1a5d" + // Metric.counter (3)
			"090000000000000040" + // Counter.value (1): 2
			"1245" + traceID + // Counter.exemplar (2)
			"110000000000000040" + // Exemplar.value (2): 2
			"1a0c" + seconds + "1080cab5ee01" + // Exemplar.timestamp (3): nanos (2) 500000000
			"1a0b" + seconds + "1080e59a77" + // Counter.created_timestamp (3): nanos (2) 250000000
			"2a07" + hex.EncodeToString([]byte("seconds")), // unit (5)
		},
		{"histogram", func(r *Registry, _ *atomic.Int64) {
			Must(r.Scope().Histogram("h", "", []float64{1}, WithExemplars(), WithoutStripes())).ObserveWithExemplar(0.5, tc)
		}, "6c" + // a MetricFamily of 108 bytes
			"0a0168" + "1200" +
			"1804" + // type (3): HISTOGRAM (4)
			"2263" + // metric (4)
			"3a61" + // Metric.histogram (7)
			"0801" + // Histogram.sample_count (1): 1
			"11000000000000e03f" + // Histogram.sample_sum (2): 0.5
			"1a4c" + // Histogram.bucket (3)
			"0801" + // Bucket.cumulative_count (1): 1
			"11000000000000f03f" + // Bucket.upper_bound (2): 1
			"1a3f" + traceID + "11000000000000e03f" + "1a06" + seconds + // Bucket.exemplar (3)
			"7a06" + seconds, // Histogram.created_timestamp (15)
		},
		{"native histogram", func(r *Registry, _ *atomic.Int64) {
			Must(r.Scope().Histogram("n", "", nil, WithNativeBucketFactor(2), WithExemplars(), WithoutStripes())).ObserveWithExemplar(-1, tc)
		}, "c9818000" + // a MetricFamily of 201 bytes, its length padded to 4 bytes
			"0a016e" + "1200" + "1804" +
			"22bd818000" + // metric (4), 189 bytes
			"3ab8818000" + // Metric.histogram (7), 184 bytes
			"0801" + "11000000000000f0bf" + // sample_count 1, sample_sum -1
			"1a4c" + "0801" + // the +Inf bucket, for the exemplar
			"11000000000000f07f" + // upper_bound +Inf
			"1a3f" + traceID + "11000000000000f0bf" + "1a06" + seconds +
			"2800" + "31000000000000f037" + "3800" + // schema 0, zero_threshold 2^-128, zero_count 0
			"4a04" + "0800" + "1001" + // Histogram.negative_span (9): BucketSpan{offset (1): 0, length (2): 1}
			"5002" + // Histogram.negative_delta (10): 1
			"7a06" + seconds +
			"82013f" + traceID + "11000000000000f0bf" + "1a06" + seconds, // Histogram.exemplars (16)
		},
	} {
		r := NewRegistry()
		clock := fakeClock(r)
		r.startUnixNano = 1_700_000_000_000_000_000
		c.register(r, clock)
		if got := hex.EncodeToString(r.appendProto(nil)); got != c.want {
			t.Errorf("%s:\ngot  %s\nwant %s", c.name, got, c.want)
		}
	}
}

// TestProtoLarge covers lengths of three bytes, and the moves they take,
// and the padded 4-byte lengths of large families.
func TestProtoLarge(t *testing.T) {
	r := NewRegistry(WithMaxLabelValueLength(0))
	g := Must(r.Scope().GaugeVec("g", "", []string{"v"}))
	long := strings.Repeat("x", 20000)
	g.With(long).Set(1)
	c := Must(r.Scope().CounterVec("c_total", "", []string{"a", "b"}, WithMaxSeries(0)))
	for i := range 3000 {
		c.With(fmt.Sprint(i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	fams := scrapeProto(t, r)
	if len(fams) != 2 {
		t.Fatalf("decoded %d families, want 2", len(fams))
	}
	if n := len(fams[0].metrics); n != 3000 {
		t.Errorf("c_total has %d series, want 3000", n)
	}
	if got := fams[1].metrics[0].labels[0]; got != "v="+long {
		t.Errorf("g's label has %d bytes, want v= and %d x's", len(got), len(long))
	}
	var sum float64
	for _, m := range fams[0].metrics {
		sum += m.value
	}
	if sum != 3000*2999/2 {
		t.Errorf("sum of counters %v, want %v", sum, 3000*2999/2)
	}
}

// BenchmarkAppendProto scrapes the registry of BenchmarkAppendText in the
// protobuf format.
func BenchmarkAppendProto(b *testing.B) {
	benchProto(b, benchScrapeRegistry())
}

// BenchmarkAppendProtoNative scrapes the registry of BenchmarkAppendText
// with native buckets instead of classic ones in its histograms.
func BenchmarkAppendProtoNative(b *testing.B) {
	benchProto(b, benchNativeRegistry())
}

func benchProto(b *testing.B, r *Registry) {
	buf := r.appendProto(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.appendProto(buf[:0])
	}
}

// benchNativeRegistry returns the registry of BenchmarkAppendText with
// native buckets only in its 20 histograms, each with 1,000 observations
// of request latencies.
func benchNativeRegistry() *Registry {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}))
	for i := range 200 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/4), fmt.Sprint(i%4)).Add(uint64(i))
	}
	hv := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure"}, nil, WithNativeBuckets()))
	values := latencies(1000)
	for i := range 20 {
		h := hv.With(fmt.Sprintf("/svc/Method%d", i))
		for _, v := range values {
			h.Observe(v)
		}
	}
	return r
}

// TestProtoNegativeTimestamp checks that a created time before the epoch
// has whole seconds rounded down and positive nanoseconds, as
// google.protobuf.Timestamp requires.
func TestProtoNegativeTimestamp(t *testing.T) {
	r := NewRegistry()
	r.startUnixNano = -1_500_000_000
	for _, tc := range []struct {
		created int64
		want    string
	}{
		{0, "-2.500000000"},
		{-1, "-2.499999999"},
		{500_000_000, "-1.000000000"},
		{1_500_000_000, "0.000000000"},
	} {
		b := r.appendProtoTimestamp(nil, pbCounterCreated, tc.created)
		var got string
		if err := pbFields(b, nil, func(f pbField) error {
			var err error
			got, err = decodeTimestamp(f.data)
			return err
		}); err != nil {
			t.Fatalf("created %d: %v", tc.created, err)
		}
		if got != tc.want {
			t.Errorf("created %d: %s, want %s", tc.created, got, tc.want)
		}
	}
}
