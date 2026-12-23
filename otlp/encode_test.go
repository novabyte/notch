// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// The decoded form of the requests the encoder writes. Decoding is strict:
// a field the encoder shouldn't write fails the test.
type (
	request struct {
		resource     []string
		scopeName    string
		scopeVersion string
		metrics      []metric
	}
	metric struct {
		name, description string
		unit              string
		data              string // gauge, sum, histogram or exponential
		temporality       uint64
		monotonic         bool
		points            []point
	}
	point struct {
		attrs       []string
		start, time uint64
		value       string // a NumberDataPoint's value, with its type
		count       uint64
		sum         float64
		buckets     []uint64
		bounds      []float64
		// An exponential histogram's fields. Its buckets are rendered as
		// their offset and counts.
		scale         int32
		zeroCount     uint64
		zeroThreshold float64
		pos, neg      string
		// exemplars are rendered by decodeExemplar.
		exemplars []string
	}
)

// fields calls fn for each field of the message b, which must be encoded
// canonically, as protobuf's encoders do: tags, varints and lengths in as
// few bytes as they take.
func fields(t *testing.T, b []byte, fn func(f field)) {
	t.Helper()
	longFields(t, b, nil, fn)
}

// longFields is fields for messages whose fields long the encoder opens
// with wire.OpenLong: their lengths from 128 bytes to 256 MiB must be 4
// bytes, padded with continuation bytes.
func longFields(t *testing.T, b []byte, long []int, fn func(f field)) {
	t.Helper()
	for len(b) > 0 {
		f, rest, ok := nextField(b)
		if !ok {
			t.Fatalf("malformed message: %x", b)
		}
		raw := b[:len(b)-len(rest)]
		if want := fieldHeader(f, slices.Contains(long, f.num)); !bytes.Equal(raw[:len(raw)-len(f.data)], want) {
			t.Fatalf("field %d of type %d starts with %x, want %x", f.num, f.typ, raw[:min(len(raw), 16)], want)
		}
		b = rest
		fn(f)
	}
}

// fieldHeader returns the encoding of f without its content: all of it
// but for length-delimited fields. A long one has a 4-byte length from 128
// bytes to 256 MiB.
func fieldHeader(f field, long bool) []byte {
	b := binary.AppendUvarint(nil, uint64(f.num)<<3|uint64(f.typ))
	switch f.typ {
	case wire.Varint:
		return binary.AppendUvarint(b, f.v)
	case wire.Fixed64:
		return binary.LittleEndian.AppendUint64(b, f.v)
	case wire.Fixed32:
		return binary.LittleEndian.AppendUint32(b, uint32(f.v))
	}
	n := len(f.data)
	if long && n >= 0x80 && n < 1<<28 {
		return append(b, byte(n)|0x80, byte(n>>7)|0x80, byte(n>>14)|0x80, byte(n>>21))
	}
	return binary.AppendUvarint(b, uint64(n))
}

// The decoder below reads the field numbers and enum values of
// opentelemetry-proto v1 written out, as the comments name them, rather
// than the encoder's constants, so a wrong number in the encoder fails the
// tests.

// The values of AggregationTemporality.
const (
	protoDelta      = 1 // AGGREGATION_TEMPORALITY_DELTA
	protoCumulative = 2 // AGGREGATION_TEMPORALITY_CUMULATIVE
)

func decodeRequest(t *testing.T, b []byte) request {
	t.Helper()
	var r request
	n := 0
	// ExportMetricsServiceRequest: resource_metrics = 1.
	longFields(t, b, []int{1}, func(f field) {
		wantField(t, f, 1, wire.Bytes, "ExportMetricsServiceRequest")
		n++
		// ResourceMetrics: resource = 1, scope_metrics = 2.
		longFields(t, f.data, []int{2}, func(f field) {
			switch f.num {
			case 1:
				wantField(t, f, f.num, wire.Bytes, "ResourceMetrics")
				// Resource: attributes = 1.
				fields(t, f.data, func(f field) {
					wantField(t, f, 1, wire.Bytes, "Resource")
					r.resource = append(r.resource, decodeKeyValue(t, f.data))
				})
			case 2:
				wantField(t, f, f.num, wire.Bytes, "ResourceMetrics")
				decodeScopeMetrics(t, f.data, &r)
			default:
				t.Fatalf("ResourceMetrics: unexpected field %d", f.num)
			}
		})
	})
	if n != 1 {
		t.Fatalf("%d ResourceMetrics, want 1", n)
	}
	return r
}

func decodeScopeMetrics(t *testing.T, b []byte, r *request) {
	t.Helper()
	// ScopeMetrics: scope = 1, metrics = 2.
	longFields(t, b, []int{2}, func(f field) {
		switch f.num {
		case 1:
			wantField(t, f, f.num, wire.Bytes, "ScopeMetrics")
			// InstrumentationScope: name = 1, version = 2.
			fields(t, f.data, func(f field) {
				switch f.num {
				case 1:
					wantField(t, f, f.num, wire.Bytes, "InstrumentationScope")
					r.scopeName = string(f.data)
				case 2:
					wantField(t, f, f.num, wire.Bytes, "InstrumentationScope")
					r.scopeVersion = string(f.data)
				default:
					t.Fatalf("InstrumentationScope: unexpected field %d", f.num)
				}
			})
		case 2:
			wantField(t, f, f.num, wire.Bytes, "ScopeMetrics")
			r.metrics = append(r.metrics, decodeMetric(t, f.data))
		default:
			t.Fatalf("ScopeMetrics: unexpected field %d", f.num)
		}
	})
}

// metricData names the data fields of a Metric: gauge = 5, sum = 7,
// histogram = 9 and exponential_histogram = 10.
var metricData = map[int]string{5: "gauge", 7: "sum", 9: "histogram", 10: "exponential"}

func decodeMetric(t *testing.T, b []byte) metric {
	t.Helper()
	var m metric
	// Metric: name = 1, description = 2, unit = 3, and its data.
	longFields(t, b, []int{5, 7, 9, 10}, func(f field) {
		switch f.num {
		case 1:
			wantField(t, f, f.num, wire.Bytes, "Metric")
			m.name = string(f.data)
		case 2:
			wantField(t, f, f.num, wire.Bytes, "Metric")
			m.description = string(f.data)
		case 3:
			wantField(t, f, f.num, wire.Bytes, "Metric")
			m.unit = string(f.data)
		case 5, 7, 9, 10:
			wantField(t, f, f.num, wire.Bytes, "Metric")
			if m.data != "" {
				t.Fatalf("%s: two data fields", m.name)
			}
			m.data = metricData[f.num]
			// Gauge, Sum, Histogram and ExponentialHistogram: data_points = 1,
			// aggregation_temporality = 2 but for Gauge, and Sum's
			// is_monotonic = 3.
			fields(t, f.data, func(g field) {
				switch {
				case g.num == 1 && g.typ == wire.Bytes && m.data == "exponential":
					m.points = append(m.points, decodeExponential(t, g.data))
				case g.num == 1 && g.typ == wire.Bytes:
					m.points = append(m.points, decodePoint(t, g.data, m.data == "histogram"))
				case g.num == 2 && g.typ == wire.Varint && m.data != "gauge":
					m.temporality = g.v
				case g.num == 3 && g.typ == wire.Varint && m.data == "sum":
					m.monotonic = g.v == 1
				default:
					t.Fatalf("%s: unexpected field %d of type %d", m.data, g.num, g.typ)
				}
			})
			// Sums and histograms are cumulative or delta, and sums are
			// monotonic. A delta point starts, at the latest, when it ends,
			// or has no start (0), as the first of a series without a known
			// start.
			switch {
			case m.data != "gauge" && m.temporality != protoCumulative && m.temporality != protoDelta:
				t.Fatalf("%s: %s with temporality %d", m.name, m.data, m.temporality)
			case m.data == "sum" && !m.monotonic:
				t.Fatalf("%s: sum isn't monotonic", m.name)
			}
			for _, p := range m.points {
				if m.temporality == protoDelta && p.start > p.time {
					t.Fatalf("%s: delta point from %d to %d", m.name, p.start, p.time)
				}
			}
		default:
			t.Fatalf("Metric: unexpected field %d", f.num)
		}
	})
	return m
}

// decodePoint decodes a NumberDataPoint, or a HistogramDataPoint if
// histogram is set.
func decodePoint(t *testing.T, b []byte, histogram bool) point {
	t.Helper()
	var p point
	// NumberDataPoint: start_time_unix_nano = 2, time_unix_nano = 3,
	// as_double = 4, exemplars = 5, as_int = 6, attributes = 7.
	// HistogramDataPoint: start_time_unix_nano = 2, time_unix_nano = 3,
	// count = 4, sum = 5, bucket_counts = 6, explicit_bounds = 7,
	// exemplars = 8, attributes = 9.
	attrs, exemplars := 7, 5
	if histogram {
		attrs, exemplars = 9, 8
	}
	fields(t, b, func(f field) {
		switch {
		case f.num == attrs:
			wantField(t, f, f.num, wire.Bytes, "data point")
			p.attrs = append(p.attrs, decodeKeyValue(t, f.data))
		case f.num == 2:
			wantField(t, f, f.num, wire.Fixed64, "data point")
			p.start = f.v
		case f.num == 3:
			wantField(t, f, f.num, wire.Fixed64, "data point")
			p.time = f.v
		case !histogram && f.num == 6:
			wantField(t, f, f.num, wire.Fixed64, "NumberDataPoint")
			p.value = fmt.Sprint("int ", int64(f.v))
		case !histogram && f.num == 4:
			wantField(t, f, f.num, wire.Fixed64, "NumberDataPoint")
			p.value = fmt.Sprint("double ", math.Float64frombits(f.v))
		case histogram && f.num == 4:
			wantField(t, f, f.num, wire.Fixed64, "HistogramDataPoint")
			p.count = f.v
		case histogram && f.num == 5:
			wantField(t, f, f.num, wire.Fixed64, "HistogramDataPoint")
			p.sum = math.Float64frombits(f.v)
		case histogram && f.num == 6:
			wantField(t, f, f.num, wire.Bytes, "HistogramDataPoint")
			for i := 0; i+8 <= len(f.data); i += 8 {
				p.buckets = append(p.buckets, binary.LittleEndian.Uint64(f.data[i:]))
			}
		case histogram && f.num == 7:
			wantField(t, f, f.num, wire.Bytes, "HistogramDataPoint")
			for i := 0; i+8 <= len(f.data); i += 8 {
				p.bounds = append(p.bounds, math.Float64frombits(binary.LittleEndian.Uint64(f.data[i:])))
			}
		case f.num == exemplars:
			wantField(t, f, f.num, wire.Bytes, "data point")
			p.exemplars = append(p.exemplars, decodeExemplar(t, f.data))
		default:
			t.Fatalf("data point: unexpected field %d", f.num)
		}
	})
	return p
}

// decodeExponential decodes an ExponentialHistogramDataPoint, and checks
// that its buckets add up to its count (at most, if its sum is NaN).
func decodeExponential(t *testing.T, b []byte) point {
	t.Helper()
	var p point
	seen := make(map[int]bool)
	var total uint64
	// ExponentialHistogramDataPoint: attributes = 1, start_time_unix_nano =
	// 2, time_unix_nano = 3, count = 4, sum = 5, scale = 6, zero_count = 7,
	// positive = 8, negative = 9, exemplars = 11, zero_threshold = 14.
	fields(t, b, func(f field) {
		if seen[f.num] && f.num != 1 && f.num != 11 {
			t.Fatalf("exponential point: field %d twice", f.num)
		}
		seen[f.num] = true
		switch f.num {
		case 1:
			wantField(t, f, f.num, wire.Bytes, "exponential point")
			p.attrs = append(p.attrs, decodeKeyValue(t, f.data))
		case 2, 3, 4, 7:
			wantField(t, f, f.num, wire.Fixed64, "exponential point")
			*map[int]*uint64{2: &p.start, 3: &p.time, 4: &p.count, 7: &p.zeroCount}[f.num] = f.v
		case 5, 14:
			wantField(t, f, f.num, wire.Fixed64, "exponential point")
			*map[int]*float64{5: &p.sum, 14: &p.zeroThreshold}[f.num] = math.Float64frombits(f.v)
		case 6:
			wantField(t, f, f.num, wire.Varint, "exponential point")
			p.scale = int32(int64(f.v>>1) ^ -int64(f.v&1))
		case 8, 9:
			wantField(t, f, f.num, wire.Bytes, "exponential point")
			var offset int64
			var counts []uint64
			// Buckets: offset = 1, bucket_counts = 2.
			fields(t, f.data, func(g field) {
				switch {
				case g.num == 1 && g.typ == wire.Varint:
					offset = int64(g.v>>1) ^ -int64(g.v&1)
				case g.num == 2 && g.typ == wire.Bytes:
					for c := g.data; len(c) > 0; {
						v, n := binary.Uvarint(c)
						if n <= 0 || n != len(binary.AppendUvarint(nil, v)) {
							t.Fatalf("malformed bucket counts %x", g.data)
						}
						counts = append(counts, v)
						total += v
						c = c[n:]
					}
				default:
					t.Fatalf("Buckets: unexpected field %d of type %d", g.num, g.typ)
				}
			})
			if len(counts) == 0 || counts[0] == 0 || counts[len(counts)-1] == 0 {
				t.Fatalf("Buckets with the counts %v", counts)
			}
			s := fmt.Sprintf("%d:%v", offset, counts)
			if f.num == 8 {
				p.pos = s
			} else {
				p.neg = s
			}
		case 11:
			wantField(t, f, f.num, wire.Bytes, "exponential point")
			p.exemplars = append(p.exemplars, decodeExemplar(t, f.data))
		default:
			t.Fatalf("exponential point: unexpected field %d", f.num)
		}
	})
	for _, num := range []int{2, 3, 4, 5, 6, 7, 14} {
		if !seen[num] {
			t.Fatalf("exponential point without field %d", num)
		}
	}
	if total += p.zeroCount; total != p.count && !(math.IsNaN(p.sum) && total < p.count) {
		t.Fatalf("exponential buckets add up to %d, but the count is %d (sum %v)", total, p.count, p.sum)
	}
	return p
}

// decodeExemplar decodes an Exemplar, which must have a time, one value,
// a trace ID of 16 bytes and a span ID of 8 or none, and renders it as
// trace:span value@time.
func decodeExemplar(t *testing.T, b []byte) string {
	t.Helper()
	var traceID, spanID, value string
	var ts uint64
	seen := make(map[int]bool)
	// Exemplar: time_unix_nano = 2, as_double = 3, span_id = 4, trace_id =
	// 5, as_int = 6.
	fields(t, b, func(f field) {
		if seen[f.num] {
			t.Fatalf("Exemplar: field %d twice", f.num)
		}
		seen[f.num] = true
		switch f.num {
		case 2:
			wantField(t, f, f.num, wire.Fixed64, "Exemplar")
			ts = f.v
		case 3, 6:
			wantField(t, f, f.num, wire.Fixed64, "Exemplar")
			if value != "" {
				t.Fatal("Exemplar with two values")
			}
			value = fmt.Sprint("int ", int64(f.v))
			if f.num == 3 {
				value = fmt.Sprint("double ", math.Float64frombits(f.v))
			}
		case 5:
			wantField(t, f, f.num, wire.Bytes, "Exemplar")
			if len(f.data) != 16 {
				t.Fatalf("Exemplar with a trace ID of %d bytes", len(f.data))
			}
			traceID = fmt.Sprintf("%x", f.data)
		case 4:
			wantField(t, f, f.num, wire.Bytes, "Exemplar")
			if len(f.data) != 8 {
				t.Fatalf("Exemplar with a span ID of %d bytes", len(f.data))
			}
			spanID = fmt.Sprintf("%x", f.data)
		default:
			t.Fatalf("Exemplar: unexpected field %d", f.num)
		}
	})
	if !seen[2] || value == "" || traceID == "" {
		t.Fatalf("Exemplar without its time, value or trace ID: %v", seen)
	}
	return fmt.Sprintf("%s:%s %s@%d", traceID, spanID, value, ts)
}

func decodeKeyValue(t *testing.T, b []byte) string {
	t.Helper()
	var key, value string
	// KeyValue: key = 1, value = 2. AnyValue: string_value = 1.
	fields(t, b, func(f field) {
		switch f.num {
		case 1:
			wantField(t, f, f.num, wire.Bytes, "KeyValue")
			key = string(f.data)
		case 2:
			wantField(t, f, f.num, wire.Bytes, "KeyValue")
			fields(t, f.data, func(f field) {
				wantField(t, f, 1, wire.Bytes, "AnyValue")
				value = string(f.data)
			})
		default:
			t.Fatalf("KeyValue: unexpected field %d", f.num)
		}
	})
	return key + "=" + value
}

func wantField(t *testing.T, f field, num, typ int, msg string) {
	t.Helper()
	if f.num != num || f.typ != typ {
		t.Fatalf("%s: field %d of type %d, want field %d of type %d", msg, f.num, f.typ, num, typ)
	}
}

// render writes r in a form that's easy to compare.
func (r request) render() string {
	var b strings.Builder
	fmt.Fprintf(&b, "resource %s\nscope %s %s\n", strings.Join(r.resource, " "), r.scopeName, r.scopeVersion)
	for _, m := range r.metrics {
		fmt.Fprintf(&b, "%s %s", m.name, m.data)
		if m.unit != "" {
			fmt.Fprintf(&b, " unit=%s", m.unit)
		}
		if m.temporality != 0 {
			fmt.Fprintf(&b, " temporality=%d", m.temporality)
		}
		if m.monotonic {
			b.WriteString(" monotonic")
		}
		fmt.Fprintf(&b, " %q\n", m.description)
		for _, p := range m.points {
			fmt.Fprintf(&b, "  {%s} start=%d time=%d", strings.Join(p.attrs, ","), p.start, p.time)
			switch m.data {
			case "histogram":
				fmt.Fprintf(&b, " count=%d sum=%v buckets=%v bounds=%v\n", p.count, p.sum, p.buckets, p.bounds)
			case "exponential":
				fmt.Fprintf(&b, " %s\n", p.renderExponential())
			default:
				fmt.Fprintf(&b, " %s\n", p.value)
			}
			for _, x := range p.exemplars {
				fmt.Fprintf(&b, "    exemplar %s\n", x)
			}
		}
	}
	return b.String()
}

func (p point) renderExponential() string {
	s := fmt.Sprintf("count=%d sum=%v scale=%d zero=%d zt=%v", p.count, p.sum, p.scale, p.zeroCount, p.zeroThreshold)
	if p.neg != "" {
		s += " neg=" + p.neg
	}
	if p.pos != "" {
		s += " pos=" + p.pos
	}
	return s
}

// sinceStart returns the time since reg was created (see link.Clock).
func sinceStart(reg *notch.Registry) time.Duration {
	_, d := link.Clock(reg)
	return d
}

// normalizeStarts checks that the start times of r are from epoch to hi,
// the registry's creation to the end of the encoding, and sets them to
// epoch, since series get the time they were created. The tests that call
// it encode at 1s, after every start, so no point's time is raised to its
// start.
func (r *request) normalizeStarts(t *testing.T, epoch, hi uint64) {
	t.Helper()
	for _, m := range r.metrics {
		for i := range m.points {
			p := &m.points[i]
			if p.start == 0 {
				continue
			}
			if p.start < epoch || p.start > hi {
				t.Errorf("%s: start %d outside [%d, %d]", m.name, p.start, epoch, hi)
			}
			p.start = epoch
		}
	}
}

func TestEncode(t *testing.T) {
	r := notch.NewRegistry()
	api := r.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api", "zone": ""})
	requests := notch.Must(api.CounterVec("requests_total", "Requests handled.", []string{"code"}))
	requests.With("ok").Add(3)
	requests.With("error").Inc()
	notch.Must(r.Scope().Counter("huge_total", "")).Add(math.MaxUint64)
	notch.Must(r.Scope().FloatCounter("busy_seconds_total", "Invalid \xff\xfe UTF-8.", notch.WithUnit("seconds"))).Add(0.25)
	notch.Must(r.Scope().Gauge("temperature", "")).Set(-1.5)
	notch.Must(r.Scope().IntGauge("big", "")).Set(math.MaxInt64)
	notch.Must(r.Scope().IntGaugeVec("queue_items", "", []string{"q"}, notch.WithUnit("items"))).With("a").Set(-3)
	notch.Must(r.Scope().Gauge("cache_hit_ratio", "", notch.WithUnit("ratio"))).Set(0.5)
	h := notch.Must(api.Histogram("latency_seconds", "Latency.", []float64{0.1, 1}, notch.WithUnit("seconds")))
	h.Observe(0.0625)
	h.Observe(0.5)
	h.Observe(2)
	notch.Must(r.Scope().Histogram("only_inf", "", []float64{})).Observe(3)
	notch.Must(r.Scope().GaugeVec("escape", "", []string{"v"})).With("a\"b\nc\xff").Set(1)
	if _, err := r.Scope().GaugeFunc("up", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterFunc("ticks_total", "", func() float64 { return 2.5 }); err != nil {
		t.Fatal(err)
	}
	notch.Must(r.Scope().CounterVec("unused_total", "No series yet.", []string{"a"}))
	if _, err := r.Scope().CounterVecFunc("reads_total", "", []string{"disk"}, func(v *notch.Values) {
		v.Set(3, "sda")
		v.Set(5, "sdb")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().GaugeVecFunc("free_bytes", "", []string{"disk"}, func(v *notch.Values) { v.Set(1.5, "sda") }); err != nil {
		t.Fatal(err)
	}

	e := newEncoder(map[string]string{"service.name": "test", "host.name": "h\xff"}, modulePath, "v1.2.3", time.Unix(0, 100))
	b, points := e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
	if points != 16 {
		t.Errorf("%d points, want 16", points)
	}
	req := decodeRequest(t, b)
	req.normalizeStarts(t, 100, 100+uint64(sinceStart(r)))
	got := req.render()
	want := `resource host.name=h` + "\uFFFD" + ` service.name=test
scope github.com/novabyte/notch v1.2.3
big gauge ""
  {} start=0 time=1000000000 int 9223372036854775807
busy_seconds_total sum unit=s temporality=2 monotonic "Invalid ` + "\uFFFD" + ` UTF-8."
  {} start=100 time=1000000000 double 0.25
cache_hit_ratio gauge unit=1 ""
  {} start=0 time=1000000000 double 0.5
escape gauge ""
  {v=a"b
c` + "\uFFFD" + `} start=0 time=1000000000 double 1
free_bytes gauge ""
  {disk=sda} start=0 time=1000000000 double 1.5
huge_total sum temporality=2 monotonic ""
  {} start=100 time=1000000000 double 1.8446744073709552e+19
myapp_latency_seconds histogram unit=s temporality=2 "Latency."
  {service=api} start=100 time=1000000000 count=3 sum=2.5625 buckets=[1 1 1] bounds=[0.1 1]
myapp_requests_total sum temporality=2 monotonic "Requests handled."
  {service=api,code=error} start=100 time=1000000000 int 1
  {service=api,code=ok} start=100 time=1000000000 int 3
only_inf histogram temporality=2 ""
  {} start=100 time=1000000000 count=1 sum=3 buckets=[1] bounds=[]
queue_items gauge unit={items} ""
  {q=a} start=0 time=1000000000 int -3
reads_total sum temporality=2 monotonic ""
  {disk=sda} start=0 time=1000000000 double 3
  {disk=sdb} start=0 time=1000000000 double 5
temperature gauge ""
  {} start=0 time=1000000000 double -1.5
ticks_total sum temporality=2 monotonic ""
  {} start=0 time=1000000000 double 2.5
up gauge ""
  {} start=0 time=1000000000 double 1
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	if b2, _ := e.encode(context.Background(), b[:0], r, time.Unix(1, 0), false); string(b2) != string(b) {
		t.Error("a second encoding into the same buffer differs")
	}
	checkJSON(t, e, r, time.Unix(1, 0), b, points)
}

// TestEncodeLarge covers lengths of two and three bytes, and the
// moves they take.
func TestEncodeLarge(t *testing.T) {
	r := notch.NewRegistry()
	g := notch.Must(r.Scope().GaugeVec("g", "", []string{"v"}))
	long := strings.Repeat("x", 20000)
	g.With(long).Set(1)
	c := notch.Must(r.Scope().CounterVec("c_total", "", []string{"a", "b"}, notch.WithMaxSeries(0)))
	for i := range 3000 {
		c.With(fmt.Sprint(i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	e := newEncoder(nil, modulePath, "", time.Unix(0, 1))
	b, points := e.encode(context.Background(), nil, r, time.Unix(0, 2), false)
	if points != 3001 {
		t.Fatalf("%d points, want 3001", points)
	}
	got := decodeRequest(t, b)
	if len(got.metrics) != 2 || len(got.metrics[0].points) != 3000 || len(got.metrics[1].points) != 1 || len(got.metrics[1].points[0].attrs) != 1 || got.metrics[1].points[0].attrs[0] != "v="+long {
		t.Fatalf("decoded %d metrics, want c_total with 3000 points and g with the long value", len(got.metrics))
	}
	var sum int64
	for _, p := range got.metrics[0].points {
		var v int64
		if _, err := fmt.Sscanf(p.value, "int %d", &v); err != nil {
			t.Fatal(err)
		}
		sum += v
	}
	if sum != 3000*2999/2 {
		t.Errorf("sum of counters %d, want %d", sum, 3000*2999/2)
	}
	checkJSON(t, e, r, time.Unix(0, 2), b, points)
}

func TestNextField(t *testing.T) {
	for _, b := range [][]byte{
		{},
		{0x00},             // field number 0
		{0x08},             // varint without a value
		{0x09, 1, 2, 3},    // short fixed64
		{0x0d, 1, 2},       // short fixed32
		{0x0a, 5, 1, 2},    // short bytes
		{0x0b},             // group
		{0x80, 0x80, 0x80}, // truncated tag
		{0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, // huge length
	} {
		if _, _, ok := nextField(b); ok {
			t.Errorf("nextField(%x) is ok", b)
		}
	}
	b := wire.AppendFixed64(wire.AppendVarint(nil, 1, 300), 2, 7)
	b = append(b, 0x15, 1, 0, 0, 0) // fixed32 field 2
	var got []field
	for len(b) > 0 {
		f, rest, ok := nextField(b)
		if !ok {
			t.Fatalf("nextField(%x) failed", b)
		}
		got = append(got, f)
		b = rest
	}
	if len(got) != 3 || got[0].v != 300 || got[1].v != 7 || got[2].v != 1 || got[2].typ != wire.Fixed32 {
		t.Errorf("got %+v", got)
	}
}

// promUnits is the map from UCUM units to the words that Prometheus' OTLP
// translation (github.com/prometheus/otlptranslator) appends to names,
// and legacyPromUnits the one it used before it corrected kBy and TiBy.
var promUnits = map[string]string{
	"d": "days", "h": "hours", "min": "minutes", "s": "seconds", "ms": "milliseconds", "us": "microseconds", "ns": "nanoseconds",
	"By": "bytes", "KiBy": "kibibytes", "MiBy": "mebibytes", "GiBy": "gibibytes", "TiBy": "tebibytes",
	"kBy": "kilobytes", "KBy": "kilobytes", "MBy": "megabytes", "GBy": "gigabytes", "TBy": "terabytes",
	"m": "meters", "V": "volts", "A": "amperes", "J": "joules", "W": "watts", "g": "grams",
	"Cel": "celsius", "Hz": "hertz", "1": "", "%": "percent",
}

func legacyPromUnit(ucum string) (string, bool) {
	switch ucum {
	case "TiBy":
		return "tibibytes", true
	case "kBy":
		return "", false
	}
	u, ok := promUnits[ucum]
	return u, ok
}

// TestUnits checks that the UCUM unit written for each unit is one that
// Prometheus' OTLP translation, current or legacy, maps back to it (or,
// for ratio, to the _ratio suffix it adds to gauges with the unit 1), and
// that other units are UCUM annotations, which it leaves out of names.
func TestUnits(t *testing.T) {
	for _, unit := range []string{"seconds", "milliseconds", "microseconds", "nanoseconds", "minutes", "hours", "days", "bytes", "kibibytes", "mebibytes", "gibibytes", "megabytes", "gigabytes", "terabytes", "meters", "grams", "volts", "amperes", "joules", "watts", "hertz", "celsius", "percent", "ratio"} {
		u := ucumUnit(unit)
		want := unit
		if unit == "ratio" {
			want = ""
		}
		if got, ok := promUnits[u]; !ok || got != want {
			t.Errorf("%s: UCUM %q, which Prometheus maps to %q", unit, u, got)
		}
		if got, ok := legacyPromUnit(u); !ok || got != want {
			t.Errorf("%s: UCUM %q, which older Prometheus versions map to %q", unit, u, got)
		}
	}
	for unit, want := range map[string]string{"seconds": "s", "ratio": "1", "kilobytes": "{kilobytes}", "tebibytes": "{tebibytes}", "cpu_seconds": "{cpu_seconds}", "items": "{items}", "Seconds": "{Seconds}"} {
		f, _, ok := nextField(appendUnit(nil, metricUnit, unit))
		if !ok || f.num != metricUnit || f.typ != wire.Bytes || string(f.data) != want {
			t.Errorf("appendUnit(%q) = %q, want %q", unit, f.data, want)
		}
	}
}

// TestStartTimes checks the start time and time of every point, in
// protobuf and in JSON, over two exports with each temporality, when the
// wall clock the points' times come from is behind the starts of the
// series, as for a series created just before an export with the wall
// clock read to the microsecond, and when it's ahead:
//
//   - A cumulative point keeps its series' start in every export: the wall
//     clock time of the _created sample of an OpenMetrics scrape of the
//     series, to the nanosecond, which is the registry's recorded start plus
//     the series' creation time, or the start a collector gave, such as the
//     process start. A counter func's has no _created sample, and starts at
//     0, unknown. The point's time is raised to its start.
//   - The first delta of a series starts at its series' start, or at 0 for a
//     counter func, clamped to its time, and the next ones start where the
//     last committed one ended. Each ends at the export's time.
//   - A gauge's point has no start, and its time is the export's.
//   - Exemplar times are within their point's.
func TestStartTimes(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "", notch.WithExemplars())).AddWithExemplar(1, traceContext(0x11, false))
	notch.Must(r.Scope().CounterVec("cv_total", "", []string{"k"})).With("a").Inc()
	notch.Must(r.Scope().FloatCounter("f_total", "")).Add(0.5)
	notch.Must(r.Scope().Histogram("h", "", []float64{1}, notch.WithExemplars())).ObserveWithExemplar(0.5, traceContext(0x22, false))
	notch.Must(r.Scope().Histogram("n", "", nil, notch.WithNativeBuckets(0, 0), notch.WithExemplars())).ObserveWithExemplar(2, traceContext(0x33, true))
	notch.Must(r.Scope().Gauge("g", "")).Set(1)
	if _, err := r.Scope().CounterFunc("fn_total", "", func() float64 { return 7 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterVecFunc("fnv_total", "", []string{"k"}, func(v *notch.Values) { v.Set(3, "a") }); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1_700_000_000, 670_000_001)
	_, err := link.AddCollector(r.Scope(), "started", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{{Kind: link.Counter, Name: "st_total", Start: start}})
		if err != nil {
			return nil, err
		}
		c := ms[0].(*notch.Counter)
		return func() { link.SetCounter(c, 1) }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	n := uint64(3)
	addTestCollector(t, r, &n)
	if err := collectors.RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(r.Scope()); err != nil {
		t.Fatal(err)
	}
	// Process metrics aren't collected on every system.
	if err := collectors.RegisterProcess(r.Scope()); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}

	created := createdSamples(t, r)
	if want := uint64(start.UnixNano()); created["st_created"] != want {
		t.Errorf("st_created %d, want %d", created["st_created"], want)
	}
	funcs := map[string]bool{"fn_total{}": true, "fnv_total{k=a}": true}
	// The asynchronous counters, which LowMemory keeps cumulative.
	async := map[string]bool{"fn_total{}": true, "fnv_total{k=a}": true, "st_total{}": true, "col_total{}": true, "colf_total{}": true, "colv_total{k=a}": true}
	// Delta exports send the exemplars recorded before they started.
	tick(r)
	regStart, _ := link.Clock(r)
	for _, tc := range []struct {
		name        string
		temporality Temporality
		// nows are the times of the exports, after the registry's start.
		nows [2]time.Duration
	}{
		{"Cumulative", Cumulative, [2]time.Duration{-334, time.Hour}},
		{"Delta", Delta, [2]time.Duration{-time.Second, time.Hour}},
		{"DeltaLate", Delta, [2]time.Duration{time.Hour, 2 * time.Hour}},
		{"LowMemory", LowMemory, [2]time.Duration{-334, time.Hour}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exporters encode from the registry's recorded start.
			pb := mustExporter(t, r, Config{Temporality: tc.temporality}).enc
			js := mustExporter(t, r, Config{Temporality: tc.temporality}).enc
			prev := make(map[string]point)
			for k, offset := range tc.nows {
				now := regStart.Add(offset)
				ns := uint64(now.UnixNano())
				b, _ := pb.encode(t.Context(), nil, r, now, true)
				j, _ := js.encodeJSON(t.Context(), nil, r, now, true)
				if pb.deltas != nil {
					pb.deltas.commit()
					js.deltas.commit()
				}
				for i, req := range []request{decodeRequest(t, b), decodeJSONRequest(t, j)} {
					temporalities := make(map[string]uint64)
					withCreated, exemplars := 0, 0
					for _, m := range req.metrics {
						for _, p := range m.points {
							key := pointKey(m, p)
							temporalities[key] = m.temporality
							last, again := prev[fmt.Sprint(i, key)]
							prev[fmt.Sprint(i, key)] = p
							series, seriesStart := createdKey(m, p), uint64(0)
							if m.data != "gauge" {
								var ok bool
								if seriesStart, ok = created[series]; ok == funcs[key] {
									t.Fatalf("%s: _created sample %v, want it unless it's a counter func's", series, ok)
								}
								if ok {
									withCreated++
								}
							}
							var wantStart, wantTime uint64
							switch {
							case m.data == "gauge":
								wantStart, wantTime = 0, ns
							case m.temporality == protoDelta && again:
								wantStart, wantTime = last.time, ns
							case m.temporality == protoDelta:
								wantStart, wantTime = min(seriesStart, ns), ns
							default:
								wantStart, wantTime = seriesStart, max(seriesStart, ns)
							}
							if p.start != wantStart || p.time != wantTime {
								t.Errorf("%d, export %d at %d: %s: start %d and time %d, want %d and %d", i, k, ns, key, p.start, p.time, wantStart, wantTime)
							}
							for _, x := range p.exemplars {
								exemplars++
								if at := exemplarAt(t, x); at < p.start || at > p.time || ns < seriesStart && at != p.time {
									t.Errorf("%d, export %d at %d: %s: exemplar %s, start %d, time %d", i, k, ns, key, x, p.start, p.time)
								}
							}
						}
					}
					for _, key := range []string{"c_total{}", "cv_total{k=a}", "f_total{}", "h{}", "n{}", "g{}", "st_total{}", "colh{}", "fn_total{}", "fnv_total{k=a}", "col_total{}", "colf_total{}", "colv_total{k=a}"} {
						want := uint64(protoDelta)
						switch {
						case key == "g{}":
							want = 0
						case tc.temporality == Cumulative, tc.temporality == LowMemory && async[key]:
							want = protoCumulative
						}
						if got, ok := temporalities[key]; !ok || got != want {
							t.Errorf("%d, export %d: %s: temporality %d (%v), want %d", i, k, key, got, ok, want)
						}
					}
					if withCreated < 15 {
						t.Errorf("%d, export %d: %d points with a _created sample, want 15 at least", i, k, withCreated)
					}
					if want := map[bool]int{true: 3, false: 0}[k == 0 || tc.temporality == Cumulative]; exemplars != want {
						t.Errorf("%d, export %d: %d exemplars, want %d", i, k, exemplars, want)
					}
				}
			}
		})
	}
}

// createdSamples returns the _created samples of an OpenMetrics scrape of
// r by series, such as c_created or cv_created{k="a"}, in nanoseconds since
// the Unix epoch.
func createdSamples(t *testing.T, r *notch.Registry) map[string]uint64 {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	rec := httptest.NewRecorder()
	r.Handler(notch.WithCreatedSamples()).ServeHTTP(rec, req)
	created := make(map[string]uint64)
	for line := range strings.Lines(rec.Body.String()) {
		series, v, ok := strings.Cut(strings.TrimSpace(line), " ")
		name, _, _ := strings.Cut(series, "{")
		if !ok || !strings.HasSuffix(name, "_created") {
			continue
		}
		sec, frac, _ := strings.Cut(v, ".")
		s, err1 := strconv.ParseUint(sec, 10, 64)
		ns, err2 := strconv.ParseUint((frac + "000000000")[:9], 10, 64)
		if err1 != nil || err2 != nil {
			t.Fatalf("created sample %q", line)
		}
		created[series] = s*1e9 + ns
	}
	return created
}

// createdKey returns the series of the _created sample of a point of a sum
// or histogram in OpenMetrics, such as cv_created{k="a"} for cv_total{k=a}.
func createdKey(m metric, p point) string {
	name := m.name + "_created"
	if m.data == "sum" {
		name = strings.TrimSuffix(m.name, "_total") + "_created"
	}
	if len(p.attrs) == 0 {
		return name
	}
	labels := make([]string, len(p.attrs))
	for i, a := range p.attrs {
		k, v, _ := strings.Cut(a, "=")
		labels[i] = k + `="` + v + `"`
	}
	return name + "{" + strings.Join(labels, ",") + "}"
}

// pointKey returns the metric name and attributes of a point, such as
// c_total{k=a}.
func pointKey(m metric, p point) string {
	return m.name + "{" + strings.Join(p.attrs, ",") + "}"
}

// exemplarAt returns the time of an exemplar rendered by decodeExemplar.
func exemplarAt(t *testing.T, x string) uint64 {
	t.Helper()
	_, ts, _ := strings.Cut(x, "@")
	var at uint64
	if _, err := fmt.Sscan(ts, &at); err != nil {
		t.Fatalf("exemplar %s: %v", x, err)
	}
	return at
}
