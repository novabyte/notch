// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// The JSON encoding of a request, as encoding/json decodes it with
// unknown fields disallowed. testU64, testI64 and testF64 are the 64-bit
// integers and doubles of the proto3 JSON mapping, decoded strictly:
// integers as strings in canonical decimal, doubles as numbers or the
// strings NaN, Infinity and -Infinity.
type (
	jsonTestRequest struct {
		ResourceMetrics []struct {
			Resource struct {
				Attributes []jsonTestKeyValue `json:"attributes"`
			} `json:"resource"`
			ScopeMetrics []struct {
				Scope struct {
					Name    string `json:"name"`
					Version string `json:"version"`
				} `json:"scope"`
				Metrics []jsonTestMetric `json:"metrics"`
			} `json:"scopeMetrics"`
		} `json:"resourceMetrics"`
	}
	jsonTestKeyValue struct {
		Key   string `json:"key"`
		Value struct {
			StringValue *string `json:"stringValue"`
		} `json:"value"`
	}
	jsonTestMetric struct {
		Name                 string        `json:"name"`
		Description          string        `json:"description"`
		Unit                 string        `json:"unit"`
		Gauge                *jsonTestData `json:"gauge"`
		Sum                  *jsonTestData `json:"sum"`
		Histogram            *jsonTestData `json:"histogram"`
		ExponentialHistogram *jsonTestData `json:"exponentialHistogram"`
	}
	jsonTestData struct {
		DataPoints             []jsonTestPoint `json:"dataPoints"`
		AggregationTemporality *uint64         `json:"aggregationTemporality"`
		IsMonotonic            *bool           `json:"isMonotonic"`
	}
	jsonTestPoint struct {
		Attributes        []jsonTestKeyValue `json:"attributes"`
		StartTimeUnixNano *testU64           `json:"startTimeUnixNano"`
		TimeUnixNano      *testU64           `json:"timeUnixNano"`
		AsInt             *testI64           `json:"asInt"`
		AsDouble          *testF64           `json:"asDouble"`
		Count             *testU64           `json:"count"`
		Sum               *testF64           `json:"sum"`
		BucketCounts      []testU64          `json:"bucketCounts"`
		ExplicitBounds    []testF64          `json:"explicitBounds"`
		Scale             *int32             `json:"scale"`
		ZeroCount         *testU64           `json:"zeroCount"`
		ZeroThreshold     *testF64           `json:"zeroThreshold"`
		Positive          *jsonTestBuckets   `json:"positive"`
		Negative          *jsonTestBuckets   `json:"negative"`
		Exemplars         []jsonTestExemplar `json:"exemplars"`
	}
	jsonTestBuckets struct {
		Offset       *int32    `json:"offset"`
		BucketCounts []testU64 `json:"bucketCounts"`
	}
	jsonTestExemplar struct {
		TimeUnixNano *testU64 `json:"timeUnixNano"`
		AsInt        *testI64 `json:"asInt"`
		AsDouble     *testF64 `json:"asDouble"`
		SpanID       *string  `json:"spanId"`
		TraceID      *string  `json:"traceId"`
	}
	testU64 uint64
	testI64 int64
	testF64 float64
)

func (v *testU64) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("64-bit integer %s isn't a string", b)
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || strconv.FormatUint(n, 10) != s {
		return fmt.Errorf("uint64 %q", s)
	}
	*v = testU64(n)
	return nil
}

func (v *testI64) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("64-bit integer %s isn't a string", b)
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != s {
		return fmt.Errorf("int64 %q", s)
	}
	*v = testI64(n)
	return nil
}

func (v *testF64) UnmarshalJSON(b []byte) error {
	switch string(b) {
	case `"NaN"`:
		*v = testF64(math.NaN())
	case `"Infinity"`:
		*v = testF64(math.Inf(1))
	case `"-Infinity"`:
		*v = testF64(math.Inf(-1))
	default:
		var f float64
		if b[0] == '"' || json.Unmarshal(b, &f) != nil {
			return fmt.Errorf("double %s", b)
		}
		*v = testF64(f)
	}
	return nil
}

// jsonKeys are the keys of the objects of a request in JSON, the
// lowerCamelCase names of the fields the encoder writes.
var jsonKeys = func() map[string]bool {
	m := make(map[string]bool)
	for k := range strings.FieldsSeq(`resourceMetrics resource attributes key value stringValue scopeMetrics scope name
		version metrics description unit gauge sum histogram exponentialHistogram dataPoints aggregationTemporality
		isMonotonic startTimeUnixNano timeUnixNano asInt asDouble count bucketCounts explicitBounds exemplars scale
		zeroCount zeroThreshold positive negative offset spanId traceId`) {
		m[k] = true
	}
	return m
}()

// checkJSONKeys checks that b is one JSON value whose objects have only
// keys of jsonKeys, each once: encoding/json matches keys without regard
// to case and takes the last of duplicates.
func checkJSONKeys(t *testing.T, b []byte) {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(b))
	var walk func()
	walk = func() {
		tok, err := d.Token()
		if err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		switch tok {
		case json.Delim('{'):
			seen := make(map[string]bool)
			for d.More() {
				k, err := d.Token()
				if err != nil {
					t.Fatalf("invalid JSON: %v", err)
				}
				key := k.(string)
				if !jsonKeys[key] || seen[key] {
					t.Fatalf("unexpected or repeated key %q", key)
				}
				seen[key] = true
				walk()
			}
			_, _ = d.Token()
		case json.Delim('['):
			for d.More() {
				walk()
			}
			_, _ = d.Token()
		}
	}
	walk()
	if _, err := d.Token(); err == nil {
		t.Fatal("more than one JSON value")
	}
}

// decodeJSONRequest decodes a request in JSON into what decodeRequest
// returns for its protobuf encoding, checking it as strictly: one line of
// JSON with the keys and value types of OTLP's JSON encoding.
func decodeJSONRequest(t *testing.T, b []byte) request {
	t.Helper()
	if !json.Valid(b) || bytes.ContainsAny(b, "\r\n") {
		t.Fatalf("not one line of JSON: %q", b[:min(len(b), 200)])
	}
	checkJSONKeys(t, b)
	var jr jsonTestRequest
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&jr); err != nil {
		t.Fatalf("decoding the JSON: %v", err)
	}
	if len(jr.ResourceMetrics) != 1 || len(jr.ResourceMetrics[0].ScopeMetrics) != 1 {
		t.Fatalf("%d ResourceMetrics, want 1 with one ScopeMetrics", len(jr.ResourceMetrics))
	}
	rm := jr.ResourceMetrics[0]
	sm := rm.ScopeMetrics[0]
	r := request{resource: jsonAttrs(t, rm.Resource.Attributes), scopeName: sm.Scope.Name, scopeVersion: sm.Scope.Version}
	for _, jm := range sm.Metrics {
		m := metric{name: jm.Name, description: jm.Description, unit: jm.Unit}
		var data *jsonTestData
		for name, d := range map[string]*jsonTestData{"gauge": jm.Gauge, "sum": jm.Sum, "histogram": jm.Histogram, "exponential": jm.ExponentialHistogram} {
			if d == nil {
				continue
			}
			if data != nil {
				t.Fatalf("%s: two data fields", m.name)
			}
			m.data, data = name, d
		}
		if data == nil {
			t.Fatalf("%s: no data", m.name)
		}
		switch {
		case m.data == "gauge" && (data.AggregationTemporality != nil || data.IsMonotonic != nil):
			t.Fatalf("%s: gauge with a temporality or monotonic", m.name)
		case m.data != "gauge" && (data.AggregationTemporality == nil || (*data.AggregationTemporality != protoCumulative && *data.AggregationTemporality != protoDelta)):
			t.Fatalf("%s: %s without a valid temporality", m.name, m.data)
		case m.data == "sum" && (data.IsMonotonic == nil || !*data.IsMonotonic):
			t.Fatalf("%s: sum isn't monotonic", m.name)
		case m.data != "sum" && data.IsMonotonic != nil:
			t.Fatalf("%s: %s with isMonotonic", m.name, m.data)
		}
		if data.AggregationTemporality != nil {
			m.temporality = *data.AggregationTemporality
			m.monotonic = data.IsMonotonic != nil
		}
		for _, jp := range data.DataPoints {
			p := jsonPoint(t, m.data, jp)
			// See decodeMetric.
			if m.temporality == protoDelta && p.start > p.time {
				t.Fatalf("%s: delta point from %d to %d", m.name, p.start, p.time)
			}
			m.points = append(m.points, p)
		}
		r.metrics = append(r.metrics, m)
	}
	return r
}

func jsonAttrs(t *testing.T, kvs []jsonTestKeyValue) []string {
	t.Helper()
	var attrs []string
	for _, kv := range kvs {
		if kv.Value.StringValue == nil {
			t.Fatalf("attribute %q without a string value", kv.Key)
		}
		attrs = append(attrs, kv.Key+"="+*kv.Value.StringValue)
	}
	return attrs
}

// jsonPoint converts a point of a Metric whose data is the kind data, as
// decodePoint and decodeExponential do, checking which fields it has.
func jsonPoint(t *testing.T, data string, jp jsonTestPoint) point {
	t.Helper()
	p := point{attrs: jsonAttrs(t, jp.Attributes)}
	if jp.TimeUnixNano == nil || (jp.StartTimeUnixNano == nil) != (data == "gauge") {
		t.Fatalf("%s point without its time or start time, or a gauge's with a start time", data)
	}
	p.time = uint64(*jp.TimeUnixNano)
	if jp.StartTimeUnixNano != nil {
		p.start = uint64(*jp.StartTimeUnixNano)
	}
	number := jp.AsInt != nil || jp.AsDouble != nil
	hist := jp.Count != nil || jp.Sum != nil || jp.BucketCounts != nil || jp.ExplicitBounds != nil
	exp := jp.Scale != nil || jp.ZeroCount != nil || jp.ZeroThreshold != nil || jp.Positive != nil || jp.Negative != nil
	switch data {
	case "gauge", "sum":
		if hist || exp || (jp.AsInt == nil) == (jp.AsDouble == nil) {
			t.Fatalf("%s point with the fields of another kind, or not one value", data)
		}
		if jp.AsInt != nil {
			p.value = fmt.Sprint("int ", int64(*jp.AsInt))
		} else {
			p.value = fmt.Sprint("double ", float64(*jp.AsDouble))
		}
	case "histogram":
		if number || exp || jp.Count == nil || jp.Sum == nil || jp.BucketCounts == nil {
			t.Fatalf("histogram point with the fields of another kind, or without its count, sum or buckets")
		}
		p.count, p.sum = uint64(*jp.Count), float64(*jp.Sum)
		for _, c := range jp.BucketCounts {
			p.buckets = append(p.buckets, uint64(c))
		}
		for _, v := range jp.ExplicitBounds {
			p.bounds = append(p.bounds, float64(v))
		}
	case "exponential":
		if number || jp.BucketCounts != nil || jp.ExplicitBounds != nil || jp.Count == nil || jp.Sum == nil ||
			jp.Scale == nil || jp.ZeroCount == nil || jp.ZeroThreshold == nil {
			t.Fatalf("exponential point with the fields of another kind, or without one of its own")
		}
		p.count, p.sum, p.scale = uint64(*jp.Count), float64(*jp.Sum), *jp.Scale
		p.zeroCount, p.zeroThreshold = uint64(*jp.ZeroCount), float64(*jp.ZeroThreshold)
		total := p.zeroCount
		for _, b := range []struct {
			in  *jsonTestBuckets
			out *string
		}{{jp.Positive, &p.pos}, {jp.Negative, &p.neg}} {
			if b.in == nil {
				continue
			}
			counts := make([]uint64, len(b.in.BucketCounts))
			for i, c := range b.in.BucketCounts {
				counts[i] = uint64(c)
				total += uint64(c)
			}
			if b.in.Offset == nil || len(counts) == 0 || counts[0] == 0 || counts[len(counts)-1] == 0 {
				t.Fatalf("Buckets with the offset %v and the counts %v", b.in.Offset, counts)
			}
			*b.out = fmt.Sprintf("%d:%v", *b.in.Offset, counts)
		}
		if total != p.count && !(math.IsNaN(p.sum) && total < p.count) {
			t.Fatalf("exponential buckets add up to %d, but the count is %d (sum %v)", total, p.count, p.sum)
		}
	}
	for _, x := range jp.Exemplars {
		p.exemplars = append(p.exemplars, jsonExemplar(t, x))
	}
	return p
}

var (
	traceIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	spanIDPattern  = regexp.MustCompile(`^[0-9a-f]{16}$`)
)

// jsonExemplar renders an exemplar as decodeExemplar does, checking that
// it has a time, one value, a trace ID in lowercase hex and a span ID in
// it or none.
func jsonExemplar(t *testing.T, x jsonTestExemplar) string {
	t.Helper()
	if x.TimeUnixNano == nil || (x.AsInt == nil) == (x.AsDouble == nil) || x.TraceID == nil || !traceIDPattern.MatchString(*x.TraceID) ||
		(x.SpanID != nil && !spanIDPattern.MatchString(*x.SpanID)) {
		t.Fatalf("invalid exemplar %+v", x)
	}
	var value string
	if x.AsInt != nil {
		value = fmt.Sprint("int ", int64(*x.AsInt))
	} else {
		value = fmt.Sprint("double ", float64(*x.AsDouble))
	}
	span := ""
	if x.SpanID != nil {
		span = *x.SpanID
	}
	return fmt.Sprintf("%s:%s %s@%d", *x.TraceID, span, value, *x.TimeUnixNano)
}

// checkJSON checks that the JSON encoding of r by e, at now, decodes to
// what the protobuf encoding pb decodes to, with the same number of
// points.
func checkJSON(t *testing.T, e *encoder, r *notch.Registry, now time.Time, pb []byte, points int) {
	t.Helper()
	b, n := e.encodeJSON(context.Background(), nil, r, now, false)
	if n != points {
		t.Errorf("JSON: %d points, protobuf %d", n, points)
	}
	if got, want := decodeJSONRequest(t, b).render(), decodeRequest(t, pb).render(); got != want {
		t.Errorf("JSON:\n%s\nprotobuf:\n%s", got, want)
	}
}

// TestEncodeJSON checks the JSON encoding of a small registry byte for
// byte, with escaped strings, invalid UTF-8, NaN and infinities, 64-bit
// integers beyond 2^53 and exemplars.
func TestEncodeJSON(t *testing.T) {
	r := notch.NewRegistry()
	api := r.Scope().Sub("app").Tagged(notch.Labels{"service": "api", "zone": ""})
	notch.Must(api.CounterVec("requests_total", `Requests "handled".`, []string{"path"})).With("/a\"b\\\n<c>&\u2028\x01").Add(3)
	notch.Must(r.Scope().Counter("huge_total", "")).Add(math.MaxUint64)
	notch.Must(r.Scope().Counter("max_total", "")).Add(math.MaxInt64)
	notch.Must(r.Scope().FloatCounter("busy_seconds_total", "Invalid \xff\xfe UTF-8.", notch.WithUnit("seconds"))).Add(0.25)
	special := notch.Must(r.Scope().GaugeVec("special", "", []string{"v"}))
	special.With("nan").Set(math.NaN())
	special.With("inf").Set(math.Inf(1))
	special.With("ninf").Set(math.Inf(-1))
	special.With("tiny").Set(-1e-7)
	special.With("big").Set(1e21)
	special.With("int").Set(1e20)
	notch.Must(r.Scope().IntGauge("queue_items", "", notch.WithUnit("items"))).Set(-3)
	h := notch.Must(r.Scope().Histogram("latency_seconds", "", []float64{0.1, 1}, notch.WithExemplars(), notch.WithStripes(1)))
	h.ObserveWithExemplar(0.5, traceContext(0xab, false))
	h.Observe(2)
	big := notch.Must(r.Scope().Histogram("big", "", []float64{1}, notch.WithStripes(1)))
	link.LoadHistogram(big, []uint64{1 << 63, 1 << 62}, math.Inf(1))
	n := notch.Must(r.Scope().Histogram("native", "", nil, notch.WithNativeBuckets(0, 0)))
	n.Observe(1)
	n.Observe(-2)
	n.Observe(0)
	notch.Must(r.Scope().Counter("ex_total", "", notch.WithExemplars())).AddWithExemplar(2, traceContext(0x01, true))

	e := newEncoder(map[string]string{"service.name": "test", "a\"b": "\xff"}, modulePath, "v1.2.3", time.Unix(0, 100))
	b, points := e.encodeJSON(context.Background(), nil, r, time.Unix(1, 0), false)
	if points != 15 {
		t.Errorf("%d points, want 15", points)
	}
	decodeJSONRequest(t, b)
	// Start and exemplar times depend on when the series were created and
	// the exemplars recorded.
	hi := 100 + uint64(sinceStart(r))
	got := regexp.MustCompile(`"(startTimeUnixNano|timeUnixNano)":"(\d+)"`).ReplaceAllStringFunc(string(b), func(s string) string {
		k, v, _ := strings.Cut(s, ":")
		n, _ := strconv.ParseUint(strings.Trim(v, `"`), 10, 64)
		switch {
		case n == 1e9:
			return s
		case n < 100 || n > hi:
			t.Errorf("%s outside [100, %d]", s, hi)
		}
		return k + `:"T"`
	})
	want := `{"resourceMetrics":[{"resource":{"attributes":[{"key":"a\"b","value":{"stringValue":"` + "\uFFFD" + `"}},{"key":"service.name","value":{"stringValue":"test"}}]},` +
		`"scopeMetrics":[{"scope":{"name":"github.com/novabyte/notch","version":"v1.2.3"},"metrics":[` +
		`{"name":"app_requests_total","description":"Requests \"handled\".","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"attributes":[{"key":"service","value":{"stringValue":"api"}},{"key":"path","value":{"stringValue":"/a\"b\\\n<c>&\u2028\u0001"}}],"startTimeUnixNano":"T","timeUnixNano":"1000000000","asInt":"3"}]}},` +
		`{"name":"big","histogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","count":"13835058055282163712","sum":"Infinity","bucketCounts":["9223372036854775808","4611686018427387904"],"explicitBounds":[1]}]}},` +
		`{"name":"busy_seconds_total","description":"Invalid ` + "\uFFFD" + ` UTF-8.","unit":"s","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","asDouble":0.25}]}},` +
		`{"name":"ex_total","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","asInt":"2","exemplars":[{"timeUnixNano":"T","asInt":"2","traceId":"01010101010101010101010101010101"}]}]}},` +
		`{"name":"huge_total","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","asDouble":18446744073709552000}]}},` +
		`{"name":"latency_seconds","histogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","count":"2","sum":2.5,"bucketCounts":["0","1","1"],"explicitBounds":[0.1,1],"exemplars":[{"timeUnixNano":"T","asDouble":0.5,"spanId":"acacacacacacacac","traceId":"abababababababababababababababab"}]}]}},` +
		`{"name":"max_total","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","asInt":"9223372036854775807"}]}},` +
		`{"name":"native","exponentialHistogram":{"aggregationTemporality":2,"dataPoints":[{"startTimeUnixNano":"T","timeUnixNano":"1000000000","count":"3","sum":-1,"scale":3,"zeroCount":"1","positive":{"offset":-1,"bucketCounts":["1"]},"negative":{"offset":7,"bucketCounts":["1"]},"zeroThreshold":2.938735877055719e-39}]}},` +
		`{"name":"queue_items","unit":"{items}","gauge":{"dataPoints":[{"timeUnixNano":"1000000000","asInt":"-3"}]}},` +
		`{"name":"special","gauge":{"dataPoints":[` +
		`{"attributes":[{"key":"v","value":{"stringValue":"big"}}],"timeUnixNano":"1000000000","asDouble":1e+21},` +
		`{"attributes":[{"key":"v","value":{"stringValue":"inf"}}],"timeUnixNano":"1000000000","asDouble":"Infinity"},` +
		`{"attributes":[{"key":"v","value":{"stringValue":"int"}}],"timeUnixNano":"1000000000","asDouble":100000000000000000000},` +
		`{"attributes":[{"key":"v","value":{"stringValue":"nan"}}],"timeUnixNano":"1000000000","asDouble":"NaN"},` +
		`{"attributes":[{"key":"v","value":{"stringValue":"ninf"}}],"timeUnixNano":"1000000000","asDouble":"-Infinity"},` +
		`{"attributes":[{"key":"v","value":{"stringValue":"tiny"}}],"timeUnixNano":"1000000000","asDouble":-1e-7}]}}]}]}]}`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	pb, pbPoints := e.encode(context.Background(), nil, r, time.Unix(0, 200), false)
	checkJSON(t, e, r, time.Unix(0, 200), pb, pbPoints)
}

// TestAppendJSONFloat compares appendJSONFloat with encoding/json around
// the bounds of its exponent format. TestEncodeJSON checks NaN and the
// infinities.
func TestAppendJSONFloat(t *testing.T) {
	for _, v := range []float64{0, math.Copysign(0, -1), 1e-6, 9.99e-7, 1e-7, -1e21, 1.5e300, 5e-324, math.MaxFloat64, 123456789.125} {
		got := appendJSONFloat(nil, v)
		want, err := json.Marshal(v)
		if err != nil || string(got) != string(want) {
			t.Errorf("appendJSONFloat(%v) = %s, want %s", v, got, want)
		}
	}
}

// TestAppendJSONDelta checks that AppendJSON shows the deltas Export would
// send, as AppendRequest does, without advancing them, and that exports
// in either encoding advance them for both.
func TestAppendJSONDelta(t *testing.T) {
	rc, url := newReceiver(t)
	for _, protocol := range []string{"http/protobuf", "http/json"} {
		r := notch.NewRegistry()
		c := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
		e := mustExporter(t, r, Config{Endpoint: url, Protocol: protocol, Temporality: Delta})
		value := func(b []byte, json bool) string {
			t.Helper()
			req := decodeRequest
			if json {
				req = decodeJSONRequest
			}
			return req(t, b).metrics[0].points[0].value
		}
		c.With("a").Add(5)
		for range 2 {
			if got, gotPB := value(e.AppendJSON(nil), true), value(e.AppendRequest(nil), false); got != "int 5" || gotPB != got {
				t.Errorf("%s: AppendJSON %s, AppendRequest %s, want int 5", protocol, got, gotPB)
			}
		}
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		reqs, headers := rc.requests(t)
		if len(reqs) == 0 {
			t.Fatalf("%s: no request", protocol)
		}
		if last := reqs[len(reqs)-1]; len(last.metrics) != 1 || len(last.metrics[0].points) != 1 || last.metrics[0].points[0].value != "int 5" {
			t.Errorf("%s: exported:\n%s\nwant c_total int 5", protocol, last.render())
		}
		if ct := headers[len(headers)-1].Get("Content-Type"); (ct == jsonContentType) != (protocol == "http/json") {
			t.Errorf("%s: Content-Type %s", protocol, ct)
		}
		c.With("a").Add(2)
		if got, gotPB := value(e.AppendJSON(nil), true), value(e.AppendRequest(nil), false); got != "int 2" || gotPB != got {
			t.Errorf("%s: AppendJSON %s, AppendRequest %s, want int 2", protocol, got, gotPB)
		}
	}
}
