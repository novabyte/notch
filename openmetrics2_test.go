// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"math"
	"testing"
)

func scrapeOpenMetrics2(r *Registry) string {
	return string(r.appendOpenMetrics2(nil, escapeUnderscores))
}

// TestAppendOpenMetrics2 scrapes the registry of TestAppendOpenMetrics in
// OpenMetrics 2.0: counters keep their names and have their start times
// inline, without _created samples, but for counter funcs, whose start
// isn't known, and histograms are one line.
func TestAppendOpenMetrics2(t *testing.T) {
	r := openMetricsTestRegistry(t)
	Must(r.Scope().Counter("exemplars_total", "", WithExemplars())).AddWithExemplar(2, testTrace(0x0a, true))
	want := `# TYPE busy_seconds_total counter
# UNIT busy_seconds_total seconds
# HELP busy_seconds_total Busy.
busy_seconds_total 3.0 st@1700000002.0
# TYPE capped_total counter
capped_total{k="__overflow__"} 2 st@1700000003.000000007
capped_total{k="a"} 1 st@1700000003.000000007
# TYPE disk_free_bytes gauge
# UNIT disk_free_bytes bytes
disk_free_bytes 1.099511627776e+12
# TYPE exemplars_total counter
exemplars_total 2 st@1700000003.000000007 # {trace_id="0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a",span_id="1a1a1a1a1a1a1a1a"} 2 1700000003.000000007
# TYPE inflight gauge
inflight -7
# TYPE myapp_requests_total counter
# HELP myapp_requests_total Requests \"handled\".
myapp_requests_total{service="api",code=""} 1 st@1700000001.5
myapp_requests_total{service="api",code="error"} 1 st@1700000001.5
myapp_requests_total{service="api",code="ok"} 3 st@1700000000.0
# TYPE only_inf histogram
only_inf {count:1,sum:2.0,bucket:[+Inf:1]} st@1700000003.000000007
# TYPE rpc_seconds histogram
# UNIT rpc_seconds seconds
# HELP rpc_seconds RPC latency.
rpc_seconds{zone="eu",method="Get"} {count:3,sum:NaN,bucket:[-0.5:0,0.0:0,0.25:1,1.0:1,100000.0:1,1e+06:1,+Inf:3]} st@1700000003.000000007
# TYPE special gauge
special{v="-inf"} -Inf
special{v="big"} 1e+21
special{v="inf"} +Inf
special{v="nan"} NaN
special{v="tiny"} 1e-07
special{v="whole"} 2.0
special{v="zero"} 0.0
# TYPE striped_total counter
striped_total 5 st@1700000002.0
# TYPE temperature gauge
# HELP temperature Line one\nback\\slash \"quoted\" ` + "\uFFFD" + `
temperature -1.5
# TYPE ticks_total counter
# HELP ticks_total Ticks.
ticks_total 4.0
# TYPE up gauge
up 1.0
# EOF
`
	got := scrapeOpenMetrics2(r)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if err := checkOpenMetrics2(got); err != nil {
		t.Error(err)
	}
	if got := scrapeOpenMetrics2(NewRegistry()); got != "# EOF\n" {
		t.Errorf("empty registry: %q", got)
	}
}

// TestOpenMetrics2Spec writes the examples of the specification, adapted
// to what this package records: counters end in _total and their
// exemplars' values are their increments, numbers are canonical, the zero
// threshold is fixed, and a histogram keeps one exemplar per bucket.
func TestOpenMetrics2Spec(t *testing.T) {
	r := NewRegistry(WithUTF8Names())
	now := fakeClock(r)
	r.startUnixNano = 1520430000_123000000
	at := func(ns int64) { now.Store(ns - r.startUnixNano) }
	trace := testTrace(0x0a, false)

	foo := Must(r.Scope().Counter("foo_total", "", WithExemplars()))
	cpu := Must(r.Scope().FloatCounterVec("process.cpu_seconds_total", "Total user and system CPU time spent in seconds.", []string{"node.name"}, WithUnit("seconds")))
	reads := Must(r.Scope().CounterVec("foodb.read.errors_total", "The number of errors in the read path for fooDb.", []string{"service.name"}))
	classic := Must(r.Scope().Histogram("foo_seconds", "", []float64{0, 1e-05, 0.0001, 0.1, 1, 10, 100000, 1e+06, 1e+23, 1.1e+23}))
	get := Must(r.Scope().HistogramVec("acme_http_request_seconds", "", []string{"path", "method"}, nil, WithNativeBucketFactor(schemaFactor(7)))).With("/api/v1", "GET")
	both := Must(r.Scope().Histogram("bar_seconds", "", []float64{0.01, 0.1, 1, 10}, WithNativeBucketFactor(schemaFactor(0)), WithExemplars()))

	foo.Add(16)
	at(1520879606_100000000)
	foo.AddWithExemplar(1, trace)
	cpu.With("my_node").Add(4.20072246e+06)
	reads.With("my_service").Add(3482)
	for _, o := range []struct {
		v float64
		n int
	}{{5e-5, 5}, {0.05, 3}, {0.5, 2}, {5, 1}, {5e5, 4}, {1e10, 1}, {1.05e23, 1}} {
		for range o.n {
			classic.Observe(o.v)
		}
	}
	// The buckets of the specification's example with all fields.
	for _, o := range []struct {
		key int32
		n   int
	}{{-1, 5}, {0, 7}, {4, 10}, {5, 9}, {6, 8}, {7, 8}} {
		for range o.n {
			get.Observe(nativeBound(o.key, 7))
		}
	}
	for range 5 {
		get.Observe(-nativeBound(1, 7))
	}
	for range 7 {
		get.Observe(-nativeBound(2, 7))
	}
	// A histogram with both kinds keeps the latest exemplar of each
	// classic bucket, so 9.8 replaces 1.67.
	for range 7 {
		both.Observe(0.05)
	}
	both.Observe(0.75)
	both.Observe(1.5)
	both.Observe(1.75)
	for range 4 {
		both.Observe(3)
	}
	at(1520879607_700000000)
	both.ObserveWithExemplar(0.054, trace)
	at(1520879602_890000000)
	both.ObserveWithExemplar(1.67, trace)
	at(1520879607_789000000)
	both.ObserveWithExemplar(9.8, trace)

	sum := func(h *Histogram) string { return string(appendOpenMetricsFloat(nil, h.Sum())) }
	ex := `# {trace_id="0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a"}`
	want := `# TYPE acme_http_request_seconds histogram
acme_http_request_seconds{path="/api/v1",method="GET"} {count:59,sum:` + sum(get) + `,schema:7,zero_threshold:2.938735877055719e-39,zero_count:0,negative_spans:[1:2],negative_buckets:[5,7],positive_spans:[-1:2,3:4],positive_buckets:[5,7,10,9,8,8]} st@1520430000.123
# TYPE bar_seconds histogram
bar_seconds {count:17,sum:` + sum(both) + `,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0,positive_spans:[-4:1,3:5],positive_buckets:[8,1,3,4,0,1],bucket:[0.01:0,0.1:8,1.0:9,10.0:17,+Inf:17]} st@1520430000.123 ` + ex + ` 0.054 1520879607.7 ` + ex + ` 9.8 1520879607.789
# TYPE foo_seconds histogram
foo_seconds {count:17,sum:` + sum(classic) + `,bucket:[0.0:0,1e-05:0,0.0001:5,0.1:8,1.0:10,10.0:11,100000.0:11,1e+06:15,1e+23:16,1.1e+23:17,+Inf:17]} st@1520430000.123
# TYPE foo_total counter
foo_total 17 st@1520430000.123 ` + ex + ` 1 1520879606.1
# TYPE "foodb.read.errors_total" counter
# HELP "foodb.read.errors_total" The number of errors in the read path for fooDb.
{"foodb.read.errors_total","service.name"="my_service"} 3482 st@1520879606.1
# TYPE "process.cpu_seconds_total" counter
# UNIT "process.cpu_seconds_total" seconds
# HELP "process.cpu_seconds_total" Total user and system CPU time spent in seconds.
{"process.cpu_seconds_total","node.name"="my_node"} 4.20072246e+06 st@1520879606.1
# EOF
`
	got := string(r.appendOpenMetrics2(nil, escapeNone))
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if err := checkOpenMetrics2(got); err != nil {
		t.Error(err)
	}
}

// TestOpenMetrics2Native writes histograms with native buckets: their
// spans cover gaps of up to two empty buckets, their counts include NaN,
// and the exemplars of one with native buckets only come sorted by value.
func TestOpenMetrics2Native(t *testing.T) {
	r := NewRegistry()
	fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	h := Must(r.Scope().Histogram("h_seconds", "", nil, WithNativeBucketFactor(schemaFactor(0))))
	for _, v := range []float64{
		1, 2, 2, 8, 64, 64, 64, // keys 0, 1, 3 and 6: gaps of one and two
		1 << 20, math.Inf(1), // keys 20 and 1025, spans of their own
		-0.25, -1, 0, math.NaN(),
	} {
		h.Observe(v)
	}
	// The 8 slots of a histogram with native buckets only keep the latest
	// exemplar of each range of values (see nativeExemplarSlot).
	ex := Must(r.Scope().Histogram("ex_seconds", "", nil, WithNativeBucketFactor(schemaFactor(0)), WithExemplars()))
	for _, v := range []float64{20, 300, 1, math.NaN(), 0.1, -2000, 100, 8} {
		ex.ObserveWithExemplar(v, testTrace(0x01, false))
	}
	empty := Must(r.Scope().Histogram("empty_seconds", "", nil, WithNativeBuckets()))
	empty.Observe(math.NaN())
	both := Must(r.Scope().Histogram("both_seconds", "", []float64{1}, WithNativeBucketFactor(schemaFactor(-4))))
	both.Observe(math.NaN())
	both.Observe(0.5)

	want := `# TYPE both_seconds histogram
both_seconds {count:2,sum:NaN,schema:-4,zero_threshold:2.938735877055719e-39,zero_count:0,positive_spans:[0:1],positive_buckets:[1],bucket:[1.0:1,+Inf:2]} st@1700000000.0
# TYPE empty_seconds histogram
empty_seconds {count:1,sum:NaN,schema:3,zero_threshold:2.938735877055719e-39,zero_count:0} st@1700000000.0
# TYPE ex_seconds histogram
ex_seconds {count:8,sum:NaN,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0,negative_spans:[11:1],negative_buckets:[1],positive_spans:[-3:13],positive_buckets:[1,0,0,1,0,0,1,0,1,0,1,0,1]} st@1700000000.0`
	for _, v := range []string{"NaN", "-2000.0", "0.1", "1.0", "8.0", "20.0", "100.0", "300.0"} {
		want += ` # {trace_id="01010101010101010101010101010101"} ` + v + " 1700000000.0"
	}
	want += fmt.Sprintf(`
# TYPE h_seconds histogram
h_seconds {count:13,sum:NaN,schema:0,zero_threshold:2.938735877055719e-39,zero_count:1,negative_spans:[-2:3],negative_buckets:[1,0,1],positive_spans:[0:7,13:1,%d:1],positive_buckets:[1,2,0,1,0,0,3,1,1]} st@1700000000.0
# EOF
`, nativeKey(math.Inf(1), 0)-21)
	got := scrapeOpenMetrics2(r)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if err := checkOpenMetrics2(got); err != nil {
		t.Error(err)
	}
}

func TestCheckOpenMetrics2(t *testing.T) {
	native := "# TYPE h histogram\nh {count:3,sum:3.0,schema:0,zero_threshold:2.938735877055719e-39,zero_count:1,%s} st@1.0\n# EOF\n"
	classic := "# TYPE h histogram\nh {count:2,sum:3.0,bucket:[1.0:1,+Inf:2]} st@1.0%s\n# EOF\n"
	ex := " # {trace_id=\"1\"} %s 1.5"
	for _, tc := range []struct {
		out string
		ok  bool
	}{
		{"# EOF\n", true},
		{"# EOF", false},
		{"# TYPE g gauge\ng 1\n# EOF\n", true},
		{"# TYPE g gauge\ng 1.5\n# EOF\n", true},
		{"# TYPE g gauge\ng -7\n# EOF\n", true},
		{"# TYPE g gauge\ng 1.50\n# EOF\n", false},
		{"# TYPE g gauge\ng 01\n# EOF\n", false},
		{"# TYPE g gauge\ng 1e3\n# EOF\n", false},
		{"# TYPE g gauge\ng +Inf\n# EOF\n", true},
		{"# TYPE g gauge\ng 1 st@1.0\n# EOF\n", false},
		{"# TYPE g gauge\ng 1 # {a=\"b\"} 1 1.0\n# EOF\n", false},
		{"# TYPE g gauge\ng 1 2\n# EOF\n", false},
		{"# TYPE g gauge\n# TYPE g gauge\ng 1\n# EOF\n", false},
		{"# HELP g x\n# TYPE g gauge\ng 1\n# EOF\n", false},
		{"# TYPE g gauge\n# HELP g x\n# UNIT g x\ng_x 1\n# EOF\n", false},
		{"# TYPE g_x gauge\n# UNIT g_x x\n# HELP g_x a\\\"b\ng_x 1\n# EOF\n", true},
		{"# TYPE g_x gauge\n# HELP g_x a\"b\ng_x 1\n# EOF\n", false},
		{"# TYPE g gauge\ng{a=\"1\"} 1\ng{a=\"1\"} 2\n# EOF\n", false},
		{"# TYPE g gauge\ng 1\n# TYPE g gauge\ng 2\n# EOF\n", false},
		{"# TYPE \"g\" gauge\ng 1\n# EOF\n", false},
		{"# TYPE \"a.b\" gauge\n{\"a.b\",\"c.d\"=\"v\"} 1.0\n# EOF\n", true},
		{"# TYPE \"a.b\" gauge\na.b 1.0\n# EOF\n", false},
		// Counters keep their names, and have their start times before
		// their exemplars.
		{"# TYPE c_total counter\nc_total 1 st@1.5\n# EOF\n", true},
		{"# TYPE c_total counter\nc_total 1.0\n# EOF\n", true},
		{"# TYPE c_seconds_total counter\n# UNIT c_seconds_total seconds\nc_seconds_total 1\n# EOF\n", true},
		{"# TYPE c_total counter\n# UNIT c_total seconds\nc_total 1\n# EOF\n", false},
		{"# TYPE c counter\nc_total 1\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1\nc_created 1.5\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total NaN\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total -1\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1 st@1.5" + fmt.Sprintf(ex, "1") + "\n# EOF\n", true},
		{"# TYPE c_total counter\nc_total 1" + fmt.Sprintf(ex, "1") + " st@1.5\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1 st@1e9\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1 # {trace_id=\"1\"} 1\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1" + fmt.Sprintf(ex, "1") + fmt.Sprintf(ex, "1") + "\n# EOF\n", false},
		// Histograms are one line.
		{fmt.Sprintf(classic, ""), true},
		{fmt.Sprintf(classic, fmt.Sprintf(ex, "0.5")+fmt.Sprintf(ex, "2.0")), true},
		{fmt.Sprintf(classic, fmt.Sprintf(ex, "2.0")+fmt.Sprintf(ex, "0.5")), false},
		{fmt.Sprintf(classic, fmt.Sprintf(ex, "0.5")+fmt.Sprintf(ex, "0.75")), false},
		{fmt.Sprintf(classic, fmt.Sprintf(ex, "NaN")), true},
		{"# TYPE h histogram\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 2\n# EOF\n", false},
		{"# TYPE h histogram\nh 2\n# EOF\n", false},
		{"# TYPE h histogram\nh{le=\"x\"} {count:2,sum:3.0,bucket:[+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[1:1,+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[1.0:3,+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[1.0:1,+Inf:1]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[1.0:1]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[2.0:1,1.0:1,+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {sum:3.0,count:2,bucket:[+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2, sum:3.0,bucket:[+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2.0,sum:3.0,bucket:[+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3,bucket:[+Inf:2]}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:2,sum:3.0,bucket:[+Inf:2]} st@1.0 st@2.0\n# EOF\n", false},
		{fmt.Sprintf(native, "positive_spans:[0:1,3:1],positive_buckets:[1,1]"), true},
		{fmt.Sprintf(native, "negative_spans:[-2:1],negative_buckets:[1],positive_spans:[0:1],positive_buckets:[1]"), true},
		{fmt.Sprintf(native, "positive_spans:[-3:3],positive_buckets:[1,0,1]"), true},
		{fmt.Sprintf(native, "positive_spans:[0:4],positive_buckets:[1,0,0,1]"), true},
		{fmt.Sprintf(native, "positive_spans:[0:5],positive_buckets:[1,0,0,0,1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1,2:1],positive_buckets:[1,1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:3],positive_buckets:[0,1,1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[1,1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:2],positive_buckets:[1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[3]"), false},
		{fmt.Sprintf(native, "positive_spans:[],positive_buckets:[]"), false},
		{fmt.Sprintf(native, "positive_buckets:[2],positive_spans:[0:1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[2],negative_spans:[0:1],negative_buckets:[1]"), false},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[2],bucket:[1.0:3,+Inf:3]"), true},
		{fmt.Sprintf(native, "positive_spans:[0:1],positive_buckets:[2],bucket:[1.0:3,+Inf:2]"), false},
		{"# TYPE h histogram\nh {count:3,sum:NaN,schema:0,zero_threshold:2.938735877055719e-39,zero_count:1,positive_spans:[0:1],positive_buckets:[1]}\n# EOF\n", true},
		{"# TYPE h histogram\nh {count:3,sum:NaN,schema:9,zero_threshold:2.938735877055719e-39,zero_count:3}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:3,sum:NaN,schema:0,zero_threshold:1e-128,zero_count:3}\n# EOF\n", true},
		{"# TYPE h histogram\nh {count:3,sum:NaN,schema:0,zero_threshold:-1.0,zero_count:3}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:3,sum:NaN,schema:0,zero_count:3}\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:3,sum:3.0,schema:0,zero_threshold:0.0,zero_count:3}" + fmt.Sprintf(ex, "2.0") + fmt.Sprintf(ex, "-1.0") + "\n# EOF\n", false},
		{"# TYPE h histogram\nh {count:3,sum:3.0,schema:0,zero_threshold:0.0,zero_count:3}" + fmt.Sprintf(ex, "NaN") + fmt.Sprintf(ex, "-1.0") + fmt.Sprintf(ex, "-1.0") + "\n# EOF\n", true},
		// Examples of the specification.
		{"# TYPE foo_total counter\nfoo_total 17.0 st@1520430000.123\n# EOF\n", true},
		{"# TYPE foo histogram\nfoo {count:17,sum:324789.3,bucket:[0.0:0,1e-05:0,0.0001:5,0.1:8,1.0:10,10.0:11,100000.0:11,1e+06:15,1e+23:16,1.1e+23:17,+Inf:17]} st@1520430000.123\n# EOF\n", true},
		{"# TYPE \"process.cpu.seconds\" counter\n# HELP \"process.cpu.seconds\" Total user and system CPU time spent in seconds.\n{\"process.cpu.seconds\",\"node.name\"=\"my_node\"} 4.20072246e+06\n# EOF\n", true},
		// Canonical numbers where the specification has 1.2e2 and 1e-4.
		{"# TYPE acme_http_request_seconds histogram\nacme_http_request_seconds{path=\"/api/v1\",method=\"GET\"} {count:59,sum:120.0,schema:7,zero_threshold:0.0001,zero_count:0,negative_spans:[1:2],negative_buckets:[5,7],positive_spans:[-1:2,3:4],positive_buckets:[5,7,10,9,8,8]} st@1520430000.123\n# EOF\n", true},
		{"# TYPE foo histogram\nfoo {count:17,sum:324789.3,schema:0,zero_threshold:0.0001,zero_count:0,positive_spans:[0:2],positive_buckets:[5,12],bucket:[0.01:0,0.1:8,1.0:11,10.0:17,+Inf:17]} st@1520430000.123 # {} 0.054 1520879607.7 # {trace_id=\"KOO5S4vxi0o\"} 1.67 1520879602.890\n# EOF\n", true},
	} {
		if err := checkOpenMetrics2(tc.out); (err == nil) != tc.ok {
			t.Errorf("checkOpenMetrics2(%q) = %v, want ok %v", tc.out, err, tc.ok)
		}
	}
}

// BenchmarkAppendOpenMetrics2 scrapes the registries of
// BenchmarkAppendText (Classic), BenchmarkAppendProtoNative (Native) and
// BenchmarkAppendTextLarge (Large) in OpenMetrics 2.0.
func BenchmarkAppendOpenMetrics2(b *testing.B) {
	for _, tc := range []struct {
		name string
		r    *Registry
	}{{"Classic", benchScrapeRegistry()}, {"Native", benchNativeRegistry()}, {"Large", benchLargeRegistry()}} {
		b.Run(tc.name, func(b *testing.B) {
			buf := tc.r.appendOpenMetrics2(nil, escapeUnderscores)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = tc.r.appendOpenMetrics2(buf[:0], escapeUnderscores)
			}
		})
	}
}
