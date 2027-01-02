// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func scrapeOpenMetrics(r *Registry, created bool) string {
	return string(r.appendOpenMetrics(nil, created))
}

// openMetricsTestRegistry returns the registry TestAppendOpenMetrics and
// TestAppendOpenMetrics2 read.
func openMetricsTestRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry()
	now := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	api := r.Scope().Sub("myapp").Tagged(Labels{"service": "api"})
	requests := Must(api.CounterVec("requests_total", `Requests "handled".`, []string{"code"}))
	requests.With("ok").Add(3)
	now.Store(int64(1500 * time.Millisecond))
	requests.With("error").Inc()
	requests.With("").Inc()
	Must(r.Scope().Gauge("temperature", "Line one\nback\\slash \"quoted\" \xff")).Set(-1.5)
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("nan").Set(math.NaN())
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("inf").Set(math.Inf(1))
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("-inf").Set(math.Inf(-1))
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("whole").Set(2)
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("big").Set(1e21)
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("tiny").Set(1e-7)
	Must(r.Scope().GaugeVec("special", "", []string{"v"})).With("zero").Set(0)
	Must(r.Scope().IntGauge("inflight", "")).Set(-7)
	now.Store(int64(2 * time.Second))
	Must(r.Scope().FloatCounter("busy_seconds_total", "Busy.", WithUnit("seconds"), WithStripes(4))).Add(3)
	Must(r.Scope().Counter("striped_total", "", WithStripes(4))).Add(5)
	now.Store(int64(3*time.Second + 7))
	h := Must(r.Scope().Tagged(Labels{"zone": "eu"}).HistogramVec("rpc_seconds", "RPC latency.", []string{"method"}, []float64{-0.5, 0, 0.25, 1, 100000, 1e6}, WithUnit("seconds")))
	h.With("Get").Observe(0.1)
	h.With("Get").Observe(2e6)
	h.With("Get").Observe(math.NaN())
	Must(r.Scope().Histogram("only_inf", "", []float64{})).Observe(2)
	capped := Must(r.Scope().CounterVec("capped_total", "", []string{"k"}, WithMaxSeries(1)))
	capped.With("a").Inc()
	capped.With("b").Add(2)
	if _, err := r.Scope().GaugeFunc("up", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterFunc("ticks_total", "Ticks.", func(context.Context) float64 { return 4 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().Sub("disk").GaugeFunc("free_bytes", "", func(context.Context) float64 { return 1 << 40 }, WithUnit("bytes")); err != nil {
		t.Fatal(err)
	}
	Must(r.Scope().CounterVec("unused_total", "No series yet.", []string{"a"}))

	return r
}

func TestAppendOpenMetrics(t *testing.T) {
	r := openMetricsTestRegistry(t)
	want := `# TYPE busy_seconds counter
# UNIT busy_seconds seconds
# HELP busy_seconds Busy.
busy_seconds_total 3.0
busy_seconds_created 1700000002.0
# TYPE capped counter
capped_total{k="__overflow__"} 2
capped_created{k="__overflow__"} 1700000003.000000007
capped_total{k="a"} 1
capped_created{k="a"} 1700000003.000000007
# TYPE disk_free_bytes gauge
# UNIT disk_free_bytes bytes
disk_free_bytes 1.099511627776e+12
# TYPE inflight gauge
inflight -7
# TYPE myapp_requests counter
# HELP myapp_requests Requests \"handled\".
myapp_requests_total{service="api",code=""} 1
myapp_requests_created{service="api",code=""} 1700000001.5
myapp_requests_total{service="api",code="error"} 1
myapp_requests_created{service="api",code="error"} 1700000001.5
myapp_requests_total{service="api",code="ok"} 3
myapp_requests_created{service="api",code="ok"} 1700000000.0
# TYPE only_inf histogram
only_inf_bucket{le="+Inf"} 1
only_inf_sum 2.0
only_inf_count 1
only_inf_created 1700000003.000000007
# TYPE rpc_seconds histogram
# UNIT rpc_seconds seconds
# HELP rpc_seconds RPC latency.
rpc_seconds_bucket{zone="eu",method="Get",le="-0.5"} 0
rpc_seconds_bucket{zone="eu",method="Get",le="0.0"} 0
rpc_seconds_bucket{zone="eu",method="Get",le="0.25"} 1
rpc_seconds_bucket{zone="eu",method="Get",le="1.0"} 1
rpc_seconds_bucket{zone="eu",method="Get",le="100000.0"} 1
rpc_seconds_bucket{zone="eu",method="Get",le="1e+06"} 1
rpc_seconds_bucket{zone="eu",method="Get",le="+Inf"} 3
rpc_seconds_sum{zone="eu",method="Get"} NaN
rpc_seconds_count{zone="eu",method="Get"} 3
rpc_seconds_created{zone="eu",method="Get"} 1700000003.000000007
# TYPE special gauge
special{v="-inf"} -Inf
special{v="big"} 1e+21
special{v="inf"} +Inf
special{v="nan"} NaN
special{v="tiny"} 1e-07
special{v="whole"} 2.0
special{v="zero"} 0.0
# TYPE striped counter
striped_total 5
striped_created 1700000002.0
# TYPE temperature gauge
# HELP temperature Line one\nback\\slash \"quoted\" ` + "\uFFFD" + `
temperature -1.5
# TYPE ticks counter
# HELP ticks Ticks.
ticks_total 4.0
# TYPE up gauge
up 1.0
# EOF
`
	got := scrapeOpenMetrics(r, true)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if err := checkOpenMetrics(got); err != nil {
		t.Error(err)
	}

	// Without created samples, the output is the same without them.
	var noCreated strings.Builder
	for line := range strings.Lines(want) {
		if name, _, _ := strings.Cut(line, " "); !strings.Contains(name, "_created") {
			noCreated.WriteString(line)
		}
	}
	got = scrapeOpenMetrics(r, false)
	if got != noCreated.String() {
		t.Errorf("without created samples, got:\n%s\nwant:\n%s", got, noCreated.String())
	}
	if err := checkOpenMetrics(got); err != nil {
		t.Error(err)
	}

	// The samples are those of the text format, with floats and le
	// values in canonical form.
	text, om := scrape(r), samplesOnly(got)
	if norm := normalizeOpenMetrics(om); norm != samplesOnly(text) {
		t.Errorf("OpenMetrics samples:\n%s\ndiffer from the text format's:\n%s", norm, samplesOnly(text))
	}

	if got := scrapeOpenMetrics(NewRegistry(), true); got != "# EOF\n" {
		t.Errorf("empty registry: %q", got)
	}
}

// normalizeOpenMetrics writes the samples of OpenMetrics output as the
// text format does: le values and floats without the .0 of integers, and
// without _created samples and exemplars.
func normalizeOpenMetrics(out string) string {
	var b strings.Builder
	for line := range strings.Lines(out) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		name, value, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		value, _, _ = strings.Cut(value, " # ")
		if strings.Contains(name, "_created") {
			continue
		}
		if i := strings.Index(name, `le="`); i >= 0 {
			le, rest, _ := strings.Cut(name[i+4:], `"`)
			name = name[:i+4] + strings.TrimSuffix(le, ".0") + `"` + rest
		}
		fmt.Fprintf(&b, "%s %s\n", name, strings.TrimSuffix(value, ".0"))
	}
	return b.String()
}

// TestCollectorFormats checks the metrics of a collector in OpenMetrics,
// OpenMetrics 2.0 and protobuf: the counters and histograms it gives a
// start count exactly from it, and the others from their registration.
func TestCollectorFormats(t *testing.T) {
	r := NewRegistry()
	r.startUnixNano = 1_700_000_000_000_000_000
	fakeClock(r)
	start := time.Unix(1_600_000_000, 250_000_000)
	_, err := link.AddCollector(r.Scope(), "test", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{
			{Kind: link.Counter, Name: "proc_cpu_seconds_total", Help: "CPU time.", Unit: "seconds", Start: start},
			{Kind: link.Histogram, Name: "proc_pause_seconds", Help: "Pauses.", Unit: "seconds", Bounds: []float64{1e-6, 1e-3, 1}, Start: start},
			{Kind: link.Gauge, Name: "proc_heap_bytes", Help: "Heap.", Unit: "bytes"},
			{Kind: link.FloatCounter, Name: "pool_waits_total", Help: "Waits.", Labels: map[string]string{"db": "main"}},
		})
		if err != nil {
			return nil, err
		}
		return func() {
			link.SetCounter(ms[0], 12)
			link.LoadHistogram(ms[1], []uint64{1, 2, 3, 4}, 7.5)
			ms[2].(*Gauge).Set(1 << 20)
			link.SetFloatCounter(ms[3], 2)
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	wantOM := `# TYPE pool_waits counter
# HELP pool_waits Waits.
pool_waits_total{db="main"} 2.0
pool_waits_created{db="main"} 1700000000.0
# TYPE proc_cpu_seconds counter
# UNIT proc_cpu_seconds seconds
# HELP proc_cpu_seconds CPU time.
proc_cpu_seconds_total 12
proc_cpu_seconds_created 1600000000.25
# TYPE proc_heap_bytes gauge
# UNIT proc_heap_bytes bytes
# HELP proc_heap_bytes Heap.
proc_heap_bytes 1.048576e+06
# TYPE proc_pause_seconds histogram
# UNIT proc_pause_seconds seconds
# HELP proc_pause_seconds Pauses.
proc_pause_seconds_bucket{le="1e-06"} 1
proc_pause_seconds_bucket{le="0.001"} 3
proc_pause_seconds_bucket{le="1.0"} 6
proc_pause_seconds_bucket{le="+Inf"} 10
proc_pause_seconds_sum 7.5
proc_pause_seconds_count 10
proc_pause_seconds_created 1600000000.25
# EOF
`
	om := scrapeOpenMetrics(r, true)
	if om != wantOM {
		t.Errorf("OpenMetrics:\n%s\nwant:\n%s", om, wantOM)
	}
	if err := checkOpenMetrics(om); err != nil {
		t.Errorf("OpenMetrics: %v", err)
	}

	wantOM2 := `# TYPE pool_waits_total counter
# HELP pool_waits_total Waits.
pool_waits_total{db="main"} 2.0 st@1700000000.0
# TYPE proc_cpu_seconds_total counter
# UNIT proc_cpu_seconds_total seconds
# HELP proc_cpu_seconds_total CPU time.
proc_cpu_seconds_total 12 st@1600000000.25
# TYPE proc_heap_bytes gauge
# UNIT proc_heap_bytes bytes
# HELP proc_heap_bytes Heap.
proc_heap_bytes 1.048576e+06
# TYPE proc_pause_seconds histogram
# UNIT proc_pause_seconds seconds
# HELP proc_pause_seconds Pauses.
proc_pause_seconds {count:10,sum:7.5,bucket:[1e-06:1,0.001:3,1.0:6,+Inf:10]} st@1600000000.25
# EOF
`
	om2 := scrapeOpenMetrics2(r)
	if om2 != wantOM2 {
		t.Errorf("OpenMetrics 2.0:\n%s\nwant:\n%s", om2, wantOM2)
	}
	if err := checkOpenMetrics2(om2); err != nil {
		t.Errorf("OpenMetrics 2.0: %v", err)
	}

	wantProto := `pool_waits_total type=0 "Waits."
  {db=main} counter 2 created=1700000000.000000000
proc_cpu_seconds_total type=0 "CPU time." unit=seconds
  {} counter 12 created=1600000000.250000000
proc_heap_bytes type=1 "Heap." unit=bytes
  {} gauge 1.048576e+06 created=-
proc_pause_seconds type=4 "Pauses." unit=seconds
  {} histogram count=10 sum=7.5 buckets=[1e-06:1 0.001:3 1:6] created=1600000000.250000000
`
	if got := renderProto(scrapeProto(t, r)); got != wantProto {
		t.Errorf("protobuf:\n%s\nwant:\n%s", got, wantProto)
	}
}

// parseCreated parses a _created value as appendCreated writes it, into
// nanoseconds since the epoch.
func parseCreated(s string) (int64, error) {
	sec, frac, ok := strings.Cut(s, ".")
	if !ok || frac == "" || len(frac) > 9 || (len(frac) > 1 && strings.HasSuffix(frac, "0")) {
		return 0, fmt.Errorf("created value %q", s)
	}
	n, err := strconv.ParseInt(sec, 10, 64)
	if err != nil {
		return 0, err
	}
	f, err := strconv.ParseUint(frac+strings.Repeat("0", 9-len(frac)), 10, 64)
	if err != nil {
		return 0, err
	}
	return n*1e9 + int64(f), nil
}

func TestAppendCreated(t *testing.T) {
	r := NewRegistry()
	for _, tc := range []struct {
		start, created int64
		want           string
	}{
		{0, 0, "0.0"},
		{1_700_000_000_000_000_000, 0, "1700000000.0"},
		{1_700_000_000_000_000_000, 1, "1700000000.000000001"},
		{1_700_000_000_000_000_000, 120_000_000, "1700000000.12"},
		{1_700_000_000_000_000_000, -1_500_000_000, "1699999998.5"},
		{1_000_000_000, -2_500_000_000, "-1.5"},
		{0, 999_999_999, "0.999999999"},
		{0, 5, "0.000000005"},
		{0, -5, "-0.000000005"},
		{0, -1_000_000_000, "-1.0"},
		{1_000_000_000, -1_000_000_000, "0.0"},
	} {
		r.startUnixNano = tc.start
		if got := string(r.appendCreated(nil, tc.created)); got != tc.want {
			t.Errorf("appendCreated(%d) from %d = %q, want %q", tc.created, tc.start, got, tc.want)
		}
	}
}

func TestOpenMetricsFloat(t *testing.T) {
	// The values of the specification's section on canonical numbers.
	for _, tc := range []struct {
		v    float64
		want string
	}{
		{0, "0.0"}, {0.001, "0.001"}, {0.002, "0.002"}, {0.01, "0.01"}, {0.1, "0.1"}, {0.9, "0.9"},
		{0.95, "0.95"}, {0.99, "0.99"}, {0.999, "0.999"}, {1, "1.0"}, {1.7, "1.7"}, {10, "10.0"},
		{1e-10, "1e-10"}, {1e-9, "1e-09"}, {1e-5, "1e-05"}, {1e-4, "0.0001"}, {1e5, "100000.0"},
		{1e6, "1e+06"}, {1e10, "1e+10"}, {-1, "-1.0"}, {math.Copysign(0, -1), "-0.0"},
		{math.Inf(1), "+Inf"}, {math.Inf(-1), "-Inf"}, {math.NaN(), "NaN"},
	} {
		if got := string(appendOpenMetricsFloat(nil, tc.v)); got != tc.want {
			t.Errorf("appendOpenMetricsFloat(%v) = %q, want %q", tc.v, got, tc.want)
		}
	}
}

func TestCheckOpenMetrics(t *testing.T) {
	wrongUnit := "# TYPE a counter\n# UNIT a seconds\n"
	for _, tc := range []struct {
		out string
		ok  bool
	}{
		{"# EOF\n", true},
		{"# EOF", false},
		{"# TYPE g gauge\ng 1\n# EOF\n", true},
		{"# TYPE g gauge\ng 1\n# EOF\n\n", false},
		{"# TYPE g gauge\ng 1\n", false},
		{"g 1\n# EOF\n", false},
		{"# TYPE g gauge\n# HELP g a\"b\ng 1\n# EOF\n", false},
		{"# TYPE g gauge\n# HELP g a\\\"b\ng 1\n# EOF\n", true},
		{"# HELP g x\n# TYPE g gauge\ng 1\n# EOF\n", false},
		{"# TYPE g gauge\ng 1\n# TYPE g gauge\ng 2\n# EOF\n", false},
		{"# TYPE g gauge\ng{a=\"1\"} 1\ng{a=\"1\"} 2\n# EOF\n", false},
		{"# TYPE g gauge\ng{a=\"1\",a=\"2\"} 1\n# EOF\n", false},
		{"# TYPE g gauge\ng{} 1\n# EOF\n", false},
		{"# TYPE g gauge\ng 1.\n# EOF\n", true},
		{"# TYPE g gauge\ng .5\n# EOF\n", true},
		{"# TYPE g gauge\ng 1e\n# EOF\n", false},
		{"# TYPE g gauge\ng inf\n# EOF\n", false},
		{"# TYPE g gauge\ng 1 2\n# EOF\n", false},
		{"# TYPE c counter\nc_total 1\nc_created 2.5\n# EOF\n", true},
		{"# TYPE c counter\nc 1\n# EOF\n", false},
		{"# TYPE c counter\nc_total NaN\n# EOF\n", false},
		{"# TYPE c counter\nc_created 1\nc_total 1\n# EOF\n", false},
		{"# TYPE c_total counter\nc_total 1\n# EOF\n", false},
		{wrongUnit + "a_total 1\n# EOF\n", false},
		{"# TYPE a_seconds counter\n# UNIT a_seconds seconds\na_seconds_total 1\n# EOF\n", true},
		{"# TYPE h histogram\nh_bucket{le=\"1.0\"} 1\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 2\n# EOF\n", true},
		{"# TYPE h histogram\nh_bucket{le=\"1\"} 1\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 2\n# EOF\n", false},
		{"# TYPE h histogram\nh_bucket{le=\"1.0\"} 1\nh_sum 3.0\nh_count 1\n# EOF\n", false},
		{"# TYPE h histogram\nh_bucket{le=\"1.0\"} 3\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 2\n# EOF\n", false},
		{"# TYPE h histogram\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 1\n# EOF\n", false},
		{"# TYPE h histogram\nh_bucket{a=\"x\",le=\"+Inf\"} 2\nh_bucket{a=\"y\",le=\"+Inf\"} 2\nh_sum{a=\"x\"} 3.0\nh_count{a=\"x\"} 2\n# EOF\n", false},
		{"# TYPE h histogram\nh_bucket{le=\"+Inf\"} 2\nh_sum 3.0\nh_count 2\n# TYPE h_count gauge\nh_count 1\n# EOF\n", false},
	} {
		if err := checkOpenMetrics(tc.out); (err == nil) != tc.ok {
			t.Errorf("checkOpenMetrics(%q) = %v, want ok %v", tc.out, err, tc.ok)
		}
	}
}

func TestTrailingCRInHelpAndCounterDoubleTotal(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("jobs_total_total", "Jobs run.\r\r")).Add(2)

	text := string(r.AppendText(nil))
	if strings.Contains(text, "\r") {
		t.Errorf("text output contains CR:\n%q", text)
	}
	if !strings.Contains(text, "# HELP jobs_total_total Jobs run.\n") {
		t.Errorf("text help mismatch:\n%s", text)
	}

	om1 := string(r.appendOpenMetrics(nil, true))
	if strings.Contains(om1, "\r") {
		t.Errorf("OM1 output contains CR:\n%q", om1)
	}
	if !strings.Contains(om1, "# TYPE jobs_total counter\n") || !strings.Contains(om1, "jobs_total_created ") {
		t.Errorf("OM1 double _total_total was over-stripped:\n%s", om1)
	}
	if err := checkOpenMetrics(om1); err != nil {
		t.Errorf("OM1 checker failed: %v\n%s", err, om1)
	}

	om2 := string(r.appendOpenMetrics2(nil, escapeUnderscores))
	if strings.Contains(om2, "\r") {
		t.Errorf("OM2 output contains CR:\n%q", om2)
	}
	if err := checkOpenMetrics2(om2); err != nil {
		t.Errorf("OM2 checker failed: %v\n%s", err, om2)
	}
}

func TestOpenMetrics1OmitsNonFiniteExemplars(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "Hist.", []float64{1}, WithExemplars()))
	nh := Must(r.Scope().Histogram("nh", "Native.", nil, WithNativeBuckets(), WithExemplars()))
	tc := TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}}
	h.ObserveWithExemplar(math.NaN(), tc)
	h.ObserveWithExemplar(math.Inf(1), tc)
	nh.ObserveWithExemplar(math.NaN(), tc)
	nh.ObserveWithExemplar(math.Inf(-1), tc)

	om1 := string(r.appendOpenMetrics(nil, false))
	if strings.Contains(om1, "trace_id") {
		t.Errorf("OM1 emitted non-finite exemplar:\n%s", om1)
	}
	if err := checkOpenMetrics(om1); err != nil {
		t.Errorf("OM1 checker failed: %v\n%s", err, om1)
	}

	om2 := string(r.appendOpenMetrics2(nil, escapeUnderscores))
	if !strings.Contains(om2, "trace_id") {
		t.Errorf("OM2 should retain non-finite exemplars:\n%s", om2)
	}
	if err := checkOpenMetrics2(om2); err != nil {
		t.Errorf("OM2 checker failed: %v\n%s", err, om2)
	}
}

func TestWallClockStepResync(t *testing.T) {
	r := NewRegistry()
	var mono atomic.Int64
	var wall atomic.Int64
	base := int64(1_700_000_000_000_000_000)
	wall.Store(base)
	r.startUnixNano = base
	r.now = mono.Load
	r.wallNow = wall.Load

	c := Must(r.Scope().Counter("c_total", "", WithExemplars()))
	c.AddWithExemplar(1, testTrace(0x01, true))
	h := Must(r.Scope().Histogram("h", "", []float64{1}, WithExemplars()))
	h.ObserveWithExemplar(0.5, testTrace(0x02, true))

	// Small jitter below wallDriftThreshold must not shift wallBase (which
	// would move unchanged exemplar timestamps backwards).
	mono.Add(int64(10 * time.Millisecond))
	wall.Add(int64(5 * time.Millisecond))
	r.resyncWall()
	if got := r.wallBase(); got != base {
		t.Fatalf("small jitter shifted wallBase to %d, want %d", got, base)
	}

	mono.Store(int64(time.Second))
	wall.Store(base + int64(11*time.Second))

	om := scrapeOpenMetrics(r, true)
	// Existing cumulative series keep their frozen creation time so wall-clock
	// jumps never look like counter resets to OpenMetrics/OTLP receivers.
	if !strings.Contains(om, "c_created 1700000000.0\n") {
		t.Errorf("existing created timestamp shifted across wall-clock step:\n%s", om)
	}
	// Exemplar timestamps track the resynced wall clock in both OM 1.0 and OM 2.0
	// without double-adding wallOffset on OM 2.0 histograms.
	if !strings.Contains(om, " 1700000010.0\n") {
		t.Errorf("exemplar timestamp did not track wall-clock step:\n%s", om)
	}
	om2 := string(r.appendOpenMetrics2(nil, escapeUnderscores))
	if !strings.Contains(om2, " 0.5 1700000010.0") || strings.Contains(om2, "1700000020.0") {
		t.Errorf("OpenMetrics 2.0 histogram exemplar timestamp wrong (double wallOffset?):\n%s", om2)
	}
	// New series created after the wall-clock step capture the resynced wall clock.
	c2 := Must(r.Scope().Counter("c2_total", ""))
	c2.Inc()
	om = scrapeOpenMetrics(r, true)
	if !strings.Contains(om, "c2_created 1700000011.0\n") {
		t.Errorf("new series created timestamp did not track wall-clock step:\n%s", om)
	}
	if got := r.wallBase(); got != base+int64(10*time.Second) {
		t.Errorf("wallBase = %d, want %d", got, base+int64(10*time.Second))
	}
	wallStart, elapsed := link.Clock(r)
	if wallStart.UnixNano() != base || elapsed != time.Second {
		t.Errorf("link.Clock = (%d, %v), want (%d, 1s)", wallStart.UnixNano(), elapsed, base)
	}
}
