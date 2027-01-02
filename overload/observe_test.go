// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/httpmetrics"
	"github.com/novabyte/notch/internal/link"
)

func near(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
}

// TestObserverReads reads registries by the names AppendText writes, the
// escaped ones of UTF-8 names too, and Where on labels, the constant labels
// of Tagged scopes included: gauges, counters, funcs and histograms'
// samples. Signals of names the registry doesn't have, or of types that
// don't fit their families, have no value and are unresolved. Each case
// observes twice, with its update in between, and checks the second.
func TestObserverReads(t *testing.T) {
	type want struct {
		v          float64 // NaN for no value
		unresolved bool
	}
	none, unresolved := want{math.NaN(), false}, want{math.NaN(), true}
	for _, c := range []struct {
		name  string
		opts  []notch.RegistryOption
		setup func(s *notch.Scope) (update func())
		hs    []Heuristic
		want  []want
	}{
		{
			name: "gauge",
			setup: func(s *notch.Scope) func() {
				queue := notch.Must(s.IntGaugeVec("queue_length", "", []string{"queue"}))
				queue.With("a").Set(3)
				queue.With(`b"}\`).Set(4)
				return nil
			},
			hs: []Heuristic{
				{Name: "all", Signal: Gauge("queue_length"), Threshold: 6},
				{Name: "a", Signal: Gauge("queue_length").Where(notch.Labels{"queue": "a"}), Threshold: 3},
				{Name: "b", Signal: Gauge("queue_length").Where(notch.Labels{"queue": `b"}\`}), Threshold: 10},
				{Name: "none", Signal: Gauge("queue_length").Where(notch.Labels{"queue": "c"})},
				{Name: "missing", Signal: Gauge("missing")},
			},
			want: []want{{7, false}, {3, false}, {4, false}, none, unresolved},
		},
		{
			name: "tagged",
			setup: func(s *notch.Scope) func() {
				var calls atomic.Int64
				for _, svc := range []string{"api", `b"\`} {
					ts := s.Tagged(notch.Labels{"svc": svc, "zone": "z1"})
					notch.Must(ts.Counter("requests_total", "")).Add(uint64(len(svc)))
					notch.Must(ts.IntGauge("active", "")).Set(-int64(len(svc)))
					notch.Must(ts.CounterFunc("work_total", "", func(context.Context) float64 { return float64(calls.Add(1)) }))
					notch.Must(ts.GaugeFunc("load", "", func(context.Context) float64 { return float64(len(svc)) / 2 }))
				}
				notch.Must(s.GaugeVecFunc("queue", "", []string{"name"}, func(_ context.Context, v *notch.Values) {
					v.Set(1, "a")
					v.Set(2, "b\n")
				}))
				notch.Must(s.IntGauge("big", "")).Set(1<<62 + 1)
				return nil
			},
			hs: []Heuristic{
				{Name: "api", Signal: Gauge("requests_total").Where(notch.Labels{"svc": "api"})},
				{Name: "both", Signal: Gauge("requests_total").Where(notch.Labels{"zone": "z1"})},
				{Name: "active", Signal: Gauge("active").Where(notch.Labels{"svc": `b"\`})},
				{Name: "load", Signal: Gauge("load")},
				{Name: "work", Signal: Rate("work_total").Where(notch.Labels{"svc": "api", "zone": "z1"})},
				{Name: "queue", Signal: Gauge("queue").Where(notch.Labels{"name": "b\n"})},
				{Name: "big", Signal: Gauge("big")},
				{Name: "other zone", Signal: Gauge("requests_total").Where(notch.Labels{"zone": "z2"})},
			},
			want: []want{{3, false}, {6, false}, {-3, false}, {3, false}, {2, false}, {2, false}, {1<<62 + 1, false}, none},
		},
		{
			name: "UTF-8",
			opts: []notch.RegistryOption{notch.WithUTF8Names()},
			setup: func(s *notch.Scope) func() {
				g := notch.Must(s.GaugeVec("queue.length", "", []string{"queue.name"}))
				g.With("a").Set(2)
				g.With("b").Set(3)
				return nil
			},
			hs: []Heuristic{
				{Name: "escaped", Signal: Gauge("queue_length").Where(notch.Labels{"queue_name": "b"})},
				{Name: "registered", Signal: Gauge("queue.length")},
			},
			want: []want{{3, false}, unresolved},
		},
		{
			name: "histogram samples",
			setup: func(s *notch.Scope) func() {
				h := notch.Must(s.HistogramVec("h_seconds", "", []string{"route"}, []float64{0.1, 0.5}))
				h.With("/a").Observe(0.05)
				h.With("/a").Observe(0.2)
				h.With("/b").Observe(1)
				notch.Must(s.Counter("c_total", "")).Add(3)
				return nil
			},
			hs: []Heuristic{
				{Name: "count", Signal: Gauge("h_seconds_count")},
				{Name: "sum", Signal: Gauge("h_seconds_sum").Where(notch.Labels{"route": "/a"})},
				{Name: "le", Signal: Gauge("h_seconds_bucket").Where(notch.Labels{"le": "0.5"})},
				{Name: "inf", Signal: Gauge("h_seconds_bucket").Where(notch.Labels{"le": "+Inf", "route": "/b"})},
				{Name: "buckets", Signal: Gauge("h_seconds_bucket")},
				{Name: "no le", Signal: Gauge("h_seconds_bucket").Where(notch.Labels{"le": "0.2"})},
				{Name: "created", Signal: Gauge("h_seconds_created")},
				{Name: "prefix", Signal: Gauge("h_second")},
				{Name: "counter", Signal: Gauge("c_total")},
				{Name: "no total", Signal: Gauge("c")},
				{Name: "counter count", Signal: Gauge("c_total_count")},
			},
			want: []want{{3, false}, {0.25, false}, {2, false}, {1, false}, {1 + 2 + 2 + 0 + 0 + 1, false}, unresolved, unresolved, unresolved, {3, false}, unresolved, unresolved},
		},
		{
			name: "misfit",
			setup: func(s *notch.Scope) func() {
				h := notch.Must(s.Histogram("h_seconds", "", []float64{0.1, 0.5}))
				notch.Must(s.Gauge("g", "")).Set(2)
				notch.Must(s.Counter("c_total", "")).Add(3)
				return func() {
					for range 10 {
						h.Observe(0.2)
					}
				}
			},
			hs: []Heuristic{
				{Name: "gauge of a histogram", Signal: Gauge("h_seconds")},
				{Name: "rate of a histogram", Signal: Rate("h_seconds")},
				{Name: "quantile of a gauge", Signal: Quantile("g", 0.5)},
				{Name: "mean of a counter", Signal: Mean("c_total")},
				{Name: "quantile of a count", Signal: Quantile("h_seconds_count", 0.5)},
				{Name: "ratio", Signal: Ratio(Gauge("g"), Gauge("h_seconds"))},
				{Name: "quantile", Signal: Quantile("h_seconds", 0.5)},
				{Name: "rate of a count", Signal: Rate("h_seconds_count")},
			},
			want: []want{unresolved, unresolved, unresolved, unresolved, unresolved, unresolved, {0.3, false}, {10, false}},
		},
	} {
		reg := notch.NewRegistry(c.opts...)
		update := c.setup(reg.Scope())
		o := notch.Must(newObserver(reg, c.hs...))
		now := time.Unix(1_700_000_000, 0)
		o.Observe(now)
		if update != nil {
			update()
		}
		for i, r := range o.Observe(now.Add(time.Second)) {
			w := c.want[i]
			if r.Valid == math.IsNaN(w.v) || r.Valid && r.Value != w.v && !near(r.Value, w.v) || r.Hot != (r.Valid && r.Value > r.Threshold) || r.Unresolved != w.unresolved {
				t.Errorf("%s: %s = %+v, want %v, unresolved %v", c.name, r.Name, r, w.v, w.unresolved)
			}
		}
	}
}

func TestObserverRate(t *testing.T) {
	reg := notch.NewRegistry()
	var v atomic.Int64
	v.Store(100)
	if _, err := reg.Scope().CounterFunc("work_total", "", func(context.Context) float64 { return float64(v.Load()) }); err != nil {
		t.Fatal(err)
	}
	o := notch.Must(newObserver(reg, Heuristic{Name: "rate", Signal: Rate("work_total"), Threshold: 4}))
	now := time.Now()
	if r := o.Observe(now)[0]; r.Valid {
		t.Fatalf("first observation: %+v, want no value", r)
	}
	v.Store(110)
	now = now.Add(2 * time.Second)
	if r := o.Observe(now)[0]; !r.Valid || r.Value != 5 || !r.Hot {
		t.Fatalf("rate = %+v, want 5, hot", r)
	}
	v.Store(6)
	now = now.Add(2 * time.Second)
	if r := o.Observe(now)[0]; !r.Valid || r.Value != 3 || r.Hot {
		t.Fatalf("rate after a reset = %+v, want 3", r)
	}
	if r := o.Observe(now)[0]; r.Valid {
		t.Fatalf("rate over no time = %+v, want no value", r)
	}
}

func TestObserverHistogram(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().Histogram("latency_seconds", "", []float64{0.1, 0.2, 0.5, 1}))
	h.Observe(10) // before the first observation, so not counted
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "p50", Signal: Quantile("latency_seconds", 0.5), Threshold: 1},
		Heuristic{Name: "p90", Signal: Quantile("latency_seconds", 0.9), Threshold: 1},
		Heuristic{Name: "p99", Signal: Quantile("latency_seconds", 0.99), Threshold: 0.4},
		Heuristic{Name: "mean", Signal: Mean("latency_seconds"), Threshold: 1},
		Heuristic{Name: "few", Signal: Quantile("latency_seconds", 0.5).MinSamples(101), Threshold: 0},
		Heuristic{Name: "count", Signal: Rate("latency_seconds_count"), Threshold: 1000},
	))
	now := time.Now()
	o.Observe(now)
	for range 50 {
		h.Observe(0.05)
	}
	for range 40 {
		h.Observe(0.15)
	}
	for range 10 {
		h.Observe(0.3)
	}
	now = now.Add(time.Second)
	rs := o.Observe(now)
	for i, want := range []float64{0.1, 0.2, 0.47, 0.115, 0, 100} {
		if r := rs[i]; r.Valid != (r.Name != "few") || !near(r.Value, want) {
			t.Errorf("%s = %+v, want %v", r.Name, r, want)
		}
	}
	if !rs[2].Hot || rs[1].Hot {
		t.Errorf("p99 hot %v, p90 hot %v; want true, false", rs[2].Hot, rs[1].Hot)
	}
	now = now.Add(time.Second)
	rs = o.Observe(now)
	for _, r := range rs[:5] {
		if r.Valid {
			t.Errorf("%s without observations = %+v, want no value", r.Name, r)
		}
	}
	// The window of a signal grows until it has observations, and
	// MinSamples of them.
	h.Observe(5)
	now = now.Add(time.Second)
	rs = o.Observe(now)
	if r := rs[2]; r.Value != 1 {
		t.Errorf("p99 above the highest bound = %v, want the bound 1", r.Value)
	}
	if r := rs[4]; !r.Valid || !near(r.Value, 0.10125) {
		t.Errorf("median of 101 observations over 3 seconds = %+v, want 0.10125", r)
	}
	if r := rs[5]; !r.Valid || r.Value != 1 {
		t.Errorf("count rate = %+v, want 1", r)
	}
}

// TestObserverOutlier checks that one slow observation among fewer than
// 1/(1-q) doesn't set a high quantile, in classic and native buckets, while
// two do.
func TestObserverOutlier(t *testing.T) {
	for _, opts := range [][]notch.Option{nil, {notch.WithNativeBuckets()}} {
		reg := notch.NewRegistry()
		h := notch.Must(reg.Scope().Histogram("latency_seconds", "", notch.DefaultBuckets(), opts...))
		o := notch.Must(newObserver(reg, Heuristic{Name: "p99", Signal: Quantile("latency_seconds", 0.99).MinSamples(15), Threshold: 0.1}))
		now := time.Unix(1_700_000_000, 0)
		o.Observe(now)
		for _, slow := range []int{1, 2} {
			for i := range 15 {
				v := 0.01
				if i < slow {
					v = 0.5
				}
				h.Observe(v)
			}
			now = now.Add(time.Second)
			if r := o.Observe(now)[0]; !r.Valid || r.Hot != (slow == 2) {
				t.Errorf("native %v: %d slow of 15: %+v, want hot %v", opts != nil, slow, r, slow == 2)
			}
		}
	}
}

func TestObserverHistogramVec(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().Tagged(notch.Labels{"svc": "api"}).HistogramVec("latency_seconds", "", []string{"route"}, []float64{1, 2}))
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "all", Signal: Quantile("latency_seconds", 0.5), Threshold: 0},
		Heuristic{Name: "slow", Signal: Mean("latency_seconds").Where(notch.Labels{"route": "/slow\n", "svc": "api"}), Threshold: 0},
	))
	now := time.Now()
	o.Observe(now)
	for range 10 {
		h.With("/fast").Observe(0.5)
		h.With("/slow\n").Observe(1.5)
	}
	rs := o.Observe(now.Add(time.Second))
	if !near(rs[0].Value, 1) {
		t.Errorf("median over routes = %v, want 1", rs[0].Value)
	}
	if !near(rs[1].Value, 1.5) {
		t.Errorf("mean of /slow = %v, want 1.5", rs[1].Value)
	}
}

func TestObserverRatio(t *testing.T) {
	reg := notch.NewRegistry()
	var den atomic.Int64
	reg.Scope().GaugeFunc("num", "", func(context.Context) float64 { return 3 })
	reg.Scope().GaugeFunc("den", "", func(context.Context) float64 { return float64(den.Load()) })
	o := notch.Must(newObserver(reg, Heuristic{Name: "r", Signal: Ratio(Gauge("num"), Gauge("den")), Threshold: 1}))
	if r := o.Observe(time.Now())[0]; r.Valid {
		t.Errorf("ratio over 0 = %+v, want no value", r)
	}
	den.Store(2)
	if r := o.Observe(time.Now())[0]; !r.Valid || r.Value != 1.5 || !r.Hot {
		t.Errorf("ratio = %+v, want 1.5, hot", r)
	}
}

func TestObserverInFlight(t *testing.T) {
	reg := notch.NewRegistry()
	active := notch.Must(reg.Scope().IntGauge("active", ""))
	done := notch.Must(reg.Scope().Counter("done_total", ""))
	o := notch.Must(newObserver(reg, Heuristic{Name: "w", Signal: InFlight("active", "done_total", 10), Threshold: 0.1}))
	now := time.Unix(1_700_000_000, 0)
	active.Set(30)
	if r := o.Observe(now)[0]; r.Valid {
		t.Errorf("first observation = %+v, want no value: the rate needs two", r)
	}
	for _, c := range []struct {
		active   int64
		done     uint64
		want     float64
		hot      bool
		describe string
	}{
		{30, 100, 0.3, true, "30 in flight, 100 completed per second"},
		{30, 0, math.Inf(1), true, "30 in flight, none completed"},
		{10, 0, 0, false, "at the floor, none completed"},
		{10, 50, 0.2, true, "at the floor, 50 completed per second"},
		{5, 100, 0.025, false, "below the floor, scaled down by half"},
		{0, 100, 0, false, "none in flight"},
		{11, 1000, 0.011, false, "11 in flight, 1000 completed per second"},
	} {
		now = now.Add(time.Second)
		active.Set(c.active)
		done.Add(c.done)
		if r := o.Observe(now)[0]; !r.Valid || !near(r.Value, c.want) && r.Value != c.want || r.Hot != c.hot {
			t.Errorf("%s: %+v, want %v, hot %v", c.describe, r, c.want, c.hot)
		}
	}
}

func TestObserverValidation(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	for _, tc := range []struct {
		name string
		hs   []Heuristic
	}{
		{"no name", []Heuristic{{Signal: Gauge("g")}}},
		{"duplicate", []Heuristic{{Name: "a", Signal: Gauge("g")}, {Name: "a", Signal: Gauge("h")}}},
		{"zero", []Heuristic{{Name: "a"}}},
		{"empty", []Heuristic{{Name: "a", Signal: Gauge("")}}},
		{"quantile", []Heuristic{{Name: "a", Signal: Quantile("h", 1.5)}}},
		{"ratio", []Heuristic{{Name: "a", Signal: Ratio(Gauge("g"), Signal{})}}},
		{"threshold", []Heuristic{{Name: "a", Signal: Gauge("g"), Threshold: math.NaN()}}},
		{"floor", []Heuristic{{Name: "a", Signal: InFlight("g", "c_total", -1)}}},
	} {
		if _, err := newObserver(reg, tc.hs...); !errors.Is(err, notch.ErrInvalid) {
			t.Errorf("%s: newObserver = %v, want notch.ErrInvalid", tc.name, err)
		}
	}
}

func TestSignalString(t *testing.T) {
	for _, c := range []struct {
		s    Signal
		want string
	}{
		{Quantile("h", 0.99).Where(notch.Labels{"b": "2", "a": `"`}), `quantile(0.99, h{a="\"",b="2"})`},
		{Ratio(Rate("a_total"), Gauge("b")), "ratio(rate(a_total), gauge(b))"},
		{Mean("h"), "mean(h)"},
		{InFlight("a", "c_total", 20).Where(notch.Labels{"x": "1"}), `inflight(gauge(a{x="1"}), rate(c_total{x="1"}), 20)`},
		{Signal{}, "none"},
	} {
		if got := c.s.String(); got != c.want {
			t.Errorf("String() = %s, want %s", got, c.want)
		}
	}
}

// TestHTTPAndRuntimeSignals reads HTTP latency, throughput, in-flight, and
// Go scheduler signals from a real server instrumented with httpmetrics and
// the Go runtime collectors, and reports them unresolved before registration.
func TestHTTPAndRuntimeSignals(t *testing.T) {
	base := []Heuristic{
		{Name: "http_p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15), Threshold: 1},
		{Name: "sched_p99", Signal: Quantile("go_sched_latencies_seconds", 0.99).MinSamples(100), Threshold: 0.5, Binary: true},
	}
	reg := notch.NewRegistry()
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		t.Fatal(err)
	}
	for _, r := range notch.Must(newObserver(reg, base...)).Observe(time.Now()) {
		if !r.Unresolved {
			t.Errorf("%s without the runtime metrics nor a server: resolved", r.Name)
		}
	}
	if err := collectors.RegisterGoRuntimeMetrics(reg.Scope()); err != nil {
		t.Fatal(err)
	}
	server := notch.Must(httpmetrics.NewServer(reg.Scope(), httpmetrics.ServerConfig{}))
	ts := httptest.NewServer(server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Millisecond)
	})))
	defer ts.Close()
	hs := append(base,
		Heuristic{Name: "throughput", Signal: HTTPThroughput(), Threshold: math.Inf(1)},
		Heuristic{Name: "inflight", Signal: InFlight("http_server_active_requests", "http_server_request_duration_seconds_count", 20), Threshold: 1},
	)
	o := notch.Must(newObserver(reg, hs...))
	start := time.Now()
	o.Observe(start)
	for range 30 {
		resp, err := ts.Client().Get(ts.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	rs := o.Observe(time.Now())
	byName := map[string]Reading{}
	for _, r := range rs {
		byName[r.Name] = r
	}
	if r := byName["http_p99"]; !r.Valid || r.Value < 0.001 || r.Value > 0.5 || r.Hot {
		t.Errorf("http_p99 = %+v, want about 1ms", r)
	}
	if r := byName["throughput"]; !r.Valid || r.Value <= 0 {
		t.Errorf("throughput = %+v, want > 0", r)
	}
	if r := byName["inflight"]; !r.Valid || r.Value != 0 || r.Hot {
		t.Errorf("inflight = %+v once the requests completed, want 0", r)
	}
	for _, name := range []string{"http_p99", "sched_p99"} {
		if byName[name].Unresolved {
			t.Errorf("%s unresolved", name)
		}
	}
}

// TestSaturationHeuristics reads the heuristics from the metrics a server
// records about its workers.
func TestSaturationHeuristics(t *testing.T) {
	hs := SaturationHeuristics(100*time.Millisecond, "wait_seconds", "workers")
	var names []string
	for _, h := range hs {
		names = append(names, h.Name)
	}
	if want := []string{"wait_p99", "pool_inflight", "sched_p99"}; !slices.Equal(names, want) {
		t.Fatalf("names = %v, want %v", names, want)
	}
	if !hs[0].Binary || hs[1].Binary || !hs[2].Binary || hs[0].Threshold != 0.025 || hs[1].Threshold != 0.025 || hs[2].Threshold != 0.05 {
		t.Errorf("wait_p99 = %+v, pool_inflight = %+v, sched_p99 = %+v, want a Binary wait_p99 above 0.025, pool_inflight above 0.025 and a Binary sched_p99 above 0.05", hs[0], hs[1], hs[2])
	}
	reg := notch.NewRegistry()
	wait := notch.Must(reg.Scope().Histogram("wait_seconds", "", notch.DefaultBuckets()))
	workers := notch.Must(reg.Scope().IntGauge("workers", ""))
	o := notch.Must(newObserver(reg, hs...))
	now := time.Unix(1_700_000_000, 0)
	o.Observe(now)
	// A second of 100 requests waiting 200ms for a worker, with 40 of them
	// waiting for one or holding one now: 0.4s in the pool each.
	for range 100 {
		wait.Observe(0.2)
	}
	workers.Set(40)
	rs := o.Observe(now.Add(time.Second))
	if r := rs[0]; !r.Valid || !r.Hot || r.Value < 0.1 || r.Value > 0.25 {
		t.Errorf("wait_p99 = %+v, want hot, between 0.1 and 0.25", r)
	}
	if r := rs[1]; !r.Valid || !r.Hot || !near(r.Value, 0.4) {
		t.Errorf("pool_inflight = %+v, want hot, 0.4", r)
	}
}

// nativeQuantileOf returns the q-quantile of vs as Prometheus'
// histogram_quantile does for a native histogram of schema s with the zero
// threshold 2^-128: it counts them in buckets whose keys it computes with
// math.Log2, finds the bucket of the rank, from the top for q >= 0.5, and
// interpolates in it exponentially, or linearly in the zero bucket. A rank
// above len(vs) - 1, for a q below 1, is len(vs) - 1, from the bottom.
func nativeQuantileOf(q float64, s int, vs []float64) float64 {
	type bucket struct{ lo, hi, n float64 }
	bound := func(k int) float64 { return math.Exp2(float64(k) / math.Exp2(float64(s))) }
	pos, neg := map[int]float64{}, map[int]float64{}
	zero := 0.0
	for _, v := range vs {
		a := math.Abs(v)
		if a <= 0x1p-128 {
			zero++
			continue
		}
		k := int(math.Ceil(math.Log2(a) * math.Exp2(float64(s))))
		if v > 0 {
			pos[k]++
		} else {
			neg[k]++
		}
	}
	var bs []bucket
	for _, k := range slices.Backward(slices.Sorted(maps.Keys(neg))) {
		bs = append(bs, bucket{-bound(k), -bound(k - 1), neg[k]})
	}
	if zero > 0 {
		lo, hi := -0x1p-128, 0x1p-128
		if len(neg) == 0 && len(pos) > 0 {
			lo = 0
		} else if len(pos) == 0 && len(neg) > 0 {
			hi = 0
		}
		bs = append(bs, bucket{lo, hi, zero})
	}
	for _, k := range slices.Sorted(maps.Keys(pos)) {
		bs = append(bs, bucket{bound(k - 1), bound(k), pos[k]})
	}
	n := float64(len(vs))
	rank, b := q*n, bucket{}
	capped := q < 1 && n >= 2 && rank > n-1
	if capped {
		rank = n - 1
	}
	var f float64
	if q < 0.5 || capped {
		seen := 0.0
		for _, b = range bs {
			if seen+b.n >= rank {
				break
			}
			seen += b.n
		}
		f = (rank - seen) / b.n
	} else {
		rank, seen := (1-q)*n, 0.0
		for _, b = range slices.Backward(bs) {
			if seen+b.n >= rank {
				break
			}
			seen += b.n
		}
		f = (seen + b.n - rank) / b.n
	}
	switch {
	case b.lo <= 0 && b.hi >= 0:
		return b.lo + (b.hi-b.lo)*f
	case b.lo > 0:
		return math.Exp2(math.Log2(b.lo) + (math.Log2(b.hi)-math.Log2(b.lo))*f)
	}
	return -math.Exp2(math.Log2(-b.hi) + (math.Log2(-b.lo)-math.Log2(-b.hi))*(1-f))
}

var testQuantiles = []float64{0, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999, 1}

// quantileObserver returns an observer of the testQuantiles of the
// histogram name, and of its mean.
func quantileObserver(t *testing.T, reg *notch.Registry, name string) *observer {
	t.Helper()
	var hs []Heuristic
	for _, q := range testQuantiles {
		hs = append(hs, Heuristic{Name: fmt.Sprint(q), Signal: Quantile(name, q)})
	}
	hs = append(hs, Heuristic{Name: "mean", Signal: Mean(name)})
	return notch.Must(newObserver(reg, hs...))
}

// checkQuantiles checks the readings of a quantileObserver against the
// quantiles of vs at schema s, and their mean unless rs ends before it.
func checkQuantiles(t *testing.T, rs []Reading, s int, vs []float64) {
	t.Helper()
	for i, q := range testQuantiles {
		want := nativeQuantileOf(q, s, vs)
		if r := rs[i]; !r.Valid || !near(r.Value, want) {
			t.Errorf("quantile %v at schema %d = %+v, want %v", q, s, r, want)
		}
	}
	if len(rs) == len(testQuantiles) {
		return
	}
	sum := 0.0
	for _, v := range vs {
		sum += v
	}
	if r := rs[len(testQuantiles)]; !r.Valid || !near(r.Value, sum/float64(len(vs))) {
		t.Errorf("mean = %+v, want %v", r, sum/float64(len(vs)))
	}
}

// TestObserverNativeQuantile reads quantiles of known distributions from
// native buckets, at their schemas, and checks that they're within a
// bucket of the distributions' exact quantiles.
func TestObserverNativeQuantile(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for _, c := range []struct {
		name   string
		factor float64
		schema int
		draw   func() float64
	}{
		{"Exponential", 0, 3, func() float64 { return r.ExpFloat64() * 0.05 }},
		{"LogNormal", 1.011, 6, func() float64 { return math.Exp(r.NormFloat64()) }},
		{"Normal", 2, 0, func() float64 { return r.NormFloat64() }},
		{"WithZeros", 4, -1, func() float64 { return max(0, r.NormFloat64()) }},
		{"Negative", 1.1, 3, func() float64 { return -r.ExpFloat64() - 1 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			reg := notch.NewRegistry()
			opts := []notch.Option{notch.WithNativeMaxBuckets(1000)}
			if c.factor > 0 {
				opts = append(opts, notch.WithNativeBucketFactor(c.factor))
			}
			h := notch.Must(reg.Scope().Histogram("latency_seconds", "", nil, opts...))
			o := quantileObserver(t, reg, "latency_seconds")
			now := time.Unix(1_700_000_000, 0)
			for range 50 {
				h.Observe(c.draw())
			}
			o.Observe(now)
			// Two windows, so that the second one's buckets are the
			// changes since the first.
			for w := range 2 {
				vs := make([]float64, 1000+w)
				for i := range vs {
					vs[i] = c.draw()
					h.Observe(vs[i])
				}
				now = now.Add(time.Second)
				rs := o.Observe(now)
				checkQuantiles(t, rs, c.schema, vs)
				sorted := slices.Sorted(slices.Values(vs))
				width := math.Exp2(math.Exp2(-float64(c.schema)))
				for i, q := range testQuantiles[1 : len(testQuantiles)-1] {
					exact := sorted[int(math.Ceil(q*float64(len(vs))))-1]
					if got := rs[i+1].Value; exact != 0 && !(got/exact <= width && exact/got <= width) {
						t.Errorf("quantile %v = %v, exact %v: more than a bucket off", q, got, exact)
					}
				}
			}
		})
	}
}

// TestObserverNativeReduce reads the quantiles of the observations between
// two observations when the series halved its resolution between them, and
// when a family's series have different schemas.
func TestObserverNativeReduce(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().HistogramVec("latency_seconds", "", []string{"route"}, nil, notch.WithNativeMaxBuckets(20)))
	o := quantileObserver(t, reg, "latency_seconds")
	sel := o.nodes[0].sel
	now := time.Unix(1_700_000_000, 0)
	o.Observe(now)
	var vs []float64
	for i := range 100 {
		v := 0.1 + float64(i%10)*0.002
		vs = append(vs, v)
		h.With("/a").Observe(v)
	}
	now = now.Add(time.Second)
	checkQuantiles(t, o.Observe(now), 3, vs)
	if sel.seriesLen == 0 || sel.series[0].schema != 3 {
		t.Fatalf("schema %d before spreading the values, want 3", sel.series[0].schema)
	}
	// Values from 1ms to 8s take /a past its 20 buckets: it halves its
	// resolution three times.
	vs = vs[:0]
	for i := range 200 {
		v := 0.001 * math.Pow(10, float64(i%40)/10)
		vs = append(vs, v)
		h.With("/a").Observe(v)
	}
	now = now.Add(time.Second)
	rs := o.Observe(now)
	if sel.seriesLen == 0 || sel.series[0].schema != 0 {
		t.Fatalf("schema %d after spreading the values, want 0", sel.series[0].schema)
	}
	checkQuantiles(t, rs, 0, vs)
	// /b starts at schema 3, so the family's buckets are merged at /a's.
	vs = vs[:0]
	for i := range 50 {
		v := 0.2 + float64(i)*0.001
		vs = append(vs, v)
		h.With("/b").Observe(v)
		h.With("/a").Observe(v * 2)
		vs = append(vs, v*2)
	}
	now = now.Add(time.Second)
	checkQuantiles(t, o.Observe(now), 0, vs)
}

// TestObserverNativeNaN reads quantiles of observations that include NaN,
// which are in no bucket: a rank among them has no value, and a mean of
// them none either.
func TestObserverNativeNaN(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().Histogram("latency_seconds", "", nil, notch.WithNativeBucketFactor(2)))
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "p50", Signal: Quantile("latency_seconds", 0.5)},
		Heuristic{Name: "p99", Signal: Quantile("latency_seconds", 0.99)},
		Heuristic{Name: "min", Signal: Quantile("latency_seconds", 0.5).MinSamples(11)},
		Heuristic{Name: "max", Signal: Quantile("latency_seconds", 1)},
		Heuristic{Name: "mean", Signal: Mean("latency_seconds")},
	))
	now := time.Unix(1_700_000_000, 0)
	o.Observe(now)
	for i := range 10 {
		h.Observe(float64(i + 1))
	}
	h.Observe(math.NaN())
	rs := o.Observe(now.Add(time.Second))
	// The rank 5.5 is in the bucket (4, 8] at schema 0, with 4 of its 5.5
	// observations below it.
	if want := math.Exp2(2 + 1.5/4); !rs[0].Valid || !near(rs[0].Value, want) {
		t.Errorf("p50 = %+v, want %v", rs[0], want)
	}
	// Of 11 observations, the p99 is the largest but one (see rankOf): 10,
	// at the top of its bucket, (8, 16], and the maximum is the NaN.
	if !rs[1].Valid || rs[1].Value != 16 {
		t.Errorf("p99 = %+v, want 16", rs[1])
	}
	if !rs[2].Valid {
		t.Errorf("p50 of 11 observations with MinSamples(11) = %+v, want a value", rs[2])
	}
	if rs[3].Valid || rs[4].Valid {
		t.Errorf("maximum %+v, mean %+v among NaN observations, want no value", rs[3], rs[4])
	}
}

// TestObserverNativeClassic reads the quantiles of a histogram with native
// and classic buckets from the native ones, and its mean, count and
// classic buckets as for a classic one.
func TestObserverNativeClassic(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().Histogram("latency_seconds", "", []float64{0.1, 1}, notch.WithNativeBuckets()))
	o := quantileObserver(t, reg, "latency_seconds")
	count := notch.Must(newObserver(reg,
		Heuristic{Name: "count", Signal: Rate("latency_seconds_count")},
		Heuristic{Name: "fast", Signal: Rate("latency_seconds_bucket").Where(notch.Labels{"le": "0.1"})},
	))
	now := time.Unix(1_700_000_000, 0)
	o.Observe(now)
	count.Observe(now)
	vs := []float64{0.01, 0.02, 0.05, 0.3, 0.5}
	for _, v := range vs {
		h.Observe(v)
	}
	now = now.Add(time.Second)
	checkQuantiles(t, o.Observe(now), 3, vs)
	rs := count.Observe(now)
	if rs[0].Value != 5 || rs[1].Value != 3 {
		t.Errorf("count rate %+v, rate of le=0.1 %+v, want 5 and 3", rs[0], rs[1])
	}
}

// TestObserverForget checks that the signals start again after forget, as
// at the first observation, the throttle's throughput too.
func TestObserverForget(t *testing.T) {
	reg := notch.NewRegistry()
	c := notch.Must(reg.Scope().Counter("done_total", ""))
	o := notch.Must(newObserver(reg, Heuristic{Name: "rate", Signal: Rate("done_total")}))
	tput := notch.Must(o.compile(Rate("done_total")))
	now := time.Unix(1_700_000_000, 0)
	for i := range 4 {
		if i == 2 {
			o.forget()
		}
		c.Add(10)
		now = now.Add(time.Second)
		r := o.Observe(now)[0]
		v, ok := o.eval(tput)
		if first := i%2 == 0; r.Valid == first || ok == first || !first && (r.Value != 10 || v != 10) {
			t.Errorf("observation %d: %+v, throughput %v %v; want no value at the first observation and after forget, 10 otherwise", i, r, v, ok)
		}
	}
}

// TestObserverNamed checks that an observation reads only the families its
// signals name, runs the vec funcs that fill them but no OnCollect
// function, and that an observer of funcs alone reads no registry.
func TestObserverNamed(t *testing.T) {
	reg := notch.NewRegistry()
	var queue, hooks atomic.Int64
	reg.Scope().GaugeVecFunc("queue_length", "", []string{"queue"}, func(_ context.Context, v *notch.Values) {
		v.Set(float64(queue.Add(1)), "q")
	})
	reg.Scope().OnCollect(func(context.Context) { hooks.Add(1) })
	var other atomic.Int64
	reg.Scope().GaugeFunc("other", "", func(context.Context) float64 { return float64(other.Add(1)) })
	lat := notch.Must(reg.Scope().Histogram("latency_seconds", "", notch.DefaultBuckets()))
	lat.Observe(0.1)
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "queue", Signal: Gauge("queue_length"), Threshold: 1},
		Heuristic{Name: "count", Signal: Gauge("latency_seconds_count"), Threshold: 1},
	))
	for i := range 3 {
		rs := o.Observe(time.Now())
		if rs[0].Value != float64(i+1) || rs[1].Value != 1 {
			t.Errorf("observation %d: %+v, want the queue's length after its update, and a count of 1", i, rs)
		}
	}
	if n, h := other.Load(), hooks.Load(); n != 0 || h != 0 {
		t.Errorf("the observer read a family it doesn't need %d times, and ran %d OnCollect functions", n, h)
	}
	for _, c := range []struct {
		name string
		want bool
	}{{"queue_length", true}, {"latency_seconds", true}, {"latency", false}, {"queue_length_total", false}, {"other", false}} {
		if got := o.reader.wants(c.name); got != c.want {
			t.Errorf("wants(%q) = %v, want %v", c.name, got, c.want)
		}
	}
	calls := 0
	f := notch.Must(newObserver(reg, Heuristic{Name: "f", Signal: Func(func() (float64, bool) { calls++; return 2, true }), Threshold: 1}))
	if rs := f.Observe(time.Now()); !rs[0].Hot || rs[0].Unresolved || calls != 1 || queue.Load() != 3 {
		t.Errorf("%+v, %d calls, want hot after one call, and no scrape of the registry", rs, calls)
	}
}

// A histogram-only selector must not invoke a collector whose name just
// looks like the stem of a histogram sample. A scalar signal compiled
// later (as throughput is) can share the selector and read that sample.
func TestObserverSampleNames(t *testing.T) {
	reg := notch.NewRegistry(notch.WithUTF8Names())
	var calls atomic.Int64
	notch.Must(reg.Scope().GaugeFunc("other", "", func(context.Context) float64 { return float64(calls.Add(1)) }))
	h := notch.Must(reg.Scope().Histogram("rpc.wait", "", []float64{1}, notch.WithNativeBuckets()))
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "missing", Signal: Mean("other_sum")},
		Heuristic{Name: "misfit", Signal: Quantile("rpc_wait_count", 0.9)},
		Heuristic{Name: "mean", Signal: Mean("rpc_wait")},
	))
	throughput := notch.Must(o.compile(Rate("rpc_wait_count")))
	now := time.Unix(0, 0)
	o.Observe(now)
	o.eval(throughput)
	h.Observe(0.25)
	rs := o.Observe(now.Add(time.Second))
	if calls.Load() != 0 || !rs[0].Unresolved || !rs[1].Unresolved || !rs[2].Valid || rs[2].Value != 0.25 {
		t.Fatalf("unrelated calls: %d, readings: %+v", calls.Load(), rs)
	}
	if v, ok := o.eval(throughput); !ok || v != 1 {
		t.Errorf("throughput = %v, %v, want 1", v, ok)
	}
	if sel := o.nodes[2].sel; sel.seriesLen > 0 && (sel.series[0].native || len(sel.series[0].counts) != 0) {
		t.Error("mean collected buckets it does not use")
	}
}

func TestObserverCounterVecFuncTransientPanicDoesNotSpike(t *testing.T) {
	reg := notch.NewRegistry()
	var step atomic.Int32
	notch.Must(reg.Scope().CounterVecFunc("jobs_total", "Jobs.", []string{"pool"}, func(_ context.Context, v *notch.Values) {
		s := step.Load()
		v.Set(float64(1000+s*10), "live")
		if s == 2 {
			panic("transient")
		}
		v.Set(float64(100_000+s*5), "flaky")
	}))
	o := notch.Must(newObserver(reg, Heuristic{Name: "jobs", Signal: Rate("jobs_total"), Threshold: 1000}))
	now := time.Unix(1_700_000_000, 0)
	step.Store(1)
	o.Observe(now)

	// Step 2: flaky panics and disappears; live continues.
	step.Store(2)
	now = now.Add(time.Second)
	o.Observe(now)

	// Step 3: flaky returns with 100_015; must re-baseline instead of injecting 100_015/s.
	step.Store(3)
	now = now.Add(time.Second)
	rs := o.Observe(now)
	if !rs[0].Valid || rs[0].Value > 100 {
		t.Fatalf("CounterVecFunc reappearance after panic spiked rate: %+v, want <= 100", rs[0])
	}
}

// TestNativeQuantilePastBuckets checks that a rank past the native buckets,
// among NaN observations, has no value, whatever the sum: 3 of the 10
// observations are in buckets.
func TestNativeQuantilePastBuckets(t *testing.T) {
	for _, c := range []struct{ sum, q float64 }{{math.NaN(), 0.9}, {math.NaN(), 0.5}, {1, 0.4}, {1, 0.6}} {
		d := nativeBuckets{count: 10, sum: c.sum, zero: 1, pos: []link.Bucket{{Key: 1, Count: 1}}, neg: []link.Bucket{{Key: 1, Count: 1}}}
		if v, ok := d.quantile(c.q); ok {
			t.Errorf("sum %v: quantile(%v) = %v, want none", c.sum, c.q, v)
		}
	}
}

// TestRateAbsentResetsBase checks that a Rate signal whose series disappears
// at one observation and reappears at the next starts from zero at the
// missing observation, rather than subtracting the stale pre-absence value.
func TestRateAbsentResetsBase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		vec := notch.Must(reg.Scope().CounterVec("events_total", "", []string{"k"}))
		o := notch.Must(newObserver(reg, Heuristic{Name: "r", Signal: Rate("events_total"), Threshold: 1000}))

		vec.With("a").Add(50)
		o.Observe(time.Now())
		time.Sleep(time.Second)
		vec.With("a").Add(50) // total 100
		if rs := o.Observe(time.Now()); !rs[0].Valid || rs[0].Value != 50 {
			t.Fatalf("before absence: got %+v, want 50", rs[0])
		}

		// Delete the series so the signal is absent for one observation.
		time.Sleep(time.Second)
		vec.Delete("a")
		if rs := o.Observe(time.Now()); rs[0].Valid {
			t.Fatalf("during absence: got %+v, want invalid", rs[0])
		}

		// Recreate the series with value 120 one second later: rate should be 120/s.
		time.Sleep(time.Second)
		vec.With("a").Add(120)
		if rs := o.Observe(time.Now()); !rs[0].Valid || rs[0].Value != 120 {
			t.Fatalf("after reappearance: got %+v, want 120", rs[0])
		}
	})
}

func TestPerSeriesDeltaOnSeriesExpiry(t *testing.T) {
	reg := notch.NewRegistry()
	c := notch.Must(reg.Scope().CounterVec("reqs_total", "", []string{"route"}))
	h := notch.Must(reg.Scope().HistogramVec("lat_seconds", "", []string{"route"}, []float64{0.05, 0.1, 0.5}))
	o := notch.Must(newObserver(reg,
		Heuristic{Name: "rate", Signal: Rate("reqs_total"), Threshold: 1000},
		Heuristic{Name: "p99", Signal: Quantile("lat_seconds", 0.99), Threshold: 0.2},
	))
	t0 := time.Unix(1_700_000_000, 0)
	c.With("/a").Add(100000)
	c.With("/b").Add(50000)
	for range 100 {
		h.With("/a").Observe(0.01)
		h.With("/b").Observe(0.4)
	}
	o.Observe(t0)

	// Delete /b (which held 50,000 counts) while /a advances by only 10.
	// With aggregate-before-delta this caused a 100,010/s spike; per-series
	// delta must report exactly 10/s and /a's 0.01s latency.
	c.Delete("/b")
	h.Delete("/b")
	c.With("/a").Add(10)
	for range 10 {
		h.With("/a").Observe(0.01)
	}
	rs := o.Observe(t0.Add(time.Second))
	if !rs[0].Valid || rs[0].Value != 10 {
		t.Errorf("rate after series expiry = %+v, want 10", rs[0])
	}
	if !rs[1].Valid || rs[1].Value > 0.05 {
		t.Errorf("p99 after series expiry = %+v, want <= 0.05", rs[1])
	}
}

func TestSignalInScope(t *testing.T) {
	reg := notch.NewRegistry()
	scope := reg.Scope().Sub("edge").Tagged(notch.Labels{"env": "prod"})
	c := notch.Must(scope.CounterVec("requests_total", "", []string{"code", "route"}))
	plain := notch.Must(scope.Counter("plain_total", ""))
	c.With("200", "/api").Add(100)
	c.With("500", "/api").Add(50)
	c.With("200", "/stream").Add(80)
	plain.Add(25)

	sig := Gauge("requests_total").
		Where(notch.Labels{"code": "200", "route": "/api"}).
		In(scope)
	plainSig := Gauge("plain_total").In(scope)

	o := notch.Must(newObserver(reg,
		Heuristic{Name: "good", Signal: sig, Threshold: 1000},
		Heuristic{Name: "plain", Signal: plainSig, Threshold: 1000},
	))
	rs := o.Observe(time.Now())
	if !rs[0].Valid || rs[0].Value != 100 {
		t.Errorf("Where+In = %+v, want 100", rs[0])
	}
	if !rs[1].Valid || rs[1].Value != 25 {
		t.Errorf("In plain = %+v, want 25", rs[1])
	}
}

func TestObserveContextCanceled(t *testing.T) {
	reg := notch.NewRegistry()
	notch.Must(reg.Scope().Gauge("g", "")).Set(1)
	o := notch.Must(newObserver(reg, Heuristic{Name: "g", Signal: Gauge("g"), Threshold: 2}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, ok := o.ObserveContext(ctx, time.Now()); ok {
		t.Error("ObserveContext with canceled ctx returned ok=true, want false")
	}
}

func TestReappearingIdleSeriesDoesNotSpikeRateOrQuantile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		c := notch.Must(reg.Scope().CounterVec("events_total", "", []string{"k"}, notch.WithIdleTimeout(time.Second)))
		h := notch.Must(reg.Scope().HistogramVec("lat_seconds", "", []string{"k"}, []float64{0.05, 0.5}, notch.WithIdleTimeout(time.Second)))
		o := notch.Must(newObserver(reg,
			Heuristic{Name: "rate", Signal: Rate("events_total"), Threshold: 1000},
			Heuristic{Name: "p99", Signal: Quantile("lat_seconds", 0.99), Threshold: 0.2},
		))

		heldC := c.With("a")
		heldH := h.With("a")
		heldC.Add(10_000)
		for range 100 {
			heldH.Observe(0.4)
		}
		// Keep a sibling series active so the family remains present.
		c.With("live").Add(10)
		h.With("live").Observe(0.01)

		o.Observe(time.Now())
		// Expire "a" past its idle timeout while keeping "live" fresh.
		time.Sleep(2 * time.Second)
		c.With("live").Add(10)
		h.With("live").Observe(0.01)
		o.Observe(time.Now())

		// Reattach the old held series "a" with +1 count and +1 fast observation.
		time.Sleep(time.Second)
		heldC.Add(1)
		heldH.Observe(0.01)
		c.With("live").Add(10)
		h.With("live").Observe(0.01)
		rs := o.Observe(time.Now())
		if !rs[0].Valid || rs[0].Value > 20 {
			t.Errorf("reappearing idle counter spiked rate to %+v, want ~10 (not 10011)", rs[0])
		}
		if !rs[1].Valid || rs[1].Value > 0.1 {
			t.Errorf("reappearing idle histogram spiked p99 to %+v, want <= 0.1", rs[1])
		}
	})
}

func TestSignalInUTF8Scope(t *testing.T) {
	reg := notch.NewRegistry(notch.WithUTF8Names())
	sc := reg.Scope().Sub("my.api").Tagged(notch.Labels{"tenant.id": "acme"})
	h := notch.Must(sc.HistogramVec("http_server_request_duration_seconds", "", []string{"error_type"}, []float64{0.1, 1}))
	o := notch.Must(newObserver(reg, Heuristic{
		Name:      "tp",
		Signal:    HTTPThroughput().In(sc),
		Threshold: 1,
	}))
	t0 := time.Unix(1_700_000_000, 0)
	h.With("").Observe(0.05)
	o.Observe(t0)
	h.With("").Observe(0.05)
	h.With("").Observe(0.05)
	h.With("500").Observe(0.05)
	rs := o.Observe(t0.Add(time.Second))
	if !rs[0].Valid || rs[0].Unresolved || rs[0].Value != 2 {
		t.Errorf("HTTPThroughput().In(utf8Scope) = %+v, want valid resolved rate 2", rs[0])
	}
}
