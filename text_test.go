// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"encoding"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/race"
)

// textTestRegistry returns the registry TestAppendText and TestCollect
// read.
func textTestRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry()
	now := fakeClock(r)
	api := r.Scope().Sub("myapp").Tagged(Labels{"service": "api"})
	requests := Must(api.CounterVec("requests_total", "Requests handled.", []string{"code"}))
	requests.With("ok").Add(3)
	now.Store(int64(time.Second))
	requests.With("error").Inc()
	Must(r.Scope().Gauge("temperature", "Line one\nback\\slash")).Set(-1.5)
	Must(r.Scope().FloatCounter("busy_seconds_total", "", WithStripes(4))).Add(0.25)
	h := Must(r.Scope().Histogram("latency_seconds", "Latency.", []float64{0.1, 1}))
	h.Observe(0.0625)
	h.Observe(0.5)
	h.Observe(2)
	hv := Must(r.Scope().Tagged(Labels{"zone": "eu"}).HistogramVec("rpc_seconds", "", []string{"method"}, []float64{0.1, 1}))
	hv.With("Get").Observe(0.5)
	hv.With("Get").Observe(math.NaN())
	Must(r.Scope().Histogram("only_inf", "", []float64{})).Observe(2)
	Must(r.Scope().GaugeVec("escape", "", []string{"v"})).With("a\"b\\c\nd\xff").Set(1)
	if _, err := r.Scope().GaugeFunc("up", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterFunc("ticks_total", "", func(context.Context) float64 { return math.Inf(1) }); err != nil {
		t.Fatal(err)
	}
	Must(r.Scope().CounterVec("unused_total", "No series yet.", []string{"a"}))
	return r
}

// TestNotTextAppender checks that a Registry isn't an
// encoding.TextAppender, so log/slog and encoding/json don't scrape one
// they're given, which could deadlock in an OnCollect function that logs,
// and that it has none of its root scope's methods.
func TestNotTextAppender(t *testing.T) {
	if _, ok := any(NewRegistry()).(encoding.TextAppender); ok {
		t.Error("a Registry is an encoding.TextAppender")
	}
	var methods []string
	for m := range reflect.TypeFor[*Registry]().Methods() {
		methods = append(methods, m.Name)
	}
	if want := []string{"AppendText", "Handler", "Scope", "WriteTo"}; !slices.Equal(methods, want) {
		t.Errorf("Registry has the methods %v, want %v", methods, want)
	}
}

func TestAppendText(t *testing.T) {
	r := textTestRegistry(t)
	want := `# TYPE busy_seconds_total counter
busy_seconds_total 0.25
# TYPE escape gauge
escape{v="a\"b\\c\nd` + "\uFFFD" + `"} 1
# HELP latency_seconds Latency.
# TYPE latency_seconds histogram
latency_seconds_bucket{le="0.1"} 1
latency_seconds_bucket{le="1"} 2
latency_seconds_bucket{le="+Inf"} 3
latency_seconds_sum 2.5625
latency_seconds_count 3
# HELP myapp_requests_total Requests handled.
# TYPE myapp_requests_total counter
myapp_requests_total{service="api",code="error"} 1
myapp_requests_total{service="api",code="ok"} 3
# TYPE only_inf histogram
only_inf_bucket{le="+Inf"} 1
only_inf_sum 2
only_inf_count 1
# TYPE rpc_seconds histogram
rpc_seconds_bucket{zone="eu",method="Get",le="0.1"} 0
rpc_seconds_bucket{zone="eu",method="Get",le="1"} 1
rpc_seconds_bucket{zone="eu",method="Get",le="+Inf"} 2
rpc_seconds_sum{zone="eu",method="Get"} NaN
rpc_seconds_count{zone="eu",method="Get"} 2
# HELP temperature Line one\nback\\slash
# TYPE temperature gauge
temperature -1.5
# TYPE ticks_total counter
ticks_total +Inf
# TYPE up gauge
up 1
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestValues(t *testing.T) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", ""))
	c.Add(5)
	c.Inc()
	if got := c.Value(); got != 6 {
		t.Errorf("counter = %d, want 6", got)
	}
	fc := Must(r.Scope().FloatCounter("f_total", ""))
	fc.Add(1.5)
	fc.Add(math.NaN())
	fc.AddWithExemplar(math.NaN(), TraceContext{})
	fc.Add(math.Copysign(0, -1))
	fc.Add(1.5)
	if got := fc.Value(); got != 3 {
		t.Errorf("float counter = %v, want 3", got)
	}
	for _, v := range []float64{-1, math.Inf(-1), -math.SmallestNonzeroFloat64} {
		p := mustPanic(t, fmt.Sprintf("FloatCounter.Add(%v)", v), func() { fc.Add(v) })
		if msg, _ := p.(string); !strings.HasPrefix(msg, "notch: ") {
			t.Errorf("FloatCounter.Add(%v) panicked with %v", v, p)
		}
		mustPanic(t, fmt.Sprintf("FloatCounter.AddWithExemplar(%v)", v), func() { fc.AddWithExemplar(v, TraceContext{}) })
	}
	if got := fc.Value(); got != 3 {
		t.Errorf("float counter after the panics = %v, want 3", got)
	}
	g := Must(r.Scope().Gauge("g", ""))
	g.Set(10)
	g.Add(2.5)
	g.Sub(0.5)
	g.Inc()
	g.Dec()
	g.Dec()
	if got := g.Value(); got != 11 {
		t.Errorf("gauge = %v, want 11", got)
	}
	h := Must(r.Scope().Histogram("h", "", []float64{1}))
	h.Observe(0.5)
	h.ObserveDuration(2e9)
	if h.Count() != 2 || h.Sum() != 2.5 {
		t.Errorf("histogram count %d sum %v, want 2 and 2.5", h.Count(), h.Sum())
	}
	h.ObserveSince(time.Now().Add(-3 * time.Second))
	if h.Count() != 3 || h.Sum() < 5.5 || h.Sum() > 60 {
		t.Errorf("after ObserveSince, histogram count %d sum %v, want 3 and about 5.5", h.Count(), h.Sum())
	}
}

// TestHelpAllocations checks that help with invalid UTF-8 is made valid
// once, at registration, for every format and escaping scheme, and that
// writing the text format's HELP line doesn't make it valid again.
func TestHelpAllocations(t *testing.T) {
	r := NewRegistry(WithUTF8Names())
	Must(r.Scope().Gauge("a.b", "x\xffy\\z\n")).Set(1)
	for esc := range numEscapings {
		name := escapeName("a.b", esc, false)
		if esc == escapeNone {
			name = `"a.b"`
		}
		if text := string(r.appendTextEscaped(nil, esc)); !strings.HasPrefix(text, "# HELP "+name+" x\uFFFDy\\\\z\\n\n") {
			t.Errorf("text format, %v: %q", esc, text)
		}
		want := "# HELP " + name + " x\uFFFDy\\\\z\\n\n"
		if om := string(r.appendOpenMetricsEscaped(nil, false, esc)); !strings.Contains(om, want) {
			t.Errorf("OpenMetrics, %v: no %q in %q", esc, want, om)
		}
		if om2 := string(r.appendOpenMetrics2(nil, esc)); !strings.Contains(om2, want) {
			t.Errorf("OpenMetrics 2.0, %v: no %q in %q", esc, want, om2)
		}
	}
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	b := make([]byte, 0, 64)
	if n := testing.AllocsPerRun(10, func() { b = appendHelp(b[:0], "x\xffy") }); n != 0 || string(b) != "x\xffy" {
		t.Errorf("appendHelp: %q in %v allocations, want it as it is in 0", b, n)
	}
}

func TestScrapeCache(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().GaugeVec("g", "", []string{"k"}))
	v.With("b").Set(1)
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"b\"} 1\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	v.With("a").Set(2)
	v.With("c").Set(3)
	want := "# TYPE g gauge\ng{k=\"a\"} 2\ng{k=\"b\"} 1\ng{k=\"c\"} 3\n"
	if got := scrape(r); got != want {
		t.Fatalf("after adding series: got %q, want %q", got, want)
	}
	v.With("b").Set(4)
	if v.v.fam.changes.Load() != nil {
		t.Error("an update left changes for the next listing")
	}
	want = strings.Replace(want, "1\n", "4\n", 1)
	if got := scrape(r); got != want {
		t.Fatalf("after an update: got %q, want %q", got, want)
	}
}

type shortWriter struct{ limit int }

func (w shortWriter) Write(p []byte) (int, error) {
	if len(p) > w.limit {
		return w.limit, nil
	}
	return len(p), nil
}

func TestWriteToShortWrite(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "Count.")).Inc()
	n, err := r.WriteTo(shortWriter{limit: 3})
	if !errors.Is(err, io.ErrShortWrite) || n != 3 {
		t.Errorf("WriteTo(shortWriter{3}) = %d, %v; want 3, io.ErrShortWrite", n, err)
	}
}
