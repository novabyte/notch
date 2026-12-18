// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

// traceContext returns a trace context whose IDs repeat the byte b, with a
// span unless noSpan is set.
func traceContext(b byte, noSpan bool) notch.TraceContext {
	var tc notch.TraceContext
	for i := range tc.TraceID {
		tc.TraceID[i] = b
	}
	if !noSpan {
		for i := range tc.SpanID {
			tc.SpanID[i] = b + 1
		}
	}
	return tc
}

// normalizeExemplars checks that the exemplar times of r are from lo to
// hi, and replaces them with T.
func (r *request) normalizeExemplars(t *testing.T, lo, hi uint64) {
	t.Helper()
	for _, m := range r.metrics {
		for _, p := range m.points {
			for i, x := range p.exemplars {
				rest, ts, _ := strings.Cut(x, "@")
				var n uint64
				if _, err := fmt.Sscan(ts, &n); err != nil || n < lo || n > hi {
					t.Errorf("%s: exemplar %s outside [%d, %d]", m.name, x, lo, hi)
				}
				p.exemplars[i] = rest + "@T"
			}
		}
	}
}

func TestEncodeExemplars(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}, notch.WithExemplars()))
	c.With("a").AddWithExemplar(3, traceContext(0x11, false))
	c.With("b").Inc()
	notch.Must(r.Scope().Counter("huge_total", "", notch.WithExemplars())).AddWithExemplar(math.MaxUint64, traceContext(0x22, true))
	notch.Must(r.Scope().FloatCounter("f_total", "", notch.WithExemplars(), notch.WithStripes(4))).AddWithExemplar(0.5, traceContext(0x33, false))
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1, 2}, notch.WithExemplars()))
	h.ObserveWithExemplar(0.5, traceContext(0x44, false))
	h.ObserveWithExemplar(3, traceContext(0x55, false))
	h.Observe(1.5)
	n := notch.Must(r.Scope().Histogram("n", "", nil, notch.WithNativeBuckets(0, 0), notch.WithExemplars()))
	n.ObserveWithExemplar(0.001, traceContext(0x66, false))
	n.ObserveWithExemplar(-2, traceContext(0x77, false))
	nb := notch.Must(r.Scope().Histogram("nb", "", []float64{1}, notch.WithNativeBuckets(0, 0), notch.WithExemplars()))
	nb.ObserveWithExemplar(5, traceContext(0x88, false))
	// Without the option, or without a trace, there's no exemplar.
	notch.Must(r.Scope().Counter("plain_total", "")).AddWithExemplar(1, traceContext(0x99, false))
	notch.Must(r.Scope().Histogram("plain_seconds", "", []float64{1})).ObserveWithExemplar(1, traceContext(0x99, false))
	notch.Must(r.Scope().Counter("untraced_total", "", notch.WithExemplars())).AddWithExemplar(1, notch.TraceContext{})

	e := newEncoder(nil, modulePath, "", time.Unix(0, 100))
	b, points := e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
	checkJSON(t, e, r, time.Unix(1, 0), b, points)
	req := decodeRequest(t, b)
	req.normalizeStarts(t, 100, 100+uint64(sinceStart(r)))
	req.normalizeExemplars(t, 100, 100+uint64(sinceStart(r)))
	got := req.render()
	want := `resource 
scope github.com/novabyte/notch 
c_total sum temporality=2 monotonic ""
  {k=a} start=100 time=1000000000 int 3
    exemplar 11111111111111111111111111111111:1212121212121212 int 3@T
  {k=b} start=100 time=1000000000 int 1
f_total sum temporality=2 monotonic ""
  {} start=100 time=1000000000 double 0.5
    exemplar 33333333333333333333333333333333:3434343434343434 double 0.5@T
h histogram temporality=2 ""
  {} start=100 time=1000000000 count=3 sum=5 buckets=[1 1 1] bounds=[1 2]
    exemplar 44444444444444444444444444444444:4545454545454545 double 0.5@T
    exemplar 55555555555555555555555555555555:5656565656565656 double 3@T
huge_total sum temporality=2 monotonic ""
  {} start=100 time=1000000000 double 1.8446744073709552e+19
    exemplar 22222222222222222222222222222222: double 1.8446744073709552e+19@T
n exponential temporality=2 ""
  {} start=100 time=1000000000 count=2 sum=-1.999 scale=3 zero=0 zt=2.938735877055719e-39 neg=7:[1] pos=-80:[1]
    exemplar 77777777777777777777777777777777:7878787878787878 double -2@T
    exemplar 66666666666666666666666666666666:6767676767676767 double 0.001@T
nb exponential temporality=2 ""
  {} start=100 time=1000000000 count=1 sum=5 scale=3 zero=0 zt=2.938735877055719e-39 pos=18:[1]
    exemplar 88888888888888888888888888888888:8989898989898989 double 5@T
plain_seconds histogram temporality=2 ""
  {} start=100 time=1000000000 count=1 sum=1 buckets=[1 0] bounds=[1]
plain_total sum temporality=2 monotonic ""
  {} start=100 time=1000000000 int 1
untraced_total sum temporality=2 monotonic ""
  {} start=100 time=1000000000 int 1
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestDeltaExemplars checks that with delta temporality an exemplar is sent
// once, by the first export that succeeds after it was recorded.
func TestDeltaExemplars(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", "", notch.WithExemplars()))
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1}, notch.WithExemplars()))
	d := newDeltaTest(t, r, false)
	exemplars := func(points map[string]point) string {
		var s []string
		for _, k := range []string{"c_total{}", "h{}"} {
			for _, x := range points[k].exemplars {
				trace, _, _ := strings.Cut(x, ":")
				s = append(s, k+trace[:2])
			}
		}
		return strings.Join(s, " ")
	}

	c.AddWithExemplar(1, traceContext(0x11, false))
	h.ObserveWithExemplar(0.5, traceContext(0x22, false))
	tick(r)
	if got := exemplars(d.export(1)); got != "c_total{}11 h{}22" {
		t.Errorf("first export: %q", got)
	}
	if got := exemplars(d.export(2)); got != "" {
		t.Errorf("export without new exemplars: %q", got)
	}
	h.ObserveWithExemplar(2, traceContext(0x33, false))
	tick(r)
	if got := exemplars(d.encode(3, false)); got != "h{}33" {
		t.Errorf("request: %q", got)
	}
	// A failed export's exemplars go with the next one.
	if got := exemplars(d.encode(3, true)); got != "h{}33" {
		t.Errorf("failed export: %q", got)
	}
	d.discard()
	c.AddWithExemplar(2, traceContext(0x44, false))
	tick(r)
	if got := exemplars(d.export(4)); got != "c_total{}44 h{}33" {
		t.Errorf("export after a failed one: %q", got)
	}
	if got := exemplars(d.export(5)); got != "" {
		t.Errorf("export without new exemplars: %q", got)
	}
	// Cumulative temporality sends the latest exemplars every time.
	b, _ := d.cumul.encode(context.Background(), nil, r, time.Unix(6, 0), false)
	if got := exemplars(d.points(b)); got != "c_total{}44 h{}22 h{}33" {
		t.Errorf("cumulative: %q", got)
	}
}

// TestDeltaExemplarsSameTime checks that with delta temporality an
// exemplar recorded at the time an export starts on the registry's clock,
// as on Windows, whose clock moves on only every few milliseconds, goes
// with the next export, whether it was recorded before the export or
// after.
func TestDeltaExemplarsSameTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		c := notch.Must(r.Scope().Counter("c_total", "", notch.WithExemplars()))
		d := newDeltaTest(t, r, false)
		traces := func(points map[string]point) string {
			var s []string
			for _, x := range points["c_total{}"].exemplars {
				s = append(s, x[:2])
			}
			return strings.Join(s, " ")
		}

		// In the bubble, the clock moves on only when the test sleeps.
		c.AddWithExemplar(1, traceContext(0x11, false))
		if got := traces(d.export(1)); got != "" {
			t.Errorf("export at the time of the exemplar: %q, want it in the next", got)
		}
		time.Sleep(time.Millisecond)
		if got := traces(d.export(2)); got != "11" {
			t.Errorf("next export: %q, want 11", got)
		}
		c.AddWithExemplar(1, traceContext(0x22, false))
		if got := traces(d.export(3)); got != "" {
			t.Errorf("export at the time of the exemplar: %q, want it in the next", got)
		}
		time.Sleep(time.Millisecond)
		if got := traces(d.export(4)); got != "22" {
			t.Errorf("next export: %q, want 22", got)
		}
		if got := traces(d.export(5)); got != "" {
			t.Errorf("export without new exemplars: %q", got)
		}
	})
}
