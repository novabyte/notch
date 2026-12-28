// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
)

func TestZeroAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	r := NewRegistry()
	s := r.Scope().Sub("app").Tagged(Labels{"service": "api"})
	c := Must(s.Counter("c_total", ""))
	cs := Must(s.Counter("cs_total", "", WithStripes(4)))
	fc := Must(s.FloatCounter("f_total", ""))
	fcs := Must(s.FloatCounter("fs_total", "", WithStripes(4)))
	g := Must(s.Gauge("g", ""))
	ig := Must(s.IntGauge("ig", ""))
	h := Must(s.Histogram("h", "", DefaultBuckets()))
	hs := Must(s.Histogram("hs", "", ExponentialBuckets(1e-6, 2, 30), WithStripes(4)))
	hu := Must(s.Histogram("hu", "", DefaultBuckets(), WithStripes(1)))
	cv := Must(s.CounterVec("cv_total", "", []string{"method", "code"}))
	fv := Must(r.Scope().FloatCounterVec("fv_total", "", []string{"k"}))
	hv := Must(s.HistogramVec("hv", "", []string{"method"}, DefaultBuckets(), WithIdleTimeout(time.Hour)))
	gv := Must(s.GaugeVec("gv", "", []string{"k"}, WithMaxSeries(1)))
	igv := Must(s.IntGaugeVec("igv", "", []string{"k"}, WithIdleTimeout(time.Hour)))
	nh := Must(s.Histogram("nh", "", nil, WithNativeBuckets(0, 0)))
	nhu := Must(s.Histogram("nhu", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithStripes(1)))
	nhv := Must(s.HistogramVec("nhv", "", []string{"method"}, nil, WithNativeBuckets(0, 0), WithIdleTimeout(time.Hour)))
	nhr := Must(s.Histogram("nhr", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	tc := testTrace(0x01, true)
	ce := Must(s.Counter("ce_total", "", WithExemplars()))
	ces := Must(s.Counter("ces_total", "", WithExemplars(), WithStripes(4)))
	fce := Must(s.FloatCounter("fce_total", "", WithExemplars()))
	he := Must(s.Histogram("he", "", DefaultBuckets(), WithExemplars()))
	heu := Must(s.Histogram("heu", "", DefaultBuckets(), WithExemplars(), WithStripes(1)))
	nhe := Must(s.Histogram("nhe", "", nil, WithNativeBuckets(0, 0), WithExemplars()))
	nhbe := Must(s.Histogram("nhbe", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithExemplars()))
	hve := Must(s.HistogramVec("hve", "", []string{"method"}, DefaultBuckets(), WithExemplars(), WithIdleTimeout(time.Hour)))
	if _, err := s.GaugeFunc("gf", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	queues := []string{"a", "b", "c"}
	_, err := s.GaugeVecFunc("gvf", "", []string{"queue", "kind"}, func(v *Values) {
		for i, q := range queues {
			v.Set(float64(i), q, "x")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	ds := NewDiscard().Sub("app").Tagged(Labels{"service": "api"})
	dc := Must(ds.Counter("c_total", ""))
	dh := Must(ds.Histogram("h", "", DefaultBuckets()))
	dcv := Must(ds.CounterVec("cv_total", "", []string{"method", "code"}))
	dnhv := Must(ds.HistogramVec("nhv", "", []string{"method"}, nil, WithNativeBuckets(0, 0), WithExemplars()))
	dnhv.With("Get").Observe(0.2)
	fresh := make([]string, 1024)
	for i := range fresh {
		fresh[i] = strconv.Itoa(i)
	}
	next := 0
	cv.With("Get", "ok").Inc()
	fv.With("a").Add(1)
	hv.With("Get").Observe(1)
	gv.With("a").Set(1)
	gv.With("b").Set(1)
	igv.With("a").Inc()
	for _, v := range []float64{0.2, -0.2, 0, math.NaN()} {
		nh.Observe(v)
		nhu.Observe(v)
		nhv.With("Get").Observe(v)
		nhr.Observe(v)
		nhe.ObserveWithExemplar(v, tc)
		nhbe.ObserveWithExemplar(v, tc)
	}
	hve.With("Get").ObserveWithExemplar(1, tc)

	method, code, key, overflowed := "Get", "ok", "a", "b"
	start := time.Now()
	for _, op := range []struct {
		name string
		fn   func()
	}{
		{"Counter.Inc", func() { c.Inc() }},
		{"Counter.Add striped", func() { cs.Add(2) }},
		{"FloatCounter.Add", func() { fc.Add(0.5) }},
		{"FloatCounter.Add striped", func() { fcs.Add(0.5) }},
		{"Gauge.Set", func() { g.Set(3) }},
		{"Gauge.Add", func() { g.Add(-1) }},
		{"IntGauge.Set", func() { ig.Set(3) }},
		{"IntGauge.Add", func() { ig.Add(-2) }},
		{"IntGauge.Inc", func() { ig.Inc() }},
		{"Histogram.Observe", func() { h.Observe(0.2) }},
		{"Histogram.Observe striped", func() { hs.Observe(0.2) }},
		{"Histogram.Observe unstriped", func() { hu.Observe(0.2) }},
		{"Histogram.ObserveSince", func() { h.ObserveSince(start) }},
		{"CounterVec.With", func() { cv.With(method, code).Inc() }},
		{"FloatCounterVec.With", func() { fv.With(key).Add(1) }},
		{"HistogramVec.With idle", func() { hv.With(method).Observe(0.1) }},
		{"GaugeVec.With overflow", func() { gv.With(overflowed).Set(2) }},
		{"GaugeVec.TryWith existing", func() { _, _ = gv.TryWith(key) }},
		{"IntGaugeVec.With idle", func() { igv.With(key).Dec() }},
		{"Histogram.Observe native", func() { nh.Observe(0.2) }},
		{"Histogram.Observe native negative", func() { nh.Observe(-0.2) }},
		{"Histogram.Observe native zero", func() { nh.Observe(0) }},
		{"Histogram.Observe native NaN", func() { nh.Observe(math.NaN()) }},
		{"Histogram.Observe native unstriped", func() { nhu.Observe(0.2) }},
		{"HistogramVec.With native idle", func() { nhv.With(method).Observe(-0.2) }},
		{"Histogram.Observe native reset", func() { nhr.Observe(0.2) }},
		{"Histogram.Observe native reset negative", func() { nhr.Observe(-0.2) }},
		{"Histogram.Observe native reset zero", func() { nhr.Observe(0) }},
		{"Histogram.Observe native reset NaN", func() { nhr.Observe(math.NaN()) }},
		{"Histogram.Count native reset", func() { _ = nhr.Count() }},
		{"Counter.AddWithExemplar", func() { ce.AddWithExemplar(2, tc) }},
		{"Counter.AddWithExemplar striped", func() { ces.AddWithExemplar(2, tc) }},
		{"Counter.AddWithExemplar no option", func() { c.AddWithExemplar(2, tc) }},
		{"Counter.AddWithExemplar no trace", func() { ce.AddWithExemplar(2, TraceContext{}) }},
		{"FloatCounter.AddWithExemplar", func() { fce.AddWithExemplar(0.5, tc) }},
		{"Histogram.ObserveWithExemplar", func() { he.ObserveWithExemplar(0.2, tc) }},
		{"Histogram.ObserveWithExemplar unstriped", func() { heu.ObserveWithExemplar(0.2, tc) }},
		{"Histogram.ObserveWithExemplar native", func() { nhe.ObserveWithExemplar(0.2, tc) }},
		{"Histogram.ObserveWithExemplar both", func() { nhbe.ObserveWithExemplar(-0.2, tc) }},
		{"Histogram.ObserveWithExemplar no option", func() { h.ObserveWithExemplar(0.2, tc) }},
		{"HistogramVec.With exemplar idle", func() { hve.With(method).ObserveWithExemplar(3, tc) }},
		{"Discard Counter.Inc", func() { dc.Inc() }},
		{"Discard Histogram.Observe", func() { dh.Observe(0.2) }},
		{"Discard CounterVec.With", func() { dcv.With(method, code).Inc() }},
		{"Discard CounterVec.With new values", func() { dcv.With(fresh[next%len(fresh)], code).Inc(); next++ }},
		{"Discard CounterVec.With invalid UTF-8", func() { dcv.With("\xff", code).Inc() }},
		{"Discard HistogramVec.With native", func() { dnhv.With(key).ObserveWithExemplar(0.2, tc) }},
	} {
		if n := testing.AllocsPerRun(1000, op.fn); n != 0 {
			t.Errorf("%s: %v allocations, want 0", op.name, n)
		}
	}

	buf := r.AppendText(nil)
	if n := testing.AllocsPerRun(100, func() { buf = r.AppendText(buf[:0]) }); n != 0 {
		t.Errorf("AppendText: %v allocations, want 0", n)
	}

	var lf link.Family
	var ls link.Series
	ctx := t.Context()
	link.Collect(ctx, r, nopVisitor{}, &lf, &ls)
	if n := testing.AllocsPerRun(100, func() { link.Collect(ctx, r, nopVisitor{}, &lf, &ls) }); n != 0 {
		t.Errorf("link.Collect: %v allocations, want 0", n)
	}

	for _, created := range []bool{false, true} {
		buf = r.appendOpenMetrics(buf[:0], created)
		if n := testing.AllocsPerRun(100, func() { buf = r.appendOpenMetrics(buf[:0], created) }); n != 0 {
			t.Errorf("appendOpenMetrics (created %v): %v allocations, want 0", created, n)
		}
	}

	buf = r.appendProto(buf[:0])
	if n := testing.AllocsPerRun(100, func() { buf = r.appendProto(buf[:0]) }); n != 0 {
		t.Errorf("appendProto: %v allocations, want 0", n)
	}

	buf = r.appendOpenMetrics2(buf[:0], escapeUnderscores)
	if n := testing.AllocsPerRun(100, func() { buf = r.appendOpenMetrics2(buf[:0], escapeUnderscores) }); n != 0 {
		t.Errorf("appendOpenMetrics2: %v allocations, want 0", n)
	}

	u := utf8TestRegistry()
	un := Must(u.Scope().HistogramVec("native.seconds", "", []string{"http.route"}, []float64{1}, WithNativeBuckets(0, 0), WithExemplars()))
	ur := Must(u.Scope().Histogram("reset.seconds", "", []float64{1}, WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	uc := Must(u.Scope().Counter("ex.requests_total", "Requests.", WithExemplars()))
	for _, v := range []float64{0.2, -0.2, 0, math.NaN()} {
		un.With("/").ObserveWithExemplar(v, tc)
		ur.Observe(v)
	}
	uc.AddWithExemplar(1, tc)
	for esc := range numEscapings {
		for _, format := range []struct {
			name string
			fn   func()
		}{
			{"text", func() { buf = u.appendTextEscaped(buf[:0], esc) }},
			{"OpenMetrics", func() { buf = u.appendOpenMetricsEscaped(buf[:0], true, esc) }},
			{"protobuf", func() { buf = u.appendProtoEscaped(buf[:0], esc) }},
			{"OpenMetrics 2.0", func() { buf = u.appendOpenMetrics2(buf[:0], esc) }},
		} {
			format.fn()
			if n := testing.AllocsPerRun(100, format.fn); n != 0 {
				t.Errorf("%s with UTF-8 names, %v: %v allocations, want 0", format.name, esc, n)
			}
		}
	}

	var st link.Stats
	link.ReadStats(r, &st)
	if n := testing.AllocsPerRun(100, func() { link.ReadStats(r, &st) }); n != 0 {
		t.Errorf("link.ReadStats: %v allocations, want 0", n)
	}
	if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
		t.Fatal(err)
	}
	buf = r.AppendText(buf[:0])
	if n := testing.AllocsPerRun(100, func() { buf = r.AppendText(buf[:0]) }); n != 0 {
		t.Errorf("AppendText with self metrics: %v allocations, want 0", n)
	}
	buf = r.appendOpenMetrics(buf[:0], true)
	if n := testing.AllocsPerRun(100, func() { buf = r.appendOpenMetrics(buf[:0], true) }); n != 0 {
		t.Errorf("appendOpenMetrics with self metrics: %v allocations, want 0", n)
	}
	buf = r.appendOpenMetrics2(buf[:0], escapeUnderscores)
	if n := testing.AllocsPerRun(100, func() { buf = r.appendOpenMetrics2(buf[:0], escapeUnderscores) }); n != 0 {
		t.Errorf("appendOpenMetrics2 with self metrics: %v allocations, want 0", n)
	}
}

type nopVisitor struct{}

func (nopVisitor) Family(*link.Family) {}
func (nopVisitor) Series(*link.Series) {}

// TestScrapeGrowAllocations checks that a scrape into a buffer too small
// for it grows the buffer once, to a little more than the last output, and
// that one large enough isn't grown.
func TestScrapeGrowAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	r := benchLargeRegistry()
	out := r.AppendText(nil)
	if n := r.sizes[formatText].Load(); n != int64(len(out)) {
		t.Fatalf("last text output of %d bytes recorded as %d", len(out), n)
	}
	if n := testing.AllocsPerRun(10, func() { out = r.AppendText(nil) }); n != 1 {
		t.Errorf("a scrape into nil: %v allocations, want 1", n)
	}
	if c, n := cap(out), len(out); c < n+n/8 {
		t.Errorf("a buffer of %d bytes for %d", c, n)
	}
	exact := make([]byte, 0, len(out))
	if n := testing.AllocsPerRun(10, func() { exact = r.AppendText(exact[:0]) }); n != 0 {
		t.Errorf("a scrape into a buffer that fits the output: %v allocations, want 0", n)
	}
}
