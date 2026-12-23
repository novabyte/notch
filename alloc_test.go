// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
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
	// Observations of a family with resets take a path of their own, and
	// its scrapes hold the series' native mutex.
	nhr := Must(s.Histogram("nhr", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	// Exemplars, which the scrapes below write too.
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
	// A vec func that sets the series it set before.
	queues := []string{"a", "b", "c"}
	_, err := s.GaugeVecFunc("gvf", "", []string{"queue", "kind"}, func(v *Values) {
		for i, q := range queues {
			v.Set(float64(i), q, "x")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// The metrics of a scope from NewDiscard, whose Vecs return one series
	// for any values.
	ds := NewDiscard().Sub("app").Tagged(Labels{"service": "api"})
	dc := Must(ds.Counter("c_total", ""))
	dh := Must(ds.Histogram("h", "", DefaultBuckets()))
	dcv := Must(ds.CounterVec("cv_total", "", []string{"method", "code"}))
	dnhv := Must(ds.HistogramVec("nhv", "", []string{"method"}, nil, WithNativeBuckets(0, 0), WithExemplars()))
	dnhv.With("Get").Observe(0.2)
	fresh := make([]string, 1001)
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
	// Native buckets allocate a chunk when an observation first lands in
	// its range.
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
	for name, fn := range map[string]func(){
		"Counter.Inc":                             func() { c.Inc() },
		"Counter.Add striped":                     func() { cs.Add(2) },
		"FloatCounter.Add":                        func() { fc.Add(0.5) },
		"FloatCounter.Add striped":                func() { fcs.Add(0.5) },
		"Gauge.Set":                               func() { g.Set(3) },
		"Gauge.Add":                               func() { g.Add(-1) },
		"IntGauge.Set":                            func() { ig.Set(3) },
		"IntGauge.Add":                            func() { ig.Add(-2) },
		"IntGauge.Inc":                            func() { ig.Inc() },
		"Histogram.Observe":                       func() { h.Observe(0.2) },
		"Histogram.Observe striped":               func() { hs.Observe(0.2) },
		"Histogram.Observe unstriped":             func() { hu.Observe(0.2) },
		"Histogram.ObserveSince":                  func() { h.ObserveSince(start) },
		"CounterVec.With":                         func() { cv.With(method, code).Inc() },
		"FloatCounterVec.With":                    func() { fv.With(key).Add(1) },
		"HistogramVec.With idle":                  func() { hv.With(method).Observe(0.1) },
		"GaugeVec.With overflow":                  func() { gv.With(overflowed).Set(2) },
		"GaugeVec.TryWith existing":               func() { _, _ = gv.TryWith(key) },
		"IntGaugeVec.With idle":                   func() { igv.With(key).Dec() },
		"Histogram.Observe native":                func() { nh.Observe(0.2) },
		"Histogram.Observe native negative":       func() { nh.Observe(-0.2) },
		"Histogram.Observe native zero":           func() { nh.Observe(0) },
		"Histogram.Observe native NaN":            func() { nh.Observe(math.NaN()) },
		"Histogram.Observe native unstriped":      func() { nhu.Observe(0.2) },
		"HistogramVec.With native idle":           func() { nhv.With(method).Observe(-0.2) },
		"Histogram.Observe native reset":          func() { nhr.Observe(0.2) },
		"Histogram.Observe native reset negative": func() { nhr.Observe(-0.2) },
		"Histogram.Observe native reset zero":     func() { nhr.Observe(0) },
		"Histogram.Observe native reset NaN":      func() { nhr.Observe(math.NaN()) },
		"Histogram.Count native reset":            func() { _ = nhr.Count() },
		"Counter.AddWithExemplar":                 func() { ce.AddWithExemplar(2, tc) },
		"Counter.AddWithExemplar striped":         func() { ces.AddWithExemplar(2, tc) },
		"Counter.AddWithExemplar no option":       func() { c.AddWithExemplar(2, tc) },
		"Counter.AddWithExemplar no trace":        func() { ce.AddWithExemplar(2, TraceContext{}) },
		"FloatCounter.AddWithExemplar":            func() { fce.AddWithExemplar(0.5, tc) },
		"Histogram.ObserveWithExemplar":           func() { he.ObserveWithExemplar(0.2, tc) },
		"Histogram.ObserveWithExemplar unstriped": func() { heu.ObserveWithExemplar(0.2, tc) },
		"Histogram.ObserveWithExemplar native":    func() { nhe.ObserveWithExemplar(0.2, tc) },
		"Histogram.ObserveWithExemplar both":      func() { nhbe.ObserveWithExemplar(-0.2, tc) },
		"Histogram.ObserveWithExemplar no option": func() { h.ObserveWithExemplar(0.2, tc) },
		"HistogramVec.With exemplar idle":         func() { hve.With(method).ObserveWithExemplar(3, tc) },
		"Discard Counter.Inc":                     func() { dc.Inc() },
		"Discard Histogram.Observe":               func() { dh.Observe(0.2) },
		"Discard CounterVec.With":                 func() { dcv.With(method, code).Inc() },
		"Discard CounterVec.With new values":      func() { dcv.With(fresh[next], code).Inc(); next++ },
		"Discard CounterVec.With invalid UTF-8":   func() { dcv.With("\xff", code).Inc() },
		"Discard HistogramVec.With native":        func() { dnhv.With(key).ObserveWithExemplar(0.2, tc) },
	} {
		if n := testing.AllocsPerRun(1000, fn); n != 0 {
			t.Errorf("%s: %v allocations, want 0", name, n)
		}
	}

	buf := r.AppendText(nil)
	if n := testing.AllocsPerRun(100, func() { buf = r.AppendText(buf[:0]) }); n != 0 {
		t.Errorf("AppendText: %v allocations, want 0", n)
	}

	var lf link.Family
	var ls link.Series
	link.Collect(context.Background(), r, nopVisitor{}, &lf, &ls)
	if n := testing.AllocsPerRun(100, func() { link.Collect(context.Background(), r, nopVisitor{}, &lf, &ls) }); n != 0 {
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

	// A registry with UTF-8 names, quoted or escaped, with native buckets
	// and exemplars too.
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
		for name, fn := range map[string]func(){
			"text":            func() { buf = u.appendTextEscaped(buf[:0], esc) },
			"OpenMetrics":     func() { buf = u.appendOpenMetricsEscaped(buf[:0], true, esc) },
			"protobuf":        func() { buf = u.appendProtoEscaped(buf[:0], esc) },
			"OpenMetrics 2.0": func() { buf = u.appendOpenMetrics2(buf[:0], esc) },
		} {
			fn()
			if n := testing.AllocsPerRun(100, fn); n != 0 {
				t.Errorf("%s with UTF-8 names, %v: %v allocations, want 0", name, esc, n)
			}
		}
	}

	// The self metrics: reading the counts, and scrapes that count
	// themselves and update the self metrics.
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

func BenchmarkCounter(b *testing.B) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", ""))
	cs := Must(r.Scope().Counter("cs_total", "", WithStripes(0)))
	b.Run("Inc", func(b *testing.B) {
		for b.Loop() {
			c.Inc()
		}
	})
	b.Run("IncParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.Inc()
			}
		})
	})
	b.Run("IncParallelStriped", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				cs.Inc()
			}
		})
	})
}

func BenchmarkFloatCounter(b *testing.B) {
	r := NewRegistry()
	c := Must(r.Scope().FloatCounter("c_total", ""))
	cs := Must(r.Scope().FloatCounter("cs_total", "", WithStripes(0)))
	b.Run("Add", func(b *testing.B) {
		for b.Loop() {
			c.Add(0.5)
		}
	})
	b.Run("AddParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.Add(0.5)
			}
		})
	})
	b.Run("AddParallelStriped", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				cs.Add(0.5)
			}
		})
	})
}

func BenchmarkGauge(b *testing.B) {
	g := Must(NewRegistry().Scope().Gauge("g", ""))
	b.Run("Set", func(b *testing.B) {
		for b.Loop() {
			g.Set(1)
		}
	})
	b.Run("AddParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				g.Add(1)
			}
		})
	})
}

// latencies returns n request latencies in seconds, spread over the
// default buckets. With enough of them, the branch predictor can't learn
// their sequence, as it would with a few repeated ones.
func latencies(n int) []float64 {
	rng := rand.New(rand.NewPCG(1, 2))
	v := make([]float64, n)
	for i := range v {
		v[i] = math.Exp(rng.NormFloat64()*1.5) / 10
	}
	return v
}

// BenchmarkHistogram observes request latencies into histograms with the
// default buckets, then with native buckets only, striped (the default)
// and not, with both (Both, unstriped), and with WithNativeReset
// (NativeReset).
func BenchmarkHistogram(b *testing.B) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", DefaultBuckets()))
	hu := Must(r.Scope().Histogram("hu", "", DefaultBuckets(), WithStripes(1)))
	hn := Must(r.Scope().Histogram("hn", "", nil, WithNativeBuckets(0, 0)))
	hnu := Must(r.Scope().Histogram("hnu", "", nil, WithNativeBuckets(0, 0), WithStripes(1)))
	hb := Must(r.Scope().Histogram("hb", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithStripes(1)))
	// The observations of a family with resets take a path of their own.
	hnr := Must(r.Scope().Histogram("hnr", "", nil, WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	// A labeled family's series pick at most 4 stripes.
	hl := Must(r.Scope().HistogramVec("hl", "", []string{"route"}, DefaultBuckets())).With("/")
	values := latencies(1 << 16)
	for _, v := range values {
		hn.Observe(v)
		hnu.Observe(v)
		hb.Observe(v)
		hnr.Observe(v)
	}
	for _, tc := range []struct {
		name string
		h    *Histogram
	}{{"", h}, {"Unstriped", hu}, {"Native", hn}, {"NativeUnstriped", hnu}, {"Both", hb}, {"NativeReset", hnr}, {"Labeled", hl}} {
		b.Run("Observe"+tc.name, func(b *testing.B) {
			i := 0
			for b.Loop() {
				tc.h.Observe(values[i&(1<<16-1)])
				i++
			}
		})
		b.Run("ObserveParallel"+tc.name, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					tc.h.Observe(values[i&(1<<16-1)])
					i++
				}
			})
		})
	}
	b.Run("ObserveSince", func(b *testing.B) {
		start := time.Now()
		for b.Loop() {
			h.ObserveSince(start)
		}
	})
}

func BenchmarkBucket(b *testing.B) {
	values := latencies(1 << 16)
	for _, bounds := range [][]float64{DefaultBuckets(), ExponentialBuckets(0.0001, 1.5, 30)} {
		b.Run(fmt.Sprint(len(bounds)), func(b *testing.B) {
			i, n := 0, 0
			for b.Loop() {
				n += bucket(bounds, values[i&(1<<16-1)])
				i++
			}
			sink = n
		})
	}
}

var sink int

func BenchmarkVecWith(b *testing.B) {
	r := NewRegistry()
	v := Must(r.Scope().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"procedure", "code"}))
	vi := Must(r.Scope().CounterVec("rpci_total", "", []string{"procedure", "code"}, WithIdleTimeout(time.Hour)))
	procedures := make([]string, 64)
	for i := range procedures {
		procedures[i] = fmt.Sprintf("/myapp.api.v1.ApiService/Method%d", i)
		v.With(procedures[i], "ok")
		vi.With(procedures[i], "ok")
	}
	b.Run("Hit", func(b *testing.B) {
		i := 0
		for b.Loop() {
			v.With(procedures[i&63], "ok").Inc()
			i++
		}
	})
	b.Run("HitParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				v.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
	})
	b.Run("HitParallelIdle", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				vi.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
	})

	// A large family looked up in random order, so lookups miss the
	// caches, and probes past other series cost more, as in a server with
	// many series. Past its cap, values without a series miss the index
	// twice before they find the overflow series.
	const n = 10000
	vl := Must(r.Scope().CounterVec("large_total", "", []string{"procedure", "code"}, WithMaxSeries(n)))
	paths, codes, missing := make([]string, n), make([]string, n), make([]string, n)
	for i := range n {
		paths[i] = fmt.Sprintf("/svc/Method%d", i/10)
		codes[i] = fmt.Sprint(200 + i%10)
		missing[i] = fmt.Sprintf("/svc/Missing%d", i)
		vl.With(paths[i], codes[i])
	}
	order := rand.New(rand.NewPCG(1, 2)).Perm(n)
	b.Run("HitLarge", func(b *testing.B) {
		i := 0
		for b.Loop() {
			j := order[i%n]
			vl.With(paths[j], codes[j]).Inc()
			i++
		}
	})
	b.Run("OverflowLarge", func(b *testing.B) {
		i := 0
		for b.Loop() {
			j := order[i%n]
			vl.With(missing[j], codes[j]).Inc()
			i++
		}
	})

	// Lookups of the 64 procedures in a family of 10,000 other series,
	// while another goroutine creates and deletes series of it, which takes
	// the family's lock and changes its index (churn/s is that goroutine's
	// rate).
	vc := Must(r.Scope().CounterVec("churn_total", "", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range n {
		vc.With(fmt.Sprintf("/svc/Background%d", i), "200")
	}
	for _, p := range procedures {
		vc.With(p, "ok")
	}
	churn := make([]string, 1024)
	for i := range churn {
		churn[i] = fmt.Sprintf("/svc/Churn%d", i)
	}
	b.Run("HitParallelChurn", func(b *testing.B) {
		var stop atomic.Bool
		var churned atomic.Int64
		done := make(chan struct{})
		start := time.Now()
		go func() {
			defer close(done)
			for i := 0; !stop.Load(); i++ {
				k := churn[i%len(churn)]
				vc.With(k, "500").Inc()
				vc.Delete(k, "500")
				churned.Add(1)
			}
		}()
		b.RunParallel(func(pb *testing.PB) {
			i := rand.IntN(64)
			for pb.Next() {
				vc.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
		stop.Store(true)
		<-done
		b.ReportMetric(float64(churned.Load())/time.Since(start).Seconds(), "churn/s")
	})

	// The Vecs of a scope from NewDiscard return their one series after
	// the lookup misses.
	vd := Must(NewDiscard().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"procedure", "code"}))
	b.Run("Discard", func(b *testing.B) {
		i := 0
		for b.Loop() {
			vd.With(procedures[i&63], "ok").Inc()
			i++
		}
	})
}

// BenchmarkVecCreate creates series with 3 labels in a family that isn't
// scraped, as a server may create its series before its first scrape. The
// family grows to 100,000 series, then the benchmark starts over with a
// new one.
func BenchmarkVecCreate(b *testing.B) {
	const n = 100_000
	methods := []string{"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT", "QUERY"}
	values := make([][3]string, n)
	for i := range values {
		values[i] = [3]string{fmt.Sprintf("/api/v1/item/%d", i/100), methods[(i/10)%10], strconv.Itoa(200 + i%10)}
	}
	var v *CounterVec
	i := n
	b.ReportAllocs()
	for b.Loop() {
		if i == n {
			b.StopTimer()
			v = Must(NewRegistry().Scope().CounterVec("requests_total", "", []string{"path", "method", "code"}, WithMaxSeries(0)))
			i = 0
			b.StartTimer()
		}
		x := values[i]
		v.With(x[0], x[1], x[2]).Inc()
		i++
	}
}

// BenchmarkSweepHuge sweeps a family of a million series with an idle
// timeout, none of them idle yet, as each scrape does before it lists
// them. In Churn, another goroutine creates series of the family and
// deletes them, which takes the family's lock, and the benchmark reports
// how long a creation took on average (create-ns) and at most
// (create-max-ns); its allocations are that goroutine's. Sweeps are a
// millisecond apart, as scrapes are apart.
func BenchmarkSweepHuge(b *testing.B) {
	r := NewRegistry()
	v := Must(r.Scope().CounterVec("huge_total", "", []string{"procedure", "code"}, WithMaxSeries(0), WithIdleTimeout(time.Hour)))
	for i := range 1_000_000 {
		v.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(200+i%10))
	}
	f := v.v.fam
	f.sweep(r.now())
	b.Run("Quiet", func(b *testing.B) {
		for b.Loop() {
			f.sweep(r.now())
		}
	})
	b.Run("Churn", func(b *testing.B) {
		churn := make([]string, 1024)
		for i := range churn {
			churn[i] = fmt.Sprintf("/svc/Churn%d", i)
		}
		var stop atomic.Bool
		var total, longest time.Duration
		creations := 0
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; !stop.Load(); i++ {
				k := churn[i%len(churn)]
				start := time.Now()
				v.With(k, "500").Inc()
				d := time.Since(start)
				total += d
				longest = max(longest, d)
				creations++
				v.Delete(k, "500")
			}
		}()
		for b.Loop() {
			f.sweep(r.now())
			b.StopTimer()
			time.Sleep(time.Millisecond)
			b.StartTimer()
		}
		stop.Store(true)
		<-done
		b.ReportMetric(float64(total.Nanoseconds())/float64(max(creations, 1)), "create-ns")
		b.ReportMetric(float64(longest.Nanoseconds()), "create-max-ns")
	})
}

// benchScrapeRegistry returns a registry with 200 counter series and 20
// histograms with the 11 default buckets (about 500 lines).
func benchScrapeRegistry() *Registry {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}))
	for i := range 200 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/4), fmt.Sprint(i%4)).Add(uint64(i))
	}
	hv := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure"}, DefaultBuckets()))
	for i := range 20 {
		hv.With(fmt.Sprintf("/svc/Method%d", i)).Observe(float64(i) / 10)
	}
	return r
}

func BenchmarkAppendText(b *testing.B) {
	r := benchScrapeRegistry()
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

// BenchmarkAppendTextSelf scrapes the registry of BenchmarkAppendText with
// self metrics, which count the scrapes and their duration, and update a
// series per family.
func BenchmarkAppendTextSelf(b *testing.B) {
	r := benchScrapeRegistry()
	if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
		b.Fatal(err)
	}
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

// BenchmarkAppendOpenMetrics scrapes the registry of BenchmarkAppendText
// in OpenMetrics, without and with _created samples.
func BenchmarkAppendOpenMetrics(b *testing.B) {
	benchOpenMetrics(b, benchScrapeRegistry())
}

func benchOpenMetrics(b *testing.B, r *Registry) {
	for _, created := range []bool{false, true} {
		name := "Plain"
		if created {
			name = "Created"
		}
		b.Run(name, func(b *testing.B) {
			buf := r.appendOpenMetrics(nil, created)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = r.appendOpenMetrics(buf[:0], created)
			}
		})
	}
}

// BenchmarkAppendTextLarge scrapes 10,000 counter series.
func BenchmarkAppendTextLarge(b *testing.B) {
	r := benchLargeRegistry()
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

// BenchmarkAppendOpenMetricsLarge scrapes the 10,000 counter series of
// BenchmarkAppendTextLarge in OpenMetrics, without and with _created
// samples.
func BenchmarkAppendOpenMetricsLarge(b *testing.B) {
	benchOpenMetrics(b, benchLargeRegistry())
}

// BenchmarkAppendTextChanged scrapes a family of 100,000 counter series
// after one series was added or deleted since the last scrape (Changed),
// and with none changed (Unchanged).
func BenchmarkAppendTextChanged(b *testing.B) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range 100_000 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	buf := r.AppendText(nil)
	b.Run("Unchanged", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		for b.Loop() {
			buf = r.AppendText(buf[:0])
		}
	})
	b.Run("Changed", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if i%2 == 0 {
				cv.With("/svc/Changed", "0").Inc()
			} else {
				cv.Delete("/svc/Changed", "0")
			}
			i++
			buf = r.AppendText(buf[:0])
		}
	})
}

// benchLargeRegistry returns a registry with 10,000 counter series.
func benchLargeRegistry() *Registry {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range 10000 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	return r
}

// BenchmarkHandler serves the registry of BenchmarkAppendText without an
// Accept header, so in the text format (Plain and Gzip), and to
// Prometheus 3's Accept header, so in OpenMetrics, and to Prometheus'
// Accept header with native histograms on, so in the protobuf format, and
// with WithOpenMetrics2 to Prometheus' Accept header with OpenMetrics 2.0
// first.
func BenchmarkHandler(b *testing.B) {
	r := benchScrapeRegistry()
	text := r.AppendText(nil)
	om := r.appendOpenMetrics(nil, false)
	proto := r.appendProto(nil)
	om2 := r.appendOpenMetrics2(nil, escapeUnderscores)
	h, h2 := r.Handler(), r.Handler(WithOpenMetrics2())
	for _, tc := range []struct {
		name, accept, encoding string
		size                   int
	}{
		{"Plain", "", "", len(text)},
		{"Gzip", "", "gzip", len(text)},
		{"OpenMetrics", acceptPrometheus3, "", len(om)},
		{"OpenMetricsGzip", acceptPrometheus3, "gzip", len(om)},
		{"Proto", acceptPrometheus2Proto, "", len(proto)},
		{"ProtoGzip", acceptPrometheus2Proto, "gzip", len(proto)},
		{"OpenMetrics2", acceptPrometheusOM2, "", len(om2)},
		{"OpenMetrics2Gzip", acceptPrometheusOM2, "gzip", len(om2)},
	} {
		h := h
		if strings.HasPrefix(tc.name, "OpenMetrics2") {
			h = h2
		}
		b.Run(tc.name, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			if tc.encoding != "" {
				req.Header.Set("Accept-Encoding", tc.encoding)
			}
			w := &headerWriter{header: make(http.Header)}
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				h.ServeHTTP(w, req)
			}
		})
	}
}

// BenchmarkHandlerHuge serves 400,000 series, more than the pooled
// buffers hold, so the registry keeps the buffer of its first scrape for
// the next ones, which allocate only the handler's header values.
func BenchmarkHandlerHuge(b *testing.B) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("http_server_requests_total", "Requests.", []string{"procedure", "code", "instance"}, WithMaxSeries(0)))
	for i := range 400_000 {
		cv.With(fmt.Sprintf("/svc.v1.Service/Method%d", i/10), fmt.Sprint(200+i%10), "host-0123456789").Add(uint64(i))
	}
	h := r.Handler()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := &headerWriter{header: make(http.Header)}
	h.ServeHTTP(w, req)
	b.SetBytes(int64(len(r.AppendText(nil))))
	b.ReportAllocs()
	for b.Loop() {
		clear(w.header)
		h.ServeHTTP(w, req)
	}
}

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
