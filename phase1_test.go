// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func TestCollectNamedDoesNotWaitForOnCollect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		g := Must(r.Scope().Gauge("overload_signal", ""))
		g.Set(42)

		entered := make(chan struct{})
		release := make(chan struct{})
		r.Scope().OnCollect(func(context.Context) {
			close(entered)
			<-release
		})

		scrapeDone := make(chan string, 1)
		go func() {
			scrapeDone <- scrape(r)
		}()
		<-entered

		// A targeted CollectNamed must not be blocked by OnCollect.
		var got float64
		var visited bool
		v := &funcSeriesVisitor{
			onSeries: func(f *link.Family, s *link.Series) {
				if f.Name == "overload_signal" {
					visited = true
					got = s.Float
				}
			},
		}
		var lf link.Family
		var ls link.Series
		link.CollectNamed(t.Context(), r, func(name string) bool { return name == "overload_signal" }, v, &lf, &ls)
		if !visited || got != 42 {
			t.Fatalf("CollectNamed during blocked OnCollect: visited=%v got=%v, want true 42", visited, got)
		}

		// Canceled context aborts CollectNamed before visiting anything.
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		visited = false
		link.CollectNamed(canceled, r, func(string) bool { return true }, v, &lf, &ls)
		if visited {
			t.Error("CollectNamed visited a series with a canceled context")
		}

		close(release)
		if out := <-scrapeDone; !strings.Contains(out, "overload_signal 42\n") {
			t.Errorf("full scrape output: %q", out)
		}
	})
}

type funcSeriesVisitor struct {
	fam      *link.Family
	onSeries func(*link.Family, *link.Series)
}

func (v *funcSeriesVisitor) Family(f *link.Family) { v.fam = f }
func (v *funcSeriesVisitor) Series(s *link.Series) { v.onSeries(v.fam, s) }

func TestCallbackPanicIsolation(t *testing.T) {
	type panicRecord struct {
		family string
		value  any
	}
	var mu sync.Mutex
	var records []panicRecord
	r := NewRegistry(WithOnCallbackPanic(func(family string, recovered any) {
		mu.Lock()
		records = append(records, panicRecord{family: family, value: recovered})
		mu.Unlock()
	}))

	s := r.Scope()
	Must(s.Counter("good_total", "Good counter.")).Add(7)
	s.OnCollect(func(context.Context) { panic("oncollect-boom") })
	if _, err := s.CounterFunc("bad_counter_total", "Bad counter.", func(context.Context) float64 {
		panic("counter-boom")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GaugeFunc("bad_gauge", "Bad gauge.", func(context.Context) float64 {
		panic("gauge-boom")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CounterVecFunc("bad_cvec_total", "Bad cvec.", []string{"k"}, func(_ context.Context, v *Values) {
		v.Set(1, "a")
		panic("cvec-boom")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GaugeVecFunc("bad_gvec", "Bad gvec.", []string{"k"}, func(_ context.Context, v *Values) {
		v.Set(2, "b")
		panic("gvec-boom")
	}); err != nil {
		t.Fatal(err)
	}

	out := scrape(r)
	want := "# HELP good_total Good counter.\n# TYPE good_total counter\ngood_total 7\n"
	if out != want {
		t.Errorf("scrape with panicking callbacks:\ngot:\n%s\nwant:\n%s", out, want)
	}
	var st link.Stats
	link.ReadStats(r, &st)
	if st.CallbackPanics != 5 {
		t.Errorf("CallbackPanics = %d, want 5", st.CallbackPanics)
	}
	if len(records) != 5 {
		t.Fatalf("OnCallbackPanic records = %+v, want 5", records)
	}

	// A panicking OnCallbackPanic handler must not crash scrapes either.
	r2 := NewRegistry(WithOnCallbackPanic(func(string, any) { panic("handler-boom") }))
	Must(r2.Scope().Gauge("ok", "")).Set(1)
	if _, err := r2.Scope().GaugeFunc("bad", "", func(context.Context) float64 { panic("inner") }); err != nil {
		t.Fatal(err)
	}
	if got, want := scrape(r2), "# TYPE ok gauge\nok 1\n"; got != want {
		t.Errorf("scrape with panicking handler: got %q, want %q", got, want)
	}
}

func TestInvalidCounterCallbackSamples(t *testing.T) {
	r := NewRegistry()
	s := r.Scope()
	if _, err := s.CounterFunc("neg_total", "Negative.", func(context.Context) float64 { return -1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CounterFunc("nan_total", "NaN.", func(context.Context) float64 { return math.NaN() }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CounterVecFunc("vec_total", "Vec.", []string{"k"}, func(_ context.Context, v *Values) {
		if v.Set(-5, "neg") {
			t.Error("Values.Set accepted negative counter value")
		}
		if v.Set(math.NaN(), "nan") {
			t.Error("Values.Set accepted NaN counter value")
		}
		if !v.Set(3, "ok") {
			t.Error("Values.Set rejected valid counter value")
		}
	}); err != nil {
		t.Fatal(err)
	}

	out := scrape(r)
	want := "# HELP vec_total Vec.\n# TYPE vec_total counter\nvec_total{k=\"ok\"} 3\n"
	if out != want {
		t.Errorf("got:\n%s\nwant:\n%s", out, want)
	}
	var st link.Stats
	link.ReadStats(r, &st)
	if st.InvalidSamples != 4 {
		t.Errorf("InvalidSamples = %d, want 4", st.InvalidSamples)
	}
}

func TestScalarFuncClosureGCWithoutScrape(t *testing.T) {
	r := NewRegistry()
	freed := make(chan struct{})
	unregister, err := r.Scope().GaugeFunc("held", "", heldFunc(freed))
	if err != nil {
		t.Fatal(err)
	}
	unregister()
	waitFreed(t, freed, "unregistered GaugeFunc closure without an intervening scrape")
}

func TestNonZeroGaugeDoesNotExpire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		g := Must(r.Scope().GaugeVec("g", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		ig := Must(r.Scope().IntGaugeVec("ig", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		g.With("busy").Set(3)
		g.With("idle").Set(0)
		ig.With("busy").Set(-2)
		ig.With("idle").Set(0)

		scrape(r)
		time.Sleep(2 * time.Minute)
		out := scrape(r)
		if !strings.Contains(out, `g{k="busy"} 3`) || !strings.Contains(out, `ig{k="busy"} -2`) {
			t.Errorf("non-zero gauges expired:\n%s", out)
		}
		if strings.Contains(out, `k="idle"`) {
			t.Errorf("zero-valued gauges did not expire:\n%s", out)
		}

		// Once returned to zero, they expire after the idle timeout.
		g.With("busy").Set(0)
		ig.With("busy").Set(0)
		scrape(r)
		time.Sleep(2 * time.Minute)
		if out := scrape(r); out != "" {
			t.Errorf("gauges returned to zero did not expire:\n%s", out)
		}
	})
}

func TestReattachSetsTouchedAndVisible(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		cv := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		h := cv.With("a")
		h.Inc()
		scrape(r)

		time.Sleep(2 * time.Minute)
		if out := scrape(r); out != "" {
			t.Fatalf("expected series to expire, got %q", out)
		}
		if !seriesOf(h).is(flagDetached) {
			t.Fatal("expected series to be detached")
		}

		h.Inc()
		if seriesOf(h).is(flagDetached) {
			t.Fatal("series remained detached after update")
		}
		if seriesOf(h).touched.Load() != 1 {
			t.Fatal("reattached series did not mark touched=1")
		}
		// Immediately advancing less than idle timeout and scraping must keep it alive.
		time.Sleep(30 * time.Second)
		if out := scrape(r); !strings.Contains(out, `c_total{k="a"} 2`) {
			t.Errorf("reattached series missing from scrape: %q", out)
		}
	})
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

	c := Must(r.Scope().Counter("c_total", ""))
	c.Inc()

	// Simulate an NTP forward step of 10 seconds while monotonic advances 1s.
	mono.Add(int64(time.Second))
	wall.Add(int64(11 * time.Second))

	om := scrapeOpenMetrics(r, true)
	if !strings.Contains(om, "c_created 1700000010.0\n") {
		t.Errorf("created timestamp did not track wall-clock step:\n%s", om)
	}
	wallStart, elapsed := link.Clock(r)
	if wallStart.UnixNano() != base+int64(10*time.Second) || elapsed != time.Second {
		t.Errorf("link.Clock = (%d, %v), want (%d, 1s)", wallStart.UnixNano(), elapsed, base+int64(10*time.Second))
	}
}

func TestCollectorRemoveRaceWithScrape(t *testing.T) {
	r := NewRegistry()
	for i := range 50 {
		key := "c" + strconv.Itoa(i)
		remove, err := link.AddCollector(r.Scope().Tagged(Labels{"i": key}), key, nil, gaugeCollector("cg", func() float64 {
			runtime.Gosched()
			return 1
		}))
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 10 {
				scrape(r)
			}
		})
		wg.Go(func() {
			runtime.Gosched()
			remove()
		})
		wg.Wait()
		if got := scrape(r); strings.Contains(got, `i="`+key+`"`) {
			t.Fatalf("collector series resurrected after remove: %q", got)
		}
	}
}

func TestMaxLabelValueLengthAndOnOverflow(t *testing.T) {
	mustPanic(t, "negative WithMaxLabelValueLength", func() { WithMaxLabelValueLength(-1) })
	mustPanic(t, "negative WithDefaultMaxSeries", func() { WithDefaultMaxSeries(-1) })

	var mu sync.Mutex
	var notified []string
	r := NewRegistry(
		WithMaxLabelValueLength(8),
		WithOnOverflow(func(family string) {
			mu.Lock()
			notified = append(notified, family)
			mu.Unlock()
		}),
	)
	cv := Must(r.Scope().CounterVec("req_total", "", []string{"path"}, WithMaxSeries(0)))
	cv.With("short").Inc()
	cv.With("12345678").Inc()
	cv.With("123456789").Inc()
	cv.With("another-very-long-label").Add(2)

	out := scrape(r)
	if !strings.Contains(out, `req_total{path="short"} 1`) ||
		!strings.Contains(out, `req_total{path="12345678"} 1`) ||
		!strings.Contains(out, `req_total{path="__overflow__"} 3`) {
		t.Errorf("unexpected scrape output:\n%s", out)
	}
	if len(notified) != 1 || notified[0] != "req_total" {
		t.Errorf("OnOverflow called with %v, want [req_total] once", notified)
	}

	// Zero disables the label value length cap.
	r2 := NewRegistry(WithMaxLabelValueLength(0))
	cv2 := Must(r2.Scope().CounterVec("long_total", "", []string{"k"}))
	long := strings.Repeat("a", 5000)
	cv2.With(long).Inc()
	if got := scrape(r2); !strings.Contains(got, `k="`+long+`"`) {
		t.Error("WithMaxLabelValueLength(0) unexpectedly capped label value")
	}
}

func TestStrictOptionAndVecValidation(t *testing.T) {
	s := NewRegistry().Scope()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"scalar WithMaxSeries(0)", errOf(s.Counter("c1_total", "", WithMaxSeries(0)))},
		{"scalar WithIdleTimeout(0)", errOf(s.Gauge("g1", "", WithIdleTimeout(0)))},
		{"vecfunc WithMaxSeries(0)", errOf(s.GaugeVecFunc("vf1", "", []string{"k"}, func(context.Context, *Values) {}, WithMaxSeries(0)))},
		{"vecfunc WithIdleTimeout(0)", errOf(s.GaugeVecFunc("vf2", "", []string{"k"}, func(context.Context, *Values) {}, WithIdleTimeout(0)))},
		{"CounterVec nil labels", errOf(s.CounterVec("cv0_total", "", nil))},
		{"CounterVec empty labels", errOf(s.CounterVec("cv0b_total", "", []string{}))},
		{"FloatCounterVec nil labels", errOf(s.FloatCounterVec("fv0_total", "", nil))},
		{"GaugeVec nil labels", errOf(s.GaugeVec("gv0", "", nil))},
		{"IntGaugeVec nil labels", errOf(s.IntGaugeVec("igv0", "", nil))},
		{"HistogramVec nil labels", errOf(s.HistogramVec("hv0", "", nil, DefaultBuckets()))},
		{"WithStripes(-2)", errOf(s.Counter("cs1_total", "", WithStripes(-2)))},
		{"WithStripes(-1)", errOf(s.Counter("cs2_total", "", WithStripes(-1)))},
		{"WithStripes(0)", errOf(s.Counter("cs3_total", "", WithStripes(0)))},
		{"WithStripes(1)", errOf(s.Counter("cs4_total", "", WithStripes(1)))},
	} {
		if !errors.Is(tc.err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", tc.name, tc.err)
		}
	}
}

func TestHistogramDurationWithExemplar(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("dur_seconds", "", []float64{0.1, 1, 10}, WithExemplars()))
	tc1 := testTrace(0x11, true)
	tc2 := testTrace(0x22, true)
	h.ObserveDurationWithExemplar(50*time.Millisecond, tc1)
	h.ObserveSinceWithExemplar(time.Now().Add(-200*time.Millisecond), tc2)

	if h.Count() != 2 {
		t.Fatalf("Count = %d, want 2", h.Count())
	}
	om := scrapeOpenMetrics(r, false)
	if !strings.Contains(om, `trace_id="11111111111111111111111111111111"`) {
		t.Errorf("missing ObserveDurationWithExemplar trace:\n%s", om)
	}
	if !strings.Contains(om, `trace_id="22222222222222222222222222222222"`) {
		t.Errorf("missing ObserveSinceWithExemplar trace:\n%s", om)
	}
}

func TestFloatCounterIgnoresInfAndBucketHelpers(t *testing.T) {
	r := NewRegistry()
	fc := Must(r.Scope().FloatCounter("fc_total", "", WithExemplars()))
	fc.Add(1.5)
	fc.Add(math.Inf(1))
	fc.Add(math.NaN())
	fc.AddWithExemplar(math.Inf(1), testTrace(0x01, true))
	mustPanic(t, "FloatCounter.Add(-Inf)", func() { fc.Add(math.Inf(-1)) })
	if got := fc.Value(); got != 1.5 {
		t.Errorf("FloatCounter value = %v, want 1.5", got)
	}

	mustPanic(t, "LinearBuckets NaN start", func() { LinearBuckets(math.NaN(), 1, 3) })
	mustPanic(t, "LinearBuckets Inf width", func() { LinearBuckets(0, math.Inf(1), 3) })
	mustPanic(t, "ExponentialBuckets Inf factor", func() { ExponentialBuckets(1, math.Inf(1), 3) })
	mustPanic(t, "ExponentialBucketsRange Inf max", func() { ExponentialBucketsRange(1, math.Inf(1), 3) })

	// ExponentialBucketsRange with large range should not NaN/overflow via intermediate Pow.
	bs := ExponentialBucketsRange(1e-100, 1e100, 5)
	if len(bs) != 5 || bs[0] != 1e-100 || math.IsNaN(bs[4]) || math.IsInf(bs[4], 0) {
		t.Errorf("ExponentialBucketsRange(1e-100, 1e100, 5) = %v", bs)
	}
}

func TestIndexChurnAndMapShrink(t *testing.T) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("churn_total", "", []string{"k"}, WithMaxSeries(0)))
	f := cv.v.fam
	for i := range 32 {
		cv.With(strconv.Itoa(i)).Inc()
	}
	initialCap := len(f.index.table.Load().slots)
	// Repeatedly deleting and adding keys at half occupancy must keep table size bounded.
	for round := range 50 {
		for i := range 8 {
			cv.Delete(strconv.Itoa(round*8 + i))
			cv.With(strconv.Itoa(32 + round*8 + i)).Inc()
		}
	}
	if got := len(f.index.table.Load().slots); got > initialCap*2 {
		t.Errorf("index table grew from %d to %d under steady-state churn", initialCap, got)
	}

	// Scope.Tagged(nil) / Scope.Tagged(Labels{}) returns the same scope.
	sc := r.Scope()
	if sc.Tagged(nil) != sc || sc.Tagged(Labels{}) != sc {
		t.Error("Tagged with empty labels allocated a new Scope")
	}
}

func TestNativeReadAlignsCounts(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("dual_seconds", "", []float64{1, 10}, WithNativeBuckets()))
	h.Observe(0.5)
	h.Observe(5)
	h.Observe(20)
	h.Observe(math.NaN())

	ls := nativeOf(h)
	var sum uint64
	for _, c := range ls.Counts {
		sum += c
	}
	if sum != ls.Count {
		t.Errorf("sum(ls.Counts) = %d, ls.Count = %d, want equal", sum, ls.Count)
	}
}
