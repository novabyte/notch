// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func TestGaugeVecFunc(t *testing.T) {
	r := NewRegistry()
	queues := map[string]int{"a": 2, "b": 5}
	calls := 0
	_, err := r.Scope().Tagged(Labels{"service": "api"}).GaugeVecFunc("queue_length", "Items waiting.", []string{"queue"}, func(_ context.Context, v *Values) {
		calls++
		for _, name := range slices.Sorted(maps.Keys(queues)) {
			if !v.Set(float64(queues[name]), name) {
				t.Errorf("Set(%q) failed", name)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Errorf("registration called the func %d times", calls)
	}
	want := "# HELP queue_length Items waiting.\n# TYPE queue_length gauge\n" +
		"queue_length{service=\"api\",queue=\"a\"} 2\nqueue_length{service=\"api\",queue=\"b\"} 5\n"
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	// A series the func no longer sets is deleted, and a new one created.
	delete(queues, "a")
	queues["b"], queues["c"] = 1, 7
	want = "# HELP queue_length Items waiting.\n# TYPE queue_length gauge\n" +
		"queue_length{service=\"api\",queue=\"b\"} 1\nqueue_length{service=\"api\",queue=\"c\"} 7\n"
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	clear(queues)
	if got := scrape(r); got != "" {
		t.Errorf("without series, got:\n%s", got)
	}
	if calls != 3 {
		t.Errorf("the func ran %d times for 3 scrapes", calls)
	}
}

func TestCounterVecFunc(t *testing.T) {
	r := NewRegistry()
	total := 0.0
	_, err := r.Scope().CounterVecFunc("read_bytes_total", "Bytes read.", []string{"disk"}, func(_ context.Context, v *Values) {
		total += 1.5
		v.Set(total, "sda")
		v.Set(100, "sdb")
	}, WithUnit("bytes"))
	if err != nil {
		t.Fatal(err)
	}
	scrape(r)
	want := "# TYPE read_bytes counter\n# UNIT read_bytes bytes\n# HELP read_bytes Bytes read.\n" +
		"read_bytes_total{disk=\"sda\"} 3.0\nread_bytes_total{disk=\"sdb\"} 100.0\n# EOF\n"
	if got := scrapeOpenMetrics(r, true); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestVecFuncRegistration(t *testing.T) {
	r := NewRegistry()
	noop := func(context.Context, *Values) {}
	for _, tc := range []struct {
		name string
		err  error
		reg  func() error
	}{
		{"nil func", ErrInvalid, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", []string{"a"}, nil)) }},
		{"no labels", ErrInvalid, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", nil, noop)) }},
		{"max series", ErrInvalid, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", []string{"a"}, noop, WithMaxSeries(2))) }},
		{"idle timeout", ErrInvalid, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", []string{"a"}, noop, WithIdleTimeout(1))) }},
		{"stripes", ErrInvalid, func() error {
			return errOf(r.Scope().CounterVecFunc("c_total", "", []string{"a"}, noop, WithStripes(4)))
		}},
		{"counter name", ErrInvalid, func() error { return errOf(r.Scope().CounterVecFunc("c", "", []string{"a"}, noop)) }},
		{"first", nil, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", []string{"a"}, noop)) }},
		{"again", ErrConflict, func() error { return errOf(r.Scope().GaugeVecFunc("g", "", []string{"a"}, noop)) }},
		{"other constant labels", nil, func() error {
			return errOf(r.Scope().Tagged(Labels{"k": "1"}).GaugeVecFunc("g2", "", []string{"a"}, noop))
		}},
		{"same constant labels", ErrConflict, func() error {
			return errOf(r.Scope().Tagged(Labels{"k": "1"}).GaugeVecFunc("g2", "", []string{"a"}, noop))
		}},
		{"other constant values", nil, func() error {
			return errOf(r.Scope().Tagged(Labels{"k": "2"}).GaugeVecFunc("g2", "", []string{"a"}, noop))
		}},
		{"other help", ErrConflict, func() error {
			return errOf(r.Scope().Tagged(Labels{"k": "3"}).GaugeVecFunc("g2", "Other.", []string{"a"}, noop))
		}},
		{"gauge with the name", ErrConflict, func() error { _, err := r.Scope().GaugeVec("g", "", []string{"a"}); return err }},
	} {
		if err := tc.reg(); !errors.Is(err, tc.err) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.err)
		}
	}
}

func TestVecFuncSet(t *testing.T) {
	r := NewRegistry()
	var results []bool
	_, err := r.Scope().Tagged(Labels{"k": "v"}).GaugeVecFunc("g", "", []string{"a", "b"}, func(_ context.Context, v *Values) {
		mustPanic(t, "Set with too few labels", func() { v.Set(1, "x") })
		mustPanic(t, "Set with too many labels", func() { v.Set(2, "x", "y", "z") })
		results = append(results[:0], v.Set(3, "x", "\xff"), v.Set(4, "x", "\xff"))
	})
	if err != nil {
		t.Fatal(err)
	}
	got := scrape(r)
	if want := []bool{true, true}; !slices.Equal(results, want) {
		t.Errorf("Set returned %v, want %v", results, want)
	}
	want := "# TYPE g gauge\ng{k=\"v\",a=\"x\",b=\"\uFFFD\"} 4\n"
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestVecFuncUnregister(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Tagged(Labels{"k": "v"})
	n := 0
	unregister, err := s.GaugeVecFunc("g", "", []string{"a"}, func(_ context.Context, v *Values) { n++; v.Set(1, "x") })
	if err != nil {
		t.Fatal(err)
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"v\",a=\"x\"} 1\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	unregister()
	unregister()
	if got := scrape(r); got != "" || n != 1 {
		t.Errorf("after unregister, got %q and %d calls, want nothing and 1", got, n)
	}
	unregister, err = s.GaugeVecFunc("g", "", []string{"a"}, func(_ context.Context, v *Values) { v.Set(2, "y") })
	if err != nil {
		t.Fatalf("registering again: %v", err)
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"v\",a=\"y\"} 2\n"; got != want {
		t.Errorf("after registering again: got %q, want %q", got, want)
	}
	unregister()
}

// TestVecFuncUnregisterDuringScrape checks that a vec func can unregister
// itself and register its replacement while it runs, as unregister doesn't
// wait for scrapes, and that its series are deleted all the same.
func TestVecFuncUnregisterDuringScrape(t *testing.T) {
	r := NewRegistry()
	var unregister func()
	replace := func(_ context.Context, v *Values) {
		v.Set(1, "x")
		unregister()
		if _, err := r.Scope().GaugeVecFunc("g", "", []string{"a"}, func(_ context.Context, v *Values) { v.Set(2, "y") }); err != nil {
			t.Error(err)
		}
	}
	var err error
	if unregister, err = r.Scope().GaugeVecFunc("g", "", []string{"a"}, replace); err != nil {
		t.Fatal(err)
	}
	done := make(chan string, 1)
	go func() { done <- scrape(r) }()
	select {
	case got := <-done:
		if got != "" {
			t.Errorf("scrape that replaced the func: %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("unregister from a vec func blocked the scrape")
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{a=\"y\"} 2\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestVecFuncUnregisterDuringPanic(t *testing.T) {
	boom := errors.New("vec func panic")
	var gotFam string
	var gotRec any
	r := NewRegistry(WithOnCallbackPanic(func(fam string, rec any) {
		gotFam, gotRec = fam, rec
	}))
	s := r.Scope()
	var unregister func()
	unregister = Must(s.GaugeVecFunc("g", "", []string{"a"}, func(_ context.Context, v *Values) {
		if !v.Set(1, "x") {
			t.Fatal("original Set failed")
		}
		unregister()
		Must(s.GaugeVecFunc("g", "", []string{"a"}, func(_ context.Context, v *Values) {
			if !v.Set(2, "x") {
				t.Error("replacement couldn't set the same labels")
			}
		}))
		panic(boom)
	}))
	if got := scrape(r); got != "" {
		t.Fatalf("panicking scrape wrote %q, want empty", got)
	}
	if gotFam != "g" || gotRec != boom {
		t.Fatalf("callback panic reported (%q, %v), want (%q, %v)", gotFam, gotRec, "g", boom)
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{a=\"x\"} 2\n"; got != want {
		t.Errorf("after panic, got %q, want %q", got, want)
	}
}

// Set may run concurrently within a call. Between calls the running
// guard rejects writes, but a later call can reuse the same Values.
func TestVecFuncConcurrentSetAndIdleGuard(t *testing.T) {
	r := NewRegistry()
	var kept *Values
	_, err := r.Scope().GaugeVecFunc("g", "", []string{"k"}, func(_ context.Context, v *Values) {
		kept = v
		var wg sync.WaitGroup
		for i := range 4 {
			wg.Go(func() { v.Set(float64(i), strconv.Itoa(i)) })
		}
		wg.Wait()
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "# TYPE g gauge\ng{k=\"0\"} 0\ng{k=\"1\"} 1\ng{k=\"2\"} 2\ng{k=\"3\"} 3\n"
	if got := scrape(r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if kept.Set(9, "late") || kept.Set(9, "0") {
		t.Error("Set between calls reported success")
	}
	if got := scrape(r); got != want {
		t.Errorf("after a Set outside the call, got:\n%s\nwant:\n%s", got, want)
	}
}

// TestVecFuncConflictAfterUnregister checks that unregistering one of a
// family's vec funcs leaves the others registered: registering one of
// them again is still a conflict.
func TestVecFuncConflictAfterUnregister(t *testing.T) {
	r := NewRegistry()
	set := func(context.Context, *Values) {}
	a, b := r.Scope().Tagged(Labels{"s": "a"}), r.Scope().Tagged(Labels{"s": "b"})
	unregisterA := Must(a.GaugeVecFunc("g", "", []string{"k"}, set))
	Must(b.GaugeVecFunc("g", "", []string{"k"}, set))
	unregisterA()
	if _, err := b.GaugeVecFunc("g", "", []string{"k"}, set); !errors.Is(err, ErrConflict) {
		t.Errorf("registering b's func again after a's unregister: %v, want ErrConflict", err)
	}
	if _, err := a.GaugeVecFunc("g", "", []string{"k"}, set); err != nil {
		t.Errorf("registering a's func again: %v", err)
	}
}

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

func TestVecFuncRepeatedPanicBoundsAndSiblingIsolation(t *testing.T) {
	r := NewRegistry()
	var n atomic.Int64
	if _, err := r.Scope().Tagged(Labels{"inst": "bad"}).GaugeVecFunc("pool_size", "Pool size.", []string{"k"}, func(_ context.Context, v *Values) {
		id := strconv.FormatInt(n.Add(1), 10)
		v.Set(1, "ephemeral-"+id)
		panic("boom")
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().Tagged(Labels{"inst": "good"}).GaugeVecFunc("pool_size", "Pool size.", []string{"k"}, func(_ context.Context, v *Values) {
		v.Set(42, "steady")
	}); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		out := scrape(r)
		if !strings.Contains(out, `pool_size{inst="good",k="steady"} 42`) {
			t.Fatalf("healthy sibling suppressed by panicking vecFunc:\n%s", out)
		}
		if strings.Contains(out, `inst="bad"`) {
			t.Fatalf("panicking vecFunc emitted series:\n%s", out)
		}
	}
	var st link.Stats
	link.ReadStats(r, &st)
	for _, fs := range st.Families {
		if fs.Name == "pool_size" && fs.Series != 1 {
			t.Fatalf("pool_size live series = %d after 20 panics, want 1", fs.Series)
		}
	}
}

func TestSlowScalarFuncDoesNotBlockCollectNamed(t *testing.T) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("fast_total", "Fast."))
	c.Add(5)
	entered := make(chan struct{})
	release := make(chan struct{})
	if _, err := r.Scope().GaugeFunc("slow_db", "Slow.", func(context.Context) float64 {
		close(entered)
		<-release
		return 1
	}); err != nil {
		t.Fatal(err)
	}
	fullDone := make(chan struct{})
	go func() {
		defer close(fullDone)
		scrape(r)
	}()
	<-entered
	defer func() {
		close(release)
		<-fullDone
	}()

	var got uint64
	var lf link.Family
	var ls link.Series
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	link.CollectNamed(ctx, r, func(name string) bool { return name == "fast_total" }, &funcSeriesVisitor{
		onSeries: func(_ *link.Family, s *link.Series) { got = s.Uint },
	}, &lf, &ls)
	if ctx.Err() != nil {
		t.Fatalf("CollectNamed timed out while slow GaugeFunc was blocked: %v", ctx.Err())
	}
	if got != 5 {
		t.Fatalf("CollectNamed fast_total = %d, want 5", got)
	}
}

func TestCollectNamedConcurrentScalarAndVecFuncLifecycle(t *testing.T) {
	t.Run("ConcurrentCollectNamedWithScalarFunc", func(t *testing.T) {
		r := NewRegistry()
		entered := make(chan struct{})
		release := make(chan struct{})
		var active atomic.Int32
		var overlap atomic.Bool
		var first atomic.Bool
		if _, err := r.Scope().GaugeFunc("a_scalar", "Scalar.", func(context.Context) float64 {
			if active.Add(1) > 1 {
				overlap.Store(true)
			}
			defer active.Add(-1)
			if !first.Swap(true) {
				close(entered)
				<-release
			}
			return 7
		}); err != nil {
			t.Fatal(err)
		}
		b := Must(r.Scope().Counter("b_after_total", "After."))
		b.Add(9)
		z := Must(r.Scope().Counter("z_other_total", "Other."))
		z.Add(11)

		var gotA float64
		var gotB uint64
		done1 := make(chan struct{})
		go func() {
			defer close(done1)
			var lf link.Family
			var ls link.Series
			link.CollectNamed(t.Context(), r, func(name string) bool {
				return name == "a_scalar" || name == "b_after_total"
			}, &funcSeriesVisitor{
				onSeries: func(f *link.Family, s *link.Series) {
					if f.Name == "a_scalar" {
						gotA = s.Float
					}
					if f.Name == "b_after_total" {
						gotB = s.Uint
					}
				},
			}, &lf, &ls)
		}()
		<-entered
		// Run an unrelated CollectNamed while the first is paused in a_scalar,
		// overwriting r.namedFams. The first CollectNamed must still visit b_after_total.
		var gotZ uint64
		var lf2 link.Family
		var ls2 link.Series
		link.CollectNamed(t.Context(), r, func(name string) bool { return name == "z_other_total" }, &funcSeriesVisitor{
			onSeries: func(_ *link.Family, s *link.Series) { gotZ = s.Uint },
		}, &lf2, &ls2)
		if gotZ != 11 {
			t.Fatalf("unrelated CollectNamed z_other_total = %d, want 11", gotZ)
		}
		// A second CollectNamed targeting the blocked scalar func must respect ctx cancellation.
		cctx, ccancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer ccancel()
		var lf3 link.Family
		var ls3 link.Series
		link.CollectNamed(cctx, r, func(name string) bool { return name == "a_scalar" }, &funcSeriesVisitor{
			onSeries: func(*link.Family, *link.Series) {},
		}, &lf3, &ls3)
		close(release)
		<-done1
		if overlap.Load() {
			t.Fatal("scalar GaugeFunc ran concurrently with itself")
		}
		if gotA != 7 || gotB != 9 {
			t.Fatalf("first CollectNamed got a=%v b=%d, want 7 and 9", gotA, gotB)
		}
	})

	t.Run("VecFuncUnregisterImmediateReplaceAndCtxCancel", func(t *testing.T) {
		r := NewRegistry()
		entered := make(chan struct{})
		release := make(chan struct{})
		var firstCall atomic.Bool
		unregOld, err := r.Scope().GaugeVecFunc("vf_gauge", "VF.", []string{"k"}, func(_ context.Context, v *Values) {
			v.Set(1, "same")
			if firstCall.Swap(true) {
				close(entered)
				<-release
			}
			v.Set(2, "late")
		})
		if err != nil {
			t.Fatal(err)
		}
		// Seed initial series "same" so it exists before the blocking scrape.
		_ = scrape(r)

		scrapeDone := make(chan struct{})
		go func() {
			defer close(scrapeDone)
			scrape(r)
		}()
		<-entered

		// A CollectNamed targeting the blocked vecFunc must cancel cleanly on timeout.
		cctx, ccancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer ccancel()
		var lf link.Family
		var ls link.Series
		link.CollectNamed(cctx, r, func(name string) bool { return name == "vf_gauge" }, &funcSeriesVisitor{
			onSeries: func(*link.Family, *link.Series) {},
		}, &lf, &ls)
		if cctx.Err() == nil {
			t.Fatal("expected CollectNamed on blocked vecFunc to time out")
		}

		// Unregister while blocked and immediately re-register for the same label "same".
		unregOld()
		replaced := make(chan error, 1)
		go func() {
			_, err := r.Scope().GaugeVecFunc("vf_gauge", "VF.", []string{"k"}, func(_ context.Context, v *Values) {
				v.Set(99, "same")
			})
			replaced <- err
		}()
		close(release)
		<-scrapeDone
		if err := <-replaced; err != nil {
			t.Fatalf("replace vecFunc: %v", err)
		}
		got := scrape(r)
		if !strings.Contains(got, `vf_gauge{k="same"} 99`) || strings.Contains(got, `k="late"`) {
			t.Fatalf("unexpected vecFunc output after immediate replacement:\n%s", got)
		}
	})

	t.Run("VecFuncStagedCommitHidesMidFlightAndPanickingWrites", func(t *testing.T) {
		r := NewRegistry()
		var run atomic.Int32
		hookBEntered := make(chan struct{})
		hookBRelease := make(chan struct{})
		vfMidEntered := make(chan struct{})
		vfMidRelease := make(chan struct{})

		if _, err := r.Scope().GaugeVecFunc("a_vec", "Vec.", []string{"k"}, func(_ context.Context, v *Values) {
			n := run.Add(1)
			if n == 1 {
				v.Set(10, "stable")
				return
			}
			// Run 2 (from CollectNamed): write partial/new values, pause mid-flight, then panic.
			v.Set(999, "stable")
			v.Set(777, "partial_new")
			close(vfMidEntered)
			<-vfMidRelease
			panic("mid-flight-boom")
		}); err != nil {
			t.Fatal(err)
		}
		var hookBFirst atomic.Bool
		if _, err := r.Scope().GaugeVecFunc("b_vec", "Other.", []string{"k"}, func(_ context.Context, v *Values) {
			if !hookBFirst.Swap(true) {
				close(hookBEntered)
				<-hookBRelease
			}
			v.Set(1, "ok")
		}); err != nil {
			t.Fatal(err)
		}

		// Start full scrape: runs a_vec (run 1 -> stable=10), then pauses in OnCollect hook B.
		fullOut := make(chan string, 1)
		go func() { fullOut <- scrape(r) }()
		<-hookBEntered

		// Start CollectNamed on a_vec: runs a_vec (run 2), stages 999 & partial_new, pauses before panicking.
		namedDone := make(chan struct{})
		go func() {
			defer close(namedDone)
			var lf link.Family
			var ls link.Series
			link.CollectNamed(t.Context(), r, func(name string) bool { return name == "a_vec" }, &funcSeriesVisitor{
				onSeries: func(*link.Family, *link.Series) {},
			}, &lf, &ls)
		}()
		<-vfMidEntered

		// Release full scrape while run 2 is mid-flight: full scrape must see stable=10 and NO partial_new/999.
		close(hookBRelease)
		got := <-fullOut
		close(vfMidRelease)
		<-namedDone
		if !strings.Contains(got, `a_vec{k="stable"} 10`) || strings.Contains(got, "999") || strings.Contains(got, "partial_new") {
			t.Fatalf("full scrape observed uncommitted mid-flight VecFunc writes:\n%s", got)
		}
	})
}
