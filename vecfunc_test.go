// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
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
