// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
)

func TestScopeViews(t *testing.T) {
	r := NewRegistry()
	api := Must(r.Scope().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"code"}))
	admin := Must(r.Scope().Tagged(Labels{"service": "admin"}).CounterVec("rpc_total", "", []string{"code"}))
	api.With("ok").Inc()
	admin.With("ok").Add(2)
	Must(r.Scope().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"code"})).With("ok").Add(10)
	if _, err := r.Scope().Tagged(Labels{"service": "api"}).GaugeFunc("up", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().Tagged(Labels{"service": "admin"}).GaugeFunc("up", "", func(context.Context) float64 { return 0 }); err != nil {
		t.Fatal(err)
	}
	// A label of an inner Tagged overrides the outer one's.
	Must(r.Scope().Tagged(Labels{"a": "1", "b": "1"}).Tagged(Labels{"b": "2"}).Gauge("g", "")).Set(1)
	want := `# TYPE g gauge
g{a="1",b="2"} 1
# TYPE rpc_total counter
rpc_total{service="admin",code="ok"} 2
rpc_total{service="api",code="ok"} 11
# TYPE up gauge
up{service="admin"} 0
up{service="api"} 1
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestDefaultMaxSeries(t *testing.T) {
	names := []string{"route"}
	requests := Must(NewRegistry().Scope().CounterVec("requests_total", "", names))
	for index := range 2002 {
		requests.With(strconv.Itoa(index)).Inc()
	}
	if got := requests.With("1999").Value(); got != 1 {
		t.Errorf("last ordinary series = %d, want 1", got)
	}
	if got := requests.With(overflowValue).Value(); got != 2 {
		t.Errorf("overflow = %d, want 2", got)
	}

	reg := NewRegistry(WithDefaultMaxSeries(1), WithUTF8Names())
	scope := reg.Scope().Sub("api").Tagged(Labels{"region": "west"})
	depth := Must(scope.IntGaugeVec("queue.depth", "", names))
	depth.With("a").Set(1)
	depth.With("b").Set(2)
	depth.With("c").Set(3)
	if depth.With("a").Value() != 1 || depth.With("b").Value() != 3 {
		t.Fatal("overflowing gauges should share the last value set")
	}
	latency := Must(scope.HistogramVec("latency", "", names, nil, WithMaxSeries(2)))
	if latency.With("a") == latency.With("b") || latency.With("c") != latency.With(overflowValue) {
		t.Fatal("family limit did not override registry limit")
	}
}

func TestDefaultMaxSeriesOptions(t *testing.T) {
	names := []string{"key"}
	for _, scope := range []*Scope{NewRegistry(WithDefaultMaxSeries(1)).Scope(), NewDiscard(WithDefaultMaxSeries(1))} {
		Must(scope.FloatCounterVec("work_total", "", names))
		Must(scope.FloatCounterVec("work_total", "", names, WithMaxSeries(1)))
		if _, err := scope.FloatCounterVec("work_total", "", names, WithMaxSeries(0)); !errors.Is(err, ErrConflict) {
			t.Errorf("changing the inherited limit: %v, want ErrConflict", err)
		}
	}
	mustPanic(t, "WithDefaultMaxSeries(-1)", func() { WithDefaultMaxSeries(-1) })
	scope := NewRegistry(WithDefaultMaxSeries(0)).Scope()
	Must(scope.GaugeVec("depth", "", names, WithMaxSeries(0)))
	Must(scope.Gauge("active", ""))
	Must(scope.GaugeVecFunc("sample", "", names, func(context.Context, *Values) {}))
}

func TestOnCollect(t *testing.T) {
	r := NewRegistry()
	g := Must(r.Scope().Gauge("g", ""))
	n := 0
	r.Scope().OnCollect(func(context.Context) {
		n++
		g.Set(float64(n))
	})
	r.Scope().OnCollect(nil)
	scrape(r)
	if got, want := scrape(r), "# TYPE g gauge\ng 2\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestOnCollectRemove checks that OnCollect's remove function removes
// only its own function, once, that removing a function during a scrape
// leaves the functions that scrape runs alone, and that the remove
// functions of dropped functions do nothing.
func TestOnCollectRemove(t *testing.T) {
	r := NewRegistry()
	g := Must(r.Scope().Gauge("g", ""))
	var calls []string
	var removeB func()
	removeA := r.Scope().OnCollect(func(context.Context) { calls = append(calls, "a") })
	removeB = r.Scope().OnCollect(func(context.Context) {
		calls = append(calls, "b")
		removeB()
	})
	removeC := r.Scope().OnCollect(func(context.Context) { calls = append(calls, "c"); g.Inc() })
	scrape(r)
	if want := []string{"a", "b", "c"}; !slices.Equal(calls, want) {
		t.Errorf("first scrape called %v, want %v", calls, want)
	}
	calls = nil
	removeA()
	removeA()
	scrape(r)
	if want := []string{"c"}; !slices.Equal(calls, want) {
		t.Errorf("after removing a and b, scrape called %v, want %v", calls, want)
	}
	removeC()
	calls = nil
	if got, want := scrape(r), "# TYPE g gauge\ng 2\n"; got != want || len(calls) != 0 {
		t.Errorf("after removing all, scrape %q called %v, want %q and none", got, calls, want)
	}
	r.Scope().OnCollect(nil)()
	NewDiscard().OnCollect(func(context.Context) {})()
}

// TestVecTryWith checks, for each kind of Vec from a Tagged scope, that
// TryWith returns the series With does, and that TryWith, With and Delete
// count the variable label values only: TryWith with too few returns
// ErrInvalid, With with too many panics, and Delete with too few or too
// many reports false.
func TestVecTryWith(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Tagged(Labels{"c": "1"})
	names := []string{"a", "b"}
	cv := Must(s.CounterVec("c_total", "", names))
	fv := Must(s.FloatCounterVec("f_total", "", names))
	gv := Must(s.GaugeVec("g", "", names))
	iv := Must(s.IntGaugeVec("i", "", names))
	hv := Must(s.HistogramVec("h", "", names, []float64{}))
	t.Run("Counter", func(t *testing.T) { checkVecTryWith(t, cv) })
	t.Run("FloatCounter", func(t *testing.T) { checkVecTryWith(t, fv) })
	t.Run("Gauge", func(t *testing.T) { checkVecTryWith(t, gv) })
	t.Run("IntGauge", func(t *testing.T) { checkVecTryWith(t, iv) })
	t.Run("Histogram", func(t *testing.T) { checkVecTryWith(t, hv) })
}

// checkVecTryWith checks the TryWith, With and Delete of a Vec with two
// variable labels.
func checkVecTryWith[T Counter | FloatCounter | Gauge | IntGauge | Histogram](t *testing.T, v *Vec[T]) {
	t.Helper()
	if got, err := v.TryWith("1", "2"); err != nil || got != v.With("1", "2") {
		t.Errorf("TryWith(\"1\", \"2\") = %p, %v, want %p, nil", got, err, v.With("1", "2"))
	}
	if got, err := v.TryWith("1"); !errors.Is(err, ErrInvalid) || got != nil {
		t.Errorf("TryWith(\"1\") = %p, %v, want nil, ErrInvalid", got, err)
	}
	mustPanic(t, `With("1", "2", "3")`, func() { v.With("1", "2", "3") })
	if v.Delete("1") || v.Delete("1", "2", "3") {
		t.Error("Delete with a wrong number of values returned true")
	}
	if !v.Delete("1", "2") || v.Delete("1", "2") {
		t.Error(`Delete("1", "2") didn't delete the series once`)
	}
}

func TestInvalidUTF8(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k", "j"}))
	a := v.With("a\xff", "x")
	a.Inc()
	v.With("a\xfe", "x").Inc()
	v.With("a\uFFFD", "x").Inc()
	if v.With("a\xfe", "x") != a {
		t.Error("values written the same way gave different series")
	}
	g := Must(r.Scope().Tagged(Labels{"z": "b\xff"}).Gauge("g", ""))
	g.Set(1)
	if Must(r.Scope().Tagged(Labels{"z": "b\uFFFD"}).Gauge("g", "")) != g {
		t.Error("constant values written the same way gave different series")
	}
	want := "# TYPE c_total counter\nc_total{k=\"a\uFFFD\",j=\"x\"} 3\n# TYPE g gauge\ng{z=\"b\uFFFD\"} 1\n"
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}
