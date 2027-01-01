// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
)

// TestDiscard checks that the metrics of a scope from NewDiscard work,
// that registering them again returns them, that the Vecs of a family
// share one series, and that the scope's registry serves nothing.
func TestDiscard(t *testing.T) {
	d := NewDiscard()
	s := d.Sub("app").Tagged(Labels{"service": "api"})
	if s.reg != d.reg || d.reg == nil || d.reg.Scope() != d {
		t.Fatal("scopes derived from NewDiscard's have another registry")
	}

	c := Must(s.Counter("c_total", "", WithStripes(4)))
	c.Add(2)
	fc := Must(s.FloatCounter("f_total", ""))
	fc.Add(0.5)
	g := Must(s.Gauge("g", ""))
	g.Set(3)
	ig := Must(s.IntGauge("ig", ""))
	ig.Dec()
	h := Must(s.Histogram("h", "", []float64{1}, WithExemplars()))
	h.ObserveWithExemplar(0.5, testTrace(0x01, true))
	h.Observe(2)
	nh := Must(s.Histogram("nh", "", nil, WithNativeBuckets()))
	nh.Observe(-1)
	if c.Value() != 0 || fc.Value() != 0 || g.Value() != 0 || ig.Value() != 0 || h.Count() != 0 || h.Sum() != 0 || nh.Count() != 0 || nh.Sum() != 0 {
		t.Errorf("values %v %v %v %v, histograms %v %v and %v %v, want all 0", c.Value(), fc.Value(), g.Value(), ig.Value(), h.Count(), h.Sum(), nh.Count(), nh.Sum())
	}

	// Registering a metric again returns it, through any scope with the
	// same prefix and constant labels; other constant label values are
	// another series of the family, as in a registry.
	same := d.Sub("app").Tagged(Labels{"service": "api"})
	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{"counter", Must(same.Counter("c_total", "", WithStripes(4))) == c},
		{"gauge", Must(same.Gauge("g", "")) == g},
		{"histogram", Must(same.Histogram("h", "", []float64{1}, WithExemplars())) == h},
	} {
		if !tc.ok {
			t.Errorf("registering the %s again returned another one", tc.name)
		}
	}
	web := Must(d.Sub("app").Tagged(Labels{"service": "web"}).Counter("c_total", "", WithStripes(4)))
	if web == c || web.Value() != 0 {
		t.Error("constant labels with other values got the same counter")
	}

	// The Vecs of a family share one series, whatever the values and the
	// scope's constant label values, and the family's index stays empty.
	cv := Must(s.CounterVec("cv_total", "", []string{"code"}, WithMaxSeries(2), WithIdleTimeout(time.Second)))
	first := cv.With("200")
	for i := range 1000 {
		if cv.With(strconv.Itoa(i)) != first {
			t.Fatal("With returned another series")
		}
	}
	cv.With("\xff").Inc()
	if got, err := cv.TryWith("__overflow__"); err != nil || got != first || first.Value() != 0 {
		t.Errorf("TryWith = %p, %v, value %d, want 0", got, err, first.Value())
	}
	again := Must(same.CounterVec("cv_total", "", []string{"code"}, WithMaxSeries(2), WithIdleTimeout(time.Second)))
	other := Must(d.Sub("app").Tagged(Labels{"service": "web"}).CounterVec("cv_total", "", []string{"code"}, WithMaxSeries(2), WithIdleTimeout(time.Second)))
	if again.With("404") != first || other.With("500") != first {
		t.Error("the Vecs of a family returned other series")
	}
	if cv.v.fam.index.table.Load() != nil || cv.v.discard == nil {
		t.Error("a Vec of NewDiscard's scope keeps series")
	}
	if cv.Delete("200") {
		t.Error(`Delete("200") = true, want false`)
	}
	if cv.Delete() {
		t.Error("Delete() = true, want false")
	}
	cv.Reset()
	if cv.With("200") != first || first.Value() != 0 {
		t.Error("Reset changed the series")
	}
	hv := Must(s.HistogramVec("hv", "", []string{"method"}, nil, WithNativeBuckets()))
	hv.With("GET").Observe(1)
	hv.With("POST").Observe(2)
	if n := hv.With("PUT").Count(); n != 0 {
		t.Errorf("HistogramVec counted %d observations, want 0", n)
	}
	fv := Must(s.FloatCounterVec("fv_total", "", []string{"k"}))
	gv := Must(s.GaugeVec("gv", "", []string{"k"}))
	iv := Must(s.IntGaugeVec("igv", "", []string{"k"}))
	for _, k := range []string{"a", "b"} {
		fv.With(k).Add(1)
		gv.With(k).Add(1)
		iv.With(k).Add(1)
	}
	if f, g, i := fv.With("c").Value(), gv.With("c").Value(), iv.With("c").Value(); f != 0 || g != 0 || i != 0 {
		t.Errorf("FloatCounterVec %v, GaugeVec %v, IntGaugeVec %d, want all 0", f, g, i)
	}

	// Funcs are kept for conflicts, but never called, not even by scrapes.
	called := false
	fn := func(context.Context) float64 { called = true; return 1 }
	if _, err := s.CounterFunc("ticks_total", "", fn); err != nil {
		t.Error(err)
	}
	if _, err := s.GaugeFunc("up", "", fn); err != nil {
		t.Error(err)
	}
	if _, err := s.GaugeVecFunc("pool", "", []string{"k"}, func(context.Context, *Values) { called = true }); err != nil {
		t.Error(err)
	}

	// The registry serves nothing, in any format, and keeps no hook.
	r := d.reg
	d.OnCollect(func(context.Context) { called = true })
	if b := r.AppendText(nil); len(b) != 0 {
		t.Errorf("AppendText wrote %q", b)
	}
	var sb strings.Builder
	if n, err := r.WriteTo(&sb); n != 0 || err != nil || sb.Len() != 0 {
		t.Errorf("WriteTo wrote %d bytes, %v", n, err)
	}
	for _, tc := range []struct{ accept, want string }{
		{"", ""},
		{"application/openmetrics-text;version=1.0.0", "# EOF\n"},
		{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited", ""},
	} {
		rec := serve(r.Handler(), http.MethodGet, tc.accept, "")
		if rec.Code != http.StatusOK || rec.Body.String() != tc.want {
			t.Errorf("Accept %q: the handler served %d %q (%s), want 200 %q", tc.accept, rec.Code, rec.Body, rec.Header().Get("Content-Type"), tc.want)
		}
	}
	var visited bool
	link.Collect(t.Context(), r, &funcVisitor{fn: func() { visited = true }}, new(link.Family), new(link.Series))
	if visited {
		t.Error("link.Collect visited a family")
	}
	var st link.Stats
	link.ReadStats(r, &st)
	if len(st.Families) != 0 {
		t.Errorf("link.ReadStats read %d families", len(st.Families))
	}
	if called {
		t.Error("a func or OnCollect function of NewDiscard's scope was called")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.families["app_c_total"] == nil || len(r.sorted) != 0 || len(r.hooks) != 0 {
		t.Errorf("the registry holds %d families, lists %d and has %d hooks", len(r.families), len(r.sorted), len(r.hooks))
	}
}

// funcVisitor calls fn for each family and series it visits.
type funcVisitor struct{ fn func() }

func (v *funcVisitor) Family(*link.Family) { v.fn() }

func (v *funcVisitor) Series(*link.Series) { v.fn() }

// TestDiscardIndependent checks that the scopes of different calls to
// NewDiscard share no registrations and no series, so they don't conflict
// with each other, as the scopes of different registries don't.
func TestDiscardIndependent(t *testing.T) {
	a, b := NewDiscard(), NewDiscard()
	if a == b || a.reg == b.reg {
		t.Fatal("two calls to NewDiscard returned the same registry")
	}
	ca := Must(a.Counter("c_total", ""))
	if cb := Must(b.Counter("c_total", "")); cb == ca {
		t.Error("the same counter in both scopes is one counter")
	}
	if _, err := b.Gauge("x_total", ""); err != nil {
		t.Errorf("a gauge in one: %v", err)
	}
	if _, err := a.Counter("x_total", "Other help."); err != nil {
		t.Errorf("a counter with the gauge's name in the other: %v", err)
	}
	if _, err := a.Gauge("c", ""); !errors.Is(err, ErrConflict) {
		t.Errorf("a name the counter reserves in its own scope: %v", err)
	}
	va := Must(a.CounterVec("v_total", "", []string{"k"}))
	vb := Must(b.CounterVec("v_total", "", []string{"k"}))
	if va.With("1") == vb.With("1") {
		t.Error("the Vecs of both scopes share a series")
	}
	one := func(context.Context) float64 { return 1 }
	if _, err := a.Tagged(Labels{"pool": "main"}).GaugeFunc("up", "", one); err != nil {
		t.Error(err)
	}
	unregister, err := b.Tagged(Labels{"pool": "main"}).GaugeFunc("up", "", one)
	if err != nil {
		t.Fatalf("the same func in the other scope: %v", err)
	}
	unregister()
	if _, err := a.Tagged(Labels{"pool": "main"}).GaugeFunc("up", "", one); !errors.Is(err, ErrConflict) {
		t.Errorf("unregister in one scope removed the func of the other: %v", err)
	}
}

// TestDiscardCollected checks that the garbage collector frees the
// registry of a scope from NewDiscard once nothing references the scope,
// the scopes derived from it or their metrics.
func TestDiscardCollected(t *testing.T) {
	freed := make(chan struct{})
	useDiscard(t, freed)
	waitFreed(t, freed, "the registry of NewDiscard's scope")
}

// useDiscard registers and updates metrics in a new scope from NewDiscard,
// whose registry closes freed once the garbage collector frees it.
func useDiscard(t *testing.T, freed chan struct{}) {
	t.Helper()
	d := NewDiscard()
	runtime.AddCleanup(d.reg, func(ch chan struct{}) { close(ch) }, freed)
	s := d.Sub("app").Tagged(Labels{"service": "api"})
	Must(s.Counter("c_total", "")).Inc()
	Must(s.CounterVec("cv_total", "", []string{"code"})).With("200").Inc()
	Must(s.HistogramVec("h", "", []string{"route"}, nil, WithNativeBuckets())).With("/").Observe(1)
	if _, err := s.GaugeFunc("up", "", func(context.Context) float64 { return 1 }); err != nil {
		t.Error(err)
	}
	d.OnCollect(func(context.Context) {})
	if _, err := link.AddCollector(s, "test", new(int), func(link.Registrar) (func(), error) { return nil, nil }); err != nil {
		t.Error(err)
	}
}

// waitFreed runs the garbage collector until freed is closed, and fails
// the test if it isn't within 5 seconds.
func waitFreed(t *testing.T, freed chan struct{}, what string) {
	t.Helper()
	if !collectUntil(func() bool {
		select {
		case <-freed:
			return true
		case <-time.After(10 * time.Millisecond):
			return false
		}
	}) {
		t.Errorf("%s wasn't freed within 5s of garbage collections: something still references it", what)
	}
}

// TestDiscardFuncs checks that a scope from NewDiscard doesn't keep a
// func, only the labels it was registered for, until unregister removes
// them.
func TestDiscardFuncs(t *testing.T) {
	s := NewDiscard().Tagged(Labels{"pool": "main"})
	freed := make(chan struct{})
	unregister, err := s.GaugeFunc("held", "", heldFunc(freed))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.GaugeFunc("held", "", heldFunc(make(chan struct{}))); !errors.Is(err, ErrConflict) {
		t.Errorf("a second func: %v", err)
	}
	waitFreed(t, freed, "a func")
	unregister()
	unregister()
	if _, err := s.GaugeFunc("held", "", func(context.Context) float64 { return 0 }); err != nil {
		t.Errorf("a func after unregister: %v", err)
	}
}

// heldFunc returns a func holding an object, which closes freed once the
// garbage collector frees it.
func heldFunc(freed chan struct{}) func(context.Context) float64 {
	p := new([64]byte)
	runtime.AddCleanup(p, func(ch chan struct{}) { close(ch) }, freed)
	return func(context.Context) float64 { return float64(p[0]) }
}

// TestDiscardCollectors checks that collectors aren't built on a scope
// from NewDiscard, nor kept, so registering one again with another owner
// isn't a conflict.
func TestDiscardCollectors(t *testing.T) {
	s := NewDiscard().Tagged(Labels{"db": "main"})
	for _, owner := range []any{new(int), new(int)} {
		_, err := link.AddCollector(s, "test", owner, func(link.Registrar) (func(), error) {
			t.Error("a collector was built on NewDiscard's scope")
			return nil, errors.New("built")
		})
		if err != nil {
			t.Error(err)
		}
	}
	r := s.reg
	r.addMu.Lock()
	defer r.addMu.Unlock()
	if len(r.collectors) != 0 {
		t.Errorf("the registry keeps %d collectors", len(r.collectors))
	}
}

var discardSink *Scope

// TestDiscardAllocations checks that NewDiscard costs one allocation, and
// that its registry makes no map before it needs one.
func TestDiscardAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	if n := testing.AllocsPerRun(100, func() { discardSink = NewDiscard() }); n != 1 {
		t.Errorf("NewDiscard: %v allocations, want 1", n)
	}
	if n := testing.AllocsPerRun(100, func() { discardSink = NewDiscard(WithUTF8Names()) }); n != 1 {
		t.Errorf("NewDiscard(WithUTF8Names()): %v allocations, want 1", n)
	}
	if r := NewDiscard().reg; r.families != nil || r.reserved != nil || r.collectors != nil || r.vecSeries != nil {
		t.Error("NewDiscard made a map")
	}
}
