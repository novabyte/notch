// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	nh := Must(s.Histogram("nh", "", nil, WithNativeBuckets(0, 0)))
	nh.Observe(-1)
	if c.Value() != 2 || fc.Value() != 0.5 || g.Value() != 3 || ig.Value() != -1 || h.Count() != 2 || h.Sum() != 2.5 || nh.Count() != 1 || nh.Sum() != -1 {
		t.Errorf("values %v %v %v %v, histograms %v %v and %v %v", c.Value(), fc.Value(), g.Value(), ig.Value(), h.Count(), h.Sum(), nh.Count(), nh.Sum())
	}

	// Registering a metric again returns it, through any scope with the
	// same prefix and constant labels; other constant label values are
	// another series of the family, as in a registry.
	same := d.Sub("app").Tagged(Labels{"service": "api"})
	for name, ok := range map[string]bool{
		"counter":   Must(same.Counter("c_total", "", WithStripes(4))) == c,
		"gauge":     Must(same.Gauge("g", "")) == g,
		"histogram": Must(same.Histogram("h", "", []float64{1}, WithExemplars())) == h,
	} {
		if !ok {
			t.Errorf("registering the %s again returned another one", name)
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
	if got, err := cv.TryWith("__overflow__"); err != nil || got != first || first.Value() != 1 {
		t.Errorf("TryWith = %p, %v, value %d", got, err, first.Value())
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
	if cv.With("200") != first || first.Value() != 1 {
		t.Error("Reset changed the series")
	}
	hv := Must(s.HistogramVec("hv", "", []string{"method"}, nil, WithNativeBuckets(0, 0)))
	hv.With("GET").Observe(1)
	hv.With("POST").Observe(2)
	if n := hv.With("PUT").Count(); n != 2 {
		t.Errorf("HistogramVec counted %d observations, want 2", n)
	}
	fv := Must(s.FloatCounterVec("fv_total", "", []string{"k"}))
	gv := Must(s.GaugeVec("gv", "", []string{"k"}))
	iv := Must(s.IntGaugeVec("igv", "", []string{"k"}))
	for _, k := range []string{"a", "b"} {
		fv.With(k).Add(1)
		gv.With(k).Add(1)
		iv.With(k).Add(1)
	}
	if f, g, i := fv.With("c").Value(), gv.With("c").Value(), iv.With("c").Value(); f != 2 || g != 2 || i != 2 {
		t.Errorf("FloatCounterVec %v, GaugeVec %v, IntGaugeVec %d, want 2 from the updates of other values", f, g, i)
	}

	// Funcs are kept for conflicts, but never called, not even by scrapes.
	called := false
	fn := func() float64 { called = true; return 1 }
	if _, err := s.CounterFunc("ticks_total", "", fn); err != nil {
		t.Error(err)
	}
	if _, err := s.GaugeFunc("up", "", fn); err != nil {
		t.Error(err)
	}
	if _, err := s.GaugeVecFunc("pool", "", []string{"k"}, func(*Values) { called = true }); err != nil {
		t.Error(err)
	}

	// The registry serves nothing, in any format, and keeps no hook.
	r := d.reg
	r.OnCollect(func(context.Context) { called = true })
	if b := r.AppendText(nil); len(b) != 0 {
		t.Errorf("AppendText wrote %q", b)
	}
	var sb strings.Builder
	if n, err := r.WriteTo(&sb); n != 0 || err != nil || sb.Len() != 0 {
		t.Errorf("WriteTo wrote %d bytes, %v", n, err)
	}
	for accept, want := range map[string]string{
		"": "",
		"application/openmetrics-text;version=1.0.0":                                                 "# EOF\n",
		"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited": "",
	} {
		rec := serve(r.Handler(), http.MethodGet, accept, "")
		if rec.Code != http.StatusOK || rec.Body.String() != want {
			t.Errorf("Accept %q: the handler served %d %q (%s), want 200 %q", accept, rec.Code, rec.Body, rec.Header().Get("Content-Type"), want)
		}
	}
	var visited bool
	link.Collect(context.Background(), r, &funcVisitor{fn: func() { visited = true }}, new(link.Family), new(link.Series))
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

// TestDiscardConflicts checks that a scope from NewDiscard compares
// registrations as a registry with the same options does, with UTF-8 names
// and without. Each case makes the same registrations in a new scope of
// both: all but the last must succeed, and the last must return the same
// error from both.
func TestDiscardConflicts(t *testing.T) {
	type step = func(*Scope) error
	one := func() float64 { return 1 }
	// last is the unregister function of the last func a step registered.
	var last func()
	counter := func(name, help string, opts ...Option) step {
		return func(s *Scope) error { _, err := s.Counter(name, help, opts...); return err }
	}
	floatCounter := func(name string) step {
		return func(s *Scope) error { _, err := s.FloatCounter(name, ""); return err }
	}
	gauge := func(name string, opts ...Option) step {
		return func(s *Scope) error { _, err := s.Gauge(name, "", opts...); return err }
	}
	intGauge := func(name string) step {
		return func(s *Scope) error { _, err := s.IntGauge(name, ""); return err }
	}
	counterVec := func(name string, labelNames ...string) step {
		return func(s *Scope) error { _, err := s.CounterVec(name, "", labelNames); return err }
	}
	histogram := func(name string, bounds ...float64) step {
		return func(s *Scope) error { _, err := s.Histogram(name, "", append([]float64{}, bounds...)); return err }
	}
	registered := func(unregister func(), err error) error {
		if err == nil {
			last = unregister
		}
		return err
	}
	counterFunc := func(name string) step {
		return func(s *Scope) error { return registered(s.CounterFunc(name, "", one)) }
	}
	gaugeFunc := func(name string) step {
		return func(s *Scope) error { return registered(s.GaugeFunc(name, "", one)) }
	}
	gaugeVecFunc := func(name string) step {
		return func(s *Scope) error { return registered(s.GaugeVecFunc(name, "", []string{"k"}, func(*Values) {})) }
	}
	unregister := func(*Scope) error {
		last()
		return nil
	}
	sub := func(name string, st step) step {
		return func(s *Scope) error { return st(s.Sub(name)) }
	}
	tagged := func(labels Labels, st step) step {
		return func(s *Scope) error { return st(s.Tagged(labels)) }
	}
	a1, a2, b1 := Labels{"a": "1"}, Labels{"a": "2"}, Labels{"b": "1"}

	for _, tc := range []struct {
		name  string
		steps []step
		want  error
		utf8  bool // the case needs UTF-8 names
	}{
		{"same counter", []step{counter("c_total", "C."), counter("c_total", "C.")}, nil, false},
		{"same histogram", []step{histogram("h", 1, 2), histogram("h", 1, 2)}, nil, false},
		{"type", []step{counter("c_total", ""), gauge("c_total")}, ErrConflict, false},
		{"float counter", []step{counter("c_total", ""), floatCounter("c_total")}, ErrConflict, false},
		{"int gauge", []step{intGauge("g"), gauge("g")}, ErrConflict, false},
		{"help", []step{counter("c_total", "C."), counter("c_total", "Other.")}, ErrConflict, false},
		{"options", []step{counter("c_total", ""), counter("c_total", "", WithExemplars())}, ErrConflict, false},
		{"stripes", []step{counter("c_total", ""), counter("c_total", "", WithStripes(4))}, nil, false},
		{"unit", []step{gauge("g_bytes", WithUnit("bytes")), gauge("g_bytes")}, ErrConflict, false},
		{"buckets", []step{histogram("h", 1), histogram("h", 2)}, ErrConflict, false},
		{"label names", []step{counterVec("c_total", "a"), counterVec("c_total", "b")}, ErrConflict, false},
		{"counter family name", []step{counter("c_total", ""), gauge("c")}, ErrConflict, false},
		{"created sample", []step{counter("c_total", ""), gauge("c_created")}, ErrConflict, false},
		{"counter of the counter", []step{counter("c_total", ""), counter("c_total_total", "")}, ErrConflict, false},
		{"bucket sample", []step{histogram("h"), gauge("h_bucket")}, ErrConflict, false},
		{"histogram created sample", []step{histogram("h"), gauge("h_created")}, ErrConflict, false},
		{"sample name in use", []step{gauge("h_count"), histogram("h")}, ErrConflict, false},
		{"derived name in use", []step{gauge("g_sum"), histogram("g")}, ErrConflict, false},
		{"gauge as counter family", []step{gauge("g_sum"), counter("g_sum_total", "")}, ErrConflict, false},
		{"escaped name", []step{gauge("a.b"), gauge("a_b")}, ErrConflict, true},
		{"name escaped with dots", []step{gauge("a_dot_b"), gauge("a.b")}, ErrConflict, true},
		{"prefix", []step{sub("db", gauge("up")), gauge("db_up")}, nil, false},
		{"prefix and type", []step{sub("db", gauge("up")), histogram("db_up")}, ErrConflict, false},
		{"prefix and sample name", []step{sub("db", counter("queries_total", "")), gauge("db_queries")}, ErrConflict, false},
		{"other prefixes", []step{sub("db", gauge("up")), sub("cache", gauge("up"))}, nil, false},
		{"constant label values", []step{tagged(a1, counter("c_total", "")), tagged(a2, counter("c_total", ""))}, nil, false},
		{"constant label names", []step{tagged(a1, counter("c_total", "")), tagged(b1, counter("c_total", ""))}, ErrConflict, false},
		{"no constant labels", []step{tagged(a1, counter("c_total", "")), counter("c_total", "")}, ErrConflict, false},
		{"constant and variable labels", []step{tagged(a1, counter("c_total", "")), counterVec("c_total", "a")}, ErrConflict, false},
		{"gauge func again", []step{gaugeFunc("up"), gaugeFunc("up")}, ErrConflict, false},
		{"counter func again", []step{tagged(a1, counterFunc("ticks_total")), tagged(a1, counterFunc("ticks_total"))}, ErrConflict, false},
		{"funcs for other labels", []step{tagged(a1, gaugeFunc("up")), tagged(a2, gaugeFunc("up"))}, nil, false},
		{"funcs for other label names", []step{gaugeFunc("up"), tagged(b1, gaugeFunc("up"))}, ErrConflict, false},
		{"func and gauge", []step{gaugeFunc("up"), gauge("up")}, ErrConflict, false},
		{"func after unregister", []step{gaugeFunc("up"), unregister, gaugeFunc("up")}, nil, false},
		{"unregister twice", []step{gaugeFunc("up"), unregister, unregister, gaugeFunc("up")}, nil, false},
		{"func with the prefix", []step{sub("db", gaugeFunc("up")), gaugeFunc("db_up")}, ErrConflict, false},
		{"unregister with the prefix", []step{sub("db", gaugeFunc("up")), unregister, gaugeFunc("db_up")}, nil, false},
		{"vec func again", []step{tagged(a1, gaugeVecFunc("up")), tagged(a1, gaugeVecFunc("up"))}, ErrConflict, false},
		{"vec func with the prefix", []step{sub("db", gaugeVecFunc("up")), gaugeVecFunc("db_up")}, ErrConflict, false},
		{"vec funcs for other labels", []step{tagged(a1, gaugeVecFunc("up")), tagged(a2, gaugeVecFunc("up"))}, nil, false},
		{"vec func after unregister", []step{sub("db", gaugeVecFunc("up")), unregister, gaugeVecFunc("db_up")}, nil, false},
	} {
		for _, opts := range [][]RegistryOption{nil, {WithUTF8Names()}} {
			if tc.utf8 && opts == nil {
				continue
			}
			t.Run(fmt.Sprintf("%s/utf8=%t", tc.name, opts != nil), func(t *testing.T) {
				var errs [2]error
				for i, s := range []*Scope{NewDiscard(opts...), NewRegistry(opts...).Scope()} {
					last := len(tc.steps) - 1
					for j, st := range tc.steps[:last] {
						if err := st(s); err != nil {
							t.Fatalf("step %d: %v", j, err)
						}
					}
					errs[i] = tc.steps[last](s)
				}
				got, want := errs[0], errs[1]
				if !errors.Is(got, tc.want) || !errors.Is(want, tc.want) || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("NewDiscard's scope returned %v, a registry %v, want %v from both", got, want, tc.want)
				}
			})
		}
	}
}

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
	one := func() float64 { return 1 }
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
	Must(s.HistogramVec("h", "", []string{"route"}, nil, WithNativeBuckets(0, 0))).With("/").Observe(1)
	if _, err := s.GaugeFunc("up", "", func() float64 { return 1 }); err != nil {
		t.Error(err)
	}
	d.reg.OnCollect(func(context.Context) {})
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
	if _, err := s.GaugeFunc("held", "", func() float64 { return 0 }); err != nil {
		t.Errorf("a func after unregister: %v", err)
	}
}

// heldFunc returns a func holding an object, which closes freed once the
// garbage collector frees it.
func heldFunc(freed chan struct{}) func() float64 {
	p := new([64]byte)
	runtime.AddCleanup(p, func(ch chan struct{}) { close(ch) }, freed)
	return func() float64 { return float64(p[0]) }
}

// TestDiscardValidation checks that a scope from NewDiscard rejects what a
// registry with the same options rejects, with the same errors, and that
// it accepts UTF-8 names only with WithUTF8Names.
func TestDiscardValidation(t *testing.T) {
	one := func() float64 { return 1 }
	// classic holds the cases that only classic names make invalid.
	classic := map[string]bool{"digit first": true, "classic prefix": true}
	for name, register := range map[string]func(s *Scope) error{
		"metric name":          func(s *Scope) error { _, err := s.Gauge("a\x00b", ""); return err },
		"digit first":          func(s *Scope) error { _, err := s.Gauge("1x", ""); return err },
		"prefix":               func(s *Scope) error { _, err := s.Sub("a\x7f").Gauge("g", ""); return err },
		"classic prefix":       func(s *Scope) error { _, err := s.Sub("a-b").Gauge("g", ""); return err },
		"counter suffix":       func(s *Scope) error { _, err := s.Counter("requests", ""); return err },
		"counter without name": func(s *Scope) error { _, err := s.FloatCounter("_total", ""); return err },
		"func suffix":          func(s *Scope) error { return errOf(s.CounterFunc("ticks", "", one)) },
		"bounds":               func(s *Scope) error { _, err := s.Histogram("h", "", []float64{2, 1}); return err },
		"equal bounds":         func(s *Scope) error { _, err := s.Histogram("h", "", []float64{1, 1}); return err },
		"-Inf bound":           func(s *Scope) error { _, err := s.Histogram("h", "", []float64{math.Inf(-1), 1}); return err },
		"NaN bound": func(s *Scope) error {
			_, err := s.HistogramVec("h", "", []string{"k"}, []float64{math.NaN()})
			return err
		},
		"le constant": func(s *Scope) error {
			_, err := s.Tagged(Labels{"le": "1"}).Histogram("h", "", []float64{})
			return err
		},
		"reserved label":   func(s *Scope) error { _, err := s.GaugeVec("g", "", []string{"__k"}); return err },
		"le":               func(s *Scope) error { _, err := s.HistogramVec("h", "", []string{"le"}, []float64{}); return err },
		"duplicate labels": func(s *Scope) error { _, err := s.CounterVec("c_total", "", []string{"a", "a"}); return err },
		"labels escaping alike": func(s *Scope) error {
			_, err := s.IntGaugeVec("g", "", []string{"a.b", "a_b"})
			return err
		},
		"constant and variable label": func(s *Scope) error {
			_, err := s.Tagged(Labels{"a": "1"}).GaugeVec("g", "", []string{"a"})
			return err
		},
		"constant label":       func(s *Scope) error { _, err := s.Tagged(Labels{"__k": "v"}).Gauge("g", ""); return err },
		"stripes on a gauge":   func(s *Scope) error { _, err := s.Gauge("g", "", WithStripes(2)); return err },
		"exemplars on a gauge": func(s *Scope) error { _, err := s.GaugeVec("g", "", []string{"k"}, WithExemplars()); return err },
		"exemplars on an int gauge": func(s *Scope) error {
			_, err := s.IntGaugeVec("g", "", []string{"k"}, WithExemplars())
			return err
		},
		"exemplars on a counter func": func(s *Scope) error { return errOf(s.CounterFunc("c_total", "", one, WithExemplars())) },
		"exemplars on a gauge func":   func(s *Scope) error { return errOf(s.GaugeFunc("g", "", one, WithExemplars())) },
		"cap without labels":          func(s *Scope) error { _, err := s.Counter("c_total", "", WithMaxSeries(1)); return err },
		"idle timeout without labels": func(s *Scope) error { _, err := s.Gauge("g", "", WithIdleTimeout(1)); return err },
		"unit":                        func(s *Scope) error { _, err := s.Gauge("g", "", WithUnit("bytes")); return err },
		"native factor":               func(s *Scope) error { _, err := s.Histogram("h", "", nil, WithNativeBuckets(0.5, 0)); return err },
		"nil func":                    func(s *Scope) error { return errOf(s.GaugeFunc("g", "", nil)) },
		"vec func name":               func(s *Scope) error { return errOf(s.GaugeVecFunc("", "", []string{"k"}, func(*Values) {})) },
		"func stripes":                func(s *Scope) error { return errOf(s.GaugeFunc("g", "", one, WithStripes(2))) },
		"negative cap": func(s *Scope) error {
			_, err := s.GaugeVec("g", "", []string{"a"}, WithMaxSeries(-1))
			return err
		},
		"negative idle timeout": func(s *Scope) error {
			_, err := s.GaugeVec("g", "", []string{"a"}, WithIdleTimeout(-1))
			return err
		},
		"TryWith arity": func(s *Scope) error {
			_, err := Must(s.CounterVec("c_total", "", []string{"a"})).TryWith()
			return err
		},
	} {
		for _, opts := range [][]RegistryOption{nil, {WithUTF8Names()}} {
			got := register(NewDiscard(opts...))
			want := register(NewRegistry(opts...).Scope())
			if classic[name] && opts != nil {
				if got != nil || want != nil {
					t.Errorf("%s, UTF-8 true: NewDiscard's scope returned %v, a registry %v, want nil from both", name, got, want)
				}
				continue
			}
			if got == nil || want == nil || got.Error() != want.Error() || !errors.Is(got, ErrInvalid) {
				t.Errorf("%s, UTF-8 %t: NewDiscard's scope returned %v, a registry %v", name, opts != nil, got, want)
			}
		}
	}

	utf8Gauge := func(s *Scope) error {
		_, err := s.IntGaugeVec("http.server.active_requests", "", []string{"http.request.method"})
		return err
	}
	if got, want := utf8Gauge(NewDiscard()), utf8Gauge(NewRegistry().Scope()); !errors.Is(got, ErrInvalid) || got.Error() != want.Error() {
		t.Errorf("UTF-8 names without WithUTF8Names: NewDiscard's scope returned %v, a registry %v", got, want)
	}
	s := NewDiscard(WithUTF8Names())
	if err := utf8Gauge(s); err != nil {
		t.Errorf("UTF-8 names: %v", err)
	}
	v := Must(s.GaugeVec("g", "", []string{"a", "b"}))
	mustPanic(t, "With with 1 of 2 values", func() { v.With("x") })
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
