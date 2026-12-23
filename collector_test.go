// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// gaugeCollector returns the build of a collector that registers the gauge
// name and sets it with value.
func gaugeCollector(name string, value func() float64) func(link.Registrar) (func(), error) {
	return func(register link.Registrar) (func(), error) {
		hs, err := register([]link.Metric{{Kind: link.Gauge, Name: name}})
		if err != nil {
			return nil, err
		}
		g := hs[0].(*Gauge)
		return func() { g.Set(value()) }, nil
	}
}

// TestRemoveCollector checks that the remove function of link.AddCollector
// drops the collector's update and deletes its series, but not those of
// other scopes or of the program, and that the scope can add it again.
func TestRemoveCollector(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Tagged(Labels{"i": "1"})
	updates := 0
	build := func(register link.Registrar) (func(), error) {
		hs, err := register([]link.Metric{
			{Kind: link.Gauge, Name: "g"},
			{Kind: link.Counter, Name: "c_total", LabelNames: []string{"k"}},
		})
		if err != nil {
			return nil, err
		}
		g, cv := hs[0].(*Gauge), hs[1].(*CounterVec)
		return func() {
			updates++
			g.Set(float64(updates))
			link.SetCounter(cv.With("x"), uint64(updates))
		}, nil
	}
	remove, err := link.AddCollector(s, "k", nil, build)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := link.AddCollector(r.Scope().Tagged(Labels{"i": "2"}), "k", nil, gaugeCollector("g", func() float64 { return 7 })); err != nil {
		t.Fatal(err)
	}
	Must(r.Scope().Tagged(Labels{"i": "3"}).Gauge("g", "")).Set(3)
	again, err := link.AddCollector(s, "k", nil, build)
	if err != nil || updates != 1 {
		t.Fatalf("adding the collector again: %v, %d updates", err, updates)
	}
	want := "# TYPE c_total counter\nc_total{i=\"1\",k=\"x\"} 2\n# TYPE g gauge\ng{i=\"1\"} 2\ng{i=\"2\"} 7\ng{i=\"3\"} 3\n"
	if got := scrape(r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	again()
	remove()
	want = "# TYPE g gauge\ng{i=\"2\"} 7\ng{i=\"3\"} 3\n"
	if got := scrape(r); got != want || updates != 2 {
		t.Errorf("after remove, %d updates, got:\n%s\nwant:\n%s", updates, got, want)
	}

	if remove, err = link.AddCollector(s, "k", nil, build); err != nil || updates != 3 {
		t.Fatalf("adding the collector after remove: %v, %d updates", err, updates)
	}
	again()
	want = "# TYPE c_total counter\nc_total{i=\"1\",k=\"x\"} 4\n# TYPE g gauge\ng{i=\"1\"} 4\ng{i=\"2\"} 7\ng{i=\"3\"} 3\n"
	if got := scrape(r); got != want {
		t.Errorf("the remove function of the first collector removed the second:\n%s", got)
	}
	remove()

	if remove, err := link.AddCollector(NewDiscard(), "k", nil, build); err != nil || remove == nil {
		t.Errorf("NewDiscard's scope: %v, remove nil %v", err, remove == nil)
	} else {
		remove()
	}
}

func TestAddCollectorDuringScrape(t *testing.T) {
	r := NewRegistry()
	_, err := r.Scope().GaugeFunc("f", "", func() float64 {
		if _, err := link.AddCollector(r.Scope(), "late", nil, gaugeCollector("late", func() float64 { return 7 })); err != nil {
			t.Error(err)
		}
		return 1
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		scrape(r)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("registering a collector from a GaugeFunc blocked the scrape")
	}
	if got := scrape(r); !strings.Contains(got, "\nlate 7\n") {
		t.Errorf("the collector registered during a scrape isn't in the next:\n%s", got)
	}
}

func TestCollect(t *testing.T) {
	r := textTestRegistry(t)
	created := checkCollect(t, r)
	for series, want := range map[string]time.Duration{
		`myapp_requests_total{service="api",code="ok"}`:    0,
		`myapp_requests_total{service="api",code="error"}`: time.Second,
		`up{}`: time.Second,
	} {
		if c, ok := created[series]; !ok || c != want {
			t.Errorf("%s created at %v (%v), want %v", series, c, ok, want)
		}
	}
}

// TestCollectHidden checks that link.Collect leaves out the series of a
// collector until its first update, in a family of its own and in one it
// shares with a collector registered before.
func TestCollectHidden(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Gauge("other", "")).Set(1)
	var during []string
	build := func(v float64) func(link.Registrar) (func(), error) {
		return func(register link.Registrar) (func(), error) {
			update, err := gaugeCollector("g", func() float64 { return v })(register)
			out, _ := collectText(r)
			during = append(during, out)
			return update, err
		}
	}
	if _, err := link.AddCollector(r.Scope().Tagged(Labels{"i": "1"}), "c", nil, build(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := link.AddCollector(r.Scope().Tagged(Labels{"i": "2"}), "c", nil, build(2)); err != nil {
		t.Fatal(err)
	}
	want := []string{"other 1\n", "g{i=\"1\"} 1\nother 1\n"}
	if !slices.Equal(during, want) {
		t.Errorf("during registration: got %q, want %q", during, want)
	}
	got, _ := collectText(r)
	if want := "g{i=\"1\"} 1\ng{i=\"2\"} 2\nother 1\n"; got != want {
		t.Errorf("after registration: got %q, want %q", got, want)
	}
}

// collectorVisitor records link.Family.Collector by family name.
type collectorVisitor map[string]bool

func (v collectorVisitor) Family(f *link.Family) { v[f.Name] = f.Collector }

func (v collectorVisitor) Series(*link.Series) {}

// TestCollectCollector checks that link.Collect marks the families a
// collector's registration created, and only them.
func TestCollectCollector(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "")).Inc()
	Must(r.Scope().Counter("shared_total", "", WithStripes(1))).Inc()
	if _, err := r.Scope().CounterFunc("f_total", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	_, err := link.AddCollector(r.Scope(), "k", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{
			{Kind: link.Counter, Name: "k_total"},
			{Kind: link.FloatCounter, Name: "kf_total"},
			{Kind: link.Gauge, Name: "kg"},
			{Kind: link.Histogram, Name: "kh", Bounds: []float64{1}},
			{Kind: link.Counter, Name: "kv_total", LabelNames: []string{"a"}},
			{Kind: link.Counter, Name: "shared_total"},
		})
		if err != nil {
			return nil, err
		}
		return func() { ms[4].(*CounterVec).With("x").Inc() }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// Registering a collector's family again doesn't change it.
	Must(r.Scope().Counter("k_total", "", WithStripes(1))).Inc()
	v := make(collectorVisitor)
	link.Collect(context.Background(), r, v, new(link.Family), new(link.Series))
	want := collectorVisitor{
		"c_total": false, "f_total": false, "shared_total": false,
		"k_total": true, "kf_total": true, "kg": true, "kh": true, "kv_total": true,
	}
	if !maps.Equal(v, want) {
		t.Errorf("got %v, want %v", v, want)
	}
}

// noStartVisitor records link.Family.NoStart by family name, and checks
// that the series of the families with it still have their created time,
// the registration's.
type noStartVisitor struct {
	t       *testing.T
	family  link.Family
	noStart map[string]bool
}

func (v *noStartVisitor) Family(f *link.Family) { v.noStart[f.Name] = f.NoStart }

func (v *noStartVisitor) Series(s *link.Series) {
	if v.family.NoStart && s.Created != 2*time.Second {
		v.t.Errorf("%s: created %v, want the registration at 2s", v.family.Name, s.Created)
	}
}

// TestCollectorNoStart checks that the counters and histograms of a
// collector registered with link.Metric.NoStart have no start time in any
// format, even with link.Metric.Start, while those without it and a family
// the program registered first keep theirs, and that link.Collect reports
// it.
func TestCollectorNoStart(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	Must(r.Scope().Counter("shared_total", "", WithStripes(1))).Inc()
	now.Store(int64(2 * time.Second))
	start := time.Unix(0, r.startUnixNano+int64(time.Second))
	_, err := link.AddCollector(r.Scope(), "k", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{
			{Kind: link.Counter, Name: "n_total", NoStart: true, Start: start},
			{Kind: link.FloatCounter, Name: "nf_total", NoStart: true},
			{Kind: link.Histogram, Name: "nh", Bounds: []float64{1}, NoStart: true},
			{Kind: link.Counter, Name: "nv_total", LabelNames: []string{"a"}, NoStart: true},
			{Kind: link.Counter, Name: "shared_total", NoStart: true},
			{Kind: link.Counter, Name: "k_total", Start: start},
		})
		if err != nil {
			return nil, err
		}
		return func() {
			link.SetCounter(ms[0], 5)
			link.SetFloatCounter(ms[1], 1.5)
			link.LoadHistogram(ms[2], []uint64{1, 1}, 2.5)
			link.SetCounter(ms[3].(*CounterVec).With("x"), 1)
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	now.Store(int64(3 * time.Second))

	om := scrapeOpenMetrics(r, true)
	if err := checkOpenMetrics(om); err != nil {
		t.Errorf("OpenMetrics: %v\n%s", err, om)
	}
	for _, name := range []string{"n_created", "nf_created", "nh_created", "nv_created"} {
		if strings.Contains(om, name) {
			t.Errorf("OpenMetrics has %s:\n%s", name, om)
		}
	}
	for _, want := range []string{"\nk_created 1700000001.0\n", "\nshared_created 1700000000.0\n", "\nn_total 5\n", "\nnh_count 2\n", "\nnv_total{a=\"x\"} 1\n"} {
		if !strings.Contains(om, want) {
			t.Errorf("OpenMetrics lacks %q:\n%s", want, om)
		}
	}

	om2 := scrapeOpenMetrics2(r)
	if err := checkOpenMetrics2(om2); err != nil {
		t.Errorf("OpenMetrics 2.0: %v\n%s", err, om2)
	}
	for _, want := range []string{
		"\nn_total 5\n",
		"\nnf_total 1.5\n",
		"\nnh {count:2,sum:2.5,bucket:[1.0:1,+Inf:2]}\n",
		"\nnv_total{a=\"x\"} 1\n",
		"\nk_total 0 st@1700000001.0\n",
		"\nshared_total 1 st@1700000000.0\n",
	} {
		if !strings.Contains(om2, want) {
			t.Errorf("OpenMetrics 2.0 lacks %q:\n%s", want, om2)
		}
	}

	created := map[string]string{}
	for _, f := range scrapeProto(t, r) {
		for _, m := range f.metrics {
			created[f.name] = m.created
		}
	}
	wantCreated := map[string]string{
		"n_total": "-", "nf_total": "-", "nh": "-", "nv_total": "-",
		"k_total": "1700000001.000000000", "shared_total": "1700000000.000000000",
	}
	if !maps.Equal(created, wantCreated) {
		t.Errorf("protobuf created timestamps: got %v, want %v", created, wantCreated)
	}

	v := &noStartVisitor{t: t, noStart: map[string]bool{}}
	link.CollectNamed(r, func(name string) bool { return name != "shared_total" }, v, &v.family, new(link.Series))
	wantNoStart := map[string]bool{"n_total": true, "nf_total": true, "nh": true, "nv_total": true, "k_total": false}
	if !maps.Equal(v.noStart, wantNoStart) {
		t.Errorf("link.Family.NoStart: got %v, want %v", v.noStart, wantNoStart)
	}
}

// TestAddCollectorFailure checks that a collector whose build returns an
// error after it registered, or whose build or first update panics, leaves
// none of its series behind, so adding it again creates and owns them.
func TestAddCollectorFailure(t *testing.T) {
	for _, fail := range []string{"error", "build panic", "update panic"} {
		t.Run(fail, func(t *testing.T) {
			r := NewRegistry()
			s := r.Scope().Tagged(Labels{"i": "1"})
			build := func(failing bool) func(link.Registrar) (func(), error) {
				return func(register link.Registrar) (func(), error) {
					hs, err := register([]link.Metric{
						{Kind: link.Gauge, Name: "g"},
						{Kind: link.Counter, Name: "c_total", LabelNames: []string{"k"}},
					})
					if err != nil {
						return nil, err
					}
					g, cv := hs[0].(*Gauge), hs[1].(*CounterVec)
					link.SetCounter(cv.With("x"), 1)
					switch {
					case failing && fail == "error":
						return nil, ErrInvalid
					case failing && fail == "build panic":
						panic("build")
					}
					return func() {
						if failing {
							panic("update")
						}
						g.Set(2)
					}, nil
				}
			}
			if fail == "error" {
				if _, err := link.AddCollector(s, "k", nil, build(true)); err != ErrInvalid {
					t.Fatalf("got %v, want the build's error", err)
				}
			} else {
				mustPanic(t, fail, func() { _, _ = link.AddCollector(s, "k", nil, build(true)) })
			}
			if got := scrape(r); got != "" {
				t.Errorf("a failed collector left series:\n%s", got)
			}
			for _, name := range []string{"g", "c_total"} {
				if f := r.families[name]; f.live.Load() != 0 {
					t.Errorf("%s: %d live series", name, f.live.Load())
				}
			}
			remove, err := link.AddCollector(s, "k", nil, build(false))
			if err != nil {
				t.Fatal(err)
			}
			want := "# TYPE c_total counter\nc_total{i=\"1\",k=\"x\"} 1\n# TYPE g gauge\ng{i=\"1\"} 2\n"
			if got := scrape(r); got != want {
				t.Errorf("adding it again, got:\n%s\nwant:\n%s", got, want)
			}
			remove()
			if got := scrape(r); got != "" {
				t.Errorf("removing the collector added again left series:\n%s", got)
			}
		})
	}
}

// TestCollectorScopeKeys checks that scopes whose constant labels differ
// only in where the separators of the collectors' keys would be are told
// apart.
func TestCollectorScopeKeys(t *testing.T) {
	r := NewRegistry()
	builds := 0
	build := func(link.Registrar) (func(), error) {
		builds++
		return nil, nil
	}
	for _, s := range []*Scope{
		r.Scope().Tagged(Labels{"a": "1\x00b\x001"}),
		r.Scope().Tagged(Labels{"a": "1", "b": "1"}),
		r.Scope().Sub("x").Tagged(Labels{"a": "1"}),
		r.Scope().Tagged(Labels{"a": "1"}).Sub("x"),
	} {
		if _, err := link.AddCollector(s, "c", nil, build); err != nil {
			t.Fatal(err)
		}
	}
	if builds != 3 {
		t.Errorf("%d collectors built for 3 distinct scopes", builds)
	}
}

func TestAddCollectorOwner(t *testing.T) {
	r := NewRegistry()
	type source struct{ v float64 }
	a, b := &source{1}, &source{2}
	builds := 0
	build := func(src *source) func(link.Registrar) (func(), error) {
		return func(register link.Registrar) (func(), error) {
			builds++
			return gaugeCollector("g", func() float64 { return src.v })(register)
		}
	}
	if _, err := link.AddCollector(r.Scope(), "src", a, build(a)); err != nil {
		t.Fatal(err)
	}
	if _, err := link.AddCollector(r.Scope(), "src", a, build(a)); err != nil || builds != 1 {
		t.Errorf("same owner: %v, %d builds", err, builds)
	}
	_, err := link.AddCollector(r.Scope(), "src", b, build(b))
	if !errors.Is(err, ErrConflict) || builds != 1 {
		t.Errorf("another owner: %v, %d builds", err, builds)
	}
	if _, err := link.AddCollector(r.Scope(), "src", nil, build(a)); !errors.Is(err, ErrConflict) || builds != 1 {
		t.Errorf("no owner: %v, %d builds", err, builds)
	}
	if _, err := link.AddCollector(r.Scope().Sub("b"), "src", b, build(b)); err != nil {
		t.Errorf("another owner in another scope: %v", err)
	}
	if got, want := samplesOnly(scrape(r)), "b_g 2\ng 1\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestAddCollectorConcurrentOwners registers collectors with different
// owners in one scope at once: one wins, and the others build nothing.
func TestAddCollectorConcurrentOwners(t *testing.T) {
	r := NewRegistry()
	var mu sync.Mutex
	built := map[int]bool{}
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			owner := new(int)
			_, errs[i] = link.AddCollector(r.Scope(), "k", owner, func(register link.Registrar) (func(), error) {
				mu.Lock()
				built[i] = true
				mu.Unlock()
				return gaugeCollector("g", func() float64 { return float64(i) })(register)
			})
		})
	}
	wg.Wait()
	ok := 0
	for i, err := range errs {
		switch {
		case err == nil:
			ok++
			if !built[i] {
				t.Errorf("registration %d succeeded without building", i)
			}
		case !errors.Is(err, ErrConflict):
			t.Errorf("registration %d: %v", i, err)
		case built[i]:
			t.Errorf("registration %d built, then conflicted", i)
		}
	}
	if ok != 1 {
		t.Errorf("%d registrations succeeded, want 1", ok)
	}
}

// TestAddCollectorWithoutUpdate checks that a collector without an update
// function shows its series once it's built, and that scrapes don't call
// anything for it.
func TestAddCollectorWithoutUpdate(t *testing.T) {
	r := NewRegistry()
	var during string
	_, err := link.AddCollector(r.Scope(), "k", nil, func(register link.Registrar) (func(), error) {
		hs, err := register([]link.Metric{{Kind: link.Gauge, Name: "info", Labels: map[string]string{"v": "1"}}})
		if err != nil {
			return nil, err
		}
		hs[0].(*Gauge).Set(1)
		during = scrape(r)
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if during != "" {
		t.Errorf("scrape during the build: %q", during)
	}
	if got, want := samplesOnly(scrape(r)), "info{v=\"1\"} 1\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if n := len(r.hooks); n != 0 {
		t.Errorf("%d hooks, want none", n)
	}
}

// TestRegisterLabeled registers collectors' metrics with variable labels,
// which give families whose series are shown at once.
func TestRegisterLabeled(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Tagged(Labels{"c": "1"})
	metrics := []link.Metric{
		{Kind: link.Counter, Name: "a_total", LabelNames: []string{"k"}},
		{Kind: link.FloatCounter, Name: "f_total", LabelNames: []string{"k"}},
		{Kind: link.Gauge, Name: "g", LabelNames: []string{"k"}},
		{Kind: link.Histogram, Name: "h", LabelNames: []string{"k"}, Bounds: []float64{1}},
	}
	var handles []any
	add := func(ms []link.Metric) error {
		_, err := link.AddCollector(s, "k", nil, func(register link.Registrar) (func(), error) {
			var err error
			handles, err = register(ms)
			return nil, err
		})
		return err
	}
	bad := link.Metric{Kind: link.Gauge, Name: "bad", LabelNames: []string{"c"}}
	if err := add(slices.Concat(metrics, []link.Metric{bad})); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a variable label named as a constant one: got %v, want ErrInvalid", err)
	}
	if err := add(metrics); err != nil {
		t.Fatal(err)
	}
	link.SetCounter(handles[0].(*CounterVec).With("x"), 3)
	link.SetFloatCounter(handles[1].(*FloatCounterVec).With("x"), 0.5)
	handles[2].(*GaugeVec).With("x").Set(2)
	link.LoadHistogram(handles[3].(*HistogramVec).With("x"), []uint64{1, 1}, 2.5)
	want := `a_total{c="1",k="x"} 3
f_total{c="1",k="x"} 0.5
g{c="1",k="x"} 2
h_bucket{c="1",k="x",le="1"} 1
h_bucket{c="1",k="x",le="+Inf"} 2
h_sum{c="1",k="x"} 2.5
h_count{c="1",k="x"} 2
`
	if got := samplesOnly(scrape(r)); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if Must(s.GaugeVec("g", "", []string{"k"}, WithMaxSeries(0))).With("x") != handles[2].(*GaugeVec).With("x") {
		t.Error("the collector's family isn't the scope's")
	}
}

// TestRegisterLabelOverride checks that a collector's metric can't
// override a constant label of its scope with one of its own labels: the
// registration is an ErrConflict, and registers none of the metrics.
func TestRegisterLabelOverride(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Tagged(Labels{"version": "1", "zone": "eu"})
	_, err := link.AddCollector(s, "k", nil, func(register link.Registrar) (func(), error) {
		_, err := register([]link.Metric{
			{Kind: link.Gauge, Name: "ok"},
			{Kind: link.Gauge, Name: "info", Labels: map[string]string{"zone": "us", "version": "2", "other": "x"}},
		})
		return nil, err
	})
	if !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), `label "version" of "info"`) {
		t.Errorf("a label overriding the scope's: %v, want ErrConflict naming \"version\"", err)
	}
	if len(r.families) != 0 {
		t.Errorf("the failed registration registered %d families", len(r.families))
	}
	_, err = link.AddCollector(s, "k", nil, func(register link.Registrar) (func(), error) {
		_, err := register([]link.Metric{{Kind: link.Gauge, Name: "info", Labels: map[string]string{"other": "x"}}})
		return nil, err
	})
	if err != nil {
		t.Errorf("labels the scope doesn't have: %v", err)
	}
}

// namesVisitor records the names of the families it visits.
type namesVisitor struct{ names *[]string }

func (v namesVisitor) Family(f *link.Family) { *v.names = append(*v.names, f.Name) }
func (namesVisitor) Series(*link.Series)     {}

// TestCollectNamed checks that link.CollectNamed reads only the families it
// wants, runs only the updates of the collectors and vec funcs that fill
// them, runs no OnCollect function, and doesn't count as a scrape.
func TestCollectNamed(t *testing.T) {
	r := NewRegistry()
	var a, b, vec, hooks int
	for name, n := range map[string]*int{"a": &a, "b": &b} {
		if _, err := link.AddCollector(r.Scope(), name, nil, gaugeCollector(name, func() float64 { *n++; return 1 })); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.Scope().GaugeVecFunc("v", "", []string{"k"}, func(v *Values) { vec++; v.Set(1, "x") }); err != nil {
		t.Fatal(err)
	}
	r.OnCollect(func(context.Context) { hooks++ })
	var st link.Stats
	link.ReadStats(r, &st)
	a, b = 0, 0
	var names []string
	want := func(name string) bool { return name == "a" || name == "v" }
	link.CollectNamed(r, want, namesVisitor{&names}, new(link.Family), new(link.Series))
	if !slices.Equal(names, []string{"a", "v"}) || a != 1 || b != 0 || vec != 1 || hooks != 0 {
		t.Errorf("read %q, with %d, %d and %d updates of a, b and v and %d OnCollect calls, want a and v, 1, 0, 1 and 0", names, a, b, vec, hooks)
	}
	link.ReadStats(r, &st)
	if st.Scrapes != 0 {
		t.Errorf("CollectNamed counted %d scrapes, want 0", st.Scrapes)
	}
	scrape(r)
	if a != 2 || b != 1 || vec != 2 || hooks != 1 {
		t.Errorf("a scrape left %d, %d and %d updates of a, b and v and %d OnCollect calls, want 2, 1, 2 and 1", a, b, vec, hooks)
	}
}

// TestHiddenDropped checks that a hidden series a failed collector deleted
// stays out of a scrape that listed it before the deletion: the series
// keeps flagHidden, and its family checks it for good.
func TestHiddenDropped(t *testing.T) {
	r := NewRegistry()
	f := Must(r.register([]*desc{{name: "g", kind: kindGauge}}))[0]
	s, _ := f.getHidden(f.hashConst(nil), nil)
	r.scrapeSlot <- struct{}{}
	list := f.list()
	f.deleteOwn(s)
	<-r.scrapeSlot
	if len(list) != 1 || list[0] != s || !f.mayHide.Load() || !s.is(flagHidden) {
		t.Errorf("listed %d series, mayHide %v, hidden %v; want the series, still hidden, in a family that checks", len(list), f.mayHide.Load(), s.is(flagHidden))
	}
	if got := scrape(r); got != "" {
		t.Errorf("a scrape showed the deleted hidden series: %q", got)
	}
}

// TestCollectNamedSweep checks that link.CollectNamed sweeps the idle
// series of the families it reads only.
func TestCollectNamedSweep(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	a := Must(r.Scope().GaugeVec("a", "", []string{"k"}, WithIdleTimeout(time.Second)))
	b := Must(r.Scope().GaugeVec("b", "", []string{"k"}, WithIdleTimeout(time.Second)))
	a.With("x").Set(1)
	b.With("x").Set(1)
	scrape(r) // sees the updates, so the series are idle from now
	clock.Add(int64(10 * time.Second))
	link.CollectNamed(r, func(n string) bool { return n == "b" }, nopVisitor{}, new(link.Family), new(link.Series))
	if na, nb := a.v.fam.expired.Load(), b.v.fam.expired.Load(); na != 0 || nb != 1 {
		t.Errorf("CollectNamed of b expired %d series of a and %d of b, want 0 and 1", na, nb)
	}
}

// TestCollectorProgramSeries checks that a collector whose metric the
// program registered first shares its series without owning it: removing
// the collector leaves the program's series, which counts as live.
func TestCollectorProgramSeries(t *testing.T) {
	r := NewRegistry()
	g := Must(r.Scope().Gauge("g", ""))
	g.Set(5)
	remove, err := link.AddCollector(r.Scope(), "c", nil, gaugeCollector("g", func() float64 { return 7 }))
	if err != nil {
		t.Fatal(err)
	}
	f := r.families["g"]
	if got := scrape(r); got != "# TYPE g gauge\ng 7\n" || f.live.Load() != 1 {
		t.Errorf("with the collector: %q, %d live", got, f.live.Load())
	}
	remove()
	g.Set(5)
	if got := scrape(r); got != "# TYPE g gauge\ng 5\n" {
		t.Errorf("after the collector's removal: %q, want the program's series", got)
	}
}

// TestCollectorSeriesLive checks that the series a collector creates count
// as live, as the program's do, not as overflow series.
func TestCollectorSeriesLive(t *testing.T) {
	r := NewRegistry()
	if _, err := link.AddCollector(r.Scope(), "c", nil, gaugeCollector("g", func() float64 { return 1 })); err != nil {
		t.Fatal(err)
	}
	if f := r.families["g"]; f.live.Load() != 1 {
		t.Errorf("%d live series, want 1", f.live.Load())
	}
}

func TestCollectContext(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "")).Inc()
	if _, err := r.Scope().CounterFunc("f_total", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().GaugeFunc("g", "", func() float64 { return 1 }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	funcs := map[string]bool{}
	calls := 0
	r.OnCollect(func(context.Context) { calls++ })
	link.Collect(ctx, r, funcFlagVisitor{funcs}, new(link.Family), new(link.Series))
	if calls != 0 || len(funcs) != 0 {
		t.Fatalf("canceled collection ran %d hooks and visited %v", calls, funcs)
	}
	link.Collect(t.Context(), r, funcFlagVisitor{funcs}, new(link.Family), new(link.Series))
	if want := map[string]bool{"c_total": false, "f_total": true, "g": true}; !maps.Equal(funcs, want) {
		t.Errorf("read %v, want %v", funcs, want)
	}
}

// funcFlagVisitor records whether each family it visits is a func's.
type funcFlagVisitor struct{ funcs map[string]bool }

func (v funcFlagVisitor) Family(f *link.Family) { v.funcs[f.Name] = f.Func }
func (funcFlagVisitor) Series(*link.Series)     {}
