// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"context"
	"errors"
	"maps"
	"math"
	"runtime"
	rtmetrics "runtime/metrics"
	"slices"
	"strings"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/notchtest"
)

func scrape(r *notch.Registry) string {
	b := r.AppendText(nil)
	return string(b)
}

// samples are the values of the samples of a scrape, by name and labels
// as notchtest.Sample.String writes them, without the value.
type samples map[string]float64

// scrapeSamples scrapes r once and returns its samples.
func scrapeSamples(t *testing.T, r *notch.Registry) samples {
	t.Helper()
	list, err := notchtest.Samples(r)
	if err != nil {
		t.Fatal(err)
	}
	m := make(samples, len(list))
	for _, s := range list {
		str := s.String()
		m[str[:strings.LastIndexByte(str, ' ')]] = s.Value
	}
	return m
}

// value returns the value of the sample key, and fails the test if there's
// none.
func (m samples) value(t *testing.T, key string) float64 {
	t.Helper()
	v, ok := m[key]
	if !ok {
		t.Fatalf("no sample %s", key)
	}
	return v
}

// goDefaultGauges are RegisterGo's gauges of runtime metrics, by the
// runtime metric. RegisterGo registers those the runtime has.
var goDefaultGauges = map[string]string{
	"/gc/gogc:percent":          "go_gc_gogc_percent",
	"/gc/gomemlimit:bytes":      "go_gc_gomemlimit_bytes",
	"/sched/gomaxprocs:threads": "go_sched_gomaxprocs_threads",
}

// runtimeMetrics returns the descriptions of the runtime's metrics, by
// name.
func runtimeMetrics() map[string]rtmetrics.Description {
	m := make(map[string]rtmetrics.Description)
	for _, d := range rtmetrics.All() {
		m[d.Name] = d
	}
	return m
}

// scrapedFamily is the type and help of a family in a scrape.
type scrapedFamily struct{ typ, help string }

// scrapedFamilies returns the type and help of each family in out, a
// scrape in the text format, by name.
func scrapedFamilies(out string) map[string]scrapedFamily {
	families := make(map[string]scrapedFamily)
	for line := range strings.Lines(out) {
		rest, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "# ")
		if !ok {
			continue
		}
		key, rest, _ := strings.Cut(rest, " ")
		name, text, _ := strings.Cut(rest, " ")
		f := families[name]
		switch key {
		case "HELP":
			f.help = text
		case "TYPE":
			f.typ = text
		}
		families[name] = f
	}
	return families
}

// TestGoCollector checks that RegisterGo registers the Prometheus Go
// client's default metrics besides the runtime ones, with its names, types
// and help texts, but the two it leaves out and the help text that names
// one of them, and the gauges of the runtime metrics among goDefaultGauges
// that the runtime has, with their descriptions as help, each family with
// one sample.
func TestGoCollector(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	// Application metrics cannot share a collector's family.
	if _, err := r.Scope().Gauge("go_goroutines", "Number of goroutines that currently exist."); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("application gauge colliding with go collector: %v, want ErrConflict", err)
	}

	want := make(map[string]scrapedFamily)
	for _, m := range clientGolangGoMetrics {
		if !goLeftOut[m.name] {
			// The client's help of go_memstats_heap_alloc_bytes names a
			// metric left out.
			want[m.name] = scrapedFamily{m.typ, strings.Replace(m.help, ", same as go_memstats_alloc_bytes", "", 1)}
		}
	}
	rm := runtimeMetrics()
	for metric, name := range goDefaultGauges {
		if d, ok := rm[metric]; ok {
			want[name] = scrapedFamily{"gauge", d.Description}
		}
	}
	out := scrape(r)
	got := scrapedFamilies(out)
	for name, f := range got {
		if f != want[name] {
			t.Errorf("family %s: %+v, want %+v", name, f, want[name])
		}
	}
	for name, f := range want {
		if _, ok := got[name]; !ok {
			t.Errorf("no family %s, want %+v", name, f)
		}
	}
	s := scrapeSamples(t, r)
	if len(s) != len(want) {
		t.Errorf("%d samples in %d families:\n%s", len(s), len(want), out)
	}
	if w := "# TYPE go_info gauge\ngo_info{version=\"" + runtime.Version() + "\"} 1\n"; !strings.Contains(out, w) {
		t.Errorf("output lacks %q", w)
	}
	if _, ok := want["go_sched_gomaxprocs_threads"]; ok {
		if v := s.value(t, "go_sched_gomaxprocs_threads"); v != float64(runtime.GOMAXPROCS(0)) {
			t.Errorf("go_sched_gomaxprocs_threads = %v, want %d", v, runtime.GOMAXPROCS(0))
		}
	}
	if n := s.value(t, "go_goroutines"); n < 1 {
		t.Errorf("go_goroutines = %v", n)
	}
	if n := s.value(t, "go_threads"); n < 1 || n != math.Trunc(n) {
		t.Errorf("go_threads = %v", n)
	}

	// The counter go_memstats_alloc_bytes_total reserves the name of the
	// gauge, its family in OpenMetrics.
	if _, err := r.Scope().Gauge("go_memstats_alloc_bytes", "Number of bytes allocated in heap and currently in use."); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("registering go_memstats_alloc_bytes: %v, want ErrConflict", err)
	}
}

// familyVisitor records the families link.Collect reads, by name.
type familyVisitor struct {
	families map[string]link.Family
}

func (v *familyVisitor) Family(f *link.Family) {
	if v.families == nil {
		v.families = make(map[string]link.Family)
	}
	c := *f
	c.Bounds = slices.Clone(f.Bounds)
	v.families[f.Name] = c
}

func (v *familyVisitor) Series(*link.Series) {}

// TestGoRuntimeMetrics checks that RegisterGoRuntimeMetrics registers
// every runtime metric of the running release but the GODEBUG and
// deprecated ones and RegisterGo's, as a counter, gauge or histogram with
// its description as help, that each histogram's bounds are just below
// the runtime's bucket edges, and that the values follow the runtime.
func TestGoRuntimeMetrics(t *testing.T) {
	r := notch.NewRegistry()
	for _, register := range []func(*notch.Scope) error{
		func(s *notch.Scope) error { return RegisterGoRuntimeMetrics(s) },
		RegisterGo,
		func(s *notch.Scope) error { return RegisterGoRuntimeMetrics(s) },
	} {
		if err := register(r.Scope()); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var v familyVisitor
	link.Collect(context.Background(), r, &v, new(link.Family), new(link.Series))
	others := maps.Clone(v.families)
	for _, d := range rtmetrics.All() {
		hist := d.Kind == rtmetrics.KindFloat64Histogram
		name, ok := goMetricName(d.Name, d.Cumulative && !hist)
		if !ok || d.Kind == rtmetrics.KindBad {
			continue
		}
		f, found := v.families[name]
		delete(others, name)
		var kind link.Kind
		switch {
		case strings.HasPrefix(d.Name, "/godebug/"), strings.HasPrefix(d.Description, "Deprecated"):
			if found {
				t.Errorf("%s has %s", d.Name, name)
			}
			continue
		case hist:
			kind = link.Histogram
		case d.Cumulative && d.Kind == rtmetrics.KindUint64:
			kind = link.Counter
		case d.Cumulative:
			kind = link.FloatCounter
		default:
			kind = link.Gauge
		}
		if !found || f.Kind != kind || f.Help != d.Description {
			t.Errorf("%s: %s is %+v, want kind %v with help %q", d.Name, name, f, kind, d.Description)
			continue
		}
		if hist {
			checkGoBounds(t, name, f.Bounds, d.Name)
		}
	}
	// The other families are RegisterGo's.
	for _, m := range clientGolangGoMetrics {
		delete(others, m.name)
	}
	if len(others) > 0 {
		t.Errorf("families that aren't runtime metrics or RegisterGo's: %v", slices.Sorted(maps.Keys(others)))
	}

	has := func(names ...string) bool {
		for _, name := range names {
			if _, ok := v.families[name]; !ok {
				t.Logf("the runtime has no metric for %s", name)
				return false
			}
		}
		return true
	}
	s := scrapeSamples(t, r)
	const cyclesName = "go_gc_cycles_total_gc_cycles_total"
	var cycles float64
	if has(cyclesName) {
		if cycles = s.value(t, cyclesName); cycles < 1 {
			t.Errorf("%s = %v after a GC", cyclesName, cycles)
		}
	}
	// The allocation histogram counts every allocation, and its sum is the
	// exact allocated bytes.
	if has("go_gc_heap_allocs_by_size_bytes", "go_gc_heap_allocs_objects_total", "go_gc_heap_allocs_bytes_total") {
		if count, objects := s.value(t, "go_gc_heap_allocs_by_size_bytes_count"), s.value(t, "go_gc_heap_allocs_objects_total"); count != objects || count == 0 {
			t.Errorf("allocs-by-size count %v, allocated objects %v", count, objects)
		}
		if sum, total := s.value(t, "go_gc_heap_allocs_by_size_bytes_sum"), s.value(t, "go_gc_heap_allocs_bytes_total"); sum != total {
			t.Errorf("allocs-by-size sum %v, allocated bytes %v", sum, total)
		}
	}

	runtime.GC()
	if has(cyclesName) {
		if n := scrapeSamples(t, r).value(t, cyclesName); n <= cycles {
			t.Errorf("GC cycles went from %v to %v after a GC", cycles, n)
		}
	}
}

// checkGoBounds checks the bounds of name, the mirror of the runtime
// histogram metric: the runtime's bucket edges, read now, from its first
// positive finite upper edge, each at least twice the one before and at
// most maxGoBounds of them, each written as the largest float64 below the
// edge, which the runtime's bucket excludes.
func checkGoBounds(t *testing.T, name string, bounds []float64, metric string) {
	t.Helper()
	sample := []rtmetrics.Sample{{Name: metric}}
	rtmetrics.Read(sample)
	edges := sample[0].Value.Float64Histogram().Buckets
	if len(bounds) == 0 || len(bounds) > maxGoBounds {
		t.Errorf("%s: %d bounds", name, len(bounds))
		return
	}
	first := 1 + slices.IndexFunc(edges[1:], func(e float64) bool { return e > 0 && !math.IsInf(e, 1) })
	prev := 0.0
	for i, b := range bounds {
		edge := math.Nextafter(b, math.Inf(1))
		switch {
		case !slices.Contains(edges[1:], edge):
			t.Errorf("%s: bound %v isn't just below a bucket edge of %s", name, b, metric)
		case i == 0 && (first == 0 || edge != edges[first]):
			t.Errorf("%s: first bound %v, want just below the first positive finite upper edge of %v", name, b, edges)
		case i > 0 && edge < 2*prev:
			t.Errorf("%s: bound %v is below twice the edge %v", name, b, prev)
		}
		prev = edge
	}
}

// BenchmarkGoCollector scrapes RegisterGo's metrics in the text format,
// after enough garbage collections to fill the runtime's pause history, as
// in a long-running process.
func BenchmarkGoCollector(b *testing.B) {
	benchmarkGo(b, RegisterGo)
}

// BenchmarkGoRuntimeMetrics scrapes RegisterGo's and
// RegisterGoRuntimeMetrics' metrics, which BenchmarkGoCollector measured
// before RegisterGo's default became smaller.
func BenchmarkGoRuntimeMetrics(b *testing.B) {
	benchmarkGo(b,
		RegisterGo,
		func(s *notch.Scope) error { return RegisterGoRuntimeMetrics(s) },
	)
}

func TestGoSelectiveRuntimeMetrics(t *testing.T) {
	t.Run("SpecificMetrics", func(t *testing.T) {
		r := notch.NewRegistry()
		if err := RegisterDefaults(r.Scope()); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(scrape(r), "go_sched_latencies_seconds") {
			t.Fatal("RegisterDefaults should not register go_sched_latencies_seconds by default")
		}
		if err := RegisterGoRuntimeMetrics(r.Scope(), "/sched/latencies:seconds", "/gc/heap/live:bytes"); err != nil {
			t.Fatal(err)
		}
		fams := scrapedFamilies(scrape(r))
		if _, ok := fams["go_sched_latencies_seconds"]; !ok {
			t.Error("missing selected go_sched_latencies_seconds")
		}
		if _, ok := fams["go_gc_heap_live_bytes"]; !ok {
			t.Error("missing selected go_gc_heap_live_bytes")
		}
		if _, ok := fams["go_goroutines"]; !ok {
			t.Error("missing default go_goroutines")
		}
		if _, ok := fams["go_gc_heap_allocs_by_size_bytes"]; ok {
			t.Error("unselected histogram go_gc_heap_allocs_by_size_bytes was registered")
		}
		// Registering the same canonical name set (reordered / duplicated) is idempotent.
		if err := RegisterGoRuntimeMetrics(r.Scope(), "/gc/heap/live:bytes", "/sched/latencies:seconds", "/gc/heap/live:bytes"); err != nil {
			t.Fatal(err)
		}
		// Registering a different name set (or all metrics) in the same scope conflicts.
		if err := RegisterGoRuntimeMetrics(r.Scope()); !errors.Is(err, notch.ErrConflict) {
			t.Errorf("RegisterGoRuntimeMetrics(all) after subset = %v, want ErrConflict", err)
		}
		if err := RegisterGoRuntimeMetrics(r.Scope(), "/sched/latencies:seconds"); !errors.Is(err, notch.ErrConflict) {
			t.Errorf("RegisterGoRuntimeMetrics(different subset) = %v, want ErrConflict", err)
		}
		if out := scrape(r); strings.Count(out, "# TYPE go_sched_latencies_seconds histogram") != 1 {
			t.Fatalf("go_sched_latencies_seconds emitted %d times, want 1", strings.Count(out, "# TYPE go_sched_latencies_seconds histogram"))
		}
	})

	t.Run("ExactSumDependency", func(t *testing.T) {
		r := notch.NewRegistry()
		if err := RegisterGoRuntimeMetrics(r.Scope(), "/gc/heap/allocs-by-size:bytes"); err != nil {
			t.Fatal(err)
		}
		fams := scrapedFamilies(scrape(r))
		if len(fams) != 1 {
			t.Fatalf("got %d families (%v), want only go_gc_heap_allocs_by_size_bytes", len(fams), slices.Sorted(maps.Keys(fams)))
		}
		if _, ok := fams["go_gc_heap_allocs_by_size_bytes"]; !ok {
			t.Fatal("missing go_gc_heap_allocs_by_size_bytes")
		}
		// Exact sum dependency must still be populated even though only the histogram was selected.
		s := scrapeSamples(t, r)
		if sum := s.value(t, "go_gc_heap_allocs_by_size_bytes_sum"); sum <= 0 {
			t.Errorf("go_gc_heap_allocs_by_size_bytes_sum = %v, want > 0", sum)
		}
	})

	t.Run("InvalidNames", func(t *testing.T) {
		r := notch.NewRegistry()
		for _, bad := range []string{
			"",
			"sched/latencies:seconds",
			"/no-unit",
			"/:bytes",
			"/x:",
			"/sched/latenciez:seconds", // typo
			"/gc/gomemlimit:bytes",     // owned by RegisterGo
		} {
			if err := RegisterGoRuntimeMetrics(r.Scope(), bad); !errors.Is(err, notch.ErrInvalid) {
				t.Errorf("RegisterGoRuntimeMetrics(%q) = %v, want ErrInvalid", bad, err)
			}
			if err := RegisterGoRuntimeMetrics(notch.NewDiscard(), bad); !errors.Is(err, notch.ErrInvalid) {
				t.Errorf("RegisterGoRuntimeMetrics(discard, %q) = %v, want ErrInvalid", bad, err)
			}
		}
	})
}

func TestRegisterDefaults(t *testing.T) {
	if err := RegisterDefaults(nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("RegisterDefaults(nil) = %v, want ErrInvalid", err)
	}
	r := notch.NewRegistry()
	if err := RegisterDefaults(r.Scope()); err != nil {
		t.Fatalf("RegisterDefaults: %v", err)
	}
	fams := scrapedFamilies(scrape(r))
	for _, want := range []string{"go_goroutines", "go_build_info", "notch_scrapes_total"} {
		if _, ok := fams[want]; !ok {
			t.Errorf("RegisterDefaults missing %s", want)
		}
	}
}

func benchmarkGo(b *testing.B, registers ...func(*notch.Scope) error) {
	for range 256 {
		runtime.GC()
	}
	r := notch.NewRegistry()
	for _, register := range registers {
		if err := register(r.Scope()); err != nil {
			b.Fatal(err)
		}
	}
	var n seriesCounter
	link.Collect(context.Background(), r, &n, new(link.Family), new(link.Series))
	buf := r.AppendText(nil)
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
	b.ReportMetric(float64(n.series), "series")
	b.ReportMetric(float64(len(buf)), "bytes")
}

// seriesCounter counts the series link.Collect reads.
type seriesCounter struct {
	series int
}

func (c *seriesCounter) Family(*link.Family) {}

func (c *seriesCounter) Series(*link.Series) { c.series++ }

// TestGoMetricName checks names no runtime metric has, so
// TestGoMetricNameClientGolang doesn't reach them: a unit with a slash,
// characters the client doesn't replace, and no path or unit.
func TestGoMetricName(t *testing.T) {
	for _, tt := range []struct {
		in         string
		cumulative bool
		want       string
	}{
		{"/net/rate:bytes/second", true, "go_net_rate_bytes_per_second_total"},
		{"/odd.name/x:a*b", false, "go_odd_name_x_a_b"},
		{"/no-unit", false, ""},
		{"/:bytes", false, ""},
		{"/x:", false, ""},
	} {
		got, ok := goMetricName(tt.in, tt.cumulative)
		if got != tt.want || ok != (tt.want != "") {
			t.Errorf("goMetricName(%q, %v) = %q, %v, want %q", tt.in, tt.cumulative, got, ok, tt.want)
		}
	}
}

func TestGoBounds(t *testing.T) {
	inf := math.Inf(1)
	for _, tt := range []struct {
		name  string
		edges []float64
		want  []float64
	}{
		{"few", []float64{math.Inf(-1), 0, 1, 2, 4, inf}, []float64{1, 2, 4}},
		{"empty", []float64{math.Inf(-1), inf}, nil},
		{"factor 2", []float64{1, 1.5, 2, 3, 4, 6, 8, inf}, []float64{1.5, 3, 6}},
		{"no edges", nil, nil},
	} {
		if got := goBounds(tt.edges); !slices.Equal(got, tt.want) {
			t.Errorf("%s: goBounds(%v) = %v, want %v", tt.name, tt.edges, got, tt.want)
		}
	}

	var edges []float64
	for i := range 200 {
		edges = append(edges, math.Pow(2, float64(i)/4))
	}
	got := goBounds(edges)
	if len(got) != maxGoBounds || got[0] != edges[1] {
		t.Errorf("goBounds of %d edges gave %d bounds from %v", len(edges), len(got), got[0])
	}
	for i, b := range got {
		if !slices.Contains(edges, b) {
			t.Errorf("bound %v isn't an edge", b)
		}
		if i > 0 && (b < got[i-1]*2 || b > got[i-1]*2.5) {
			t.Errorf("bound %v isn't the first edge at least 2 times %v", b, got[i-1])
		}
	}
}

func TestGoHistogram(t *testing.T) {
	r := notch.NewRegistry()
	var p plan
	inf := math.Inf(1)
	rh := &rtmetrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), 0, 1, 1.5, 2, 3, 4, inf},
		Counts:  []uint64{0, 1, 2, 3, 4, 5, 6},
	}
	g := newGoHistogram(&p, "h", "A runtime histogram.", rh)
	if g == nil {
		t.Fatal("no histogram")
	}
	_, err := link.AddCollector(r.Scope(), "h", nil, func(register link.Registrar) (func(), error) {
		return func() {}, p.register(register)
	})
	if err != nil {
		t.Fatal(err)
	}
	g.update(rh, nil)
	// Bounds just below 1, 2 and 4: [0,1) in 1; [1,1.5) and [1.5,2) in 2;
	// [2,3) and [3,4) in 4; [4,+Inf) in +Inf. The sum takes the midpoints,
	// and 4 for [4,+Inf): 0.5 + 2*1.25 + 3*1.75 + 4*2.5 + 5*3.5 + 6*4.
	out := scrape(r)
	want := "# HELP h A runtime histogram.\n# TYPE h histogram\n" +
		"h_bucket{le=\"0.9999999999999999\"} 1\nh_bucket{le=\"1.9999999999999998\"} 6\nh_bucket{le=\"3.9999999999999996\"} 15\nh_bucket{le=\"+Inf\"} 21\n" +
		"h_sum 59.75\nh_count 21\n"
	if out != want {
		t.Errorf("got:\n%s\nwant:\n%s", out, want)
	}

	// A bucket layout the histogram wasn't made for is ignored.
	g.update(&rtmetrics.Float64Histogram{Buckets: []float64{0, 1}, Counts: []uint64{9}}, nil)
	if out2 := scrape(r); out2 != want {
		t.Errorf("after a mismatched update:\n%s", out2)
	}
}
