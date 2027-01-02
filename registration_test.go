// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func TestIdempotent(t *testing.T) {
	r := NewRegistry()
	a := Must(r.Scope().Counter("c_total", "help", WithStripes(2)))
	b := Must(r.Scope().Counter("c_total", "help", WithStripes(2)))
	if a != b {
		t.Error("registering a counter twice returned different counters")
	}
	v1 := Must(r.Scope().HistogramVec("h", "", []string{"k"}, []float64{1, 2}))
	v2 := Must(r.Scope().HistogramVec("h", "", []string{"k"}, []float64{1, 2, math.Inf(1)}, WithMaxSeries(2000)))
	if v1.With("x") != v2.With("x") {
		t.Error("registering a histogram vec twice returned different series")
	}
	s1 := Must(r.Scope().Sub("app").Tagged(Labels{"b": "2", "a": "1"}).Gauge("g", ""))
	s2 := Must(r.Scope().Tagged(Labels{"a": "1"}).Sub("app").Tagged(Labels{"b": "2"}).Gauge("g", ""))
	if s1 != s2 {
		t.Error("equivalent scopes returned different gauges")
	}
}

func TestOptionConflictMessages(t *testing.T) {
	s := NewRegistry().Scope()
	Must(s.CounterVec("c_total", "", []string{"a"}))
	Must(s.Histogram("h", "", []float64{1}))
	Must(s.Histogram("hn", "", nil, WithNativeBuckets()))
	Must(s.Gauge("g_bytes", "", WithUnit("bytes")))
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errOf(s.CounterVec("c_total", "", []string{"a"}, WithMaxSeries(5))), "max series 2000, not 5"},
		{errOf(s.CounterVec("c_total", "", []string{"a"}, WithMaxSeries(0))), "max series 2000, not 0"},
		{errOf(s.CounterVec("c_total", "", []string{"a"}, WithIdleTimeout(time.Minute))), "idle timeout 0s, not 1m0s"},
		{errOf(s.Histogram("h", "", []float64{1}, WithExemplars())), "exemplars off, not on"},
		{errOf(s.Histogram("h", "", []float64{1}, WithNativeBuckets())), "native buckets off, not on"},
		{errOf(s.Histogram("hn", "", []float64{})), "native buckets on, not off"},
		{errOf(s.Histogram("hn", "", nil, WithNativeBucketFactor(2))), "native bucket schema 3, not 0"},
		{errOf(s.Histogram("hn", "", nil, WithNativeMaxBuckets(100))), "native max buckets 160, not 100"},
		{errOf(s.Gauge("g_bytes", "")), `unit "bytes", not ""`},
	} {
		if !errors.Is(tc.err, ErrConflict) || !strings.HasSuffix(tc.err.Error(), " registered with "+tc.want) {
			t.Errorf("got %v, want ErrConflict ending in %q", tc.err, "registered with "+tc.want)
		}
	}
}

func TestRegisterBatch(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Sub("x")
	Must(r.Scope().Gauge("x_taken", ""))

	batches := 0
	register := func(ms []link.Metric) ([]any, error) {
		var handles []any
		batches++
		_, err := link.AddCollector(s, fmt.Sprint("batch", batches), nil, func(register link.Registrar) (func(), error) {
			var err error
			handles, err = register(ms)
			return func() {}, err
		})
		return handles, err
	}
	for _, tc := range []struct {
		name string
		ms   []link.Metric
		err  error
	}{
		{"taken name", []link.Metric{{Kind: link.Counter, Name: "a_total"}, {Kind: link.Counter, Name: "taken_total"}}, ErrConflict},
		{"other help", []link.Metric{{Kind: link.Counter, Name: "a_total"}, {Kind: link.Gauge, Name: "taken", Help: "Other."}}, ErrConflict},
		{"names in the batch", []link.Metric{{Kind: link.Gauge, Name: "b"}, {Kind: link.Counter, Name: "b_total"}}, ErrConflict},
		{"different twice", []link.Metric{{Kind: link.Gauge, Name: "c", Help: "1"}, {Kind: link.Gauge, Name: "c", Help: "2"}}, ErrConflict},
		{"invalid name", []link.Metric{{Kind: link.Gauge, Name: "d"}, {Kind: link.Counter, Name: "bad"}}, ErrInvalid},
		{"invalid kind", []link.Metric{{Kind: link.Gauge, Name: "e"}, {Kind: 99, Name: "k"}}, ErrInvalid},
	} {
		if _, err := register(tc.ms); !errors.Is(err, tc.err) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.err)
		}
	}
	if got, want := scrape(r), "# TYPE x_taken gauge\nx_taken 0\n"; got != want {
		t.Fatalf("failed batches registered metrics: got %q, want %q", got, want)
	}

	handles, err := register([]link.Metric{
		{Kind: link.Counter, Name: "a_total", Help: "A."},
		{Kind: link.FloatCounter, Name: "f_total"},
		{Kind: link.Gauge, Name: "g"},
		{Kind: link.Gauge, Name: "g"},
		{Kind: link.Gauge, Name: "info", Labels: map[string]string{"v": "1"}},
		{Kind: link.Histogram, Name: "h", Bounds: []float64{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c, fc, g, info, h := handles[0].(*Counter), handles[1].(*FloatCounter), handles[2].(*Gauge), handles[4].(*Gauge), handles[5].(*Histogram)
	if handles[3] != handles[2] {
		t.Error("the same metric twice in a batch gave different series")
	}
	if _, err := s.Counter("a_total", "A."); !errors.Is(err, ErrConflict) {
		t.Errorf("application Counter sharing collector family: %v, want ErrConflict", err)
	}
	link.SetCounter(c, 7)
	link.SetFloatCounter(fc, 0.5)
	g.Set(2)
	info.Set(1)
	link.LoadHistogram(h, []uint64{1, 2}, 4.5)
	want := `# HELP x_a_total A.
# TYPE x_a_total counter
x_a_total 7
# TYPE x_f_total counter
x_f_total 0.5
# TYPE x_g gauge
x_g 2
# TYPE x_h histogram
x_h_bucket{le="1"} 1
x_h_bucket{le="+Inf"} 3
x_h_sum 4.5
x_h_count 3
# TYPE x_info gauge
x_info{v="1"} 1
# TYPE x_taken gauge
x_taken 0
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	if again, err := register([]link.Metric{{Kind: link.Counter, Name: "a_total", Help: "A."}}); err != nil || again[0] != c {
		t.Errorf("registering a batch again: %v, %v", again, err)
	}
	builds := 0
	build := func(link.Registrar) (func(), error) {
		builds++
		return func() {}, nil
	}
	for _, sc := range []*Scope{s, s, r.Scope(), s.Tagged(Labels{"a": "b"}), r.Scope().Sub("x")} {
		if _, err := link.AddCollector(sc, "k", nil, build); err != nil {
			t.Fatal(err)
		}
	}
	if builds != 3 {
		t.Errorf("%d collectors built, want one per scope, 3", builds)
	}
}

func TestRegisterAll(t *testing.T) {
	r := NewRegistry()
	s := r.Scope().Sub("x")
	specs := []link.Spec{
		{Kind: link.Histogram, Name: "h_seconds", Help: "H.", LabelNames: []string{"a"}, Bounds: []float64{1}, Options: []any{WithUnit("seconds"), WithMaxSeries(3)}},
		{Kind: link.IntGauge, Name: "g", Help: "G."},
		{Kind: link.IntGauge, Name: "gv", Help: "G.", LabelNames: []string{"a"}},
	}
	handles, err := link.Register(s, specs)
	if err != nil {
		t.Fatal(err)
	}
	h, g, gv := handles[0].(*HistogramVec), handles[1].(*IntGauge), handles[2].(*IntGaugeVec)
	if Must(s.IntGauge("g", "G.")) != g {
		t.Error("the batch's int gauge isn't the scope's")
	}
	h.With("1").Observe(0.5)
	g.Set(2)
	gv.With("b").Inc()
	want := `# HELP x_g G.
# TYPE x_g gauge
x_g 2
# HELP x_gv G.
# TYPE x_gv gauge
x_gv{a="b"} 1
# HELP x_h_seconds H.
# TYPE x_h_seconds histogram
x_h_seconds_bucket{a="1",le="1"} 1
x_h_seconds_bucket{a="1",le="+Inf"} 1
x_h_seconds_sum{a="1"} 0.5
x_h_seconds_count{a="1"} 1
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	if _, err = link.Register(s, []link.Spec{
		{Kind: link.Counter, Name: "new_total", Help: "N."},
		{Kind: link.Gauge, Name: "g", Help: "G."},
	}); !errors.Is(err, ErrConflict) {
		t.Errorf("a batch with a conflict: %v, want ErrConflict", err)
	}
	if _, err = s.Gauge("new_total", "N."); err != nil {
		t.Errorf("a conflicting batch registered its other metrics: %v", err)
	}
	if _, err = link.Register(s, []link.Spec{{Kind: link.Kind(0), Name: "k"}}); !errors.Is(err, ErrInvalid) {
		t.Errorf("an unknown kind: %v, want ErrInvalid", err)
	}

	d, err := link.Register(NewDiscard(), specs)
	if err != nil {
		t.Fatal(err)
	}
	d[0].(*HistogramVec).With("1").Observe(1)
	d[0].(*HistogramVec).With("2").Observe(1)
	if n := d[0].(*HistogramVec).With("3").Count(); n != 0 {
		t.Errorf("a discard scope's Vec counted %d, want 0", n)
	}
}

// TestRegisterAllHandles checks that link.Register returns, for a spec of
// each kind without label names, the handle its constructor returns.
func TestRegisterAllHandles(t *testing.T) {
	s := NewRegistry().Scope().Tagged(Labels{"k": "v"})
	handles, err := link.Register(s, []link.Spec{
		{Kind: link.Counter, Name: "c_total"},
		{Kind: link.FloatCounter, Name: "f_total"},
		{Kind: link.Gauge, Name: "g"},
		{Kind: link.IntGauge, Name: "ig"},
		{Kind: link.Histogram, Name: "h", Bounds: []float64{1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []any{
		Must(s.Counter("c_total", "")),
		Must(s.FloatCounter("f_total", "")),
		Must(s.Gauge("g", "")),
		Must(s.IntGauge("ig", "")),
		Must(s.Histogram("h", "", []float64{1})),
	} {
		if handles[i] != want {
			t.Errorf("handle %d is %T %p, want the constructor's %T %p", i, handles[i], handles[i], want, want)
		}
	}
}

func TestNilScope(t *testing.T) {
	if _, err := link.Register((*Scope)(nil), nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("Register on a nil scope: %v, want ErrInvalid", err)
	}
	build := func(link.Registrar) (func(), error) { return nil, nil }
	if _, err := link.AddCollector((*Scope)(nil), "c", nil, build); !errors.Is(err, ErrInvalid) {
		t.Errorf("AddCollector on a nil scope: %v, want ErrInvalid", err)
	}

	one := func(context.Context) float64 { return 1 }
	set := func(context.Context, *Values) {}
	for _, s := range []*Scope{nil, {}} {
		for _, tc := range []struct {
			name string
			ctor func() (any, error)
		}{
			{"Counter", func() (any, error) { return s.Counter("c_total", "") }},
			{"CounterVec", func() (any, error) { return s.CounterVec("c_total", "", []string{"k"}) }},
			{"FloatCounter", func() (any, error) { return s.FloatCounter("c_total", "") }},
			{"FloatCounterVec", func() (any, error) { return s.FloatCounterVec("c_total", "", []string{"k"}) }},
			{"Gauge", func() (any, error) { return s.Gauge("g", "") }},
			{"GaugeVec", func() (any, error) { return s.GaugeVec("g", "", []string{"k"}) }},
			{"IntGauge", func() (any, error) { return s.IntGauge("g", "") }},
			{"IntGaugeVec", func() (any, error) { return s.IntGaugeVec("g", "", []string{"k"}) }},
			{"Histogram", func() (any, error) { return s.Histogram("h", "", nil) }},
			{"HistogramVec", func() (any, error) { return s.HistogramVec("h", "", []string{"k"}, nil) }},
			{"CounterFunc", func() (any, error) { return s.CounterFunc("c_total", "", one) }},
			{"GaugeFunc", func() (any, error) { return s.GaugeFunc("g", "", one) }},
			{"CounterVecFunc", func() (any, error) { return s.CounterVecFunc("c_total", "", []string{"k"}, set) }},
			{"GaugeVecFunc", func() (any, error) { return s.GaugeVecFunc("g", "", []string{"k"}, set) }},
			{"nil func", func() (any, error) { return s.GaugeFunc("g", "", nil) }},
		} {
			h, err := tc.ctor()
			if !errors.Is(err, ErrInvalid) || err.Error() != "notch: invalid: nil or zero scope" {
				t.Errorf("%s on a scope %v: %v, want ErrInvalid for the nil or zero scope", tc.name, s, err)
			}
			if v := reflect.ValueOf(h); v.IsValid() && !v.IsNil() {
				t.Errorf("%s on a scope %v returned %v", tc.name, s, h)
			}
		}
		if s.Sub("a") != s || s.Tagged(Labels{"a": "1"}) != s {
			t.Errorf("Sub or Tagged on a scope %v returned another scope", s)
		}
		s.OnCollect(func(context.Context) {})()
		if _, err := link.Register(s, nil); !errors.Is(err, ErrInvalid) {
			t.Errorf("Register on a scope %v: %v, want ErrInvalid", s, err)
		}
		if reg := link.RegistryOf(s); reg != nil {
			t.Errorf("RegistryOf a scope %v = %v, want nil", s, reg)
		}
	}
}

// TestZeroRegistry checks that the zero Registry panics, rather than hangs
// or returns a nil scope.
func TestZeroRegistry(t *testing.T) {
	t.Parallel()
	var r Registry
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"Scope", func() { r.Scope() }},
		{"AppendText", func() { r.AppendText(nil) }},
		{"WriteTo", func() { _, _ = r.WriteTo(io.Discard) }},
		{"Handler", func() { r.Handler() }},
	} {
		if v := mustPanic(t, tc.name, tc.fn); v != "notch: a Registry must be created with NewRegistry" {
			t.Errorf("%s panicked with %v", tc.name, v)
		}
	}
}

// TestEmptyBounds checks that nil and empty bounds are the same: a
// histogram with only the +Inf bucket, or native buckets only with
// WithNativeBuckets.
func TestEmptyBounds(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", nil))
	if got := Must(r.Scope().Histogram("h", "", []float64{})); got != h {
		t.Error("nil and empty bounds registered different histograms")
	}
	if got := Must(r.Scope().Histogram("h", "", []float64{math.Inf(1)})); got != h {
		t.Error("nil bounds and +Inf registered different histograms")
	}
	h.Observe(2)
	v := Must(r.Scope().HistogramVec("hv", "", []string{"k"}, []float64{}))
	v.With("a").Observe(3)
	n := Must(r.Scope().Histogram("n", "", []float64{}, WithNativeBuckets()))
	n.Observe(1)
	if got := Must(r.Scope().Histogram("n", "", nil, WithNativeBuckets())); got != n {
		t.Error("nil and empty bounds with native buckets registered different histograms")
	}
	want := `# TYPE h histogram
h_bucket{le="+Inf"} 1
h_sum 2
h_count 1
# TYPE hv histogram
hv_bucket{k="a",le="+Inf"} 1
hv_sum{k="a"} 3
hv_count{k="a"} 1
# TYPE n histogram
n_bucket{le="+Inf"} 1
n_sum 1
n_count 1
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if ls := nativeOf(n); ls.Positive == nil && ls.ZeroCount == 0 {
		t.Error("the histogram with empty bounds and native buckets has no native buckets")
	}
}

// TestLabelOrderConflict checks that the error for the same label names in
// another order, or split another way between constant and variable
// labels, says how label names are ordered.
func TestLabelOrderConflict(t *testing.T) {
	t.Parallel()
	s := NewRegistry().Scope()
	Must(s.Tagged(Labels{"b": "1"}).CounterVec("c_total", "", []string{"a"}))
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"same order", errOf(s.CounterVec("c_total", "", []string{"b", "a"}))},
		{"constant", errOf(s.Tagged(Labels{"a": "1", "b": "1"}).Counter("c_total", ""))},
		{"split", errOf(s.Tagged(Labels{"a": "1"}).CounterVec("c_total", "", []string{"b"}))},
		{"var order", errOf(s.CounterVec("c_total", "", []string{"a", "b"}))},
	} {
		if !errors.Is(tc.err, ErrConflict) || !strings.Contains(tc.err.Error(), "constant labels come first, sorted, then the variable ones") {
			t.Errorf("%s: %v, want an ErrConflict that explains the order", tc.name, tc.err)
		}
	}
	if err := errOf(s.CounterVec("c_total", "", []string{"x", "y"})); !errors.Is(err, ErrConflict) || strings.Contains(err.Error(), "come first") {
		t.Errorf("other label names: %v, want an ErrConflict without the explanation", err)
	}
}

func TestMust(t *testing.T) {
	v := mustPanic(t, "Must with an error", func() { Must(NewRegistry().Scope().Gauge("bad name", "")) })
	if err, _ := v.(error); v != nil && !errors.Is(err, ErrInvalid) {
		t.Errorf("Must panicked with %v, want ErrInvalid", v)
	}
}

func TestBuckets(t *testing.T) {
	t.Parallel()
	// The bounds are exactly the literals, not off by the error of
	// repeated addition or multiplication.
	for _, tc := range []struct {
		name      string
		got, want []float64
	}{
		{"linear", LinearBuckets(1, 2, 3), []float64{1, 3, 5}},
		{"exponential 2", ExponentialBuckets(1, 2, 4), []float64{1, 2, 4, 8}},
		{"range decades", ExponentialBucketsRange(1, 1000, 4), []float64{1, 10, 100, 1000}},
		{"duration", DurationBuckets(5e6, 1e9), []float64{0.005, 1}},
		{"linear decimal", LinearBuckets(0.1, 0.1, 10), []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1}},
		{"linear offset", LinearBuckets(0.05, 0.05, 4), []float64{0.05, 0.1, 0.15, 0.2}},
		{"exponential", ExponentialBuckets(0.001, 10, 5), []float64{0.001, 0.01, 0.1, 1, 10}},
		{"exponential 1.1", ExponentialBuckets(1, 1.1, 4), []float64{1, 1.1, 1.21, 1.331}},
		{"range", ExponentialBucketsRange(0.001, 10, 5), []float64{0.001, 0.01, 0.1, 1, 10}},
		{"range thirds", ExponentialBucketsRange(1, 8, 4), []float64{1, 2, 4, 8}},
		{"linear one", LinearBuckets(5, 1, 1), []float64{5}},
		{"exponential one", ExponentialBuckets(2, 3, 1), []float64{2}},
		{"range two", ExponentialBucketsRange(1, 10, 2), []float64{1, 10}},
		{"range extreme", ExponentialBucketsRange(1e-300, 1e300, 3), []float64{1e-300, 1, 1e300}},
	} {
		if !slices.Equal(tc.got, tc.want) {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
	// ObserveDuration uses the same conversion as DurationBuckets, so a
	// duration equal to its bound lands in that bucket even where
	// time.Duration.Seconds rounds up (such as 1128ms).
	{
		reg := NewRegistry()
		h := Must(reg.Scope().Histogram("d", "", DurationBuckets(1128*time.Millisecond)))
		h.ObserveDuration(1128 * time.Millisecond)
		if got := seriesOf(h).bucketCount(0); got != 1 {
			t.Errorf("ObserveDuration(1128ms) in le=1.128 bucket: got %d, want 1", got)
		}
	}
	// Rounding never merges bounds (FuzzBuckets' seeds check more cases).
	if b := ExponentialBuckets(1, 1+1e-14, 3); !(b[1] > b[0]) || !(b[2] > b[1]) {
		t.Errorf("ExponentialBuckets(1, 1+1e-14, 3) = %v, want increasing bounds", b)
	}
	// A duration's bound is the decimal value of its seconds: 1118ms is
	// 1.118, which Duration.Seconds misses.
	for ms := int64(1); ms <= 100_000; ms++ {
		want, _ := strconv.ParseFloat(strconv.FormatInt(ms, 10)+"e-3", 64)
		if got := DurationBuckets(time.Duration(ms) * time.Millisecond)[0]; got != want {
			t.Fatalf("DurationBuckets(%dms) = %v, want %v", ms, got, want)
		}
	}
	d := DefaultBuckets()
	d[0] = 42
	if DefaultBuckets()[0] != 0.005 {
		t.Error("DefaultBuckets shares its slice")
	}
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"linear count", func() { LinearBuckets(0, 1, 0) }},
		{"linear width", func() { LinearBuckets(0, 0, 1) }},
		{"exponential start", func() { ExponentialBuckets(0, 2, 1) }},
		{"exponential factor", func() { ExponentialBuckets(1, 1, 1) }},
		{"range count", func() { ExponentialBucketsRange(1, 2, 1) }},
		{"range order", func() { ExponentialBucketsRange(2, 1, 2) }},
		{"range zero", func() { ExponentialBucketsRange(0, 1, 3) }},
	} {
		mustPanic(t, tc.name, tc.fn)
	}
}

// TestNameCharacters checks the first and last characters of each range
// classic names allow, in metric names, label names and units, and that
// they're written as they are with UTF-8 names.
func TestNameCharacters(t *testing.T) {
	for _, name := range []string{"A", "Z", "a", "z", "_", ":", "aA0Zz9_:"} {
		if !validMetricName(name) {
			t.Errorf("metric name %q is invalid", name)
		}
	}
	for _, name := range []string{"A", "Z", "a", "z", "_", "aA0Zz9_"} {
		if !validLabelName(name) {
			t.Errorf("label name %q is invalid", name)
		}
	}
	for _, name := range []string{"0", "9", "a-", "a:b"} {
		if validLabelName(name) {
			t.Errorf("label name %q is valid", name)
		}
	}
	for _, unit := range []string{"az", "AZ", "z09", "Z9:"} {
		if err := checkUnit("x_"+unit, unit, kindGauge); err != nil {
			t.Errorf("unit %q: %v", unit, err)
		}
	}
	for _, name := range []string{"AZ.az", "Z.09", "a:b.c"} {
		want := strings.ReplaceAll(name, ".", "_")
		if got := escapeName(name, escapeUnderscores, false); got != want {
			t.Errorf("escapeName(%q) = %q, want %q", name, got, want)
		}
	}
	// A no-break space isn't a control character.
	if !validUTF8Name("a\u00a0b") || validUTF8Name("a\u009fb") {
		t.Error("U+00A0 isn't valid in a UTF-8 name, or U+009F is")
	}
	r := NewRegistry(WithUTF8Names())
	// A colon is classic in metric names but not in label names, so a.b:c
	// keeps it when escaped, and a:b and a_b collide as label names.
	Must(r.Scope().Gauge("a.b:c", "")).Set(1)
	if got := string(r.AppendText(nil)); !strings.Contains(got, "a_b:c 1") {
		t.Errorf("a.b:c escaped with underscores:\n%s", got)
	}
	for _, names := range [][]string{{"a:b", "a_b"}, {"a_b", "a:b"}, {":_x"}} {
		if _, err := r.Scope().GaugeVec("g", "", names); !errors.Is(err, ErrInvalid) {
			t.Errorf("label names %q: %v, want ErrInvalid", names, err)
		}
	}
	// a.b:c escapes to a_b:c with underscores, which it reserves.
	if _, err := r.Scope().Gauge("a_b:c", ""); !errors.Is(err, ErrConflict) {
		t.Errorf("a_b:c next to a.b:c: %v, want ErrConflict", err)
	}
	// A label name with a colon is escaped, since a colon isn't classic in
	// label names.
	Must(r.Scope().GaugeVec("h", "", []string{"x:y"})).With("1").Set(1)
	if got := string(r.AppendText(nil)); !strings.Contains(got, `h{x_y="1"} 1`) {
		t.Errorf("label name x:y escaped with underscores:\n%s", got)
	}
}

// TestRegistrationConflicts checks conflict detection across NewRegistry
// and NewDiscard, with UTF-8 names and without. Each case runs the same
// registrations on a fresh scope of both: all but the last must succeed,
// and the last must return the same error from both.
func TestRegistrationConflicts(t *testing.T) {
	t.Parallel()
	type step = func(s *Scope, last *func()) error
	one := func(context.Context) float64 { return 1 }
	counter := func(name, help string, opts ...Option) step {
		return func(s *Scope, _ *func()) error { _, err := s.Counter(name, help, opts...); return err }
	}
	floatCounter := func(name string) step {
		return func(s *Scope, _ *func()) error { _, err := s.FloatCounter(name, ""); return err }
	}
	gauge := func(name string, opts ...Option) step {
		return func(s *Scope, _ *func()) error { _, err := s.Gauge(name, "", opts...); return err }
	}
	intGauge := func(name string) step {
		return func(s *Scope, _ *func()) error { _, err := s.IntGauge(name, ""); return err }
	}
	counterVec := func(name string, labelNames ...string) step {
		return func(s *Scope, _ *func()) error { _, err := s.CounterVec(name, "", labelNames); return err }
	}
	histogram := func(name string, bounds ...float64) step {
		return func(s *Scope, _ *func()) error {
			_, err := s.Histogram(name, "", append([]float64{}, bounds...))
			return err
		}
	}
	registered := func(last *func(), unregister func(), err error) error {
		if err == nil {
			*last = unregister
		}
		return err
	}
	counterFunc := func(name string) step {
		return func(s *Scope, last *func()) error {
			u, err := s.CounterFunc(name, "", one)
			return registered(last, u, err)
		}
	}
	gaugeFunc := func(name string) step {
		return func(s *Scope, last *func()) error {
			u, err := s.GaugeFunc(name, "", one)
			return registered(last, u, err)
		}
	}
	gaugeVecFunc := func(name string) step {
		return func(s *Scope, last *func()) error {
			u, err := s.GaugeVecFunc(name, "", []string{"k"}, func(context.Context, *Values) {})
			return registered(last, u, err)
		}
	}
	unregister := func(_ *Scope, last *func()) error {
		(*last)()
		return nil
	}
	sub := func(name string, st step) step {
		return func(s *Scope, last *func()) error { return st(s.Sub(name), last) }
	}
	tagged := func(labels Labels, st step) step {
		return func(s *Scope, last *func()) error { return st(s.Tagged(labels), last) }
	}
	a1, a2, b1 := Labels{"a": "1"}, Labels{"a": "2"}, Labels{"b": "1"}

	for _, tc := range []struct {
		name  string
		steps []step
		want  error
		utf8  bool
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
				t.Parallel()
				var errs [2]error
				for i, s := range []*Scope{NewDiscard(opts...), NewRegistry(opts...).Scope()} {
					var lastUnreg func()
					end := len(tc.steps) - 1
					for j, st := range tc.steps[:end] {
						if err := st(s, &lastUnreg); err != nil {
							t.Fatalf("step %d: %v", j, err)
						}
					}
					errs[i] = tc.steps[end](s, &lastUnreg)
				}
				got, want := errs[0], errs[1]
				if !errors.Is(got, tc.want) || !errors.Is(want, tc.want) || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("NewDiscard's scope returned %v, a registry %v, want %v from both", got, want, tc.want)
				}
			})
		}
	}
}

// TestRegistrationValidation checks that NewRegistry and NewDiscard reject
// the same invalid registrations with identical ErrInvalid errors, and
// accept UTF-8 names only with WithUTF8Names.
func TestRegistrationValidation(t *testing.T) {
	t.Parallel()
	one := func(context.Context) float64 { return 1 }
	for _, tc := range []struct {
		name        string
		classicOnly bool
		register    func(s *Scope) error
	}{
		{"metric name", false, func(s *Scope) error { _, err := s.Gauge("a\x00b", ""); return err }},
		{"digit first", true, func(s *Scope) error { _, err := s.Gauge("1x", ""); return err }},
		{"prefix", false, func(s *Scope) error { _, err := s.Sub("a\x7f").Gauge("g", ""); return err }},
		{"classic prefix", true, func(s *Scope) error { _, err := s.Sub("a-b").Gauge("g", ""); return err }},
		{"counter suffix", false, func(s *Scope) error { _, err := s.Counter("requests", ""); return err }},
		{"counter without name", false, func(s *Scope) error { _, err := s.FloatCounter("_total", ""); return err }},
		{"func suffix", false, func(s *Scope) error { return errOf(s.CounterFunc("ticks", "", one)) }},
		{"bounds", false, func(s *Scope) error { _, err := s.Histogram("h", "", []float64{2, 1}); return err }},
		{"equal bounds", false, func(s *Scope) error { _, err := s.Histogram("h", "", []float64{1, 1}); return err }},
		{"-Inf bound", false, func(s *Scope) error { _, err := s.Histogram("h", "", []float64{math.Inf(-1), 1}); return err }},
		{"NaN bound", false, func(s *Scope) error {
			_, err := s.HistogramVec("h", "", []string{"k"}, []float64{math.NaN()})
			return err
		}},
		{"le constant", false, func(s *Scope) error {
			_, err := s.Tagged(Labels{"le": "1"}).Histogram("h", "", []float64{})
			return err
		}},
		{"reserved label", false, func(s *Scope) error { _, err := s.GaugeVec("g", "", []string{"__k"}); return err }},
		{"le", false, func(s *Scope) error { _, err := s.HistogramVec("h", "", []string{"le"}, []float64{}); return err }},
		{"duplicate labels", false, func(s *Scope) error { _, err := s.CounterVec("c_total", "", []string{"a", "a"}); return err }},
		{"labels escaping alike", false, func(s *Scope) error {
			_, err := s.IntGaugeVec("g", "", []string{"a.b", "a_b"})
			return err
		}},
		{"constant and variable label", false, func(s *Scope) error {
			_, err := s.Tagged(Labels{"a": "1"}).GaugeVec("g", "", []string{"a"})
			return err
		}},
		{"constant label", false, func(s *Scope) error { _, err := s.Tagged(Labels{"__k": "v"}).Gauge("g", ""); return err }},
		{"stripes on a gauge", false, func(s *Scope) error { _, err := s.Gauge("g", "", WithStripes(2)); return err }},
		{"exemplars on a gauge", false, func(s *Scope) error { _, err := s.GaugeVec("g", "", []string{"k"}, WithExemplars()); return err }},
		{"exemplars on an int gauge", false, func(s *Scope) error {
			_, err := s.IntGaugeVec("g", "", []string{"k"}, WithExemplars())
			return err
		}},
		{"exemplars on a counter func", false, func(s *Scope) error { return errOf(s.CounterFunc("c_total", "", one, WithExemplars())) }},
		{"exemplars on a gauge func", false, func(s *Scope) error { return errOf(s.GaugeFunc("g", "", one, WithExemplars())) }},
		{"cap without labels", false, func(s *Scope) error { _, err := s.Counter("c_total", "", WithMaxSeries(1)); return err }},
		{"idle timeout without labels", false, func(s *Scope) error { _, err := s.Gauge("g", "", WithIdleTimeout(1)); return err }},
		{"unit", false, func(s *Scope) error { _, err := s.Gauge("g", "", WithUnit("bytes")); return err }},
		{"native factor", false, func(s *Scope) error { _, err := s.Histogram("h", "", nil, WithNativeBucketFactor(0.5)); return err }},
		{"nil func", false, func(s *Scope) error { return errOf(s.GaugeFunc("g", "", nil)) }},
		{"vec func name", false, func(s *Scope) error {
			return errOf(s.GaugeVecFunc("", "", []string{"k"}, func(context.Context, *Values) {}))
		}},
		{"func stripes", false, func(s *Scope) error { return errOf(s.GaugeFunc("g", "", one, WithStripes(2))) }},
		{"negative cap", false, func(s *Scope) error {
			_, err := s.GaugeVec("g", "", []string{"a"}, WithMaxSeries(-1))
			return err
		}},
		{"negative idle timeout", false, func(s *Scope) error {
			_, err := s.GaugeVec("g", "", []string{"a"}, WithIdleTimeout(-1))
			return err
		}},
		{"TryWith arity", false, func(s *Scope) error {
			_, err := Must(s.CounterVec("c_total", "", []string{"a"})).TryWith()
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, opts := range [][]RegistryOption{nil, {WithUTF8Names()}} {
				got := tc.register(NewDiscard(opts...))
				want := tc.register(NewRegistry(opts...).Scope())
				if tc.classicOnly && opts != nil {
					if got != nil || want != nil {
						t.Errorf("UTF-8 true: NewDiscard returned %v, registry %v, want nil from both", got, want)
					}
					continue
				}
				if got == nil || want == nil || got.Error() != want.Error() || !errors.Is(got, ErrInvalid) {
					t.Errorf("UTF-8 %t: NewDiscard returned %v, registry %v", opts != nil, got, want)
				}
			}
		})
	}

	utf8Gauge := func(s *Scope) error {
		_, err := s.IntGaugeVec("http.server.active_requests", "", []string{"http.request.method"})
		return err
	}
	if got, want := utf8Gauge(NewDiscard()), utf8Gauge(NewRegistry().Scope()); !errors.Is(got, ErrInvalid) || got.Error() != want.Error() {
		t.Errorf("UTF-8 names without WithUTF8Names: NewDiscard returned %v, registry %v", got, want)
	}
	s := NewDiscard(WithUTF8Names())
	if err := utf8Gauge(s); err != nil {
		t.Errorf("UTF-8 names: %v", err)
	}
	v := Must(s.GaugeVec("g", "", []string{"a", "b"}))
	mustPanic(t, "With with 1 of 2 values", func() { v.With("x") })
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
	// Oversized invalid UTF-8 must route to overflow before sanitization.
	bigInvalid := strings.Repeat("\xffa", 500)
	cv.With(bigInvalid).Inc()
	if cv.Delete(bigInvalid) {
		t.Error("Delete of oversized invalid label unexpectedly returned true")
	}

	out := scrape(r)
	if !strings.Contains(out, `req_total{path="short"} 1`) ||
		!strings.Contains(out, `req_total{path="12345678"} 1`) ||
		!strings.Contains(out, `req_total{path="__overflow__"} 4`) {
		t.Errorf("unexpected scrape output:\n%s", out)
	}
	if len(notified) != 1 || notified[0] != "req_total" {
		t.Errorf("OnOverflow called with %v, want [req_total] once", notified)
	}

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
