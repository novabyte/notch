// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

func newRegistry() *notch.Registry {
	reg := notch.NewRegistry()
	api := reg.Scope().Tagged(notch.Labels{"service": "api"})
	requests := notch.Must(api.CounterVec("requests_total", "Requests handled.", []string{"code"}))
	requests.With("200").Add(3)
	requests.With("500").Inc()
	notch.Must(reg.Scope().Gauge("temperature", "Degrees.")).Set(21.5)
	notch.Must(reg.Scope().GaugeVec("odd", "Odd values.", []string{"v"})).With("a\"b\\c\nd").Set(math.Inf(-1))
	notch.Must(reg.Scope().CounterVec("empty_total", "No series.", []string{"v"}))
	latency := notch.Must(reg.Scope().Histogram("latency_seconds", "Latency.", []float64{0.1, 1}))
	latency.Observe(0.05)
	latency.Observe(0.5)
	return reg
}

func TestSamples(t *testing.T) {
	reg := newRegistry()
	got, err := Samples(reg)
	if err != nil {
		t.Fatal(err)
	}
	want := []Sample{
		{"latency_seconds_bucket", notch.Labels{"le": "0.1"}, 1},
		{"latency_seconds_bucket", notch.Labels{"le": "1"}, 2},
		{"latency_seconds_bucket", notch.Labels{"le": "+Inf"}, 2},
		{"latency_seconds_sum", nil, 0.55},
		{"latency_seconds_count", nil, 2},
		{"odd", notch.Labels{"v": "a\"b\\c\nd"}, math.Inf(-1)},
		{"requests_total", notch.Labels{"service": "api", "code": "200"}, 3},
		{"requests_total", notch.Labels{"service": "api", "code": "500"}, 1},
		{"temperature", nil, 21.5},
	}
	if !slices.EqualFunc(got, want, equalSample) {
		t.Errorf("got %v, want %v", got, want)
	}

	got, err = Samples(reg, "temperature", "latency_seconds")
	if err != nil {
		t.Fatal(err)
	}
	want = append(want[:5:5], want[8])
	if !slices.EqualFunc(got, want, equalSample) {
		t.Errorf("of two families, got %v, want %v", got, want)
	}

	for _, families := range [][]string{
		{"latency_seconds_count"},
		{"temperature", "missing"},
		{"empty_total"},
	} {
		want := fmt.Sprintf("notchtest: no family %q in the output (not registered, or without series)", families[len(families)-1])
		if got, err := Samples(reg, families...); err == nil || err.Error() != want {
			t.Errorf("Samples(%q) = %v, %v, want error %q", families, got, err, want)
		}
	}
}

func TestNilRegistry(t *testing.T) {
	if _, err := Samples(nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("Samples(nil): got %v, want ErrInvalid", err)
	}
	if _, err := Value(nil, "x", nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("Value(nil): got %v, want ErrInvalid", err)
	}
	if err := Compare(nil, ""); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("Compare(nil): got %v, want ErrInvalid", err)
	}
}

func equalSample(a, b Sample) bool {
	return a.Name == b.Name && maps.Equal(a.Labels, b.Labels) && sameValue(a.Value, b.Value)
}

func TestValue(t *testing.T) {
	reg := newRegistry()
	for _, tc := range []struct {
		name   string
		labels notch.Labels
		want   float64
	}{
		{"requests_total", notch.Labels{"service": "api", "code": "200"}, 3},
		{"requests_total", notch.Labels{"code": "500", "service": "api"}, 1},
		{"temperature", nil, 21.5},
		{"temperature", notch.Labels{}, 21.5},
		{"latency_seconds_count", nil, 2},
		{"latency_seconds_bucket", notch.Labels{"le": "0.1"}, 1},
	} {
		if got, err := Value(reg, tc.name, tc.labels); err != nil || got != tc.want {
			t.Errorf("Value(%s, %v) = %v, %v, want %v", tc.name, tc.labels, got, err, tc.want)
		}
	}

	for _, tc := range []struct {
		name   string
		labels notch.Labels
		err    string
	}{
		{"requests_total", notch.Labels{"code": "200"}, `notchtest: no sample requests_total{code="200"}; samples named requests_total:
	requests_total{code="200",service="api"} 3
	requests_total{code="500",service="api"} 1`},
		{"requests_total", notch.Labels{"service": "api", "code": "404"}, `notchtest: no sample requests_total{code="404",service="api"}; samples named requests_total:
	requests_total{code="200",service="api"} 3
	requests_total{code="500",service="api"} 1`},
		{"temperature", notch.Labels{"x": "a\"\n"}, `notchtest: no sample temperature{x="a\"\n"}; samples named temperature:
	temperature 21.5`},
		{"latency_seconds", nil, "notchtest: no sample latency_seconds"},
		{"empty_total", notch.Labels{"v": "a"}, `notchtest: no sample empty_total{v="a"}, and none named empty_total`},
	} {
		if got, err := Value(reg, tc.name, tc.labels); err == nil || err.Error() != tc.err {
			t.Errorf("Value(%s, %v) = %v, %v, want error:\n%s", tc.name, tc.labels, got, err, tc.err)
		}
	}

	vec := notch.Must(reg.Scope().GaugeVec("many", "Many series.", []string{"i"}))
	for i := range maxListed + 2 {
		vec.With(fmt.Sprintf("%02d", i)).Set(float64(i))
	}
	_, err := Value(reg, "many", nil)
	want := "notchtest: no sample many; samples named many:\n"
	for i := range maxListed {
		want += fmt.Sprintf("\tmany{i=\"%02d\"} %d\n", i, i)
	}
	want += "\t... and 2 more"
	if err == nil || err.Error() != want {
		t.Errorf("Value of a family with many series: %v, want error:\n%s", err, want)
	}
}

func TestCompare(t *testing.T) {
	reg := newRegistry()
	err := Compare(reg, `
		# HELP requests_total Requests handled.
		# TYPE requests_total counter
		requests_total{service="api",code="200"} 3

		requests_total{service="api",code="500"} 1
	`, "requests_total")
	if err != nil {
		t.Error(err)
	}

	err = Compare(reg, `
		# HELP temperature Degrees.
		# TYPE temperature gauge
		temperature 21.5
		# HELP requests_total Requests handled.
		# TYPE requests_total counter
		requests_total{service="api",code="200"} 4
	`, "requests_total", "temperature")
	want := `notchtest: metrics differ (-want +got):
+ # HELP requests_total Requests handled.
+ # TYPE requests_total counter
+ requests_total{code="200",service="api"} 3
+ requests_total{code="500",service="api"} 1
  # HELP temperature Degrees.
  # TYPE temperature gauge
  temperature 21.5
- # HELP requests_total Requests handled.
- # TYPE requests_total counter
- requests_total{code="200",service="api"} 4
`
	if err == nil || err.Error() != want {
		t.Errorf("got error:\n%v\nwant:\n%s", err, want)
	}

	// Sample.String() label order (sorted alphabetically) matches Compare.
	err = Compare(reg, `
		# HELP requests_total Requests handled.
		# TYPE requests_total counter
		requests_total{code="200",service="api"} 3
		requests_total{code="500",service="api"} 1
	`, "requests_total")
	if err != nil {
		t.Errorf("Compare with Sample.String() label order: %v", err)
	}

	out := reg.AppendText(nil)
	if err := Compare(reg, string(out)); err != nil {
		t.Errorf("the whole output: %v", err)
	}
	for _, family := range []string{"missing", "empty_total", "latency_seconds_sum"} {
		for _, want := range []string{"", family + " 1"} {
			if err := Compare(reg, want, "temperature", family); err == nil || !strings.HasPrefix(err.Error(), "notchtest: no family "+strconv.Quote(family)) {
				t.Errorf("Compare(%q, %q): %v, want an error for the family", want, family, err)
			}
		}
	}
}

func TestUTF8Names(t *testing.T) {
	reg := notch.NewRegistry(notch.WithUTF8Names())
	scope := reg.Scope().Tagged(notch.Labels{"service.name": "api"})
	notch.Must(scope.CounterVec("http.requests_total", "Requests.", []string{"http.method"})).With("GET").Add(2)
	notch.Must(reg.Scope().Histogram("rpc.duration", "Duration.", []float64{1})).Observe(0.5)
	notch.Must(reg.Scope().Gauge("classic", "Classic.")).Set(1)

	for _, tc := range []struct {
		name   string
		labels notch.Labels
		want   float64
	}{
		{"http.requests_total", notch.Labels{"service.name": "api", "http.method": "GET"}, 2},
		{"rpc.duration_count", nil, 1},
		{"rpc.duration_bucket", notch.Labels{"le": "1"}, 1},
	} {
		if got, err := Value(reg, tc.name, tc.labels); err != nil || got != tc.want {
			t.Errorf("Value(%s, %v) = %v, %v, want %v", tc.name, tc.labels, got, err, tc.want)
		}
	}
	// Escaped metric/label names do not falsely match raw UTF-8 names.
	if got, err := Value(reg, "http_requests_total", notch.Labels{"service_name": "api", "http_method": "GET"}); err == nil {
		t.Errorf("Value with escaped metric name = %v, want error", got)
	}
	if got, err := Value(reg, "http.requests_total", notch.Labels{"service_name": "api", "http.method": "GET"}); err == nil {
		t.Errorf("Value with escaped label name = %v, want error", got)
	}

	got, err := Samples(reg, "http.requests_total")
	if err != nil || len(got) != 1 || got[0].String() != `http.requests_total{http.method="GET",service.name="api"} 2` {
		t.Errorf("Samples(http.requests_total) = %v, %v", got, err)
	}
	if _, err := Samples(reg, "rpc.duration", "classic"); err != nil {
		t.Error(err)
	}
}

func TestFamiliesAndExemplars(t *testing.T) {
	reg := notch.NewRegistry()
	h := notch.Must(reg.Scope().Histogram(
		"latency_seconds",
		"Latency.",
		[]float64{0.1, 1},
		notch.WithUnit("seconds"),
		notch.WithNativeBuckets(),
		notch.WithExemplars(),
	))
	var tc notch.TraceContext
	tc.TraceID[0] = 0x11
	tc.SpanID[0] = 0x22
	h.ObserveWithExemplar(0.05, tc)
	h.Observe(0.5)

	fams, err := Families(reg, "latency_seconds")
	if err != nil {
		t.Fatal(err)
	}
	if len(fams) != 1 {
		t.Fatalf("len(fams) = %d, want 1", len(fams))
	}
	f := fams[0]
	if f.Name != "latency_seconds" || f.Unit != "seconds" || f.Kind != "histogram" || !f.Native {
		t.Fatalf("unexpected family metadata: %+v", f)
	}
	if len(f.Series) != 1 || f.Series[0].Count != 2 || f.Series[0].Native == nil || len(f.Series[0].Native.Positive) == 0 {
		t.Fatalf("unexpected histogram series: %+v", f.Series)
	}
	exs, err := Exemplars(reg, "latency_seconds")
	if err != nil {
		t.Fatal(err)
	}
	if len(exs) != 1 || exs[0].TraceID != tc.TraceID || exs[0].SpanID != tc.SpanID || exs[0].Bucket != 0 {
		t.Errorf("Exemplars = %+v", exs)
	}
	if _, err := Families(nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("Families(nil): %v, want ErrInvalid", err)
	}
	if _, err := Exemplars(nil, "x"); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("Exemplars(nil): %v, want ErrInvalid", err)
	}
}

func TestEscape(t *testing.T) {
	for _, tc := range []struct {
		name          string
		metric, label string
	}{
		{"", "", ""},
		{"a_b:c9", "a_b:c9", "a_b_c9"},
		{"http.server.duration", "http_server_duration", "http_server_duration"},
		{"9a", "_a", "_a"},
		{"a-b c", "a_b_c", "a_b_c"},
		{"花火", "__", "__"},
		{"a\xffb", "a_b", "a_b"},
	} {
		if got := link.EscapeUnderscores(tc.name, false); got != tc.metric {
			t.Errorf("EscapeUnderscores(%q, false) = %q, want %q", tc.name, got, tc.metric)
		}
		if got := link.EscapeUnderscores(tc.name, true); got != tc.label {
			t.Errorf("EscapeUnderscores(%q, true) = %q, want %q", tc.name, got, tc.label)
		}
	}
}

func TestNormalizeSampleLine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line string
		want string
	}{
		{"# HELP a help", "# HELP a help"},
		{"a 1", "a 1"},
		{"a{} 1", "a 1"},
		{`a{c="d,e} f",b=""} -2.5`, `a{b="",c="d,e} f"} -2.5`},
		{`a{b="\\\"\n"} 1e+30`, `a{b="\\\"\n"} 1e+30`},
		{`a:b{c="=\""} +Inf`, `a:b{c="=\""} +Inf`},
		{"a{b=\"c\",} 1", `a{b="c"} 1`},
	} {
		if got, ok := normalizeSampleLine(tc.line); !ok || got != tc.want {
			t.Errorf("normalizeSampleLine(%q) = (%q, %v), want (%q, true)", tc.line, got, ok, tc.want)
		}
	}
	for _, line := range []string{
		"", " 1", "a", "a{ 1", `a{b} 1`, `a{b="c} 1`, `a{b="c"d="e"} 1`,
		`a{="c"} 1`, `a{b="\x"} 1`, `a{b="c\`, `a{b="c"}1`, `a{b c="d"} 1`, `a{b="1",b="2"} 1`,
	} {
		if got, ok := normalizeSampleLine(line); ok {
			t.Errorf("normalizeSampleLine(%q) = (%q, true), want false", line, got)
		}
	}
}

func TestSampleString(t *testing.T) {
	for _, tc := range []struct {
		s    Sample
		want string
	}{
		{Sample{"a", nil, 1}, "a 1"},
		{Sample{"a", notch.Labels{"z": "1", "b": "x\"\\\n"}, 0.5}, `a{b="x\"\\\n",z="1"} 0.5`},
		{Sample{"a", notch.Labels{}, math.Inf(1)}, "a +Inf"},
		{Sample{"a", nil, math.NaN()}, "a NaN"},
		{Sample{"a", nil, 1e6}, "a 1e+06"},
	} {
		if got := tc.s.String(); got != tc.want {
			t.Errorf("%#v.String() = %q, want %q", tc.s, got, tc.want)
		}
	}
}

func TestDiff(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		want, got []string
		diff      string
	}{
		{nil, nil, ""},
		{[]string{"a"}, nil, "- a\n"},
		{nil, []string{"a"}, "+ a\n"},
		{[]string{"a", "b", "c"}, []string{"a", "x", "c"}, "  a\n- b\n+ x\n  c\n"},
		{[]string{"a", "b"}, []string{"b", "a"}, "- a\n  b\n+ a\n"},
		{[]string{"a", "b", "c", "d"}, []string{"a", "c", "x", "d"}, "  a\n- b\n  c\n+ x\n  d\n"},
		{[]string{"a", "x", "y"}, []string{"a", "y"}, "  a\n- x\n  y\n"},
		{[]string{"a", "b", "c"}, []string{"x", "b", "c"}, "- a\n+ x\n  b\n  c\n"},
	} {
		if got := diff(tc.want, tc.got); got != tc.diff {
			t.Errorf("diff(%q, %q) = %q, want %q", tc.want, tc.got, got, tc.diff)
		}
	}
}

func TestCounterFuncNoStartAndUTF8CompareExactSelection(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry(notch.WithUTF8Names())
	notch.Must(reg.Scope().CounterFunc("fn_total", "Fn.", func(context.Context) float64 { return 5 }))
	fams, err := Families(reg, "fn_total")
	if err != nil {
		t.Fatal(err)
	}
	if len(fams) != 1 || !fams[0].NoStart || !fams[0].Series[0].Created.IsZero() {
		t.Errorf("CounterFunc family = %+v, want NoStart=true and zero Created", fams)
	}

	// Registering UTF-8 name "a.b" must match "a.b" in Compare, and must NOT
	// falsely match "a-b" or "a_b" even though all escape to "a_b" in text format.
	notch.Must(reg.Scope().Gauge("a.b", "Dot.")).Set(1)
	wantDot := `# HELP a_b Dot.
# TYPE a_b gauge
a_b 1
`
	if err := Compare(reg, wantDot, "a.b"); err != nil {
		t.Errorf("Compare(a.b): %v", err)
	}
	for _, wrong := range []string{"a-b", "a_b"} {
		if err := Compare(reg, wantDot, wrong); err == nil {
			t.Errorf("Compare(%q) falsely matched family %q via underscore escaping", wrong, "a.b")
		}
	}
}
