// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest

import (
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
+ requests_total{service="api",code="200"} 3
+ requests_total{service="api",code="500"} 1
  # HELP temperature Degrees.
  # TYPE temperature gauge
  temperature 21.5
- # HELP requests_total Requests handled.
- # TYPE requests_total counter
- requests_total{service="api",code="200"} 4
`
	if err == nil || err.Error() != want {
		t.Errorf("got error:\n%v\nwant:\n%s", err, want)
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
		{"http_requests_total", notch.Labels{"service_name": "api", "http.method": "GET"}, 2},
		{"rpc.duration_count", nil, 1},
		{"rpc_duration_bucket", notch.Labels{"le": "1"}, 1},
	} {
		if got, err := Value(reg, tc.name, tc.labels); err != nil || got != tc.want {
			t.Errorf("Value(%s, %v) = %v, %v, want %v", tc.name, tc.labels, got, err, tc.want)
		}
	}
	// Label names that escape alike can't both be a sample's.
	labels := notch.Labels{"service.name": "api", "service_name": "api", "http.method": "GET"}
	if got, err := Value(reg, "http.requests_total", labels); err == nil {
		t.Errorf("Value(http.requests_total, %v) = %v, want an error", labels, got)
	}

	want := `
		# HELP http_requests_total Requests.
		# TYPE http_requests_total counter
		http_requests_total{service_name="api",http_method="GET"} 2
	`
	for _, family := range []string{"http.requests_total", "http_requests_total"} {
		got, err := Samples(reg, family)
		if err != nil || len(got) != 1 || got[0].String() != `http_requests_total{http_method="GET",service_name="api"} 2` {
			t.Errorf("Samples(%s) = %v, %v", family, got, err)
		}
		if err := Compare(reg, want, family); err != nil {
			t.Errorf("Compare(%s): %v", family, err)
		}
		if err := Compare(reg, "", family); err == nil || !strings.Contains(err.Error(), "metrics differ") {
			t.Errorf("Compare(%s) with nothing wanted: %v, want a diff", family, err)
		}
	}
	if _, err := Samples(reg, "rpc.duration", "classic"); err != nil {
		t.Error(err)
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

func TestParseSample(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line string
		want Sample
	}{
		{"a 1", Sample{"a", nil, 1}},
		{"a{} 1", Sample{"a", notch.Labels{}, 1}},
		{`a{b="",c="d,e} f"} -2.5`, Sample{"a", notch.Labels{"b": "", "c": "d,e} f"}, -2.5}},
		{`a{b="\\\"\n"} 1e+30`, Sample{"a", notch.Labels{"b": "\\\"\n"}, 1e30}},
		{`a:b{c="=\""} +Inf`, Sample{"a:b", notch.Labels{"c": `="`}, math.Inf(1)}},
		{"a NaN", Sample{"a", nil, math.NaN()}},
		{"a 18446744073709551615", Sample{"a", nil, 18446744073709551615}},
		{"a{b=\"花火 \u00e9\"} 0.000001", Sample{"a", notch.Labels{"b": "花火 é"}, 1e-6}},
		{"a{b=\"c\",} 1", Sample{"a", notch.Labels{"b": "c"}, 1}},
	} {
		if got, err := parseSample(tc.line); err != nil || !equalSample(got, tc.want) || !sameNilness(got.Labels, tc.want.Labels) {
			t.Errorf("parseSample(%q) = %v, %v, want %v", tc.line, got, err, tc.want)
		}
	}
	for _, line := range []string{
		"", " 1", "a", "a  1", "a 1 2", "a x", "a{ 1", `a{b} 1`, `a{b="c} 1`, `a{b="c"d="e"} 1`,
		`a{="c"} 1`, `a{b="\x"} 1`, `a{b="c\`, `a{b="c"}1`, `a{b c="d"} 1`,
	} {
		if got, err := parseSample(line); err == nil {
			t.Errorf("parseSample(%q) = %v, want an error", line, got)
		}
	}
}

// sameNilness reports whether a and b are both nil or both not nil.
func sameNilness(a, b notch.Labels) bool {
	return (a == nil) == (b == nil)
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
