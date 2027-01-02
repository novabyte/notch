// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/novabyte/notch/internal/link"
)

// refEscapeName is the Prometheus Go client's model.EscapeName (in
// prometheus/common) for the schemes underscores, dots and values, with
// colons left out of label names if label is set.
func refEscapeName(name, scheme string, label bool) string {
	isValid := func(b rune, i int) bool {
		return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || (b == ':' && !label) || (b >= '0' && b <= '9' && i > 0)
	}
	legacy := name != ""
	for i, b := range name {
		legacy = legacy && isValid(b, i)
	}
	var escaped strings.Builder
	switch scheme {
	case "underscores":
		if legacy {
			return name
		}
		for i, b := range name {
			if isValid(b, i) {
				escaped.WriteRune(b)
			} else {
				escaped.WriteRune('_')
			}
		}
	case "dots":
		for i, b := range name {
			switch {
			case b == '_':
				escaped.WriteString("__")
			case b == '.':
				escaped.WriteString("_dot_")
			case isValid(b, i):
				escaped.WriteRune(b)
			default:
				escaped.WriteString("__")
			}
		}
	case "values":
		if legacy {
			return name
		}
		escaped.WriteString("U__")
		for i, b := range name {
			switch {
			case b == '_':
				escaped.WriteString("__")
			case isValid(b, i):
				escaped.WriteRune(b)
			case !utf8.ValidRune(b):
				escaped.WriteString("_FFFD_")
			default:
				escaped.WriteRune('_')
				escaped.WriteString(strconv.FormatInt(int64(b), 16))
				escaped.WriteRune('_')
			}
		}
	}
	return escaped.String()
}

// refUnescapeValues is the Prometheus Go client's model.UnescapeName for
// the values scheme: it returns name unchanged if it can't unescape it.
// Unlike the original, it reads code points of six hex digits (from
// U+100000), which model.EscapeName writes.
func refUnescapeValues(name string) string {
	escapedName, found := strings.CutPrefix(name, "U__")
	if !found {
		return name
	}
	var unescaped strings.Builder
TOP:
	for i := 0; i < len(escapedName); i++ {
		if escapedName[i] != '_' {
			unescaped.WriteByte(escapedName[i])
			continue
		}
		i++
		if i >= len(escapedName) {
			return name
		}
		if escapedName[i] == '_' {
			unescaped.WriteByte('_')
			continue
		}
		var utf8Val uint
		for j := 0; i < len(escapedName); j++ {
			if j > 6 {
				return name
			}
			if escapedName[i] == '_' {
				utf8Rune := rune(utf8Val)
				if !utf8.ValidRune(utf8Rune) {
					return name
				}
				unescaped.WriteRune(utf8Rune)
				continue TOP
			}
			r := escapedName[i] | ('x' - 'X')
			utf8Val *= 16
			switch {
			case r >= '0' && r <= '9':
				utf8Val += uint(r) - '0'
			case r >= 'a' && r <= 'f':
				utf8Val += uint(r) - 'a' + 10
			default:
				return name
			}
			i++
		}
		return name
	}
	return unescaped.String()
}

func TestEscapeName(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		label                     bool
		underscores, dots, values string
	}{
		// prometheus/common's TestEscapeName, but for the legacy valid
		// name, which EscapeMetricFamily leaves as it is in every scheme.
		{"no:escaping_required", false, "no:escaping_required", "no:escaping_required", "no:escaping_required"},
		{"mysystem.prod.west.cpu.load", false, "mysystem_prod_west_cpu_load", "mysystem_dot_prod_dot_west_dot_cpu_dot_load", "U__mysystem_2e_prod_2e_west_2e_cpu_2e_load"},
		{"mysystem.prod.west.cpu.load_total", false, "mysystem_prod_west_cpu_load_total", "mysystem_dot_prod_dot_west_dot_cpu_dot_load__total", "U__mysystem_2e_prod_2e_west_2e_cpu_2e_load__total"},
		{"http.status:sum", false, "http_status:sum", "http_dot_status:sum", "U__http_2e_status:sum"},
		{"label with 😱", false, "label_with__", "label__with____", "U__label_20_with_20__1f631_"},
		{"花火", false, "__", "____", "U___82b1__706b_"},
		{"label with \u0100", false, "label_with__", "label__with____", "U__label_20_with_20__100_"},
		// prometheus/common's TestEscapeMetricFamily.
		{"some.label", true, "some_label", "some_dot_label", "U__some_2e_label"},
		{"some?label", true, "some_label", "some__label", "U__some_3f_label"},
		{"my.metric", false, "my_metric", "my_dot_metric", "U__my_2e_metric"},
		{"unicode.and.dots.花火", false, "unicode_and_dots___", "unicode_dot_and_dot_dots_dot_____", "U__unicode_2e_and_2e_dots_2e__82b1__706b_"},
		// The escaping schemes' specification (its values example writes
		// the code point in capitals, which unescaping accepts too).
		{"metric.name/with/slashes", false, "metric_name_with_slashes", "metric_dot_name__with__slashes", "U__metric_2e_name_2f_with_2f_slashes"},
		{"metric.name.with.dots", false, "metric_name_with_dots", "metric_dot_name_dot_with_dot_dots", "U__metric_2e_name_2e_with_2e_dots"},
		{"metric.name", false, "metric_name", "metric_dot_name", "U__metric_2e_name"},
		// Colons aren't characters of label names, nor are digits first.
		{"a:b", true, "a_b", "a__b", "U__a_3a_b"},
		{"0a", true, "_a", "__a", "U___30_a"},
		{"0a", false, "_a", "__a", "U___30_a"},
		{"ok_label", true, "ok_label", "ok_label", "ok_label"},
	} {
		for _, want := range []struct {
			esc  escaping
			name string
		}{{escapeUnderscores, tc.underscores}, {escapeDots, tc.dots}, {escapeValues, tc.values}, {escapeNone, tc.name}} {
			got := escapeName(tc.name, want.esc, tc.label)
			if got != want.name {
				t.Errorf("escapeName(%q, %v, label %v) = %q, want %q", tc.name, want.esc, tc.label, got, want.name)
			}
			if want.esc != escapeNone && !classicName(tc.name, tc.label) {
				if ref := refEscapeName(tc.name, want.esc.String(), tc.label); got != ref {
					t.Errorf("escapeName(%q, %v, label %v) = %q, client_golang %q", tc.name, want.esc, tc.label, got, ref)
				}
			}
		}
		if got := refUnescapeValues(tc.values); got != tc.name {
			t.Errorf("%q unescapes to %q", tc.values, got)
		}
	}
}

func TestUTF8Names(t *testing.T) {
	gauge := func(name string, opts ...Option) func(r *Registry) error {
		return func(r *Registry) error {
			_, err := r.Scope().Gauge(name, "", opts...)
			return err
		}
	}
	labels := func(k kind, names ...string) func(r *Registry) error {
		return func(r *Registry) error {
			var err error
			switch k {
			case kindHistogram:
				_, err = r.Scope().HistogramVec("h", "", names, []float64{})
			default:
				_, err = r.Scope().GaugeVec("g", "", names)
			}
			return err
		}
	}
	for _, tc := range []struct {
		desc          string
		register      func(r *Registry) error
		classic, utf8 error
	}{
		{"name with NUL", gauge("a\x00b"), ErrInvalid, ErrInvalid},
		{"counter without _total", func(r *Registry) error { _, err := r.Scope().Counter("http.requests", ""); return err }, ErrInvalid, ErrInvalid},
		{"counter with _total", func(r *Registry) error { _, err := r.Scope().Counter("http.requests_total", ""); return err }, ErrInvalid, nil},
		{"counter named _total", func(r *Registry) error { _, err := r.Scope().Counter("_total", ""); return err }, ErrInvalid, ErrInvalid},
		{"name ending with its unit", gauge("disk.io_bytes", WithUnit("bytes")), ErrInvalid, nil},
		{"name not ending with its unit", gauge("disk.io.bytes", WithUnit("bytes")), ErrInvalid, ErrInvalid},
		{"unit that isn't classic", gauge("disk.io_by.tes", WithUnit("by.tes")), ErrInvalid, ErrInvalid},
		{"counter with a unit", func(r *Registry) error {
			_, err := r.Scope().Counter("cpu.time_seconds_total", "", WithUnit("seconds"))
			return err
		}, ErrInvalid, nil},
		{"prefix with dots", func(r *Registry) error {
			_, err := r.Scope().Sub("http.server").Histogram("request.duration", "", []float64{})
			if err == nil && r.families["http.server_request.duration"] == nil {
				return errors.New("not registered as http.server_request.duration")
			}
			return err
		}, ErrInvalid, nil},
		{"label name in another script", labels(kindGauge, "x花"), ErrInvalid, nil},
		{"duplicate label names", labels(kindGauge, "a.b", "a.b"), ErrInvalid, ErrInvalid},
		{"le on a histogram", labels(kindHistogram, "le"), ErrInvalid, ErrInvalid},
		{"dotted le on a histogram", labels(kindHistogram, "l.e"), ErrInvalid, nil},
		{"dotted constant label", func(r *Registry) error {
			_, err := r.Scope().Tagged(Labels{"service.name": "api"}).Gauge("g", "")
			return err
		}, ErrInvalid, nil},
		{"constant and variable labels escaping to the same", func(r *Registry) error {
			_, err := r.Scope().Tagged(Labels{"service.name": "api"}).GaugeVec("g", "", []string{"service_name"})
			return err
		}, ErrInvalid, ErrInvalid},
	} {
		for _, reg := range []struct {
			r    *Registry
			want error
		}{{NewRegistry(), tc.classic}, {NewRegistry(WithUTF8Names()), tc.utf8}} {
			err := tc.register(reg.r)
			if (err == nil) != (reg.want == nil) || (err != nil && !errors.Is(err, reg.want)) {
				t.Errorf("%s, UTF-8 %v: %v, want %v", tc.desc, reg.r.utf8, err, reg.want)
			}
		}
	}
}

func TestUTF8Conflicts(t *testing.T) {
	gauge := func(name string) func(r *Registry) error {
		return func(r *Registry) error {
			_, err := r.Scope().Gauge(name, "")
			return err
		}
	}
	counter := func(name string) func(r *Registry) error {
		return func(r *Registry) error {
			_, err := r.Scope().Counter(name, "")
			return err
		}
	}
	histogram := func(name string) func(r *Registry) error {
		return func(r *Registry) error {
			_, err := r.Scope().Histogram(name, "", []float64{})
			return err
		}
	}
	for _, tc := range []struct {
		desc        string
		first, then func(r *Registry) error
		want        error
	}{
		{"the same name", gauge("a.b"), gauge("a.b"), nil},
		{"the escaped name after the name", gauge("a.b"), gauge("a_b"), ErrConflict},
		{"the name after the escaped name", gauge("a_b"), gauge("a.b"), ErrConflict},
		{"names escaping to the same", gauge("a.b"), gauge("a/b"), ErrConflict},
		{"a histogram's escaped sample name", histogram("a.b"), gauge("a_b_count"), ErrConflict},
		{"a histogram escaping to a sample name", gauge("a_b_bucket"), histogram("a.b"), ErrConflict},
		{"a counter's escaped family name", counter("a.b_total"), gauge("a_b"), ErrConflict},
		{"a counter's escaped created name", counter("a.b_total"), gauge("a_b_created"), ErrConflict},
		{"a counter's family name", counter("a.b_total"), gauge("a.b"), ErrConflict},
		{"the name escaped with dots", gauge("a.b"), gauge("a_dot_b"), ErrConflict},
		{"the name after its escape with dots", gauge("a_dot_b"), gauge("a.b"), ErrConflict},
		{"the name escaped with values", gauge("a.b"), gauge("U__a_2e_b"), ErrConflict},
		{"a counter's family name escaped with dots", counter("a.b_total"), gauge("a_dot_b_"), ErrConflict},
		{"a histogram's sample escaped with values", histogram("a.b"), gauge("U__a_2e_b_count"), ErrConflict},
	} {
		r := NewRegistry(WithUTF8Names())
		if err := tc.first(r); err != nil {
			t.Errorf("%s: first registration: %v", tc.desc, err)
			continue
		}
		err := tc.then(r)
		if (err == nil) != (tc.want == nil) || (err != nil && !errors.Is(err, tc.want)) {
			t.Errorf("%s: %v, want %v", tc.desc, err, tc.want)
		}
	}
	_, err := NewRegistry(WithUTF8Names(), nil).Scope().Gauge("a.b", "")
	if err != nil {
		t.Errorf("with a nil option: %v", err)
	}
}

// utf8TestRegistry returns a registry with UTF-8 names whose series were
// created at 1,700,000,000 seconds since the epoch.
func utf8TestRegistry() *Registry {
	r := NewRegistry(WithUTF8Names())
	fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	api := r.Scope().Tagged(Labels{"service.name": "api"})
	requests := Must(api.CounterVec("http.server.requests_total", `Requests "handled".`, []string{"http.request.method", "code"}))
	requests.With("GET", "200").Add(3)
	Must(api.Histogram("rpc.duration_seconds", "RPC\nlatency.", []float64{0.5, 1}, WithUnit("seconds"))).Observe(0.25)
	Must(r.Scope().Gauge("plain", "Classic.")).Set(2)
	Must(r.Scope().GaugeVec("temp", "", []string{"a:b"})).With("x").Set(1)
	Must(r.Scope().Gauge(`odd"name\`, "")).Set(1)
	Must(r.Scope().Gauge("花火", "")).Set(1)
	return r
}

// TestUTF8Classic checks that a registry with UTF-8 names whose names are
// all classic writes what a registry without them does, in every scheme.
func TestUTF8Classic(t *testing.T) {
	var outs []string
	for _, r := range []*Registry{NewRegistry(), NewRegistry(WithUTF8Names())} {
		fakeClock(r)
		r.startUnixNano = 1_700_000_000_000_000_000
		api := r.Scope().Sub("app").Tagged(Labels{"service": "api"})
		Must(api.CounterVec("requests_total", "Requests.", []string{"code"})).With("200").Inc()
		Must(api.HistogramVec("latency_seconds", "Latency.", []string{"method"}, DefaultBuckets(), WithUnit("seconds"))).With("GET").Observe(0.2)
		Must(r.Scope().Gauge("g", "")).Set(1)
		for _, f := range r.families {
			if f.utf8 != nil {
				t.Errorf("%s has UTF-8 names", f.name)
			}
		}
		for esc := range numEscapings {
			outs = append(outs, string(r.appendTextEscaped(nil, esc)), string(r.appendOpenMetricsEscaped(nil, true, esc)))
		}
	}
	for i, out := range outs {
		if want := outs[i%2]; out != want {
			t.Errorf("output %d:\n%s\nwant:\n%s", i, out, want)
		}
	}
}

func TestUTF8Handler(t *testing.T) {
	const (
		text   = "text/plain; version=0.0.4; charset=utf-8"
		text1  = "text/plain; version=1.0.0; charset=utf-8"
		om     = "application/openmetrics-text; version=1.0.0; charset=utf-8"
		proto  = "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited"
		under  = "; escaping=underscores"
		utf8OK = "; escaping=allow-utf-8"
	)
	r := utf8TestRegistry()
	classic := NewRegistry()
	Must(classic.Scope().Gauge("g", "")).Set(1)
	for _, tc := range []struct {
		accept, contentType string
		format              Format
		esc                 escaping
	}{
		{"", text + under, FormatText, escapeUnderscores},
		{"*/*", text + under, FormatText, escapeUnderscores},
		{acceptPrometheus2, om + under, FormatOpenMetrics, escapeUnderscores},
		{acceptPrometheus255, om + under, FormatOpenMetrics, escapeUnderscores},
		{acceptPrometheus30, om + utf8OK, FormatOpenMetrics, escapeNone},
		{acceptPrometheus3, om + utf8OK, FormatOpenMetrics, escapeNone},
		{acceptPrometheus2Proto, proto + under, FormatProtobuf, escapeUnderscores},
		// Prometheus 3 sends no escaping parameter for protobuf, so it gets
		// the names escaped there, as from the Prometheus Go client.
		{acceptPrometheus3Proto, proto + under, FormatProtobuf, escapeUnderscores},
		{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;escaping=allow-utf-8;q=0.5,*/*;q=0.1", proto + utf8OK, FormatProtobuf, escapeNone},
		{"text/plain;version=1.0.0;escaping=allow-utf-8", text1 + utf8OK, FormatText, escapeNone},
		{"text/plain;version=1.0.0", text1 + under, FormatText, escapeUnderscores},
		// As in the Prometheus Go client, the escaping parameter decides,
		// whatever the version.
		{"text/plain;version=0.0.4;escaping=allow-utf-8", text + utf8OK, FormatText, escapeNone},
		{"*/*;escaping=allow-utf-8", text + utf8OK, FormatText, escapeNone},
		{"text/plain;escaping=dots", text + "; escaping=dots", FormatText, escapeDots},
		{"application/openmetrics-text;version=1.0.0;escaping=values", om + "; escaping=values", FormatOpenMetrics, escapeValues},
		{"application/openmetrics-text;escaping=underscores", om + under, FormatOpenMetrics, escapeUnderscores},
		{`application/openmetrics-text; escaping="allow-utf-8"`, om + utf8OK, FormatOpenMetrics, escapeNone},
		// Unknown schemes are ignored, and names are case-sensitive.
		{"application/openmetrics-text;escaping=bogus", om + under, FormatOpenMetrics, escapeUnderscores},
		{"application/openmetrics-text;escaping=ALLOW-UTF-8", om + under, FormatOpenMetrics, escapeUnderscores},
		{"application/openmetrics-text;escaping=", text + under, FormatText, escapeUnderscores},
		// The scheme comes from the highest-quality matching concrete
		// representation, breaking ties by specificity then default order.
		{"application/openmetrics-text;escaping=allow-utf-8;q=0.5,application/openmetrics-text;escaping=dots;q=0.8", om + "; escaping=dots", FormatOpenMetrics, escapeDots},
		{"application/openmetrics-text;escaping=dots;q=0.5,application/openmetrics-text;escaping=values;q=0.5", om + "; escaping=dots", FormatOpenMetrics, escapeDots},
		{"text/plain;escaping=allow-utf-8;q=0.1,application/openmetrics-text;q=0.9", om + under, FormatOpenMetrics, escapeUnderscores},
		{"application/openmetrics-text;escaping=allow-utf-8;q=0.9,*/*;escaping=dots;q=0.1", om + utf8OK, FormatOpenMetrics, escapeNone},
		{"text/*;escaping=values,text/plain;escaping=dots;q=0.5", text + "; escaping=values", FormatText, escapeValues},
	} {
		rec := serve(r.Handler(), http.MethodGet, tc.accept, "")
		var want []byte
		switch tc.format {
		case FormatText:
			want = r.appendTextEscaped(nil, tc.esc)
		case FormatOpenMetrics:
			want = r.appendOpenMetricsEscaped(nil, false, tc.esc)
		case FormatProtobuf:
			want = r.appendProtoEscaped(nil, tc.esc)
		}
		if ct := rec.Header().Get("Content-Type"); ct != tc.contentType {
			t.Errorf("Accept %q: Content-Type %q, want %q", tc.accept, ct, tc.contentType)
		}
		if got := rec.Body.String(); got != string(want) {
			t.Errorf("Accept %q: got:\n%s\nwant, %v:\n%s", tc.accept, got, tc.esc, want)
		}

		// A registry without UTF-8 names doesn't name a scheme.
		if ct, wantCT := serve(classic.Handler(), http.MethodGet, tc.accept, "").Header().Get("Content-Type"), tc.format.contentType(); ct != wantCT {
			t.Errorf("Accept %q without UTF-8 names: Content-Type %q, want %q", tc.accept, ct, wantCT)
		}
	}
}

func TestUTF8OTLPNames(t *testing.T) {
	r := utf8TestRegistry()
	var c collectNames
	link.Collect(context.Background(), r, &c, new(link.Family), new(link.Series))
	want := `http.server.requests_total{service.name,http.request.method,code}
odd"name\{}
plain{}
rpc.duration_seconds{service.name}
temp{a:b}
花火{}
`
	if c.String() != want {
		t.Errorf("link.Collect:\n%s\nwant:\n%s", c.String(), want)
	}
}

// collectNames records the names of the families it visits.
type collectNames struct{ strings.Builder }

func (c *collectNames) Family(f *link.Family) {
	fmt.Fprintf(c, "%s{%s}\n", f.Name, strings.Join(f.LabelNames, ","))
}
func (c *collectNames) Series(*link.Series) {}

// TestUTF8Formats writes the names of a registry with UTF-8 names in each
// format, quoted with escapeNone (FuzzUTF8Names checks the escaped ones),
// and checks that AppendText escapes them with underscores.
func TestUTF8Formats(t *testing.T) {
	r := utf8TestRegistry()
	for _, tc := range []struct {
		format string
		esc    escaping
		want   string
	}{
		{"text", escapeNone, `# HELP "http.server.requests_total" Requests "handled".
# TYPE "http.server.requests_total" counter
{"http.server.requests_total","service.name"="api","http.request.method"="GET",code="200"} 3
# TYPE "odd\"name\\" gauge
{"odd\"name\\"} 1
# HELP plain Classic.
# TYPE plain gauge
plain 2
# HELP "rpc.duration_seconds" RPC\nlatency.
# TYPE "rpc.duration_seconds" histogram
{"rpc.duration_seconds_bucket","service.name"="api",le="0.5"} 1
{"rpc.duration_seconds_bucket","service.name"="api",le="1"} 1
{"rpc.duration_seconds_bucket","service.name"="api",le="+Inf"} 1
{"rpc.duration_seconds_sum","service.name"="api"} 0.25
{"rpc.duration_seconds_count","service.name"="api"} 1
# TYPE temp gauge
temp{"a:b"="x"} 1
# TYPE "花火" gauge
{"花火"} 1
`},
		{"OpenMetrics", escapeNone, `# TYPE "http.server.requests" counter
# HELP "http.server.requests" Requests \"handled\".
{"http.server.requests_total","service.name"="api","http.request.method"="GET",code="200"} 3
{"http.server.requests_created","service.name"="api","http.request.method"="GET",code="200"} 1700000000.0
# TYPE "odd\"name\\" gauge
{"odd\"name\\"} 1.0
# TYPE plain gauge
# HELP plain Classic.
plain 2.0
# TYPE "rpc.duration_seconds" histogram
# UNIT "rpc.duration_seconds" seconds
# HELP "rpc.duration_seconds" RPC\nlatency.
{"rpc.duration_seconds_bucket","service.name"="api",le="0.5"} 1
{"rpc.duration_seconds_bucket","service.name"="api",le="1.0"} 1
{"rpc.duration_seconds_bucket","service.name"="api",le="+Inf"} 1
{"rpc.duration_seconds_sum","service.name"="api"} 0.25
{"rpc.duration_seconds_count","service.name"="api"} 1
{"rpc.duration_seconds_created","service.name"="api"} 1700000000.0
# TYPE temp gauge
temp{"a:b"="x"} 1.0
# TYPE "花火" gauge
{"花火"} 1.0
# EOF
`},
		{"protobuf", escapeNone, `http.server.requests_total type=0 "Requests \"handled\"."
  {service.name=api,http.request.method=GET,code=200} counter 3 created=1700000000.000000000
odd"name\ type=1 ""
  {} gauge 1 created=-
plain type=1 "Classic."
  {} gauge 2 created=-
rpc.duration_seconds type=4 "RPC\nlatency." unit=seconds
  {service.name=api} histogram count=1 sum=0.25 buckets=[0.5:1 1:1] created=1700000000.000000000
temp type=1 ""
  {a:b=x} gauge 1 created=-
花火 type=1 ""
  {} gauge 1 created=-
`},
	} {
		t.Run(tc.format+"/"+tc.esc.String(), func(t *testing.T) {
			var got string
			switch tc.format {
			case "text":
				got = string(r.appendTextEscaped(nil, tc.esc))
			case "OpenMetrics":
				got = string(r.appendOpenMetricsEscaped(nil, true, tc.esc))
				if err := checkOpenMetrics(got); err != nil {
					t.Error(err)
				}
				plain := string(r.appendOpenMetricsEscaped(nil, false, tc.esc))
				if err := checkOpenMetrics(plain); err != nil {
					t.Errorf("without created samples: %v", err)
				}
				if strings.Contains(plain, "_created") {
					t.Errorf("without created samples, got:\n%s", plain)
				}
			case "protobuf":
				got = renderProto(decodeProto(t, r.appendProtoEscaped(nil, tc.esc)))
			}
			if got != tc.want {
				t.Errorf("got:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
	if got := r.AppendText(nil); string(got) != string(r.appendTextEscaped(nil, escapeUnderscores)) {
		t.Errorf("AppendText doesn't escape with underscores:\n%s", got)
	}
}

// benchUTF8Registry returns the registry of BenchmarkAppendText with UTF-8
// names: 200 counter series and 20 histograms with the default buckets,
// whose metric and label names have dots.
func benchUTF8Registry() *Registry {
	r := NewRegistry(WithUTF8Names())
	cv := Must(r.Scope().CounterVec("rpc.server.requests_total", "Requests.", []string{"rpc.method", "rpc.code"}))
	for i := range 200 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/4), fmt.Sprint(i%4)).Add(uint64(i))
	}
	hv := Must(r.Scope().HistogramVec("rpc.server.duration", "Latency.", []string{"rpc.method"}, DefaultBuckets()))
	for i := range 20 {
		hv.With(fmt.Sprintf("/svc/Method%d", i)).Observe(float64(i) / 10)
	}
	return r
}

// BenchmarkAppendUTF8 scrapes the registry of benchUTF8Registry in each
// format, with its names quoted (Quoted) or escaped with underscores
// (Underscores, what scrapers without UTF-8 support get) or values.
func BenchmarkAppendUTF8(b *testing.B) {
	r := benchUTF8Registry()
	for _, f := range []struct {
		name   string
		append func(b []byte, esc escaping) []byte
	}{
		{"Text", r.appendTextEscaped},
		{"OpenMetrics", func(b []byte, esc escaping) []byte { return r.appendOpenMetricsEscaped(b, false, esc) }},
		{"Proto", r.appendProtoEscaped},
	} {
		for _, e := range []struct {
			name string
			esc  escaping
		}{{"Quoted", escapeNone}, {"Underscores", escapeUnderscores}, {"Values", escapeValues}} {
			b.Run(f.name+e.name, func(b *testing.B) {
				buf := f.append(nil, e.esc)
				b.SetBytes(int64(len(buf)))
				b.ReportAllocs()
				for b.Loop() {
					buf = f.append(buf[:0], e.esc)
				}
			})
		}
	}
}

// BenchmarkHandlerUTF8 serves the registry of benchUTF8Registry to
// Prometheus 3's Accept header, which asks for UTF-8 names, and to
// Prometheus 2's, which gets them escaped with underscores.
func BenchmarkHandlerUTF8(b *testing.B) {
	r := benchUTF8Registry()
	h := r.Handler()
	for _, tc := range []struct{ name, accept string }{
		{"Prometheus3", acceptPrometheus3},
		{"Prometheus2", acceptPrometheus2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			req.Header.Set("Accept", tc.accept)
			w := &headerWriter{header: make(http.Header)}
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				h.ServeHTTP(w, req)
			}
		})
	}
}

// TestUTF8Units checks that OpenMetrics output with units stays valid in
// every escaping scheme: dots and values double underscores, so an escaped
// name may no longer end with its unit, and its family then has no # UNIT
// line, while the names that still end with it keep theirs.
func TestUTF8Units(t *testing.T) {
	r := NewRegistry(WithUTF8Names())
	Must(r.Scope().FloatCounter("cpu.time_seconds_total", "", WithUnit("seconds"))).Add(1)
	Must(r.Scope().Gauge("cache.size_kilo_bytes", "", WithUnit("kilo_bytes"))).Set(1)
	Must(r.Scope().Histogram("rpc.duration_seconds", "", nil, WithUnit("seconds"))).Observe(1)
	for esc := range numEscapings {
		om := string(r.appendOpenMetricsEscaped(nil, false, esc))
		if err := checkOpenMetrics(om); err != nil {
			t.Errorf("OpenMetrics with %v: %v\n%s", esc, err, om)
		}
		om2 := string(r.appendOpenMetrics2(nil, esc))
		if err := checkOpenMetrics2(om2); err != nil {
			t.Errorf("OpenMetrics 2.0 with %v: %v\n%s", esc, err, om2)
		}
		units := strings.Count(om, "# UNIT ")
		if want := map[escaping]int{escapeNone: 3, escapeUnderscores: 3, escapeDots: 1, escapeValues: 1}[esc]; units != want {
			t.Errorf("OpenMetrics with %v has %d # UNIT lines, want %d:\n%s", esc, units, want, om)
		}
		if units2 := strings.Count(om2, "# UNIT "); units2 != 3 {
			t.Errorf("OpenMetrics 2.0 with %v has %d # UNIT lines, want 3:\n%s", esc, units2, om2)
		}
	}
}
