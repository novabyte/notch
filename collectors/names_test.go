// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"context"
	"errors"
	"go/version"
	"os"
	"path"
	"runtime"
	rtmetrics "runtime/metrics"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// clientGolangName returns the name the Prometheus Go client gives a
// runtime metric: a copy of RuntimeMetricsToProm in its
// prometheus/internal/go_runtime_metrics.go, joined as BuildFQName joins
// it. ok is false if the client leaves the metric out.
func clientGolangName(d *rtmetrics.Description) (name string, ok bool) {
	key, unit, ok := strings.Cut(d.Name, ":")
	if !ok || key == "" {
		return "", false
	}
	subsystem := path.Dir(key[1:])
	name = path.Base(key)
	subsystem = strings.ReplaceAll(subsystem, "/", "_")
	subsystem = strings.ReplaceAll(subsystem, "-", "_")
	unit = strings.ReplaceAll(unit, "-", "_")
	unit = strings.ReplaceAll(unit, "*", "_")
	unit = strings.ReplaceAll(unit, "/", "_per_")
	name = strings.ReplaceAll(name, "-", "_")
	name += "_" + unit
	if d.Cumulative && d.Kind != rtmetrics.KindFloat64Histogram {
		name += "_total"
	}
	name = "go_" + subsystem + "_" + name
	for i, r := range name {
		if valid := otlpWordRune(r) && (r > '9' || i > 0) || r == '_'; !valid {
			return "", false
		}
	}
	return name, true
}

// TestGoMetricNameClientGolang checks that the Go runtime collector names
// every runtime metric as the Prometheus Go client does (with
// collectors.MetricsAll), so dashboards built for it work.
func TestGoMetricNameClientGolang(t *testing.T) {
	for _, d := range rtmetrics.All() {
		if d.Kind != rtmetrics.KindUint64 && d.Kind != rtmetrics.KindFloat64 && d.Kind != rtmetrics.KindFloat64Histogram {
			continue
		}
		want, ok := clientGolangName(&d)
		if !ok {
			continue
		}
		if got, _ := goMetricName(d.Name, d.Cumulative && d.Kind != rtmetrics.KindFloat64Histogram); got != want {
			t.Errorf("%s: %s, client_golang names it %s", d.Name, got, want)
		}
	}
}

// otlpName returns the name Prometheus stores for a metric it receives
// over OTLP with its default translation strategy,
// UnderscoreEscapingWithSuffixes: a copy of normalizeName in
// github.com/prometheus/otlptranslator (metric_namer.go), for classic names.
// unit is the word otlptranslator maps the UCUM unit the otlp package sends
// back to, which is the family's unit for seconds (s) and bytes (By).
func otlpName(name string, kind link.Kind, unit string) string {
	tokens := strings.FieldsFunc(name, func(r rune) bool { return !otlpWordRune(r) })
	if unit != "" && !slices.Contains(tokens, unit) {
		tokens = append(tokens, unit)
	}
	if kind == link.Counter || kind == link.FloatCounter {
		tokens = append(slices.DeleteFunc(tokens, func(s string) bool { return s == "total" }), "total")
	}
	return strings.Join(tokens, "_")
}

// otlpWordRune reports whether otlptranslator keeps r in a word of a
// name: an ASCII letter, digit or colon.
func otlpWordRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == ':'
}

// otlpNameUTF8 is otlpName for the strategy NoUTF8EscapingWithSuffixes: a
// copy of buildMetricName in otlptranslator.
func otlpNameUTF8(name string, kind link.Kind, unit string) string {
	counter := kind == link.Counter || kind == link.FloatCounter
	if counter && strings.HasSuffix(name, "_total") && len(name) > len("_total") {
		name = name[:len(name)-len("_total")]
	}
	if unit != "" && !strings.HasSuffix(name, unit) {
		name += "_" + unit
	}
	if counter {
		name += "_total"
	}
	return name
}

// TestOTLPNames checks which names of the collectors' metrics Prometheus
// changes when it receives them over OTLP with its default translation,
// which drops every total word of a counter's name before it appends
// _total. They're the Prometheus Go client's names for runtime metrics
// whose path has a total element, which the collector keeps for
// dashboards built for the client. Renaming a metric, or adding one, that
// changes there is a decision to document in the collectors and otlp
// packages.
//
// The runtime metrics come with the Go release, and a new release may add
// a counter whose path has a total element. So the names of runtime
// metrics are checked strictly only on the release the go directive of
// the module's go.mod declares, which CI tests: on another release, a
// runtime metric's name that changes but isn't listed, or a listed one
// that's missing or changes otherwise, is logged rather than failing the
// test. The names of the other metrics, including the go_memstats_ ones,
// go_threads and go_info, don't depend on the release and are checked
// strictly on every one.
func TestOTLPNames(t *testing.T) {
	// The names of runtime metrics that change.
	want := map[string]string{
		"go_cpu_classes_gc_total_cpu_seconds_total":       "go_cpu_classes_gc_cpu_seconds_total",
		"go_cpu_classes_scavenge_total_cpu_seconds_total": "go_cpu_classes_scavenge_cpu_seconds_total",
		"go_cpu_classes_total_cpu_seconds_total":          "go_cpu_classes_cpu_seconds_total",
		"go_gc_cycles_total_gc_cycles_total":              "go_gc_cycles_gc_cycles_total",
		"go_sync_mutex_wait_total_seconds_total":          "go_sync_mutex_wait_seconds_total",
	}

	r := notch.NewRegistry()
	for _, err := range []error{
		RegisterGo(r.Scope()),
		RegisterGoRuntimeMetrics(r.Scope()),
		registerCgroupAt(r.Scope(), cgroupFixture(t)),
		registerDB(r.Scope().Tagged(notch.Labels{"db_name": "main"}), newTestDB(t)),
		RegisterBuildInfo(r.Scope()),
		RegisterSelf(r.Scope()),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := RegisterProcess(r.Scope()); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	// A family with a full cap and an idle timeout, so every self metric
	// has a series.
	vec := notch.Must(r.Scope().CounterVec("test_requests_total", "Requests.", []string{"path"}, notch.WithMaxSeries(1), notch.WithIdleTimeout(time.Hour)))
	vec.With("/a").Inc()
	vec.With("/b").Inc()

	mod, running := goModRelease(t), version.Lang(strings.Fields(runtime.Version())[0])
	strict := mod == running
	t.Logf("go.mod declares %s, running %s: runtime metrics' names checked strictly: %v", mod, runtime.Version(), strict)
	runtimeNames := goRuntimeNames()
	report := func(name string) func(format string, args ...any) {
		if !strict && runtimeNames[name] {
			return t.Logf
		}
		return t.Errorf
	}

	var v familyVisitor
	link.Collect(context.Background(), r, &v, new(link.Family), new(link.Series))
	delete(v.families, "test_requests_total")
	for _, name := range []string{"cgroup_pressure_io_stalled_seconds_total", "go_sql_wait_count_total", "go_build_info", "notch_series_expired_total", "go_info"} {
		if _, ok := v.families[name]; !ok {
			t.Fatalf("no family %s", name)
		}
	}
	for name, f := range v.families {
		if f.Unit != "" && f.Unit != "seconds" && f.Unit != "bytes" {
			t.Fatalf("%s has the unit %q, which otlpName doesn't know", name, f.Unit)
		}
		if got := otlpNameUTF8(name, f.Kind, f.Unit); got != name {
			report(name)("%s arrives over OTLP as %s with NoUTF8EscapingWithSuffixes", name, got)
		}
		got := otlpName(name, f.Kind, f.Unit)
		if w, ok := want[name]; ok {
			if got != w {
				report(name)("%s arrives over OTLP as %s, want %s", name, got, w)
			}
			delete(want, name)
		} else if got != name {
			report(name)("%s arrives over OTLP as %s", name, got)
		}
	}
	for name := range want {
		if strict {
			t.Errorf("no family %s", name)
		} else {
			t.Logf("no family %s", name)
		}
	}
}

// goModRelease returns the Go release the go directive of the module's
// go.mod declares, such as go1.26.
func goModRelease(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(b)) {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "go" {
			if lang := version.Lang("go" + f[1]); lang != "" {
				return lang
			}
			t.Fatalf("go.mod: invalid go directive %q", strings.TrimSpace(line))
		}
	}
	t.Fatal("go.mod has no go directive")
	return ""
}

// goRuntimeNames returns the names the Go runtime collector can give the
// runtime metrics of the running release.
func goRuntimeNames() map[string]bool {
	names := make(map[string]bool)
	for _, d := range rtmetrics.All() {
		if name, ok := goMetricName(d.Name, d.Cumulative && d.Kind != rtmetrics.KindFloat64Histogram); ok {
			names[name] = true
		}
	}
	return names
}
