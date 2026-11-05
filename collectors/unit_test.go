// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

func TestUnitOf(t *testing.T) {
	for _, tc := range []struct {
		kind       link.Kind
		name, want string
	}{
		{link.FloatCounter, "process_cpu_seconds_total", "seconds"},
		{link.Counter, "go_gc_heap_allocs_bytes_total", "bytes"},
		{link.Counter, "go_cpu_classes_gc_mark_assist_cpu_seconds_total", "seconds"},
		{link.Gauge, "process_resident_memory_bytes", "bytes"},
		{link.Gauge, "process_start_time_seconds", "seconds"},
		{link.Histogram, "go_sched_latencies_seconds", "seconds"},
		{link.Gauge, "go_goroutines", ""},
		{link.Gauge, "cgroup_cpu_limit_cores", ""},
		{link.Counter, "cgroup_cpu_periods_total", ""},
		{link.Gauge, "x_seconds_total", ""},
		{link.Gauge, "bytes", ""},
		{link.Gauge, "x_megabytes", ""},
	} {
		if got := unitOf(tc.kind, tc.name); got != tc.want {
			t.Errorf("unitOf(%v, %q) = %q, want %q", tc.kind, tc.name, got, tc.want)
		}
	}
}

// unitVisitor records the kind and unit of each family.
type unitVisitor struct {
	units map[string]familyUnit
}

type familyUnit struct {
	kind link.Kind
	unit string
}

func (v *unitVisitor) Family(f *link.Family) {
	if v.units == nil {
		v.units = make(map[string]familyUnit)
	}
	v.units[f.Name] = familyUnit{f.Kind, f.Unit}
}

func (v *unitVisitor) Series(*link.Series) {}

// TestCollectorConflict checks that a collector one of whose metrics
// conflicts with a metric already registered returns an ErrConflict and
// registers none of them: a metric with constant labels (go_info has the
// Go version), one without, and one of a collector with an owner.
func TestCollectorConflict(t *testing.T) {
	for _, tc := range []struct {
		name, metric string
		register     func(*testing.T, *notch.Scope) error
	}{
		{"Go", "go_info", func(_ *testing.T, s *notch.Scope) error { return RegisterGo(s) }},
		{"Cgroup", "cgroup_memory_usage_bytes", func(t *testing.T, s *notch.Scope) error {
			return registerCgroupAt(s, cgroupFixture(t))
		}},
		{"DB", "go_sql_open_connections", func(t *testing.T, s *notch.Scope) error {
			return registerDB(s, newTestDB(t))
		}},
	} {
		t.Run(tc.name+"/"+tc.metric, func(t *testing.T) {
			r := notch.NewRegistry()
			notch.Must(r.Scope().Gauge(tc.metric, "Mine.")).Set(5)
			if err := tc.register(t, r.Scope()); !errors.Is(err, notch.ErrConflict) {
				t.Fatalf("got %v, want ErrConflict", err)
			}
			want := "# HELP " + tc.metric + " Mine.\n# TYPE " + tc.metric + " gauge\n" + tc.metric + " 5\n"
			if got := scrape(r); got != want {
				t.Errorf("a failed registration left metrics: got %q, want %q", got, want)
			}
		})
	}
}

// TestPlanUnknownDestination checks that a plan panics on a destination
// whose type register doesn't know, rather than leave it nil for the first
// update to panic on.
func TestPlanUnknownDestination(t *testing.T) {
	var p plan
	var dst *notch.IntGauge
	p.add(&dst, link.Metric{Kind: link.Gauge, Name: "g"})
	register := func(ms []link.Metric) ([]any, error) { return make([]any, len(ms)), nil }
	defer func() {
		if v := recover(); v == nil {
			t.Error("register didn't panic on a destination of an unknown type")
		}
	}()
	_ = p.register(register)
}
