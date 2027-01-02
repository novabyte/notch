// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"database/sql"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
)

// seriesOf returns out, a scrape in the text format, without the samples'
// values.
func seriesOf(out string) string {
	var b strings.Builder
	for line := range strings.Lines(out) {
		if !strings.HasPrefix(line, "#") {
			line = line[:strings.LastIndexByte(line, ' ')] + "\n"
		}
		b.WriteString(line)
	}
	return b.String()
}

// TestRegisterNilScope checks that all 7 Register functions return an error
// wrapping notch.ErrInvalid for a nil scope, rather than panicking, even
// where the collector is unsupported on the current OS.
func TestRegisterNilScope(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	for _, tc := range []struct {
		name     string
		register func() error
	}{
		{"RegisterGo", func() error { return RegisterGo(nil) }},
		{"RegisterGoRuntimeMetrics", func() error { return RegisterGoRuntimeMetrics(nil) }},
		{"RegisterBuildInfo", func() error { return RegisterBuildInfo(nil) }},
		{"RegisterProcess", func() error { return RegisterProcess(nil) }},
		{"RegisterCgroup", func() error { return RegisterCgroup(nil) }},
		{"RegisterDB", func() error { return registerDB(nil, db) }},
		{"RegisterDB with a nil pool", func() error { return registerDB(nil, nil) }},
		{"RegisterSelf", func() error { return RegisterSelf(nil) }},
		{"RegisterDefaults", func() error { return RegisterDefaults(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.register(); !errors.Is(err, notch.ErrInvalid) {
				t.Errorf("%s: %v, want ErrInvalid", tc.name, err)
			}
		})
	}
}

// TestRegisterAgain checks that registering each of the 7 collectors again
// in the same scope is idempotent: it returns nil and scrapes have the same
// series. Registering a pool again returns the remove function of its first
// registration.
func TestRegisterAgain(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	dir := cgroupFixture(t)
	for _, tc := range []struct {
		name            string
		register, again func(*notch.Scope) (remove func(), err error)
	}{
		{
			"Go",
			func(s *notch.Scope) (func(), error) { return nil, RegisterGo(s) },
			func(s *notch.Scope) (func(), error) { return nil, RegisterGo(s) },
		},
		{
			"GoRuntimeMetrics",
			func(s *notch.Scope) (func(), error) { return nil, RegisterGoRuntimeMetrics(s) },
			func(s *notch.Scope) (func(), error) { return nil, RegisterGoRuntimeMetrics(s) },
		},
		{
			"BuildInfo",
			func(s *notch.Scope) (func(), error) { return nil, RegisterBuildInfo(s) },
			func(s *notch.Scope) (func(), error) { return nil, RegisterBuildInfo(s) },
		},
		{
			"Process",
			func(s *notch.Scope) (func(), error) { return nil, RegisterProcess(s) },
			func(s *notch.Scope) (func(), error) { return nil, RegisterProcess(s) },
		},
		{
			"Cgroup",
			func(s *notch.Scope) (func(), error) { return nil, registerCgroupAt(s, dir) },
			// RegisterCgroup finds the collector in s before it looks for
			// the process's cgroup.
			func(s *notch.Scope) (func(), error) { return nil, RegisterCgroup(s) },
		},
		{
			"DB",
			func(s *notch.Scope) (func(), error) { return RegisterDB(s, db) },
			func(s *notch.Scope) (func(), error) { return RegisterDB(s, db) },
		},
		{
			"Self",
			func(s *notch.Scope) (func(), error) { return nil, RegisterSelf(s) },
			func(s *notch.Scope) (func(), error) { return nil, RegisterSelf(s) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := notch.NewRegistry()
			remove, err := tc.register(r.Scope())
			if errors.Is(err, errors.ErrUnsupported) {
				t.Skip(err)
			}
			if err != nil {
				t.Fatal(err)
			}
			want := seriesOf(scrape(r))
			removeAgain, err := tc.again(r.Scope())
			if err != nil {
				t.Fatalf("second registration: %v", err)
			}
			if got := seriesOf(scrape(r)); got != want {
				t.Errorf("after a second registration: got\n%s\nwant\n%s", got, want)
			}
			if remove == nil {
				return
			}
			removeAgain()
			if out := scrape(r); out != "" {
				t.Errorf("after the second registration's remove:\n%s", out)
			}
			remove()
		})
	}
}

// TestDiscard checks that the collectors register nothing on a scope from
// notch.NewDiscard: their Register functions return nil without building
// anything, so their names stay free, the registry stays empty and it keeps
// no pool reachable.
func TestDiscard(t *testing.T) {
	d := notch.NewDiscard()
	s := d.Tagged(notch.Labels{"db_name": "main"})
	db, other := sql.OpenDB(testDriver{}), newTestDB(t)
	freed := make(chan struct{})
	runtime.AddCleanup(db, func(ch chan struct{}) { close(ch) }, freed)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"RegisterGo", RegisterGo(s)},
		{"RegisterGoRuntime", RegisterGoRuntimeMetrics(s)},
		{"RegisterProcess", RegisterProcess(s)},
		{"RegisterCgroup", RegisterCgroup(s)},
		{"RegisterBuildInfo", RegisterBuildInfo(s)},
		{"RegisterSelf", RegisterSelf(d)},
		{"RegisterDB", registerDB(s, db)},
		{"RegisterDB again", registerDB(s, other)},
	} {
		if tc.err != nil {
			t.Errorf("%s: %v", tc.name, tc.err)
		}
	}
	if _, err := RegisterDB(s, nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("RegisterDB with a nil pool: %v", err)
	}
	if _, err := s.Gauge("go_goroutines", "Not the collector's."); err != nil {
		t.Errorf("a gauge with a collector's name: %v", err)
	}
	if out := link.RegistryOf(d).(*notch.Registry).AppendText(nil); len(out) != 0 {
		t.Errorf("the registry wrote %q", out)
	}
	db.Close()
	waitFreed(t, freed, "NewDiscard's scope kept the pool reachable")
	runtime.KeepAlive(d)
}

func TestUnitOf(t *testing.T) {
	t.Parallel()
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

// TestCollectorConflict checks that a collector one of whose metrics
// conflicts with a metric already registered returns an ErrConflict and
// registers none of them: a metric with constant labels (go_info has the
// Go version), one without, and one of a collector with an owner.
func TestCollectorConflict(t *testing.T) {
	t.Parallel()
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
			t.Parallel()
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
	t.Parallel()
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

// maxProcessScrapeAllocs bounds the allocations of a scrape of the process
// collector. On Linux, opening /proc/self/stat with os.Open and either
// stat of /proc/self/fd or, before Linux 6.2, opening it allocate a few
// times. On Windows there are only system calls, so a scrape doesn't
// allocate.
func maxProcessScrapeAllocs() float64 {
	if runtime.GOOS == "linux" {
		return 5
	}
	return 0
}

// maxCgroupScrapeAllocs bounds the allocations of a scrape of the cgroup
// collector for cgroupFixture, which reads 9 files via os.Open (~3 allocs
// per file).
func maxCgroupScrapeAllocs() float64 {
	return 30
}

// TestCollectorAllocations checks the allocations of a scrape of each
// collector once its series exist: none for the Go runtime, self and
// database/sql collectors, and those of opening their files for the
// process and cgroup collectors.
func TestCollectorAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	for _, tc := range []struct {
		name     string
		max      float64
		register func(*testing.T, *notch.Scope) error
	}{
		{"Go", 0, func(_ *testing.T, s *notch.Scope) error {
			if err := RegisterGo(s); err != nil {
				return err
			}
			return RegisterGoRuntimeMetrics(s)
		}},
		{"Self", 0, func(_ *testing.T, s *notch.Scope) error {
			v := notch.Must(s.CounterVec("c_total", "", []string{"k"}, notch.WithMaxSeries(10), notch.WithIdleTimeout(time.Hour)))
			for _, k := range []string{"a", "b", "c"} {
				v.With(k).Inc()
			}
			notch.Must(s.GaugeVec("g", "", []string{"k"})).With("a").Set(1)
			return RegisterSelf(s)
		}},
		{"DB", 0, func(t *testing.T, s *notch.Scope) error {
			db := newTestDB(t)
			if err := registerDB(s.Tagged(notch.Labels{"db_name": "main"}), db); err != nil {
				return err
			}
			return db.Ping()
		}},
		{"Process", maxProcessScrapeAllocs(), func(_ *testing.T, s *notch.Scope) error {
			return RegisterProcess(s)
		}},
		{"Cgroup", maxCgroupScrapeAllocs(), func(t *testing.T, s *notch.Scope) error {
			if runtime.GOOS == "windows" {
				t.Skip("opening a file allocates more on Windows, where the collector doesn't run")
			}
			return registerCgroupAt(s, cgroupFixture(t))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := notch.NewRegistry()
			err := tc.register(t, r.Scope())
			if errors.Is(err, errors.ErrUnsupported) {
				t.Skip(err)
			}
			if err != nil {
				t.Fatal(err)
			}
			buf := r.AppendText(nil)
			buf = r.AppendText(buf[:0])
			n := testing.AllocsPerRun(100, func() { buf = r.AppendText(buf[:0]) })
			t.Logf("%s: %v allocations per scrape, %d bytes", runtime.GOOS, n, len(buf))
			if n > tc.max {
				t.Errorf("scrape: %v allocations, want at most %v", n, tc.max)
			}
		})
	}
}
