// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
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

// TestRegisterNilScope checks that the Register functions return an error
// wrapping notch.ErrInvalid for a nil scope, rather than panicking, also
// where the collector is unsupported (RegisterCgroup on macOS and Windows).
func TestRegisterNilScope(t *testing.T) {
	db := newTestDB(t)
	for _, tc := range []struct {
		name     string
		register func() error
	}{
		{"RegisterCgroup", func() error { return RegisterCgroup(nil) }},
		{"RegisterDB", func() error { return registerDB(nil, db) }},
		{"RegisterDB with a nil pool", func() error { return registerDB(nil, nil) }},
	} {
		if err := tc.register(); !errors.Is(err, notch.ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", tc.name, err)
		}
	}
}

// TestRegisterAgain checks that registering a collector again in the same
// scope does nothing: it returns nil, and scrapes have the same series.
// Registering a pool again returns the remove function of its first
// registration.
func TestRegisterAgain(t *testing.T) {
	db := newTestDB(t)
	dir := cgroupFixture(t)
	for _, tc := range []struct {
		name            string
		register, again func(*notch.Scope) (remove func(), err error)
	}{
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := notch.NewRegistry()
			remove, err := tc.register(r.Scope())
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

// maxProcessScrapeAllocs bounds the allocations of a scrape of the process
// collector. On Linux, opening /proc/self/stat and either stat of
// /proc/self/fd or, before Linux 6.2, opening it allocate their paths. On
// macOS and Windows there are only system calls, so a scrape doesn't
// allocate.
func maxProcessScrapeAllocs() float64 {
	if runtime.GOOS == "linux" {
		return 2
	}
	return 0
}

// maxCgroupScrapeAllocs bounds the allocations of a scrape of the cgroup
// collector for cgroupFixture, which reads 9 files. On Linux and macOS
// opening a file allocates its path; elsewhere it allocates about 3 times.
func maxCgroupScrapeAllocs() float64 {
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		return 9
	}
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
