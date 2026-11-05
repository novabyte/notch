// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/notchtest"
)

// createdVisitor records the start of the first series of each counter and
// histogram family a scrape reads, the time of its _created sample and its
// OTLP start time, and the families without a start (link.Family.NoStart).
type createdVisitor struct {
	epoch   time.Time
	family  link.Family
	created map[string]time.Time
	noStart map[string]bool
}

func (v *createdVisitor) Family(*link.Family) {}

func (v *createdVisitor) Series(s *link.Series) {
	switch {
	case v.family.Kind == link.Gauge:
	case v.family.NoStart:
		v.noStart[v.family.Name] = true
	case v.created[v.family.Name].IsZero():
		v.created[v.family.Name] = v.epoch.Add(s.Created)
	}
}

// TestCollectorCreatedTimes checks that the counters and histograms of the
// Go runtime and process collectors start exactly when the process did, in
// nanoseconds, and where process_start_time_seconds is reported, at the
// same float seconds and milliseconds as Prometheus reads it and their
// _created samples, which OpenMetrics writes as exact decimal seconds.
// The counters of the cgroup and database/sql collectors have no start,
// since their totals may predate the process or the registration: no
// _created samples, created timestamps or start times.
func TestCollectorCreatedTimes(t *testing.T) {
	dir := t.TempDir()
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":       "usage_usec 2500000\nnr_periods 120\n",
		"memory.current": "104857600\n",
	})
	r := notch.NewRegistry()
	if err := RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := RegisterGoRuntimeMetrics(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := RegisterProcess(r.Scope()); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	if err := registerCgroupAt(r.Scope(), dir); err != nil {
		t.Fatal(err)
	}
	if err := registerDB(r.Scope(), newTestDB(t)); err != nil {
		t.Fatal(err)
	}
	epoch, _ := link.Clock(r)
	v := &createdVisitor{epoch: epoch, created: make(map[string]time.Time), noStart: make(map[string]bool)}
	link.Collect(context.Background(), r, v, &v.family, new(link.Series))

	start, fromSystem := processStartTime()
	startSeconds, err := notchtest.Value(r, "process_start_time_seconds", nil)
	if reported := err == nil; reported != fromSystem {
		t.Errorf("process_start_time_seconds reported %v, process start from the system %v", reported, fromSystem)
	}
	n := 0
	noStart := func(name string) bool {
		return strings.HasPrefix(name, "cgroup_") || strings.HasPrefix(name, "go_sql_")
	}
	for name := range v.noStart {
		if !noStart(name) {
			t.Errorf("%s has no start", name)
		}
	}
	for name, created := range v.created {
		if noStart(name) {
			t.Errorf("%s starts at %v, want no start", name, created)
			continue
		}
		n++
		ns := created.UnixNano()
		if ns != start.UnixNano() {
			t.Errorf("%s starts at %d ns, want the process start %d ns", name, ns, start.UnixNano())
		}
		if fromSystem {
			f, err := strconv.ParseFloat(fmt.Sprintf("%d.%09d", ns/1e9, ns%1e9), 64)
			if err != nil {
				t.Fatal(err)
			}
			if f != startSeconds || int64(f*1000) != int64(startSeconds*1000) {
				t.Errorf("%s starts at %v (%d ms), process_start_time_seconds %v (%d ms)", name, f, int64(f*1000), startSeconds, int64(startSeconds*1000))
			}
		}
	}
	for _, name := range []string{"go_memstats_alloc_bytes_total", "go_sched_latencies_seconds"} {
		if _, ok := v.created[name]; !ok {
			t.Errorf("no %s", name)
		}
	}
	for _, name := range []string{"cgroup_cpu_usage_seconds_total", "cgroup_cpu_periods_total", "go_sql_wait_count_total", "go_sql_wait_duration_seconds_total", "go_sql_max_lifetime_closed_total"} {
		if !v.noStart[name] {
			t.Errorf("no %s without a start", name)
		}
	}
	if n < 10 {
		t.Errorf("%d counters and histograms start with the process", n)
	}
}
