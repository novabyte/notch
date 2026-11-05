// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux || (darwin && !ios) || windows

package collectors

import (
	"math"
	"math/big"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

func TestProcessCollector(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	// Registering a metric again returns it, so its value can be read
	// before the first scrape.
	if v := notch.Must(r.Scope().Gauge("process_max_fds", helpProcessMaxFds)).Value(); !(v > 0) {
		t.Errorf("process_max_fds = %v before the first scrape", v)
	}
	if v := notch.Must(r.Scope().Gauge("process_start_time_seconds", helpProcessStart, notch.WithUnit("seconds"))).Value(); !(v > 0) {
		t.Errorf("process_start_time_seconds = %v before the first scrape", v)
	}
	out := scrape(r)
	want := []string{
		"# HELP process_cpu_seconds_total Total user and system CPU time spent in seconds.\n# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total ",
		"# HELP process_max_fds Maximum number of open file descriptors.\n# TYPE process_max_fds gauge\nprocess_max_fds ",
		"# HELP process_open_fds Number of open file descriptors.\n# TYPE process_open_fds gauge\nprocess_open_fds ",
		"# HELP process_virtual_memory_bytes Virtual memory size in bytes.\n# TYPE process_virtual_memory_bytes gauge\nprocess_virtual_memory_bytes ",
		"# HELP process_resident_memory_bytes Resident memory size in bytes.\n# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes ",
		"# HELP process_start_time_seconds Start time of the process since unix epoch in seconds.\n# TYPE process_start_time_seconds gauge\nprocess_start_time_seconds ",
	}
	hasVirtMax := runtime.GOOS != "windows"
	if hasVirtMax {
		want = append(want, "# HELP process_virtual_memory_max_bytes Maximum amount of virtual memory available in bytes.\n# TYPE process_virtual_memory_max_bytes gauge\nprocess_virtual_memory_max_bytes ")
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("output lacks %q:\n%s", w, out)
		}
	}
	if !hasVirtMax && strings.Contains(out, "process_virtual_memory_max_bytes") {
		t.Errorf("address space limit reported on %s", runtime.GOOS)
	}

	vals := scrapeSamples(t, r)
	if v := vals.value(t, "process_max_fds"); !(v > 0) {
		t.Errorf("process_max_fds = %v", v)
	}
	if v := vals.value(t, "process_resident_memory_bytes"); v < 1<<20 {
		t.Errorf("process_resident_memory_bytes = %v", v)
	}
	if v := vals.value(t, "process_virtual_memory_bytes"); v < 1<<20 {
		t.Errorf("process_virtual_memory_bytes = %v", v)
	}
	if hasVirtMax {
		if v := vals.value(t, "process_virtual_memory_max_bytes"); !(v > 0) {
			t.Errorf("process_virtual_memory_max_bytes = %v", v)
		}
	}

	// CPU time goes up with work.
	cpu := vals.value(t, "process_cpu_seconds_total")
	for start := time.Now(); time.Since(start) < 50*time.Millisecond; {
		_ = math.Sqrt(float64(start.UnixNano()))
	}
	if v := scrapeSamples(t, r).value(t, "process_cpu_seconds_total"); v <= cpu {
		t.Errorf("process_cpu_seconds_total went from %v to %v after 50ms of work", cpu, v)
	}

	// Opening files shows in the count. On Windows it counts the runtime's
	// handles too, which may change during a try, so it gets several.
	tries := 1
	if runtime.GOOS == "windows" {
		tries = 100
	}
	for try := 1; ; try++ {
		before := scrapeSamples(t, r).value(t, "process_open_fds")
		var files []*os.File
		for range 3 {
			f, err := os.Open(os.Args[0])
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		after := scrapeSamples(t, r).value(t, "process_open_fds")
		for _, f := range files {
			f.Close()
		}
		if after == before+3 {
			break
		}
		if try == tries {
			t.Errorf("process_open_fds went from %v to %v after opening 3 files (try %d)", before, after, try)
			break
		}
	}
}

// TestProcessCollectorMemory checks that memory the process maps and
// writes shows in process_virtual_memory_bytes and
// process_resident_memory_bytes.
func TestProcessCollectorMemory(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	out := scrapeSamples(t, r)
	virtual := out.value(t, "process_virtual_memory_bytes")
	resident := out.value(t, "process_resident_memory_bytes")
	const size = 64 << 20
	mapMemory(t, size)
	out = scrapeSamples(t, r)
	if v := out.value(t, "process_virtual_memory_bytes"); v < virtual+size/2 {
		t.Errorf("process_virtual_memory_bytes went from %v to %v after mapping %d bytes", virtual, v, size)
	}
	if v := out.value(t, "process_resident_memory_bytes"); v < resident+size/2 {
		t.Errorf("process_resident_memory_bytes went from %v to %v after writing %d bytes", resident, v, size)
	}
}

// TestProcessStartTime checks that the process start is read from the
// system, in whole microseconds, shortly before the package was
// initialized, and that process_start_time_seconds is the float64 nearest
// to it.
func TestProcessStartTime(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	got := scrapeSamples(t, r).value(t, "process_start_time_seconds")
	start, fromSystem := processStartTime()
	if !fromSystem {
		t.Fatalf("process start %v isn't from the system", start)
	}
	if want, _ := new(big.Rat).SetFrac64(start.UnixNano(), 1e9).Float64(); got != want {
		t.Errorf("process_start_time_seconds %v, want %v, the process start %v", got, want, start)
	}
	if start.UnixNano()%1e3 != 0 {
		t.Errorf("process start %v isn't in whole microseconds", start)
	}
	// The package is initialized after the process starts, shortly after.
	if start.After(initTime.Add(time.Second)) || initTime.Sub(start) > time.Hour {
		t.Errorf("process start %v, package initialized %v", start, initTime)
	}
}
