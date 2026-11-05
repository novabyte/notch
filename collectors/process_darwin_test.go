// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !ios

package collectors

import (
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/novabyte/notch"
)

// fallbackProcessReaders returns no reader: macOS has one way to count the
// descriptors.
func fallbackProcessReaders() []processReader {
	return nil
}

func TestProcInfoSizes(t *testing.T) {
	// The sizes of struct proc_bsdinfo and struct proc_taskinfo.
	if n := unsafe.Sizeof(procBSDInfo{}); n != 136 {
		t.Errorf("procBSDInfo is %d bytes, want 136", n)
	}
	if n := unsafe.Sizeof(procTaskInfo{}); n != 96 {
		t.Errorf("procTaskInfo is %d bytes, want 96", n)
	}
}

// TestProcInfoFds checks that the count of the descriptors proc_info lists
// grows its buffer until the list fits, and counts those probeOpenFds
// finds.
func TestProcInfoFds(t *testing.T) {
	runtime.GC()
	for try := 1; ; try++ {
		before := probeOpenFds(t)
		r := processReader{fds: make([]byte, procFdInfoSize)}
		n, ok := r.openFds()
		if probeOpenFds(t) != before {
			if try == 100 {
				t.Fatal("the open descriptors changed during every count")
			}
			continue
		}
		if !ok || n != before || len(r.fds) <= n*procFdInfoSize {
			t.Errorf("openFds = %d, %v, with %d bytes, want %d", n, ok, len(r.fds), before)
		}
		return
	}
}

// TestProcessCollectorPs checks the memory sizes and the start time
// against ps, which reads the sizes from proc_info too, in KiB, and the
// start time, to the second, from sysctl.
func TestProcessCollectorPs(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("ps", "-o", "rss=,vsz=,lstart=", "-p", strconv.Itoa(os.Getpid()))
	cmd.Env = append(os.Environ(), "LC_ALL=C", "TZ=UTC")
	before := scrapeSamples(t, r)
	b, err := cmd.Output()
	if err != nil {
		t.Skipf("ps: %v", err)
	}
	after := scrapeSamples(t, r)
	fields := strings.Fields(string(b))
	if len(fields) != 7 {
		t.Fatalf("ps wrote %q", b)
	}
	for i, name := range []string{"process_resident_memory_bytes", "process_virtual_memory_bytes"} {
		var kib float64
		if kib, err = strconv.ParseFloat(fields[i], 64); err != nil {
			t.Fatalf("ps wrote %q: %v", b, err)
		}
		lo, hi := before.value(t, name), after.value(t, name)
		lo, hi = min(lo, hi), max(lo, hi)
		if ps := kib * 1024; ps < 0.9*lo || ps > 1.1*hi {
			t.Errorf("%s from %v to %v, ps %v", name, lo, hi, ps)
		}
	}
	lstart, err := time.Parse("Mon Jan _2 15:04:05 2006", strings.Join(fields[2:], " "))
	if err != nil {
		t.Fatalf("ps wrote %q: %v", b, err)
	}
	if d := after.value(t, "process_start_time_seconds") - float64(lstart.Unix()); d < 0 || d >= 1 {
		t.Errorf("process_start_time_seconds is %vs after ps' start time %v", d, lstart)
	}
}
