// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux || (darwin && !ios)

package collectors

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"syscall"
	"testing"

	"github.com/novabyte/notch"
)

// mapMemory maps size bytes of anonymous memory, outside the Go heap, and
// writes to every page of it. The test unmaps it when it ends.
func mapMemory(t *testing.T, size int) {
	t.Helper()
	b, err := syscall.Mmap(-1, 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Munmap(b) })
	for i := 0; i < len(b); i += os.Getpagesize() {
		b[i] = 1
	}
}

// highestFd returns the highest descriptor the system's directory of the
// process's descriptors lists. It reads only the names: on macOS 26, Go
// 1.26 fails to stat the entry of a kqueue descriptor (go.dev/issue/80143).
func highestFd(t *testing.T) int {
	t.Helper()
	dir := "/dev/fd"
	if runtime.GOOS == "linux" {
		dir = "/proc/self/fd"
	}
	f, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	names, err := f.Readdirnames(-1)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	highest := 0
	for _, name := range names {
		if fd, err := strconv.Atoi(name); err == nil {
			highest = max(highest, fd)
		}
	}
	return highest
}

// probeOpenFds returns the number of open descriptors, which it finds with
// fstat, which fails with EBADF for a descriptor that isn't open.
func probeOpenFds(t *testing.T) int {
	t.Helper()
	n := 0
	var st syscall.Stat_t
	for fd := range highestFd(t) + 64 {
		if syscall.Fstat(fd, &st) != syscall.EBADF {
			n++
		}
	}
	return n
}

// TestProcessOpenFds checks process_open_fds against the descriptors
// probeOpenFds finds, with the cgroup collector reading its files in the
// same scrapes. Cleanups and finalizers of files that earlier tests left
// behind may close descriptors during a scrape, so a scrape counts only if
// the descriptors didn't change around it.
func TestProcessOpenFds(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	_ = RegisterCgroup(r.Scope())
	runtime.GC()
	for range 100 {
		before := probeOpenFds(t)
		got := scrapeSamples(t, r).value(t, "process_open_fds")
		if probeOpenFds(t) != before {
			continue
		}
		if want := float64(before); got != want {
			t.Errorf("process_open_fds = %v, want %v", got, want)
		}
		return
	}
	t.Fatal("the open descriptors changed during every scrape")
}

// TestProcessCollectorFdLimit checks the process collector at the
// descriptor limit, where a process that leaks descriptors ends up:
// process_open_fds is process_max_fds, whether the descriptors are counted
// without one or, before Linux 6.2, none is left to count them with. On
// Linux, the CPU time and memory sizes, which need a descriptor to read
// /proc/self/stat, aren't read.
func TestProcessCollectorFdLimit(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
	// The limit is above every open descriptor, so at the limit, every
	// descriptor below it is open, and none above.
	limit := uint64(highestFd(t) + 32)
	if limit > lim.Cur {
		t.Skipf("the descriptor limit is %d", lim.Cur)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: limit, Max: lim.Max}); err != nil {
		t.Skipf("lowering the descriptor limit: %v", err)
	}
	var fds []int
	t.Cleanup(func() {
		for _, fd := range fds {
			syscall.Close(fd)
		}
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
			t.Errorf("restoring the descriptor limit: %v", err)
		}
	})
	// fill opens descriptors until none is left, with system calls the
	// runtime's poller doesn't see, and reports whether it opened any.
	fill := func() bool {
		opened := false
		for {
			fd, err := syscall.Open(os.DevNull, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
			if err == syscall.EMFILE {
				return opened
			}
			if err != nil {
				t.Fatal(err)
			}
			fds = append(fds, fd)
			opened = true
		}
	}

	readers := fallbackProcessReaders()
	read := make([]processSample, len(readers))
	has := make([]processFields, len(readers))
	var vals samples
	// A descriptor closed during the reads, such as by the finalizer of a
	// file an earlier test left, makes them try again.
	for try := 1; ; try++ {
		fill()
		vals = scrapeSamples(t, r)
		for i := range readers {
			has[i] = readers[i].read(&read[i], processAll)
		}
		if !fill() {
			break
		}
		if try == 100 {
			t.Fatal("descriptors were closed during every try")
		}
	}
	// On Linux, open fails with EMFILE once every descriptor below the
	// limit is open, and the collector, unable to list them, reports the
	// limit. macOS may fail sooner, as when the process's descriptor
	// table can't grow, and its collector counts the open descriptors
	// without opening one, so it reports those.
	wantOpen := float64(limit)
	if runtime.GOOS == "darwin" {
		wantOpen = 0
		var st syscall.Stat_t
		for fd := range int(limit) {
			if syscall.Fstat(fd, &st) != syscall.EBADF {
				wantOpen++
			}
		}
	}
	if v := vals.value(t, "process_open_fds"); v != wantOpen {
		t.Errorf("at the limit of %d descriptors, process_open_fds = %v, want %v", limit, v, wantOpen)
	}
	if v := vals.value(t, "process_max_fds"); v != float64(limit) {
		t.Errorf("at the limit of %d descriptors, process_max_fds = %v", limit, v)
	}
	wantCPU := processCPU | processMemory
	if runtime.GOOS == "linux" {
		wantCPU = 0
	}
	for i, s := range read {
		if has[i]&processOpenFds == 0 || s.openFds != wantOpen || s.maxFds != float64(limit) || has[i]&(processCPU|processMemory) != wantCPU {
			t.Errorf("reader %d at the limit of %d descriptors: read %05b, %+v", i, limit, has[i], s)
		}
	}
}

// TestProcessCollectorRlimits checks process_max_fds and
// process_virtual_memory_max_bytes against getrlimit, with an unlimited
// limit (RLIM_INFINITY, the largest uint64 on Linux and the largest int64
// on macOS) as the largest uint64, as the Prometheus Go client writes it.
func TestProcessCollectorRlimits(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	vals := scrapeSamples(t, r)
	for _, l := range []struct {
		name     string
		resource int
	}{
		{"process_max_fds", syscall.RLIMIT_NOFILE},
		{"process_virtual_memory_max_bytes", syscall.RLIMIT_AS},
	} {
		var lim syscall.Rlimit
		if err := syscall.Getrlimit(l.resource, &lim); err != nil {
			t.Fatal(err)
		}
		want := float64(lim.Cur)
		if lim.Cur == math.MaxUint64 || runtime.GOOS == "darwin" && lim.Cur == math.MaxInt64 {
			want = 1.8446744073709552e+19
		}
		t.Logf("%s: soft limit %d", l.name, lim.Cur)
		if got := vals.value(t, l.name); got != want {
			t.Errorf("%s = %v, want %v for the soft limit %d", l.name, got, want, lim.Cur)
		}
	}
}
