// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"math"
	"os"
	"path/filepath"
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

// highestFd returns the highest descriptor /proc/self/fd lists.
func highestFd(t *testing.T) int {
	t.Helper()
	f, err := os.Open("/proc/self/fd")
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

// probeOpenFds returns the number of open descriptors, found with fstat.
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

// fallbackProcessReaders returns a reader that counts the descriptors
// /proc/self/fd lists, as before Linux 6.2.
func fallbackProcessReaders() []processReader {
	r := newProcessReader()
	r.statFds = false
	return []processReader{r}
}

// TestCountFdDir checks the count of the descriptors /proc/self/fd lists,
// which process_open_fds falls back on before Linux 6.2, against those
// probeOpenFds finds and the number stat reports since, and that it fails
// on a missing directory and on one that doesn't list the descriptor that
// reads it.
func TestCountFdDir(t *testing.T) {
	if direntReclen != testDirentReclen || direntName != testDirentName {
		t.Errorf("records with the length at %d and the name at %d, tests use %d and %d", direntReclen, direntName, testDirentReclen, testDirentName)
	}
	r := newProcessReader()
	t.Logf("stat counts the descriptors: %v", r.statFds)
	runtime.GC()
	for try := 1; ; try++ {
		before := probeOpenFds(t)
		n, err := r.countFdDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		var st syscall.Stat_t
		if err := syscall.Stat("/proc/self/fd", &st); err != nil {
			t.Fatal(err)
		}
		if probeOpenFds(t) != before {
			if try == 100 {
				t.Fatal("the open descriptors changed during every count")
			}
			continue
		}
		if n != before || r.statFds && st.Size != int64(before) {
			t.Errorf("%d descriptors listed, stat's size %d, want %d", n, st.Size, before)
		}
		break
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "100000"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if n, err := r.countFdDir(filepath.Join(dir, "missing")); err == nil {
		t.Errorf("count of a missing directory = %d, want an error", n)
	}
	if n, err := r.countFdDir(dir); !errors.Is(err, errFdDirSelf) {
		t.Errorf("count of a directory without its descriptor = %d, %v", n, err)
	}
}

// TestProcessOpenFds checks process_open_fds against the descriptors
// probeOpenFds finds, with the cgroup collector reading its files in the
// same scrapes.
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
// descriptor limit: process_open_fds is process_max_fds, and CPU time
// and memory sizes (which need a descriptor to read /proc/self/stat)
// aren't read.
func TestProcessCollectorFdLimit(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		t.Fatal(err)
	}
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
	wantOpen := float64(limit)
	if v := vals.value(t, "process_open_fds"); v != wantOpen {
		t.Errorf("at the limit of %d descriptors, process_open_fds = %v, want %v", limit, v, wantOpen)
	}
	if v := vals.value(t, "process_max_fds"); v != float64(limit) {
		t.Errorf("at the limit of %d descriptors, process_max_fds = %v", limit, v)
	}
	for i, s := range read {
		if has[i]&processOpenFds == 0 || s.openFds != wantOpen || s.maxFds != float64(limit) || has[i]&(processCPU|processMemory) != 0 {
			t.Errorf("reader %d at the limit of %d descriptors: read %05b, %+v", i, limit, has[i], s)
		}
	}
}

// TestProcessCollectorRlimits checks process_max_fds and
// process_virtual_memory_max_bytes against getrlimit, with RLIM_INFINITY
// as the largest uint64, as the Prometheus Go client writes it.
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
		if lim.Cur == math.MaxUint64 {
			want = 1.8446744073709552e+19
		}
		t.Logf("%s: soft limit %d", l.name, lim.Cur)
		if got := vals.value(t, l.name); got != want {
			t.Errorf("%s = %v, want %v for the soft limit %d", l.name, got, want, lim.Cur)
		}
	}
}

func TestFdStatMatches(t *testing.T) {
	if !fdStatMatches(10, 10, 10) || !fdStatMatches(10, 12, 11) {
		t.Error("fdStatMatches rejected matching counts")
	}
	if fdStatMatches(4096, 4096, 12) || fdStatMatches(0, 0, 1) || fdStatMatches(10, 10, 0) {
		t.Error("fdStatMatches accepted non-count size")
	}
}

func TestProcessStartFromTicks(t *testing.T) {
	// Valid ticks (including uptime > 292 years where ticks*1e7 would overflow int64).
	largeTicks := uint64(math.MaxInt64/10_000_000) + 12345
	got, ok := processStartFromTicks(1_700_000_000, largeTicks)
	if !ok {
		t.Fatal("largeTicks unexpectedly rejected")
	}
	wantSec := int64(1_700_000_000 + largeTicks/clockTicks)
	wantNsec := int64((largeTicks % clockTicks) * (1e9 / clockTicks))
	if got.Unix() != wantSec || int64(got.Nanosecond()) != wantNsec {
		t.Errorf("got (%d, %d), want (%d, %d)", got.Unix(), got.Nanosecond(), wantSec, wantNsec)
	}
	// Overflowing uint64 btime or btime+sec must return false rather than wrap negative.
	if _, ok := processStartFromTicks(math.MaxUint64, 100); ok {
		t.Error("MaxUint64 btime accepted")
	}
	if _, ok := processStartFromTicks(math.MaxInt64, 200); ok {
		t.Error("overflowing btime+sec accepted")
	}
}
