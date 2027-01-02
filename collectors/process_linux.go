// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"syscall"
	"time"
	"unsafe"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// Help texts of the process metrics, the same as the Prometheus clients.
const (
	helpProcessCPU      = "Total user and system CPU time spent in seconds."
	helpProcessOpenFds  = "Number of open file descriptors."
	helpProcessMaxFds   = "Maximum number of open file descriptors."
	helpProcessVirtual  = "Virtual memory size in bytes."
	helpProcessVirtMax  = "Maximum amount of virtual memory available in bytes."
	helpProcessResident = "Resident memory size in bytes."
	helpProcessStart    = "Start time of the process since unix epoch in seconds."
)

// clockTicks is the USER_HZ of /proc times: 100 on every Linux
// architecture Go supports, as the Prometheus clients assume. The kernel
// also reports it, as AT_CLKTCK in /proc/self/auxv.
const clockTicks = 100

// procSuperMagic is Linux's PROC_SUPER_MAGIC filesystem type for procfs.
const procSuperMagic = 0x9fa0

// The offsets of the record length and the name in the directory entries
// syscall.ReadDirent returns.
const (
	direntReclen = int(unsafe.Offsetof(syscall.Dirent{}.Reclen))
	direntName   = int(unsafe.Offsetof(syscall.Dirent{}.Name))
)

// errFdDirSelf is the error of a count of a directory of descriptors that
// doesn't list the descriptor reading it, so doesn't reflect the
// descriptor table.
var errFdDirSelf = errors.New("notch: the directory doesn't list the descriptor that reads it")

// processCollector reads /proc/self/stat, the open descriptors and the
// descriptor and address space limits. A metric isn't registered if it can't
// be read when the collector is registered.
type processCollector struct {
	stat, dirents []byte
	pageSize      uint64
	// statFds is set if the size stat reports for /proc/self/fd is the
	// number of open descriptors, as since Linux 6.2.
	statFds bool

	cpu                      *notch.FloatCounter
	virtual, resident        *notch.Gauge
	openFds, maxFds, virtMax *notch.Gauge
}

func newProcessCollector() *processCollector {
	c := &processCollector{
		pageSize: uint64(os.Getpagesize()),
	}
	var sfs syscall.Statfs_t
	var st syscall.Stat_t
	if syscall.Statfs("/proc/self/fd", &sfs) == nil && sfs.Type == procSuperMagic &&
		syscall.Stat("/proc/self/fd", &st) == nil && st.Size > 0 {
		c.statFds = true
	}
	return c
}

func registerProcess(register link.Registrar) (update func(), err error) {
	return newProcessCollector().register(register)
}

func (c *processCollector) register(register link.Registrar) (update func(), err error) {
	// The counters start when the process did.
	start, fromSystem := processStartTime()
	p := plan{start: start}
	var startGauge *notch.Gauge
	if fromSystem {
		p.gauge(&startGauge, "process_start_time_seconds", helpProcessStart)
	}
	if _, ok := c.readStat(); ok {
		p.floatCounter(&c.cpu, "process_cpu_seconds_total", helpProcessCPU)
		p.gauge(&c.virtual, "process_virtual_memory_bytes", helpProcessVirtual)
		p.gauge(&c.resident, "process_resident_memory_bytes", helpProcessResident)
	}
	var lim syscall.Rlimit
	hasMaxFds := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim) == nil
	if hasMaxFds {
		p.gauge(&c.maxFds, "process_max_fds", helpProcessMaxFds)
	}
	if syscall.Getrlimit(syscall.RLIMIT_AS, &lim) == nil {
		p.gauge(&c.virtMax, "process_virtual_memory_max_bytes", helpProcessVirtMax)
	}
	if _, err := c.readOpenFds(); err == nil || (err == syscall.EMFILE && hasMaxFds) {
		p.gauge(&c.openFds, "process_open_fds", helpProcessOpenFds)
	}
	if len(p.metrics) == 0 {
		return nil, fmt.Errorf("notch: process collector on %s: no process metrics readable: %w", runtime.GOOS, errors.ErrUnsupported)
	}
	if err := p.register(register); err != nil {
		return nil, err
	}
	if startGauge != nil {
		startGauge.Set(startSeconds(start))
	}
	return c.update, nil
}

func (c *processCollector) update() {
	if c.cpu != nil {
		if st, ok := c.readStat(); ok {
			link.SetFloatCounter(c.cpu, float64(st.utime+st.stime)/clockTicks)
			c.virtual.Set(float64(st.vsize))
			c.resident.Set(float64(st.rss * c.pageSize))
		}
	}
	var lim syscall.Rlimit
	var maxFds float64
	hasMaxFds := false
	if c.maxFds != nil && syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim) == nil {
		maxFds = rlimitValue(lim.Cur)
		c.maxFds.Set(maxFds)
		hasMaxFds = true
	}
	if c.virtMax != nil && syscall.Getrlimit(syscall.RLIMIT_AS, &lim) == nil {
		c.virtMax.Set(rlimitValue(lim.Cur))
	}
	if c.openFds != nil {
		switch n, err := c.readOpenFds(); {
		case err == nil:
			c.openFds.Set(float64(n))
		case err == syscall.EMFILE && hasMaxFds:
			// This process hit its own RLIMIT_NOFILE; system-wide ENFILE does
			// not imply this process exhausted process_max_fds.
			c.openFds.Set(maxFds)
		}
	}
}

// openDir opens dir read-only, retrying on EINTR.
func openDir(dir string) (int, error) {
	for {
		fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if err != syscall.EINTR {
			return fd, err
		}
	}
}

func (c *processCollector) readStat() (procStat, bool) {
	var err error
	if c.stat, err = readFile("/proc/self/stat", c.stat); err != nil {
		return procStat{}, false
	}
	return parseProcStat(c.stat)
}

// readOpenFds returns the number of open descriptors.
func (c *processCollector) readOpenFds() (int, error) {
	if !c.statFds {
		return c.countFdDir("/proc/self/fd")
	}
	var st syscall.Stat_t
	if err := syscall.Stat("/proc/self/fd", &st); err != nil {
		return 0, err
	}
	if st.Size <= 0 {
		return c.countFdDir("/proc/self/fd")
	}
	return int(st.Size), nil
}

// countFdDir returns the number of descriptors the directory dir lists,
// such as /proc/self/fd, without the one that reads it.
func (c *processCollector) countFdDir(dir string) (int, error) {
	fd, err := openDir(dir)
	if err != nil {
		return 0, err
	}
	defer syscall.Close(fd)
	if c.dirents == nil {
		c.dirents = make([]byte, 16<<10)
	}
	n, sawSelf := 0, false
	for {
		m, err := syscall.ReadDirent(fd, c.dirents)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		if m <= 0 {
			break
		}
		k, self := countFdDirents(c.dirents[:m], direntReclen, direntName, fd)
		n += k
		sawSelf = sawSelf || self
	}
	if !sawSelf {
		return 0, errFdDirSelf
	}
	return n, nil
}

// startSeconds returns t, a process start in whole microseconds, as the
// float64 nearest to it in seconds, which a parser also reads from the
// counters' _created samples. Unix microseconds are exact in a float64
// until 2255, so the division rounds once.
func startSeconds(t time.Time) float64 {
	return float64(t.UnixMicro()) / 1e6
}

// bootTime returns the btime of /proc/stat, when the system booted in Unix
// seconds.
func bootTime() (uint64, bool) {
	data, err := readFile("/proc/stat", nil)
	if err != nil {
		return 0, false
	}
	return keyedValue(data, "btime")
}

// readProcessStart returns when the process started, the time
// process_start_time_seconds reports: the boot time from /proc/stat, plus
// the starttime of /proc/self/stat, in clock ticks, added up in integer
// nanoseconds. Whole clock ticks are whole microseconds (see
// startSeconds).
func readProcessStart() (time.Time, bool) {
	data, err := readFile("/proc/self/stat", nil)
	if err != nil {
		return time.Time{}, false
	}
	st, ok := parseProcStat(data)
	if !ok {
		return time.Time{}, false
	}
	btime, ok := bootTime()
	if !ok {
		return time.Time{}, false
	}
	return processStartFromTicks(btime, st.starttime)
}

func processStartFromTicks(btime, starttime uint64) (time.Time, bool) {
	sec := starttime / clockTicks
	nsec := (starttime % clockTicks) * (1e9 / clockTicks)
	if btime > math.MaxInt64 || sec > math.MaxInt64-btime {
		return time.Time{}, false
	}
	return time.Unix(int64(btime+sec), int64(nsec)), true
}
