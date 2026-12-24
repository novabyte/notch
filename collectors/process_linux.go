// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"os"
	"syscall"
	"time"
	"unsafe"
)

// clockTicks is the USER_HZ of /proc times: 100 on every Linux
// architecture Go supports, as the Prometheus clients assume. The kernel
// also reports it, as AT_CLKTCK in /proc/self/auxv.
const clockTicks = 100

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

// processReader reads /proc/self/stat, the open descriptors and the
// descriptor and address space limits.
type processReader struct {
	stat, dirents []byte
	pageSize      uint64
	// statFds is set if the size stat reports for /proc/self/fd is the
	// number of open descriptors, as since Linux 6.2.
	statFds bool
}

func newProcessReader() processReader {
	var st syscall.Stat_t
	return processReader{
		pageSize: uint64(os.Getpagesize()),
		statFds:  syscall.Stat("/proc/self/fd", &st) == nil && st.Size > 0,
	}
}

func (r *processReader) read(s *processSample, want processFields) (has processFields) {
	if want&(processCPU|processMemory) != 0 {
		if st, ok := r.readStat(); ok {
			s.cpu = float64(st.utime+st.stime) / clockTicks
			s.virtual = float64(st.vsize)
			s.resident = float64(st.rss * r.pageSize)
			has |= processCPU | processMemory
		}
	}
	has |= readRlimits(s, want)
	if want&processOpenFds != 0 {
		switch n, err := r.openFds(); {
		case err == nil:
			s.openFds = float64(n)
			has |= processOpenFds
		case (err == syscall.EMFILE || err == syscall.ENFILE) && has&processMaxFds != 0:
			// No descriptor is left to count them with.
			s.openFds = s.maxFds
			has |= processOpenFds
		}
	}
	return has
}

// readRlimits reads the soft limits of the descriptors and of the address
// space into s, those of want it can read.
func readRlimits(s *processSample, want processFields) (has processFields) {
	var lim syscall.Rlimit
	if want&processMaxFds != 0 && syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim) == nil {
		s.maxFds = rlimitValue(lim.Cur)
		has |= processMaxFds
	}
	if want&processVirtMax != 0 && syscall.Getrlimit(syscall.RLIMIT_AS, &lim) == nil {
		s.virtMax = rlimitValue(lim.Cur)
		has |= processVirtMax
	}
	return has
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

func (r *processReader) readStat() (procStat, bool) {
	var err error
	if r.stat, err = readFile("/proc/self/stat", r.stat); err != nil {
		return procStat{}, false
	}
	return parseProcStat(r.stat)
}

// openFds returns the number of open descriptors.
func (r *processReader) openFds() (int, error) {
	if !r.statFds {
		return r.countFdDir("/proc/self/fd")
	}
	var st syscall.Stat_t
	if err := syscall.Stat("/proc/self/fd", &st); err != nil {
		return 0, err
	}
	return int(st.Size), nil
}

// countFdDir returns the number of descriptors the directory dir lists,
// such as /proc/self/fd, without the one that reads it.
func (r *processReader) countFdDir(dir string) (int, error) {
	fd, err := openDir(dir)
	if err != nil {
		return 0, err
	}
	defer syscall.Close(fd)
	if r.dirents == nil {
		r.dirents = make([]byte, 16<<10)
	}
	n, sawSelf := 0, false
	for {
		m, err := syscall.ReadDirent(fd, r.dirents)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		if m <= 0 {
			break
		}
		k, self := countFdDirents(r.dirents[:m], direntReclen, direntName, fd)
		n += k
		sawSelf = sawSelf || self
	}
	if !sawSelf {
		return 0, errFdDirSelf
	}
	return n, nil
}

// bootTime returns the btime of /proc/stat, when the system booted in Unix
// seconds.
func bootTime() (uint64, bool) {
	data, err := os.ReadFile("/proc/stat")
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
	data, err := os.ReadFile("/proc/self/stat")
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
	return time.Unix(int64(btime), int64(st.starttime)*(1e9/clockTicks)), true
}
