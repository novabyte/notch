// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !ios

package collectors

import (
	"syscall"
	"time"
	"unsafe"
)

// processReader reads getrusage, the descriptor and address space limits,
// and the descriptors and task information of proc_info.
type processReader struct {
	// fds holds the list of descriptors proc_info writes.
	fds []byte
}

func newProcessReader() processReader {
	return processReader{}
}

func (r *processReader) read(s *processSample, want processFields) (has processFields) {
	var ru syscall.Rusage
	if want&processCPU != 0 && syscall.Getrusage(syscall.RUSAGE_SELF, &ru) == nil {
		s.cpu = float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
		has |= processCPU
	}
	var ti procTaskInfo
	if want&processMemory != 0 && procPidInfo(procPidTaskInfo, unsafe.Pointer(&ti), unsafe.Sizeof(ti)) {
		s.virtual = float64(ti.virtualSize)
		s.resident = float64(ti.residentSize)
		has |= processMemory
	}
	if want&processOpenFds != 0 {
		if n, ok := r.openFds(); ok {
			s.openFds = float64(n)
			has |= processOpenFds
		}
	}
	return has | readRlimits(s, want)
}

// The proc_info system call takes these, from <sys/proc_info.h>: the call
// that reads a process's information, and the flavors of it the collector
// reads.
const (
	procInfoCallPidInfo = 2 // PROC_INFO_CALL_PIDINFO
	procPidListFds      = 1 // PROC_PIDLISTFDS, a struct proc_fdinfo per descriptor
	procPidTBSDInfo     = 3 // PROC_PIDTBSDINFO, a procBSDInfo
	procPidTaskInfo     = 4 // PROC_PIDTASKINFO, a procTaskInfo
)

// procFdInfoSize is the size of struct proc_fdinfo, a descriptor and its
// type, both 32 bits.
const procFdInfoSize = 8

// procBSDInfo is struct proc_bsdinfo, with only the start time named.
type procBSDInfo struct {
	_                   [120]byte
	startSec, startUsec uint64
}

// procTaskInfo is struct proc_taskinfo, with only the memory sizes named.
type procTaskInfo struct {
	virtualSize, residentSize uint64
	_                         [4]uint64
	_                         [12]int32
}

// procInfo fills buf, size bytes long, with the information flavor of the
// current process from proc_info, the system call behind libproc's
// proc_pidinfo, which the standard library doesn't wrap, and returns the
// number of bytes the kernel filled.
func procInfo(flavor int, buf unsafe.Pointer, size uintptr) (uintptr, bool) {
	r, _, errno := syscall.Syscall6(syscall.SYS_PROC_INFO, procInfoCallPidInfo, uintptr(syscall.Getpid()), uintptr(flavor), 0, uintptr(buf), size)
	return r, errno == 0
}

// procPidInfo fills info, a struct size bytes long, with procInfo. It
// fails unless the kernel fills exactly size bytes. The kernel refuses a
// buffer smaller than its struct, so a struct that grew would leave the
// metrics out rather than be misread.
func procPidInfo(flavor int, info unsafe.Pointer, size uintptr) bool {
	n, ok := procInfo(flavor, info, size)
	return ok && n == size
}

// openFds returns the number of open descriptors, from the list
// PROC_PIDLISTFDS writes, which takes no descriptor to read, growing r.fds
// until the list fits.
func (r *processReader) openFds() (int, bool) {
	if r.fds == nil {
		r.fds = make([]byte, 512*procFdInfoSize)
	}
	for {
		n, ok := procInfo(procPidListFds, unsafe.Pointer(&r.fds[0]), uintptr(len(r.fds)))
		if !ok {
			return 0, false
		}
		// The kernel lists as many descriptors as fit.
		if n < uintptr(len(r.fds)) {
			return int(n / procFdInfoSize), true
		}
		r.fds = make([]byte, 2*len(r.fds))
	}
}

// readProcessStart returns when the process started, from proc_info, in
// whole microseconds.
func readProcessStart() (time.Time, bool) {
	var bi procBSDInfo
	if !procPidInfo(procPidTBSDInfo, unsafe.Pointer(&bi), unsafe.Sizeof(bi)) || bi.startSec == 0 || bi.startUsec >= 1e6 {
		return time.Time{}, false
	}
	return time.Unix(int64(bi.startSec), int64(bi.startUsec)*1e3), true
}
