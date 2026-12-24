// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"syscall"
	"time"
	"unsafe"
)

// currentProcess is the pseudo handle GetCurrentProcess returns, which
// needn't be closed.
const currentProcess = ^syscall.Handle(0)

// maxHandles is process_max_fds: Windows limits every process to 2^24
// handles, the value the Prometheus Go client reports.
const maxHandles = 16 << 20

var (
	kernel32                    = syscall.NewLazyDLL("kernel32.dll")
	procGetProcessHandleCount   = kernel32.NewProc("GetProcessHandleCount")
	procK32GetProcessMemoryInfo = kernel32.NewProc("K32GetProcessMemoryInfo")
)

// processMemoryCounters is PROCESS_MEMORY_COUNTERS_EX, with only the
// fields the collector reads named.
type processMemoryCounters struct {
	cb             uint32
	_              uint32
	_              uintptr
	workingSetSize uintptr
	_              [6]uintptr
	privateUsage   uintptr
}

// processReader reads GetProcessTimes, GetProcessMemoryInfo and
// GetProcessHandleCount for the current process.
type processReader struct{}

func newProcessReader() processReader {
	return processReader{}
}

func (processReader) read(s *processSample, want processFields) (has processFields) {
	if want&processCPU != 0 {
		if v, ok := cpuSeconds(); ok {
			s.cpu = v
			has |= processCPU
		}
	}
	if want&processMemory != 0 {
		if m, ok := memoryCounters(); ok {
			s.virtual = float64(m.privateUsage)
			s.resident = float64(m.workingSetSize)
			has |= processMemory
		}
	}
	if want&processOpenFds != 0 {
		if n, ok := handleCount(); ok {
			s.openFds = float64(n)
			has |= processOpenFds
		}
	}
	if want&processMaxFds != 0 {
		s.maxFds = maxHandles
		has |= processMaxFds
	}
	return has
}

// readProcessStart returns when the process was created, from
// GetProcessTimes, truncated to whole microseconds (see startSeconds).
func readProcessStart() (time.Time, bool) {
	var creation, exit, kernel, user syscall.Filetime
	if syscall.GetProcessTimes(currentProcess, &creation, &exit, &kernel, &user) != nil {
		return time.Time{}, false
	}
	return time.UnixMicro(creation.Nanoseconds() / 1e3), true
}

// cpuSeconds returns the user and kernel time of the process, in seconds.
func cpuSeconds() (float64, bool) {
	var creation, exit, kernel, user syscall.Filetime
	if syscall.GetProcessTimes(currentProcess, &creation, &exit, &kernel, &user) != nil {
		return 0, false
	}
	return float64(filetimeTicks(kernel)+filetimeTicks(user)) / 1e7, true
}

// filetimeTicks returns a duration held in a FILETIME, in 100 ns ticks.
func filetimeTicks(ft syscall.Filetime) uint64 {
	return uint64(ft.HighDateTime)<<32 | uint64(ft.LowDateTime)
}

// handleCount returns the number of handles the process has open, of
// every kind.
func handleCount() (uint32, bool) {
	if procGetProcessHandleCount.Find() != nil {
		return 0, false
	}
	var n uint32
	r, _, _ := syscall.SyscallN(procGetProcessHandleCount.Addr(), uintptr(currentProcess), uintptr(unsafe.Pointer(&n)))
	return n, r != 0
}

// memoryCounters returns the memory counters of the process.
func memoryCounters() (processMemoryCounters, bool) {
	if procK32GetProcessMemoryInfo.Find() != nil {
		return processMemoryCounters{}, false
	}
	m := processMemoryCounters{cb: uint32(unsafe.Sizeof(processMemoryCounters{}))}
	r, _, _ := syscall.SyscallN(procK32GetProcessMemoryInfo.Addr(), uintptr(currentProcess), uintptr(unsafe.Pointer(&m)), uintptr(m.cb))
	return m, r != 0
}
