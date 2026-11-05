// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"syscall"
	"testing"

	"github.com/novabyte/notch"
)

var (
	procVirtualAlloc  = kernel32.NewProc("VirtualAlloc")
	procVirtualFree   = kernel32.NewProc("VirtualFree")
	procRtlFillMemory = kernel32.NewProc("RtlFillMemory")
)

// mapMemory commits size bytes of memory, outside the Go heap, and writes
// to all of it. The test frees it when it ends.
func mapMemory(t *testing.T, size int) {
	t.Helper()
	const memCommit, memReserve, memRelease = 0x1000, 0x2000, 0x8000
	addr, _, err := procVirtualAlloc.Call(0, uintptr(size), memCommit|memReserve, syscall.PAGE_READWRITE)
	if addr == 0 {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _, _ = procVirtualFree.Call(addr, 0, memRelease) })
	_, _, _ = procRtlFillMemory.Call(addr, uintptr(size), 1)
}

func TestProcessCollectorWindows(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); err != nil {
		t.Fatal(err)
	}
	out := scrapeSamples(t, r)
	if v := out.value(t, "process_max_fds"); v != 16777216 {
		t.Errorf("process_max_fds = %v, want 16777216", v)
	}
	// A process has handles of its own, such as those of its threads.
	if v := out.value(t, "process_open_fds"); v < 4 {
		t.Errorf("process_open_fds = %v", v)
	}
}
