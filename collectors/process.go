// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// RegisterProcess registers metrics about the current process in s, with
// the names the Prometheus client libraries use. Only the metrics the
// platform reports are registered:
//
//   - On Linux, from /proc and getrlimit: process_cpu_seconds_total,
//     process_open_fds, process_max_fds, process_virtual_memory_bytes,
//     process_virtual_memory_max_bytes, process_resident_memory_bytes and
//     process_start_time_seconds. CPU time and the start time are in clock
//     ticks, assumed to be 100 per second like the Prometheus clients do.
//   - On macOS: process_cpu_seconds_total from getrusage, process_max_fds
//     and process_virtual_memory_max_bytes from getrlimit, and
//     process_open_fds, process_virtual_memory_bytes,
//     process_resident_memory_bytes and process_start_time_seconds from
//     proc_info, the system call behind libproc's proc_pidinfo: the
//     descriptors it lists, the sizes ps reports, and the start time in
//     microseconds.
//   - On Windows: process_cpu_seconds_total (user and kernel time) and
//     process_start_time_seconds (the creation time, truncated to
//     microseconds) from GetProcessTimes, process_open_fds from
//     GetProcessHandleCount (handles of every kind, not only files),
//     process_max_fds, the 16,777,216 handles Windows allows a process,
//     and process_virtual_memory_bytes (the private bytes) and
//     process_resident_memory_bytes (the working set) from
//     GetProcessMemoryInfo, as the Prometheus Go client reports them.
//
// The Prometheus Go client's process_network_receive_bytes_total and
// process_network_transmit_bytes_total are left out: it reads them from
// /proc/self/net/netstat on Linux, which counts the traffic of every
// process in the network namespace, not the process's own.
//
// Elsewhere (the BSDs, iOS and the other systems Go supports) it returns
// an error wrapping errors.ErrUnsupported. An unlimited process_max_fds or
// process_virtual_memory_max_bytes is 1.8446744073709552e+19, the largest
// uint64 as a float64, as the Prometheus Go client writes it on Linux.
//
// process_open_fds counts the descriptors without opening one on macOS,
// and on Linux 6.2 and later, where /proc/self/fd reports their number as
// its size. Earlier Linux kernels list /proc/self/fd, without counting the
// descriptor that reads it, and when the process or the system has no
// descriptor left to read it with, process_open_fds is process_max_fds,
// since the limit is reached. Any other value that can't be read during a
// scrape keeps its previous value, such as the CPU time and memory sizes
// on Linux, which need a descriptor to read /proc/self/stat. Registering
// the collector again in the same scope does nothing.
func RegisterProcess(s *notch.Scope) error {
	_, err := link.AddCollector(s, "process", nil, registerProcess)
	return err
}

// procStat holds the fields of /proc/self/stat the collector uses.
type procStat struct {
	utime, stime uint64 // clock ticks
	starttime    uint64 // clock ticks after boot
	vsize        uint64 // bytes
	rss          uint64 // pages
}

// parseProcStat parses /proc/self/stat. The command name, the second
// field, is in parentheses and may contain spaces and parentheses itself,
// so fields are counted from the last closing parenthesis.
func parseProcStat(data []byte) (procStat, bool) {
	i := bytes.LastIndexByte(data, ')')
	if i < 0 {
		return procStat{}, false
	}
	var st procStat
	field := 2
	for f := range bytes.FieldsSeq(data[i+1:]) {
		field++
		var p *uint64
		switch field {
		case 14:
			p = &st.utime
		case 15:
			p = &st.stime
		case 22:
			p = &st.starttime
		case 23:
			p = &st.vsize
		case 24:
			p = &st.rss
		default:
			continue
		}
		v, ok := parseUint(f)
		if !ok {
			return procStat{}, false
		}
		*p = v
		if field == 24 {
			return st, true
		}
	}
	return procStat{}, false
}

// rlimitValue converts a resource limit to a float, RLIM_INFINITY (the
// largest int64 or uint64, depending on the system) to the largest uint64,
// the value procfs gives the Prometheus Go client for unlimited.
func rlimitValue(v uint64) float64 {
	if v >= math.MaxInt64 {
		return math.MaxUint64
	}
	return float64(v)
}

// countFdDirents counts the directory entries in buf named by a file
// descriptor number, except self, and reports whether self is listed.
// buf holds the records syscall.ReadDirent returns, whose 16-bit record
// length and NUL-terminated name are at the offsets reclenOff and nameOff.
func countFdDirents(buf []byte, reclenOff, nameOff int, self int) (n int, sawSelf bool) {
	for len(buf) >= reclenOff+2 {
		size := int(binary.NativeEndian.Uint16(buf[reclenOff:]))
		if size <= nameOff || size > len(buf) {
			break
		}
		entry, _, _ := bytes.Cut(buf[nameOff:size], []byte{0})
		if fd, ok := parseUint(entry); ok {
			if fd == uint64(self) {
				sawSelf = true
			} else {
				n++
			}
		}
		buf = buf[size:]
	}
	return n, sawSelf
}
