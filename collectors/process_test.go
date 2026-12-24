// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestParseProcStat(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   string
		want procStat
		ok   bool
	}{
		{
			"systemd",
			"1 (systemd) S 0 1 1 0 -1 4194560 49352 2402617 105 1131 172 420 9474 3474 20 0 1 0 10 173228032 3249 18446744073709551615 1 1 0 0 0 0 671173123 4096 1260 0 0 0 17 3 0 0 0 0 0 0 0 0 0 0 0 0 0\n",
			procStat{utime: 172, stime: 420, starttime: 10, vsize: 173228032, rss: 3249},
			true,
		},
		{
			"command with spaces and parentheses",
			"4242 (my (odd) ) app)) R 1 4242 4242 34816 4242 4194304 812 0 0 0 1234 567 0 0 20 0 9 0 88123 1092616192 5120 18446744073709551615 4194304 6043564 140736 0 0 0 0 0 2143420159 0 0 0 17 1 0 0 0 0 0\n",
			procStat{utime: 1234, stime: 567, starttime: 88123, vsize: 1092616192, rss: 5120},
			true,
		},
		{"truncated", "1 (x) S 0 1 1 0 -1 4194560 49352 2402617 105 1131 172 420 9474 3474 20 0 1 0 10 173228032", procStat{}, false},
		{"no command", "1 x S 0", procStat{}, false},
		{"garbage field", "1 (x) S 0 1 1 0 -1 4194560 49352 2402617 105 1131 abc 420 9474 3474 20 0 1 0 10 173228032 3249\n", procStat{}, false},
		{"empty", "", procStat{}, false},
	} {
		got, ok := parseProcStat([]byte(tt.in))
		if got != tt.want || ok != tt.ok {
			t.Errorf("%s: got %+v, %v, want %+v, %v", tt.name, got, ok, tt.want, tt.ok)
		}
	}
}

func TestRlimitValue(t *testing.T) {
	for _, tt := range []struct {
		in   uint64
		want float64
	}{
		{1024, 1024},
		{math.MaxInt64 - 1, math.MaxInt64 - 1},
		{math.MaxInt64, 1.8446744073709552e+19},  // macOS
		{math.MaxUint64, 1.8446744073709552e+19}, // Linux
	} {
		if got := rlimitValue(tt.in); got != tt.want {
			t.Errorf("rlimitValue(%v) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

// The offsets of the record length and the name in Linux's directory
// entries.
const testDirentReclen, testDirentName = 16, 19

// collectorDirents encodes directory entries with the record length and
// name at the given offsets, records aligned to 8 bytes.
func collectorDirents(reclen, name int, names ...string) []byte {
	var b []byte
	for _, n := range names {
		size := (name + len(n) + 1 + 7) &^ 7
		rec := make([]byte, size)
		binary.NativeEndian.PutUint16(rec[reclen:], uint16(size))
		copy(rec[name:], n)
		b = append(b, rec...)
	}
	return b
}

func TestCountFdDirents(t *testing.T) {
	entries := collectorDirents(testDirentReclen, testDirentName, ".", "..", "0", "1", "2", "7", "12")
	for _, tt := range []struct {
		name    string
		buf     []byte
		self    int
		want    int
		sawSelf bool
	}{
		{"self listed", entries, 7, 4, true},
		{"self missing", entries, 9, 5, false},
		{"truncated", entries[:len(entries)-3], 7, 3, true},
		{"empty", nil, 3, 0, false},
		{"zero length", make([]byte, 64), 3, 0, false},
	} {
		n, saw := countFdDirents(tt.buf, testDirentReclen, testDirentName, tt.self)
		if n != tt.want || saw != tt.sawSelf {
			t.Errorf("%s: got %d, %v, want %d, %v", tt.name, n, saw, tt.want, tt.sawSelf)
		}
	}
}

func TestKeyedValue(t *testing.T) {
	t.Parallel()
	procStat := "cpu  10132153 290696 3084719 46828483 16683 0 25195 0 0 0\n" +
		"cpu0 1393280 32966 572056 13343292 6130 0 17875 0 0 0\n" +
		"intr 199292407 37 9 0 0 0 0 3 0 1 0 0 0 0 0 0 0 0\n" +
		"ctxt 1990473\nbtime 1700000000\nprocesses 2915\nprocs_running 1\n"
	cpuStat := "usage_usec 2501234\nuser_usec 1800000\nsystem_usec 701234\n" +
		"core_sched.force_idle_usec 0\nnr_periods 120\nnr_throttled 7\nthrottled_usec 350000\nnr_bursts 0\nburst_usec 0\n"
	for _, tt := range []struct {
		data, key string
		want      uint64
		ok        bool
	}{
		{procStat, "btime", 1700000000, true},
		{procStat, "processes", 2915, true},
		{procStat, "cpu", 0, false},
		{procStat, "nope", 0, false},
		{cpuStat, "usage_usec", 2501234, true},
		{cpuStat, "nr_periods", 120, true},
		{cpuStat, "nr_throttled", 7, true},
		{cpuStat, "throttled_usec", 350000, true},
		{cpuStat, "usage", 0, false},
		{"usage_usec 1", "usage_usec", 1, true},
		{"usage_usec -1\n", "usage_usec", 0, false},
		{"", "btime", 0, false},
	} {
		got, ok := keyedValue([]byte(tt.data), tt.key)
		if got != tt.want || ok != tt.ok {
			t.Errorf("keyedValue(%.20q, %q) = %v, %v, want %v, %v", tt.data, tt.key, got, ok, tt.want, tt.ok)
		}
	}
}
