// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import "testing"

func TestKeyedValue(t *testing.T) {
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
