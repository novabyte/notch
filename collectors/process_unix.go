// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux || (darwin && !ios)

package collectors

import "syscall"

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
