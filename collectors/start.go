// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"sync"
	"time"
)

// initTime is when the package was initialized, shortly after the process
// started.
var initTime = time.Now()

// processStartTime returns when the process started, read once, and
// whether it's the time process_start_time_seconds reports: on Linux,
// macOS and Windows, the time the system reports (see readProcessStart),
// and elsewhere, or if it can't be read, when the package was
// initialized.
var processStartTime = sync.OnceValues(func() (time.Time, bool) {
	if t, ok := readProcessStart(); ok {
		return t, true
	}
	return initTime, false
})

// processStart returns when the process started (see processStartTime),
// the start of the counters and histograms of the Go runtime, process and
// cgroup collectors.
func processStart() time.Time {
	t, _ := processStartTime()
	return t
}
