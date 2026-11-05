// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && (!darwin || ios) && !windows

package collectors

import (
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func registerProcess(link.Registrar) (update func(), err error) {
	return nil, fmt.Errorf("notch: process collector on %s: %w", runtime.GOOS, errors.ErrUnsupported)
}

// readProcessStart returns false: getrusage and the other portable sources
// don't report when the process started.
func readProcessStart() (time.Time, bool) {
	return time.Time{}, false
}
