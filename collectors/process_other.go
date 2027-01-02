// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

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

// readProcessStart returns false outside Linux, where /proc isn't read.
func readProcessStart() (time.Time, bool) {
	return time.Time{}, false
}
