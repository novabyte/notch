// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package collectors

import (
	"errors"
	"fmt"
	"runtime"

	"github.com/novabyte/notch/internal/link"
)

func registerCgroup(link.Registrar) (update func(), err error) {
	return nil, fmt.Errorf("notch: cgroup collector on %s: %w", runtime.GOOS, errors.ErrUnsupported)
}
