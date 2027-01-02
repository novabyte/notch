// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"

	"github.com/novabyte/notch"
)

// RegisterDefaults registers the standard process-level collectors in s:
// RegisterGo, RegisterProcess, RegisterCgroup, RegisterBuildInfo, and
// RegisterSelf. Collectors unsupported on the current platform or environment
// (such as RegisterProcess on macOS or RegisterCgroup outside Linux cgroup v2)
// are skipped; any other error (such as notch.ErrInvalid or notch.ErrConflict)
// is returned immediately.
func RegisterDefaults(s *notch.Scope) error {
	for _, fn := range [...]func(*notch.Scope) error{
		func(s *notch.Scope) error { return RegisterGo(s) },
		RegisterProcess,
		RegisterCgroup,
		RegisterBuildInfo,
		RegisterSelf,
	} {
		if err := fn(s); err != nil && !errors.Is(err, errors.ErrUnsupported) {
			return err
		}
	}
	return nil
}
