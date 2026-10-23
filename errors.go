// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import "errors"

var (
	// ErrInvalid is wrapped by the errors returned for an invalid metric
	// name, label name, label count, bucket layout or option.
	ErrInvalid = errors.New("notch: invalid")

	// ErrConflict is wrapped by the errors returned when a registration
	// doesn't match an existing metric family of the same name, or its
	// exposed sample names collide with another family's.
	ErrConflict = errors.New("notch: conflict")
)

// Must returns v, and panics if err isn't nil. It suits metrics created
// once at startup, such as package-level variables:
//
//	var requests = notch.Must(reg.Scope().CounterVec("requests_total", "Requests handled.", []string{"code"}))
func Must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
