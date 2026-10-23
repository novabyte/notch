// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !race

// Package race reports whether the race detector is on, so tests that
// count allocations can skip themselves under -race, where it allocates.
package race

// Enabled is set when the program is built with -race.
const Enabled = false
