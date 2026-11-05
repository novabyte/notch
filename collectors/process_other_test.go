// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && (!darwin || ios) && !windows

package collectors

import (
	"errors"
	"testing"

	"github.com/novabyte/notch"
)

func TestProcessCollectorUnsupported(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterProcess(r.Scope()); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("got %v, want ErrUnsupported", err)
	}
	if out := scrape(r); len(out) != 0 {
		t.Errorf("registered metrics:\n%s", out)
	}
}
