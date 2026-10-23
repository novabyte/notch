// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"fmt"
	"testing"
)

func TestDownscale(t *testing.T) {
	bs := []Bucket{{Key: -3, Count: 1}, {Key: -2, Count: 2}, {Key: -1, Count: 4}, {Key: 0, Count: 8}, {Key: 1, Count: 16}, {Key: 2, Count: 32}, {Key: 5, Count: 64}}
	want := "[{-1 3} {0 12} {1 48} {3 64}]"
	if got := fmt.Sprint(Downscale(bs)); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
	if got := Downscale(nil); len(got) != 0 {
		t.Errorf("Downscale(nil) = %v, want none", got)
	}
}
