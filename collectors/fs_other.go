// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && (!darwin || ios)

package collectors

import (
	"errors"
	"io"
	"os"
	"slices"
)

// readFile reads the file at path into buf, reusing its capacity, and
// returns the contents. The cgroup collector, which doesn't run on these
// systems, reads its files with it in tests.
func readFile(path string, buf []byte) ([]byte, error) {
	buf = buf[:0]
	f, err := os.Open(path)
	if err != nil {
		return buf, err
	}
	defer f.Close()
	if cap(buf) == 0 {
		buf = make([]byte, 0, 4096)
	}
	for {
		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, cap(buf))
		}
		n, err := f.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			return buf, nil
		}
		if err != nil {
			return buf[:0], err
		}
	}
}
