// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux || (darwin && !ios)

package collectors

import (
	"slices"
	"syscall"
)

// openFile opens path read-only, again if a signal interrupts the call.
func openFile(path string) (int, error) {
	for {
		fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
		if err != syscall.EINTR {
			return fd, err
		}
	}
}

// readFile reads the file at path into buf, reusing its capacity, and
// returns the contents. It opens the file for each read, so procfs and
// cgroupfs generate its contents again.
func readFile(path string, buf []byte) ([]byte, error) {
	fd, err := openFile(path)
	if err != nil {
		return buf[:0], err
	}
	defer syscall.Close(fd)
	buf = buf[:0]
	if cap(buf) == 0 {
		buf = make([]byte, 0, 4096)
	}
	for {
		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, cap(buf))
		}
		n, err := syscall.Read(fd, buf[len(buf):cap(buf)])
		switch {
		case err == syscall.EINTR:
			continue
		case err != nil:
			return buf[:0], err
		case n == 0:
			return buf, nil
		}
		buf = buf[:len(buf)+n]
	}
}
