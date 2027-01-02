// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"io"
	"os"
	"slices"
)

const (
	maxCollectorFileBytes = 1 << 20
	maxMountinfoBytes     = 4 << 20
	maxRetainedFileBuf    = 64 << 10
)

var errFileTooLarge = errors.New("notch: collector file exceeds size limit")

// readFile reads the file at path into buf, reusing its capacity up to
// maxCollectorFileBytes, and returns the contents. It opens the file for
// each read, so procfs and cgroupfs generate their contents again.
func readFile(path string, buf []byte) ([]byte, error) {
	return readFileLimit(path, buf, maxCollectorFileBytes)
}

func readFileLimit(path string, buf []byte, limit int) ([]byte, error) {
	buf = buf[:0]
	f, err := os.Open(path)
	if err != nil {
		return buf, err
	}
	defer f.Close()
	if cap(buf) == 0 {
		buf = make([]byte, 0, min(4096, limit+1))
	}
	for {
		if len(buf) == cap(buf) {
			if len(buf) > limit {
				return shrinkFileBuf(buf[:0]), errFileTooLarge
			}
			grow := min(cap(buf), limit+1-len(buf))
			buf = slices.Grow(buf, grow)
			if cap(buf) > limit+1 {
				buf = buf[: len(buf) : limit+1]
			}
		}
		end := min(cap(buf), limit+1)
		n, err := f.Read(buf[len(buf):end])
		buf = buf[:len(buf)+n]
		if len(buf) > limit {
			return shrinkFileBuf(buf[:0]), errFileTooLarge
		}
		if errors.Is(err, io.EOF) {
			return shrinkFileBuf(buf), nil
		}
		if err != nil {
			return shrinkFileBuf(buf[:0]), err
		}
	}
}

func shrinkFileBuf(buf []byte) []byte {
	if cap(buf) > maxRetainedFileBuf && len(buf) <= cap(buf)/8 {
		out := make([]byte, len(buf), max(4096, len(buf)*2))
		copy(out, buf)
		return out
	}
	return buf
}
