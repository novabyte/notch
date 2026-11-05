// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import "bytes"

// parseUint parses a decimal uint64 made of digits only.
func parseUint(b []byte) (uint64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if n > (1<<64-1-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

// keyedValue returns the value of the line "key value" in data, the
// format of cpu.stat and of the btime line of /proc/stat.
func keyedValue(data []byte, key string) (uint64, bool) {
	for line := range bytes.Lines(data) {
		k, v, ok := bytes.Cut(line, []byte{' '})
		if ok && string(k) == key {
			return parseUint(bytes.TrimSpace(v))
		}
	}
	return 0, false
}
