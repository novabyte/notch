// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux || (darwin && !ios)

package collectors

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestReadFile checks that readFile reads a file whole, also one longer
// than its buffer, reusing the buffer, and fails on a directory and on a
// missing file.
func TestReadFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f")
	long := strings.Repeat("x", 10000)
	if err := os.WriteFile(path, []byte(long), 0o644); err != nil {
		t.Fatal(err)
	}
	buf, err := readFile(path, nil)
	if err != nil || string(buf) != long {
		t.Fatalf("readFile = %d bytes, %v, want %d", len(buf), err, len(long))
	}
	if err := os.WriteFile(path, []byte("short\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	again, err := readFile(path, buf)
	if err != nil || string(again) != "short\n" || &again[0] != &buf[0] {
		t.Errorf("readFile with a buffer = %q, %v, reused %v", again, err, &again[0] == &buf[0])
	}
	for _, p := range []string{dir, filepath.Join(dir, "missing")} {
		if b, err := readFile(p, buf); err == nil || len(b) != 0 {
			t.Errorf("readFile(%s) = %q, %v, want an error", p, b, err)
		}
	}
}
