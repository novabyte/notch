// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

// fallbackProcessReaders returns a reader that counts the descriptors
// /proc/self/fd lists, as before Linux 6.2.
func fallbackProcessReaders() []processReader {
	r := newProcessReader()
	r.statFds = false
	return []processReader{r}
}

// TestCountFdDir checks the count of the descriptors /proc/self/fd lists,
// which process_open_fds falls back on before Linux 6.2, against those
// probeOpenFds finds and the number stat reports since, and that it fails
// on a missing directory and on one that doesn't list the descriptor that
// reads it.
func TestCountFdDir(t *testing.T) {
	if direntReclen != testDirentReclen || direntName != testDirentName {
		t.Errorf("records with the length at %d and the name at %d, tests use %d and %d", direntReclen, direntName, testDirentReclen, testDirentName)
	}
	r := newProcessReader()
	t.Logf("stat counts the descriptors: %v", r.statFds)
	runtime.GC()
	for try := 1; ; try++ {
		before := probeOpenFds(t)
		n, err := r.countFdDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		var st syscall.Stat_t
		if err := syscall.Stat("/proc/self/fd", &st); err != nil {
			t.Fatal(err)
		}
		if probeOpenFds(t) != before {
			if try == 100 {
				t.Fatal("the open descriptors changed during every count")
			}
			continue
		}
		if n != before || r.statFds && st.Size != int64(before) {
			t.Errorf("%d descriptors listed, stat's size %d, want %d", n, st.Size, before)
		}
		break
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "100000"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if n, err := r.countFdDir(filepath.Join(dir, "missing")); err == nil {
		t.Errorf("count of a missing directory = %d, want an error", n)
	}
	if n, err := r.countFdDir(dir); !errors.Is(err, errFdDirSelf) {
		t.Errorf("count of a directory without its descriptor = %d, %v", n, err)
	}
}
