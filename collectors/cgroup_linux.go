// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/novabyte/notch/internal/link"
)

func registerCgroup(register link.Registrar) (update func(), err error) {
	dir, root, err := cgroupDir()
	if err != nil {
		return nil, err
	}
	return registerCgroupDir(register, dir, root)
}

// cgroupDir returns the directory of the process's cgroup v2, and that of
// the cgroup2 mount it's under.
func cgroupDir() (dir, root string, err error) {
	cgroup, err := readFile("/proc/self/cgroup", nil)
	if errors.Is(err, fs.ErrNotExist) {
		return "", "", fmt.Errorf("notch: cgroup collector: no /proc/self/cgroup: %w", errors.ErrUnsupported)
	}
	if err != nil {
		return "", "", fmt.Errorf("notch: cgroup collector: %w", err)
	}
	// Without mountinfo, resolveCgroupDirWithCheck falls back to /sys/fs/cgroup.
	mountinfo, _ := readFileLimit("/proc/self/mountinfo", nil, maxMountinfoBytes)
	return resolveCgroupDirWithCheck(cgroup, mountinfo, func(dir string) bool {
		info, err := os.Stat(dir)
		return err == nil && info.IsDir()
	})
}
