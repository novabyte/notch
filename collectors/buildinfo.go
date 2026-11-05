// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"runtime/debug"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// RegisterBuildInfo registers go_build_info in s, a gauge of 1 whose
// labels describe the main module of the binary, read from
// runtime/debug.ReadBuildInfo, as in client_golang's BuildInfoCollector:
// path, version and checksum. A binary built from a local source tree has
// an empty checksum, and a version from its version control or (devel). If
// the binary has no module information, the three are "unknown". The Go
// version is in go_info (see RegisterGo).
//
// The build information is read when the collector is registered; scrapes
// don't read anything. Registering the collector again in the same scope
// does nothing.
func RegisterBuildInfo(s *notch.Scope) error {
	_, err := link.AddCollector(s, "buildinfo", nil, registerBuildInfo)
	return err
}

func registerBuildInfo(register link.Registrar) (update func(), err error) {
	path, version, sum := "unknown", "unknown", "unknown"
	if bi, ok := debug.ReadBuildInfo(); ok {
		path, version, sum = bi.Main.Path, bi.Main.Version, bi.Main.Sum
	}
	var p plan
	var info *notch.Gauge
	p.labeledGauge(&info, "go_build_info", "Build information about the main Go module.",
		map[string]string{"path": path, "version": version, "checksum": sum})
	if err := p.register(register); err != nil {
		return nil, err
	}
	info.Set(1)
	return nil, nil
}
