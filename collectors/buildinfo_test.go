// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"runtime/debug"
	"strings"
	"testing"

	"github.com/novabyte/notch"
)

func TestBuildInfoCollector(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterBuildInfo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("no build information")
	}
	t.Logf("main module: %+v", bi.Main)
	want := "# HELP go_build_info Build information about the main Go module.\n# TYPE go_build_info gauge\n" +
		`go_build_info{checksum="` + bi.Main.Sum + `",path="` + bi.Main.Path + `",version="` + bi.Main.Version + "\"} 1\n"
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	if err := RegisterBuildInfo(r.Scope().Sub("app")); err != nil {
		t.Errorf("registration in another scope: %v", err)
	}
	if got := scrape(r); !strings.HasPrefix(got, "# HELP app_go_build_info ") || !strings.HasSuffix(got, want) {
		t.Errorf("after a registration in another scope:\n%s", got)
	}
}
