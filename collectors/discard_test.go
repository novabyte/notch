// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"database/sql"
	"errors"
	"runtime"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// TestDiscard checks that the collectors register nothing on a scope from
// notch.NewDiscard: their Register functions return nil without
// building anything, so their names stay free, the registry stays empty
// and it keeps no pool reachable.
func TestDiscard(t *testing.T) {
	d := notch.NewDiscard()
	s := d.Tagged(notch.Labels{"db_name": "main"})
	db, other := sql.OpenDB(testDriver{}), newTestDB(t)
	freed := make(chan struct{})
	runtime.AddCleanup(db, func(ch chan struct{}) { close(ch) }, freed)
	for name, err := range map[string]error{
		"RegisterGo":        RegisterGo(s),
		"RegisterGoRuntime": RegisterGoRuntimeMetrics(s),
		"RegisterProcess":   RegisterProcess(s),
		"RegisterCgroup":    RegisterCgroup(s),
		"RegisterBuildInfo": RegisterBuildInfo(s),
		"RegisterSelf":      RegisterSelf(d),
		"RegisterDB":        registerDB(s, db),
		"RegisterDB again":  registerDB(s, other),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := RegisterDB(s, nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("RegisterDB with a nil pool: %v", err)
	}
	if _, err := s.Gauge("go_goroutines", "Not the collector's."); err != nil {
		t.Errorf("a gauge with a collector's name: %v", err)
	}
	if out := link.RegistryOf(d).(*notch.Registry).AppendText(nil); len(out) != 0 {
		t.Errorf("the registry wrote %q", out)
	}
	db.Close()
	waitFreed(t, freed, "NewDiscard's scope kept the pool reachable")
	// The scope stays reachable, or the check couldn't tell its registry
	// from a freed one.
	runtime.KeepAlive(d)
}
