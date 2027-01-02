// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/notchtest"
)

// clock is a manual clock for tests.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Unix(1_700_000_000, 0)}
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func value(t *testing.T, reg *notch.Registry, name string, labels notch.Labels) float64 {
	t.Helper()
	v, err := notchtest.Value(reg, name, labels)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// statusWriter is a ResponseWriter that keeps the header and the status of
// a response, and discards its body.
type statusWriter struct {
	h      http.Header
	status int
}

func (w *statusWriter) Header() http.Header         { return w.h }
func (w *statusWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *statusWriter) WriteHeader(s int)           { w.status = s }
