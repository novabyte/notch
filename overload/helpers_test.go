// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/notchtest"
)

func (o *observer) Observe(now time.Time) []Reading {
	rs, _, _ := o.ObserveContext(context.Background(), now)
	return rs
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
