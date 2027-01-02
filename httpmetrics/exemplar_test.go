// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// traceKey is the request header the tests' trace functions read.
const traceKey = "X-Trace"

// testTrace returns the trace context of a request whose X-Trace header
// is one byte, repeated in its IDs, or none.
func testTrace(r *http.Request) notch.TraceContext {
	var tc notch.TraceContext
	if v := r.Header.Get(traceKey); v != "" {
		for i := range tc.TraceID {
			tc.TraceID[i] = v[0]
		}
		tc.SpanID[0] = v[0]
	}
	return tc
}

// exemplarVisitor collects the exemplars of a registry's families.
type exemplarVisitor struct {
	family string
	got    []string
}

func (v *exemplarVisitor) Family(f *link.Family) { v.family = f.Name }

func (v *exemplarVisitor) Series(s *link.Series) {
	for _, x := range s.Exemplars {
		v.got = append(v.got, fmt.Sprintf("%s{%v} %x/%x bucket %d", v.family, s.LabelValues, x.TraceID[:2], x.SpanID[:1], x.Bucket))
	}
}

func exemplars(reg *notch.Registry) []string {
	var v exemplarVisitor
	link.Collect(context.Background(), reg, &v, &link.Family{}, &link.Series{})
	return v.got
}

func TestExemplars(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{Exemplars: testTrace}))
	h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	req := httptest.NewRequest("GET", "/", nil)
	req.Header.Set(traceKey, "a")
	h.ServeHTTP(httptest.NewRecorder(), req)
	// A request without a trace records no exemplar.
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil))

	c := notch.Must(NewClient(reg.Scope().Tagged(notch.Labels{"client": "x"}), ClientConfig{Exemplars: testTrace}))
	rt := c.Wrap(staticTransport{&http.Response{StatusCode: http.StatusNotFound}})
	creq := httptest.NewRequest("PUT", "/", nil)
	creq.Header.Set(traceKey, "b")
	_, _ = rt.RoundTrip(creq)

	equalLines(t, exemplars(reg), []string{
		"http_client_request_duration_seconds{[x PUT 404 404]} 6262/62 bucket 0",
		"http_server_request_duration_seconds{[GET 200  ]} 6161/61 bucket 0",
	})

	// The option, not its function, is part of the histogram's identity.
	if _, err := NewServer(reg.Scope(), ServerConfig{
		Exemplars: func(*http.Request) notch.TraceContext { return notch.TraceContext{} },
	}); err != nil {
		t.Errorf("NewServer with another trace function: %v", err)
	}
}

type closeTrackingBody struct {
	io.Reader
	closed bool
}

func (b *closeTrackingBody) Close() error {
	b.closed = true
	return nil
}

// TestClientExemplarPanicClosesBody checks that a panicking Exemplars callback
// closes resp.Body before the panic propagates and leaves active at 0.
func TestClientExemplarPanicClosesBody(t *testing.T) {
	reg := notch.NewRegistry()
	c := notch.Must(NewClient(reg.Scope(), ClientConfig{
		Exemplars: func(*http.Request) notch.TraceContext { panic("boom") },
	}))
	body := &closeTrackingBody{Reader: strings.NewReader("payload")}
	rt := c.Wrap(staticTransport{&http.Response{StatusCode: http.StatusOK, Body: body}})
	func() {
		defer func() {
			if v := recover(); v != "boom" {
				t.Errorf("recovered %v, want boom", v)
			}
		}()
		_, _ = rt.RoundTrip(httptest.NewRequest("GET", "/", nil))
	}()
	if !body.closed {
		t.Error("resp.Body was not closed after Exemplars panic")
	}
	if n := c.active.Value(); n != 0 {
		t.Errorf("active = %d, want 0", n)
	}
}
