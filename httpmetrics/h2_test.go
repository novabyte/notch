// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// TestServerHTTP2 checks that Server.Wrap preserves HTTP/2 response semantics:
// Flusher present, Hijacker absent, trailers, streaming responses,
// ResponseController deadlines/flushes, and client cancellation.
func TestServerHTTP2(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))

	canceledDone := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /rpc.Service/Unary", func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("proto = %s, want HTTP/2", r.Proto)
		}
		if _, ok := w.(http.Flusher); !ok {
			t.Error("HTTP/2 writer is not a Flusher")
		}
		if _, ok := w.(http.Hijacker); ok {
			t.Error("HTTP/2 writer unexpectedly implements Hijacker")
		}
		w.Header().Set("Trailer", "Grpc-Status")
		w.Header().Set("Content-Type", "application/grpc")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "frame1")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Errorf("ResponseController.Flush: %v", err)
		}
		w.Header().Set("Grpc-Status", "0")
	})
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
		rc := http.NewResponseController(w)
		for range 3 {
			_, _ = io.WriteString(w, "chunk\n")
			if err := rc.Flush(); err != nil {
				t.Errorf("stream flush: %v", err)
				return
			}
		}
	})
	mux.HandleFunc("GET /cancel", func(w http.ResponseWriter, r *http.Request) {
		defer close(canceledDone)
		<-r.Context().Done()
	})
	mux.HandleFunc("GET /fail", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	srv := httptest.NewUnstartedServer(s.Wrap(mux))
	srv.EnableHTTP2 = true
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	defer srv.Close()

	client := srv.Client()

	// 1. Unary RPC with HTTP/2 trailer and flush.
	resp, err := client.Post(srv.URL+"/rpc.Service/Unary", "application/grpc", strings.NewReader("req"))
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.ProtoMajor != 2 || string(body) != "frame1" || resp.Trailer.Get("Grpc-Status") != "0" {
		t.Errorf("unary H2: proto=%s body=%q trailer=%q", resp.Proto, body, resp.Trailer.Get("Grpc-Status"))
	}

	// 2. Streaming response via ResponseController.Flush.
	resp, err = client.Get(srv.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || string(body) != "chunk\nchunk\nchunk\n" {
		t.Errorf("stream H2: body=%q err=%v", body, err)
	}

	// 3. 500 error records error_type="500".
	resp, err = client.Get(srv.URL + "/fail")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	// 4. Client cancellation before headers records error_type="canceled".
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/cancel", nil)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(25*time.Millisecond, cancel)
	if _, err := client.Do(req); err == nil {
		t.Error("canceled H2 request unexpectedly succeeded")
	}
	select {
	case <-canceledDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for canceled HTTP/2 handler")
	}
	// Wait briefly for deferred metric recording after handler returns.
	deadline := time.Now().Add(2 * time.Second)
	for s.active.Value() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_server_active_requests 0`,
		`http_server_request_duration_seconds_count{error_type="canceled",http_request_method="GET",http_response_status_code="",http_route="/cancel"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route="/stream"} 1`,
		`http_server_request_duration_seconds_count{error_type="500",http_request_method="GET",http_response_status_code="500",http_route="/fail"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="POST",http_response_status_code="200",http_route="/rpc.Service/Unary"} 1`,
	})
}
