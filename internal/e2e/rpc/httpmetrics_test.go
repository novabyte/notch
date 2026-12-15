// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpc

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/novabyte/notch"
	"github.com/novabyte/notch/httpmetrics"
	"github.com/novabyte/notch/notchtest"
	"github.com/novabyte/notch/x/overload"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestHTTPMetrics checks that the requests a throttle admits reach the
// server through httpmetrics' Server.Wrap in every protocol, unary and
// streaming, over HTTP/2: gRPC's trailers and the streams' flushes go
// through the writer Wrap passes on. It checks that the server's latency
// histogram counted them.
func TestHTTPMetrics(t *testing.T) {
	reg := notch.NewRegistry()
	// The default limit is unlimited.
	throttle := newThrottle(t, reg.Scope(), overload.ThrottleConfig{})
	server := notch.Must(httpmetrics.NewServer(reg.Scope()))
	srv, received := serve(t, func(h http.Handler) http.Handler { return throttle.Wrap(server.Wrap(h)) })
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			echo := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+echoProcedure, p.opts...)
			res, err := echo.CallUnary(ctx, connect.NewRequest(wrapperspb.String(p.name)))
			if err != nil {
				t.Errorf("unary: %v", err)
			} else if got := res.Msg.GetValue(); got != p.name {
				t.Errorf("unary: got %q", got)
			}

			stream := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+streamProcedure, p.opts...)
			sres, err := stream.CallServerStream(ctx, connect.NewRequest(wrapperspb.String(p.name)))
			if err != nil {
				t.Fatalf("streaming: %v", err)
			}
			defer sres.Close()
			var got []string
			for sres.Receive() {
				got = append(got, sres.Msg().GetValue())
				if len(got) == 1 {
					select {
					case received <- struct{}{}:
					default:
					}
				}
			}
			if err := sres.Err(); err != nil || !slices.Equal(got, []string{p.name, p.name}) {
				t.Errorf("streaming: got %q, %v", got, err)
			}
		})
	}

	// A request is recorded once its handler returned, which its client
	// may not wait for.
	want := []string{
		`http_server_active_requests 0`,
		`http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="` + echoProcedure + `"} 1`,
		`http_server_request_duration_seconds_count{http_request_method="POST",http_response_status_code="200",http_route="` + echoProcedure + `"} 4`,
		`http_server_request_duration_seconds_count{http_request_method="POST",http_response_status_code="200",http_route="` + streamProcedure + `"} 5`,
	}
	var got []string
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		samples, err := notchtest.Samples(reg, "http_server_active_requests", "http_server_request_duration_seconds")
		if err != nil {
			t.Fatal(err)
		}
		got = got[:0]
		for _, s := range samples {
			if !strings.HasSuffix(s.Name, "_bucket") && !strings.HasSuffix(s.Name, "_sum") {
				got = append(got, s.String())
			}
		}
		if slices.Equal(got, want) || time.Now().After(deadline) {
			break
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
