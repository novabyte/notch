// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/novabyte/notch"
	"github.com/novabyte/notch/x/overload"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	echoProcedure   = "/test.v1.TestService/Echo"
	streamProcedure = "/test.v1.TestService/Stream"
)

// serve starts a ConnectRPC server behind wrap, over HTTP/2 with TLS, with
// a unary procedure that echoes its request and a server-streaming one
// that sends it back twice: the second time once the test sent on the
// channel serve returns, which it does when its client got the first
// message, so the stream hangs unless the writers flush.
func serve(t *testing.T, wrap func(http.Handler) http.Handler) (*httptest.Server, chan<- struct{}) {
	t.Helper()
	received := make(chan struct{}, 1)
	mux := http.NewServeMux()
	mux.Handle(echoProcedure, connect.NewUnaryHandler(echoProcedure,
		func(_ context.Context, req *connect.Request[wrapperspb.StringValue]) (*connect.Response[wrapperspb.StringValue], error) {
			return connect.NewResponse(req.Msg), nil
		},
		connect.WithIdempotency(connect.IdempotencyNoSideEffects),
	))
	mux.Handle(streamProcedure, connect.NewServerStreamHandler(streamProcedure,
		func(ctx context.Context, req *connect.Request[wrapperspb.StringValue], stream *connect.ServerStream[wrapperspb.StringValue]) error {
			if err := stream.Send(req.Msg); err != nil {
				return err
			}
			select {
			case <-received:
			case <-ctx.Done():
				return ctx.Err()
			}
			return stream.Send(req.Msg)
		},
	))
	srv := httptest.NewUnstartedServer(wrap(mux))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, received
}

// newThrottle returns a throttle in scope, closed when the test ends.
func newThrottle(t *testing.T, scope *notch.Scope, cfg overload.ThrottleConfig) *overload.Throttle {
	t.Helper()
	throttle, err := overload.NewThrottle(scope, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(throttle.Close)
	return throttle
}

var protocols = []struct {
	name string
	opts []connect.ClientOption
}{
	{"Connect", nil},
	{"Connect JSON", []connect.ClientOption{connect.WithProtoJSON()}},
	{"Connect GET", []connect.ClientOption{connect.WithHTTPGet(), connect.WithIdempotency(connect.IdempotencyNoSideEffects)}},
	{"gRPC", []connect.ClientOption{connect.WithGRPC()}},
	{"gRPC-Web", []connect.ClientOption{connect.WithGRPCWeb()}},
}

// TestShed changes the limit while a stream is open. Only new calls
// should see unavailable; the original stream should finish normally.
func TestShed(t *testing.T) {
	for _, p := range protocols {
		t.Run(p.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			var seconds atomic.Int64
			scope := notch.NewRegistry().Scope()
			queue := notch.Must(scope.Gauge("queue_length", ""))
			throttle := newThrottle(t, scope, overload.ThrottleConfig{
				Now:        func() time.Time { return time.Unix(seconds.Load(), 0) },
				Heuristics: []overload.Heuristic{{Name: "queue", Threshold: 1, Signal: overload.Gauge("queue_length")}},
			})
			throttle.Step()
			srv, received := serve(t, throttle.Wrap)
			echo := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+echoProcedure, p.opts...)
			stream := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+streamProcedure, p.opts...)
			req := func() *connect.Request[wrapperspb.StringValue] { return connect.NewRequest(wrapperspb.String("hello")) }
			open, err := stream.CallServerStream(ctx, req())
			if err != nil {
				t.Fatal(err)
			}
			defer open.Close()
			if !open.Receive() || open.Msg().GetValue() != "hello" {
				t.Fatalf("first message: %v", open.Err())
			}

			// One admission in one second. The cut starts the bucket empty,
			// and the frozen clock keeps it empty throughout both calls.
			queue.Set(2)
			seconds.Add(1)
			if r := throttle.Step(); !r.Hot || r.Admitted != 1 || r.Limit != 1 {
				t.Fatalf("cut: %+v", r)
			}
			_, err = echo.CallUnary(ctx, req())
			checkUnavailable(t, "unary", err)
			res, err := stream.CallServerStream(ctx, req())
			if err == nil {
				if res.Receive() {
					t.Errorf("received %v from a shed stream", res.Msg())
				}
				err = res.Err()
				res.Close()
			}
			checkUnavailable(t, "streaming", err)
			received <- struct{}{}
			if !open.Receive() || open.Msg().GetValue() != "hello" || open.Receive() || open.Err() != nil {
				t.Fatalf("stream interrupted or extra message: %v", open.Err())
			}

			queue.Set(0)
			seconds.Add(1)
			if r := throttle.Step(); r.Hot || r.Shed != 2 || r.Admitted != 0 {
				t.Fatalf("recovery: %+v", r)
			}
			if resp, err := echo.CallUnary(ctx, req()); err != nil || resp.Msg.GetValue() != "hello" {
				t.Fatalf("unary after recovery: %v, %v", resp, err)
			}
		})
	}
}

func checkUnavailable(t *testing.T, name string, err error) {
	t.Helper()
	var cerr *connect.Error
	if !connect.IsWireError(err) || !errors.As(err, &cerr) || cerr.Code() != connect.CodeUnavailable || cerr.Message() != "overloaded" {
		t.Errorf("%s: %v, want unavailable: overloaded", name, err)
	}
}
