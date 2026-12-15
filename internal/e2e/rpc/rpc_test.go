// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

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

// TestShed checks that connect-go's clients read the requests the throttle
// sheds as unavailable, overloaded, in every protocol.
func TestShed(t *testing.T) {
	// A throttle that sheds every request.
	throttle := newThrottle(t, notch.NewRegistry().Scope(), overload.ThrottleConfig{MinLimit: 1e-9, MaxLimit: 1e-9})
	srv, _ := serve(t, throttle.Wrap)
	for _, p := range protocols {
		echo := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+echoProcedure, p.opts...)
		_, err := echo.CallUnary(t.Context(), connect.NewRequest(wrapperspb.String("hello")))
		checkUnavailable(t, p.name+", unary", err)

		stream := connect.NewClient[wrapperspb.StringValue, wrapperspb.StringValue](srv.Client(), srv.URL+streamProcedure, p.opts...)
		res, err := stream.CallServerStream(t.Context(), connect.NewRequest(wrapperspb.String("hello")))
		if err == nil {
			if res.Receive() {
				t.Errorf("%s, streaming: received %v from a shed stream", p.name, res.Msg())
			}
			err = res.Err()
			res.Close()
		}
		checkUnavailable(t, p.name+", streaming", err)
	}
}

func checkUnavailable(t *testing.T, name string, err error) {
	t.Helper()
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeUnavailable || cerr.Message() != "overloaded" {
		t.Errorf("%s: %v, want unavailable: overloaded", name, err)
	}
}
