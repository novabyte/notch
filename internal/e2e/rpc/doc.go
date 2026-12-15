// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package rpc is an end-to-end test of x/overload's Throttle.Wrap and
// httpmetrics' Server.Wrap in front of a ConnectRPC server. It checks that
// connect-go's clients, in each of the protocols they speak (Connect, with
// the proto and JSON codecs and with GET, gRPC and gRPC-Web), read the
// requests the throttle sheds as the status unavailable, and that the
// requests it admits go through httpmetrics, which records them, with
// gRPC's trailers and the streams' flushes, for unary and streaming
// procedures. The server runs in the test over HTTP/2 with TLS, so it needs
// no servers of its own and runs without NOTCH_E2E:
//
//	go -C internal/e2e test -count=1 -v ./rpc/
//
// Neither x/overload nor httpmetrics imports connect-go; only this test
// does.
package rpc
