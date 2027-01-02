// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpcmetrics_test

import (
	"context"
	"fmt"
	"strings"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/rpcmetrics"
)

func printCounts(reg *notch.Registry) {
	out := reg.AppendText(nil)
	for line := range strings.Lines(string(out)) {
		if !strings.HasPrefix(line, "#") && (strings.Contains(line, "_count") || strings.Contains(line, "active_requests")) {
			fmt.Print(line)
		}
	}
}

func ExampleServer() {
	reg := notch.NewRegistry()
	srv := notch.Must(rpcmetrics.NewServer(reg.Scope(), rpcmetrics.ServerConfig{
		System: rpcmetrics.SystemConnect,
		Procedures: []string{
			"/acme.users.v1.UserService/GetUser",
		},
	}))

	ctx := context.Background()

	// Successful call (e.g., from a ConnectRPC or grpc-go interceptor).
	call := srv.Start("/acme.users.v1.UserService/GetUser")
	call.End(ctx, rpcmetrics.CodeOK)

	// Failed call returning a Connect/gRPC error code over HTTP 200.
	failed := srv.Start("/acme.users.v1.UserService/GetUser")
	failed.End(ctx, rpcmetrics.CodeNotFound)

	// Unrecognized procedure collapsed to _OTHER by the allowlist.
	unknown := srv.Start("/scanner.Probe/Random")
	unknown.End(ctx, rpcmetrics.CodeUnimplemented)

	printCounts(reg)
	// Output:
	// rpc_server_active_requests 0
	// rpc_server_duration_seconds_count{rpc_system="connect_rpc",rpc_service="_OTHER",rpc_method="_OTHER",rpc_status_code="unimplemented",error_type="unimplemented"} 1
	// rpc_server_duration_seconds_count{rpc_system="connect_rpc",rpc_service="acme.users.v1.UserService",rpc_method="GetUser",rpc_status_code="not_found",error_type="not_found"} 1
	// rpc_server_duration_seconds_count{rpc_system="connect_rpc",rpc_service="acme.users.v1.UserService",rpc_method="GetUser",rpc_status_code="ok",error_type=""} 1
}
