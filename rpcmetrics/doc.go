// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package rpcmetrics instruments RPC servers and clients (such as ConnectRPC
// and grpc-go) with metrics from a notch.Scope without importing any RPC
// framework: a latency histogram by system, service, method, status code and
// error type, and a gauge of active calls in flight.
//
// Unlike HTTP middleware alone, RPC interceptors observe gRPC status trailers
// and Connect streaming end-of-stream errors that travel over HTTP 200. Pair
// rpcmetrics with your RPC framework's interceptors using Start and End:
//
//	reg := notch.NewRegistry()
//	srv := notch.Must(rpcmetrics.NewServer(reg.Scope(), rpcmetrics.Config{
//		System: rpcmetrics.SystemConnect,
//	}))
//
//	// ConnectRPC unary interceptor recipe:
//	//
//	// func (i *interceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
//	// 	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
//	// 		call := srv.Start(req.Spec().Procedure)
//	// 		panicked := true
//	// 		defer func() {
//	// 			if panicked {
//	// 				call.EndPanic(ctx)
//	// 			}
//	// 		}()
//	// 		resp, err := next(ctx, req)
//	// 		panicked = false
//	// 		if err != nil {
//	// 			call.End(ctx, connect.CodeOf(err).String())
//	// 		} else {
//	// 			call.End(ctx, rpcmetrics.CodeOK)
//	// 		}
//	// 		return resp, err
//	// 	}
//	// }
//	//
//	// grpc-go unary server interceptor recipe:
//	//
//	// func unaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
//	// 	call := srv.Start(info.FullMethod)
//	// 	panicked := true
//	// 	defer func() {
//	// 		if panicked {
//	// 			call.EndPanic(ctx)
//	// 		}
//	// 	}()
//	// 	resp, err := handler(ctx, req)
//	// 	panicked = false
//	// 	call.End(ctx, status.Code(err).String())
//	// 	return resp, err
//	// }
//	//
//	// grpc-go stream server interceptor recipe (pair with overload.Acquire
//	// before srv.Start if you want adaptive admission control on native gRPC):
//	//
//	// func streamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
//	// 	call := metrics.Start(info.FullMethod)
//	// 	panicked := true
//	// 	defer func() {
//	// 		if panicked {
//	// 			call.EndPanic(ss.Context())
//	// 		}
//	// 	}()
//	// 	err := handler(srv, ss)
//	// 	panicked = false
//	// 	call.End(ss.Context(), status.Code(err).String())
//	// 	return err
//	// }
//	//
//	// Pair with overload.RPCThroughput() when using package overload to
//	// measure successful RPC server completion rate (error_type="").
//
// The metrics registered are:
//
//	Metric                       Labels
//	rpc_server_duration_seconds  rpc_system, rpc_service, rpc_method, rpc_status_code, error_type
//	rpc_server_active_requests
//	rpc_client_duration_seconds  rpc_system, rpc_service, rpc_method, rpc_status_code, error_type
//	rpc_client_active_requests
//
// The histograms count completed calls too: rate(..._count[5m]) is the call
// rate. Their default buckets are the OpenTelemetry duration buckets from 5ms
// to 10s, and their unit is seconds (which the otlp package exports as s).
//
// Status codes are normalized to canonical lowercase gRPC/Connect names
// ("ok", "canceled", "unavailable", etc.) or "_OTHER" for unrecognized values.
// On servers, error_type is "panic" for Call.EndPanic, the normalized status
// code for server faults ("unknown", "deadline_exceeded", "unimplemented",
// "internal", "unavailable", "data_loss", or unrecognized "_OTHER"), and
// empty otherwise so client errors (such as "invalid_argument" or
// "not_found") remain counted as goodput by overload.RPCThroughput while
// rpc_status_code records every code.
// On clients, error_type is empty for "ok", "panic" for Call.EndPanic, and
// the normalized status code for all other errors. Malformed procedure names
// that do not match "/pkg.Service/Method" or "pkg.Service/Method" are
// recorded with rpc_service="_OTHER" and rpc_method="_OTHER".
//
// Recording a call with Start and End does not allocate once the series
// exists, provided any Exemplars callback does not allocate.
package rpcmetrics
