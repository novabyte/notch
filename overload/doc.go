// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package overload protects HTTP, gRPC, and ConnectRPC servers from
// overload with adaptive admission control: a Throttle combines a sharded
// GCRA token bucket, an optional hard MaxInFlight concurrency backstop,
// per-client max-min fair shares, and request priorities, adapting its rate
// several times a second from saturation heuristics and answering shed
// requests in the protocol they speak.
//
// # Heuristics
//
// Prefer saturation heuristics that measure queueing for a bounded resource
// (workers, database connections, or the Go scheduler) rather than end-to-end
// request latency alone. SaturationHeuristics wires wait-time p99, Little's
// law in-flight queueing, and Go scheduler latency from a histogram and gauge.
//
// Signals are read from the registry in one context-bounded pass per step
// without running OnCollect hooks, with per-series delta tracking so
// expiring or deleting a series in a vector does not distort surviving
// series. Use Signal.Where and Signal.In to filter labels or bind signals
// to prefixed/tagged scopes.
//
// # Admission, Concurrency, and RPC Interceptors
//
// Wrap integrates directly with net/http handlers (including ConnectRPC and
// gRPC-over-HTTP), tracking MaxInFlight concurrency and non-5xx / non-gRPC-
// server-error goodput automatically. Pair with HTTPThroughput() or
// RPCThroughput() (when instrumenting with rpcmetrics) for registry-backed
// goodput signals. If an HTTP or RPC histogram hits its WithMaxSeries cap
// and routes successes into __overflow__, Throttle detects the growing
// overflow series, marks Report.ThroughputUnresolved, and falls back to
// direct Acquire/Wrap goodput when available (pass notch.WithMaxSeries(0) on
// bounded route/method histograms to avoid overflow altogether). For native
// grpc.Server.Serve interceptors or custom transports, call Acquire to get
// a zero-allocation Lease and Decision:
//
//	lease, dec := throttle.Acquire(overload.Request{Key: clientID})
//	if !dec.Admitted {
//		// Map dec.Reason (ReasonShare -> ResourceExhausted, others -> Unavailable)
//		// and attach dec.RetryAfter as retry pushback.
//		return nil, status.Error(codes.Unavailable, "overloaded")
//	}
//	defer lease.Done() // or lease.DoneError() on server failure
//
// # Modes and Observability
//
// SetMode switches live between ModeEnforce, ModeDryRun (recording
// overload_would_shed_total), and ModeOff (kill switch). If steps stop
// running for 8 intervals, the throttle fails open automatically. Close
// stops limiting immediately and unregisters the throttle's metrics.
package overload
