// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package overload protects HTTP, gRPC, and ConnectRPC servers from
// overload with adaptive admission control: a Throttle combines a sharded
// GCRA token bucket, an optional hard MaxInFlight concurrency backstop,
// per-client max-min fair shares, and request priorities, adapting its rate
// several times a second from saturation heuristics and answering shed
// requests in the protocol they speak.
//
// # Heuristics and Pool
//
// Prefer saturation heuristics that measure queueing for a bounded resource
// (workers, database connections, or the Go scheduler) rather than end-to-end
// request latency alone. NewPool creates an instrumented concurrency
// semaphore whose Heuristics method wires SaturationHeuristics and an
// instantaneous wait-queue depth signal automatically.
//
// Signals are read from the registry in one context-bounded pass per step
// without running OnCollect hooks, with per-series delta tracking so
// expiring or deleting a series in a vector does not distort surviving
// series. Use Signal.Where, Signal.WhereNot, and Signal.In to filter labels
// or bind signals to prefixed/tagged scopes.
//
// # Admission, Concurrency, and RPC Interceptors
//
// Wrap integrates directly with net/http handlers (including ConnectRPC and
// gRPC-over-HTTP), tracking MaxInFlight concurrency and non-5xx / non-gRPC-
// server-error goodput automatically. Pair with HTTPThroughput() or
// RPCThroughput() (when instrumenting with rpcmetrics) for registry-backed
// goodput signals. For native grpc.Server.Serve interceptors or custom
// transports, call Acquire to get a zero-allocation Lease and Decision:
//
//	lease, dec := throttle.Acquire(overload.Request{Key: clientID})
//	if !dec.Admitted {
//		// Map dec.Reason (ReasonShare -> ResourceExhausted, others -> Unavailable)
//		// and attach dec.RetryAfter as retry pushback.
//	}
//	defer lease.Done() // or lease.DoneError() on server failure
//
// # Modes, Stale Policy, and Observability
//
// SetMode switches live between ModeEnforce, ModeDryRun (recording
// overload_would_shed_total), and ModeOff (kill switch). StalePolicy
// controls behavior if steps stop running (StaleFailOpen, StaleHoldLast, or
// StaleFallbackLimit). Close stops limiting immediately and unregisters the
// throttle's metrics.
package overload
