// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpcmetrics

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

const other = "_OTHER"

// Well-known RPC system names for Config.System.
const (
	SystemGRPC    = "grpc"
	SystemConnect = "connect_rpc"
)

// CodeOK is the canonical RPC status code for a successful call.
const CodeOK = "ok"

// Canonical RPC error status code names matching ConnectRPC and gRPC status codes.
const (
	codeCanceled           = "canceled"
	codeUnknown            = "unknown"
	codeInvalidArgument    = "invalid_argument"
	codeDeadlineExceeded   = "deadline_exceeded"
	codeNotFound           = "not_found"
	codeAlreadyExists      = "already_exists"
	codePermissionDenied   = "permission_denied"
	codeResourceExhausted  = "resource_exhausted"
	codeFailedPrecondition = "failed_precondition"
	codeAborted            = "aborted"
	codeOutOfRange         = "out_of_range"
	codeUnimplemented      = "unimplemented"
	codeInternal           = "internal"
	codeUnavailable        = "unavailable"
	codeDataLoss           = "data_loss"
	codeUnauthenticated    = "unauthenticated"
)

// normalizeCode returns the canonical lowercase RPC status code for code.
// An empty string is CodeOK. Both lowercase (ConnectRPC) and uppercase/Pascal
// (gRPC) forms are recognized without allocating; unrecognized values map to
// "_OTHER".
func normalizeCode(code string) string {
	switch code {
	case "", CodeOK, "OK", "Ok":
		return CodeOK
	case codeCanceled, "CANCELED", "Canceled", "CANCELLED", "Cancelled", "cancelled":
		return codeCanceled
	case codeUnknown, "UNKNOWN", "Unknown":
		return codeUnknown
	case codeInvalidArgument, "INVALID_ARGUMENT", "InvalidArgument":
		return codeInvalidArgument
	case codeDeadlineExceeded, "DEADLINE_EXCEEDED", "DeadlineExceeded":
		return codeDeadlineExceeded
	case codeNotFound, "NOT_FOUND", "NotFound":
		return codeNotFound
	case codeAlreadyExists, "ALREADY_EXISTS", "AlreadyExists":
		return codeAlreadyExists
	case codePermissionDenied, "PERMISSION_DENIED", "PermissionDenied":
		return codePermissionDenied
	case codeResourceExhausted, "RESOURCE_EXHAUSTED", "ResourceExhausted":
		return codeResourceExhausted
	case codeFailedPrecondition, "FAILED_PRECONDITION", "FailedPrecondition":
		return codeFailedPrecondition
	case codeAborted, "ABORTED", "Aborted":
		return codeAborted
	case codeOutOfRange, "OUT_OF_RANGE", "OutOfRange":
		return codeOutOfRange
	case codeUnimplemented, "UNIMPLEMENTED", "Unimplemented":
		return codeUnimplemented
	case codeInternal, "INTERNAL", "Internal":
		return codeInternal
	case codeUnavailable, "UNAVAILABLE", "Unavailable":
		return codeUnavailable
	case codeDataLoss, "DATA_LOSS", "DataLoss":
		return codeDataLoss
	case codeUnauthenticated, "UNAUTHENTICATED", "Unauthenticated":
		return codeUnauthenticated
	}
	return other
}

var epoch = time.Now()

func since() time.Duration {
	return time.Since(epoch)
}

var histogramUnit = notch.WithUnit("seconds")

func defaultBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10}
}

// Config configures an RPC Server or Client. Buckets, HistogramOptions, and
// whether Exemplars is non-nil are part of the metrics' identity, as options
// are in package notch: a Server or Client registered again in the same scope
// needs the same ones. System is a label value on each call and is not part of
// the metrics' identity.
type Config struct {
	// System identifies the RPC protocol (for example SystemGRPC or
	// SystemConnect) recorded in the rpc_system label.
	System string

	// Buckets sets the latency histogram upper bounds in seconds. Nil uses
	// the default OpenTelemetry duration buckets. The slice is cloned.
	Buckets []float64

	// HistogramOptions passes extra options to the latency histogram (such as
	// notch.WithNativeBuckets or notch.WithMaxSeries). rpcmetrics always owns
	// the "seconds" unit and appends notch.WithExemplars() when Exemplars is
	// non-nil (do not pass notch.WithExemplars() in HistogramOptions when
	// Exemplars is nil).
	HistogramOptions []notch.Option

	// Exemplars extracts a TraceContext from the call's context to attach as
	// a histogram exemplar. Non-nil enables notch.WithExemplars() on the
	// histogram (part of the metric's identity). Return a zero TraceContext
	// when the span is not sampled (check sc.IsSampled()).
	Exemplars func(context.Context) notch.TraceContext
}

type common struct {
	duration *notch.HistogramVec
	active   *notch.IntGauge
	system   string
	server   bool
	trace    func(context.Context) notch.TraceContext
}

// A Server records RPC server call durations and active calls in flight.
// It is safe for concurrent use.
type Server struct {
	scope *notch.Scope
	common
}

// A Client records RPC client call durations and active calls in flight.
// It is safe for concurrent use.
type Client struct {
	common
}

var labelNames = []string{"rpc_system", "rpc_service", "rpc_method", "rpc_status_code", "error_type"}

// NewServer registers the RPC server metrics in scope and returns a Server.
// Calling NewServer again with the same scope and metric identity returns a
// Server sharing the same series. Errors wrap notch.ErrInvalid or
// notch.ErrConflict.
func NewServer(scope *notch.Scope, cfg Config) (*Server, error) {
	c, err := register(scope, "server", cfg)
	if err != nil {
		return nil, err
	}
	return &Server{scope: scope, common: c}, nil
}

// NewClient registers the RPC client metrics in scope and returns a Client.
// Calling NewClient again with the same scope and metric identity returns a
// Client sharing the same series. Errors wrap notch.ErrInvalid or
// notch.ErrConflict.
func NewClient(scope *notch.Scope, cfg Config) (*Client, error) {
	c, err := register(scope, "client", cfg)
	if err != nil {
		return nil, err
	}
	return &Client{common: c}, nil
}

func register(scope *notch.Scope, side string, cfg Config) (common, error) {
	var b []float64
	if cfg.Buckets == nil {
		b = defaultBuckets()
	} else {
		b = slices.Clone(cfg.Buckets)
	}

	hopts := make([]any, 0, len(cfg.HistogramOptions)+2)
	for _, opt := range cfg.HistogramOptions {
		if opt != nil {
			hopts = append(hopts, opt)
		}
	}
	// Package owns the seconds unit and exemplar flag.
	hopts = append(hopts, histogramUnit)
	if cfg.Exemplars != nil {
		hopts = append(hopts, notch.WithExemplars())
	}

	var durationHelp, activeHelp string
	if side == "server" {
		durationHelp = "Duration of RPC server calls."
		activeHelp = "Number of RPC server calls in flight."
	} else {
		durationHelp = "Duration of RPC client calls."
		activeHelp = "Number of RPC client calls in flight."
	}

	ms, err := link.Register(scope, []link.Spec{
		{Kind: link.Histogram, Name: "rpc_" + side + "_duration_seconds", Help: durationHelp, LabelNames: labelNames, Bounds: b, Options: hopts},
		{Kind: link.IntGauge, Name: "rpc_" + side + "_active_requests", Help: activeHelp},
	})
	if err != nil {
		return common{}, err
	}

	return common{
		duration: ms[0].(*notch.HistogramVec),
		active:   ms[1].(*notch.IntGauge),
		system:   cfg.System,
		server:   side == "server",
		trace:    cfg.Exemplars,
	}, nil
}

// Scope returns the scope the Server's metrics were registered in, for binding
// overload.Signal.In(server.Scope()) on prefixed or tagged servers.
func (s *Server) Scope() *notch.Scope { return s.scope }

// Start marks the start of an RPC server call for procedure (for example
// "/acme.users.v1.UserService/GetUser" or "acme.users.v1.UserService/GetUser")
// and increments rpc_server_active_requests. Call End or EndPanic on the
// returned Call when the call completes.
func (s *Server) Start(procedure string) Call {
	return s.start(procedure)
}

// Start marks the start of an RPC client call for procedure and increments
// rpc_client_active_requests. Call End or EndPanic on the returned Call when
// the call completes.
func (c *Client) Start(procedure string) Call {
	return c.start(procedure)
}

func (c *common) start(procedure string) Call {
	c.active.Inc()
	svc, meth, ok := splitProcedure(procedure)
	if !ok {
		svc, meth = other, other
	}
	return Call{
		owner:   c,
		service: svc,
		method:  meth,
		start:   since(),
	}
}

// splitProcedure splits "/pkg.Service/Method" or "pkg.Service/Method" into
// service and method without allocating.
func splitProcedure(procedure string) (service, method string, ok bool) {
	p := strings.TrimPrefix(procedure, "/")
	svc, meth, found := strings.Cut(p, "/")
	if !found || svc == "" || meth == "" || strings.ContainsRune(meth, '/') {
		return "", "", false
	}
	return svc, meth, true
}

// A Call tracks one in-flight RPC call started by Server.Start or Client.Start.
// It is a value type so callers can keep it on the stack with zero allocations.
// End and EndPanic are idempotent on a single non-copied Call and safe on a
// zero Call; do not copy a started Call or end it concurrently from multiple
// goroutines.
type Call struct {
	owner   *common
	service string
	method  string
	start   time.Duration
	done    bool
}

// isServerFault reports whether a normalized RPC status code represents a
// server-side failure (aligned with HTTP 5xx error_type semantics and
// overload.RPCThroughput).
func isServerFault(status string) bool {
	switch status {
	case codeUnknown, codeDeadlineExceeded, codeUnimplemented, codeInternal, codeUnavailable, codeDataLoss, other:
		return true
	}
	return false
}

// End finishes the call, decrements the active calls gauge, and records its
// duration with the normalized status code. On a Server call, error_type is
// set only for server-fault codes (unknown, deadline_exceeded, unimplemented,
// internal, unavailable, data_loss, or unrecognized _OTHER codes) and empty
// otherwise so client errors (such as invalid_argument or not_found) stay
// counted as healthy goodput by overload.RPCThroughput while rpc_status_code
// still records every code. On a Client call, any non-OK code records
// error_type equal to the normalized status code.
func (c *Call) End(ctx context.Context, code string) {
	if c == nil || c.done || c.owner == nil {
		return
	}
	status := normalizeCode(code)
	errType := ""
	if c.owner.server {
		if isServerFault(status) {
			errType = status
		}
	} else if status != CodeOK {
		errType = status
	}
	c.finish(ctx, status, errType)
}

// EndPanic finishes a panicked call, decrements the active calls gauge, and
// records rpc_status_code="internal" and error_type="panic".
func (c *Call) EndPanic(ctx context.Context) {
	c.finish(ctx, codeInternal, "panic")
}

func (c *Call) finish(ctx context.Context, status, errType string) {
	if c == nil || c.done || c.owner == nil {
		return
	}
	c.done = true
	o := c.owner
	o.active.Dec()
	elapsed := float64(since()-c.start) / 1e9
	d := o.duration.With(o.system, c.service, c.method, status, errType)
	if o.trace != nil && ctx != nil {
		d.ObserveWithExemplar(elapsed, o.trace(ctx))
	} else {
		d.Observe(elapsed)
	}
}
