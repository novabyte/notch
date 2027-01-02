// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpcmetrics

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

const other = "_OTHER"

// Well-known RPC system names for ServerConfig.System and ClientConfig.System.
const (
	SystemGRPC    = "grpc"
	SystemConnect = "connect_rpc"
)

// Canonical RPC status code names matching ConnectRPC and gRPC status codes.
const (
	CodeOK                 = "ok"
	CodeCanceled           = "canceled"
	CodeUnknown            = "unknown"
	CodeInvalidArgument    = "invalid_argument"
	CodeDeadlineExceeded   = "deadline_exceeded"
	CodeNotFound           = "not_found"
	CodeAlreadyExists      = "already_exists"
	CodePermissionDenied   = "permission_denied"
	CodeResourceExhausted  = "resource_exhausted"
	CodeFailedPrecondition = "failed_precondition"
	CodeAborted            = "aborted"
	CodeOutOfRange         = "out_of_range"
	CodeUnimplemented      = "unimplemented"
	CodeInternal           = "internal"
	CodeUnavailable        = "unavailable"
	CodeDataLoss           = "data_loss"
	CodeUnauthenticated    = "unauthenticated"
)

var grpcCodeNames = [...]string{
	0:  CodeOK,
	1:  CodeCanceled,
	2:  CodeUnknown,
	3:  CodeInvalidArgument,
	4:  CodeDeadlineExceeded,
	5:  CodeNotFound,
	6:  CodeAlreadyExists,
	7:  CodePermissionDenied,
	8:  CodeResourceExhausted,
	9:  CodeFailedPrecondition,
	10: CodeAborted,
	11: CodeOutOfRange,
	12: CodeUnimplemented,
	13: CodeInternal,
	14: CodeUnavailable,
	15: CodeDataLoss,
	16: CodeUnauthenticated,
}

// GRPCStatusCode returns the canonical status code name for a numeric gRPC
// status code (0..16), or "_OTHER" for any other value.
func GRPCStatusCode(code uint32) string {
	if code < uint32(len(grpcCodeNames)) {
		return grpcCodeNames[code]
	}
	return other
}

// NormalizeCode returns the canonical lowercase RPC status code for code.
// An empty string is CodeOK. Both lowercase (ConnectRPC) and uppercase/Pascal
// (gRPC) forms are recognized without allocating; unrecognized values map to
// "_OTHER".
func NormalizeCode(code string) string {
	switch code {
	case "", CodeOK, "OK", "Ok":
		return CodeOK
	case CodeCanceled, "CANCELED", "Canceled", "CANCELLED", "Cancelled", "cancelled":
		return CodeCanceled
	case CodeUnknown, "UNKNOWN", "Unknown":
		return CodeUnknown
	case CodeInvalidArgument, "INVALID_ARGUMENT", "InvalidArgument":
		return CodeInvalidArgument
	case CodeDeadlineExceeded, "DEADLINE_EXCEEDED", "DeadlineExceeded":
		return CodeDeadlineExceeded
	case CodeNotFound, "NOT_FOUND", "NotFound":
		return CodeNotFound
	case CodeAlreadyExists, "ALREADY_EXISTS", "AlreadyExists":
		return CodeAlreadyExists
	case CodePermissionDenied, "PERMISSION_DENIED", "PermissionDenied":
		return CodePermissionDenied
	case CodeResourceExhausted, "RESOURCE_EXHAUSTED", "ResourceExhausted":
		return CodeResourceExhausted
	case CodeFailedPrecondition, "FAILED_PRECONDITION", "FailedPrecondition":
		return CodeFailedPrecondition
	case CodeAborted, "ABORTED", "Aborted":
		return CodeAborted
	case CodeOutOfRange, "OUT_OF_RANGE", "OutOfRange":
		return CodeOutOfRange
	case CodeUnimplemented, "UNIMPLEMENTED", "Unimplemented":
		return CodeUnimplemented
	case CodeInternal, "INTERNAL", "Internal":
		return CodeInternal
	case CodeUnavailable, "UNAVAILABLE", "Unavailable":
		return CodeUnavailable
	case CodeDataLoss, "DATA_LOSS", "DataLoss":
		return CodeDataLoss
	case CodeUnauthenticated, "UNAUTHENTICATED", "Unauthenticated":
		return CodeUnauthenticated
	}
	return other
}

var epoch = time.Now()

var since = func() time.Duration {
	return time.Since(epoch)
}

var histogramUnit = notch.WithUnit("seconds")

func defaultBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10}
}

// ServerConfig configures an RPC Server.
type ServerConfig struct {
	// System identifies the RPC protocol (for example SystemGRPC or
	// SystemConnect) recorded in the rpc_system label.
	System string

	// Procedures is an optional allowlist of RPC procedures (in
	// "/pkg.Service/Method" or "pkg.Service/Method" form). When non-empty,
	// calls for procedures outside the allowlist are recorded with
	// rpc_service="_OTHER" and rpc_method="_OTHER".
	Procedures []string

	// Buckets sets the latency histogram upper bounds in seconds. Nil uses
	// the default OpenTelemetry duration buckets. The slice is cloned.
	Buckets []float64

	// HistogramOptions passes extra options to the latency histogram (such as
	// notch.WithNativeBuckets or notch.WithMaxSeries). The "seconds" unit and
	// exemplar flag are owned by rpcmetrics.
	HistogramOptions []notch.Option

	// Exemplars extracts a TraceContext from the call's context to attach as
	// a histogram exemplar. Non-nil enables notch.WithExemplars() on the
	// histogram (part of the metric's identity). Return a zero TraceContext
	// when the span is not sampled (check sc.IsSampled()).
	Exemplars func(context.Context) notch.TraceContext
}

// ClientConfig configures an RPC Client.
type ClientConfig struct {
	// System identifies the RPC protocol (for example SystemGRPC or
	// SystemConnect) recorded in the rpc_system label.
	System string

	// Procedures is an optional allowlist of RPC procedures (in
	// "/pkg.Service/Method" or "pkg.Service/Method" form). When non-empty,
	// calls for procedures outside the allowlist are recorded with
	// rpc_service="_OTHER" and rpc_method="_OTHER".
	Procedures []string

	// Buckets sets the latency histogram upper bounds in seconds. Nil uses
	// the default OpenTelemetry duration buckets. The slice is cloned.
	Buckets []float64

	// HistogramOptions passes extra options to the latency histogram. The
	// "seconds" unit and exemplar flag are owned by rpcmetrics.
	HistogramOptions []notch.Option

	// Exemplars extracts a TraceContext from the call's context to attach as
	// a histogram exemplar. Non-nil enables notch.WithExemplars() on the
	// histogram (part of the metric's identity). Return a zero TraceContext
	// when the span is not sampled (check sc.IsSampled()).
	Exemplars func(context.Context) notch.TraceContext
}

type procPair struct {
	service string
	method  string
}

type common struct {
	scope       *notch.Scope
	duration    *notch.HistogramVec
	active      *notch.IntGauge
	durationKey string
	activeKey   string
	system      string
	procedures  map[string]procPair
	trace       func(context.Context) notch.TraceContext
}

// A Server records RPC server call durations and active calls in flight.
// It is safe for concurrent use.
type Server struct {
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
func NewServer(scope *notch.Scope, cfg ServerConfig) (*Server, error) {
	c, err := register(scope, "server", cfg.System, cfg.Procedures, cfg.Buckets, cfg.HistogramOptions, cfg.Exemplars)
	if err != nil {
		return nil, err
	}
	return &Server{common: c}, nil
}

// NewClient registers the RPC client metrics in scope and returns a Client.
// Calling NewClient again with the same scope and metric identity returns a
// Client sharing the same series. Errors wrap notch.ErrInvalid or
// notch.ErrConflict.
func NewClient(scope *notch.Scope, cfg ClientConfig) (*Client, error) {
	c, err := register(scope, "client", cfg.System, cfg.Procedures, cfg.Buckets, cfg.HistogramOptions, cfg.Exemplars)
	if err != nil {
		return nil, err
	}
	return &Client{common: c}, nil
}

func register(
	scope *notch.Scope,
	side string,
	system string,
	procedures []string,
	buckets []float64,
	extra []notch.Option,
	trace func(context.Context) notch.TraceContext,
) (common, error) {
	var procs map[string]procPair
	if len(procedures) > 0 {
		procs = make(map[string]procPair, len(procedures)*2)
		for _, p := range procedures {
			svc, meth, ok := splitProcedure(p)
			if !ok {
				return common{}, fmt.Errorf("%w: invalid RPC procedure %q", notch.ErrInvalid, p)
			}
			pair := procPair{service: svc, method: meth}
			canonical := svc + "/" + meth
			procs[canonical] = pair
			procs["/"+canonical] = pair
		}
	}

	var b []float64
	if buckets == nil {
		b = defaultBuckets()
	} else {
		b = slices.Clone(buckets)
	}

	hopts := make([]any, 0, len(extra)+2)
	for _, opt := range extra {
		if opt != nil {
			hopts = append(hopts, opt)
		}
	}
	// Package owns the seconds unit and exemplar flag.
	hopts = append(hopts, histogramUnit)
	if trace != nil {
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
	durationName := "rpc_" + side + "_duration_seconds"
	activeName := "rpc_" + side + "_active_requests"

	ms, err := link.Register(scope, []link.Spec{
		{Kind: link.Histogram, Name: durationName, Help: durationHelp, LabelNames: labelNames, Bounds: b, Options: hopts},
		{Kind: link.IntGauge, Name: activeName, Help: activeHelp},
	})
	if err != nil {
		return common{}, err
	}

	prefix := ""
	if link.ScopeMeta != nil {
		prefix, _, _ = link.ScopeMeta(scope)
	}

	return common{
		scope:       scope,
		duration:    ms[0].(*notch.HistogramVec),
		active:      ms[1].(*notch.IntGauge),
		durationKey: prefix + durationName,
		activeKey:   prefix + activeName,
		system:      system,
		procedures:  procs,
		trace:       trace,
	}, nil
}

// Scope returns the scope the Server's metrics were registered in.
func (s *Server) Scope() *notch.Scope { return s.scope }

// DurationMetric returns the full registered name of the duration histogram,
// including any scope prefix.
func (s *Server) DurationMetric() string { return s.durationKey }

// ActiveMetric returns the full registered name of the active calls gauge,
// including any scope prefix.
func (s *Server) ActiveMetric() string { return s.activeKey }

// Scope returns the scope the Client's metrics were registered in.
func (c *Client) Scope() *notch.Scope { return c.scope }

// DurationMetric returns the full registered name of the duration histogram,
// including any scope prefix.
func (c *Client) DurationMetric() string { return c.durationKey }

// ActiveMetric returns the full registered name of the active calls gauge,
// including any scope prefix.
func (c *Client) ActiveMetric() string { return c.activeKey }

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
	svc, meth := c.resolve(procedure)
	return Call{
		duration: c.duration,
		active:   c.active,
		trace:    c.trace,
		system:   c.system,
		service:  svc,
		method:   meth,
		start:    since(),
	}
}

func (c *common) resolve(procedure string) (service, method string) {
	if c.procedures != nil {
		if pair, ok := c.procedures[procedure]; ok {
			return pair.service, pair.method
		}
		return other, other
	}
	if svc, meth, ok := splitProcedure(procedure); ok {
		return svc, meth
	}
	return other, other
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
// End and EndPanic are idempotent; calling them on a zero Call is a no-op.
type Call struct {
	duration *notch.HistogramVec
	active   *notch.IntGauge
	trace    func(context.Context) notch.TraceContext
	system   string
	service  string
	method   string
	start    time.Duration
	done     bool
}

// End finishes the call, decrements the active calls gauge, and records its
// duration with the normalized status code. An empty code or CodeOK records an
// empty error_type; any other code records error_type equal to the normalized
// status code.
func (c *Call) End(ctx context.Context, code string) {
	if c == nil || c.done || c.duration == nil {
		return
	}
	c.done = true
	c.active.Dec()
	elapsed := float64(since()-c.start) / 1e9
	status := NormalizeCode(code)
	errType := ""
	if status != CodeOK {
		errType = status
	}
	d := c.duration.With(c.system, c.service, c.method, status, errType)
	if c.trace != nil && ctx != nil {
		d.ObserveWithExemplar(elapsed, c.trace(ctx))
	} else {
		d.Observe(elapsed)
	}
}

// EndPanic finishes a panicked call, decrements the active calls gauge, and
// records rpc_status_code="internal" and error_type="panic".
func (c *Call) EndPanic(ctx context.Context) {
	if c == nil || c.done || c.duration == nil {
		return
	}
	c.done = true
	c.active.Dec()
	elapsed := float64(since()-c.start) / 1e9
	d := c.duration.With(c.system, c.service, c.method, CodeInternal, "panic")
	if c.trace != nil && ctx != nil {
		d.ObserveWithExemplar(elapsed, c.trace(ctx))
	} else {
		d.Observe(elapsed)
	}
}
