// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"context"
	"errors"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/novabyte/notch"
)

// ClientConfig configures a Client. Buckets, HistogramOptions and whether
// Exemplars is non-nil are part of the metrics' identity, as options are in
// package notch: a Client registered again in the same scope needs the same
// ones.
type ClientConfig struct {
	// Buckets sets the bucket upper bounds, in seconds, of the latency
	// histogram. They must increase. Nil uses the OpenTelemetry default
	// buckets (0.005 to 10s). The slice is cloned during NewClient.
	Buckets []float64

	// HistogramOptions passes extra options to the latency histogram, such as
	// notch.WithNativeBuckets, notch.WithMaxSeries, notch.WithStripes or
	// notch.WithIdleTimeout. httpmetrics always owns the "seconds" unit and
	// exemplar flag.
	HistogramOptions []notch.Option

	// Exemplars records an exemplar with each request's latency using the
	// TraceContext it returns. With OpenTelemetry, check sc.IsSampled() so
	// unsampled traces don't overwrite sampled exemplars:
	//
	//	Exemplars: func(r *http.Request) notch.TraceContext {
	//		sc := trace.SpanContextFromContext(r.Context())
	//		if !sc.IsSampled() {
	//			return notch.TraceContext{}
	//		}
	//		return notch.TraceContext{TraceID: sc.TraceID(), SpanID: sc.SpanID()}
	//	}
	//
	// Non-nil enables notch.WithExemplars() on the histogram (part of identity).
	Exemplars func(*http.Request) notch.TraceContext
}

// A Client records metrics about the requests of the round trippers it
// wraps: http_client_request_duration_seconds by method, status code and
// error type, and http_client_active_requests. It's safe for concurrent
// use.
type Client struct {
	scope          *notch.Scope
	duration       *notch.HistogramVec
	active         *notch.IntGauge
	durationMetric string
	activeMetric   string
	trace          func(*http.Request) notch.TraceContext
}

// NewClient registers the client metrics in scope and returns a Client
// that records them. Calling it again with a scope of the same registry,
// prefix and constant labels returns a Client that records into the same
// series. Errors wrap notch.ErrInvalid or notch.ErrConflict.
func NewClient(scope *notch.Scope, cfg ClientConfig) (*Client, error) {
	duration, active, durName, actName, err := register(
		scope,
		"client",
		[]string{"http_request_method", "http_response_status_code", "error_type"},
		cfg.Buckets,
		cfg.HistogramOptions,
		cfg.Exemplars != nil,
	)
	if err != nil {
		return nil, err
	}
	return &Client{
		scope:          scope,
		duration:       duration,
		active:         active,
		durationMetric: durName,
		activeMetric:   actName,
		trace:          cfg.Exemplars,
	}, nil
}

// Scope returns the scope the Client's metrics were registered in.
func (c *Client) Scope() *notch.Scope { return c.scope }

// DurationMetric returns the full registered name of the latency histogram,
// including any scope prefix.
func (c *Client) DurationMetric() string { return c.durationMetric }

// ActiveMetric returns the full registered name of the active requests gauge,
// including any scope prefix.
func (c *Client) ActiveMetric() string { return c.activeMetric }

// Wrap returns a round tripper that calls rt and records its requests. A
// nil rt is http.DefaultTransport, as in http.Client.
//
// A request is recorded when rt returns, with the duration until then,
// which is when the response headers arrived: reading the body isn't
// included, and the body is passed on untouched. If the Exemplars callback
// panics after rt returned a response, Wrap closes resp.Body before the panic
// propagates. A request that got a response is recorded with its status code
// and an empty error type, unless the status code is an error for a client in
// the OpenTelemetry semantic conventions (400 and above, or below 100): then
// the error type is the status code too, as in error_type="503". One that
// failed is recorded with an empty status code and the error type "timeout"
// for an expired deadline (such as http.Client.Timeout's), "canceled" for a
// canceled context, or "_OTHER".
//
// http.Client.CloseIdleConnections reaches rt through the round tripper,
// whose CloseIdleConnections method calls rt's, if rt has one.
func (c *Client) Wrap(rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		rt = http.DefaultTransport
	}
	return &transport{c: c, next: rt}
}

type transport struct {
	c    *Client
	next http.RoundTripper
}

func (t *transport) RoundTrip(req *http.Request) (resp *http.Response, err error) {
	c := t.c
	c.active.Inc()
	reqMethod := method(req.Method)
	returned := false
	defer func() {
		c.active.Dec()
		if !returned && err == nil && resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
	}()
	start := since()
	resp, err = t.next.RoundTrip(req)
	elapsed := float64(since()-start) / 1e9
	status, errType := "", ""
	if err == nil && resp != nil {
		status = code(resp.StatusCode)
		if resp.StatusCode < 100 || resp.StatusCode >= 400 {
			errType = status
		}
	} else {
		errType = errorType(req.Context(), err)
	}
	d := c.duration.With(reqMethod, status, errType)
	if c.trace != nil {
		d.ObserveWithExemplar(elapsed, c.trace(req))
	} else {
		d.Observe(elapsed)
	}
	returned = true
	return resp, err
}

func (t *transport) CloseIdleConnections() {
	if c, ok := t.next.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// errorType returns the error type label value of a request with the
// context ctx that failed with err. A transport may return an error that
// doesn't say why, such as "net/http: request canceled", when the context
// ends, or when http.Client.Timeout cancels the request just before its
// context's deadline expires.
func errorType(ctx context.Context, err error) string {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		} else if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
			return "timeout"
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return "timeout"
	}
	if timeout(err) {
		return "timeout"
	}
	return other
}

// timeout reports whether err or an error in the tree it wraps has a
// Timeout method that returns true. errors.As would stop at the first error
// with the method, such as a *url.Error that doesn't see a timeout wrapped
// in another error.
func timeout(err error) bool {
	if t, ok := err.(interface{ Timeout() bool }); ok && t.Timeout() {
		return true
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return timeout(e.Unwrap())
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), timeout)
	}
	return false
}
