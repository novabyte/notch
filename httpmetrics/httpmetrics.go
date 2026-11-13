// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// other is the value of a method, status code or error type outside the
// known ones, as in the OpenTelemetry semantic conventions.
const other = "_OTHER"

// epoch is the origin of since.
var epoch = time.Now()

// since returns the monotonic time since epoch. Unlike time.Now, it doesn't
// read the wall clock, which takes longer on some systems. Tests replace
// it.
var since = func() time.Duration {
	return time.Since(epoch)
}

// defaultMaxSeries caps the series of a latency histogram, in case a
// WithRoute function returns raw paths: about 50 routes, each with 2
// methods and 20 status codes.
const defaultMaxSeries = 2000

// A ServerOption configures the metrics of a Server.
type ServerOption interface {
	server(*config)
}

// A ClientOption configures the metrics of a Client.
type ClientOption interface {
	client(*config)
}

// An Option configures the metrics of a Server or of a Client: it's both a
// ServerOption and a ClientOption. WithBuckets, WithExemplars and
// WithHistogramOptions are part of the metrics' identity, as options are
// in package notch: a Server or Client registered again in the same scope
// needs the same ones.
type Option interface {
	ServerOption
	ClientOption
}

type option func(*config)

func (o option) server(c *config) { o(c) }
func (o option) client(c *config) { o(c) }

type serverOption func(*config)

func (o serverOption) server(c *config) { o(c) }

type config struct {
	buckets   []float64
	trace     func(*http.Request) notch.TraceContext
	route     func(*http.Request) string
	histogram []any
}

// WithBuckets sets the bucket upper bounds, in seconds, of the latency
// histogram. They must increase. The default ones, which the OpenTelemetry
// semantic conventions recommend, are 0.005, 0.01, 0.025, 0.05, 0.075, 0.1,
// 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5 and 10.
func WithBuckets(bounds []float64) Option {
	return option(func(c *config) { c.buckets = bounds })
}

// WithHistogramOptions passes opts to the latency histogram, such as
// notch.WithNativeBuckets for native buckets next to the classic ones,
// notch.WithMaxSeries to change its cap of 2,000 series (0 removes it),
// notch.WithStripes or notch.WithIdleTimeout. They come after the
// package's own (its unit, its cap and WithExemplars' option), so they
// can change them, and each call adds to the options of the calls before
// it. As in package notch, they're part of the histogram's identity, but
// for notch.WithStripes: a Server or Client registered again in the same
// scope needs the same ones.
func WithHistogramOptions(opts ...notch.Option) Option {
	list := make([]any, len(opts))
	for i, o := range opts {
		list[i] = o
	}
	return option(func(c *config) { c.histogram = append(c.histogram, list...) })
}

// WithExemplars records an exemplar with each request's latency (see
// notch.WithExemplars), with the trace context trace returns for the
// request, typically from the span a tracing middleware put in its
// context, so the package needs no tracing library. With OpenTelemetry:
//
//	server := notch.Must(httpmetrics.NewServer(reg.Scope(), httpmetrics.WithExemplars(func(r *http.Request) notch.TraceContext {
//		sc := trace.SpanContextFromContext(r.Context())
//		return notch.TraceContext{TraceID: sc.TraceID(), SpanID: sc.SpanID()}
//	})))
//
// A zero trace ID records no exemplar. A Server calls trace with the
// request its handler got, after the handler returned, and a Client with
// the request it sent, once the response headers arrived, so wrap the
// handler or round tripper inside the tracing middleware. trace must be
// safe for concurrent use, and recording stays free of allocations if it
// doesn't allocate. The latency histogram keeps an exemplar per bucket,
// and the option is part of its identity like WithBuckets: a Server or
// Client registered again in the same scope needs it too, but may pass
// another function.
func WithExemplars(trace func(*http.Request) notch.TraceContext) Option {
	return option(func(c *config) { c.trace = trace })
}

// WithRoute makes a Server take the route of each request from route, for
// routers other than http.ServeMux, such as chi or gorilla/mux. The Server
// calls route once per request, CONNECT requests included, with the
// request its handler got, after the handler returned or panicked. A
// non-empty result is the http_route label as is; for an empty one, the
// Server falls back to the ServeMux pattern (see Server.Wrap), such as
// that of a mux the router is mounted under.
//
// Each route is a series, so route must return values from a bounded set,
// such as the router's route templates ("/users/{id}"), never raw paths
// (the histogram's cap of series limits the damage if it does). It must
// be safe for concurrent use, and recording stays free of allocations if
// it doesn't allocate.
//
// Routers keep the route they matched in the context of the request they
// pass to their handlers and middleware, which a handler wrapping the
// router doesn't see, so install Wrap as a middleware inside the router.
// With chi:
//
//	server := notch.Must(httpmetrics.NewServer(reg.Scope(), httpmetrics.WithRoute(func(r *http.Request) string {
//		return chi.RouteContext(r.Context()).RoutePattern()
//	})))
//	router := chi.NewRouter()
//	router.Use(server.Wrap)
//
// The option isn't part of the metrics' identity: a Server registered again
// in the same scope may pass another function, or none. It's a
// ServerOption only, since client requests have no route.
func WithRoute(route func(*http.Request) string) ServerOption {
	return serverOption(func(c *config) { c.route = route })
}

func newConfig() config {
	return config{buckets: []float64{.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10}}
}

// register registers a latency histogram with the variable labels
// labelNames and a gauge of requests in flight, configured by c, both or
// neither.
func register(scope *notch.Scope, side string, labelNames []string, c config) (*notch.HistogramVec, *notch.IntGauge, error) {
	var durationHelp, activeHelp string
	if side == "server" {
		durationHelp = "Duration of HTTP server requests, until the handler returned."
		activeHelp = "Number of HTTP server requests being handled."
	} else {
		durationHelp = "Duration of HTTP client requests, until the response headers arrived."
		activeHelp = "Number of HTTP client requests waiting for their response headers."
	}
	hopts := []any{notch.WithUnit("seconds"), notch.WithMaxSeries(defaultMaxSeries)}
	if c.trace != nil {
		hopts = append(hopts, notch.WithExemplars())
	}
	ms, err := link.Register(scope, []link.Spec{
		{Kind: link.Histogram, Name: "http_" + side + "_request_duration_seconds", Help: durationHelp, LabelNames: labelNames, Bounds: c.buckets, Options: append(hopts, c.histogram...)},
		{Kind: link.IntGauge, Name: "http_" + side + "_active_requests", Help: activeHelp},
	})
	if err != nil {
		return nil, nil, err
	}
	return ms[0].(*notch.HistogramVec), ms[1].(*notch.IntGauge), nil
}

// method returns the label value of a request method: the method if it's
// a standard one, else "_OTHER". An empty method is GET, as in
// http.Request.
func method(m string) string {
	switch m {
	case "", http.MethodGet:
		return http.MethodGet
	case http.MethodHead:
		return http.MethodHead
	case http.MethodPost:
		return http.MethodPost
	case http.MethodPut:
		return http.MethodPut
	case http.MethodPatch:
		return http.MethodPatch
	case http.MethodDelete:
		return http.MethodDelete
	case http.MethodConnect:
		return http.MethodConnect
	case http.MethodOptions:
		return http.MethodOptions
	case http.MethodTrace:
		return http.MethodTrace
	}
	return other
}

// codes holds every status code from 000 to 999 as three digits.
var codes = func() string {
	var b strings.Builder
	b.Grow(3000)
	for i := range 1000 {
		if i < 100 {
			b.WriteByte('0')
		}
		if i < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.Itoa(i))
	}
	return b.String()
}()

// code returns the label value of a status code: its three digits, or
// "_OTHER" outside 0 to 999.
func code(c int) string {
	if c < 0 || c > 999 {
		return other
	}
	return codes[3*c : 3*c+3]
}
