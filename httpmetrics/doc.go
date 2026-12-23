// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package httpmetrics instruments HTTP servers and clients with metrics
// from a notch.Scope: a latency histogram by method, status code and, on
// servers, route, and the number of requests in flight.
//
//	reg := notch.NewRegistry()
//	server := notch.Must(httpmetrics.NewServer(reg.Scope()))
//	mux := http.NewServeMux()
//	mux.HandleFunc("GET /users/{id}", getUser)
//	http.ListenAndServe(":8080", server.Wrap(mux))
//
//	client := notch.Must(httpmetrics.NewClient(reg.Scope().Tagged(notch.Labels{"client": "payments"})))
//	payments := &http.Client{Transport: client.Wrap(nil)}
//
// A library that wraps its handlers or transports takes the scope from
// the program, which passes a scope from notch.NewDiscard if it wants no
// metrics.
//
// The names are those of the OpenTelemetry semantic conventions for HTTP
// as Prometheus writes them when it receives them over OTLP, and the labels
// are some of their attributes, written the same way, so dashboards and
// alerts written for either work with both:
//
//	Metric                                Labels
//	http_server_request_duration_seconds  http_request_method, http_response_status_code, http_route
//	http_server_active_requests
//	http_client_request_duration_seconds  http_request_method, http_response_status_code, error_type
//	http_client_active_requests
//
// The histograms count the requests too: rate(..._count[5m]) is the
// request rate. Their default buckets are those the conventions recommend,
// from 5ms to 10s, and their unit is seconds (see notch.WithUnit), which
// the otlp package sends as s, the conventions' unit.
//
// Methods other than CONNECT, DELETE, GET, HEAD, OPTIONS,
// PATCH, POST, PUT and TRACE are "_OTHER", and status codes are their three
// digits. A server's route is the path of the http.ServeMux pattern that
// matched the request (see Server.Wrap, and Route for middleware that
// copies the request or strips a prefix), or for other routers the route
// template a WithRoute function returns. A client's error type is empty for
// a successful request, the status code for a response with an error
// status, and "timeout", "canceled" or "_OTHER" for a request that failed
// without a response (see Client.Wrap).
//
// Each latency histogram inherits the registry's default series cap
// (2,000 unless changed with notch.WithDefaultMaxSeries). Once it's full,
// new label combinations go to an overflow series. To override the cap
// for a histogram, use WithHistogramOptions(notch.WithMaxSeries(n)).
// Either option takes 0 for no cap.
//
// NewServer takes ServerOptions and NewClient ClientOptions. WithBuckets,
// WithExemplars and WithHistogramOptions are both, and WithRoute is only a
// ServerOption, so passing it to NewClient doesn't compile.
//
// Registration is idempotent, as in package notch: NewServer and
// NewClient with the same scope and options return metrics that share
// their series, whether or not they pass WithRoute, which isn't part of
// the metrics' identity. Tell servers or clients apart with Tagged scopes,
// such as a "client" label per remote service. A registration registers
// the histogram and the gauge, or neither if one of them conflicts with a
// metric registered before.
//
// Recording a client request doesn't allocate, and recording a server
// request allocates only the writer its handler gets (but see Route for
// routes joined behind http.StripPrefix), as long as the WithRoute and
// WithExemplars functions don't allocate.
package httpmetrics
