// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package httpmetrics instruments HTTP servers and clients with metrics
// from a notch.Scope: a latency histogram and the number of requests in flight.
//
//	reg := notch.NewRegistry()
//	server := notch.Must(httpmetrics.NewServer(reg.Scope(), httpmetrics.ServerConfig{}))
//	mux := http.NewServeMux()
//	mux.HandleFunc("GET /users/{id}", getUser)
//	// Serve /metrics on a separate internal/admin mux rather than the public mux.
//	http.ListenAndServe(":8080", server.Wrap(mux))
//
//	client := notch.Must(httpmetrics.NewClient(
//		reg.Scope().Tagged(notch.Labels{"client": "payments"}),
//		httpmetrics.ClientConfig{},
//	))
//	payments := &http.Client{Transport: client.Wrap(nil)}
//
// A library that wraps its handlers or transports takes the scope from
// the program, which passes a scope from notch.NewDiscard if it wants no
// metrics.
//
// The metric and label names follow the OpenTelemetry HTTP semantic
// conventions in Prometheus format (subset of core attributes; server and
// client host/scheme/port attributes are omitted to keep series cardinality
// bounded):
//
//	Metric                                Labels
//	http_server_request_duration_seconds  http_request_method, http_response_status_code, http_route, error_type
//	http_server_active_requests
//	http_client_request_duration_seconds  http_request_method, http_response_status_code, error_type
//	http_client_active_requests
//
// The histograms count the requests too: rate(..._count[5m]) is the
// request rate. Their default buckets are those the conventions recommend,
// from 5ms to 10s, and their unit is seconds (see notch.WithUnit), which
// the otlp package sends as s, the conventions' unit.
//
// Methods other than CONNECT, DELETE, GET, HEAD, OPTIONS, PATCH, POST, PUT
// and TRACE are "_OTHER", and status codes are their three digits. A server's
// route is taken from ServerConfig.Route, ServerConfig.Procedures (for
// ConnectRPC and gRPC handlers), RecordPattern, or the path of the
// http.ServeMux pattern that matched the request. A server's error_type is
// "panic" when the handler panicked, the status code for 5xx (or <100)
// responses, "canceled" when the request context ended before any response
// header was sent, and empty otherwise. A client's error_type is empty for a
// successful response, the status code for 4xx/5xx (or <100) responses, and
// "timeout", "canceled" or "_OTHER" for requests that failed without a
// response.
//
// For ConnectRPC and gRPC services, HTTP middleware alone cannot observe RPC
// errors sent in HTTP/2 trailers or streaming end-of-stream frames over HTTP
// 200; pair httpmetrics with package rpcmetrics in your RPC interceptors.
//
// When using package overload outside httpmetrics, bind overload signals to
// prefixed or tagged servers via server.Scope() (for example
// overload.HTTPThroughput().In(server.Scope())). Because overload sheds
// requests before they reach httpmetrics, service-level availability SLOs
// should count both HTTP server errors and overload sheds in the numerator
// and total offered requests in the denominator:
//
//	bad  = sum(rate(http_server_request_duration_seconds_count{error_type!=""}[5m]))
//	     + sum(rate(overload_shed_total[5m]))
//	good = sum(rate(http_server_request_duration_seconds_count{error_type=""}[5m]))
//	slo  = good / (good + bad)
//
// Each latency histogram inherits the registry's default series cap (2,000
// unless changed with notch.WithDefaultMaxSeries). Once full, new label
// combinations go to an overflow series. Override the cap per histogram with
// HistogramOptions: []notch.Option{notch.WithMaxSeries(n)} (0 removes it).
//
// Registration is idempotent, as in package notch: NewServer and NewClient
// with the same scope and metric identity (Buckets, HistogramOptions, and
// whether Exemplars is set) share their series. Tell servers or clients apart
// with Tagged scopes, such as a "client" label per remote service.
//
// Once a series exists, recording a client request adds no allocations on the
// hot path (http.Client.Timeout and transport errors themselves may still
// allocate), and recording a server request allocates only the response writer
// (1 allocation, unless CapturePattern is enabled), provided Route, Filter and
// Exemplars do not allocate.
package httpmetrics
