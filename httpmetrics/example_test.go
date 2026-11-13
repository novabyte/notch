// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/httpmetrics"
)

// printCounts prints the request counts and requests in flight of a
// scrape, whose durations vary from run to run.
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
	server := notch.Must(httpmetrics.NewServer(reg.Scope()))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "user "+r.PathValue("id"))
	})
	mux.Handle("GET /metrics", reg.Handler())
	h := server.Wrap(mux)

	for _, target := range []string{"/users/1", "/users/2", "/groups/1"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
	}

	printCounts(reg)
	// Output:
	// http_server_active_requests 0
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 2
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route=""} 1
}

type requestIDKey struct{}

// A middleware that passes on a copy of the request, here to add a request
// ID to its context, hides the ServeMux's pattern from Wrap, unless Route
// wraps the mux inside it.
func ExampleRoute() {
	reg := notch.NewRegistry()
	server := notch.Must(httpmetrics.NewServer(reg.Scope()))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "user "+r.PathValue("id"))
	})
	requestID := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, "id")))
		})
	}
	h := server.Wrap(requestID(httpmetrics.Route(mux)))

	for _, target := range []string{"/users/1", "/users/2", "/groups/1"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
	}

	printCounts(reg)
	// Output:
	// http_server_active_requests 0
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 2
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route=""} 1
}

// A ServeMux behind http.StripPrefix sees the path without the prefix. In
// Route, its pattern follows the outer one in the route.
func ExampleRoute_stripPrefix() {
	reg := notch.NewRegistry()
	server := notch.Must(httpmetrics.NewServer(reg.Scope()))

	api := http.NewServeMux()
	api.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "user "+r.PathValue("id"))
	})
	root := http.NewServeMux()
	root.Handle("/api/", http.StripPrefix("/api", httpmetrics.Route(api)))
	h := server.Wrap(root)

	for _, target := range []string{"/api/users/1", "/api/users/2", "/api/groups/1"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
	}

	printCounts(reg)
	// Output:
	// http_server_active_requests 0
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/api/users/{id}"} 2
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route="/api/"} 1
}

type routeKey struct{}

func ExampleWithRoute() {
	reg := notch.NewRegistry()
	server := notch.Must(httpmetrics.NewServer(reg.Scope(), httpmetrics.WithRoute(func(r *http.Request) string {
		// With chi: return chi.RouteContext(r.Context()).RoutePattern()
		route, _ := r.Context().Value(routeKey{}).(string)
		return route
	})))

	// router stands for a router other than http.ServeMux: it passes each
	// request to its middleware, here server.Wrap, with the route template
	// it matched, if any, in the request's context.
	users := server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "user")
	}))
	notFound := server.Wrap(http.NotFoundHandler())
	router := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/users/") {
			users.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), routeKey{}, "/users/{id}")))
			return
		}
		notFound.ServeHTTP(w, r)
	})

	for _, target := range []string{"/users/1", "/users/2", "/groups/1"} {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
	}

	printCounts(reg)
	// Output:
	// http_server_active_requests 0
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 2
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route=""} 1
}

// Native buckets, which Prometheus scrapes in its protobuf format, add
// exponential buckets about 9% wide wherever latencies land, next to the
// classic buckets that the text format and OpenMetrics write.
func ExampleWithHistogramOptions() {
	reg := notch.NewRegistry()
	native := httpmetrics.WithHistogramOptions(notch.WithNativeBuckets(1.1, 160))
	server := notch.Must(httpmetrics.NewServer(reg.Scope(), native))
	h := server.Wrap(http.NotFoundHandler())
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	printCounts(reg)

	// The options are part of the histogram's identity.
	_, err := httpmetrics.NewServer(reg.Scope())
	fmt.Println(errors.Is(err, notch.ErrConflict))
	// Output:
	// http_server_active_requests 0
	// http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route=""} 1
	// true
}

func ExampleClient() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	reg := notch.NewRegistry()
	// A Tagged scope per remote service tells their requests apart.
	payments := notch.Must(httpmetrics.NewClient(reg.Scope().Tagged(notch.Labels{"client": "payments"})))
	client := &http.Client{Transport: payments.Wrap(srv.Client().Transport)}

	for _, method := range []string{"GET", "GET", "DELETE"} {
		req, _ := http.NewRequest(method, srv.URL, nil)
		resp, err := client.Do(req)
		if err != nil {
			fmt.Println(err)
			return
		}
		_ = resp.Body.Close()
	}

	printCounts(reg)
	// Output:
	// http_client_active_requests{client="payments"} 0
	// http_client_request_duration_seconds_count{client="payments",http_request_method="DELETE",http_response_status_code="405",error_type="405"} 1
	// http_client_request_duration_seconds_count{client="payments",http_request_method="GET",http_response_status_code="200",error_type=""} 2
}
