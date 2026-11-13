// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/novabyte/notch"
)

// routeContext holds the route a testRouter matched, as chi's context
// does.
type routeContext struct{ route string }

type routeKey struct{}

func withRouteContext(r *http.Request, rc *routeContext) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), routeKey{}, rc))
}

// contextRoute returns the route a testRouter put in the context of r,
// without allocating.
func contextRoute(r *http.Request) string {
	if rc, ok := r.Context().Value(routeKey{}).(*routeContext); ok {
		return rc.route
	}
	return ""
}

// testRouter routes as chi does: it passes the request to its middleware
// with an empty route context, and fills the context in once it matches
// a route, inside the middleware. A template ending with "{id}" matches
// any path with the prefix before it, the others only themselves.
type testRouter struct {
	middleware func(http.Handler) http.Handler
	templates  []string
	handler    http.HandlerFunc
}

func (rt *testRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rc := new(routeContext)
	rt.middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, tmpl := range rt.templates {
			prefix, wildcard := strings.CutSuffix(tmpl, "{id}")
			if r.URL.Path == tmpl || wildcard && strings.HasPrefix(r.URL.Path, prefix) {
				rc.route = tmpl
				rt.handler(w, r)
				return
			}
		}
		http.NotFound(w, r)
	})).ServeHTTP(w, withRouteContext(r, rc))
}

func TestRoute(t *testing.T) {
	for _, tc := range []struct{ method, pattern, want string }{
		{"GET", "", ""},
		{"GET", "/", "/"},
		{"GET", "GET /users/{id}", "/users/{id}"},
		{"GET", "GET \t /a", "/a"},
		{"POST", "POST\t/a/{rest...}", "/a/{rest...}"},
		{"GET", "example.com/", "/"},
		{"GET", "GET example.com/a/{b}", "/a/{b}"},
		{"CONNECT", "CONNECT /a/", ""},
	} {
		if got := patternRoute(tc.method, tc.pattern); got != tc.want {
			t.Errorf("patternRoute of %s with pattern %q = %q, want %q", tc.method, tc.pattern, got, tc.want)
		}
	}
	// A request without a URL has an empty path.
	rw := new(responseWriter)
	rw.setPattern(&http.Request{Method: "GET", Pattern: "/a"})
	if rw.route != "/a" || rw.path != "" {
		t.Errorf("route %q and path %q of a request without a URL", rw.route, rw.path)
	}
}

func TestJoin(t *testing.T) {
	for _, tc := range []struct{ outer, outerPath, inner, innerPath, want string }{
		{"/api/", "/api/users/1", "/users/{id}", "/users/1", "/api/users/{id}"},
		{"/api/", "/api/", "/{$}", "/", "/api/{$}"},
		{"/api/", "/api/x", "/", "/x", "/api/"},
		{"/api/v1/", "/api/v1/users/1", "/v1/users/{id}", "/v1/users/1", "/api/v1/users/{id}"},
		{"/{tenant}/", "/acme/users/1", "/users/{id}", "/users/1", "/{tenant}/users/{id}"},
		{"/", "/x/users/1", "/users/{id}", "/users/1", "/users/{id}"},
		{"/api/{$}", "/api/x/y", "/y", "/y", "/api/y"},
		// A path rewritten rather than stripped: the inner route wins.
		{"/api/", "/API/users/1", "/api/users/{id}", "/api/users/1", "/api/users/{id}"},
	} {
		var c joinCache
		for range 2 {
			if got := c.join(tc.outer, tc.outerPath, tc.inner, tc.innerPath); got != tc.want {
				t.Errorf("join of %q (%s) and %q (%s) = %q, want %q", tc.outer, tc.outerPath, tc.inner, tc.innerPath, got, tc.want)
			}
		}
	}

	// The cache holds up to maxJoined routes.
	var c joinCache
	for i := range maxJoined + 1 {
		inner := fmt.Sprintf("/%d", i)
		if got := c.join("/api/", "/api"+inner, inner, inner); got != "/api"+inner {
			t.Fatalf("join of /api/ and %s = %q", inner, got)
		}
	}
	if n := len(*c.m.Load()); n != maxJoined {
		t.Errorf("%d routes cached, want %d", n, maxJoined)
	}
}

// requestID is a middleware that passes on a copy of the request, with
// an ID in its context, as request ID, authentication and tracing
// middleware do. Its writer has an Unwrap method if unwrap is set.
func requestID(next http.Handler, unwrap bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unwrap {
			w = &unwrapWriter{w}
		} else {
			w = &plainWrapper{w}
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, "id")))
	})
}

type requestIDKey struct{}

// plainWrapper is a middleware's writer without an Unwrap method.
type plainWrapper struct{ http.ResponseWriter }

// TestServerRouteMiddleware checks that Route passes the pattern of the
// ServeMux it wraps to the Wraps around a middleware that copies the
// request, through the writers the middleware wraps, and that without
// Route, or without an Unwrap method on the middleware's writer, the
// route is empty.
func TestServerRouteMiddleware(t *testing.T) {
	reg := notch.NewRegistry()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {})
	for _, tc := range []struct {
		handler string
		h       func(*Server) http.Handler
	}{
		{"route", func(s *Server) http.Handler { return s.Wrap(requestID(Route(mux), true)) }},
		{"nested", func(s *Server) http.Handler {
			inner := notch.Must(NewServer(reg.Scope().Tagged(notch.Labels{"handler": "nested-inner"})))
			return s.Wrap(requestID(inner.Wrap(Route(mux)), true))
		}},
		{"no-route", func(s *Server) http.Handler { return s.Wrap(requestID(mux, true)) }},
		{"no-unwrap", func(s *Server) http.Handler { return s.Wrap(requestID(Route(mux), false)) }},
		{"no-wrap", func(s *Server) http.Handler { return Route(mux) }},
	} {
		h := tc.h(notch.Must(NewServer(reg.Scope().Tagged(notch.Labels{"handler": tc.handler}))))
		for _, target := range []string{"/items/1", "/items/2", "/other"} {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
		}
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_server_request_duration_seconds_count{handler="nested",http_request_method="GET",http_response_status_code="200",http_route="/items/{id}"} 2`,
		`http_server_request_duration_seconds_count{handler="nested",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="nested-inner",http_request_method="GET",http_response_status_code="200",http_route="/items/{id}"} 2`,
		`http_server_request_duration_seconds_count{handler="nested-inner",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="no-route",http_request_method="GET",http_response_status_code="200",http_route=""} 2`,
		`http_server_request_duration_seconds_count{handler="no-route",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="no-unwrap",http_request_method="GET",http_response_status_code="200",http_route=""} 2`,
		`http_server_request_duration_seconds_count{handler="no-unwrap",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="route",http_request_method="GET",http_response_status_code="200",http_route="/items/{id}"} 2`,
		`http_server_request_duration_seconds_count{handler="route",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
	})
}

// TestServerStripPrefix checks the routes of ServeMuxes nested in others,
// behind http.StripPrefix or not, and behind a middleware that copies the
// request: the innermost pattern, after the segments of the outer ones that
// a prefix taken off the path covered. Route around a handler that isn't a
// mux passes on nothing.
func TestServerStripPrefix(t *testing.T) {
	reg := notch.NewRegistry()
	handle := func(w http.ResponseWriter, r *http.Request) {}
	users := http.NewServeMux()
	users.HandleFunc("GET /users/{id}", handle)
	users.HandleFunc("GET /{$}", handle)
	full := http.NewServeMux()
	full.HandleFunc("GET /full/users/{id}", handle)
	v2 := http.NewServeMux()
	v2.Handle("/api/", http.StripPrefix("/api", Route(users)))
	root := http.NewServeMux()
	root.Handle("GET example.com/api/", http.StripPrefix("/api", Route(users)))
	root.Handle("/copied/", http.StripPrefix("/copied", requestID(Route(users), true)))
	root.Handle("/hidden/", http.StripPrefix("/hidden", users))
	root.Handle("/full/", full)
	root.Handle("/v2/", http.StripPrefix("/v2", Route(v2)))
	root.Handle("/static/", http.StripPrefix("/static", Route(http.HandlerFunc(handle))))
	for _, tc := range []struct {
		handler string
		h       func(*Server) http.Handler
	}{
		{"root", func(s *Server) http.Handler { return s.Wrap(root) }},
		{"route", func(s *Server) http.Handler { return s.Wrap(requestID(Route(root), true)) }},
	} {
		h := tc.h(notch.Must(NewServer(reg.Scope().Tagged(notch.Labels{"handler": tc.handler}))))
		for _, target := range []string{"/api/users/1", "/api/", "/api/nope", "/copied/users/1", "/hidden/users/1", "/full/users/1", "/v2/api/users/1", "/static/a.css"} {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
		}
	}
	var want []string
	for _, handler := range []string{"root", "route"} {
		for _, s := range []string{
			`200",http_route="/api/users/{id}"} 1`,
			`200",http_route="/api/{$}"} 1`,
			`200",http_route="/copied/users/{id}"} 1`,
			`200",http_route="/full/users/{id}"} 1`,
			`200",http_route="/hidden/"} 1`,
			`200",http_route="/static/"} 1`,
			`200",http_route="/v2/api/users/{id}"} 1`,
			`404",http_route="/api/"} 1`,
		} {
			want = append(want, `http_server_request_duration_seconds_count{handler="`+handler+`",http_request_method="GET",http_response_status_code="`+s)
		}
	}
	equalLines(t, samples(t, reg, "_count"), want)
}

// TestRoutePanic checks that Route passes on the pattern of a ServeMux
// whose handler panics.
func TestRoutePanic(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope()))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /panic/{id}", func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) })
	h := s.Wrap(requestID(Route(mux), true))
	func() {
		defer func() {
			if v := recover(); v != http.ErrAbortHandler {
				t.Errorf("recovered %v, want the handler's panic", v)
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/panic/1", nil))
	}()
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="",http_route="/panic/{id}"} 1`,
	})
}

// TestServerRouteFallback checks that WithRoute's function gives the
// route of a request, CONNECT included, when it returns one, and that the
// ServeMux pattern does otherwise, and that it's called once per request,
// with the request the handler got.
func TestServerRouteFallback(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		method, pattern, route, want string
	}{
		{"pattern", "GET", "GET /users/{id}", "/other", "/other"},
		{"pattern and an empty route", "GET", "GET /users/{id}", "", "/users/{id}"},
		{"pattern with a host and an empty route", "GET", "example.com/", "", "/"},
		{"no pattern", "GET", "", "/items/{id}", "/items/{id}"},
		{"empty route", "POST", "", "", ""},
		{"CONNECT", "CONNECT", "CONNECT /a/", "/tunnel", "/tunnel"},
		{"CONNECT with an empty route", "CONNECT", "CONNECT /a/", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := notch.NewRegistry()
			var handled *http.Request
			calls := 0
			s := notch.Must(NewServer(reg.Scope(), WithRoute(func(r *http.Request) string {
				calls++
				if r != handled {
					t.Error("route got another request than the handler")
				}
				return tc.route
			})))
			h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handled = r }))
			req := httptest.NewRequest(tc.method, "/", nil)
			req.Pattern = tc.pattern
			h.ServeHTTP(httptest.NewRecorder(), req)
			if calls != 1 {
				t.Errorf("route called %d times, want 1", calls)
			}
			equalLines(t, samples(t, reg, "_count"), []string{
				fmt.Sprintf(`http_server_request_duration_seconds_count{http_request_method=%q,http_response_status_code="200",http_route=%q} 1`, tc.method, tc.want),
			})
		})
	}
}

// TestServerCallbackPanic checks that a panicking WithRoute or
// WithExemplars function leaves no request in flight.
func TestServerCallbackPanic(t *testing.T) {
	errBoom := errors.New("boom")
	for _, tc := range []struct {
		name string
		opt  ServerOption
	}{
		{"WithRoute", WithRoute(func(*http.Request) string { panic(errBoom) })},
		{"WithExemplars", WithExemplars(func(*http.Request) notch.TraceContext { panic(errBoom) })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := notch.Must(NewServer(notch.NewRegistry().Scope(), tc.opt))
			h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
			func() {
				defer func() {
					if v := recover(); v != errBoom {
						t.Errorf("recovered %v, want the function's panic", v)
					}
				}()
				h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
			}()
			if n := s.active.Value(); n != 0 {
				t.Errorf("%d requests in flight, want 0", n)
			}
		})
	}
}

// TestServerRouter checks the routes of a router that keeps them in the
// request's context, with Wrap installed inside it, also for a panicking
// handler, and that a Server wrapping the router doesn't see them.
func TestServerRouter(t *testing.T) {
	reg := notch.NewRegistry()
	calls := 0
	inner := notch.Must(NewServer(reg.Scope().Tagged(notch.Labels{"handler": "inner"}), WithRoute(func(r *http.Request) string {
		calls++
		return contextRoute(r)
	})))
	outer := notch.Must(NewServer(reg.Scope().Tagged(notch.Labels{"handler": "outer"}), WithRoute(contextRoute)))
	errBoom := errors.New("boom")
	router := &testRouter{
		middleware: inner.Wrap,
		templates:  []string{"/users/{id}", "/items", "/panic"},
		handler: func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/items":
				w.WriteHeader(http.StatusCreated)
			case "/panic":
				panic(errBoom)
			}
		},
	}
	h := outer.Wrap(router)
	targets := []struct{ method, target string }{
		{"GET", "/users/1"}, {"GET", "/users/2"}, {"POST", "/items"}, {"GET", "/items/1"}, {"GET", "/panic"},
	}
	for _, tc := range targets {
		func() {
			defer func() {
				if v := recover(); v != nil && v != errBoom {
					t.Errorf("recovered %v", v)
				}
			}()
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(tc.method, tc.target, nil))
		}()
	}
	if calls != len(targets) {
		t.Errorf("route called %d times for %d requests", calls, len(targets))
	}
	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_server_active_requests{handler="inner"} 0`,
		`http_server_active_requests{handler="outer"} 0`,
		`http_server_request_duration_seconds_count{handler="inner",http_request_method="GET",http_response_status_code="",http_route="/panic"} 1`,
		`http_server_request_duration_seconds_count{handler="inner",http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 2`,
		`http_server_request_duration_seconds_count{handler="inner",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="inner",http_request_method="POST",http_response_status_code="201",http_route="/items"} 1`,
		`http_server_request_duration_seconds_count{handler="outer",http_request_method="GET",http_response_status_code="",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="outer",http_request_method="GET",http_response_status_code="200",http_route=""} 2`,
		`http_server_request_duration_seconds_count{handler="outer",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{handler="outer",http_request_method="POST",http_response_status_code="201",http_route=""} 1`,
	})
}

// TestServerRouterMounted checks that WithRoute's function gives the
// routes of a router mounted under a ServeMux pattern, behind
// http.StripPrefix or not, which the copies of the request the router
// passes on keep, and that the pattern is the route of the requests the
// router matched no route for.
func TestServerRouterMounted(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), WithRoute(contextRoute)))
	handle := func(w http.ResponseWriter, r *http.Request) {}
	mux := http.NewServeMux()
	mux.Handle("/api/", &testRouter{middleware: s.Wrap, templates: []string{"/api/users/{id}"}, handler: handle})
	mux.Handle("/v2/", http.StripPrefix("/v2", &testRouter{middleware: s.Wrap, templates: []string{"/users/{id}"}, handler: handle}))
	for _, target := range []string{"/api/users/1", "/api/nope", "/v2/users/1"} {
		mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", target, nil))
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/api/users/{id}"} 1`,
		`http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 1`,
		`http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="404",http_route="/api/"} 1`,
	})
}
