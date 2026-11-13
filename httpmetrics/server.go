// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"bufio"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/novabyte/notch"
)

// A Server records metrics about the requests of the handlers it wraps:
// http_server_request_duration_seconds by method, status code and route,
// and http_server_active_requests. It's safe for concurrent use.
type Server struct {
	duration *notch.HistogramVec
	active   *notch.IntGauge
	trace    func(*http.Request) notch.TraceContext
	route    func(*http.Request) string
}

// NewServer registers the server metrics in scope and returns a Server
// that records them. Calling it again with a scope of the same registry,
// prefix and constant labels returns a Server that records into the same
// series. Errors wrap notch.ErrInvalid or notch.ErrConflict.
func NewServer(scope *notch.Scope, opts ...ServerOption) (*Server, error) {
	c := newConfig()
	for _, opt := range opts {
		if opt != nil {
			opt.server(&c)
		}
	}
	duration, active, err := register(scope, "server", []string{"http_request_method", "http_response_status_code", "http_route"}, c)
	if err != nil {
		return nil, err
	}
	return &Server{duration: duration, active: active, trace: c.trace, route: c.route}, nil
}

// Wrap returns a handler that calls h and records its requests. A nil h is
// http.DefaultServeMux, as in http.Server.
//
// A request is recorded when h returns, with the duration until then and
// the status code h sent: 200 if it wrote or flushed the response without
// one, or if it wrote nothing. A write counts even if it failed, since
// net/http sends the header before it reports the error, but a failed
// flush, an empty copy through ReadFrom and anything after a hijack don't.
// Informational (1xx) responses before the final one aren't recorded. The
// status code is empty for a hijacked connection h sent none on, and for a
// panic before h sent one, since net/http then sends no response; the
// panic goes on.
//
// The route is the path of the pattern of the http.ServeMux that matched
// the request (http.Request.Pattern, without its method and host), which
// Wrap reads from the request it passed on once h returned; behind
// middleware that passes on a copy of the request, wrap the mux in Route.
// It's empty for requests no mux matched and for CONNECT requests, whose
// redirects take their pattern from the request. A non-empty route from
// WithRoute's function takes precedence.
//
// The http.ResponseWriter h gets keeps the http.Flusher and http.Hijacker
// of the original, or of the writers its Unwrap methods return, as
// http.ResponseController finds them, but not its http.Pusher or
// http.CloseNotifier (use the request's context instead). It's an
// io.ReaderFrom and an io.StringWriter, and its Unwrap method returns the
// original. It's allocated for each request, the one allocation of
// recording it, and released when h returns: h and the goroutines it
// starts must not use it then, as net/http requires of every handler. A
// released writer drops what it's given, and its methods, Hijack
// included, return errors; it never reaches another request's response.
func (s *Server) Wrap(h http.Handler) http.Handler {
	if h == nil {
		h = http.DefaultServeMux
	}
	return &handler{s: s, next: h}
}

// Route returns a handler that calls h, typically an http.ServeMux, and
// passes the pattern h set on the request to the Wrap of a Server around
// it, even if h panics. Use it when middleware between Wrap and the mux
// passes on a copy of the request, as those that call
// http.Request.WithContext do (to add a request ID, the result of
// authentication or a tracing span), which hides the pattern from Wrap:
//
//	http.ListenAndServe(":8080", server.Wrap(requestID(httpmetrics.Route(mux))))
//
// The innermost mux whose pattern reaches Wrap gives the route. One behind
// http.StripPrefix gets a copy of the request without the prefix, so wrap
// it in Route too: its route is the path of its pattern after the segments
// of the outer pattern that the prefix took off. With
//
//	root.Handle("/api/", http.StripPrefix("/api", httpmetrics.Route(api)))
//
// a request that api matches with "GET /users/{id}" has the route
// "/api/users/{id}". A handler that isn't a mux leaves the pattern of the
// request as it got it, so Route passes nothing on for it.
//
// Route finds the writers of Wrap in the http.ResponseWriter it gets, or in
// those its Unwrap methods return, so the middleware between them must
// keep the writers they wrap reachable that way, as
// http.ResponseController needs too. Without such a Wrap, Route only calls
// h. Passing a route on doesn't allocate, except to join one behind
// http.StripPrefix: the package caches the first 1,000 joined routes, so
// each of them allocates once, and any other allocates for each of its
// requests.
func Route(h http.Handler) http.Handler {
	return routeHandler{h}
}

type routeHandler struct {
	next http.Handler
}

func (h routeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer setRoute(w, r, r.Pattern)
	h.next.ServeHTTP(w, r)
}

// setRoute records the pattern of r in the writers of Wrap that w is or
// wraps, unless it's still the pattern r came with, which a mux outside
// set.
func setRoute(w http.ResponseWriter, r *http.Request, before string) {
	if r.Pattern == "" || r.Pattern == before {
		return
	}
	for w != nil {
		if m, ok := w.(interface{ metrics() *responseWriter }); ok {
			if rw := m.metrics(); rw.w != nil {
				rw.setPattern(r)
			}
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		w = u.Unwrap()
	}
}

type handler struct {
	s    *Server
	next http.Handler
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := h.s
	s.active.Inc()
	start := since()
	rw := &responseWriter{w: w}
	panicked := true
	defer func() {
		s.active.Dec()
		elapsed := (since() - start).Seconds()
		c := ""
		switch {
		case rw.code != 0:
			c = code(rw.code)
		case !rw.hijacked && !panicked:
			c = code(http.StatusOK)
		}
		if r.Pattern != "" {
			rw.setPattern(r)
		}
		rt := rw.route
		// The writer is released before the callbacks, which may panic.
		*rw = responseWriter{}
		if s.route != nil {
			if v := s.route(r); v != "" {
				rt = v
			}
		}
		d := s.duration.With(method(r.Method), c, rt)
		if s.trace != nil {
			d.ObserveWithExemplar(elapsed, s.trace(r))
		} else {
			d.Observe(elapsed)
		}
	}()
	h.next.ServeHTTP(rw.view(), r)
	panicked = false
}

// patternRoute returns the path of the ServeMux pattern that matched a
// request with the method m, which starts at its first slash, since
// neither a method nor a host has one. A CONNECT request's pattern may be
// its own path, after a redirect.
func patternRoute(m, pattern string) string {
	if m == http.MethodConnect {
		return ""
	}
	if i := strings.IndexByte(pattern, '/'); i > 0 {
		pattern = pattern[i:]
	}
	return pattern
}

// maxJoined caps the routes a joinCache holds. Past it, join builds the
// others for each request.
const maxJoined = 1000

// joinCache holds the routes join built, so a request's route doesn't
// allocate. Lookups read the map without a lock; additions replace it.
type joinCache struct {
	mu sync.Mutex
	m  atomic.Pointer[map[[2]string]string]
}

// joined holds the routes of every Server, so their writers don't need a
// reference to one.
var joined joinCache

// join returns the route of a ServeMux inside another: inner, the route of
// its pattern, which matched the path innerPath, after the segments of
// outer, the route of the outer pattern, which matched outerPath, that a
// middleware such as http.StripPrefix took off. If innerPath isn't what's
// left of outerPath, it's inner.
func (c *joinCache) join(outer, outerPath, inner, innerPath string) string {
	rest, ok := strings.CutSuffix(outerPath, innerPath)
	if !ok {
		return inner
	}
	prefix := segments(outer, strings.Count(rest, "/"))
	if prefix == "" {
		return inner
	}
	key := [2]string{prefix, inner}
	var m map[[2]string]string
	if p := c.m.Load(); p != nil {
		m = *p
	}
	if rt, ok := m[key]; ok {
		return rt
	}
	rt := prefix + inner
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.m.Load(); p != nil {
		m = *p
	}
	if len(m) < maxJoined {
		next := make(map[[2]string]string, len(m)+1)
		maps.Copy(next, m)
		next[key] = rt
		c.m.Store(&next)
	}
	return rt
}

// segments returns the first n segments of the path p, or all of them if
// it has fewer, without a trailing slash or {$}.
func segments(p string, n int) string {
	i := 0
	for ; n > 0; n-- {
		j := strings.IndexByte(p[i+1:], '/')
		if j < 0 {
			i = len(p)
			break
		}
		i += 1 + j
	}
	return strings.TrimSuffix(strings.TrimSuffix(p[:i], "{$}"), "/")
}

// errReleased is the error of a writer used after its handler returned.
var errReleased = errors.New("httpmetrics: response writer used after its handler returned")

// responseWriter records the status code and route of a response. Its
// views add the optional interfaces of the writer it wraps. Once its
// handler returned, w is nil, and its methods do nothing.
type responseWriter struct {
	w http.ResponseWriter
	// code is the final status code once sent, or 0.
	code     int
	hijacked bool
	// route is the route of the ServeMux patterns seen so far, and path
	// the path of the request the outermost of them matched.
	route, path string
}

// view returns w with the http.Flusher and http.Hijacker that
// http.ResponseController finds in the writer it wraps, or in those its
// Unwrap methods return.
func (w *responseWriter) view() http.ResponseWriter {
	var f, h bool
	for rw := w.w; rw != nil; {
		switch rw.(type) {
		case interface{ FlushError() error }, http.Flusher:
			f = true
		}
		if _, ok := rw.(http.Hijacker); ok {
			h = true
		}
		u, ok := rw.(interface{ Unwrap() http.ResponseWriter })
		if !ok || f && h {
			break
		}
		rw = u.Unwrap()
	}
	switch {
	case f && h:
		return flushHijackWriter{w}
	case f:
		return flushWriter{w}
	case h:
		return hijackWriter{w}
	}
	return w
}

// setPattern records the route of the ServeMux pattern of r. The route
// recorded before, of a mux r was passed on to, wins, after the segments
// of r's that a middleware took off the path it matched (see join).
func (w *responseWriter) setPattern(r *http.Request) {
	path := ""
	if r.URL != nil {
		path = r.URL.Path
	}
	if w.route != "" && path == w.path {
		return
	}
	rt := patternRoute(r.Method, r.Pattern)
	switch {
	case rt == "":
		return
	case w.route == "":
		w.route = rt
	default:
		w.route = joined.join(rt, path, w.route, w.path)
	}
	w.path = path
}

func (w *responseWriter) metrics() *responseWriter {
	return w
}

func (w *responseWriter) Header() http.Header {
	if w.w == nil {
		return http.Header{}
	}
	return w.w.Header()
}

func (w *responseWriter) WriteHeader(code int) {
	if w.w == nil {
		return
	}
	// Record code only once w.w took it: net/http panics on invalid ones.
	w.w.WriteHeader(code)
	// Informational responses come before the final one, except 101
	// Switching Protocols.
	if w.code == 0 && !w.hijacked && (code < 100 || code > 199 || code == http.StatusSwitchingProtocols) {
		w.code = code
	}
}

// Write and WriteString record the implicit 200 even if they fail: net/http
// sends the header before it checks the body, unless the connection was
// hijacked, which sent checks.
func (w *responseWriter) Write(b []byte) (int, error) {
	if w.w == nil {
		return 0, errReleased
	}
	n, err := w.w.Write(b)
	w.sent(true)
	return n, err
}

func (w *responseWriter) WriteString(s string) (int, error) {
	if w.w == nil {
		return 0, errReleased
	}
	n, err := io.WriteString(w.w, s)
	w.sent(true)
	return n, err
}

// copyBufs holds the buffers of copies to writers that aren't an
// io.ReaderFrom, such as HTTP/2's.
var copyBufs = sync.Pool{New: func() any {
	b := make([]byte, 32<<10)
	return &b
}}

func (w *responseWriter) ReadFrom(r io.Reader) (n int64, err error) {
	if w.w == nil {
		return 0, errReleased
	}
	if rf, ok := w.w.(io.ReaderFrom); ok {
		n, err = rf.ReadFrom(r)
	} else {
		buf := copyBufs.Get().(*[]byte)
		n, err = io.CopyBuffer(w.w, r, *buf)
		copyBufs.Put(buf)
	}
	// net/http writes no header for an empty body.
	w.sent(n > 0)
	return n, err
}

// Unwrap returns the writer w wraps, or nil once its handler returned.
func (w *responseWriter) Unwrap() http.ResponseWriter {
	return w.w
}

// sent records the implicit 200 status code of a body written, or a
// response flushed, before WriteHeader, if ok says something was sent.
func (w *responseWriter) sent(ok bool) {
	if ok && w.code == 0 && !w.hijacked {
		w.code = http.StatusOK
	}
}

func (w *responseWriter) flushError() error {
	if w.w == nil {
		return errReleased
	}
	err := http.NewResponseController(w.w).Flush()
	w.sent(err == nil)
	return err
}

func (w *responseWriter) hijack() (net.Conn, *bufio.ReadWriter, error) {
	if w.w == nil {
		return nil, nil, errReleased
	}
	c, rw, err := http.NewResponseController(w.w).Hijack()
	if err == nil {
		w.hijacked = true
	}
	return c, rw, err
}

type flushWriter struct{ *responseWriter }

func (w flushWriter) Flush()            { _ = w.flushError() }
func (w flushWriter) FlushError() error { return w.flushError() }

type hijackWriter struct{ *responseWriter }

func (w hijackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) { return w.hijack() }

type flushHijackWriter struct{ *responseWriter }

func (w flushHijackWriter) Flush()            { _ = w.flushError() }
func (w flushHijackWriter) FlushError() error { return w.flushError() }
func (w flushHijackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.hijack()
}
