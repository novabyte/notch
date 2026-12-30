// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"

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
func NewServer(scope *notch.Scope, opts ...Option) (*Server, error) {
	c := newConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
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
// Wrap reads from the request it passed on once h returned. Wrap the
// ServeMux directly: middleware between Wrap and the mux that passes on
// a copy of the request, such as http.Request.WithContext, hides the
// pattern from Wrap, leaving http_route empty; put such middleware
// outside Wrap or inside the mux's handlers instead. The route is also
// empty for requests no mux matched and for CONNECT requests, whose
// redirects take their pattern from the request. A non-empty route from
// WithRoute's function takes precedence.
//
// The http.ResponseWriter h gets keeps the http.Flusher and http.Hijacker
// of the original, or of the writers its Unwrap methods return, as
// http.ResponseController finds them, but not its http.Pusher or
// http.CloseNotifier (use the request's context instead). It's an
// io.ReaderFrom and an io.StringWriter, and its Unwrap method returns the
// original. It's allocated for each request, the one allocation of
// recording it, and must not be used after h returns, as net/http
// requires of every handler.
func (s *Server) Wrap(h http.Handler) http.Handler {
	if h == nil {
		h = http.DefaultServeMux
	}
	return &handler{s: s, next: h}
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
		elapsed := float64(since()-start) / 1e9
		c := ""
		switch {
		case rw.code != 0:
			c = code(rw.code)
		case !rw.hijacked && !panicked:
			c = code(http.StatusOK)
		}
		rt := ""
		if s.route != nil {
			rt = s.route(r)
		}
		if rt == "" && r.Pattern != "" {
			rt = patternRoute(r.Method, r.Pattern)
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

// responseWriter records the status code of a response. Its views add the
// optional interfaces of the writer it wraps.
type responseWriter struct {
	w http.ResponseWriter
	// code is the final status code once sent, or 0.
	code     int
	hijacked bool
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

func (w *responseWriter) Header() http.Header {
	return w.w.Header()
}

func (w *responseWriter) WriteHeader(code int) {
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
	n, err := w.w.Write(b)
	w.sent(true)
	return n, err
}

func (w *responseWriter) WriteString(s string) (int, error) {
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

// Unwrap returns the writer w wraps.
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
	err := http.NewResponseController(w.w).Flush()
	w.sent(err == nil)
	return err
}

func (w *responseWriter) hijack() (net.Conn, *bufio.ReadWriter, error) {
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
