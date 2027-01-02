// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/novabyte/notch"
)

// ServerConfig configures a Server. Buckets, HistogramOptions and whether
// Exemplars is non-nil are part of the metrics' identity, as options are in
// package notch: a Server registered again in the same scope needs the same
// ones. Route, Procedures, Filter and CapturePattern are not part of the
// metrics' identity.
type ServerConfig struct {
	// Buckets sets the bucket upper bounds, in seconds, of the latency
	// histogram. They must increase. Nil uses the OpenTelemetry default
	// buckets (0.005 to 10s). The slice is cloned during NewServer.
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

	// Route returns the bounded http_route label for routers other than
	// http.ServeMux, such as chi or gorilla/mux. Called once per recorded
	// request after the handler returns or panics. A non-empty result takes
	// precedence over Procedures and ServeMux patterns. Must return values
	// from a bounded set (never raw URL paths) and be safe for concurrent use.
	Route func(*http.Request) string

	// Procedures is an optional allowlist of RPC procedure paths (such as
	// "/acme.users.v1.UserService/GetUser" or "acme.users.v1.UserService/GetUser")
	// for ConnectRPC and gRPC handlers mounted under a service prefix or
	// ServeHTTP. When Route returns empty and r.URL.Path matches an allowed
	// procedure, that canonical "/pkg.Service/Method" path becomes http_route;
	// unmatched paths fall back to the ServeMux pattern so unknown paths cannot
	// cause cardinality explosion.
	Procedures []string

	// Filter reports whether a request should be instrumented. When non-nil and
	// Filter(r) returns false, Wrap calls the next handler directly without
	// wrapping the ResponseWriter or recording metrics (useful to skip health
	// checks, readiness probes, or long-lived streams; serve /metrics on a
	// separate internal listener).
	Filter func(*http.Request) bool

	// CapturePattern attaches an atomic pattern slot to r.Context() inside Wrap
	// so RecordPattern(mux) placed inside request-copying middleware such as
	// http.TimeoutHandler reports the matched ServeMux pattern back to Wrap.
	// Leave false when wrapping http.ServeMux directly (or using middleware that
	// preserves ResponseWriter unwrapping) to keep Wrap at 1 allocation per
	// request.
	CapturePattern bool
}

// A Server records metrics about the requests of the handlers it wraps:
// http_server_request_duration_seconds by method, status code, route and error
// type, and http_server_active_requests. It's safe for concurrent use.
type Server struct {
	scope          *notch.Scope
	duration       *notch.HistogramVec
	active         *notch.IntGauge
	durationMetric string
	activeMetric   string
	trace          func(*http.Request) notch.TraceContext
	route          func(*http.Request) string
	procedures     map[string]string
	filter         func(*http.Request) bool
	capturePattern bool
}

// NewServer registers the server metrics in scope and returns a Server
// that records them. Calling it again with a scope of the same registry,
// prefix and constant labels returns a Server that records into the same
// series. Errors wrap notch.ErrInvalid or notch.ErrConflict.
func NewServer(scope *notch.Scope, cfg ServerConfig) (*Server, error) {
	var procs map[string]string
	if len(cfg.Procedures) > 0 {
		procs = make(map[string]string, len(cfg.Procedures))
		for _, p := range cfg.Procedures {
			p = strings.TrimSpace(p)
			if p == "" {
				return nil, fmt.Errorf("%w: empty procedure in ServerConfig.Procedures", notch.ErrInvalid)
			}
			if p[0] != '/' {
				p = "/" + p
			}
			if strings.Count(p, "/") < 2 || strings.HasSuffix(p, "/") || strings.Contains(p, "//") {
				return nil, fmt.Errorf("%w: invalid procedure %q", notch.ErrInvalid, p)
			}
			procs[p] = p
		}
	}
	duration, active, durName, actName, err := register(
		scope,
		"server",
		[]string{"http_request_method", "http_response_status_code", "http_route", "error_type"},
		cfg.Buckets,
		cfg.HistogramOptions,
		cfg.Exemplars != nil,
	)
	if err != nil {
		return nil, err
	}
	return &Server{
		scope:          scope,
		duration:       duration,
		active:         active,
		durationMetric: durName,
		activeMetric:   actName,
		trace:          cfg.Exemplars,
		route:          cfg.Route,
		procedures:     procs,
		filter:         cfg.Filter,
		capturePattern: cfg.CapturePattern,
	}, nil
}

// Scope returns the scope the Server's metrics were registered in, for binding
// overload.Signal.In(server.Scope()) on prefixed or tagged servers.
func (s *Server) Scope() *notch.Scope { return s.scope }

// DurationMetric returns the full registered name of the latency histogram,
// including any scope prefix.
func (s *Server) DurationMetric() string { return s.durationMetric }

// ActiveMetric returns the full registered name of the active requests gauge,
// including any scope prefix.
func (s *Server) ActiveMetric() string { return s.activeMetric }

// Wrap returns a handler that calls h and records its requests. A nil h is
// http.DefaultServeMux, as in http.Server.
//
// A request is recorded when h returns, with the duration until then, the
// incoming request method captured before h runs, and the status code h sent:
// 200 if it wrote or flushed the response without one, or if it wrote nothing
// on a live context. A write counts even if it failed, since net/http sends
// the header before it reports the error, as does a flush whose error isn't
// http.ErrNotSupported and a ReadFrom that wrote bytes or returned
// http.ErrContentLength. An empty ReadFrom with no error and anything after a
// hijack don't set a status code. Informational (1xx, except 101) responses
// before the final one aren't recorded.
//
// error_type is "panic" when h panicked (leaving status empty if none was sent
// before the panic; the panic propagates), the three-digit status code for 5xx
// (or <100) responses, "canceled" when the request's context ended before any
// response header was sent (leaving status empty), and empty otherwise.
//
// The route is taken in order from ServerConfig.Route (if non-empty),
// ServerConfig.Procedures matching r.URL.Path, a pattern recorded by
// RecordPattern, or the path of the http.ServeMux pattern (r.Pattern, without
// its method and host). Wrap http.ServeMux directly when possible; if
// request-copying middleware such as http.TimeoutHandler sits between Wrap and
// the mux, wrap the mux with RecordPattern and set ServerConfig.CapturePattern
// to true. Place http.MaxBytesHandler outside Wrap if you want body-limit
// rejections to avoid modifying the request before Wrap, or pair it with
// RecordPattern.
//
// The http.ResponseWriter h gets keeps the http.Flusher and http.Hijacker
// of the original, or of the writers its Unwrap methods return, as
// http.ResponseController finds them, but not its http.Pusher or
// http.CloseNotifier (use the request's context instead). It's an
// io.ReaderFrom and an io.StringWriter, and its Unwrap method returns the
// original. Without CapturePattern, it's allocated once per request (the one
// allocation of recording it) and must not be used after h returns.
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

type patternKey struct{}

type patternSlot struct {
	pattern atomic.Pointer[string]
}

func storePattern(w http.ResponseWriter, r *http.Request, rt string) {
	if slot, ok := r.Context().Value(patternKey{}).(*patternSlot); ok {
		slot.pattern.Store(&rt)
		return
	}
	for cur := w; cur != nil; {
		if ps, ok := cur.(interface{ setPattern(string) }); ok {
			ps.setPattern(rt)
			return
		}
		u, ok := cur.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		cur = u.Unwrap()
	}
}

// RecordPattern wraps mux (an http.ServeMux or handler that populates
// r.Pattern) so its matched pattern is reported back to an outer Server.Wrap
// across request-copying middleware such as http.TimeoutHandler.
//
// For *http.ServeMux, the pattern is recorded before the handler executes so
// even a timed-out request under http.TimeoutHandler keeps its route. When the
// intermediate middleware preserves ResponseWriter unwrapping (such as custom
// context middleware or http.MaxBytesHandler), RecordPattern works with zero
// extra context allocations. When the intermediate middleware replaces the
// ResponseWriter without Unwrap (such as http.TimeoutHandler), also set
// ServerConfig.CapturePattern to true.
func RecordPattern(mux http.Handler) http.Handler {
	if mux == nil {
		mux = http.DefaultServeMux
	}
	if sm, ok := mux.(*http.ServeMux); ok {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, pattern := sm.Handler(r); pattern != "" {
				if rt := patternRoute(r.Method, pattern); rt != "" {
					storePattern(w, r, rt)
				}
			}
			sm.ServeHTTP(w, r)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqMethod := r.Method
		defer func() {
			if r.Pattern == "" {
				return
			}
			if rt := patternRoute(reqMethod, r.Pattern); rt != "" {
				storePattern(w, r, rt)
			}
		}()
		mux.ServeHTTP(w, r)
	})
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := h.s
	if s.filter != nil && !s.filter(r) {
		h.next.ServeHTTP(w, r)
		return
	}
	s.active.Inc()
	reqMethod := r.Method
	reqPath := ""
	if s.procedures != nil && r.URL != nil {
		reqPath = r.URL.Path
	}
	start := since()
	rw := &responseWriter{w: w}
	var slot *patternSlot
	nextReq := r
	if s.capturePattern {
		slot = new(patternSlot)
		nextReq = r.WithContext(context.WithValue(r.Context(), patternKey{}, slot))
	}
	panicked := true
	defer func() {
		s.active.Dec()
		elapsed := float64(since()-start) / 1e9
		c := ""
		errType := ""
		switch {
		case panicked:
			if rw.code != 0 {
				c = code(rw.code)
			}
			errType = "panic"
		case rw.code != 0:
			c = code(rw.code)
			if rw.code < 100 || rw.code >= 500 {
				errType = c
			}
		case rw.hijacked:
			// Hijacked without sending headers: leave status and error_type empty.
		case nextReq.Context().Err() != nil:
			if errors.Is(nextReq.Context().Err(), context.DeadlineExceeded) {
				errType = "timeout"
			} else {
				errType = "canceled"
			}
		default:
			c = code(http.StatusOK)
		}
		rt := ""
		if s.route != nil {
			rt = s.route(nextReq)
		}
		if rt == "" && s.procedures != nil {
			rt = s.procedures[reqPath]
		}
		if rt == "" && slot != nil {
			if p := slot.pattern.Load(); p != nil {
				rt = *p
			}
		}
		if rt == "" && rw.pattern != "" {
			rt = rw.pattern
		}
		if rt == "" && nextReq.Pattern != "" {
			rt = patternRoute(reqMethod, nextReq.Pattern)
		}
		d := s.duration.With(method(reqMethod), c, rt, errType)
		if s.trace != nil {
			d.ObserveWithExemplar(elapsed, s.trace(nextReq))
		} else {
			d.Observe(elapsed)
		}
	}()
	h.next.ServeHTTP(rw.view(), nextReq)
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
	pattern  string
}

func (w *responseWriter) setPattern(p string) {
	w.pattern = p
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
	} else if wt, ok := r.(io.WriterTo); ok {
		n, err = wt.WriteTo(w.w)
	} else {
		buf := copyBufs.Get().(*[]byte)
		n, err = io.CopyBuffer(w.w, r, *buf)
		copyBufs.Put(buf)
	}
	// net/http writes no header for an empty body unless it rejected a write
	// past Content-Length after committing 200.
	w.sent(n > 0 || errors.Is(err, http.ErrContentLength))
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
	// net/http commits 200 before flushing unless Flush is unsupported.
	w.sent(err == nil || !errors.Is(err, http.ErrNotSupported))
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
