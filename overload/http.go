// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/novabyte/notch/internal/link"
)

const (
	plainTypeVal               = "text/plain; charset=utf-8"
	jsonTypeVal                = "application/json"
	connCloseVal               = "close"
	statusUnavailableVal       = "14"
	statusResourceExhaustedVal = "8"
	messageOverloadedVal       = "overloaded"
	messageRateLimitedVal      = "rate limited"

	grpcDefaultVal        = "application/grpc"
	grpcWebDefaultVal     = "application/grpc-web"
	grpcWebTextDefaultVal = "application/grpc-web-text"
	connectDefaultVal     = "application/connect+proto"
)

var (
	plainBody             = []byte("overloaded\n")
	plainRateLimitedBody  = []byte("rate limited\n")
	connectUnaryBody      = []byte(`{"code":"unavailable","message":"overloaded"}`)
	connectUnaryShareBody = []byte(`{"code":"resource_exhausted","message":"rate limited"}`)
	connectEndStream      = endStream(`{"error":{"code":"unavailable","message":"overloaded"}}`)
	connectEndStreamShare = endStream(`{"error":{"code":"resource_exhausted","message":"rate limited"}}`)
)

// echoTypes are the canonical Content-Type header values of the gRPC,
// gRPC-Web and Connect streaming codecs so untrusted headers are never
// echoed verbatim.
var echoTypes = [...]string{
	"application/grpc",
	"application/grpc+proto",
	"application/grpc+json",
	"application/grpc-web",
	"application/grpc-web+proto",
	"application/grpc-web+json",
	"application/grpc-web-text",
	"application/grpc-web-text+proto",
	"application/connect+proto",
	"application/connect+json",
}

// normalizedMedia returns a canonical Content-Type string for a known
// gRPC, gRPC-Web or Connect streaming codec, or fallback for unknown codecs
// so untrusted headers are never echoed.
func normalizedMedia(media, fallback string) string {
	for _, ct := range echoTypes {
		if ct == media {
			return ct
		}
	}
	for _, ct := range echoTypes {
		if strings.EqualFold(ct, media) {
			return ct
		}
	}
	return fallback
}

// hasPrefixFold reports whether s starts with prefix, ignoring case.
func hasPrefixFold(s, prefix string) bool {
	if strings.HasPrefix(s, prefix) {
		return true
	}
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// rpcType matches a media type, with or without a +codec. Don't answer
// unrelated types such as application/grpc-websocket with an HTTP 200.
func rpcType(t, base string) bool {
	return hasPrefixFold(t, base) && (len(t) == len(base) || t[len(base)] == '+')
}

// endStream returns the Connect protocol's end-of-stream message of msg.
func endStream(msg string) []byte {
	b := make([]byte, 5+len(msg))
	b[0] = 2
	binary.BigEndian.PutUint32(b[1:5], uint32(len(msg)))
	copy(b[5:], msg)
	return b
}

// hintVariants is the number of jittered variants of the retry hints.
const hintVariants = 8

// maxRetryAfter caps retry hints so arithmetic in newRetryHints cannot
// overflow int64 even with huge Interval values.
const maxRetryAfter = 24 * time.Hour

// retryHints are the jittered retry durations and preformatted 1-element
// header slices rebuilt by Step when the base delay changes: hintVariants
// variants spread evenly from after to twice after, so shed clients spread
// their retries.
type retryHints struct {
	after     time.Duration
	durations [hintVariants]time.Duration
	seconds   [hintVariants]string // Retry-After
	millis    [hintVariants]string // Grpc-Retry-Pushback-Ms
}

func newRetryHints(after time.Duration) *retryHints {
	if after < time.Millisecond {
		after = time.Millisecond
	}
	if after > maxRetryAfter {
		after = maxRetryAfter
	}
	h := &retryHints{after: after}
	for i := range hintVariants {
		d := after + after*time.Duration(i)/hintVariants
		h.durations[i] = d
		h.seconds[i] = strconv.FormatInt(max(1, int64((d+time.Second-1)/time.Second)), 10)
		h.millis[i] = strconv.FormatInt(max(1, d.Milliseconds()), 10)
	}
	return h
}

func (h *retryHints) pick() time.Duration {
	return h.durations[rand.Uint32()%hintVariants]
}

func (h *retryHints) headerValues(d time.Duration) (secs, ms string) {
	if d > 0 {
		for i := range hintVariants {
			if h.durations[i] == d {
				return h.seconds[i], h.millis[i]
			}
		}
	}
	i := rand.Uint32() % hintVariants
	return h.seconds[i], h.millis[i]
}

// wrapWriter records the final HTTP status code and gRPC server error
// trailers for direct goodput tracking in Wrap. Its single-pointer value
// views expose the optional Flusher and Hijacker interfaces of the wrapped
// writer without allocating.
type wrapWriter struct {
	w           http.ResponseWriter
	lease       Lease
	status      int
	wroteHeader bool
	panicked    bool
}

// view returns w with the http.Flusher and http.Hijacker that
// http.ResponseController finds in the writer it wraps, or in those its
// Unwrap methods return.
func (w *wrapWriter) view() http.ResponseWriter {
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
		return wrapFlusherHijacker{w}
	case f:
		return wrapFlusher{w}
	case h:
		return wrapHijacker{w}
	}
	return w
}

func (w *wrapWriter) finish() {
	status := w.status
	panicked := w.panicked
	lease := w.lease
	serverErr := panicked || status < 100 || status >= 500
	if !serverErr && hasGRPCServerError(w.w.Header()) {
		serverErr = true
	}
	if serverErr {
		lease.DoneError()
	} else {
		lease.Done()
	}
}

func hasGRPCServerError(h http.Header) bool {
	if len(h) == 0 {
		return false
	}
	// net/textproto.CanonicalMIMEHeaderKey leaves strings containing ':'
	// unchanged, so unannounced HTTP/2 trailers set via http.TrailerPrefix
	// commonly use lowercase "Trailer:grpc-status".
	for _, key := range [...]string{
		"Grpc-Status",
		"grpc-status",
		http.TrailerPrefix + "Grpc-Status",
		http.TrailerPrefix + "grpc-status",
	} {
		if vals := h[key]; len(vals) > 0 && isGRPCServerErrorCode(vals[0]) {
			return true
		}
	}
	return false
}

// isGRPCServerErrorCode reports whether a gRPC status code string
// indicates a server-side failure (UNKNOWN=2, DEADLINE_EXCEEDED=4,
// UNIMPLEMENTED=12, INTERNAL=13, UNAVAILABLE=14, DATA_LOSS=15).
func isGRPCServerErrorCode(code string) bool {
	switch code {
	case "2", "4", "12", "13", "14", "15":
		return true
	}
	return false
}

func (w *wrapWriter) Header() http.Header {
	return w.w.Header()
}

func (w *wrapWriter) WriteHeader(code int) {
	w.w.WriteHeader(code)
	if !w.wroteHeader && (code < 100 || code > 199 || code == http.StatusSwitchingProtocols) {
		w.status = code
		w.wroteHeader = true
	}
}

func (w *wrapWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return w.w.Write(p)
}

func (w *wrapWriter) WriteString(s string) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return io.WriteString(w.w, s)
}

func (w *wrapWriter) ReadFrom(r io.Reader) (n int64, err error) {
	if rf, ok := w.w.(io.ReaderFrom); ok {
		n, err = rf.ReadFrom(r)
	} else {
		n, err = io.Copy(w.w, r)
	}
	if !w.wroteHeader && (n > 0 || errors.Is(err, http.ErrContentLength)) {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return n, err
}

func (w *wrapWriter) flushError() error {
	err := http.NewResponseController(w.w).Flush()
	if !w.wroteHeader && (err == nil || !errors.Is(err, http.ErrNotSupported)) {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return err
}

func (w *wrapWriter) hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.w).Hijack()
}

func (w *wrapWriter) Unwrap() http.ResponseWriter {
	return w.w
}

type wrapFlusher struct{ *wrapWriter }

func (w wrapFlusher) Flush()            { _ = w.flushError() }
func (w wrapFlusher) FlushError() error { return w.flushError() }

type wrapHijacker struct{ *wrapWriter }

func (w wrapHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) { return w.hijack() }

type wrapFlusherHijacker struct{ *wrapWriter }

func (w wrapFlusherHijacker) Flush()            { _ = w.flushError() }
func (w wrapFlusherHijacker) FlushError() error { return w.flushError() }
func (w wrapFlusherHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.hijack()
}

func (th *Throttle) safeClassify(classify func(*http.Request) Request, r *http.Request) (req Request, panicVal any, panicStack []byte) {
	defer func() {
		if v := recover(); v != nil {
			// Degrade to a Normal anonymous request so crafted requests that
			// trigger a Classify panic cannot bypass MaxInFlight or rate limits.
			req = Request{}
			panicVal = v
			if link.ReportCallbackPanic != nil && th.reg != nil {
				link.ReportCallbackPanic(th.reg, "", v)
			}
			if th.claimClassifyPanicLog(time.Now().UnixNano()) {
				panicStack = debug.Stack()
			}
		}
	}()
	return classify(r), nil, nil
}

// Wrap returns a handler that calls next for the requests the throttle
// acquires, as ThrottleConfig.Classify describes them, tracks active
// concurrency (for MaxInFlight) and non-5xx/non-gRPC-server-error goodput
// directly, and answers shed requests in the protocol they speak:
//
//   - gRPC (application/grpc or application/grpc+...): 200 with no body,
//     grpc-status 14 (UNAVAILABLE) or 8 (RESOURCE_EXHAUSTED for fair-share
//     sheds), grpc-message and grpc-retry-pushback-ms;
//   - gRPC-Web (application/grpc-web or application/grpc-web-text, with
//     optional +codec): 200 with no body, grpc-status 14 or 8,
//     grpc-message and grpc-retry-pushback-ms;
//   - Connect streaming (application/connect+...): 200 with one
//     end-of-stream error message (unavailable or resource_exhausted) and
//     Retry-After;
//   - Connect unary (with a Connect-Protocol-Version header, or a GET with
//     connect=v1 in its query): 503 (or 429 for fair-share sheds) with the
//     JSON error and Retry-After;
//   - any other request: 503 (or 429 for fair-share sheds) with plain text
//     and Retry-After.
//
// When ThrottleConfig.Classify is nil, every request is treated as Normal
// from the anonymous client. If Classify panics, the panic is recovered,
// reported to the registry's callback panic handler, logged (rate-limited
// to at most once per 10 seconds), and the request degrades to Normal from
// the anonymous client so MaxInFlight and rate limits remain enforced.
//
// On HTTP/1.x requests with an unread body, shed responses set
// Connection: close so the server does not stall draining untrusted bodies
// to reuse the connection.
func (th *Throttle) Wrap(next http.Handler) http.Handler {
	classify := th.cfg.Classify
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var (
			req        Request
			panicVal   any
			panicStack []byte
		)
		if classify != nil {
			req, panicVal, panicStack = th.safeClassify(classify, r)
		}
		lease, dec := th.Acquire(req)
		if !dec.Admitted {
			th.reject(w, r, dec)
			if panicStack != nil {
				th.logPanic("overload: Classify panicked; degraded to Normal anonymous request", panicVal, panicStack)
			}
			return
		}
		ww := &wrapWriter{
			w:        w,
			lease:    lease,
			status:   http.StatusOK,
			panicked: true,
		}
		defer func() {
			ww.finish()
			if panicStack != nil {
				th.logPanic("overload: Classify panicked; degraded to Normal anonymous request", panicVal, panicStack)
			}
		}()
		next.ServeHTTP(ww.view(), r)
		ww.panicked = false
	})
}

// reject answers r, which the throttle shed with dec, as Wrap describes.
func (th *Throttle) reject(w http.ResponseWriter, r *http.Request, dec Decision) {
	secsVal, msVal := th.hints.Load().headerValues(dec.RetryAfter)
	shareShed := dec.Reason == ReasonShare

	// Pack all response header values into one per-response backing array so
	// middleware mutating http.Header slices cannot corrupt shared globals.
	var vals [5]string
	n := 0
	setHeader := func(h http.Header, k, v string) {
		vals[n] = v
		h[k] = vals[n : n+1 : n+1]
		n++
	}

	h := w.Header()
	if r.ProtoMajor == 1 && r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		setHeader(h, "Connection", connCloseVal)
	}

	ct := r.Header.Get("Content-Type")
	media, _, _ := strings.Cut(ct, ";")
	media = strings.TrimSpace(media)

	grpcStatus, grpcMsg := statusUnavailableVal, messageOverloadedVal
	httpStatus := http.StatusServiceUnavailable
	unaryBody := connectUnaryBody
	streamBody := connectEndStream
	textBody := plainBody
	if shareShed {
		grpcStatus, grpcMsg = statusResourceExhaustedVal, messageRateLimitedVal
		httpStatus = http.StatusTooManyRequests
		unaryBody = connectUnaryShareBody
		streamBody = connectEndStreamShare
		textBody = plainRateLimitedBody
	}
	isHead := r.Method == http.MethodHead

	var grpcFallback string
	switch {
	case rpcType(media, "application/grpc-web-text"):
		grpcFallback = grpcWebTextDefaultVal
	case rpcType(media, "application/grpc-web"):
		grpcFallback = grpcWebDefaultVal
	case rpcType(media, "application/grpc"):
		grpcFallback = grpcDefaultVal
	}

	switch {
	case grpcFallback != "":
		setHeader(h, "Content-Type", normalizedMedia(media, grpcFallback))
		setHeader(h, "Grpc-Status", grpcStatus)
		setHeader(h, "Grpc-Message", grpcMsg)
		setHeader(h, "Grpc-Retry-Pushback-Ms", msVal)
		w.WriteHeader(http.StatusOK)
	case hasPrefixFold(media, "application/connect+"):
		setHeader(h, "Content-Type", normalizedMedia(media, connectDefaultVal))
		setHeader(h, "Retry-After", secsVal)
		w.WriteHeader(http.StatusOK)
		if !isHead {
			w.Write(streamBody)
		}
	case len(r.Header["Connect-Protocol-Version"]) > 0 || (r.Method == http.MethodGet && r.URL != nil && connectGet(r.URL.RawQuery)):
		setHeader(h, "Content-Type", jsonTypeVal)
		setHeader(h, "Retry-After", secsVal)
		w.WriteHeader(httpStatus)
		if !isHead {
			w.Write(unaryBody)
		}
	default:
		setHeader(h, "Content-Type", plainTypeVal)
		setHeader(h, "Retry-After", secsVal)
		w.WriteHeader(httpStatus)
		if !isHead {
			w.Write(textBody)
		}
	}
}

// connectGet reports whether the query q has the parameter connect=v1 of
// the Connect protocol's GET requests.
func connectGet(q string) bool {
	for q != "" {
		var p string
		p, q, _ = strings.Cut(q, "&")
		if p == "connect=v1" {
			return true
		}
	}
	return false
}
