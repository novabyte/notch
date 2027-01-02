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
	"sync"
	"time"
)

var (
	plainTypeVal               = []string{"text/plain; charset=utf-8"}
	jsonTypeVal                = []string{"application/json"}
	connCloseVal               = []string{"close"}
	statusUnavailableVal       = []string{"14"}
	statusResourceExhaustedVal = []string{"8"}
	messageOverloadedVal       = []string{"overloaded"}
	messageRateLimitedVal      = []string{"rate limited"}

	grpcDefaultVal        = []string{"application/grpc"}
	grpcWebDefaultVal     = []string{"application/grpc-web"}
	grpcWebTextDefaultVal = []string{"application/grpc-web-text"}
	connectDefaultVal     = []string{"application/connect+proto"}

	plainBody             = []byte("overloaded\n")
	plainRateLimitedBody  = []byte("rate limited\n")
	connectUnaryBody      = []byte(`{"code":"unavailable","message":"overloaded"}`)
	connectUnaryShareBody = []byte(`{"code":"resource_exhausted","message":"rate limited"}`)
	connectEndStream      = endStream(`{"error":{"code":"unavailable","message":"overloaded"}}`)
	connectEndStreamShare = endStream(`{"error":{"code":"resource_exhausted","message":"rate limited"}}`)
)

const maxEchoMediaLen = 64

// echoTypes are the canonical Content-Type header values of the gRPC,
// gRPC-Web and Connect streaming codecs, stored as 1-element slices so
// shed responses assign them without allocating.
var echoTypes = [][1]string{
	{"application/grpc"},
	{"application/grpc+proto"},
	{"application/grpc+json"},
	{"application/grpc-web"},
	{"application/grpc-web+proto"},
	{"application/grpc-web+json"},
	{"application/grpc-web-text"},
	{"application/grpc-web-text+proto"},
	{"application/connect+proto"},
	{"application/connect+json"},
}

// normalizedMediaVal returns a Content-Type header slice for a gRPC,
// gRPC-Web or Connect streaming Content-Type. Known codecs return a
// preallocated slice (0 allocations). Unknown codecs are echoed only if
// they are bounded ASCII media-type tokens; otherwise fallback is returned
// so untrusted headers cannot reflect arbitrary or unbounded values.
func normalizedMediaVal(media string, fallback []string) []string {
	for i := range echoTypes {
		if echoTypes[i][0] == media {
			return echoTypes[i][:]
		}
	}
	for i := range echoTypes {
		if strings.EqualFold(echoTypes[i][0], media) {
			return echoTypes[i][:]
		}
	}
	if len(media) == 0 || len(media) > maxEchoMediaLen || !validMediaToken(media) {
		return fallback
	}
	return []string{strings.ToLower(media)}
}

func validMediaToken(s string) bool {
	slashes := 0
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '+', c == '-', c == '_':
		case c == '/':
			slashes++
			if slashes > 1 || i == 0 || i == len(s)-1 {
				return false
			}
		default:
			return false
		}
	}
	return slashes == 1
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
// overflow int64 even with huge Fuse.Reset or Interval values.
const maxRetryAfter = 24 * time.Hour

// retryHints are the jittered retry durations and preformatted 1-element
// header slices rebuilt by Step when the base delay changes: hintVariants
// variants spread evenly from after to twice after, so shed clients spread
// their retries.
type retryHints struct {
	after     time.Duration
	durations [hintVariants]time.Duration
	seconds   [hintVariants][1]string // Retry-After
	millis    [hintVariants][1]string // Grpc-Retry-Pushback-Ms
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
		h.seconds[i][0] = strconv.FormatInt(max(1, int64((d+time.Second-1)/time.Second)), 10)
		h.millis[i][0] = strconv.FormatInt(max(1, d.Milliseconds()), 10)
	}
	return h
}

func (h *retryHints) pick() time.Duration {
	return h.durations[rand.Uint32()%hintVariants]
}

func (h *retryHints) headerValues(d time.Duration) (secs, ms []string) {
	if d <= 0 {
		i := rand.Uint32() % hintVariants
		return h.seconds[i][:], h.millis[i][:]
	}
	for i := range hintVariants {
		if h.durations[i] == d {
			return h.seconds[i][:], h.millis[i][:]
		}
	}
	return []string{strconv.FormatInt(max(1, int64((d+time.Second-1)/time.Second)), 10)},
		[]string{strconv.FormatInt(max(1, d.Milliseconds()), 10)}
}

// wrapWriter records the final HTTP status code and gRPC server error
// trailers for direct goodput tracking in Wrap while preserving optional
// ResponseWriter interfaces (Flusher, Hijacker, ReaderFrom, StringWriter)
// and ResponseController access via Unwrap.
type wrapWriter struct {
	http.ResponseWriter
	lease       Lease
	status      int
	wroteHeader bool
	panicked    bool
	pool        *sync.Pool
	holder      any
}

type (
	wrapFlusher         struct{ *wrapWriter }
	wrapHijacker        struct{ *wrapWriter }
	wrapReaderFrom      struct{ *wrapWriter }
	wrapFlusherHijacker struct{ *wrapWriter }
	wrapFlusherRF       struct{ *wrapWriter }
	wrapHijackerRF      struct{ *wrapWriter }
	wrapAll             struct{ *wrapWriter }
)

var (
	wrapBasePool     = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = w; return w }}
	wrapFlusherPool  = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapFlusher{w}; return w }}
	wrapHijackerPool = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapHijacker{w}; return w }}
	wrapRFPool       = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapReaderFrom{w}; return w }}
	wrapFlushHijPool = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapFlusherHijacker{w}; return w }}
	wrapFlushRFPool  = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapFlusherRF{w}; return w }}
	wrapHijackRFPool = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapHijackerRF{w}; return w }}
	wrapAllPool      = sync.Pool{New: func() any { w := &wrapWriter{}; w.holder = &wrapAll{w}; return w }}
)

func getWrapWriter(w http.ResponseWriter, lease Lease) (*wrapWriter, http.ResponseWriter) {
	_, canFlush := w.(http.Flusher)
	if !canFlush {
		_, canFlush = w.(interface{ FlushError() error })
	}
	_, canHijack := w.(http.Hijacker)
	_, canRF := w.(io.ReaderFrom)
	var pool *sync.Pool
	switch {
	case canFlush && canHijack && canRF:
		pool = &wrapAllPool
	case canFlush && canHijack:
		pool = &wrapFlushHijPool
	case canFlush && canRF:
		pool = &wrapFlushRFPool
	case canHijack && canRF:
		pool = &wrapHijackRFPool
	case canFlush:
		pool = &wrapFlusherPool
	case canHijack:
		pool = &wrapHijackerPool
	case canRF:
		pool = &wrapRFPool
	default:
		pool = &wrapBasePool
	}
	ww := pool.Get().(*wrapWriter)
	ww.pool = pool
	ww.ResponseWriter = w
	ww.lease = lease
	ww.status = http.StatusOK
	ww.wroteHeader = false
	ww.panicked = true
	return ww, ww.holder.(http.ResponseWriter)
}

func (w *wrapWriter) finish() {
	status := w.status
	panicked := w.panicked
	lease := w.lease
	grpcErr := !panicked && status < 500 && hasGRPCServerError(w.ResponseWriter.Header())
	w.ResponseWriter = nil
	w.lease = Lease{}
	w.pool.Put(w)
	if panicked || status >= 500 || grpcErr {
		lease.DoneError()
	} else {
		lease.Done()
	}
}

func hasGRPCServerError(h http.Header) bool {
	if len(h) == 0 {
		return false
	}
	for _, key := range [...]string{"Grpc-Status", http.TrailerPrefix + "Grpc-Status"} {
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

func (w *wrapWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
			w.ResponseWriter.WriteHeader(code)
			return
		}
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *wrapWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(p)
}

func (w *wrapWriter) WriteString(s string) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	if sw, ok := w.ResponseWriter.(io.StringWriter); ok {
		return sw.WriteString(s)
	}
	return w.ResponseWriter.Write([]byte(s))
}

func (w *wrapWriter) flush() {
	if err := http.NewResponseController(w.ResponseWriter).Flush(); !errors.Is(err, http.ErrNotSupported) {
		if !w.wroteHeader {
			w.status = http.StatusOK
			w.wroteHeader = true
		}
	}
}

func (w *wrapWriter) hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.ResponseWriter.(http.Hijacker).Hijack()
}

func (w *wrapWriter) readFrom(r io.Reader) (int64, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.(io.ReaderFrom).ReadFrom(r)
}

func (w *wrapWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *wrapFlusher) Flush()                                               { w.flush() }
func (w *wrapHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error)        { return w.hijack() }
func (w *wrapReaderFrom) ReadFrom(r io.Reader) (int64, error)               { return w.readFrom(r) }
func (w *wrapFlusherHijacker) Flush()                                       { w.flush() }
func (w *wrapFlusherHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) { return w.hijack() }
func (w *wrapFlusherRF) Flush()                                             { w.flush() }
func (w *wrapFlusherRF) ReadFrom(r io.Reader) (int64, error)                { return w.readFrom(r) }
func (w *wrapHijackerRF) Hijack() (net.Conn, *bufio.ReadWriter, error)      { return w.hijack() }
func (w *wrapHijackerRF) ReadFrom(r io.Reader) (int64, error)               { return w.readFrom(r) }
func (w *wrapAll) Flush()                                                   { w.flush() }
func (w *wrapAll) Hijack() (net.Conn, *bufio.ReadWriter, error)             { return w.hijack() }
func (w *wrapAll) ReadFrom(r io.Reader) (int64, error)                      { return w.readFrom(r) }

func isCORSPreflight(r *http.Request) bool {
	return r.Method == http.MethodOptions &&
		r.Header.Get("Origin") != "" &&
		r.Header.Get("Access-Control-Request-Method") != ""
}

func (th *Throttle) safeClassify(classify func(*http.Request) Request, r *http.Request) (req Request, panicked bool) {
	defer func() {
		if v := recover(); v != nil {
			panicked = true
			req = Request{Priority: Critical}
			if th.claimPanicLog(th.safeNow().UnixNano()) {
				th.logPanic("overload: Classify panicked; admitting request fail-open", v, debug.Stack())
			}
		}
	}()
	return classify(r), false
}

// Wrap returns a handler that calls next for the requests the throttle
// acquires, as ThrottleConfig.Classify describes them, tracks active
// concurrency (for MaxInFlight) and non-5xx/non-gRPC-server-error goodput
// directly, and answers shed requests in the protocol they speak (or via
// ThrottleConfig.Reject):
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
// When ThrottleConfig.Classify is nil, CORS preflight OPTIONS requests
// (carrying Origin and Access-Control-Request-Method headers) are treated
// as Critical. When Classify is provided, Classify controls priority for
// every request including OPTIONS. If Classify panics, the request is
// admitted fail-open and logged at most once per 10 seconds.
//
// On HTTP/1.x requests with an unread body, shed responses set
// Connection: close so the server does not stall draining untrusted bodies
// to reuse the connection.
func (th *Throttle) Wrap(next http.Handler) http.Handler {
	classify := th.cfg.Classify
	customReject := th.cfg.Reject
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if classify != nil {
			req, _ = th.safeClassify(classify, r)
		} else if isCORSPreflight(r) {
			req.Priority = Critical
		}
		lease, dec := th.Acquire(req)
		if !dec.Admitted {
			if customReject != nil {
				customReject(w, r, dec)
			} else {
				th.reject(w, r, dec)
			}
			return
		}
		ww, wrapped := getWrapWriter(w, lease)
		defer ww.finish()
		next.ServeHTTP(wrapped, r)
		ww.panicked = false
	})
}

// reject answers r, which the throttle shed with dec, as Wrap describes.
func (th *Throttle) reject(w http.ResponseWriter, r *http.Request, dec Decision) {
	secsVal, msVal := th.hints.Load().headerValues(dec.RetryAfter)
	shareShed := dec.Reason == ReasonShare

	h := w.Header()
	if r.ProtoMajor == 1 && r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		h["Connection"] = connCloseVal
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

	switch {
	case rpcType(media, "application/grpc-web-text"):
		h["Content-Type"] = normalizedMediaVal(media, grpcWebTextDefaultVal)
		h["Grpc-Status"] = grpcStatus
		h["Grpc-Message"] = grpcMsg
		h["Grpc-Retry-Pushback-Ms"] = msVal
		w.WriteHeader(http.StatusOK)
	case rpcType(media, "application/grpc-web"):
		h["Content-Type"] = normalizedMediaVal(media, grpcWebDefaultVal)
		h["Grpc-Status"] = grpcStatus
		h["Grpc-Message"] = grpcMsg
		h["Grpc-Retry-Pushback-Ms"] = msVal
		w.WriteHeader(http.StatusOK)
	case rpcType(media, "application/grpc"):
		h["Content-Type"] = normalizedMediaVal(media, grpcDefaultVal)
		h["Grpc-Status"] = grpcStatus
		h["Grpc-Message"] = grpcMsg
		h["Grpc-Retry-Pushback-Ms"] = msVal
		w.WriteHeader(http.StatusOK)
	case hasPrefixFold(media, "application/connect+"):
		h["Content-Type"] = normalizedMediaVal(media, connectDefaultVal)
		h["Retry-After"] = secsVal
		w.WriteHeader(http.StatusOK)
		if !isHead {
			w.Write(streamBody)
		}
	case len(r.Header["Connect-Protocol-Version"]) > 0 || (r.Method == http.MethodGet && r.URL != nil && connectGet(r.URL.RawQuery)):
		h["Content-Type"] = jsonTypeVal
		h["Retry-After"] = secsVal
		w.WriteHeader(httpStatus)
		if !isHead {
			w.Write(unaryBody)
		}
	default:
		h["Content-Type"] = plainTypeVal
		h["Retry-After"] = secsVal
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
