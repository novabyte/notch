// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"encoding/binary"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	plainTypeStr = "text/plain; charset=utf-8"
	jsonTypeStr  = "application/json"

	statusUnavailableStr       = "14"
	statusResourceExhaustedStr = "8"
	messageOverloadedStr       = "overloaded"
	messageRateLimitedStr      = "rate limited"
)

var (
	plainBody             = []byte("overloaded\n")
	plainRateLimitedBody  = []byte("rate limited\n")
	connectUnaryBody      = []byte(`{"code":"unavailable","message":"overloaded"}`)
	connectUnaryShareBody = []byte(`{"code":"resource_exhausted","message":"rate limited"}`)
	connectEndStream      = endStream(`{"error":{"code":"unavailable","message":"overloaded"}}`)
	connectEndStreamShare = endStream(`{"error":{"code":"resource_exhausted","message":"rate limited"}}`)
)

// echoTypes are the canonical Content-Type values of the gRPC, gRPC-Web
// and Connect streaming codecs.
var echoTypes = []string{
	"application/grpc", "application/grpc+proto", "application/grpc+json",
	"application/grpc-web", "application/grpc-web+proto", "application/grpc-web+json",
	"application/grpc-web-text", "application/grpc-web-text+proto",
	"application/connect+proto", "application/connect+json",
}

// normalizedMedia returns the canonical media type for a gRPC, gRPC-Web or
// Connect streaming Content-Type, stripping untrusted parameters and
// normalizing known codec types to lower case.
func normalizedMedia(media string) string {
	for _, e := range echoTypes {
		if e == media {
			return e
		}
	}
	for _, e := range echoTypes {
		if strings.EqualFold(e, media) {
			return e
		}
	}
	return strings.ToLower(media)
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

// retryHints are the jittered retry durations and preformatted header
// values rebuilt by Step when the base delay changes: hintVariants
// variants spread evenly from after to twice after, so shed clients spread
// their retries.
type retryHints struct {
	after     time.Duration
	durations [hintVariants]time.Duration
	seconds   [hintVariants]string // Retry-After
	millis    [hintVariants]string // grpc-retry-pushback-ms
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

// wrapWriter records the final HTTP status code for direct goodput tracking
// in Wrap while preserving ResponseController access via Unwrap.
type wrapWriter struct {
	http.ResponseWriter
	lease       Lease
	status      int
	wroteHeader bool
	panicked    bool
}

var wrapWriterPool = sync.Pool{
	New: func() any { return &wrapWriter{} },
}

func (w *wrapWriter) finish() {
	status := w.status
	panicked := w.panicked
	lease := w.lease
	w.ResponseWriter = nil
	w.lease = Lease{}
	wrapWriterPool.Put(w)
	if panicked || status >= 500 {
		lease.DoneError()
	} else {
		lease.Done()
	}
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

func (w *wrapWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		if !w.wroteHeader {
			w.status = http.StatusOK
			w.wroteHeader = true
		}
		f.Flush()
	}
}

func (w *wrapWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func isCORSPreflight(r *http.Request) bool {
	return r.Method == http.MethodOptions &&
		r.Header.Get("Origin") != "" &&
		r.Header.Get("Access-Control-Request-Method") != ""
}

// Wrap returns a handler that calls next for the requests the throttle
// acquires, as ThrottleConfig.Classify describes them, tracks active
// concurrency (for MaxInFlight) and non-5xx goodput directly, and answers
// shed requests in the protocol they speak (or via ThrottleConfig.Reject):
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
// every request including OPTIONS.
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
			req = classify(r)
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
		ww := wrapWriterPool.Get().(*wrapWriter)
		ww.ResponseWriter = w
		ww.lease = lease
		ww.status = http.StatusOK
		ww.wroteHeader = false
		ww.panicked = true
		defer ww.finish()
		next.ServeHTTP(ww, r)
		ww.panicked = false
	})
}

// reject answers r, which the throttle shed with dec, as Wrap describes.
func (th *Throttle) reject(w http.ResponseWriter, r *http.Request, dec Decision) {
	retryAfter := dec.RetryAfter
	if retryAfter <= 0 {
		retryAfter = th.hints.Load().pick()
	}
	secsStr := strconv.FormatInt(max(1, int64((retryAfter+time.Second-1)/time.Second)), 10)
	msStr := strconv.FormatInt(max(1, retryAfter.Milliseconds()), 10)
	shareShed := dec.Reason == ReasonShare

	h := w.Header()
	if r.ProtoMajor == 1 && r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 {
		h.Set("Connection", "close")
	}

	ct := r.Header.Get("Content-Type")
	media, _, _ := strings.Cut(ct, ";")
	media = strings.TrimSpace(media)

	grpcStatus, grpcMsg := statusUnavailableStr, messageOverloadedStr
	httpStatus := http.StatusServiceUnavailable
	unaryBody := connectUnaryBody
	streamBody := connectEndStream
	textBody := plainBody
	if shareShed {
		grpcStatus, grpcMsg = statusResourceExhaustedStr, messageRateLimitedStr
		httpStatus = http.StatusTooManyRequests
		unaryBody = connectUnaryShareBody
		streamBody = connectEndStreamShare
		textBody = plainRateLimitedBody
	}

	switch {
	case rpcType(media, "application/grpc-web") || rpcType(media, "application/grpc-web-text"):
		h.Set("Content-Type", normalizedMedia(media))
		h.Set("Grpc-Status", grpcStatus)
		h.Set("Grpc-Message", grpcMsg)
		h.Set("Grpc-Retry-Pushback-Ms", msStr)
		w.WriteHeader(http.StatusOK)
	case rpcType(media, "application/grpc"):
		h.Set("Content-Type", normalizedMedia(media))
		h.Set("Grpc-Status", grpcStatus)
		h.Set("Grpc-Message", grpcMsg)
		h.Set("Grpc-Retry-Pushback-Ms", msStr)
		w.WriteHeader(http.StatusOK)
	case hasPrefixFold(media, "application/connect+"):
		h.Set("Content-Type", normalizedMedia(media))
		h.Set("Retry-After", secsStr)
		w.WriteHeader(http.StatusOK)
		w.Write(streamBody)
	case r.Header["Connect-Protocol-Version"] != nil || r.Method == http.MethodGet && connectGet(r.URL.RawQuery):
		h.Set("Content-Type", jsonTypeStr)
		h.Set("Retry-After", secsStr)
		w.WriteHeader(httpStatus)
		w.Write(unaryBody)
	default:
		h.Set("Content-Type", plainTypeStr)
		h.Set("Retry-After", secsStr)
		w.WriteHeader(httpStatus)
		w.Write(textBody)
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
