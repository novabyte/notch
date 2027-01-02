// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/novabyte/notch/internal/wire"
)

// maxResponse is the most of a response body an Exporter reads, the limit
// the OTLP specification recommends.
const maxResponse = 4 << 20

// maxErrorMessage caps server error and warning strings copied from HTTP
// responses (whether protobuf or plain text).
const maxErrorMessage = 512

// Buffer shrinking hysteresis: buffers above maxRetainedBuffer whose used
// length stays at most 1/bufferShrinkRatio of capacity for
// bufferShrinkExports consecutive exports are released.
const (
	maxRetainedBuffer   = 1 << 20
	bufferShrinkRatio   = 4
	bufferShrinkExports = 4
)

var errWaitRetryAfter = errors.New("wait retry-after")

// The delays between retries start at about firstBackoff and double up to
// about maxBackoff.
const (
	firstBackoff = time.Second
	maxBackoff   = 30 * time.Second
)

// export is Export, or the last export of Shutdown if final is set.
func (e *Exporter) export(ctx context.Context, final, respectNotBefore bool) error {
	warn, err := e.exportLocked(ctx, final, respectNotBefore)
	if err == nil && warn != "" && e.onWarning != nil {
		e.onWarning(warn)
	}
	return err
}

func (e *Exporter) exportLocked(ctx context.Context, final, respectNotBefore bool) (warn string, err error) {
	if !final && e.shut.Load() {
		return "", ErrShutdown
	}
	if cerr := ctx.Err(); cerr != nil {
		return "", fmt.Errorf("notch: otlp: %w", cerr)
	}
	if !e.sem.LockContext(ctx) {
		return "", fmt.Errorf("notch: otlp: waiting for another export: %w", ctx.Err())
	}
	defer e.sem.Unlock()
	if !final && e.shut.Load() {
		return "", ErrShutdown
	}
	if respectNotBefore {
		if nb := time.Unix(0, e.notBefore.Load()); nb.After(time.Now()) {
			return "", errWaitRetryAfter
		}
	}
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(ctx, e.timeout)
	defer cancel()

	// A body of an earlier request that the transport hasn't closed may
	// still read the buffers, so it keeps them, and this export gets new
	// ones.
	if e.open.Load() > 0 {
		e.buf, e.zbuf, e.open = nil, bytes.Buffer{}, new(atomic.Int32)
		e.bufShrinkStreak, e.zbufShrinkStreak = 0, 0
	}
	if e.gzip {
		e.zbuf.Reset()
	}
	defer e.maybeShrinkBuffers()
	points, err := e.encodeRequest(ctx)
	if err != nil || points == 0 {
		return "", err
	}
	body := e.buf
	if e.gzip {
		e.zw.Reset(&e.zbuf)
		_, _ = e.zw.Write(body)
		_ = e.zw.Close()
		body = e.zbuf.Bytes()
	}
	deadline, _ := ctx.Deadline()
	var last error
	for attempt := 1; ; attempt++ {
		var retry bool
		var delay time.Duration
		retry, delay, warn, err = e.send(ctx, body)
		if err == nil {
			return warn, nil
		}
		if last != nil && ctx.Err() != nil {
			err = last
		}
		last = err
		if retry {
			if delay <= 0 {
				delay = backoffDelay(attempt)
			}
			retry = time.Until(deadline) > delay && e.wait(ctx, delay, final)
		}
		if !retry {
			if attempt > 1 {
				return "", &RetryError{Attempts: attempt, Err: err}
			}
			return "", err
		}
	}
}

func (e *Exporter) maybeShrinkBuffers() {
	if e.open.Load() > 0 {
		return
	}
	if cap(e.buf) > maxRetainedBuffer && len(e.buf) <= cap(e.buf)/bufferShrinkRatio {
		if e.bufShrinkStreak++; e.bufShrinkStreak >= bufferShrinkExports {
			e.buf = nil
			e.bufShrinkStreak = 0
		}
	} else {
		e.bufShrinkStreak = 0
	}
	if e.gzip {
		if e.zbuf.Cap() > maxRetainedBuffer && e.zbuf.Len() <= e.zbuf.Cap()/bufferShrinkRatio {
			if e.zbufShrinkStreak++; e.zbufShrinkStreak >= bufferShrinkExports {
				e.zbuf = bytes.Buffer{}
				e.zbufShrinkStreak = 0
			}
		} else {
			e.zbufShrinkStreak = 0
		}
	}
}

// encodeRequest encodes the request of an export into e.buf, and returns
// its number of data points. The encoding runs the registry's OnCollect
// hooks and *Func callbacks (whose panics are isolated by the registry).
func (e *Exporter) encodeRequest(ctx context.Context) (points int, err error) {
	if !e.mu.LockContext(ctx) {
		return 0, fmt.Errorf("notch: otlp: waiting for encoder: %w", ctx.Err())
	}
	defer e.mu.Unlock()
	e.enc.limit = e.maxSize
	defer func() { e.enc.limit = 0 }()
	e.buf, points = e.enc.encode(ctx, e.buf[:0], e.reg, time.Time{})
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("notch: otlp: encoding request: %w", err)
	}
	if e.enc.tooLarge || (points > 0 && e.maxSize > 0 && len(e.buf) > e.maxSize) {
		return 0, fmt.Errorf("%w: exceeds %d-byte limit", ErrRequestTooLarge, e.maxSize)
	}
	return points, nil
}

// send posts body once. It reports whether the request can be retried,
// after how long if the endpoint said so, and any non-rejection warning.
func (e *Exporter) send(ctx context.Context, body []byte) (retry bool, delay time.Duration, warn string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, nil)
	if err != nil {
		return false, 0, "", fmt.Errorf("notch: otlp: %w", redactError(err))
	}
	req.Header = e.header.Clone()
	if cerr := ctx.Err(); cerr != nil {
		return false, 0, "", fmt.Errorf("notch: otlp: sending request: %w", cerr)
	}
	// The transport may read and close a body after the response, and
	// gets another one for each attempt it makes itself.
	open := e.open
	req.Body = newRequestBody(body, open)
	req.GetBody = func() (io.ReadCloser, error) { return newRequestBody(body, open), nil }
	req.ContentLength = int64(len(body))
	res, err := e.client.Do(req)
	if err != nil {
		return ctx.Err() == nil && transient(err), 0, "", fmt.Errorf("notch: otlp: %w", e.redactError(err))
	}
	defer res.Body.Close()
	// Reject 1xx responses (especially 101 Switching Protocols) before
	// reading res.Body, since net/http detaches an upgraded connection
	// from request context cancellation.
	if res.StatusCode < 200 {
		return false, 0, "", &StatusError{StatusCode: res.StatusCode}
	}

	ct := res.Header.Get("Content-Type")
	mt, _, _ := mime.ParseMediaType(ct)
	if res.StatusCode > 299 {
		resBody, _ := io.ReadAll(io.LimitReader(res.Body, maxResponse))
		now := time.Now()
		se := &StatusError{StatusCode: res.StatusCode, RetryAfter: retryAfter(res.Header.Get("Retry-After"), now)}
		if se.RetryAfter > 0 && retryable(res.StatusCode) {
			e.notBefore.Store(now.Add(min(se.RetryAfter, e.maxRunDelay())).UnixNano())
		}
		ok := false
		if mt == protobufContentType {
			var msg string
			if msg, ok = parseStatus(resBody); ok {
				se.Message = sanitizeMessage(msg)
			}
		}
		if !ok {
			se.Message = sanitizeMessage(string(bytes.TrimSpace(resBody[:min(len(resBody), maxErrorMessage)])))
		}
		return retryable(res.StatusCode), se.RetryAfter, "", se
	}

	resBody, readErr := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if readErr != nil {
		return false, 0, "", fmt.Errorf("notch: otlp: reading %d response: %w", res.StatusCode, e.redactError(readErr))
	}
	if len(resBody) > maxResponse {
		return false, 0, "", fmt.Errorf("notch: otlp: %d response exceeds %d-byte limit", res.StatusCode, maxResponse)
	}
	var rejected int64
	var msg string
	if len(resBody) > 0 {
		if mt != protobufContentType {
			return false, 0, "", fmt.Errorf("notch: otlp: unexpected response content type %q", sanitizeMessage(ct))
		}
		var ok bool
		rejected, msg, ok = parseResponse(resBody)
		if !ok || rejected < 0 {
			return false, 0, "", errors.New("notch: otlp: invalid protobuf response")
		}
		msg = sanitizeMessage(msg)
	}
	e.notBefore.Store(0)
	if rejected > 0 {
		return false, 0, "", &PartialSuccessError{Rejected: rejected, Message: msg}
	}
	return false, 0, msg, nil
}

// sanitizeMessage caps s to at most maxErrorMessage bytes on a UTF-8 rune
// boundary and replaces invalid UTF-8 sequences with U+FFFD.
func sanitizeMessage(s string) string {
	if len(s) > maxErrorMessage {
		cut := maxErrorMessage
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) > maxErrorMessage {
		cut := maxErrorMessage
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return s
}

// requestBody is the body of a request, which reads the buffer of an
// export and counts in open until the transport closes it. Read and Close
// share a mutex so a concurrent Close cannot release buffer ownership
// while a Read is still copying from it, and bytes.Reader is not embedded
// so io.Copy cannot pass the raw slice to a blocking writer via WriteTo.
// Unlike a *bytes.Reader, it makes the transport write the headers apart
// from the body, a write more per request.
type requestBody struct {
	mu     sync.Mutex
	b      []byte
	open   *atomic.Int32
	closed bool
}

func newRequestBody(b []byte, open *atomic.Int32) *requestBody {
	open.Add(1)
	return &requestBody{b: b, open: open}
}

func (b *requestBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, io.ErrClosedPipe
	}
	if len(b.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.b)
	b.b = b.b[n:]
	return n, nil
}

// Close stops counting the body in open once any read in progress has
// finished.
func (b *requestBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.closed {
		b.closed = true
		b.b = nil
		b.open.Add(-1)
	}
	return nil
}

// retryable reports whether the OTLP specification says to retry a
// request that got the status code: 429, 502, 503 and 504. It says the
// others mustn't be.
func retryable(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// maxRunDelay is the longest a Retry-After header delays the exports of
// Run, so a server that asks for days doesn't stop them.
func (e *Exporter) maxRunDelay() time.Duration {
	return max(e.interval, maxBackoff)
}

// transient reports whether err, from an HTTP client, may succeed on retry.
// Transport errors (including HTTP/2 GOAWAY, RST_STREAM and idle-close
// errors) are treated as transient unless they are cancellations, TLS/x509
// certificate or handshake errors, redirect errors or unsupported schemes.
func transient(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, http.ErrUseLastResponse) {
		return false
	}
	if ue, ok := errors.AsType[*url.Error](err); ok {
		if ue.Err == nil {
			return false
		}
		if msg := ue.Err.Error(); strings.Contains(msg, "unsupported protocol scheme") || strings.Contains(msg, "stopped after ") {
			return false
		}
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return false
	}
	if _, ok := errors.AsType[tls.RecordHeaderError](err); ok {
		return false
	}
	if _, ok := errors.AsType[tls.AlertError](err); ok {
		return false
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return false
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return false
	}
	if _, ok := errors.AsType[x509.CertificateInvalidError](err); ok {
		return false
	}
	if _, ok := errors.AsType[x509.SystemRootsError](err); ok {
		return false
	}
	if _, ok := errors.AsType[x509.InsecureAlgorithmError](err); ok {
		return false
	}
	return true
}

func (e *Exporter) redactString(s string) string {
	red := redactURL(e.endpoint)
	if red != e.endpoint && e.endpoint != "" && strings.Contains(s, e.endpoint) {
		return strings.ReplaceAll(s, e.endpoint, red)
	}
	return s
}

func (e *Exporter) redactError(err error) error {
	red := redactURL(e.endpoint)
	ep := ""
	if red != e.endpoint {
		ep = e.endpoint
	}
	out, _ := redactErrorTree(err, ep, red)
	return out
}

// redactError returns err with any *url.Error anywhere in its error tree
// redacted so passwords and query values are never leaked, without mutating
// the original *url.Error or discarding wrapper context.
func redactError(err error) error {
	redacted, _ := redactErrorTree(err, "", "")
	return redacted
}

func redactErrorTree(err error, ep, redEP string) (error, bool) {
	if err == nil {
		return nil, false
	}
	if ue, ok := err.(*url.Error); ok {
		redacted := redactURL(ue.URL)
		inner, innerChanged := redactErrorTree(ue.Err, ep, redEP)
		if redacted == ue.URL && !innerChanged {
			return err, false
		}
		cp := *ue
		cp.URL = redacted
		cp.Err = inner
		return &cp, true
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		var out []error
		for i, sub := range errs {
			r, changed := redactErrorTree(sub, ep, redEP)
			if changed {
				if out == nil {
					out = make([]error, len(errs))
					copy(out, errs)
				}
				out[i] = r
			}
		}
		if out != nil {
			return errors.Join(out...), true
		}
		if ep != "" {
			if raw := err.Error(); strings.Contains(raw, ep) {
				return &redactedMultiWrapper{msg: strings.ReplaceAll(raw, ep, redEP), errs: errs}, true
			}
		}
		return err, false
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		rawInner := single.Unwrap()
		inner, changed := redactErrorTree(rawInner, ep, redEP)
		rawOuter := err.Error()
		outerHasEP := ep != "" && strings.Contains(rawOuter, ep)
		if !changed && !outerHasEP {
			return err, false
		}
		innerMsg := ""
		if inner != nil {
			innerMsg = inner.Error()
		}
		msg := innerMsg
		if rawInner != nil {
			rawInnerMsg := rawInner.Error()
			if rawInnerMsg != "" && strings.Contains(rawOuter, rawInnerMsg) {
				msg = strings.ReplaceAll(rawOuter, rawInnerMsg, innerMsg)
			}
		} else {
			msg = rawOuter
		}
		if ep != "" && strings.Contains(msg, ep) {
			msg = strings.ReplaceAll(msg, ep, redEP)
		}
		return &redactedWrapper{msg: msg, err: inner}, true
	}
	if ue, ok := errors.AsType[*url.Error](err); ok {
		redacted := redactURL(ue.URL)
		inner, innerChanged := redactErrorTree(ue.Err, ep, redEP)
		if redacted != ue.URL || innerChanged {
			cp := *ue
			cp.URL = redacted
			cp.Err = inner
			msg := cp.Error()
			if rawOuter := err.Error(); rawOuter != "" && redacted != ue.URL && strings.Contains(rawOuter, ue.URL) && !innerChanged {
				msg = strings.ReplaceAll(rawOuter, ue.URL, redacted)
			}
			if ep != "" && strings.Contains(msg, ep) {
				msg = strings.ReplaceAll(msg, ep, redEP)
			}
			return &redactedWrapper{msg: msg, err: &cp}, true
		}
	}
	if ep != "" {
		if raw := err.Error(); strings.Contains(raw, ep) {
			return &redactedWrapper{msg: strings.ReplaceAll(raw, ep, redEP), err: err}, true
		}
	}
	return err, false
}

type redactedWrapper struct {
	msg string
	err error
}

func (e *redactedWrapper) Error() string { return e.msg }
func (e *redactedWrapper) Unwrap() error { return e.err }

type redactedMultiWrapper struct {
	msg  string
	errs []error
}

func (e *redactedMultiWrapper) Error() string   { return e.msg }
func (e *redactedMultiWrapper) Unwrap() []error { return e.errs }

// backoffDelay returns the delay before the retry that follows the
// attempt: firstBackoff doubled for each attempt before it, up to
// maxBackoff, then multiplied by a random factor from 0.5 to 1.5.
func backoffDelay(attempt int) time.Duration {
	d := maxBackoff
	if attempt < 32 {
		d = min(firstBackoff<<(attempt-1), maxBackoff)
	}
	return d/2 + rand.N(d)
}

// wait waits for d, and reports whether it did before ctx was done, and
// unless final is set, before Shutdown was called.
func (e *Exporter) wait(ctx context.Context, d time.Duration, final bool) bool {
	var shut <-chan struct{}
	if !final {
		shut = e.life.Done()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-shut:
		return false
	case <-t.C:
		return ctx.Err() == nil
	}
}

// parseResponse returns the rejected data points and the error message of
// the partial success of an ExportMetricsServiceResponse. ok is false if
// b isn't a valid message.
func parseResponse(b []byte) (rejected int64, msg string, ok bool) {
	for len(b) > 0 {
		var f field
		if f, b, ok = nextField(b); !ok {
			return 0, "", false
		}
		if f.num != 1 || f.typ != wire.Bytes {
			continue
		}
		for p := f.data; len(p) > 0; {
			var g field
			if g, p, ok = nextField(p); !ok {
				return 0, "", false
			}
			switch {
			case g.num == 1 && g.typ == wire.Varint:
				rejected = int64(g.v)
			case g.num == 2 && g.typ == wire.Bytes:
				msg = string(g.data[:min(len(g.data), maxErrorMessage+4)])
			}
		}
	}
	return rejected, msg, true
}

// parseStatus returns the message of a google.rpc.Status. ok is false if
// b isn't a valid message.
func parseStatus(b []byte) (msg string, ok bool) {
	for len(b) > 0 {
		var f field
		if f, b, ok = nextField(b); !ok {
			return "", false
		}
		if f.num == 2 && f.typ == wire.Bytes {
			msg = string(f.data[:min(len(f.data), maxErrorMessage+4)])
		}
	}
	return msg, true
}

// retryAfter parses a Retry-After header value, in seconds or an HTTP
// date, into a delay from now, up to about 292 years, the longest
// time.Duration. It returns 0 if v is empty or invalid.
func retryAfter(v string, now time.Time) time.Duration {
	if v == "" {
		return 0
	}
	if s, err := strconv.ParseUint(v, 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		return time.Duration(min(s, uint64(math.MaxInt64/time.Second))) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}
