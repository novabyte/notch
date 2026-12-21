// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/wire"
)

// maxResponse is the most of a response body an Exporter reads, the limit
// the OTLP specification recommends.
const maxResponse = 4 << 20

// The delays between retries start at about firstBackoff and double up to
// about maxBackoff. An export without a timeout or a deadline stops
// retrying maxRetryTime after it started.
const (
	firstBackoff = time.Second
	maxBackoff   = 30 * time.Second
	maxRetryTime = 5 * time.Minute
)

// export is Export, or the last export of Shutdown if final is set. warn
// is the warning of an endpoint that accepted every data point.
func (e *Exporter) export(ctx context.Context, final bool) (warn, err error) {
	if !final && e.shut.Load() {
		return nil, ErrShutdown
	}
	if !e.sem.LockContext(ctx) {
		return nil, fmt.Errorf("notch: otlp: waiting for another export: %w", ctx.Err())
	}
	defer e.sem.Unlock()
	if !final && e.shut.Load() {
		return nil, ErrShutdown
	}
	if e.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.timeout)
		defer cancel()
	}

	// A body of an earlier request that the transport hasn't closed may
	// still read the buffers, so it keeps them, and this export gets new
	// ones.
	if e.open.Load() > 0 {
		e.buf, e.zbuf, e.open = nil, bytes.Buffer{}, new(atomic.Int32)
	}
	points, err := e.encodeRequest(ctx)
	if err != nil || points == 0 {
		return nil, err
	}
	if e.enc.deltas != nil {
		defer func() { e.settle(err) }()
	}
	body := e.buf
	if e.gzip {
		e.zbuf.Reset()
		e.zw.Reset(&e.zbuf)
		_, _ = e.zw.Write(body)
		_ = e.zw.Close()
		body = e.zbuf.Bytes()
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(maxRetryTime)
	}
	var last error
	for attempt := 1; ; attempt++ {
		var retry bool
		var delay time.Duration
		retry, delay, err = e.send(ctx, body)
		if ps, ok := errors.AsType[*PartialSuccessError](err); ok && ps.Rejected == 0 {
			return err, nil
		}
		if err == nil {
			return nil, nil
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
				return nil, &RetryError{Attempts: attempt, Err: err}
			}
			return nil, err
		}
	}
}

// encodeRequest encodes the request of an export into e.buf, and returns
// its number of data points. The encoding runs the OnCollect functions
// and the funcs of the registry, which may panic.
func (e *Exporter) encodeRequest(ctx context.Context) (points int, err error) {
	if !e.mu.LockContext(ctx) {
		return 0, fmt.Errorf("notch: otlp: waiting for encoder: %w", ctx.Err())
	}
	defer e.mu.Unlock()
	// Leave staging to settle only for a complete request. Also clean up
	// if a callback panics, without recovering the panic.
	e.enc.limit = e.maxSize
	defer func() {
		e.enc.limit = 0
		if points == 0 && e.enc.deltas != nil {
			e.enc.deltas.discard()
		}
	}()
	if e.json {
		e.buf, points = e.enc.encodeJSON(ctx, e.buf[:0], e.reg, time.Now(), true)
	} else {
		e.buf, points = e.enc.encode(ctx, e.buf[:0], e.reg, time.Now(), true)
	}
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("notch: otlp: encoding request: %w", err)
	}
	if e.enc.tooLarge || (points > 0 && e.maxSize > 0 && len(e.buf) > e.maxSize) {
		return 0, fmt.Errorf("%w: exceeds %d-byte limit", ErrRequestTooLarge, e.maxSize)
	}
	return points, nil
}

// settle makes the deltas of an export that ended with err count from its
// values if the endpoint accepted it, and forgets them otherwise.
func (e *Exporter) settle(err error) {
	_, partial := errors.AsType[*PartialSuccessError](err)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err == nil || partial {
		e.enc.deltas.commit()
	} else {
		e.enc.deltas.discard()
	}
}

// send posts body once. It reports whether the request can be retried,
// and after how long if the endpoint said so.
func (e *Exporter) send(ctx context.Context, body []byte) (retry bool, delay time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, nil)
	if err != nil {
		return false, 0, fmt.Errorf("notch: otlp: %w", redactError(err))
	}
	req.Header = e.header.Clone()
	if err := ctx.Err(); err != nil {
		return false, 0, fmt.Errorf("notch: otlp: sending request: %w", err)
	}
	// The transport may read and close a body after the response, and
	// gets another one for each attempt it makes itself.
	open := e.open
	req.Body = newRequestBody(body, open)
	req.GetBody = func() (io.ReadCloser, error) { return newRequestBody(body, open), nil }
	req.ContentLength = int64(len(body))
	res, err := e.client.Do(req)
	if err != nil {
		return ctx.Err() == nil && transient(err), 0, fmt.Errorf("notch: otlp: %w", redactError(err))
	}
	defer res.Body.Close()
	// The status says whether the endpoint accepted the request, so a
	// response cut short is read as far as it goes.
	resBody, _ := io.ReadAll(io.LimitReader(res.Body, maxResponse))

	// The response is read in the encoding it says it's in, whatever the
	// request's.
	mt, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode < 200 || res.StatusCode > 299 {
		now := time.Now()
		se := &StatusError{StatusCode: res.StatusCode, RetryAfter: retryAfter(res.Header.Get("Retry-After"), now)}
		if se.RetryAfter > 0 && retryable(res.StatusCode) {
			e.notBefore.Store(now.Add(min(se.RetryAfter, e.maxRunDelay())).UnixNano())
		}
		ok := true
		switch mt {
		case protobufContentType:
			se.Message, ok = parseStatus(resBody)
		case jsonContentType:
			se.Message, ok = parseJSONStatus(resBody)
		default:
			ok = false
		}
		if !ok {
			se.Message = strings.ToValidUTF8(string(bytes.TrimSpace(resBody[:min(len(resBody), 512)])), "\uFFFD")
		}
		return retryable(res.StatusCode), se.RetryAfter, se
	}
	e.notBefore.Store(0)
	var rejected int64
	var msg string
	switch mt {
	case protobufContentType:
		rejected, msg, _ = parseResponse(resBody)
	case jsonContentType:
		rejected, msg, _ = parseJSONResponse(resBody)
	}
	if rejected != 0 || msg != "" {
		return false, 0, &PartialSuccessError{Rejected: rejected, Message: msg}
	}
	return false, 0, nil
}

// requestBody is the body of a request, which reads the buffer of an
// export and counts in open until the transport closes it. Unlike a
// *bytes.Reader, it makes the transport write the headers apart from the
// body, a write more per request.
type requestBody struct {
	bytes.Reader
	open   *atomic.Int32
	closed atomic.Bool
}

func newRequestBody(b []byte, open *atomic.Int32) *requestBody {
	open.Add(1)
	rb := &requestBody{open: open}
	rb.Reset(b)
	return rb
}

// Close stops counting the body in open.
func (b *requestBody) Close() error {
	if b.closed.CompareAndSwap(false, true) {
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

// transient reports whether err, from an HTTP client, is a failure to
// connect, a lost connection, an HTTP/2 GOAWAY or stream reset of the
// server, or a timeout, which may not happen again. Errors such as an
// untrusted certificate aren't, nor is an alert the server sent, such as
// one rejecting the client's certificate, which crypto/tls reports as a
// net.OpError too (unless the server closes the connection while the
// request is still being written).
func transient(err error) bool {
	if inTree(err, remoteAlert) {
		return false
	}
	if _, ok := errors.AsType[*net.OpError](err); ok || inTree(err, http2Reset) {
		return true
	}
	ne, ok := errors.AsType[net.Error](err)
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || (ok && ne.Timeout())
}

// inTree reports whether f is true of err or of an error in the tree it
// wraps.
func inTree(err error, f func(error) bool) bool {
	if err == nil {
		return false
	}
	if f(err) {
		return true
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return inTree(e.Unwrap(), f)
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), func(err error) bool { return inTree(err, f) })
	}
	return false
}

// remoteAlert reports whether err is a TLS alert from the server. A
// proxy's connection wraps it in another net.OpError, so the first one in
// a tree isn't enough.
func remoteAlert(err error) bool {
	op, ok := err.(*net.OpError)
	return ok && op.Op == "remote error"
}

// http2Reset reports whether err is an error of net/http's HTTP/2 client,
// whose types aren't exported, for a GOAWAY of the server, or a stream it
// reset as a server that stops or restarts does, with REFUSED_STREAM,
// CANCEL or INTERNAL_ERROR. Other resets, such as PROTOCOL_ERROR, would
// come again.
func http2Reset(err error) bool {
	msg := err.Error()
	if strings.HasPrefix(msg, "http2: server sent GOAWAY and closed the connection") || msg == "http2: Transport received Server's graceful shutdown GOAWAY" {
		return true
	}
	rest, ok := strings.CutPrefix(msg, "stream error: stream ID ")
	if !ok {
		return false
	}
	_, rest, _ = strings.Cut(rest, "; ")
	switch rest {
	case "REFUSED_STREAM; received from peer", "CANCEL; received from peer", "INTERNAL_ERROR; received from peer":
		return true
	}
	return false
}

// redactError returns err, from an HTTP client, with the URL of its
// *url.Error, if it has one, without its password and query values.
func redactError(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		ue.URL = redactURL(ue.URL)
	}
	return err
}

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
				msg = string(g.data)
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
			msg = string(f.data)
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
