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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/wire"
)

// maxResponse is the most of a response body an Exporter reads, the limit
// the OTLP specification recommends.
const maxResponse = 4 << 20

// The delays between retries start at about firstBackoff and double up to
// about maxBackoff.
const (
	firstBackoff = time.Second
	maxBackoff   = 30 * time.Second
)

// export is Export, or the last export of Shutdown if final is set. warn
// is the warning of an endpoint that accepted every data point.
func (e *Exporter) export(ctx context.Context, final bool) (warn, err error) {
	if !final && e.shut.Load() {
		return nil, ErrShutdown
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, fmt.Errorf("notch: otlp: %w", cerr)
	}
	if !e.sem.LockContext(ctx) {
		return nil, fmt.Errorf("notch: otlp: waiting for another export: %w", ctx.Err())
	}
	defer e.sem.Unlock()
	if !final && e.shut.Load() {
		return nil, ErrShutdown
	}
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(ctx, e.timeout)
	defer cancel()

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
	body := e.buf
	if e.gzip {
		e.zbuf.Reset()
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
	e.enc.limit = e.maxSize
	defer func() { e.enc.limit = 0 }()
	e.buf, points = e.enc.encode(ctx, e.buf[:0], e.reg, time.Now(), true)
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("notch: otlp: encoding request: %w", err)
	}
	if e.enc.tooLarge || (points > 0 && e.maxSize > 0 && len(e.buf) > e.maxSize) {
		return 0, fmt.Errorf("%w: exceeds %d-byte limit", ErrRequestTooLarge, e.maxSize)
	}
	return points, nil
}

// send posts body once. It reports whether the request can be retried,
// and after how long if the endpoint said so.
func (e *Exporter) send(ctx context.Context, body []byte) (retry bool, delay time.Duration, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, nil)
	if err != nil {
		return false, 0, fmt.Errorf("notch: otlp: %w", redactError(err))
	}
	req.Header = e.header.Clone()
	if cerr := ctx.Err(); cerr != nil {
		return false, 0, fmt.Errorf("notch: otlp: sending request: %w", cerr)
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

	mt, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode < 200 || res.StatusCode > 299 {
		now := time.Now()
		se := &StatusError{StatusCode: res.StatusCode, RetryAfter: retryAfter(res.Header.Get("Retry-After"), now)}
		if se.RetryAfter > 0 && retryable(res.StatusCode) {
			e.notBefore.Store(now.Add(min(se.RetryAfter, e.maxRunDelay())).UnixNano())
		}
		ok := false
		if mt == protobufContentType {
			se.Message, ok = parseStatus(resBody)
		}
		if !ok {
			se.Message = strings.ToValidUTF8(string(bytes.TrimSpace(resBody[:min(len(resBody), 512)])), "\uFFFD")
		}
		return retryable(res.StatusCode), se.RetryAfter, se
	}
	e.notBefore.Store(0)
	var rejected int64
	var msg string
	if mt == protobufContentType {
		rejected, msg, _ = parseResponse(resBody)
	}
	if rejected != 0 || msg != "" {
		return false, 0, &PartialSuccessError{Rejected: rejected, Message: msg}
	}
	return false, 0, nil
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

// transient reports whether err, from an HTTP client, is a failure to
// connect, a lost connection or a timeout, which may not happen again.
func transient(err error) bool {
	if _, ok := errors.AsType[*net.OpError](err); ok {
		return true
	}
	ne, ok := errors.AsType[net.Error](err)
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || (ok && ne.Timeout())
}

// redactError returns err, from an HTTP client, with the URL of its
// *url.Error, if it has one, without its password and query values. It
// does not mutate the original *url.Error.
func redactError(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		if redacted := redactURL(ue.URL); redacted != ue.URL {
			cp := *ue
			cp.URL = redacted
			return &cp
		}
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
