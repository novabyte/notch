// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

// memTransport serves requests with a handler in memory, without a
// network, so tests can run in synctest bubbles. As a transport over a
// network, it fails a request whose context is done before the response.
type memTransport struct{ h http.Handler }

func (tr memTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	tr.h.ServeHTTP(rec, req)
	_ = req.Body.Close()
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	res := rec.Result()
	res.Request = req
	return res, nil
}

// scripted is a transport that answers each request with the next of its
// statuses, and the last one once they run out, with retry in the
// Retry-After header of the failures, and records when each came. A
// status of 0 is a lost connection, and -1 answers only when the request
// is canceled.
type scripted struct {
	mu       sync.Mutex
	statuses []int
	retry    string
	times    []time.Time
}

func (s *scripted) RoundTrip(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	_ = req.Body.Close()
	s.mu.Lock()
	status := s.statuses[min(len(s.times), len(s.statuses)-1)]
	s.times = append(s.times, time.Now())
	s.mu.Unlock()
	switch status {
	case -1:
		<-req.Context().Done()
		return nil, req.Context().Err()
	case 0:
		return nil, io.EOF
	}
	res := &http.Response{StatusCode: status, Header: http.Header{}, Body: http.NoBody, Request: req}
	if status != http.StatusOK && s.retry != "" {
		res.Header.Set("Retry-After", s.retry)
	}
	return res, nil
}

func (s *scripted) requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.times)
}

// waits returns the times between the requests.
func (s *scripted) waits() []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var waits []time.Duration
	for i := 1; i < len(s.times); i++ {
		waits = append(waits, s.times[i].Sub(s.times[i-1]))
	}
	return waits
}

// newRetryExporter returns an Exporter of a registry with a counter that
// sends with the transport tr.
func newRetryExporter(t *testing.T, tr http.RoundTripper, cfg Config) *Exporter {
	t.Helper()
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	cfg.Client = &http.Client{Transport: tr}
	return mustExporter(t, r, cfg)
}

// TestExportRetry checks the retries of an export and their backoff.
func TestExportRetry(t *testing.T) {
	for _, tc := range []struct {
		statuses []int
		want     string
	}{
		{[]int{200}, ""},
		{[]int{503, 429, 200}, ""},
		{[]int{0, 200}, ""},
		{[]int{502, 504, 0, 200}, ""},
		{[]int{400}, "notch: otlp: 400 Bad Request"},
		// The specification says only 429, 502, 503 and 504 are retried.
		{[]int{408}, "notch: otlp: 408 Request Timeout"},
		{[]int{500}, "notch: otlp: 500 Internal Server Error"},
		{[]int{503, 503, 404}, "notch: otlp: 404 Not Found (3 attempts)"},
	} {
		t.Run(strings.ReplaceAll(fmt.Sprint(tc.statuses), " ", ","), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &scripted{statuses: tc.statuses}
				err := newRetryExporter(t, s, Config{Timeout: time.Minute}).Export(t.Context())
				if got := fmt.Sprint(err); (err == nil) != (tc.want == "") || (err != nil && got != tc.want) {
					t.Errorf("got %v, want %q", err, tc.want)
				}
				if n := s.requests(); n != len(tc.statuses) {
					t.Errorf("%d requests, want %d", n, len(tc.statuses))
				}
				for i, d := range s.waits() {
					if lo := firstBackoff << i / 2; d < lo || d >= 3*lo {
						t.Errorf("wait %d is %v, want from %v to %v", i, d, lo, 3*lo)
					}
				}
				_, retried := errors.AsType[*RetryError](err)
				if _, ok := errors.AsType[*StatusError](err); retried != (len(tc.statuses) > 1 && err != nil) || (err != nil && !ok) {
					t.Errorf("error %#v", err)
				}
			})
		})
	}
}

// TestExportClosedConnection checks that a request on a kept-alive
// connection that the server closes without answering, as it closes an
// idle one, is sent again at once on a new connection, by the Transport,
// which takes exports for idempotent: the timeout leaves no time for a
// retry of the exporter, which waits half a second at least.
func TestExportClosedConnection(t *testing.T) {
	var mu sync.Mutex
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		n++
		hangUp := n == 2
		mu.Unlock()
		if hangUp {
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	}))
	t.Cleanup(srv.Close)
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	e := mustExporter(t, r, Config{Endpoint: srv.URL, Timeout: firstBackoff * 2 / 5})
	for range 2 {
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if n != 3 {
		t.Errorf("%d requests, want 3", n)
	}
}

// TestExportRetryAfter checks the delays of Retry-After headers, without
// a timeout or a deadline, which a delay past the bound of retries then
// doesn't wait for.
func TestExportRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retry    func(now time.Time) string
		min, max time.Duration
	}{
		{"seconds", func(time.Time) string { return "3" }, 3 * time.Second, 3 * time.Second},
		{"date", func(now time.Time) string { return now.Add(30 * time.Second).UTC().Format(http.TimeFormat) }, 30 * time.Second, 30 * time.Second},
		// An HTTP date in the past means the backoff.
		{"past date", func(now time.Time) string { return now.Add(-time.Minute).UTC().Format(http.TimeFormat) }, firstBackoff / 2, 3 * firstBackoff / 2},
		{"zero", func(time.Time) string { return "0" }, firstBackoff / 2, 3 * firstBackoff / 2},
		{"longest", func(time.Time) string { return fmt.Sprint(int(maxRetryTime/time.Second) - 1) }, maxRetryTime - time.Second, maxRetryTime - time.Second},
		{"too long", func(time.Time) string { return fmt.Sprint(int(maxRetryTime / time.Second)) }, 0, 0},
		{"years", func(time.Time) string { return "4294967295" }, 0, 0},
		{"more than a time.Duration", func(time.Time) string { return "99999999999999999999" }, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				retry := tc.retry(time.Now())
				s := &scripted{statuses: []int{429, 200}, retry: retry}
				e := newRetryExporter(t, s, Config{})
				e.timeout = 0
				err := e.Export(context.Background())
				waits := s.waits()
				if tc.max == 0 {
					if se, ok := errors.AsType[*StatusError](err); !ok || se.StatusCode != 429 || len(waits) != 0 {
						t.Errorf("Retry-After %q: got %v, waits %v, want the 429 without a retry", retry, err, waits)
					}
					return
				}
				if err != nil {
					t.Errorf("Retry-After %q: %v", retry, err)
				}
				if len(waits) != 1 || waits[0] < tc.min || waits[0] > tc.max {
					t.Errorf("Retry-After %q: waits %v, want one from %v to %v", retry, waits, tc.min, tc.max)
				}
			})
		})
	}
}

// TestExportRetryAfterDeadline checks that a Retry-After delay past the
// timeout or the deadline of the context ends the export at once.
func TestExportRetryAfterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			retry          string
			after, timeout time.Duration
		}{
			{"120", 2 * time.Minute, time.Minute},
			{"3600", time.Hour, 30 * time.Minute},
		} {
			s := &scripted{statuses: []int{503, 200}, retry: tc.retry}
			err := newRetryExporter(t, s, Config{Timeout: tc.timeout}).Export(t.Context())
			if se, ok := errors.AsType[*StatusError](err); !ok || se.RetryAfter != tc.after || s.requests() != 1 {
				t.Errorf("Retry-After %s: got %#v, %d requests, want a 503 after 1 request", tc.retry, err, s.requests())
			}
		}

		s := &scripted{statuses: []int{503, 200}, retry: "5"}
		e := newRetryExporter(t, s, Config{Timeout: time.Minute})
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if _, ok := errors.AsType[*StatusError](e.Export(ctx)); !ok || s.requests() != 1 {
			t.Errorf("got %d requests, want a 503 after 1 request", s.requests())
		}
	})
}

// TestExportBackoffDeadline checks that retries end before the timeout or
// the deadline of the context, whichever comes first, without starting a
// wait they can't finish, and that without either, they end 5 minutes
// after the first attempt, in Export and in Shutdown.
func TestExportBackoffDeadline(t *testing.T) {
	for _, tc := range []struct {
		name              string
		timeout, deadline time.Duration
		shutdown          bool
	}{
		{"timeout", 10 * time.Second, time.Minute, false},
		{"deadline", time.Minute, 10 * time.Second, false},
		{"none", -1, 0, false},
		{"none shutdown", -1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &scripted{statuses: []int{503}}
				e := newRetryExporter(t, s, Config{Timeout: max(tc.timeout, 0)})
				if tc.timeout < 0 {
					e.timeout = 0
				}
				ctx := context.Background()
				limit := maxRetryTime
				if tc.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
					limit = min(tc.timeout, tc.deadline)
				}
				start := time.Now()
				var err error
				if tc.shutdown {
					err = e.Shutdown(ctx)
				} else {
					err = e.Export(ctx)
				}
				elapsed := time.Since(start)
				if re, ok := errors.AsType[*RetryError](err); !ok || re.Attempts < 3 || s.requests() != re.Attempts {
					t.Errorf("got %v after %d requests, want a *RetryError of 3 attempts or more", err, s.requests())
				}
				if elapsed >= limit {
					t.Errorf("export took %v, want less than %v", elapsed, limit)
				}
			})
		})
	}
}

// TestExportRetryCut checks that the error of an export whose last attempt
// the deadline cut short is the error of the attempt before.
func TestExportRetryCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &scripted{statuses: []int{503, -1}}
		err := newRetryExporter(t, s, Config{Timeout: 10 * time.Second}).Export(t.Context())
		re, ok := errors.AsType[*RetryError](err)
		if se, ok2 := errors.AsType[*StatusError](err); !ok || re.Attempts != 2 || !ok2 || se.StatusCode != 503 {
			t.Errorf("got %v, want the 503 of the first of 2 attempts", err)
		}
	})
}

// TestExportRetryCanceled checks that canceling the context of an export
// that waits to retry ends it at once with the error of its attempt.
func TestExportRetryCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &scripted{statuses: []int{503}}
		e := newRetryExporter(t, s, Config{Timeout: time.Minute})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- e.Export(ctx) }()
		synctest.Wait()
		cancel()
		err := <-done
		if se, ok := errors.AsType[*StatusError](err); !ok || se.StatusCode != 503 || s.requests() != 1 {
			t.Errorf("got %v after %d requests, want a 503 after 1", err, s.requests())
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Export took %v", d)
		}
	})
}

// TestExportRedactsURL checks that the error of an export that failed to
// connect shows the endpoint without its password and query values, and
// wraps the error of the client.
func TestExportRedactsURL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refused := roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		})
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		e := mustExporter(t, r, Config{
			Endpoint: "http://user:s3cr3t@collector/v1/metrics?api_key=s3cr3t&x",
			Client:   &http.Client{Transport: refused},
			Timeout:  10 * time.Second,
		})
		err := e.Export(t.Context())
		if re, ok := errors.AsType[*RetryError](err); !ok || re.Attempts < 3 || !errors.Is(err, syscall.ECONNREFUSED) {
			t.Errorf("got %v, want a *RetryError of 3 attempts or more", err)
		}
		if msg := fmt.Sprint(err); strings.Contains(msg, "s3cr3t") || !strings.Contains(msg, `"http://user:xxxxx@collector/v1/metrics?api_key=xxxxx&xxxxx"`) {
			t.Errorf("error %q, want the endpoint without credentials", msg)
		}
	})
}

// roundTripFunc is a transport that calls the function.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return f(req)
}

// stubTransport answers every request with an empty response of status,
// without a network, and if record is set, records how long each one had
// left before its deadline.
type stubTransport struct {
	status int
	record bool
	mu     sync.Mutex
	left   []time.Duration
}

func (tr *stubTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, req.Body)
	_ = req.Body.Close()
	if tr.record {
		left := time.Duration(math.MaxInt64)
		if dl, ok := req.Context().Deadline(); ok {
			left = time.Until(dl)
		}
		tr.mu.Lock()
		tr.left = append(tr.left, left)
		tr.mu.Unlock()
	}
	return &http.Response{StatusCode: tr.status, Body: http.NoBody, Request: req}, nil
}

// TestRunDeadline checks that Run ends each export, with its retries,
// before the next one is due, an interval after it starts, also after an
// onError that took longer than an interval.
func TestRunDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second
		tr := &stubTransport{status: http.StatusServiceUnavailable, record: true}
		e := newRetryExporter(t, tr, Config{Interval: interval})
		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 100)
		done := make(chan struct{})
		go func() {
			_ = e.Run(ctx, func(err error) { errs <- err })
			close(done)
		}()
		for range 3 {
			if re, ok := errors.AsType[*RetryError](<-errs); !ok || re.Attempts < 2 {
				t.Errorf("got %#v, want a 503 after retries", re)
			}
		}
		cancel()
		<-done
		tr.mu.Lock()
		for _, left := range tr.left {
			if left > interval {
				t.Errorf("a request had %v left before its deadline, want at most %v", left, interval)
			}
		}
		tr.mu.Unlock()

		// The second export starts when onError returns, 5 seconds after the
		// tick it got.
		tr = &stubTransport{status: http.StatusBadRequest, record: true}
		e = newRetryExporter(t, tr, Config{Interval: interval})
		ctx, cancel = context.WithCancel(t.Context())
		var calls int
		go func() {
			_ = e.Run(ctx, func(error) {
				if calls++; calls == 1 {
					time.Sleep(interval + 5*time.Second)
				}
			})
		}()
		time.Sleep(3 * interval)
		cancel()
		synctest.Wait()
		tr.mu.Lock()
		defer tr.mu.Unlock()
		if len(tr.left) < 2 || tr.left[0] != interval || tr.left[1] != interval {
			t.Errorf("requests had %v left before their deadlines, want %v", tr.left, interval)
		}
	})
}

// TestRunRetryAfter checks that Run waits for the time the Retry-After
// header of a retryable failure asked for, up to the interval or 30
// seconds, whichever is longer, or skips the exports due before it and
// reports that. A far HTTP date is capped too, and the header of a
// response that isn't retried is ignored.
func TestRunRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second
		far := time.Now().AddDate(300, 0, 0).UTC().Format(http.TimeFormat)
		for _, tc := range []struct {
			status  int
			retry   string
			want    time.Duration
			skipped int
		}{
			{429, "15", 15 * time.Second, 0},
			{503, "25", 25 * time.Second, 1},
			{429, "35", 30 * time.Second, 2},
			{502, far, 30 * time.Second, 2},
			{400, "15", interval, 0},
		} {
			start := time.Now()
			s := &scripted{statuses: []int{tc.status, 200}, retry: tc.retry}
			e := newRetryExporter(t, s, Config{Interval: interval, Timeout: time.Second, ExportAtStart: true})
			ctx, cancel := context.WithCancel(t.Context())
			errs := make(chan error, 10)
			go func() { _ = e.Run(ctx, func(err error) { errs <- err }) }()
			for s.requests() < 2 {
				time.Sleep(time.Second)
			}
			cancel()
			synctest.Wait()
			if got := s.waits(); len(got) != 1 || got[0] != tc.want {
				t.Errorf("%d with Retry-After %s: waits %v, want %v", tc.status, tc.retry, got, tc.want)
			}
			if se, ok := errors.AsType[*StatusError](<-errs); !ok || se.StatusCode != tc.status {
				t.Errorf("%d with Retry-After %s: got %v, want the %d", tc.status, tc.retry, se, tc.status)
			}
			close(errs)
			var skipped []string
			for err := range errs {
				skipped = append(skipped, err.Error())
			}
			var want []string
			for range tc.skipped {
				want = append(want, "notch: otlp: export skipped, since the endpoint asked to wait until "+start.Add(tc.want).UTC().Format(time.RFC3339))
			}
			if !slices.Equal(skipped, want) {
				t.Errorf("%d with Retry-After %s: then %q, want %q", tc.status, tc.retry, skipped, want)
			}
		}

		// A request that succeeds clears the time to wait for.
		s := &scripted{statuses: []int{503, 200}, retry: "25"}
		e := newRetryExporter(t, s, Config{Interval: interval, Timeout: time.Second})
		for range 2 {
			_ = e.Export(t.Context())
		}
		ctx, cancel := context.WithCancel(t.Context())
		errs := make(chan error, 10)
		go func() { _ = e.Run(ctx, func(err error) { errs <- err }) }()
		time.Sleep(interval)
		synctest.Wait()
		cancel()
		synctest.Wait()
		if n := s.requests(); n != 3 || len(errs) != 0 {
			t.Errorf("%d requests and %d errors, want 3 requests without errors", n, len(errs))
		}

		// Run stops waiting once its context is done, without exporting.
		s = &scripted{statuses: []int{429}, retry: "15"}
		e = newRetryExporter(t, s, Config{Interval: interval, Timeout: time.Second, ExportAtStart: true})
		ctx, cancel = context.WithCancel(t.Context())
		errs = make(chan error, 10)
		done := make(chan error)
		go func() { done <- e.Run(ctx, func(err error) { errs <- err }) }()
		time.Sleep(interval + time.Second)
		cancel()
		if err := <-done; err != nil || s.requests() != 1 || len(errs) != 1 {
			t.Errorf("Run: %v after %d requests and %d errors, want 1 request and its 429", err, s.requests(), len(errs))
		}
	})
}

func TestBackoffDelay(t *testing.T) {
	for attempt := 1; attempt < 100; attempt++ {
		want := maxBackoff
		if attempt < 6 {
			want = firstBackoff << (attempt - 1)
		}
		for range 20 {
			if d := backoffDelay(attempt); d < want/2 || d >= want*3/2 {
				t.Fatalf("attempt %d: delay %v, want from %v to %v", attempt, d, want/2, want*3/2)
			}
		}
	}
}

func TestTransient(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&url.Error{Op: "Post", URL: "http://x", Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}, true},
		{&url.Error{Op: "Post", URL: "http://x", Err: io.EOF}, true},
		{fmt.Errorf("notch: otlp: %w", io.ErrUnexpectedEOF), true},
		{&url.Error{Op: "Post", URL: "http://x", Err: context.DeadlineExceeded}, true},
		{&url.Error{Op: "Post", URL: "http://x", Err: &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}}, false},
		{&url.Error{Op: "Post", URL: "https://x", Err: &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")}}, false},
		{&url.Error{Op: "Post", URL: "https://x", Err: &net.OpError{Op: "proxyconnect", Net: "tcp", Err: &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")}}}, false},
		{&url.Error{Op: "Post", URL: "http://x", Err: errors.New("stopped after 10 redirects")}, false},
		{errors.New("other"), false},
		{&url.Error{Op: "Post", URL: "http://x"}, false},
		// The errors of net/http's HTTP/2 client, whose types aren't
		// exported, by their messages.
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New(`http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=NO_ERROR, debug=""`)}, true},
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New("http2: Transport received Server's graceful shutdown GOAWAY")}, true},
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New("stream error: stream ID 3; REFUSED_STREAM; received from peer")}, true},
		{errors.Join(errors.New("x"), errors.New("stream error: stream ID 3; CANCEL; received from peer")), true},
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New("stream error: stream ID 3; PROTOCOL_ERROR; received from peer")}, false},
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New("stream error: stream ID 3; INTERNAL_ERROR")}, false},
		{&url.Error{Op: "Post", URL: "https://x", Err: errors.New("http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM")}, false},
	} {
		if got := transient(tc.err); got != tc.want {
			t.Errorf("transient(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// h2Server serves HTTP/2 by hand, so it can end requests as a server that
// stops or restarts does: each request ends with the next of its actions,
// "goaway", a GOAWAY that lets the request finish, then a closed
// connection, "reset", a reset of its stream with INTERNAL_ERROR, or a 200
// response.
type h2Server struct {
	mu      sync.Mutex
	actions []string
}

func (s *h2Server) serve(_ *http.Server, c *tls.Conn, _ http.Handler) {
	defer c.Close()
	write := func(typ, flags byte, stream uint32, payload ...byte) {
		h := append([]byte{byte(len(payload) >> 16), byte(len(payload) >> 8), byte(len(payload)), typ, flags}, 0, 0, 0, 0)
		binary.BigEndian.PutUint32(h[5:], stream)
		_, _ = c.Write(append(h, payload...))
	}
	// The client's preface, then the frames of its requests.
	if _, err := io.ReadFull(c, make([]byte, 24)); err != nil {
		return
	}
	write(0x4, 0, 0) // SETTINGS
	for {
		var h [9]byte
		if _, err := io.ReadFull(c, h[:]); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, c, int64(h[0])<<16|int64(h[1])<<8|int64(h[2])); err != nil {
			return
		}
		typ, flags, stream := h[3], h[4], binary.BigEndian.Uint32(h[5:])&(1<<31-1)
		switch {
		case typ == 0x4 && flags&0x1 == 0: // SETTINGS, acknowledged
			write(0x4, 0x1, 0)
		case typ <= 0x1 && flags&0x1 != 0: // DATA or HEADERS that end a request
			s.mu.Lock()
			action := s.actions[0]
			s.actions = s.actions[1:]
			s.mu.Unlock()
			switch action {
			case "goaway":
				write(0x7, 0, 0, binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, stream), 0)...)
				return
			case "reset":
				write(0x3, 0, stream, 0, 0, 0, 0x2)
			default:
				// HEADERS that end the stream, with :status 200 from HPACK's
				// static table.
				write(0x1, 0x5, stream, 0x88)
			}
		}
	}
}

// TestTransientHTTP2 checks that a request an HTTP/2 server answers with a
// GOAWAY and a closed connection, or with a reset of its stream, can be
// retried, as when a Collector behind a load balancer restarts.
func TestTransientHTTP2(t *testing.T) {
	h2 := &h2Server{actions: []string{"reset", "goaway", "ok"}}
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	srv.EnableHTTP2 = true
	srv.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){"h2": h2.serve}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	e := mustExporter(t, r, Config{Endpoint: srv.URL + "/v1/metrics", Client: srv.Client()})
	body := e.AppendRequest(nil)
	for _, want := range []string{"stream error: stream ID 1; INTERNAL_ERROR; received from peer", "http2: server sent GOAWAY and closed the connection; LastStreamID=3"} {
		if retry, _, err := e.send(t.Context(), body); !retry || !strings.Contains(fmt.Sprint(err), want) {
			t.Errorf("got %v, retry %v, want %s to be retried", err, retry, want)
		}
	}
	if _, _, err := e.send(t.Context(), body); err != nil {
		t.Error(err)
	}
}
