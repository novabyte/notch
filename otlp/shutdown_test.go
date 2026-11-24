// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

// runExporter starts e.Run until the end of the test, and returns a
// channel closed when it returns and a counter of the errors it passed
// on.
func runExporter(t *testing.T, e *Exporter) (<-chan struct{}, *atomic.Int64) {
	done := make(chan struct{})
	var errs atomic.Int64
	go func() {
		e.Run(t.Context(), func(error) { errs.Add(1) })
		close(done)
	}()
	return done, &errs
}

// waitFor waits up to 5 seconds for cond.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// TestShutdown checks that Shutdown stops Run, exports the latest values,
// and that the exporter does nothing after it.
func TestShutdown(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	c.Inc()
	rc, url := newReceiver(t)
	e := mustExporter(t, r, Config{Endpoint: url, Interval: time.Hour})
	done, errs := runExporter(t, e)
	c.Inc()
	if err := e.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run didn't return after Shutdown")
	}
	reqs, _ := rc.requests(t)
	if len(reqs) != 1 || reqs[0].metrics[0].points[0].value != "int 2" {
		t.Errorf("requests %+v, want one with c_total 2", reqs)
	}

	if err := e.Export(t.Context()); !errors.Is(err, ErrShutdown) {
		t.Errorf("Export after Shutdown: %v", err)
	}
	if err := e.Shutdown(t.Context()); !errors.Is(err, ErrShutdown) {
		t.Errorf("Shutdown after Shutdown: %v", err)
	}
	if err := e.Run(t.Context(), func(error) { errs.Add(1) }); !errors.Is(err, ErrShutdown) {
		t.Errorf("Run after Shutdown: %v", err)
	}
	if n := rc.count(); n != 1 {
		t.Errorf("%d requests, want 1", n)
	}
	if n := errs.Load(); n != 0 {
		t.Errorf("Run reported %d errors", n)
	}
}

// TestRunConcurrent checks that Run returns ErrRunning at once, without
// exporting, while another Run of the exporter runs, and runs again once
// that one returned.
func TestRunConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 10 * time.Second
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		rc := &receiver{ctype: protobufContentType}
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, Interval: interval, ExportAtStart: true})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- e.Run(ctx, nil) }()
		synctest.Wait()
		start := time.Now()
		if err := e.Run(t.Context(), nil); !errors.Is(err, ErrRunning) || time.Since(start) != 0 {
			t.Errorf("second Run: %v after %v, want ErrRunning at once", err, time.Since(start))
		}
		time.Sleep(interval + time.Second)
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
		if n := rc.count(); n != 2 {
			t.Errorf("%d requests, want the first Run's 2", n)
		}
		ctx, cancel = context.WithCancel(t.Context())
		go func() { done <- e.Run(ctx, nil) }()
		synctest.Wait()
		cancel()
		if err := <-done; err != nil || rc.count() != 3 {
			t.Errorf("Run after Run: %v, %d requests, want its export at start", err, rc.count())
		}
	})
}

// TestShutdownCancelsRun checks that Shutdown ends at once an export of
// Run that waits to retry, without Run reporting it, and that its own
// export goes with the same values. Run's export is its export at start.
func TestShutdownCancelsRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		rc := &receiver{ctype: protobufContentType, status: http.StatusServiceUnavailable, retry: "3600"}
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, Interval: 2 * time.Hour, Timeout: 2 * time.Hour, ExportAtStart: true, Temporality: Delta})
		done, errs := runExporter(t, e)
		synctest.Wait()
		if n := rc.count(); n != 1 {
			t.Fatalf("%d requests, want the first export's", n)
		}

		rc.mu.Lock()
		rc.status, rc.retry = 0, ""
		rc.mu.Unlock()
		start := time.Now()
		if err := e.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != 0 {
			t.Errorf("Shutdown took %v", d)
		}
		<-done
		reqs, _ := rc.requests(t)
		if len(reqs) != 2 || reqs[1].metrics[0].points[0].value != "int 1" {
			t.Errorf("requests %+v, want the delta 1 again", reqs)
		}
		if n := errs.Load(); n != 0 {
			t.Errorf("Run reported %d errors", n)
		}
	})
}

// TestShutdownWaitsForExport checks that Shutdown waits for an export in
// progress, and that an Export waiting for it too finds the exporter shut
// down once it's its turn, before Shutdown exports.
func TestShutdownWaitsForExport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		rc := &receiver{ctype: protobufContentType}
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}})
		e.sem <- struct{}{}
		exported := make(chan error, 1)
		go func() { exported <- e.Export(t.Context()) }()
		synctest.Wait()
		shut := make(chan error, 1)
		go func() { shut <- e.Shutdown(t.Context()) }()
		synctest.Wait()
		<-e.sem
		if err := <-exported; !errors.Is(err, ErrShutdown) {
			t.Errorf("Export: %v, want ErrShutdown", err)
		}
		if err := <-shut; err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if n := rc.count(); n != 1 {
			t.Errorf("%d requests, want Shutdown's", n)
		}
	})
}

// TestShutdownContext checks that Shutdown stops waiting for an export in
// progress when its context is done, without exporting or ending that
// export, and that Export stops waiting likewise.
func TestShutdownContext(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	var n atomic.Int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		n.Add(1)
		<-release
	}))
	t.Cleanup(srv.Close)
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	e := mustExporter(t, r, Config{Endpoint: srv.URL})
	exported := make(chan error, 1)
	go func() { exported <- e.Export(t.Context()) }()
	waitFor(t, "the export", func() bool { return n.Load() == 1 })

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := e.Export(ctx); !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "notch: otlp: ") {
		t.Errorf("Export: %v, want context.Canceled", err)
	}
	if err := e.Shutdown(ctx); !errors.Is(err, context.Canceled) || !strings.HasPrefix(err.Error(), "notch: otlp: ") {
		t.Errorf("Shutdown: %v, want context.Canceled", err)
	}
	unblock()
	if err := <-exported; err != nil {
		t.Errorf("the export in progress: %v", err)
	}
	if got := n.Load(); got != 1 {
		t.Errorf("%d requests, want 1", got)
	}
	if err := e.Export(t.Context()); !errors.Is(err, ErrShutdown) {
		t.Errorf("Export after Shutdown: %v", err)
	}
}

// reused reports whether a request of client to url reused a connection.
func reused(t *testing.T, client *http.Client, url string) bool {
	t.Helper()
	var got bool
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { got = info.Reused }}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return got
}

// TestShutdownIdleConnections checks that Shutdown closes the idle
// connections of the client NewExporter made, and not those of
// Config.Client.
func TestShutdownIdleConnections(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	_, _, url, files := newTLSReceiver(t)
	own, err := newExporter(r, Config{}, envOf(t, map[string]string{
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT":   url,
		"OTEL_EXPORTER_OTLP_CERTIFICATE":        files.server,
		"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": files.clientCert,
		"OTEL_EXPORTER_OTLP_CLIENT_KEY":         files.clientKey,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if own.transport == nil {
		t.Fatal("the exporter made no client of its own")
	}
	client := &http.Client{Transport: own.transport.Clone()}
	given := mustExporter(t, r, Config{Endpoint: url, Client: client})
	for _, e := range []*Exporter{own, given} {
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := e.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if reused(t, own.client, url) {
		t.Error("Shutdown left an idle connection of its own client")
	}
	if !reused(t, client, url) {
		t.Error("Shutdown closed an idle connection of Config.Client")
	}
}

// TestExportAtStart checks that without Config.ExportAtStart, Run exports
// an interval after it starts, and not as it starts, which
// TestShutdownCancelsRun checks with it.
func TestExportAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = 50 * time.Second
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		var at []time.Time
		tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			at = append(at, time.Now())
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
		})
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: tr}, Interval: interval})
		start := time.Now()
		done, _ := runExporter(t, e)
		time.Sleep(interval + time.Second)
		if err := e.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		<-done
		if len(at) != 2 || at[0].Sub(start) != interval {
			t.Errorf("exports at %v, want one an interval of %v after the start, then Shutdown's", at, interval)
		}
	})
}

// slowReceiver is a receiver that adds up the counter values it gets and
// takes delay to answer, unless the request is canceled first.
type slowReceiver struct {
	t        *testing.T
	delay    time.Duration
	mu       sync.Mutex
	total    int64
	requests int
}

func (rc *slowReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	var v int64
	if _, err := fmt.Sscanf(decodeRequest(rc.t, b).metrics[0].points[0].value, "int %d", &v); err != nil {
		rc.t.Error(err)
	}
	rc.mu.Lock()
	rc.total += v
	rc.requests++
	rc.mu.Unlock()
	select {
	case <-time.After(rc.delay):
	case <-r.Context().Done():
	}
}

// TestShutdownRunInFlight checks that Shutdown lets a request of Run in
// flight end, so its deltas aren't sent again, and that once Shutdown's
// context is done, it cancels that request and returns without exporting.
func TestShutdownRunInFlight(t *testing.T) {
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		requests int
	}{
		{"waits", time.Minute, 2},
		{"canceled", time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := notch.NewRegistry()
				notch.Must(r.Scope().Counter("c_total", "")).Add(10)
				rc := &slowReceiver{t: t, delay: 5 * time.Second}
				e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, Interval: time.Hour, ExportAtStart: true, Temporality: Delta})
				done, errs := runExporter(t, e)
				synctest.Wait()
				ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
				defer cancel()
				start := time.Now()
				err := e.Shutdown(ctx)
				<-done
				rc.mu.Lock()
				defer rc.mu.Unlock()
				if tc.requests == 1 {
					if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != tc.timeout {
						t.Errorf("Shutdown: %v after %v, want its context's error after %v", err, time.Since(start), tc.timeout)
					}
				} else if err != nil {
					t.Errorf("Shutdown: %v", err)
				}
				if rc.total != 10 || rc.requests != tc.requests {
					t.Errorf("received a total of %d in %d requests, want 10 in %d", rc.total, rc.requests, tc.requests)
				}
				if n := errs.Load(); n != 0 {
					t.Errorf("Run reported %d errors", n)
				}
			})
		})
	}
}

// TestNoRedirects checks that the client NewExporter makes doesn't follow
// redirects, which would send the headers to another host or the request
// as a GET, and that a redirect fails the export with its status.
func TestNoRedirects(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	other, otherURL := newReceiver(t)
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var n atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			n.Add(1)
			target := otherURL
			if req.URL.Path == "/same" {
				target = "/v1/metrics"
			}
			http.Redirect(w, req, target, status)
		}))
		for _, path := range []string{"/other", "/same"} {
			e := mustExporter(t, r, Config{Endpoint: srv.URL + path, Header: http.Header{"X-Api-Key": {"secret"}}})
			err := e.Export(t.Context())
			if se, ok := errors.AsType[*StatusError](err); !ok || se.StatusCode != status {
				t.Errorf("%d to %s: got %v, want the redirect's status", status, path, err)
			}
		}
		srv.Close()
		if got := n.Load(); got != 2 {
			t.Errorf("%d: %d requests, want 2", status, got)
		}
	}
	if n := other.count(); n != 0 {
		t.Errorf("the other host got %d requests", n)
	}
}

// TestRunWarning checks that Run passes a warning of an endpoint that
// accepted every data point to onError, which Export doesn't return.
func TestRunWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		rc := &receiver{ctype: protobufContentType, body: encodeResponse(0, "slow down")}
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, Interval: time.Hour, ExportAtStart: true})
		if err := e.Export(t.Context()); err != nil {
			t.Errorf("Export: %v", err)
		}
		errs := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		go e.Run(ctx, func(err error) { errs <- err })
		if ps, ok := errors.AsType[*PartialSuccessError](<-errs); !ok || *ps != (PartialSuccessError{Message: "slow down"}) {
			t.Errorf("Run passed on %v, want the warning", ps)
		}
		cancel()
		synctest.Wait()
	})
}
