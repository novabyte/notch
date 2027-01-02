// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/wire"
)

// receiver is an OTLP/HTTP endpoint that records the requests it gets,
// as they come, and answers with status and body. requests decodes them.
type receiver struct {
	mu     sync.Mutex
	bodies [][]byte
	header []http.Header
	errs   []error
	status int
	ctype  string
	body   []byte
	retry  string
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, err := io.ReadAll(r.Body)
	rc.mu.Lock()
	rc.bodies = append(rc.bodies, b)
	rc.header = append(rc.header, r.Header.Clone())
	rc.errs = append(rc.errs, err)
	status, ctype, resBody, retry := rc.status, rc.ctype, rc.body, rc.retry
	rc.mu.Unlock()
	if ctype != "" {
		w.Header().Set("Content-Type", ctype)
	}
	if retry != "" {
		w.Header().Set("Retry-After", retry)
	}
	if status != 0 {
		w.WriteHeader(status)
	}
	_, _ = w.Write(resBody)
}

// requests decodes the requests the receiver got, and returns them with
// their headers.
func (rc *receiver) requests(t *testing.T) ([]request, []http.Header) {
	t.Helper()
	rc.mu.Lock()
	bodies, headers, errs := slices.Clone(rc.bodies), slices.Clone(rc.header), slices.Clone(rc.errs)
	rc.mu.Unlock()
	reqs := make([]request, len(bodies))
	for i, b := range bodies {
		if errs[i] != nil {
			t.Fatalf("request %d: reading the body: %v", i, errs[i])
		}
		reqs[i] = decodeBody(t, headers[i], b)
	}
	return reqs, headers
}

// count returns the number of requests the receiver got.
func (rc *receiver) count() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return len(rc.bodies)
}

func newReceiver(t *testing.T) (*receiver, string) {
	t.Helper()
	rc := &receiver{ctype: protobufContentType}
	srv := httptest.NewServer(rc)
	t.Cleanup(srv.Close)
	return rc, srv.URL + "/v1/metrics"
}

// decodeBody decodes b, the body of a request with the header h, in the
// compression and encoding h names.
func decodeBody(t *testing.T, h http.Header, b []byte) request {
	t.Helper()
	if h.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			t.Fatalf("gzip: %v", err)
		}
		if b, err = io.ReadAll(zr); err != nil {
			t.Fatalf("gzip: %v", err)
		}
	}
	return decodeRequest(t, b)
}

// mustExporter returns an exporter of r configured by cfg.
func mustExporter(t testing.TB, r *notch.Registry, cfg Config) *Exporter {
	t.Helper()
	e, err := NewExporter(r, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// checkExportErr checks that err is nil if want is, and otherwise that it
// is or wraps a *PartialSuccessError or *StatusError equal to want.
func checkExportErr(t *testing.T, err, want error) {
	t.Helper()
	switch want := want.(type) {
	case nil:
		if err != nil {
			t.Errorf("got %v, want no error", err)
		}
	case *PartialSuccessError:
		if got, ok := errors.AsType[*PartialSuccessError](err); !ok || *got != *want {
			t.Errorf("got %v, want %v", err, want)
		}
	case *StatusError:
		if got, ok := errors.AsType[*StatusError](err); !ok || *got != *want {
			t.Errorf("got %#v, want %#v", err, want)
		}
	default:
		t.Fatalf("unexpected error %T", want)
	}
}

// TestExport checks the requests of OTLP/HTTP, with and without gzip:
// their headers, which replace a Content-Type and a Content-Encoding of
// Config.Header, name the exporter and its version in the User-Agent and
// leave out the Idempotency-Key that makes them idempotent, and their
// resource and point.
func TestExport(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().CounterVec("c_total", "Count.", []string{"k"})).With("a").Add(2)
	for _, tc := range []struct {
		name        string
		compression Compression
		gzip        bool
	}{
		{"Plain", CompressionNone, false},
		{"Gzip", CompressionGzip, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc, url := newReceiver(t)
			e := mustExporter(t, r, Config{
				Endpoint:    url,
				Compression: tc.compression,
				Header:      http.Header{"Authorization": {"Bearer x"}, "Content-Type": {"text/plain"}, "Content-Encoding": {"br"}},
				Resource:    map[string]string{"service.name": "svc"},
			})
			if err := e.Export(t.Context()); err != nil {
				t.Fatal(err)
			}
			reqs, headers := rc.requests(t)
			if len(reqs) != 1 {
				t.Fatalf("%d requests, want 1", len(reqs))
			}
			encoding := ""
			if tc.gzip {
				encoding = "gzip"
			}
			h := headers[0]
			if _, ok := h["Idempotency-Key"]; ok || h.Get("Content-Type") != protobufContentType || h.Get("Authorization") != "Bearer x" || h.Get("Content-Encoding") != encoding {
				t.Errorf("headers %v, want Content-Type %s, Content-Encoding %q and no Idempotency-Key", h, protobufContentType, encoding)
			}
			if ua := h.Get("User-Agent"); ua != userAgent(moduleVersion()) || !strings.HasPrefix(ua, "novabyte-notch-otlp") {
				t.Errorf("User-Agent %q", ua)
			}
			req := reqs[0]
			if got := req.render(); len(req.resource) != 1 || req.resource[0] != "service.name=svc" || len(req.metrics) != 1 || len(req.metrics[0].points) != 1 ||
				!strings.Contains(got, "c_total sum temporality=2 monotonic \"Count.\"\n  {k=a} start=") || !strings.HasSuffix(got, " int 2\n") {
				t.Fatalf("got:\n%s", got)
			}
			p := req.metrics[0].points[0]
			if now := uint64(time.Now().UnixNano()); p.start == 0 || p.start > p.time || p.time > now {
				t.Errorf("start %d, time %d, now %d", p.start, p.time, now)
			}
		})
	}
}

func TestExportNothing(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().CounterVec("c_total", "", []string{"a"}))
	rc, url := newReceiver(t)
	e := mustExporter(t, r, Config{Endpoint: url})
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := rc.count(); n != 0 {
		t.Errorf("%d requests without series, want 0", n)
	}
}

// TestExportErrors checks the errors of responses in protobuf and plain
// text, including strict validation of 2xx content type and protobuf.
func TestExportErrors(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	partial := encodeResponse(3, "bad points")
	warning := encodeResponse(0, "slow down")
	status := wire.AppendString(wire.AppendVarint(nil, 1, 3), 2, "invalid metric")

	for _, tc := range []struct {
		name     string
		status   int
		ctype    string
		body     string
		retry    string
		want     error
		wantErr  string
		wantWarn string
	}{
		{"empty success", 200, protobufContentType, "", "", nil, "", ""},
		{"no content", 204, "", "", "", nil, "", ""},
		{"garbage success", 200, protobufContentType, "\xff", "", nil, "notch: otlp: invalid protobuf response", ""},
		{"html login page", 200, "text/html; charset=utf-8", "<html>login</html>", "", nil, `notch: otlp: unexpected response content type "text/html; charset=utf-8"`, ""},
		{"partial success", 200, protobufContentType, string(partial), "", &PartialSuccessError{Rejected: 3, Message: "bad points"}, "", ""},
		// A warning without rejected data points isn't an error; it's passed to OnWarning.
		{"warning", 200, protobufContentType + "; charset=binary", string(warning), "", nil, "", "slow down"},
		{"bad request", 400, protobufContentType, string(status), "", &StatusError{StatusCode: 400, Message: "invalid metric"}, "", ""},
		{"bad request without a status", 400, protobufContentType, " upstream down\n", "", &StatusError{StatusCode: 400, Message: "upstream down"}, "", ""},
		// The Retry-After delay is longer than the timeout, so the 503
		// isn't retried.
		{"unavailable", 503, "text/plain", " overloaded\n", "7", &StatusError{StatusCode: 503, Message: "overloaded", RetryAfter: 7 * time.Second}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc, url := newReceiver(t)
			rc.status, rc.ctype, rc.body, rc.retry = tc.status, tc.ctype, []byte(tc.body), tc.retry
			var gotWarn string
			e := mustExporter(t, r, Config{
				Endpoint:  url,
				Timeout:   5 * time.Second,
				OnWarning: func(msg string) { gotWarn = msg },
			})
			err := e.Export(t.Context())
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Errorf("got %v, want %q", err, tc.wantErr)
				}
			} else {
				checkExportErr(t, err, tc.want)
			}
			if gotWarn != tc.wantWarn {
				t.Errorf("warning = %q, want %q", gotWarn, tc.wantWarn)
			}
			if n := rc.count(); n != 1 {
				t.Errorf("%d requests, want 1", n)
			}
		})
	}
}

// cutShort is a response body that ends early, before its length.
type cutShort struct{ io.Reader }

func (cutShort) Close() error { return nil }

func (b cutShort) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// TestExportCutShort checks that a cut-short 503 is retried, while a
// cut-short 200 fails without retrying (since the server already accepted
// the request and a truncated body may hide a PartialSuccess).
func TestExportCutShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		c := notch.Must(r.Scope().Counter("c_total", ""))
		var bodies [][]byte
		var headers []http.Header
		tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			bodies = append(bodies, b)
			headers = append(headers, req.Header.Clone())
			status := http.StatusOK
			if len(bodies) == 1 {
				status = http.StatusServiceUnavailable
			}
			// The start of a partial success.
			body := cutShort{bytes.NewReader(encodeResponse(1, "rejected")[:4])}
			return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {protobufContentType}}, Body: body, ContentLength: 100, Request: req}, nil
		})
		e := mustExporter(t, r, Config{Transport: tr})
		c.Add(5)
		err := e.Export(t.Context())
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("got %v, want error wrapping io.ErrUnexpectedEOF", err)
		}
		if re, ok := errors.AsType[*RetryError](err); !ok || re.Attempts != 2 {
			t.Fatalf("got %#v, want *RetryError with 2 attempts (retried 503, did not retry truncated 200)", err)
		}
		var values []string
		for i, b := range bodies {
			values = append(values, decodeBody(t, headers[i], b).metrics[0].points[0].value)
		}
		if want := []string{"int 5", "int 5"}; !slices.Equal(values, want) {
			t.Errorf("sent %q, want %q", values, want)
		}
	})
}

// TestExportPanic checks that a func that panics during an export panics
// in Export, whose caller may recover, and that Run passes the panic to
// onError instead, wrapping an error, and that neither keeps the exporter
// from encoding and exporting.
type panicTransport struct {
	panics *atomic.Value
	next   http.RoundTripper
}

func (pt panicTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if p := pt.panics.Load().([]any); len(p) > 0 {
		pt.panics.Store(p[1:])
		panic(p[0])
	}
	return pt.next.RoundTrip(req)
}

func TestExportPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		errBang := errors.New("bang")
		var panics atomic.Value
		panics.Store([]any{"boom", "boom", errBang})
		if _, err := r.Scope().GaugeFunc("g", "", func(context.Context) float64 { return 1 }); err != nil {
			t.Fatal(err)
		}
		rc := &receiver{ctype: protobufContentType}
		tr := panicTransport{panics: &panics, next: memTransport{rc}}
		e := mustExporter(t, r, Config{Transport: tr, Interval: time.Minute})
		func() {
			defer func() {
				if recover() == nil {
					t.Error("Export didn't panic")
				}
			}()
			_ = e.Export(t.Context())
		}()

		errs := make(chan error, 10)
		ctx, cancel := context.WithCancel(t.Context())
		go e.Run(ctx, func(err error) { errs <- err })
		if err := <-errs; err == nil || err.Error() != "notch: otlp: export panicked: boom" {
			t.Errorf("Run passed on %v, want the panic", err)
		}
		if err := <-errs; !errors.Is(err, errBang) || err.Error() != "notch: otlp: export panicked: bang" {
			t.Errorf("Run passed on %v, want the panic wrapping its error", err)
		}
		_, _ = e.AppendRequest(t.Context(), nil)
		time.Sleep(time.Minute + time.Second)
		cancel()
		synctest.Wait()
		if n := rc.count(); n != 1 || len(errs) != 0 {
			t.Errorf("%d requests and %d more errors, want 1 request", n, len(errs))
		}
	})
}

// heldTransport answers every request with an empty 200 response at once,
// and keeps its body to read later, as a transport may read and close it
// after the response.
type heldTransport struct {
	mu     sync.Mutex
	bodies []io.ReadCloser
}

func (tr *heldTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.mu.Lock()
	tr.bodies = append(tr.bodies, req.Body)
	tr.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// TestExportBodyReuse checks that an export doesn't overwrite the body of
// an earlier request that the transport hasn't closed, and that once it's
// closed, the exporter reuses its buffers.
func TestExportBodyReuse(t *testing.T) {
	for _, compression := range []Compression{CompressionNone, CompressionGzip} {
		t.Run(compression.String(), func(t *testing.T) {
			r := notch.NewRegistry()
			c := notch.Must(r.Scope().Counter("c_total", ""))
			tr := &heldTransport{}
			e := mustExporter(t, r, Config{Compression: compression, Transport: tr})
			var bufs []*byte
			for range 3 {
				c.Inc()
				if err := e.Export(t.Context()); err != nil {
					t.Fatal(err)
				}
				bufs = append(bufs, &e.buf[0])
				if len(tr.bodies) == 2 {
					for i, body := range tr.bodies {
						b, err := io.ReadAll(body)
						if err != nil {
							t.Fatal(err)
						}
						if got, want := decodeBody(t, e.header, b).metrics[0].points[0].value, []string{"int 1", "int 2"}[i]; got != want {
							t.Errorf("body %d: %s, want %s", i, got, want)
						}
						_ = body.Close()
					}
				}
			}
			if bufs[0] == bufs[1] || bufs[1] != bufs[2] {
				t.Error("the buffers of a body the transport kept were reused, or those of closed ones weren't")
			}
		})
	}
}

type rawRoundTripFunc func(*http.Request) (*http.Response, error)

func (f rawRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type blockingWriter struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	var sum byte
	for _, b := range p {
		sum ^= b
	}
	_ = sum
	return len(p), nil
}

// TestExportBodyConcurrentCloseRead checks that closing a request body
// while a transport goroutine is concurrently copying it through io.Copy
// or reading it does not race with the next export reusing the exporter's
// buffers.
func TestExportBodyConcurrentCloseRead(t *testing.T) {
	for _, compression := range []Compression{CompressionNone, CompressionGzip} {
		t.Run(compression.String(), func(t *testing.T) {
			r := notch.NewRegistry()
			c := notch.Must(r.Scope().Counter("c_total", ""))
			var wg sync.WaitGroup
			var releases []chan struct{}
			tr := rawRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				bw := &blockingWriter{started: make(chan struct{}), release: make(chan struct{})}
				releases = append(releases, bw.release)
				wg.Go(func() {
					_, _ = io.Copy(bw, req.Body)
				})
				<-bw.started
				// Close while io.Copy's writer is blocked, then return so
				// the next Export runs while the blocked writer still holds
				// the slice passed to Write.
				_ = req.Body.Close()
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
			})
			e := mustExporter(t, r, Config{Compression: compression, Transport: tr})
			for range 5 {
				c.Inc()
				if err := e.Export(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			for _, ch := range releases {
				close(ch)
			}
			wg.Wait()
		})
	}

	// Also stress direct concurrent Read and Close on requestBody while the
	// next export checks open and overwrites the buffer.
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	var wg sync.WaitGroup
	tr := rawRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		wg.Go(func() {
			var buf [16]byte
			for {
				if _, err := req.Body.Read(buf[:]); err != nil {
					return
				}
			}
		})
		_ = req.Body.Close()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
	})
	e := mustExporter(t, r, Config{Transport: tr})
	for range 50 {
		c.Inc()
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

// TestBuildVersion checks the version of the instrumentation scope, and
// the User-Agent with it, for the ways a program can build with this
// module.
func TestBuildVersion(t *testing.T) {
	app := debug.Module{Path: "example.com/app", Version: "(devel)"}
	for _, tc := range []struct {
		name, want, agent string
		bi                debug.BuildInfo
	}{
		{"main module", "v0.3.0", "novabyte-notch-otlp/0.3.0", debug.BuildInfo{Main: debug.Module{Path: modulePath, Version: "v0.3.0"}}},
		{"devel main module", "", "novabyte-notch-otlp", debug.BuildInfo{Main: debug.Module{Path: modulePath, Version: "(devel)"}}},
		{"dependency replaced by a module version", "v0.5.0", "novabyte-notch-otlp/0.5.0", debug.BuildInfo{Main: app, Deps: []*debug.Module{
			{Path: "example.com/other", Version: "v1.0.0"},
			{Path: modulePath, Version: "v0.0.0", Replace: &debug.Module{Path: "example.com/fork/metrics", Version: "v0.5.0"}},
		}}},
		{"not a dependency, but another module's replacement", "", "novabyte-notch-otlp", debug.BuildInfo{Main: app, Deps: []*debug.Module{
			{Path: "example.com/other", Version: "v1.0.0", Replace: &debug.Module{Path: modulePath, Version: "v9.9.9"}},
		}}},
	} {
		got := buildVersion(&tc.bi)
		if agent := userAgent(got); got != tc.want || agent != tc.agent {
			t.Errorf("%s: version %q and User-Agent %q, want %q and %q", tc.name, got, agent, tc.want, tc.agent)
		}
	}
}

// TestNewExporterInvalid checks the errors of a nil registry and of
// invalid fields of Config, without showing the password or query values
// of an endpoint or the values of headers.
func TestNewExporterInvalid(t *testing.T) {
	r := notch.NewRegistry()
	for _, tc := range []struct {
		name string
		cfg  Config
		want string
	}{
		{"endpoint without a scheme", Config{Endpoint: "localhost:4318"}, `OTLP endpoint "localhost:4318"`},
		{"ftp endpoint", Config{Endpoint: "ftp://localhost/v1/metrics"}, `OTLP endpoint "ftp://localhost/v1/metrics"`},
		{"endpoint without a host", Config{Endpoint: "http:///v1/metrics"}, `OTLP endpoint "http:///v1/metrics"`},
		{"endpoint with a password", Config{Endpoint: "ftp://user:secret@localhost/v1/metrics"}, `OTLP endpoint "ftp://xxxxx@localhost/v1/metrics"`},
		{"endpoint with a password that doesn't parse", Config{Endpoint: "http://user:secret#x@localhost/v1/metrics"}, `OTLP endpoint "http://xxxxx@localhost/v1/metrics"`},
		{"endpoint with a query", Config{Endpoint: "ftp://localhost/v1/metrics?api_key=secret"}, `OTLP endpoint "ftp://localhost/v1/metrics?api_key=xxxxx"`},
		{"negative timeout", Config{Timeout: -1}, "OTLP timeout -1ns"},
		{"negative interval", Config{Interval: -time.Second}, "OTLP interval -1s"},
		{"negative timeout and interval", Config{Timeout: -time.Second, Interval: -time.Second}, "OTLP timeout -1s"},
		{"negative maximum request size", Config{MaxRequestSize: -1}, "OTLP maximum request size -1"},
		{"compression", Config{Compression: CompressionNone + 1}, "OTLP compression Compression(2)"},
		{"header name with a value", Config{Header: http.Header{"Authorization: Bearer secret": {"x"}}}, `OTLP header name "Authorization..."`},
		{"empty header name", Config{Header: http.Header{"": {"secret"}}}, `OTLP header name ""`},
		{"header value", Config{Header: http.Header{"X-Token": {"ok", "secret\r\nX-Other: 1"}}}, `OTLP header "X-Token" has an invalid value`},
		{"non-ASCII header value", Config{Header: http.Header{"X-Token": {"café"}}}, `OTLP header "X-Token" has an invalid value`},
		{"empty resource key", Config{Resource: map[string]string{"": "v"}}, `OTLP resource key ""`},
		{"invalid utf8 resource key", Config{Resource: map[string]string{"a\xff": "v"}}, `OTLP resource key "a\xff"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewExporter(r, tc.cfg)
			if want := "notch: invalid: " + tc.want; !errors.Is(err, notch.ErrInvalid) || err.Error() != want {
				t.Errorf("got %v, want %s", err, want)
			}
		})
	}
	if _, err := NewExporter(nil, Config{}); !errors.Is(err, notch.ErrInvalid) || err.Error() != "notch: invalid: nil registry" {
		t.Errorf("nil registry: got %v, want ErrInvalid", err)
	}
}

func TestExportCanceledContext(t *testing.T) {
	r := notch.NewRegistry()
	scraped := 0
	if _, err := r.Scope().GaugeFunc("g", "", func(context.Context) float64 { scraped++; return 1 }); err != nil {
		t.Fatal(err)
	}
	rc := new(receiver)
	e := mustExporter(t, r, Config{
		Transport:     memTransport{rc},
		ExportAtStart: true,
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := e.Export(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Export with canceled ctx: got %v, want context.Canceled", err)
	}
	if err := e.Run(ctx, func(err error) { t.Errorf("unexpected onError: %v", err) }); err != nil {
		t.Errorf("Run with canceled ctx: got %v, want nil", err)
	}
	if scraped != 0 || rc.count() != 0 {
		t.Errorf("scraped=%d requests=%d, want 0, 0", scraped, rc.count())
	}
}

func TestRedactErrorDoesNotMutate(t *testing.T) {
	orig := &url.Error{
		Op:  "Post",
		URL: "https://user:s3cr3t@collector:4318/v1/metrics?api_key=tok",
		Err: errors.New("dial failed"),
	}
	got := redactError(orig)
	if strings.Contains(got.Error(), "s3cr3t") || strings.Contains(got.Error(), "tok") {
		t.Errorf("redacted error leaked credentials: %v", got)
	}
	if orig.URL != "https://user:s3cr3t@collector:4318/v1/metrics?api_key=tok" {
		t.Errorf("redactError mutated original *url.Error URL to %q", orig.URL)
	}
}

// TestExportMaxRequestSize checks that an export whose request is larger
// than Config.MaxRequestSize before compression fails without sending it.
func TestExportMaxRequestSize(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	c.Add(5)
	rc, url := newReceiver(t)
	e := mustExporter(t, r, Config{Endpoint: url, Compression: CompressionGzip, MaxRequestSize: 1})
	raw, err := e.AppendRequest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	size := len(raw)
	err = e.Export(t.Context())
	if want := "notch: otlp: request too large: exceeds 1-byte limit"; !errors.Is(err, ErrRequestTooLarge) || err.Error() != want {
		t.Errorf("got %v, want %s", err, want)
	}
	if n := rc.count(); n != 0 {
		t.Fatalf("%d requests, want none", n)
	}
	e.maxSize = size
	c.Add(1)
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	reqs, _ := rc.requests(t)
	if len(reqs) != 1 || reqs[0].metrics[0].points[0].value != "int 6" {
		t.Errorf("requests %+v, want one with value 6", reqs)
	}
}

// A failed export must stop before the later func.
func TestExportAbortedCollection(t *testing.T) {
	r := notch.NewRegistry(notch.WithMaxLabelValueLength(0))
	a := notch.Must(r.Scope().Counter("a_total", ""))
	b := notch.Must(r.Scope().CounterVec("b_total", "", []string{"key"}))
	z := notch.Must(r.Scope().Counter("z_total", ""))
	calls := 0
	if _, err := r.Scope().GaugeFunc("later", "", func(context.Context) float64 { calls++; return 1 }); err != nil {
		t.Fatal(err)
	}
	rc := new(receiver)
	e := mustExporter(t, r, Config{Transport: memTransport{rc},
		Compression: CompressionGzip, MaxRequestSize: 2048})
	a.Add(3)
	z.Add(4)
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	a.Add(5)
	z.Add(6)
	b.With(strings.Repeat("x", 1<<20)).Inc()
	if err := e.Export(t.Context()); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("oversized export: %v", err)
	}
	if cap(e.buf) > 4096 || cap(e.enc.states.key) > 4096 || len(e.enc.states.series) != 0 {
		t.Fatalf("copied oversized label: buffer %d, scratch %d, states %d", cap(e.buf), cap(e.enc.states.key), len(e.enc.states.series))
	}
	b.Reset()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	remove, err := r.Scope().GaugeFunc("cancel", "", func(context.Context) float64 { cancel(); return 1 })
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Export(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled export: %v", err)
	}
	remove()
	if calls != 1 || rc.count() != 1 {
		t.Fatalf("after aborts: %d calls, %d requests", calls, rc.count())
	}
	a.Inc()
	z.Inc()
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	reqs, _ := rc.requests(t)
	if len(reqs) != 2 || reqs[1].metrics[0].points[0].value != "int 9" || reqs[1].metrics[2].points[0].value != "int 11" {
		t.Fatalf("requests %+v, want cumulative values 9 and 11", reqs)
	}
}

func TestExportSizeStopsWithinFamily(t *testing.T) {
	r := notch.NewRegistry()
	v := notch.Must(r.Scope().CounterVec("v_total", "", []string{"key"}))
	for i := range 500 {
		v.With(strings.Repeat("x", i+1)).Inc()
	}
	rc := new(receiver)
	e := mustExporter(t, r, Config{Transport: memTransport{rc}, MaxRequestSize: 1024})
	if err := e.Export(t.Context()); !errors.Is(err, ErrRequestTooLarge) || rc.count() != 0 {
		t.Fatalf("export: %v, %d requests", err, rc.count())
	}
	if n := e.enc.points; n == 0 || n > 40 {
		t.Fatalf("encoded %d points, want only the start of the family", n)
	}
	if n := len(e.enc.states.series); n != 0 {
		t.Fatalf("aborted export left %d uncommitted states, want 0", n)
	}
	if got, err := e.AppendRequest(t.Context(), nil); err != nil || len(got) <= 1024 {
		t.Fatalf("append unexpectedly limited: len=%d err=%v", len(got), err)
	}
}

func TestExportSizeBoundary(t *testing.T) {
	r := notch.NewRegistry()
	rc := new(receiver)
	e := mustExporter(t, r, Config{Transport: memTransport{rc}, MaxRequestSize: 1})
	if err := e.Export(t.Context()); err != nil {
		t.Fatalf("empty registry: %v", err)
	}
	v := notch.Must(r.Scope().GaugeVec("g", "a\xff\xffb", []string{"key", "absent"}))
	v.With(strings.Repeat("\x00\u2028", 256), "").Set(1)
	raw, err := e.AppendRequest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	size := len(raw)
	e.maxSize = size - 1
	if err := e.Export(t.Context()); !errors.Is(err, ErrRequestTooLarge) || rc.count() != 0 {
		t.Fatalf("one byte over: %v, %d requests", err, rc.count())
	}
	e.maxSize = size
	if err := e.Export(t.Context()); err != nil || rc.count() != 1 {
		t.Fatalf("exact size: %v, %d requests", err, rc.count())
	}
}

// TestConcurrent encodes requests with AppendRequest during exports,
// while series are updated, created, deleted and dropped, and the text
// format is scraped.
func TestConcurrent(t *testing.T) {
	r := notch.NewRegistry()
	cv := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}, notch.WithIdleTimeout(time.Nanosecond), notch.WithMaxSeries(50)))
	hv := notch.Must(r.Scope().HistogramVec("h", "", []string{"k"}, notch.DefaultBuckets()))
	_, url := newReceiver(t)
	e := mustExporter(t, r, Config{Endpoint: url})
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range 4 {
		wg.Go(func() {
			for n := 0; ctx.Err() == nil; n++ {
				k := strings.Repeat("k", (i*n)%200)
				cv.With(k).Inc()
				hv.With(k).Observe(float64(n % 20))
				if n%50 == 0 {
					cv.Delete(k)
				}
			}
		})
	}
	wg.Go(func() {
		for ctx.Err() == nil {
			_ = r.AppendText(nil)
		}
	})
	wg.Go(func() {
		for ctx.Err() == nil {
			_ = e.Export(ctx)
		}
	})
	var buf []byte
	for ctx.Err() == nil {
		var err error
		buf, err = e.AppendRequest(t.Context(), buf[:0])
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range decodeRequest(t, buf).metrics {
			for _, p := range m.points {
				var sum uint64
				for _, n := range p.buckets {
					sum += n
				}
				if m.data == "histogram" && (sum != p.count || len(p.buckets) != len(p.bounds)+1) {
					t.Fatalf("%s: count %d, buckets %v, bounds %v, want the count of the buckets, one more than the bounds", m.name, p.count, p.buckets, p.bounds)
				}
			}
		}
	}
}

func blockCollection(reg *notch.Registry, collect func([]byte) []byte) func() {
	started, release := make(chan struct{}), make(chan struct{})
	remove := reg.Scope().OnCollect(func(context.Context) {
		close(started)
		<-release
	})
	go collect(nil)
	<-started
	remove()
	return sync.OnceFunc(func() { close(release) })
}

func TestCollectionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		counter := notch.Must(reg.Scope().Counter("calls_total", ""))
		recv := new(receiver)
		exporter := mustExporter(t, reg, Config{
			Transport: memTransport{recv}, Timeout: time.Second, ExportAtStart: true,
		})
		counter.Add(3)
		if err := exporter.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		counter.Add(5)
		release := blockCollection(reg, reg.AppendText)
		defer release()
		start := time.Now()
		if err := exporter.Export(t.Context()); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("queued export returned %v after %v", err, time.Since(start))
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- exporter.Run(ctx, nil) }()
		synctest.Wait()
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		release()
		counter.Inc()
		if err := exporter.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		requests, _ := recv.requests(t)
		if len(requests) != 2 || requests[1].metrics[0].points[0].value != "int 9" {
			t.Fatalf("got %+v, want two requests with second cumulative 9", requests)
		}
	})
}

func TestShutdownWaitingForCollection(t *testing.T) {
	for _, source := range []string{"scrape", "append"} {
		t.Run(source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := notch.NewRegistry()
				recv := new(receiver)
				exporter := mustExporter(t, reg, Config{Transport: memTransport{recv}})
				collect := reg.AppendText
				if source == "append" {
					collect = func(b []byte) []byte {
						out, _ := exporter.AppendRequest(context.Background(), b)
						return out
					}
				}
				defer blockCollection(reg, collect)()
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if err := exporter.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second || recv.count() != 0 {
					t.Fatalf("shutdown returned %v after %v with %d requests", err, time.Since(start), recv.count())
				}
			})
		})
	}
}

func TestDefaultCompressionIsGzip(t *testing.T) {
	if CompressionGzip != 0 {
		t.Fatalf("CompressionGzip = %d, want 0 (zero-value default)", CompressionGzip)
	}
	if got := CompressionGzip.String(); got != "gzip" {
		t.Errorf("CompressionGzip.String() = %q", got)
	}
	if got := CompressionNone.String(); got != "none" {
		t.Errorf("CompressionNone.String() = %q", got)
	}

	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	rc, u := newReceiver(t)
	e := mustExporter(t, r, Config{Endpoint: u})
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	reqs, headers := rc.requests(t)
	if len(reqs) != 1 || headers[0].Get("Content-Encoding") != "gzip" {
		t.Errorf("default export headers = %v, want gzip", headers)
	}
}

func TestCustomTransportEnforcesNoRedirectAndOmitsSyntheticIdempotencyKey(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()

	var sawIdempotency bool
	var requests atomic.Int32
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests.Add(1)
		if _, ok := req.Header["Idempotency-Key"]; ok {
			sawIdempotency = true
		}
		return &http.Response{
			StatusCode: http.StatusTemporaryRedirect,
			Header:     http.Header{"Location": {"https://evil.example/steal"}},
			Body:       http.NoBody,
			Request:    req,
		}, nil
	})
	e := mustExporter(t, r, Config{
		Endpoint:  "https://collector.example/v1/metrics",
		Header:    http.Header{"X-Test": {"value"}},
		Transport: tr,
	})
	err := e.Export(t.Context())
	if se, ok := errors.AsType[*StatusError](err); !ok || se.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("got %v, want 307 *StatusError", err)
	}
	if requests.Load() != 1 {
		t.Errorf("requests = %d, want 1 (redirect must not be followed)", requests.Load())
	}
	if sawIdempotency {
		t.Error("custom RoundTripper saw synthetic Idempotency-Key header")
	}
	if open := e.open.Load(); open != 0 {
		t.Errorf("open bodies after 307 = %d, want 0", open)
	}
}

type blockingBody struct {
	readCalled atomic.Bool
	closed     atomic.Bool
	block      chan struct{}
}

func (b *blockingBody) Read([]byte) (int, error) {
	b.readCalled.Store(true)
	<-b.block
	return 0, io.EOF
}

func (b *blockingBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestHTTP101RejectedWithoutReadingBody(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	body := &blockingBody{block: make(chan struct{})}
	defer close(body.block)
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusSwitchingProtocols,
			Header:     http.Header{},
			Body:       body,
			Request:    req,
		}, nil
	})
	e := mustExporter(t, r, Config{Transport: tr})
	err := e.Export(t.Context())
	if se, ok := errors.AsType[*StatusError](err); !ok || se.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("got %v, want 101 *StatusError", err)
	}
	if body.readCalled.Load() {
		t.Error("101 response body was read")
	}
	if !body.closed.Load() {
		t.Error("101 response body was not closed")
	}
}

func TestProtobufErrorAndWarningSanitizedAndCapped(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()

	longMsg := strings.Repeat("a", 1000) + "\xff\xfe"
	t.Run("StatusError", func(t *testing.T) {
		rc, u := newReceiver(t)
		rc.status = http.StatusBadRequest
		rc.body = wire.AppendString(wire.AppendVarint(nil, 1, 3), 2, longMsg)
		e := mustExporter(t, r, Config{Endpoint: u})
		err := e.Export(t.Context())
		se, ok := errors.AsType[*StatusError](err)
		if !ok || len(se.Message) > maxErrorMessage || !strings.HasPrefix(se.Message, strings.Repeat("a", maxErrorMessage)) {
			t.Errorf("StatusError.Message len=%d, want <= %d", len(se.Message), maxErrorMessage)
		}
	})

	t.Run("PartialSuccessError", func(t *testing.T) {
		rc, u := newReceiver(t)
		rc.body = encodeResponse(2, "bad\xff"+strings.Repeat("x", 1000))
		e := mustExporter(t, r, Config{Endpoint: u})
		err := e.Export(t.Context())
		ps, ok := errors.AsType[*PartialSuccessError](err)
		if !ok || ps.Rejected != 2 || len(ps.Message) > maxErrorMessage || strings.Contains(ps.Message, "\xff") {
			t.Errorf("PartialSuccessError = %#v (len %d)", ps, len(ps.Message))
		}
	})

	t.Run("OnWarning reentrant and capped", func(t *testing.T) {
		rc, u := newReceiver(t)
		rc.body = encodeResponse(0, "warn\xff"+strings.Repeat("z", 1000))
		var gotWarn string
		var e *Exporter
		e = mustExporter(t, r, Config{
			Endpoint: u,
			OnWarning: func(msg string) {
				gotWarn = msg
				if _, err := e.AppendRequest(t.Context(), nil); err != nil {
					t.Errorf("AppendRequest in OnWarning: %v", err)
				}
			},
		})
		if err := e.Export(t.Context()); err != nil {
			t.Fatalf("Export: %v", err)
		}
		if len(gotWarn) > maxErrorMessage || !strings.HasPrefix(gotWarn, "warn\uFFFD") {
			t.Errorf("warning = %q (len %d)", gotWarn, len(gotWarn))
		}
	})

	t.Run("RetryError nil Err safe", func(t *testing.T) {
		got := (&RetryError{Attempts: 2}).Error()
		if got != "notch: otlp: export failed (2 attempts)" {
			t.Errorf("RetryError{Attempts:2}.Error() = %q", got)
		}
	})
}

func TestParseEndpointAndRedactURLHardening(t *testing.T) {
	for _, bad := range []string{
		" http://collector:4318/v1/metrics",
		"http://collector:4318/v1/metrics ",
		"http://:4318/v1/metrics",
		"http://collector:0/v1/metrics",
		"http://collector:99999/v1/metrics",
		"http://collector:abc/v1/metrics",
		"http://collector:4318/v1/metrics#frag",
		"http:opaque",
	} {
		if got, err := parseEndpoint(bad); err == nil {
			t.Errorf("parseEndpoint(%q) = %q, want error", bad, got)
		}
	}
	if got := redactURL("https://alice@collector:4318/v1/metrics?k=v"); strings.Contains(got, "alice") || strings.Contains(got, "=v") {
		t.Errorf("redactURL leaked credentials: %q", got)
	}
}

func TestAppendRequestContextCancellation(t *testing.T) {
	r := notch.NewRegistry()
	ctx, cancel := context.WithCancel(t.Context())
	r.Scope().OnCollect(func(context.Context) { cancel() })
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	e := mustExporter(t, r, Config{})

	prefix := []byte("keep")
	out, err := e.AppendRequest(ctx, prefix)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("AppendRequest mid-scrape cancel: err = %v, want context.Canceled", err)
	}
	if !bytes.Equal(out, prefix) {
		t.Errorf("AppendRequest mutated prefix on cancel: %q", out)
	}

	out, err = e.AppendRequest(ctx, prefix)
	if !errors.Is(err, context.Canceled) || !bytes.Equal(out, prefix) {
		t.Errorf("AppendRequest pre-canceled: out=%q err=%v", out, err)
	}
}

func TestAbortedExportPreservesWarmStateCache(t *testing.T) {
	r := notch.NewRegistry(notch.WithMaxLabelValueLength(0))
	a := notch.Must(r.Scope().CounterVec("a_total", "", []string{"k"}))
	b := notch.Must(r.Scope().CounterVec("b_total", "", []string{"k"}))
	z := notch.Must(r.Scope().CounterVec("z_total", "", []string{"k"}))
	a.With("warm-a").Inc()
	z.With("warm-z").Inc()

	rc := &receiver{ctype: protobufContentType}
	e := mustExporter(t, r, Config{Transport: memTransport{rc}, MaxRequestSize: 1024})
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := len(e.enc.states.series); got != 2 {
		t.Fatalf("warm states = %d, want 2", got)
	}

	b.With("new-b").Inc()
	b.With(strings.Repeat("x", 2048)).Inc()
	if err := e.Export(t.Context()); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("expected ErrRequestTooLarge, got %v", err)
	}
	if got := len(e.enc.states.series); got != 2 {
		t.Errorf("states after aborted export = %d, want 2 (warm cache preserved)", got)
	}
}

func TestLazyPostHookTimestamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		notch.Must(r.Scope().Counter("c_total", "")).Inc()
		r.Scope().OnCollect(func(context.Context) {
			time.Sleep(5 * time.Second)
		})
		rc := &receiver{ctype: protobufContentType}
		e := mustExporter(t, r, Config{Transport: memTransport{rc}, Timeout: time.Minute})
		before := time.Now()
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		reqs, _ := rc.requests(t)
		gotTime := time.Unix(0, int64(reqs[0].metrics[0].points[0].time))
		if d := gotTime.Sub(before); d < 5*time.Second {
			t.Errorf("point timestamp offset = %v, want >= 5s (captured after OnCollect)", d)
		}
	})
}

func TestRedactErrorNestedAndZeroPointsBufferShrink(t *testing.T) {
	u := &url.URL{
		Scheme:   "https",
		User:     url.UserPassword("alice", "pwvalue"),
		Host:     "collector.example:4318",
		Path:     "/v1/metrics",
		RawQuery: "k=qvalue",
	}
	inner := &url.Error{Op: "Post", URL: u.String(), Err: context.DeadlineExceeded}

	// Wrapped *url.Error preserves wrapper text, errors.Is, and redacts *url.Error.
	wrapped := fmt.Errorf("transport failure: %w", inner)
	red := redactError(wrapped)
	if strings.Contains(red.Error(), "pwvalue") || strings.Contains(red.Error(), "qvalue") || strings.Contains(red.Error(), "alice") {
		t.Errorf("wrapped redactError leaked credentials: %q", red.Error())
	}
	if !errors.Is(red, context.DeadlineExceeded) {
		t.Errorf("wrapped redactError lost DeadlineExceeded: %v", red)
	}
	if ue, ok := errors.AsType[*url.Error](red); !ok || strings.Contains(ue.URL, "pwvalue") {
		t.Errorf("wrapped redactError *url.Error = %v (ok=%v)", ue, ok)
	}

	// errors.Join with nested *url.Error redacts every child.
	joined := errors.Join(errors.New("other"), inner)
	redJ := redactError(joined)
	if strings.Contains(redJ.Error(), "pwvalue") || strings.Contains(redJ.Error(), "qvalue") {
		t.Errorf("joined redactError leaked credentials: %q", redJ.Error())
	}

	// Ordinary wrapper around errors.Join with multiple *url.Errors (including a
	// safe first URL and a credentialed second URL) must redact every URL.
	safeURL := &url.Error{Op: "Post", URL: "https://collector.example:4318/v1/metrics", Err: errors.New("eof")}
	u2 := &url.URL{
		Scheme:   "https",
		User:     url.UserPassword("bob", "pwvalue2"),
		Host:     "backup.example:4318",
		Path:     "/v1/metrics",
		RawQuery: "k=qvalue2",
	}
	inner2 := &url.Error{Op: "Post", URL: u2.String(), Err: nonComparableErr{"boom"}}
	wrappedJoin := fmt.Errorf("multi transport: %w", errors.Join(safeURL, inner2))
	redWJ := redactError(wrappedJoin)
	for _, needle := range []string{"bob", "pwvalue2", "qvalue2"} {
		if strings.Contains(redWJ.Error(), needle) {
			t.Errorf("wrapped join redactError leaked %q: %q", needle, redWJ.Error())
		}
	}
	if !strings.HasPrefix(redWJ.Error(), "multi transport: ") {
		t.Errorf("wrapped join lost outer prefix: %q", redWJ.Error())
	}

	// Nested *url.Error inside *url.Error redacts both outer and inner URLs.
	nested := &url.Error{Op: "Do", URL: u.String(), Err: inner2}
	redNested := redactError(nested)
	for _, needle := range []string{"alice", "pwvalue", "qvalue", "bob", "pwvalue2", "qvalue2"} {
		if strings.Contains(redNested.Error(), needle) {
			t.Errorf("nested redactError leaked %q: %q", needle, redNested.Error())
		}
	}

	// Non-comparable error values must not panic.
	if got := redactError(errors.Join(nonComparableErr{"a"}, nonComparableErr{"b"})); got == nil {
		t.Error("redactError(nonComparable) = nil")
	}

	// Oversized 200 response whose first maxResponse bytes end cleanly on a
	// protobuf field boundary must be rejected rather than hiding trailing
	// partial_success rejections.
	rOver := notch.NewRegistry()
	notch.Must(rOver.Scope().Counter("c_total", "")).Inc()
	var bigResp []byte
	for len(bigResp) < maxResponse {
		bigResp = append(bigResp, 15<<3, 0)
	}
	bigResp = append(bigResp, 1<<3|2, 2, 1<<3, 5)
	attempts := 0
	trOver := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		attempts++
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {protobufContentType}},
			Body:       io.NopCloser(bytes.NewReader(bigResp)),
			Request:    req,
		}, nil
	})
	eOver := mustExporter(t, rOver, Config{Transport: trOver})
	if err := eOver.Export(t.Context()); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Errorf("oversized 200 response error = %v, want exceeds limit error", err)
	}
	if attempts != 1 {
		t.Errorf("oversized 200 response retried (%d attempts), want 1", attempts)
	}

	// Response body read error is redacted too.
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {protobufContentType}},
			Body:       io.NopCloser(errReader{err: inner}),
			Request:    req,
		}, nil
	})
	e := mustExporter(t, r, Config{Transport: tr})
	err := e.Export(t.Context())
	if err == nil || strings.Contains(err.Error(), "pwvalue") || strings.Contains(err.Error(), "qvalue") {
		t.Errorf("body read error leaked credentials: %v", err)
	}

	// Zero-point exports must shrink both uncompressed and compressed buffers.
	emptyReg := notch.NewRegistry()
	e2 := mustExporter(t, emptyReg, Config{Transport: memTransport{new(receiver)}})
	e2.buf = make([]byte, 0, maxRetainedBuffer*2)
	e2.zbuf.Write(make([]byte, maxRetainedBuffer*2))
	for range bufferShrinkExports {
		if err := e2.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if e2.buf != nil {
		t.Errorf("e2.buf cap=%d after %d empty exports, want nil (shrunk)", cap(e2.buf), bufferShrinkExports)
	}
	if e2.zbuf.Cap() != 0 {
		t.Errorf("e2.zbuf cap=%d after %d empty exports, want 0 (shrunk)", e2.zbuf.Cap(), bufferShrinkExports)
	}

	// Reentrant Shutdown inside OnWarning on final export must not deadlock.
	rWarn := notch.NewRegistry()
	notch.Must(rWarn.Scope().Counter("c_total", "")).Inc()
	var eWarn *Exporter
	shutCalled := false
	trWarn := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		// partial_success with rejected_data_points=0, error_message="advisory"
		body := []byte{1<<3 | 2, 10, 2<<3 | 2, 8, 'a', 'd', 'v', 'i', 's', 'o', 'r', 'y'}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {protobufContentType}},
			Body:       io.NopCloser(bytes.NewReader(body)),
			Request:    req,
		}, nil
	})
	eWarn = mustExporter(t, rWarn, Config{
		Transport: trWarn,
		OnWarning: func(string) {
			shutCalled = true
			if err := eWarn.Shutdown(t.Context()); !errors.Is(err, ErrShutdown) {
				t.Errorf("reentrant Shutdown from OnWarning = %v, want ErrShutdown", err)
			}
		},
	})
	if err := eWarn.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown with reentrant OnWarning: %v", err)
	}
	if !shutCalled {
		t.Error("OnWarning was not called on final Shutdown export")
	}

	// Panicking transport carrying a credentialed *url.Error in Run must be redacted.
	var runErr error
	rPanic := notch.NewRegistry()
	notch.Must(rPanic.Scope().Counter("c_total", "")).Inc()
	ePanic := mustExporter(t, rPanic, Config{
		Endpoint: u.String(),
		Interval: 10 * time.Millisecond,
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			panic(fmt.Errorf("sending %s: %w", u.String(), inner))
		}),
	})
	ePanic.runExport(t.Context(), time.Now(), func(err error) { runErr = err })
	if runErr == nil {
		t.Fatal("runExport panic did not report error")
	}
	for _, needle := range []string{"alice", "pwvalue", "qvalue"} {
		if strings.Contains(runErr.Error(), needle) {
			t.Errorf("runExport panic error leaked %q: %v", needle, runErr)
		}
	}

	// Multi-error wrapper whose children are clean but outer text includes the endpoint URL must be redacted.
	multiErr := fmt.Errorf("post %s: %w; %w", u.String(), io.EOF, context.Canceled)
	redMulti := ePanic.redactError(multiErr)
	if !errors.Is(redMulti, io.EOF) || !errors.Is(redMulti, context.Canceled) {
		t.Errorf("redacted multi-error lost wrapped causes: %v", redMulti)
	}
	for _, needle := range []string{"alice", "pwvalue", "qvalue"} {
		if strings.Contains(redMulti.Error(), needle) {
			t.Errorf("redacted multi-error leaked %q: %v", needle, redMulti)
		}
	}
}

type nonComparableErr []string

func (e nonComparableErr) Error() string { return strings.Join(e, ",") }

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }
