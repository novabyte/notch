// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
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

// TestExport checks the requests of each protocol, with and without gzip:
// their headers, which replace a Content-Type and a Content-Encoding of
// Config.Header, name the exporter and its version in the User-Agent and
// leave out the Idempotency-Key that makes them idempotent, and their
// resource and point, and that JSON keeps no state per series with
// cumulative temporality.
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

// TestExportErrors checks the errors of responses in protobuf and in JSON,
// whatever the protocol of the request.
func TestExportErrors(t *testing.T) {
	r := notch.NewRegistry()
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	partial := encodeResponse(3, "bad points")
	warning := encodeResponse(0, "slow down")
	status := wire.AppendString(wire.AppendVarint(nil, 1, 3), 2, "invalid metric")

	for _, tc := range []struct {
		name   string
		status int
		ctype  string
		body   string
		retry  string
		want   error
	}{
		{"empty success", 200, protobufContentType, "", "", nil},
		{"no content", 204, "", "", "", nil},
		{"garbage success", 200, protobufContentType, "\xff", "", nil},
		{"partial success", 200, protobufContentType, string(partial), "", &PartialSuccessError{Rejected: 3, Message: "bad points"}},
		// A warning without rejected data points isn't an error.
		{"warning", 200, protobufContentType + "; charset=binary", string(warning), "", nil},
		{"bad request", 400, protobufContentType, string(status), "", &StatusError{StatusCode: 400, Message: "invalid metric"}},
		{"bad request without a status", 400, protobufContentType, " upstream down\n", "", &StatusError{StatusCode: 400, Message: "upstream down"}},
		// The Retry-After delay is longer than the timeout, so the 503
		// isn't retried.
		{"unavailable", 503, "text/plain", " overloaded\n", "7", &StatusError{StatusCode: 503, Message: "overloaded", RetryAfter: 7 * time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc, url := newReceiver(t)
			rc.status, rc.ctype, rc.body, rc.retry = tc.status, tc.ctype, []byte(tc.body), tc.retry
			e := mustExporter(t, r, Config{Endpoint: url, Timeout: 5 * time.Second})
			checkExportErr(t, e.Export(t.Context()), tc.want)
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

// TestExportCutShort checks that the status of a response whose body is
// cut short decides the export: a 503 is retried, and a 200 is a success,
// which commits its deltas.
func TestExportCutShort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		c := notch.Must(r.Scope().Counter("c_total", ""))
		var bodies [][]byte
		tr := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			bodies = append(bodies, b)
			status := http.StatusOK
			if len(bodies) == 1 {
				status = http.StatusServiceUnavailable
			}
			// The start of a partial success.
			body := cutShort{bytes.NewReader(encodeResponse(1, "rejected")[:4])}
			return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {protobufContentType}}, Body: body, ContentLength: 100, Request: req}, nil
		})
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: tr}})
		c.Add(5)
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		c.Add(1)
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
		var values []string
		for _, b := range bodies {
			values = append(values, decodeRequest(t, b).metrics[0].points[0].value)
		}
		if want := []string{"int 5", "int 5", "int 6"}; !slices.Equal(values, want) {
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
		e := mustExporter(t, r, Config{Client: &http.Client{Transport: tr}, Interval: time.Minute})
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
		e.AppendRequest(nil)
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
			e := mustExporter(t, r, Config{Compression: compression, Client: &http.Client{Transport: tr}})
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
			e := mustExporter(t, r, Config{Compression: compression, Client: &http.Client{Transport: tr}})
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
	e := mustExporter(t, r, Config{Client: &http.Client{Transport: tr}})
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
		{"endpoint with a password", Config{Endpoint: "ftp://user:secret@localhost/v1/metrics"}, `OTLP endpoint "ftp://user:xxxxx@localhost/v1/metrics"`},
		{"endpoint with a password that doesn't parse", Config{Endpoint: "http://user:secret#x@localhost/v1/metrics"}, `OTLP endpoint "http://xxxxx@localhost/v1/metrics"`},
		{"endpoint with a query", Config{Endpoint: "ftp://localhost/v1/metrics?api_key=secret"}, `OTLP endpoint "ftp://localhost/v1/metrics?api_key=xxxxx"`},
		{"negative timeout", Config{Timeout: -1}, "OTLP timeout -1ns"},
		{"negative interval", Config{Interval: -time.Second}, "OTLP interval -1s"},
		{"negative timeout and interval", Config{Timeout: -time.Second, Interval: -time.Second}, "OTLP timeout -1s"},
		{"negative maximum request size", Config{MaxRequestSize: -1}, "OTLP maximum request size -1"},
		{"compression", Config{Compression: CompressionGzip + 1}, "OTLP compression Compression(2)"},
		{"header name with a value", Config{Header: http.Header{"Authorization: Bearer secret": {"x"}}}, `OTLP header name "Authorization..."`},
		{"empty header name", Config{Header: http.Header{"": {"secret"}}}, `OTLP header name ""`},
		{"header value", Config{Header: http.Header{"X-Token": {"ok", "secret\r\nX-Other: 1"}}}, `OTLP header "X-Token" with a control character in its value`},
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
		Client:        &http.Client{Transport: memTransport{rc}},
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
	size := len(e.AppendRequest(nil))
	err := e.Export(t.Context())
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
	e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}},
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
	e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, MaxRequestSize: 1024})
	if err := e.Export(t.Context()); !errors.Is(err, ErrRequestTooLarge) || rc.count() != 0 {
		t.Fatalf("export: %v, %d requests", err, rc.count())
	}
	if n := len(e.enc.states.series); n == 0 || n > 40 {
		t.Fatalf("encoded %d states, want only the start of the family", n)
	}
	if len(e.AppendRequest(nil)) <= 1024 {
		t.Fatal("append unexpectedly limited")
	}
}

func TestExportSizeBoundary(t *testing.T) {
	r := notch.NewRegistry()
	rc := new(receiver)
	e := mustExporter(t, r, Config{Client: &http.Client{Transport: memTransport{rc}}, MaxRequestSize: 1})
	if err := e.Export(t.Context()); err != nil {
		t.Fatalf("empty registry: %v", err)
	}
	v := notch.Must(r.Scope().GaugeVec("g", "a\xff\xffb", []string{"key", "absent"}))
	v.With(strings.Repeat("\x00\u2028", 256), "").Set(1)
	size := len(e.AppendRequest(nil))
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
		buf = e.AppendRequest(buf[:0])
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
			Client: &http.Client{Transport: memTransport{recv}}, Timeout: time.Second, ExportAtStart: true,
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
				exporter := mustExporter(t, reg, Config{Client: &http.Client{Transport: memTransport{recv}}})
				collect := reg.AppendText
				if source == "append" {
					collect = exporter.AppendRequest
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
