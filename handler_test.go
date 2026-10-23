// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch/internal/race"
)

// Accept headers of Prometheus releases with their default scrape
// protocols.
const (
	// Prometheus 2.0 to 2.48, and with native histograms.
	acceptPrometheus2      = "application/openmetrics-text;version=1.0.0,application/openmetrics-text;version=0.0.1;q=0.75,text/plain;version=0.0.4;q=0.5,*/*;q=0.1"
	acceptPrometheus2Proto = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited,application/openmetrics-text;version=1.0.0;q=0.8,application/openmetrics-text;version=0.0.1;q=0.75,text/plain;version=0.0.4;q=0.5,*/*;q=0.1"
	// Prometheus 2.49 to 2.55, also with native histograms.
	acceptPrometheus255      = "application/openmetrics-text;version=1.0.0;q=0.5,application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=0.0.4;q=0.3,*/*;q=0.2"
	acceptPrometheus255Proto = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.5,application/openmetrics-text;version=1.0.0;q=0.4,application/openmetrics-text;version=0.0.1;q=0.3,text/plain;version=0.0.4;q=0.2,*/*;q=0.1"
	// Prometheus 3.0, and later 3.x releases, also with native histograms
	// (or created timestamp ingestion), which have no escaping parameter
	// on the protobuf entry.
	acceptPrometheus30     = "application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.6,application/openmetrics-text;version=0.0.1;escaping=allow-utf-8;q=0.5,text/plain;version=1.0.0;escaping=allow-utf-8;escaping=allow-utf-8;q=0.4,text/plain;version=0.0.4;escaping=allow-utf-8;q=0.3,*/*;q=0.2"
	acceptPrometheus3      = "application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.8,application/openmetrics-text;version=0.0.1;q=0.7,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.6,text/plain;version=0.0.4;q=0.5,*/*;q=0.4"
	acceptPrometheus3Proto = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.8,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.7,application/openmetrics-text;version=0.0.1;q=0.6,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.5,text/plain;version=0.0.4;q=0.4,*/*;q=0.3"
	// Prometheus 3.17 and later with the openmetrics2 feature flag and
	// scrape_protocols [OpenMetricsText2.0.0, OpenMetricsText2.0.0-rc,
	// OpenMetricsText1.0.0], with metric_name_escaping_scheme underscores
	// and [OpenMetricsText2.0.0, OpenMetricsText1.0.0], and
	// [OpenMetricsText2.0.0] or [OpenMetricsText2.0.0-rc] alone, from
	// TestScrapeLoopAcceptHeader in its scrape_test.go.
	acceptPrometheusOM2            = "application/openmetrics-text;version=2.0.0;escaping=allow-utf-8;q=0.8,application/openmetrics-text;version=2.0.0-rc;escaping=allow-utf-8;q=0.7,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.6,*/*;q=0.5"
	acceptPrometheusOM2Underscores = "application/openmetrics-text;version=2.0.0;escaping=underscores;q=0.8,application/openmetrics-text;version=1.0.0;escaping=underscores;q=0.7,*/*;q=0.6"
	acceptPrometheusOM2Only        = "application/openmetrics-text;version=2.0.0;escaping=allow-utf-8;q=0.8,*/*;q=0.7"
	acceptPrometheusOM2RC          = "application/openmetrics-text;version=2.0.0-rc;escaping=allow-utf-8;q=0.8,*/*;q=0.7"
)

// TestMaxRequestsInFlight checks that a handler with
// WithMaxRequestsInFlight answers 503 to the GET requests past its limit
// while scrapes are blocked, but not to HEAD requests, and serves again
// once they end.
func TestMaxRequestsInFlight(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "Count.")).Inc()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	block := true
	r.OnCollect(func(context.Context) {
		if block {
			block = false
			entered <- struct{}{}
			<-release
		}
	})
	h := r.Handler(WithMaxRequestsInFlight(2))
	get := func() int { return serve(h, http.MethodGet, "", "").Code }
	first, second := make(chan int, 1), make(chan int, 1)
	go func() { first <- get() }()
	<-entered
	go func() { second <- get() }()
	// The second request waits for the first scrape to end; wait until
	// it's counted.
	deadline := time.Now().Add(10 * time.Second)
	for h.(*handler).inFlight.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the second GET wasn't counted in flight within 10s")
		}
		runtime.Gosched()
	}
	if rec := serve(h, http.MethodGet, "", "gzip"); rec.Code != http.StatusServiceUnavailable || !strings.HasPrefix(rec.Body.String(), "notch: ") {
		t.Errorf("third GET: %d %q, want 503 and a message", rec.Code, rec.Body.String())
	} else {
		checkHeaders(t, "third GET", rec, map[string]string{"Retry-After": "1", "Content-Encoding": ""})
		if v := rec.Header()["Retry-After"]; len(v) > 0 {
			v[0] = "2"
		}
		if rec := serve(h, http.MethodGet, "", ""); rec.Header().Get("Retry-After") != "1" {
			t.Errorf("a response changed the Retry-After header of the next: %q", rec.Header().Get("Retry-After"))
		}
	}
	if code := serve(h, http.MethodHead, "", "").Code; code != http.StatusOK {
		t.Errorf("HEAD: %d, want 200", code)
	}
	unblock()
	if a, b := <-first, <-second; a != http.StatusOK || b != http.StatusOK {
		t.Errorf("blocked GETs: %d and %d, want 200", a, b)
	}
	if code := get(); code != http.StatusOK || h.(*handler).inFlight.Load() != 0 {
		t.Errorf("GET after: %d with %d in flight, want 200 and 0", code, h.(*handler).inFlight.Load())
	}
	// Without a limit, and with n <= 0, requests aren't counted.
	for _, unlimited := range []http.Handler{r.Handler(), r.Handler(WithMaxRequestsInFlight(-1))} {
		serve(unlimited, http.MethodGet, "", "")
		if n := unlimited.(*handler).inFlight.Load(); n != 0 {
			t.Errorf("%d requests counted without a limit", n)
		}
	}
}

// serve sends h a request with the method and the Accept and
// Accept-Encoding headers, unless they're empty, and returns the response.
func serve(h http.Handler, method, accept, encoding string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/metrics", nil)
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if encoding != "" {
		req.Header.Set("Accept-Encoding", encoding)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// gunzip returns the gzipped body of rec.
func gunzip(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// checkHeaders checks that the response of rec has the header values of
// want, "" for a header it mustn't have.
func checkHeaders(t *testing.T, what string, rec *httptest.ResponseRecorder, want map[string]string) {
	t.Helper()
	header := rec.Result().Header
	for _, k := range slices.Sorted(maps.Keys(want)) {
		if got := header.Get(k); got != want[k] {
			t.Errorf("%s: %s %q, want %q", what, k, got, want[k])
		}
	}
}

// TestHandlerMethods checks that HEAD requests get the headers of GET
// requests, without a body or a scrape, and that other methods get 405.
func TestHandlerMethods(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "Count.")).Inc()
	collects := 0
	r.OnCollect(func(context.Context) { collects++ })
	h := r.Handler()
	for _, tc := range []struct {
		accept, encoding, contentType, contentEncoding string
	}{
		{"", "", TextContentType, ""},
		{acceptPrometheus3, "gzip", openMetricsContentType, "gzip"},
		{acceptPrometheus3Proto, "", protoContentType, ""},
	} {
		what := fmt.Sprintf("HEAD, Accept %q, Accept-Encoding %q", tc.accept, tc.encoding)
		rec := serve(h, http.MethodHead, tc.accept, tc.encoding)
		if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
			t.Errorf("%s: %d with a body of %d bytes, want 200 without one", what, rec.Code, rec.Body.Len())
		}
		checkHeaders(t, what, rec, map[string]string{
			"Content-Type":     tc.contentType,
			"Content-Encoding": tc.contentEncoding,
			"Content-Length":   "",
			"Vary":             "Accept, Accept-Encoding",
		})
	}
	rec := serve(h, http.MethodPost, "", "")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d, want 405", rec.Code)
	}
	checkHeaders(t, "POST", rec, map[string]string{"Allow": "GET, HEAD"})
	if collects != 0 {
		t.Errorf("HEAD and POST requests ran OnCollect %d times, want 0", collects)
	}
	serve(h, http.MethodGet, "", "")
	if collects != 1 {
		t.Errorf("a GET request ran OnCollect %d times, want 1", collects)
	}
}

func TestHandler(t *testing.T) {
	r := NewRegistry()
	r.startUnixNano = 1_700_000_000_000_000_000
	fakeClock(r).Store(int64(250 * time.Millisecond))
	Must(r.Scope().Counter("c_total", "Count.")).Add(2)
	want := "# HELP c_total Count.\n# TYPE c_total counter\nc_total 2\n"
	wantOM := "# TYPE c counter\n# HELP c Count.\nc_total 2\n# EOF\n"
	wantProto := string(r.appendProto(nil))
	h := r.Handler()
	ru := NewRegistry(WithUTF8Names())
	ru.startUnixNano = 1_700_000_000_000_000_000
	fakeClock(ru)
	Must(ru.Scope().Counter("a.b_total", "Count.")).Add(2)

	t.Run("formats", func(t *testing.T) {
		for _, tc := range []struct {
			name, accept, contentType, body string
		}{
			{"no Accept", "", TextContentType, want},
			{"any", "*/*", TextContentType, want},
			{"Prometheus 2", acceptPrometheus2, openMetricsContentType, wantOM},
			{"Prometheus 3", acceptPrometheus3, openMetricsContentType, wantOM},
			{"Prometheus 2 protobuf", acceptPrometheus2Proto, protoContentType, wantProto},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := serve(h, http.MethodGet, tc.accept, "")
				if got := rec.Body.String(); rec.Code != http.StatusOK || got != tc.body {
					t.Errorf("plain GET: %d %q, want 200 %q", rec.Code, got, tc.body)
				}
				checkHeaders(t, "plain GET", rec, map[string]string{
					"Content-Type":     tc.contentType,
					"Content-Encoding": "",
					"Content-Length":   strconv.Itoa(len(tc.body)),
					"Vary":             "Accept, Accept-Encoding",
				})
				for range 2 {
					rec := serve(h, http.MethodGet, tc.accept, "br, gzip;q=0.8")
					checkHeaders(t, "gzip GET", rec, map[string]string{"Content-Type": tc.contentType, "Content-Encoding": "gzip"})
					if got := gunzip(t, rec); got != tc.body {
						t.Errorf("gzip GET: %q, want %q", got, tc.body)
					}
				}
			})
		}
	})

	t.Run("created samples", func(t *testing.T) {
		// Only in OpenMetrics.
		hc := r.Handler(nil, WithCreatedSamples())
		if got, wantCreated := serve(hc, http.MethodGet, acceptPrometheus3, "").Body.String(), strings.Replace(wantOM, "# EOF", "c_created 1700000000.25\n# EOF", 1); got != wantCreated {
			t.Errorf("OpenMetrics: %q, want %q", got, wantCreated)
		}
		if got := serve(hc, http.MethodGet, "", "").Body.String(); got != want {
			t.Errorf("text format: %q, want %q", got, want)
		}
	})

	t.Run("without OpenMetrics", func(t *testing.T) {
		// Prometheus gets the text format, or protobuf if it asks for it,
		// and created samples change nothing.
		for _, hw := range []http.Handler{r.Handler(WithoutOpenMetrics()), r.Handler(WithCreatedSamples(), WithoutOpenMetrics())} {
			for _, accept := range []string{"", "*/*", acceptPrometheus2, acceptPrometheus255, acceptPrometheus30, acceptPrometheus3, "application/openmetrics-text"} {
				rec := serve(hw, http.MethodGet, accept, "")
				if ct, got := rec.Header().Get("Content-Type"), rec.Body.String(); ct != TextContentType || got != want {
					t.Errorf("Accept %q: %s %q, want %s %q", accept, ct, got, TextContentType, want)
				}
			}
			// Prometheus with native histograms gets protobuf, whose le
			// labels Prometheus 2 stores as OpenMetrics writes them.
			for _, accept := range []string{acceptPrometheus2Proto, acceptPrometheus255Proto, acceptPrometheus3Proto} {
				if ct := serve(hw, http.MethodGet, accept, "").Header().Get("Content-Type"); ct != protoContentType {
					t.Errorf("Accept %q: Content-Type %q, want %q", accept, ct, protoContentType)
				}
			}
		}
		// With UTF-8 names, Prometheus 3 gets them quoted in the text
		// format 1.0.0 instead.
		rec := serve(ru.Handler(WithoutOpenMetrics()), http.MethodGet, acceptPrometheus3, "")
		if ct, wantCT := rec.Header().Get("Content-Type"), "text/plain; version=1.0.0; charset=utf-8; escaping=allow-utf-8"; ct != wantCT {
			t.Errorf("UTF-8 names: Content-Type %q, want %q", ct, wantCT)
		}
		if got, wantUTF8 := rec.Body.String(), "# HELP \"a.b_total\" Count.\n# TYPE \"a.b_total\" counter\n{\"a.b_total\"} 2\n"; got != wantUTF8 {
			t.Errorf("UTF-8 names: %q, want %q", got, wantUTF8)
		}
	})

	t.Run("OpenMetrics 2.0", func(t *testing.T) {
		// Scrapers that ask for it by version get it, with the version
		// they asked for, without _created samples, and the others what
		// they got before. With WithoutOpenMetrics too, they still get it.
		wantOM2 := "# TYPE c_total counter\n# HELP c_total Count.\nc_total 2 st@1700000000.25\n# EOF\n"
		for i, h2 := range []http.Handler{r.Handler(WithOpenMetrics2()), r.Handler(WithOpenMetrics2(), WithCreatedSamples(), WithoutOpenMetrics())} {
			for _, tc := range []struct {
				accept, contentType, body string
			}{
				{acceptPrometheusOM2, openMetrics2ContentType, wantOM2},
				{acceptPrometheusOM2RC, openMetrics2RCContentType, wantOM2},
				{"", TextContentType, want},
				{acceptPrometheus3, openMetricsContentType, wantOM},
				{acceptPrometheus3Proto, protoContentType, wantProto},
			} {
				if i == 1 && tc.contentType == openMetricsContentType {
					tc.contentType, tc.body = TextContentType, want
				}
				rec := serve(h2, http.MethodGet, tc.accept, "")
				if ct, got := rec.Header().Get("Content-Type"), rec.Body.String(); ct != tc.contentType || got != tc.body {
					t.Errorf("handler %d, Accept %q: %s %q, want %s %q", i, tc.accept, ct, got, tc.contentType, tc.body)
				}
			}
		}
		// Handlers without the option never serve it.
		for _, accept := range []string{acceptPrometheusOM2, acceptPrometheusOM2Only, acceptPrometheusOM2RC} {
			if ct := serve(h, http.MethodGet, accept, "").Header().Get("Content-Type"); ct == openMetrics2ContentType || ct == openMetrics2RCContentType {
				t.Errorf("without the option, Accept %q: Content-Type %q", accept, ct)
			}
		}
		// With UTF-8 names, it has them quoted unless the scraper names
		// another scheme.
		for _, tc := range []struct {
			accept, contentType, body string
		}{
			{acceptPrometheusOM2, "application/openmetrics-text; version=2.0.0; charset=utf-8; escaping=allow-utf-8",
				"# TYPE \"a.b_total\" counter\n# HELP \"a.b_total\" Count.\n{\"a.b_total\"} 2 st@1700000000.0\n# EOF\n"},
			{"application/openmetrics-text;version=2.0.0-rc", "application/openmetrics-text; version=2.0.0-rc; charset=utf-8; escaping=allow-utf-8",
				"# TYPE \"a.b_total\" counter\n# HELP \"a.b_total\" Count.\n{\"a.b_total\"} 2 st@1700000000.0\n# EOF\n"},
			{acceptPrometheusOM2Underscores, "application/openmetrics-text; version=2.0.0; charset=utf-8; escaping=underscores",
				"# TYPE a_b_total counter\n# HELP a_b_total Count.\na_b_total 2 st@1700000000.0\n# EOF\n"},
		} {
			rec := serve(ru.Handler(WithOpenMetrics2()), http.MethodGet, tc.accept, "")
			if ct, got := rec.Header().Get("Content-Type"), rec.Body.String(); ct != tc.contentType || got != tc.body {
				t.Errorf("UTF-8 names, Accept %q: %s %q, want %s %q", tc.accept, ct, got, tc.contentType, tc.body)
			}
		}
	})
}

// TestNegotiate checks the format a handler negotiates by default, with
// WithoutOpenMetrics, with WithOpenMetrics2 and with both, and the
// parameters of the entry it took the format from. Entries without a
// version and wildcards never pick OpenMetrics 2.0, so scrapers that don't
// ask for it get the same format with WithOpenMetrics2 as without.
func TestNegotiate(t *testing.T) {
	text, om, proto, om2 := formatText, formatOpenMetrics, formatProto, formatOpenMetrics2
	type paramsOf = map[format]string
	for _, tc := range []struct {
		accept []string
		// want is the format by default, with WithoutOpenMetrics, with
		// WithOpenMetrics2 and with both.
		want [4]format
		// params are the parameters negotiated with the formats the case
		// checks them for.
		params paramsOf
	}{
		// Scrapers.
		{nil, [4]format{text, text, text, text}, paramsOf{text: ""}},
		{[]string{acceptPrometheus2Proto}, [4]format{proto, proto, proto, proto}, paramsOf{proto: "proto=io.prometheus.client.MetricFamily;encoding=delimited"}},
		{[]string{acceptPrometheus3}, [4]format{om, text, om, text}, paramsOf{text: "version=1.0.0;escaping=allow-utf-8;", om: "version=1.0.0;escaping=allow-utf-8;"}},
		// Prometheus 3 with scrape_protocols set to text formats first, or
		// to one format.
		{[]string{"text/plain;version=1.0.0;escaping=allow-utf-8;q=0.6,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.5,*/*;q=0.4"}, [4]format{text, text, text, text}, nil},
		// OpenMetrics 2.0 is served only with WithOpenMetrics2.
		{[]string{"application/openmetrics-text;version=2.0.0;escaping=allow-utf-8;q=0.5,*/*;q=0.4"}, [4]format{text, text, om2, om2}, nil},
		// Protobuf, only by its media type with its proto and encoding,
		// as Prometheus 3 asks with scrape_native_histograms on.
		{[]string{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.5,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.4,*/*;q=0.1"}, [4]format{proto, proto, proto, proto}, nil},
		{[]string{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.5,application/openmetrics-text;version=1.0.0;q=0.6"}, [4]format{om, proto, om, proto}, paramsOf{proto: "proto=io.prometheus.client.MetricFamily;encoding=delimited;"}},
		{[]string{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=text"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.5, application/*;q=0.5"}, [4]format{proto, proto, proto, proto}, nil},
		// Browsers, curl and other clients.
		{[]string{"text/*;q=0.3, application/*;q=0.5"}, [4]format{om, text, om, text}, nil},
		{[]string{`application/openmetrics-text; version="1.0.0"; charset=utf-8`}, [4]format{om, text, om, text}, nil},
		{[]string{"APPLICATION/OpenMetrics-Text;Version=1.0.0;Q=0.9, TEXT/PLAIN;q=0.8"}, [4]format{om, text, om, text}, nil},
		{[]string{"text/plain;q=0.5", "application/openmetrics-text"}, [4]format{om, text, om, text}, nil},
		// Quality.
		{[]string{"text/plain;q=0.9,application/openmetrics-text;q=1.0"}, [4]format{om, text, om, text}, nil},
		{[]string{"application/openmetrics-text;q=0.000, */*"}, [4]format{text, text, text, text}, nil},
		{[]string{"*/*;q=0.5, application/openmetrics-text;q=0.5"}, [4]format{om, text, om, text}, nil},
		{[]string{"application/openmetrics-text;q=0.5, text/plain;q=0.5"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;version=1.0.0;q=0.2, application/openmetrics-text;version=0.0.1;q=0.6, text/plain;q=0.5"}, [4]format{om, text, om, text}, nil},
		{[]string{"text/plain;q=0, application/openmetrics-text;q=0"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;version=1.0.0;q=0.5;ext=1, text/plain;q=0.4"}, [4]format{om, text, om, text}, nil},
		// Malformed entries are ignored.
		{[]string{"application/openmetrics-text;q=abc, text/plain;q=0.1"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;q=0.5000"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;q=0.5x"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;q=1.5"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;q="}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;version"}, [4]format{text, text, text, text}, nil},
		{[]string{"application/openmetrics-text;version=1.0.0;"}, [4]format{om, text, om, text}, nil}, // a trailing semicolon is tolerated
		{[]string{"application/openmetrics-text;version=1 0"}, [4]format{text, text, text, text}, nil},
		{[]string{"*/openmetrics-text"}, [4]format{text, text, text, text}, nil},
		{[]string{`"application/openmetrics-text"`}, [4]format{text, text, text, text}, nil},
		{[]string{`application/openmetrics-text;version="1.0.0`}, [4]format{text, text, text, text}, nil},
		{[]string{`application/openmetrics-text;version="1.0.0"x`}, [4]format{text, text, text, text}, nil},
		// Commas in quoted strings don't separate entries.
		{[]string{`text/plain;x="a,application/openmetrics-text";q=0.1, */*;q=0.05`}, [4]format{text, text, text, text}, nil},
		{[]string{`text/plain;x="a\",b";q=0.1, application/openmetrics-text;q=0.2`}, [4]format{om, text, om, text}, nil},
		// The parameters are those of the entry that gave the format its
		// quality, up to its q parameter, so a registry with UTF-8 names
		// reads its escaping scheme from the text format's entry.
		{[]string{"*/*"}, [4]format{text, text, text, text}, paramsOf{text: ""}},
		{[]string{acceptPrometheus2}, [4]format{om, text, om, text}, paramsOf{text: "version=0.0.4;", om: "version=1.0.0"}},
		{[]string{acceptPrometheus255}, [4]format{om, text, om, text}, paramsOf{text: "version=0.0.4;"}},
		{[]string{acceptPrometheus30}, [4]format{om, text, om, text}, paramsOf{text: "version=1.0.0;escaping=allow-utf-8;escaping=allow-utf-8;"}},
		// Prometheus 3 names no escaping scheme for protobuf.
		{[]string{acceptPrometheus3Proto}, [4]format{proto, proto, proto, proto}, paramsOf{proto: "proto=io.prometheus.client.MetricFamily;encoding=delimited;"}},
		{[]string{"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.5,application/openmetrics-text;version=1.0.0;q=0.6,text/plain;q=0.4"}, [4]format{om, proto, om, proto}, paramsOf{proto: "proto=io.prometheus.client.MetricFamily;encoding=delimited;"}},
		// With WithoutOpenMetrics and no other acceptable format, the text
		// format.
		{[]string{"application/openmetrics-text"}, [4]format{om, text, om, text}, paramsOf{text: "", om: ""}},
		{[]string{"application/*"}, [4]format{om, text, om, text}, paramsOf{text: "", om: ""}},
		{[]string{"application/openmetrics-text, */*;q=0.1"}, [4]format{om, text, om, text}, paramsOf{text: ""}},
		// OpenMetrics 2.0.
		{[]string{acceptPrometheusOM2}, [4]format{om, text, om2, om2}, paramsOf{om2: "version=2.0.0;escaping=allow-utf-8;"}},
		{[]string{acceptPrometheusOM2Underscores}, [4]format{om, text, om2, om2}, paramsOf{om2: "version=2.0.0;escaping=underscores;"}},
		{[]string{acceptPrometheusOM2Only}, [4]format{text, text, om2, om2}, paramsOf{om2: "version=2.0.0;escaping=allow-utf-8;"}},
		{[]string{acceptPrometheusOM2RC}, [4]format{text, text, om2, om2}, paramsOf{om2: "version=2.0.0-rc;escaping=allow-utf-8;"}},
		{[]string{"application/openmetrics-text;version=2.0.0"}, [4]format{text, text, om2, om2}, paramsOf{om2: "version=2.0.0"}},
		{[]string{`APPLICATION/OpenMetrics-Text; Version="2.0.0"`}, [4]format{text, text, om2, om2}, paramsOf{om2: ` Version="2.0.0"`}},
		{[]string{"text/plain;q=0.5,application/openmetrics-text;version=2.0.0-rc;q=0.6"}, [4]format{text, text, om2, om2}, paramsOf{om2: "version=2.0.0-rc;"}},
		// OpenMetrics 1.0 wins a tie, and loses its place to 2.0 when it
		// isn't served.
		{[]string{"application/openmetrics-text;version=2.0.0,application/openmetrics-text;version=1.0.0"}, [4]format{om, text, om, om2}, paramsOf{om: "version=1.0.0"}},
		{[]string{"application/openmetrics-text;version=1.0.0;q=0.9,application/openmetrics-text;version=2.0.0;q=0.5"}, [4]format{om, text, om, om2}, paramsOf{om: "version=1.0.0;"}},
		// Nor does another version of 2.0, or 2.0 with a quality of 0.
		{[]string{"application/openmetrics-text;version=2.0.1"}, [4]format{text, text, text, text}, paramsOf{text: ""}},
		{[]string{"application/openmetrics-text;version=2.0.0;q=0, application/openmetrics-text;version=1.0.0;q=0.5"}, [4]format{om, text, om, text}, paramsOf{om: "version=1.0.0;"}},
	} {
		for i, o := range [4][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
			f, params := negotiateParams(tc.accept, o[0], o[1])
			if want, ok := tc.params[f]; f != tc.want[i] || ok && params != want {
				t.Errorf("negotiateParams(%q, %t, %t) = %v, %q, want %v, %q", tc.accept, o[0], o[1], f, params, tc.want[i], tc.params[tc.want[i]])
			}
		}
	}

	// With UTF-8 names, an entry for 2.0 without a known scheme gets quoted
	// names, and the response names the version it asked for.
	for _, tc := range []struct {
		params string
		esc    escaping
		ct     string
	}{
		{"version=2.0.0", escapeNone, "application/openmetrics-text; version=2.0.0; charset=utf-8; escaping=allow-utf-8"},
		{"version=2.0.0;escaping=bogus", escapeNone, "application/openmetrics-text; version=2.0.0; charset=utf-8; escaping=allow-utf-8"},
		{"version=2.0.0;escaping=underscores", escapeUnderscores, "application/openmetrics-text; version=2.0.0; charset=utf-8; escaping=underscores"},
		{"version=2.0.0-rc;escaping=values", escapeValues, "application/openmetrics-text; version=2.0.0-rc; charset=utf-8; escaping=values"},
		{"version=2.0.0-rc;escaping=dots", escapeDots, "application/openmetrics-text; version=2.0.0-rc; charset=utf-8; escaping=dots"},
	} {
		if esc, ct := negotiateNames(om2, tc.params); esc != tc.esc || ct != tc.ct {
			t.Errorf("negotiateNames(OpenMetrics 2.0, %q) = %v, %q, want %v, %q", tc.params, esc, ct, tc.esc, tc.ct)
		}
	}
	// OpenMetrics 1.0 keeps the default.
	if esc, _ := negotiateNames(om, "version=1.0.0"); esc != escapeUnderscores {
		t.Errorf("negotiateNames(OpenMetrics 1.0, version=1.0.0) = %v", esc)
	}
}

func TestNegotiateAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	for _, accept := range []string{acceptPrometheus2, acceptPrometheus2Proto, acceptPrometheus255, acceptPrometheus255Proto, acceptPrometheus30, acceptPrometheus3, acceptPrometheus3Proto,
		acceptPrometheusOM2, acceptPrometheusOM2Underscores, acceptPrometheusOM2Only, acceptPrometheusOM2RC, "*/*", ""} {
		values := []string{accept}
		if n := testing.AllocsPerRun(100, func() { negotiate(values) }); n != 0 {
			t.Errorf("negotiate(%q): %v allocations, want 0", accept, n)
		}
		// With UTF-8 names, the handler reads the escaping scheme too, and
		// for OpenMetrics 2.0 the version.
		for _, opts := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
			if n := testing.AllocsPerRun(100, func() { negotiateNames(negotiateParams(values, opts[0], opts[1])) }); n != 0 {
				t.Errorf("negotiateNames(negotiateParams(%q, %v, %v)): %v allocations, want 0", accept, opts[0], opts[1], n)
			}
		}
		if n := testing.AllocsPerRun(100, func() { _, params := negotiateParams(values, false, true); openMetrics2RC(params) }); n != 0 {
			t.Errorf("openMetrics2RC(negotiateParams(%q, false, true)): %v allocations, want 0", accept, n)
		}
	}
	// strconv.ParseFloat allocated an error for invalid q values.
	for _, encoding := range []string{"gzip", "br;q=1.0, gzip;q=0.8, *;q=0.1", "gzip;q=abc", "gzip;q=inf", "*;q=abc", `br;x="a, gzip`} {
		values := []string{encoding}
		if n := testing.AllocsPerRun(100, func() { acceptsGzip(values) }); n != 0 {
			t.Errorf("acceptsGzip(%q): %v allocations, want 0", encoding, n)
		}
	}
}

func TestAcceptsGzip(t *testing.T) {
	for _, tc := range []struct {
		values []string
		want   bool
	}{
		{nil, false},
		{[]string{"GZip"}, true},
		{[]string{"deflate, gzip;q=0.5"}, true},
		{[]string{"deflate", "gzip"}, true},
		{[]string{"gzip;q=0"}, false},
		{[]string{"*"}, true},
		{[]string{"*;q=0"}, false},
		{[]string{"gzip;q=0, *"}, false},
		{[]string{"*, gzip;q=0"}, false},
		{[]string{"identity"}, false},
		{[]string{"\tgzip ; q=1."}, true},
		{[]string{"gzip;level=9;q=0"}, false},
		{[]string{"gzip;q=0.5;q=0"}, true},
		{[]string{"*;q=0", "gzip;q=0.5"}, true},
		{[]string{`br;x="a,b", gzip`}, true},
		// Quality values that RFC 9110 doesn't allow count as zero.
		{[]string{`gzip;q="0.5"`}, false},
		{[]string{"gzip;q=0.0001"}, false},
		{[]string{"gzip;q=0.5x"}, false},
		{[]string{"gzip;q=1.5"}, false},
	} {
		if got := acceptsGzip(tc.values); got != tc.want {
			t.Errorf("acceptsGzip(%q) = %v, want %v", tc.values, got, tc.want)
		}
	}
}

func BenchmarkNegotiate(b *testing.B) {
	for _, tc := range []struct{ name, accept string }{
		{"Prometheus2", acceptPrometheus2},
		{"Prometheus3", acceptPrometheus3},
		{"Any", "*/*"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			values := []string{tc.accept}
			b.ReportAllocs()
			for b.Loop() {
				negotiate(values)
			}
		})
	}
}

// TestHandlerContext checks that a request whose client went away while
// it waited for another scrape, or before it, doesn't scrape and gets a
// 503 without Content-Encoding, and that one whose client goes during its
// scrape still gets the scrape, gzipped as it asked.
func TestHandlerContext(t *testing.T) {
	const want = "# TYPE c_total counter\nc_total 1\n"
	// In a bubble, synctest.Wait returns only once the request is blocked,
	// and the only place it can block is its wait for the scrape slot, so
	// its client goes while it waits.
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		Must(r.Scope().Counter("c_total", "")).Inc()
		var scrapes atomic.Int64
		entered, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		t.Cleanup(unblock)
		r.OnCollect(func(context.Context) {
			if scrapes.Add(1) == 1 {
				entered <- struct{}{}
				<-release
			}
		})
		h := r.Handler()
		request := func(ctx context.Context) *http.Request {
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/metrics", nil)
			req.Header.Set("Accept-Encoding", "gzip")
			return req
		}
		check503 := func(what string, rec *httptest.ResponseRecorder) {
			t.Helper()
			if rec.Code != http.StatusServiceUnavailable || !strings.HasPrefix(rec.Body.String(), "notch: ") {
				t.Errorf("%s: %d %q, want 503 and a message", what, rec.Code, rec.Body.String())
			}
			checkHeaders(t, what, rec, map[string]string{
				"Content-Encoding": "",
				"Content-Type":     "text/plain; charset=utf-8",
			})
		}
		done := make(chan struct{})
		go func() {
			r.AppendText(nil)
			close(done)
		}()
		<-entered

		ctx, cancel := context.WithCancel(context.Background())
		rec := httptest.NewRecorder()
		served := make(chan struct{})
		go func() {
			h.ServeHTTP(rec, request(ctx))
			close(served)
		}()
		// The request waits for the scrape in progress until its client goes.
		synctest.Wait()
		select {
		case <-served:
			t.Fatal("a request didn't wait for the scrape in progress")
		default:
		}
		cancel()
		select {
		case <-served:
		case <-time.After(10 * time.Second):
			t.Fatal("a request whose client went away kept waiting")
		}
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, request(ctx))
		unblock()
		<-done
		if n := scrapes.Load(); n != 1 {
			t.Errorf("%d scrapes, want 1", n)
		}
		check503("a request whose client went away while it waited", rec)
		check503("a request without a client while a scrape runs", rec2)
		// With no scrape in progress, a request whose client is gone
		// doesn't scrape either.
		rec3 := httptest.NewRecorder()
		h.ServeHTTP(rec3, request(ctx))
		if n := scrapes.Load(); n != 1 {
			t.Errorf("a request without a client: %d scrapes, want 1", n)
		}
		check503("a request without a client", rec3)
		if rec := serve(h, http.MethodGet, "", ""); rec.Code != http.StatusOK || rec.Body.String() != want || scrapes.Load() != 2 {
			t.Errorf("a request after: %d %q, %d scrapes", rec.Code, rec.Body.String(), scrapes.Load())
		}
	})

	// A client that goes during the scrape gets it all the same.
	rg := NewRegistry()
	Must(rg.Scope().Counter("c_total", "")).Inc()
	var cancelScrape context.CancelFunc
	rg.OnCollect(func(context.Context) { cancelScrape() })
	for _, encoding := range []string{"", "gzip"} {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelScrape = cancel
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/metrics", nil)
		if encoding != "" {
			req.Header.Set("Accept-Encoding", encoding)
		}
		rec := httptest.NewRecorder()
		rg.Handler().ServeHTTP(rec, req)
		if ctx.Err() == nil {
			t.Fatal("the scrape didn't cancel the request")
		}
		body := rec.Body.String()
		if encoding != "" {
			body = gunzip(t, rec)
		}
		if rec.Code != http.StatusOK || body != want {
			t.Errorf("a request canceled during its scrape, Accept-Encoding %q: %d %q, want 200 %q", encoding, rec.Code, body, want)
		}
		checkHeaders(t, "a request canceled during its scrape", rec, map[string]string{"Content-Encoding": encoding, "Content-Type": TextContentType})
	}
}

// TestLargeScrapeAllocations checks that a registry keeps a buffer too
// large for the pool for its next large scrape, which then doesn't
// allocate one, that two scrapes never hold it at once, and that it's let
// go once the output shrinks.
func TestLargeScrapeAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	r := NewRegistry()
	g := Must(r.Scope().GaugeVec("g", "", []string{"k"}))
	long := strings.Repeat("x", 64<<10)
	for i := range 256 {
		g.With(strconv.Itoa(i) + long).Set(1)
	}
	h := r.Handler()
	w := &headerWriter{header: make(http.Header)}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	h.ServeHTTP(w, req)
	big := r.big.Load()
	if big == nil || cap(*big) <= maxPooledBuffer {
		t.Fatal("a scrape too large for the pool didn't leave its buffer to the registry")
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const requests = 4
	for range requests {
		clear(w.header)
		h.ServeHTTP(w, req)
	}
	runtime.ReadMemStats(&after)
	if n := (after.TotalAlloc - before.TotalAlloc) / requests; n > 1<<20 {
		t.Errorf("a large scrape allocated %d bytes, want its buffer reused", n)
	}
	if r.big.Load() != big {
		t.Error("the registry's buffer changed")
	}

	p := r.scrapeBuffer(formatText)
	q := r.scrapeBuffer(formatText)
	if p != big || q == big || r.big.Load() != nil {
		t.Error("two scrapes got the registry's buffer")
	}
	r.putScrapeBuffer(formatText, q, *q)
	r.putScrapeBuffer(formatText, p, (*p)[:len(long)])
	if r.big.Load() != big {
		t.Error("the registry's buffer wasn't put back")
	}

	// Once the output fits in a pooled buffer, the registry lets its
	// buffer go.
	g.Reset()
	Must(r.Scope().Counter("c_total", "")).Inc()
	clear(w.header)
	h.ServeHTTP(w, req)
	if r.big.Load() != nil {
		t.Error("the registry kept its buffer for a small scrape")
	}
	clear(w.header)
	h.ServeHTTP(w, req)
	if r.big.Load() != nil {
		t.Error("a small scrape left its buffer to the registry")
	}
}

func TestWithoutCompression(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Counter("c_total", "")).Inc()
	rec := serve(r.Handler(WithoutCompression()), http.MethodGet, "", "gzip")
	checkHeaders(t, "WithoutCompression", rec, map[string]string{
		"Content-Encoding": "",
		"Vary":             "Accept",
		"Content-Length":   strconv.Itoa(len(r.AppendText(nil))),
	})
	if got, want := rec.Body.String(), string(r.AppendText(nil)); got != want {
		t.Errorf("body %q, want %q", got, want)
	}
}

// TestOnCollectContext checks that OnCollect functions get the request's
// context in an HTTP scrape, and context.Background() in AppendText.
func TestOnCollectContext(t *testing.T) {
	type key struct{}
	r := NewRegistry()
	var got []any
	r.Scope().OnCollect(func(ctx context.Context) { got = append(got, ctx.Value(key{})) })
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	r.Handler().ServeHTTP(httptest.NewRecorder(), req.WithContext(context.WithValue(req.Context(), key{}, "request")))
	r.AppendText(nil)
	if !slices.Equal(got, []any{"request", nil}) {
		t.Errorf("OnCollect got the values %v, want the request's, then none", got)
	}
}

// TestHandlerLazyBuffer checks that a request waiting for the scrapes
// before it holds no buffer: the registry's large one stays for the scrape
// that runs.
func TestHandlerLazyBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		Must(r.Scope().Gauge("g", "")).Set(1)
		r.sizes[formatText].Store(maxPooledBuffer)
		buf := make([]byte, 0, 16)
		r.big.Store(&buf)
		r.scrapeSlot <- struct{}{}
		done := make(chan struct{})
		go func() {
			r.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/metrics", nil))
			close(done)
		}()
		synctest.Wait()
		if r.big.Load() != &buf {
			t.Error("a request waiting for its scrape took the registry's buffer")
		}
		<-r.scrapeSlot
		<-done
	})
}

// TestParseMediaRange checks the entries of Accept headers parseMediaRange
// rejects, and the qualities it reads.
func TestParseMediaRange(t *testing.T) {
	for _, c := range []struct {
		in string
		ok bool
		q  int
	}{
		{"text/plain", true, 1000},
		{"text/plain;q=0.5", true, 500},
		{"text/plain;q=1", true, 1000},
		{"text/plain;q=0", true, 0},
		{"text/plain;q=0.", true, 0},
		{`text/plain;a="b;c";q=0.25`, true, 250},
		{"text", false, 0},
		{"te xt/plain", false, 0},
		{"text/pl ain", false, 0},
		{"*/plain", false, 0},
		{"text/plain;foo", false, 0},
		{"text/plain;q=", false, 0},
		{"text/plain;q=2", false, 0},
		{"text/plain;q=1.5", false, 0},
		{"text/plain;q=0.1234", false, 0},
		{"text/plain;q=0.a", false, 0},
		{"text/plain;q=a", false, 0},
		{`text/plain;a="b`, false, 0},
		{"text/plain;a=b c", false, 0},
		{"text/plain;a b=c", false, 0},
		{"text/plain;q=0.0/", false, 0},
		{"text/plain;q=0.:", false, 0},
	} {
		m, ok := parseMediaRange(c.in)
		if ok != c.ok || ok && m.q != c.q {
			t.Errorf("parseMediaRange(%q) = q %d, %v, want q %d, %v", c.in, m.q, ok, c.q, c.ok)
		}
	}
	for _, c := range []struct{ in, before, after string }{
		{";a", "", "a"},
		{"a;b", "a", "b"},
		{`"a;b";c`, `"a;b"`, "c"},
		{`x="a;b";c`, `x="a;b"`, "c"},
		{"a", "a", ""},
	} {
		if before, after := cutAt(c.in, ';'); before != c.before || after != c.after {
			t.Errorf("cutAt(%q) = %q, %q, want %q, %q", c.in, before, after, c.before, c.after)
		}
	}
	for in, want := range map[string]bool{"gzip;level=1": true, "gzip;level=1;q=0": false, "gzip;Q=0": false, "*;foo=bar": true} {
		if got := acceptsGzip([]string{in}); got != want {
			t.Errorf("acceptsGzip(%q) = %v, want %v", in, got, want)
		}
	}
}
