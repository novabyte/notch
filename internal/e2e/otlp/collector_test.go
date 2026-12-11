// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/otlp"
)

const (
	bearerToken  = "test-token-not-a-secret"
	testPassword = "test-password-not-a-secret"
)

func newExporter(t *testing.T, a *app, cfg otlp.Config) *otlp.Exporter {
	t.Helper()
	if cfg.Resource == nil {
		cfg.Resource = map[string]string{}
	}
	cfg.Resource["e2e.run"] = runID(t)
	exp, err := otlp.NewExporter(a.reg, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return exp
}

// checkHeaders checks the headers the Collector saw, which its
// attributes/headers processor put in every point.
func checkHeaders(t *testing.T, reqs []request, want map[string]string) {
	t.Helper()
	for _, r := range reqs {
		for _, m := range r.metrics(t) {
			d, _ := m.data()
			for _, p := range d.DataPoints {
				if _, hdr := headers(p.Attributes); !maps.Equal(hdr, want) {
					t.Fatalf("%s: the Collector saw the headers %v, want %v", m.Name, hdr, want)
				}
			}
		}
	}
}

func TestCollector(t *testing.T) {
	s := setup(t)
	for _, tc := range []struct {
		name        string
		protocol    string
		compression string
		temporality otlp.Temporality
		ticks       []int
	}{
		{"protobuf/cumulative", "http/protobuf", "none", otlp.Cumulative, []int{1, 2, 3}},
		{"protobuf+gzip/cumulative", "http/protobuf", "gzip", otlp.Cumulative, []int{1, 2, 3}},
		{"json/cumulative", "http/json", "none", otlp.Cumulative, []int{1, 2, 3}},
		{"json+gzip/cumulative", "http/json", "gzip", otlp.Cumulative, []int{1, 2, 3}},
		{"protobuf/delta", "http/protobuf", "none", otlp.Delta, []int{1, 2, 2, 3}},
		{"json+gzip/delta", "http/json", "gzip", otlp.Delta, []int{1, 2, 2, 3}},
		{"protobuf+gzip/lowmemory", "http/protobuf", "gzip", otlp.LowMemory, []int{1, 2, 2, 3}},
		{"json/lowmemory", "http/json", "none", otlp.LowMemory, []int{1, 2, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := newApp(t, appOptions{collectors: true})
			exp := newExporter(t, a, otlp.Config{Endpoint: s.collector + "/v1/metrics", Protocol: tc.protocol,
				Compression: tc.compression, Temporality: tc.temporality})
			a.export(t, exp, tc.ticks)
			om := a.openMetrics(t)
			reqs := s.main.wait(t, runID(t), len(tc.ticks))
			a.check(t, reqs, tc.temporality, tc.ticks)
			a.checkCreated(t, reqs, om, tc.temporality != otlp.Cumulative)
			want := map[string]string{"user_agent": "novabyte-notch-otlp", "content_type": "application/x-protobuf"}
			if tc.protocol == "http/json" {
				want["content_type"] = "application/json"
			}
			if tc.compression == "gzip" {
				want["content_encoding"] = "gzip"
			}
			checkHeaders(t, reqs, want)
			if r := reqs[0].resource; r["service.name"] != "unknown_service:"+filepath.Base(os.Args[0]) {
				t.Errorf("resource %v, want the service.name unknown_service:%s", r, filepath.Base(os.Args[0]))
			}
		})
	}
}

func TestCollectorSpecialValues(t *testing.T) {
	s := setup(t)
	for _, protocol := range []string{"http/protobuf", "http/json"} {
		t.Run(strings.TrimPrefix(protocol, "http/"), func(t *testing.T) {
			t.Parallel()
			reg := notch.NewRegistry()
			for name, v := range map[string]float64{"e2e_nan": math.NaN(), "e2e_pinf": math.Inf(1), "e2e_ninf": math.Inf(-1)} {
				notch.Must(reg.Scope().Gauge(name, "A special value.")).Set(v)
			}
			notch.Must(reg.Scope().Gauge("e2e_bad_help", "Bad \xff\xfe help \x80 end.")).Set(1)
			vec := notch.Must(reg.Scope().CounterVec("e2e_labels_total", "Label values.", []string{"v"}))
			vec.With("bad\xffvalue").Inc()
			vec.With("ok \"quoted\" \\ <tag> \u2028 ünï").Inc()
			exp, err := otlp.NewExporter(reg, otlp.Config{Endpoint: s.collector + "/v1/metrics", Protocol: protocol,
				Resource: map[string]string{"e2e.run": runID(t)}})
			if err != nil {
				t.Fatal(err)
			}
			if err := exp.Export(t.Context()); err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			for _, m := range s.main.wait(t, runID(t), 1)[0].metrics(t) {
				d, _ := m.data()
				for _, p := range d.DataPoints {
					attrs, _ := headers(p.Attributes)
					v := 0.0
					if p.AsDouble != nil {
						v = float64(*p.AsDouble)
					} else if p.AsInt != nil {
						v = float64(*p.AsInt)
					}
					got[m.Name+"{"+attrs["v"]+"}"] = m.Description + " " + strconv.FormatFloat(v, 'g', -1, 64)
				}
			}
			want := map[string]string{
				"e2e_nan{}":                        "A special value. NaN",
				"e2e_pinf{}":                       "A special value. +Inf",
				"e2e_ninf{}":                       "A special value. -Inf",
				"e2e_bad_help{}":                   "Bad \uFFFD help \uFFFD end. 1",
				"e2e_labels_total{bad\uFFFDvalue}": "Label values. 1",
				"e2e_labels_total{ok \"quoted\" \\ <tag> \u2028 ünï}": "Label values. 1",
			}
			if !maps.Equal(got, want) {
				t.Errorf("got %q, want %q", got, want)
			}
		})
	}
}

// TestJSONLines writes JSON Lines with AppendJSON for the Collector's
// otlp_json_file receiver, which reads them back.
func TestJSONLines(t *testing.T) {
	s := setup(t)
	t.Parallel()
	a := newApp(t, appOptions{collectors: true})
	exp := newExporter(t, a, otlp.Config{Endpoint: s.collector + "/v1/metrics"})
	var lines []byte
	for k := 1; k <= 3; k++ {
		a.step(k)
		line := exp.AppendJSON(nil)
		// The receiver's max_log_size, 1 MiB by default, drops longer
		// lines without a word.
		if len(line) >= 1<<20 {
			t.Fatalf("a line of %d bytes is too long for the otlp_json_file receiver's default max_log_size", len(line))
		}
		lines = append(append(lines, line...), '\n')
	}
	path := filepath.Join(s.in, runID(t)+".jsonl")
	if err := os.WriteFile(path+".tmp", lines, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Remove(path) })
	artifact(t, "input.jsonl", lines)
	reqs := s.jsonl.wait(t, runID(t), 3)
	a.check(t, reqs, otlp.Cumulative, []int{1, 2, 3})
	i := 0
	for line := range bytes.Lines(lines) {
		var in struct {
			ResourceMetrics []any `json:"resourceMetrics"`
		}
		var out any
		if err := json.Unmarshal(line, &in); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(reqs[i].raw, &out); err != nil {
			t.Fatal(err)
		}
		if len(in.ResourceMetrics) != 1 {
			t.Fatalf("line %d: %d resource metrics, want 1", i+1, len(in.ResourceMetrics))
		}
		if want, got := clean(in.ResourceMetrics[0]), clean(out); !reflect.DeepEqual(got, want) {
			gj, _ := json.Marshal(got)
			wj, _ := json.Marshal(want)
			t.Errorf("line %d read back differs:\n got %s\nwant %s", i+1, gj, wj)
		}
		i++
	}
}

// clean drops the fields of decoded OTLP JSON that hold default values,
// which encoders may leave out, and the metadata the receiver adds.
func clean(v any) any {
	switch v := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, x := range v {
			if k == "metadata" {
				continue
			}
			x = clean(x)
			switch x {
			case nil, false, "", "0", 0.0:
				continue
			}
			if m, ok := x.(map[string]any); ok && len(m) == 0 {
				continue
			}
			if s, ok := x.([]any); ok && len(s) == 0 {
				continue
			}
			out[k] = x
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = clean(x)
		}
		return out
	}
	return v
}

// TestEnvironment checks that NewExporter reads the OpenTelemetry
// variables, and warns of invalid ones, without passwords, as it ignores
// them.
func TestEnvironment(t *testing.T) {
	s := setup(t)
	for _, tc := range []struct {
		name        string
		env         map[string]string
		warnings    []string
		contentType string
		temporality otlp.Temporality
		resource    map[string]string
	}{
		{
			name: "invalid values",
			env: map[string]string{"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "ftp://user:" + testPassword + "@collector:4318/v1/metrics",
				"OTEL_EXPORTER_OTLP_ENDPOINT": s.collector, "OTEL_EXPORTER_OTLP_COMPRESSION": "zstd", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http",
				"OTEL_EXPORTER_OTLP_TIMEOUT": "-5", "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT": "abc", "OTEL_METRIC_EXPORT_INTERVAL": "0",
				"OTEL_METRIC_EXPORT_TIMEOUT": "99999999999999999999", "OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE": "bogus",
				"OTEL_RESOURCE_ATTRIBUTES": "deployment.environment=prod,badentry"},
			warnings: []string{
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="ftp://user:xxxxx@collector:4318/v1/metrics", want an http or https URL`,
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_COMPRESSION="zstd", want gzip or none`,
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_METRICS_PROTOCOL="http", want http/protobuf or http/json`,
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_METRICS_TIMEOUT="abc", want a whole number of milliseconds`,
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_TIMEOUT="-5", want a whole number of milliseconds`,
				`WARN notch: ignoring OTEL_METRIC_EXPORT_TIMEOUT="99999999999999999999", want at most 9223372036854 milliseconds`,
				`WARN notch: ignoring OTEL_METRIC_EXPORT_INTERVAL="0", want more than 0 milliseconds`,
				`WARN notch: ignoring OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE="bogus", want cumulative, delta or lowmemory`,
				`WARN notch: ignoring OTEL_RESOURCE_ATTRIBUTES="deployment.environment=prod,badentry", entry 2 has no =`,
			},
			contentType: "application/x-protobuf",
		},
		{
			name: "valid values",
			env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector.invalid:4317", "OTEL_EXPORTER_OTLP_PROTOCOL": "grpc",
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": s.collector + "/v1/metrics", "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": " HTTP/JSON\n",
				"OTEL_RESOURCE_ATTRIBUTES": "service.name=from-attributes,deployment.environment=e2e,team=a%2Cb, k%20sp = v%3Dx ",
				"OTEL_SERVICE_NAME":        "e2e-service", "OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE": "Delta"},
			contentType: "application/json",
			temporality: otlp.Delta,
			resource:    map[string]string{"service.name": "e2e-service", "deployment.environment": "e2e", "team": "a,b", "k sp": "v=x"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			w := captureWarnings(t)
			a := newApp(t, appOptions{})
			exp := newExporter(t, a, otlp.Config{})
			got := w.take()
			artifact(t, "warnings.txt", []byte(strings.Join(got, "\n")))
			slices.Sort(got)
			want := slices.Sorted(slices.Values(tc.warnings))
			if !slices.Equal(got, want) {
				t.Errorf("warnings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			for _, msg := range got {
				if strings.Contains(msg, testPassword) {
					t.Errorf("a warning shows a password: %s", msg)
				}
			}
			a.export(t, exp, []int{1, 2})
			reqs := s.main.wait(t, runID(t), 2)
			temp := tc.temporality
			if temp == 0 {
				temp = otlp.Cumulative
			}
			a.check(t, reqs, temp, []int{1, 2})
			checkHeaders(t, reqs, map[string]string{"user_agent": "novabyte-notch-otlp", "content_type": tc.contentType})
			if tc.resource != nil {
				tc.resource["e2e.run"] = runID(t)
				if !maps.Equal(reqs[0].resource, tc.resource) {
					t.Errorf("resource %v, want %v", reqs[0].resource, tc.resource)
				}
			} else if _, ok := reqs[0].resource["deployment.environment"]; ok {
				t.Errorf("resource %v has attributes of an invalid OTEL_RESOURCE_ATTRIBUTES", reqs[0].resource)
			}
		})
	}
}

// TestHeaders checks the headers of the environment and of Config.Header
// against a receiver of the Collector that wants a bearer token. The
// environment's headers go to its own endpoint, and to Config.Endpoint
// only with Config.EnvCredentials.
func TestHeaders(t *testing.T) {
	s := setup(t)
	for _, tc := range []struct {
		name     string
		env      map[string]string
		header   http.Header
		creds    bool
		envURL   bool
		warnings []string
		status   int
		x        string
	}{
		{name: "environment", env: map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + bearerToken + ",X-E2E=from-env"}, creds: true, x: "from-env"},
		{name: "environment's endpoint", env: map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + bearerToken + ",X-E2E=env-endpoint"}, envURL: true, x: "env-endpoint"},
		{
			name:     "environment without EnvCredentials",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + bearerToken},
			warnings: []string{"WARN notch: ignoring OTEL_EXPORTER_OTLP_HEADERS, since Config.Endpoint is set without Config.EnvCredentials"},
			status:   http.StatusUnauthorized,
		},
		{name: "config", header: http.Header{"Authorization": {"Bearer " + bearerToken}, "X-E2E": {"from-config"}}, x: "from-config"},
		{
			name:  "malformed entries",
			env:   map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + bearerToken + ",badentry,X-E2E=after-bad, =novalue,X-Bad Name=1,X-Pct=%zz"},
			creds: true,
			warnings: []string{
				"WARN notch: ignoring entry 2 of OTEL_EXPORTER_OTLP_HEADERS, which has no =",
				"WARN notch: ignoring entry 4 of OTEL_EXPORTER_OTLP_HEADERS, which has an empty key",
				"WARN notch: ignoring entry 5 of OTEL_EXPORTER_OTLP_HEADERS, which has an invalid header name",
				"WARN notch: ignoring entry 6 of OTEL_EXPORTER_OTLP_HEADERS, which has an invalid percent-encoded value",
			},
			x: "after-bad",
		},
		{
			name:   "config replaces the environment",
			env:    map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20wrong,X-E2E=from-env"},
			header: http.Header{"Authorization": {"Bearer " + bearerToken}},
			creds:  true,
			x:      "from-env",
		},
		{
			name: "metrics variable replaces the other",
			env: map[string]string{"OTEL_EXPORTER_OTLP_METRICS_HEADERS": "X-E2E=metrics",
				"OTEL_EXPORTER_OTLP_HEADERS": "Authorization=Bearer%20" + bearerToken},
			creds:  true,
			status: http.StatusUnauthorized,
		},
		{name: "no token", status: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg := otlp.Config{Endpoint: s.collectorAuth + "/v1/metrics", Header: tc.header, EnvCredentials: tc.creds}
			if tc.envURL {
				t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", cfg.Endpoint)
				cfg.Endpoint = ""
			}
			w := captureWarnings(t)
			a := newApp(t, appOptions{})
			exp := newExporter(t, a, cfg)
			got := w.take()
			if !slices.Equal(got, tc.warnings) {
				t.Errorf("warnings:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(tc.warnings, "\n"))
			}
			for _, msg := range got {
				if strings.Contains(msg, bearerToken) {
					t.Errorf("a warning shows the token: %s", msg)
				}
			}
			a.step(1)
			err := exp.Export(t.Context())
			if tc.status != 0 {
				var se *otlp.StatusError
				var re *otlp.RetryError
				if !errors.As(err, &se) || se.StatusCode != tc.status || errors.As(err, &re) {
					t.Fatalf("export: %v, want a single attempt with the status %d", err, tc.status)
				}
				t.Logf("export: %v", err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			reqs := s.auth.wait(t, runID(t), 1)
			a.check(t, reqs, otlp.Cumulative, []int{1})
			checkHeaders(t, reqs, map[string]string{"user_agent": "novabyte-notch-otlp", "content_type": "application/x-protobuf", "x_e2e": tc.x})
		})
	}
}

// flaky is a proxy to the Collector that fails the requests it's told to,
// as a Collector that's down or overloaded does.
type flaky struct {
	*httptest.Server
	fail      atomic.Int64
	requests  atomic.Int64
	forwarded atomic.Int64
}

func newFlaky(t *testing.T, target string, failure func(w http.ResponseWriter, r *http.Request)) *flaky {
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	f := new(flaky)
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		if f.fail.Add(-1) >= 0 {
			io.Copy(io.Discard, r.Body)
			failure(w, r)
			return
		}
		f.forwarded.Add(1)
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(f.Close)
	return f
}

// unavailable answers 503 Service Unavailable.
func unavailable(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusServiceUnavailable)
}

// TestRetries puts a proxy that fails requests in front of the Collector,
// since the test doesn't stop the Collector itself.
func TestRetries(t *testing.T) {
	s := setup(t)
	// The changes recorded while the Collector was down go with the first
	// delta after it came back.
	t.Run("outage with deltas", func(t *testing.T) {
		t.Parallel()
		f := newFlaky(t, s.collector, unavailable)
		a := newApp(t, appOptions{collectors: true})
		exp := newExporter(t, a, otlp.Config{Endpoint: f.URL + "/v1/metrics", Temporality: otlp.Delta, Timeout: time.Second})
		for k := 1; k <= 5; k++ {
			down := k == 2 || k == 3
			if down {
				f.fail.Store(math.MaxInt32)
			} else {
				f.fail.Store(0)
			}
			a.step(k)
			err := exp.Export(t.Context())
			var se *otlp.StatusError
			switch {
			case down && (!errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable):
				t.Fatalf("export of tick %d: %v, want a 503", k, err)
			case !down && err != nil:
				t.Fatalf("export of tick %d: %v", k, err)
			}
		}
		reqs := s.main.wait(t, runID(t), 3)
		a.check(t, reqs, otlp.Delta, []int{1, 4, 5})
	})

	t.Run("Run", func(t *testing.T) {
		t.Parallel()
		f := newFlaky(t, s.collector, unavailable)
		f.fail.Store(2)
		a := newApp(t, appOptions{})
		a.step(1)
		exp := newExporter(t, a, otlp.Config{Endpoint: f.URL + "/v1/metrics", Interval: 250 * time.Millisecond})
		ctx, cancel := context.WithCancel(t.Context())
		var mu sync.Mutex
		var errs []error
		done := make(chan struct{})
		go func() {
			defer close(done)
			exp.Run(ctx, func(err error) {
				mu.Lock()
				defer mu.Unlock()
				errs = append(errs, err)
			})
		}()
		t.Cleanup(func() {
			cancel()
			<-done
		})
		reqs := s.main.waitAtLeast(t, runID(t), 2)[:2]
		cancel()
		<-done
		mu.Lock()
		defer mu.Unlock()
		if len(errs) != 2 {
			t.Fatalf("onError got %v, want the 2 failed exports", errs)
		}
		for _, err := range errs {
			var se *otlp.StatusError
			if !errors.As(err, &se) || se.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("onError got %v, want a 503", err)
			}
		}
		a.check(t, reqs, otlp.Cumulative, []int{1, 1})
	})
}
