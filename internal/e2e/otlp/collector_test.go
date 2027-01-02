// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"errors"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/otlp"
)

const bearerToken = "test-token-not-a-secret"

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
		compression otlp.Compression
		ticks       []int
	}{
		{"protobuf", otlp.CompressionNone, []int{1, 2, 3}},
		{"protobuf+gzip", otlp.CompressionGzip, []int{1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := newApp(t, appOptions{collectors: true})
			exp := newExporter(t, a, otlp.Config{
				Endpoint:    s.collector + "/v1/metrics",
				Compression: tc.compression,
			})
			a.export(t, exp, tc.ticks)
			reqs := s.main.wait(t, runID(t), len(tc.ticks))
			a.check(t, reqs, tc.ticks)
			want := map[string]string{"user_agent": "novabyte-notch-otlp", "content_type": "application/x-protobuf"}
			if tc.compression == otlp.CompressionGzip {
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
	t.Parallel()
	reg := notch.NewRegistry()
	for _, tc := range []struct {
		name string
		v    float64
	}{
		{"e2e_nan", math.NaN()},
		{"e2e_pinf", math.Inf(1)},
		{"e2e_ninf", math.Inf(-1)},
	} {
		notch.Must(reg.Scope().Gauge(tc.name, "A special value.")).Set(tc.v)
	}
	notch.Must(reg.Scope().Gauge("e2e_bad_help", "Bad \xff\xfe help \x80 end.")).Set(1)
	vec := notch.Must(reg.Scope().CounterVec("e2e_labels_total", "Label values.", []string{"v"}))
	vec.With("bad\xffvalue").Inc()
	vec.With("ok \"quoted\" \\ <tag> \u2028 ünï").Inc()
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint: s.collector + "/v1/metrics",
		Resource: map[string]string{"e2e.run": runID(t)},
	})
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
}

// TestHeaders checks Config.Header against a Collector receiver that
// requires a bearer token.
func TestHeaders(t *testing.T) {
	s := setup(t)
	for _, tc := range []struct {
		name   string
		header http.Header
		status int
		x      string
	}{
		{name: "config", header: http.Header{"Authorization": {"Bearer " + bearerToken}, "X-E2E": {"from-config"}}, x: "from-config"},
		{name: "no token", status: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := otlp.Config{Endpoint: s.collectorAuth + "/v1/metrics", Header: tc.header}
			a := newApp(t, appOptions{})
			exp := newExporter(t, a, cfg)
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
			a.check(t, reqs, []int{1})
			checkHeaders(t, reqs, map[string]string{"user_agent": "novabyte-notch-otlp", "content_type": "application/x-protobuf", "content_encoding": "gzip", "x_e2e": tc.x})
		})
	}
}
