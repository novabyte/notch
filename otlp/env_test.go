// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// noEnv is an environment without variables, so tests don't depend on the
// one they run in. It has nothing to warn of.
var noEnv = environment{getenv: func(string) string { return "" }}

// envOf returns an environment with the variables m, where a warning fails
// the test.
func envOf(t testing.TB, m map[string]string) environment {
	return environment{
		getenv: func(name string) string { return m[name] },
		warn:   func(msg string, args ...any) { t.Errorf("unexpected warning: %s %v", msg, args) },
	}
}

// warnEnv returns an environment with the variables m that appends its
// warnings to *warnings, rather than logging them.
func warnEnv(m map[string]string, warnings *[]string) environment {
	return environment{
		getenv: func(name string) string { return m[name] },
		warn: func(msg string, args ...any) {
			if len(args) > 0 {
				msg += fmt.Sprint(args)
			}
			*warnings = append(*warnings, msg)
		},
	}
}

// TestResolve checks the settings of configurations and environments, and
// that each invalid variable is ignored with one warning, after which the
// next variable or the default applies, without showing header values.
func TestResolve(t *testing.T) {
	unknown := "unknown_service:" + filepath.Base(os.Args[0])
	for _, tc := range []struct {
		name     string
		cfg      Config
		env      map[string]string
		want     settings
		warnings []string
	}{
		{
			name: "defaults",
			want: settings{endpoint: defaultEndpoint, timeout: 10 * time.Second, interval: time.Minute},
		},
		{
			name: "metrics endpoint",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "https://collector.example.com/v1/metrics/",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://other:4318",
			},
			want: settings{endpoint: "https://collector.example.com/v1/metrics/"},
		},
		{
			name: "empty metrics endpoint",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://collector:4318/",
			},
			want: settings{endpoint: "http://collector:4318/v1/metrics"},
		},
		{
			name: "config endpoint",
			cfg:  Config{Endpoint: "http://localhost:9090/api/v1/otlp/v1/metrics"},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "http://collector:4318",
				"OTEL_EXPORTER_OTLP_PROTOCOL":         "grpc",
			},
			want: settings{endpoint: "http://localhost:9090/api/v1/otlp/v1/metrics"},
		},
		{
			name: "protocol",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "HTTP/protobuf",
				"OTEL_EXPORTER_OTLP_PROTOCOL":         "grpc",
			},
			want: settings{endpoint: defaultEndpoint},
		},
		{
			name: "config protocol",
			cfg:  Config{Protocol: "http/json"},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http/protobuf",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://collector:4318",
			},
			want: settings{endpoint: "http://collector:4318/v1/metrics", json: true},
		},
		{
			name: "grpc ignores the endpoint",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_PROTOCOL": " GRPC ",
				"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317",
				"OTEL_EXPORTER_OTLP_HEADERS":  "a=1",
			},
			want:     settings{endpoint: defaultEndpoint, header: http.Header{"A": {"1"}}},
			warnings: []string{`notch: ignoring OTEL_EXPORTER_OTLP_PROTOCOL=" GRPC " and its endpoint OTEL_EXPORTER_OTLP_ENDPOINT="http://collector:4317", want http/protobuf or http/json`},
		},
		{
			name: "metrics grpc ignores every endpoint",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "grpc",
				"OTEL_EXPORTER_OTLP_PROTOCOL":         "http/json",
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "http://user:secret@collector:4317",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://collector:4318",
			},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_PROTOCOL="grpc" and its endpoint OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="http://user:xxxxx@collector:4317", want http/protobuf or http/json`},
		},
		{
			name: "metrics protocol overrides grpc",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "http/json",
				"OTEL_EXPORTER_OTLP_PROTOCOL":         "grpc",
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "http://collector:4318/v1/metrics",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://collector:4317",
			},
			want: settings{endpoint: "http://collector:4318/v1/metrics", json: true},
		},
		{
			name: "config protocol with grpc",
			cfg:  Config{Protocol: "http/json"},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "x",
				"OTEL_EXPORTER_OTLP_PROTOCOL":         "grpc",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "http://collector:4317",
			},
			want:     settings{endpoint: defaultEndpoint, json: true},
			warnings: []string{`notch: ignoring OTEL_EXPORTER_OTLP_PROTOCOL="grpc" and its endpoint OTEL_EXPORTER_OTLP_ENDPOINT="http://collector:4317", want http/protobuf or http/json`},
		},
		{
			name: "config endpoint and protocol",
			cfg:  Config{Endpoint: "http://localhost:9090/v1/metrics", Protocol: "http/json"},
			env:  map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"},
			want: settings{endpoint: "http://localhost:9090/v1/metrics", json: true},
		},
		{
			name: "headers",
			cfg:  Config{Header: http.Header{"x-tenant": {"a", "b"}}},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_HEADERS": " Authorization = Bearer%20abc%3D%3D , x-tenant=c,,api-key=k%2Cv ",
			},
			want: settings{endpoint: defaultEndpoint, header: http.Header{
				"Authorization": {"Bearer abc=="},
				"X-Tenant":      {"a", "b"},
				"Api-Key":       {"k,v"},
			}},
		},
		{
			name: "metrics headers",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_HEADERS": "a=1",
				"OTEL_EXPORTER_OTLP_HEADERS":         "a=2,b=3",
			},
			want: settings{endpoint: defaultEndpoint, header: http.Header{"A": {"1"}}},
		},
		{
			name: "config endpoint ignores the credentials",
			cfg:  Config{Endpoint: "http://localhost:9090/v1/metrics", Header: http.Header{"X-Tenant": {"t"}}},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_HEADERS":    "authorization=Bearer%20secret",
				"OTEL_EXPORTER_OTLP_HEADERS":            "bad",
				"OTEL_EXPORTER_OTLP_CERTIFICATE":        "/missing.pem",
				"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": "/missing.pem",
			},
			want: settings{endpoint: "http://localhost:9090/v1/metrics", header: http.Header{"X-Tenant": {"t"}}},
			warnings: []string{
				"notch: ignoring OTEL_EXPORTER_OTLP_METRICS_HEADERS and OTEL_EXPORTER_OTLP_HEADERS, since Config.Endpoint is set without Config.EnvCredentials",
				"notch: ignoring OTEL_EXPORTER_OTLP_CERTIFICATE and OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE, since Config.Endpoint is set without Config.EnvCredentials",
			},
		},
		{
			name: "config endpoint and client ignore the credentials",
			cfg:  Config{Endpoint: "http://localhost:9090/v1/metrics", Client: http.DefaultClient},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_HEADERS":                    "authorization=Bearer%20secret",
				"OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY":         "/secret.pem",
				"OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE": " ",
			},
			want: settings{endpoint: "http://localhost:9090/v1/metrics"},
			warnings: []string{
				"notch: ignoring OTEL_EXPORTER_OTLP_HEADERS, since Config.Endpoint is set without Config.EnvCredentials",
				"notch: ignoring OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY, since Config.Client is set",
			},
		},
		{
			name: "env credentials",
			cfg:  Config{Endpoint: "http://localhost:9090/v1/metrics", Header: http.Header{"X-Tenant": {"t"}}, EnvCredentials: true},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_HEADERS": "authorization=Bearer%20abc,x-tenant=e",
			},
			want: settings{endpoint: "http://localhost:9090/v1/metrics", header: http.Header{"Authorization": {"Bearer abc"}, "X-Tenant": {"t"}}},
		},
		{
			name: "config client ignores the certificates",
			cfg:  Config{Client: http.DefaultClient},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_CERTIFICATE":        "/missing.pem",
				"OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": "/missing.pem",
			},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{"notch: ignoring OTEL_EXPORTER_OTLP_CERTIFICATE and OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE, since Config.Client is set"},
		},
		{
			name: "compression",
			env:  map[string]string{"OTEL_EXPORTER_OTLP_COMPRESSION": "GZIP"},
			want: settings{endpoint: defaultEndpoint, gzip: true},
		},
		{
			name: "metrics compression",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_COMPRESSION": "none",
				"OTEL_EXPORTER_OTLP_COMPRESSION":         "gzip",
			},
			want: settings{endpoint: defaultEndpoint},
		},
		{
			name: "metrics timeout",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_TIMEOUT": "2000",
				"OTEL_EXPORTER_OTLP_TIMEOUT":         "5000",
				"OTEL_METRIC_EXPORT_TIMEOUT":         "30000",
			},
			want: settings{endpoint: defaultEndpoint, timeout: 2 * time.Second},
		},
		{
			name: "no timeout",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_TIMEOUT": "0",
				"OTEL_METRIC_EXPORT_TIMEOUT": "0",
			},
			want: settings{endpoint: defaultEndpoint, timeout: -1},
		},
		{
			name: "only the export timeout",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_TIMEOUT": "0",
				"OTEL_METRIC_EXPORT_TIMEOUT": "7000",
			},
			want: settings{endpoint: defaultEndpoint, timeout: 7 * time.Second},
		},
		{
			name: "config timeout and interval",
			cfg:  Config{Timeout: 3 * time.Second, Interval: 20 * time.Second},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_TIMEOUT":  "5000",
				"OTEL_METRIC_EXPORT_TIMEOUT":  "1000",
				"OTEL_METRIC_EXPORT_INTERVAL": "15000",
			},
			want: settings{endpoint: defaultEndpoint, timeout: 3 * time.Second, interval: 20 * time.Second},
		},
		{
			name: "interval and temporality",
			env: map[string]string{
				"OTEL_METRIC_EXPORT_INTERVAL":                       "15000",
				"OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE": " LowMemory ",
			},
			want: settings{endpoint: defaultEndpoint, interval: 15 * time.Second, temporality: LowMemory},
		},
		{
			name: "service name",
			cfg:  Config{Resource: map[string]string{"host.name": "h"}},
			env: map[string]string{
				"OTEL_RESOURCE_ATTRIBUTES": "service.name=a,host.name=b,region=r",
				"OTEL_SERVICE_NAME":        "b",
			},
			want: settings{endpoint: defaultEndpoint, resource: map[string]string{
				"service.name": "b",
				"host.name":    "h",
				"region":       "r",
			}},
		},
		{
			name: "config service name",
			cfg:  Config{Resource: map[string]string{"service.name": "c"}},
			env:  map[string]string{"OTEL_SERVICE_NAME": "b"},
			want: settings{endpoint: defaultEndpoint, resource: map[string]string{"service.name": "c"}},
		},
		{
			name: "config temporality",
			cfg:  Config{Temporality: Cumulative},
			env:  map[string]string{"OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE": "delta"},
			want: settings{endpoint: defaultEndpoint, temporality: Cumulative},
		},
		{
			name: "config fields hide invalid variables",
			cfg:  Config{Endpoint: "http://localhost:9090/v1/metrics", Compression: "gzip", Timeout: time.Second, Interval: time.Second},
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL": "grpc",
				"OTEL_EXPORTER_OTLP_ENDPOINT":         "collector:4318",
				"OTEL_EXPORTER_OTLP_COMPRESSION":      "zstd",
				"OTEL_EXPORTER_OTLP_TIMEOUT":          "10s",
				"OTEL_METRIC_EXPORT_TIMEOUT":          "10s",
				"OTEL_METRIC_EXPORT_INTERVAL":         "0",
			},
			want: settings{endpoint: "http://localhost:9090/v1/metrics", gzip: true, timeout: time.Second, interval: time.Second},
		},
		{
			name:     "invalid protocol",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{`notch: ignoring OTEL_EXPORTER_OTLP_PROTOCOL="grpc", want http/protobuf or http/json`},
		},
		{
			name:     "invalid headers",
			cfg:      Config{Header: http.Header{"X-Tenant": {"t"}}},
			env:      map[string]string{"OTEL_EXPORTER_OTLP_HEADERS": "a=1,Authorization: Bearer secret"},
			want:     settings{endpoint: defaultEndpoint, header: http.Header{"A": {"1"}, "X-Tenant": {"t"}}},
			warnings: []string{"notch: ignoring entry 2 of OTEL_EXPORTER_OTLP_HEADERS, which has no ="},
		},
		{
			name: "metrics headers without valid entries",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_HEADERS": "secret",
				"OTEL_EXPORTER_OTLP_HEADERS":         "b=2",
			},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{"notch: ignoring entry 1 of OTEL_EXPORTER_OTLP_METRICS_HEADERS, which has no ="},
		},
		{
			name:     "zero interval",
			env:      map[string]string{"OTEL_METRIC_EXPORT_INTERVAL": "0"},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{`notch: ignoring OTEL_METRIC_EXPORT_INTERVAL="0", want more than 0 milliseconds`},
		},
		{
			name:     "interval too long",
			env:      map[string]string{"OTEL_METRIC_EXPORT_INTERVAL": "99999999999999999"},
			want:     settings{endpoint: defaultEndpoint},
			warnings: []string{`notch: ignoring OTEL_METRIC_EXPORT_INTERVAL="99999999999999999", want at most 9223372036854 milliseconds`},
		},
		{
			name: "every variable invalid",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL":               "http",
				"OTEL_EXPORTER_OTLP_PROTOCOL":                       "json",
				"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT":               "localhost",
				"OTEL_EXPORTER_OTLP_ENDPOINT":                       "localhost",
				"OTEL_EXPORTER_OTLP_METRICS_HEADERS":                "secret",
				"OTEL_EXPORTER_OTLP_HEADERS":                        "secret",
				"OTEL_EXPORTER_OTLP_METRICS_COMPRESSION":            "br",
				"OTEL_EXPORTER_OTLP_COMPRESSION":                    "br",
				"OTEL_EXPORTER_OTLP_METRICS_TIMEOUT":                "1s",
				"OTEL_EXPORTER_OTLP_TIMEOUT":                        "1s",
				"OTEL_METRIC_EXPORT_TIMEOUT":                        "1s",
				"OTEL_METRIC_EXPORT_INTERVAL":                       "1m",
				"OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE": "none",
				"OTEL_RESOURCE_ATTRIBUTES":                          "x",
			},
			want: settings{endpoint: defaultEndpoint},
			warnings: []string{
				`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_PROTOCOL="http", want http/protobuf or http/json`,
				`notch: ignoring OTEL_EXPORTER_OTLP_PROTOCOL="json", want http/protobuf or http/json`,
				`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_ENDPOINT="localhost", want an http or https URL`,
				`notch: ignoring OTEL_EXPORTER_OTLP_ENDPOINT="localhost", want an http or https URL`,
				`notch: ignoring entry 1 of OTEL_EXPORTER_OTLP_METRICS_HEADERS, which has no =`,
				`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_COMPRESSION="br", want gzip or none`,
				`notch: ignoring OTEL_EXPORTER_OTLP_COMPRESSION="br", want gzip or none`,
				`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_TIMEOUT="1s", want a whole number of milliseconds`,
				`notch: ignoring OTEL_EXPORTER_OTLP_TIMEOUT="1s", want a whole number of milliseconds`,
				`notch: ignoring OTEL_METRIC_EXPORT_TIMEOUT="1s", want a whole number of milliseconds`,
				`notch: ignoring OTEL_METRIC_EXPORT_INTERVAL="1m", want a whole number of milliseconds`,
				`notch: ignoring OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE="none", want cumulative, delta or lowmemory`,
				`notch: ignoring OTEL_RESOURCE_ATTRIBUTES="x", entry 1 has no =`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var warnings []string
			got, err := resolve(tc.cfg, warnEnv(tc.env, &warnings))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(warnings, tc.warnings) {
				t.Errorf("warnings:\n%q\nwant:\n%q", warnings, tc.warnings)
			}
			for _, w := range warnings {
				if strings.Contains(w, "secret") {
					t.Errorf("%q shows a header value", w)
				}
			}
			want := tc.want
			if want.header == nil {
				want.header = http.Header{}
			}
			if want.resource == nil {
				want.resource = map[string]string{}
			}
			if _, ok := want.resource["service.name"]; !ok {
				want.resource = maps.Clone(want.resource)
				want.resource["service.name"] = unknown
			}
			switch want.timeout {
			case 0:
				want.timeout = defaultTimeout
			case -1:
				want.timeout = 0
			}
			if want.interval == 0 {
				want.interval = defaultInterval
			}
			if want.temporality == 0 {
				want.temporality = Cumulative
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestRedactURL checks that endpoints are shown without their passwords
// and query values, also when they don't parse as URLs.
func TestRedactURL(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"collector:4318", "collector:4318"},
		{" http://collector:4318 ", "http://collector:4318"},
		{"ftp://user:se%40cret@collector/a?b#c", "ftp://user:xxxxx@collector/a?xxxxx#c"},
		{"http://user:se/cret@collector:4318", "http://xxxxx@collector:4318"},
		// The ? may start a query whose value goes on past the @.
		{"http://user:12?secret@collector", "http://xxxxx@xxxxx"},
		{"ftp://a:b@h/x:secret@collector", "ftp://xxxxx@collector"},
		{"user:secret@collector:4318", "xxxxx@collector:4318"},
		{"user:secret://x@collector", "xxxxx@collector"},
		{"HTTPS+x.y-z://user:secret/@collector", "HTTPS+x.y-z://xxxxx@collector"},
		{"http://collector/?secret&&k=", "http://collector/?xxxxx&&k=xxxxx"},
		{"http://collector/#f?x=1", "http://collector/#f?x=1"},
		{"http://collector/?k=a@secret=1&x=2#f", "http://xxxxx@xxxxx&x=xxxxx#f"},
	} {
		if got := redactURL(tc.in); got != tc.want {
			t.Errorf("redactURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestUnknownService checks the service name of a program that sets
// none, also when it has no arguments, which TestResolve can't.
func TestUnknownService(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "unknown_service"},
		{[]string{""}, "unknown_service"},
		{[]string{"/usr/local/bin/app", "-v"}, "unknown_service:app"},
	} {
		if got := unknownService(tc.args); got != tc.want {
			t.Errorf("unknownService(%q) = %q, want %q", tc.args, got, tc.want)
		}
	}
}
