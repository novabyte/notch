// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"regexp"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/otlp"
)

func Example() {
	// A stand-in for an OpenTelemetry Collector.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Println(r.Method, r.URL.Path, r.Header.Get("Content-Type"), len(body) > 0)
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()

	reg := notch.NewRegistry()
	requests := notch.Must(reg.Scope().CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
	requests.With("ok").Inc()

	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint: collector.URL + "/v1/metrics",
		Resource: map[string]string{"service.name": "myapp"},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := exp.Export(context.Background()); err != nil {
		fmt.Println(err)
	}
	// Output: POST /v1/metrics application/x-protobuf true
}

func ExampleExporter_Run() {
	reg := notch.NewRegistry()
	// The endpoint, headers and resource attributes can also come from the
	// OTEL_* environment variables, as in the OpenTelemetry SDKs.
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Resource:      map[string]string{"service.name": "myapp"},
		Interval:      15 * time.Second,
		ExportAtStart: true,
		Compression:   "gzip",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	exp.Run(ctx, func(err error) { log.Print(err) })

	// Send the last values before exiting.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exp.Shutdown(ctx); err != nil {
		log.Print(err)
	}
}

func ExampleExporter_Shutdown() {
	// A stand-in for an OpenTelemetry Collector.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println("export")
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()

	reg := notch.NewRegistry()
	jobs := notch.Must(reg.Scope().Counter("jobs_total", "Jobs done."))
	exp, err := otlp.NewExporter(reg, otlp.Config{Endpoint: collector.URL + "/v1/metrics", Interval: time.Hour})
	if err != nil {
		fmt.Println(err)
		return
	}
	done := make(chan struct{})
	go func() {
		exp.Run(context.Background(), nil)
		close(done)
	}()

	jobs.Inc()
	// A short-lived program sends its metrics as it ends, without waiting
	// for the next interval. Shutdown stops Run too.
	if err := exp.Shutdown(context.Background()); err != nil {
		fmt.Println(err)
	}
	<-done
	fmt.Println(exp.Export(context.Background()))
	// Output:
	// export
	// notch: otlp: exporter shut down
}

func ExampleConfig_temporality() {
	// A stand-in for a backend that requires deltas.
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer backend.Close()

	reg := notch.NewRegistry()
	requests := notch.Must(reg.Scope().Counter("requests_total", "Requests handled."))
	// Counters and histograms are sent as their changes since the previous
	// successful export. OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta
	// does the same when Temporality is left unset.
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint:    backend.URL + "/v1/metrics",
		Temporality: otlp.Delta,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	requests.Add(3)
	fmt.Println(exp.Export(context.Background())) // requests_total 3
	requests.Add(2)
	fmt.Println(exp.Export(context.Background())) // requests_total 2
	// Output:
	// <nil>
	// <nil>
}

func ExampleExporter_AppendJSON() {
	reg := notch.NewRegistry()
	requests := notch.Must(reg.Scope().CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
	// No request is sent, so the endpoint doesn't matter.
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint: "http://localhost:4318/v1/metrics",
		Resource: map[string]string{"service.name": "myapp"},
	})
	if err != nil {
		fmt.Println(err)
		return
	}

	// A program would append to a file, opened with
	// os.OpenFile(name, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644), every
	// minute or so: each line holds the metrics at that time, which makes
	// it a file of OpenTelemetry's file exporter (JSON Lines).
	var file bytes.Buffer
	var line []byte
	for _, code := range []string{"ok", "error"} {
		requests.With(code).Inc()
		line = exp.AppendJSON(line[:0])
		line = append(line, '\n')
		file.Write(line)
	}

	// The times change from run to run.
	times := regexp.MustCompile(`([tT]imeUnixNano)":"[0-9]+"`)
	fmt.Print(times.ReplaceAllString(file.String(), `$1":"..."`))
	// Output:
	// {"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"myapp"}}]},"scopeMetrics":[{"scope":{"name":"github.com/novabyte/notch"},"metrics":[{"name":"requests_total","description":"Requests handled, by code.","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"attributes":[{"key":"code","value":{"stringValue":"ok"}}],"startTimeUnixNano":"...","timeUnixNano":"...","asInt":"1"}]}}]}]}]}
	// {"resourceMetrics":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"myapp"}}]},"scopeMetrics":[{"scope":{"name":"github.com/novabyte/notch"},"metrics":[{"name":"requests_total","description":"Requests handled, by code.","sum":{"aggregationTemporality":2,"isMonotonic":true,"dataPoints":[{"attributes":[{"key":"code","value":{"stringValue":"error"}}],"startTimeUnixNano":"...","timeUnixNano":"...","asInt":"1"},{"attributes":[{"key":"code","value":{"stringValue":"ok"}}],"startTimeUnixNano":"...","timeUnixNano":"...","asInt":"1"}]}}]}]}]}
}

func ExampleConfig_protocol() {
	// A stand-in for an OpenTelemetry Collector.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fmt.Println(r.Header.Get("Content-Type"), bytes.HasPrefix(body, []byte(`{"resourceMetrics":[`)))
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"partialSuccess":{"rejectedDataPoints":"1","errorMessage":"one point rejected"}}`)
	}))
	defer collector.Close()

	reg := notch.NewRegistry()
	notch.Must(reg.Scope().Gauge("temperature_celsius", "Temperature.", notch.WithUnit("celsius"))).Set(21.5)
	// OTEL_EXPORTER_OTLP_PROTOCOL=http/json does the same when neither
	// Protocol nor Endpoint is set.
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint: collector.URL + "/v1/metrics",
		Protocol: "http/json",
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(exp.Export(context.Background()))
	// Output:
	// application/json true
	// notch: otlp: 1 data points rejected: one point rejected
}

func ExampleConfig_getenv() {
	// A stand-in for an OpenTelemetry Collector.
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Println(r.URL.Path, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer collector.Close()

	reg := notch.NewRegistry()
	notch.Must(reg.Scope().Counter("jobs_total", "Jobs done.")).Inc()
	// The exporter reads these variables instead of the process's, as it
	// would read them from the environment. A function that returns "" for
	// every key ignores the environment.
	vars := map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT": collector.URL,
		"OTEL_EXPORTER_OTLP_HEADERS":  "Authorization=Bearer%20token",
	}
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Getenv: func(key string) string { return vars[key] },
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(exp.Export(context.Background()))
	// Output:
	// /v1/metrics Bearer token
	// <nil>
}
