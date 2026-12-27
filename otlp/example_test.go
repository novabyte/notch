// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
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
	exp, err := otlp.NewExporter(reg, otlp.Config{
		Endpoint:      "http://localhost:4318/v1/metrics",
		Resource:      map[string]string{"service.name": "myapp"},
		Interval:      15 * time.Second,
		ExportAtStart: true,
		Compression:   otlp.CompressionGzip,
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
