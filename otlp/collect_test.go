package otlp

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

func blockCollection(reg *notch.Registry, collect func([]byte) []byte) func() {
	started, release := make(chan struct{}), make(chan struct{})
	remove := reg.OnCollect(func(context.Context) {
		close(started)
		<-release
	})
	go collect(nil)
	<-started
	remove()
	return sync.OnceFunc(func() { close(release) })
}

func TestCollectionDeadline(t *testing.T) {
	for _, protocol := range []string{"http/protobuf", "http/json"} {
		t.Run(protocol, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := notch.NewRegistry()
				counter := notch.Must(reg.Scope().Counter("calls_total", ""))
				recv := new(receiver)
				exporter := mustExporter(t, reg, Config{
					Client: &http.Client{Transport: memTransport{recv}}, Protocol: protocol,
					Temporality: Delta, Timeout: time.Second, ExportAtStart: true,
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
				if len(requests) != 2 || requests[1].metrics[0].points[0].value != "int 6" {
					t.Fatalf("got %+v, want two requests with second delta 6", requests)
				}
			})
		})
	}
}

func TestShutdownWaitingForCollection(t *testing.T) {
	for _, source := range []string{"scrape", "append"} {
		t.Run(source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reg := notch.NewRegistry()
				recv := new(receiver)
				exporter := mustExporter(t, reg, Config{Client: &http.Client{Transport: memTransport{recv}}, Temporality: Delta})
				collect := reg.AppendText
				if source == "append" {
					collect = exporter.AppendJSON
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
