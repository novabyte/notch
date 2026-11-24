// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// TestEncodeUTF8Names checks that metric and label names of a registry
// with UTF-8 names are sent as registered, neither validated nor escaped:
// OTLP is UTF-8 native.
func TestEncodeUTF8Names(t *testing.T) {
	r := notch.NewRegistry(notch.WithUTF8Names())
	api := r.Scope().Tagged(notch.Labels{"service.name": "api"})
	notch.Must(api.CounterVec("http.server.requests_total", "Requests.", []string{"http.request.method", "a:b"})).With("GET", "x").Add(3)
	notch.Must(r.Scope().Gauge(`花火 "odd" \name`, "")).Set(1)
	notch.Must(r.Scope().Histogram("rpc.duration_seconds", "", []float64{1}, notch.WithUnit("seconds"))).Observe(0.5)

	e := newEncoder(map[string]string{"service.name": "test"}, modulePath, "v1.2.3", time.Unix(0, 100))
	b, points := e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
	if points != 3 {
		t.Errorf("%d points, want 3", points)
	}
	checkJSON(t, e, r, time.Unix(1, 0), b, points)
	req := decodeRequest(t, b)
	req.normalizeStarts(t, 100, 100+uint64(sinceStart(r)))
	want := `resource service.name=test
scope github.com/novabyte/notch v1.2.3
http.server.requests_total sum temporality=2 monotonic "Requests."
  {service.name=api,http.request.method=GET,a:b=x} start=100 time=1000000000 int 3
rpc.duration_seconds histogram unit=s temporality=2 ""
  {} start=100 time=1000000000 count=1 sum=0.5 buckets=[1 0] bounds=[1]
花火 "odd" \name gauge ""
  {} start=0 time=1000000000 double 1
`
	if got := req.render(); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}
