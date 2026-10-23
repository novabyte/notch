// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch_test

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	"github.com/novabyte/notch"
)

func Example() {
	reg := notch.NewRegistry()
	api := reg.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api"})

	requests := notch.Must(api.CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
	latency := notch.Must(api.Histogram("request_duration_seconds", "Request latency.", []float64{0.25, 0.5, 1}))
	inflight := notch.Must(api.IntGauge("requests_in_flight", "Requests being handled."))

	ok := requests.With("ok")
	for _, d := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second} {
		inflight.Inc()
		latency.ObserveDuration(d)
		ok.Inc()
		inflight.Dec()
	}
	requests.With("unavailable").Inc()

	if _, err := reg.WriteTo(os.Stdout); err != nil {
		fmt.Println(err)
	}
	// Output:
	// # HELP myapp_request_duration_seconds Request latency.
	// # TYPE myapp_request_duration_seconds histogram
	// myapp_request_duration_seconds_bucket{service="api",le="0.25"} 1
	// myapp_request_duration_seconds_bucket{service="api",le="0.5"} 2
	// myapp_request_duration_seconds_bucket{service="api",le="1"} 2
	// myapp_request_duration_seconds_bucket{service="api",le="+Inf"} 3
	// myapp_request_duration_seconds_sum{service="api"} 2.75
	// myapp_request_duration_seconds_count{service="api"} 3
	// # HELP myapp_requests_in_flight Requests being handled.
	// # TYPE myapp_requests_in_flight gauge
	// myapp_requests_in_flight{service="api"} 0
	// # HELP myapp_requests_total Requests handled, by code.
	// # TYPE myapp_requests_total counter
	// myapp_requests_total{service="api",code="ok"} 3
	// myapp_requests_total{service="api",code="unavailable"} 1
}

func ExampleRegistry_Handler() {
	reg := notch.NewRegistry()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", reg.Handler())
	log.Fatal(http.ListenAndServe("127.0.0.1:9100", mux))
}

// The handler serves OpenMetrics to clients that prefer it, as Prometheus
// does, with the units of the families and counters' family names without
// _total. WithCreatedSamples would add when each counter and histogram
// series was created.
func ExampleRegistry_Handler_openMetrics() {
	reg := notch.NewRegistry()
	busy := notch.Must(reg.Scope().FloatCounter("busy_seconds_total", "Time spent busy.", notch.WithUnit("seconds")))
	busy.Add(1.5)
	queued := notch.Must(reg.Scope().IntGauge("queued_jobs", "Jobs waiting."))
	queued.Set(3)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text;version=1.0.0,text/plain;version=0.0.4;q=0.5")
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)
	fmt.Println(rec.Header().Get("Content-Type"))
	fmt.Print(rec.Body.String())
	// Output:
	// application/openmetrics-text; version=1.0.0; charset=utf-8
	// # TYPE busy_seconds counter
	// # UNIT busy_seconds seconds
	// # HELP busy_seconds Time spent busy.
	// busy_seconds_total 1.5
	// # TYPE queued_jobs gauge
	// # HELP queued_jobs Jobs waiting.
	// queued_jobs 3
	// # EOF
}

// WithoutOpenMetrics makes the handler serve the text format to scrapers
// that prefer OpenMetrics, such as Prometheus 2, which then stores the
// bound 1 as le="1", as the text format writes it, rather than le="1.0".
func ExampleWithoutOpenMetrics() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("request_duration_seconds", "Request latency.", []float64{0.5, 1}))
	latency.Observe(0.75)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	// Prometheus 2's Accept header.
	req.Header.Set("Accept", "application/openmetrics-text;version=1.0.0,application/openmetrics-text;version=0.0.1;q=0.75,text/plain;version=0.0.4;q=0.5,*/*;q=0.1")
	rec := httptest.NewRecorder()
	reg.Handler(notch.WithoutOpenMetrics()).ServeHTTP(rec, req)
	fmt.Println(rec.Header().Get("Content-Type"))
	fmt.Print(rec.Body.String())
	// Output:
	// text/plain; version=0.0.4; charset=utf-8
	// # HELP request_duration_seconds Request latency.
	// # TYPE request_duration_seconds histogram
	// request_duration_seconds_bucket{le="0.5"} 0
	// request_duration_seconds_bucket{le="1"} 1
	// request_duration_seconds_bucket{le="+Inf"} 1
	// request_duration_seconds_sum 0.75
	// request_duration_seconds_count 1
}

func ExampleWithMaxSeries() {
	reg := notch.NewRegistry()
	logins := notch.Must(reg.Scope().CounterVec("logins_total", "Logins, by client version.", []string{"version"},
		notch.WithMaxSeries(2), notch.WithIdleTimeout(time.Hour)))

	for _, v := range []string{"1.0", "1.1", "1.2", "9.9-dev"} {
		logins.With(v).Inc()
	}

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP logins_total Logins, by client version.
	// # TYPE logins_total counter
	// logins_total{version="1.0"} 1
	// logins_total{version="1.1"} 1
	// logins_total{version="__overflow__"} 2
}

func ExampleIntGaugeVec() {
	reg := notch.NewRegistry()
	depth := notch.Must(reg.Scope().IntGaugeVec("queue_depth", "Jobs waiting, by queue.", []string{"queue"}))

	emails := depth.With("emails")
	for range 3 {
		emails.Inc() // A job is queued.
	}
	emails.Dec() // A worker takes one.
	depth.With("reports").Set(12)

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP queue_depth Jobs waiting, by queue.
	// # TYPE queue_depth gauge
	// queue_depth{queue="emails"} 2
	// queue_depth{queue="reports"} 12
}

func ExampleHistogram_ObserveSince() {
	reg := notch.NewRegistry()
	duration := notch.Must(reg.Scope().Histogram("job_duration_seconds", "Job run time.", notch.DefaultBuckets()))

	job := func() {
		defer duration.ObserveSince(time.Now())
		time.Sleep(time.Millisecond)
	}
	job()

	fmt.Println(duration.Count())
	// Output: 1
}

func ExampleNewDiscard() {
	// A program that wants no metrics gives a library a scope from
	// NewDiscard, on which the library creates its metrics.
	scope := notch.NewDiscard()
	hits := notch.Must(scope.CounterVec("cache_hits_total", "Cache hits.", []string{"cache"}))
	hits.With("users").Inc()
	hits.With("orders").Add(2)

	// The series of a Vec from it are one series, which nothing scrapes.
	fmt.Println(hits.With("users").Value())

	// It compares registrations as a registry does.
	_, err := scope.Gauge("cache_hits_total", "Cache hits.")
	fmt.Println(errors.Is(err, notch.ErrConflict))
	// Output:
	// 3
	// true
}

func ExampleScope_GaugeFunc() {
	reg := notch.NewRegistry()
	queue := make(chan int, 10)
	queue <- 1
	if _, err := reg.Scope().GaugeFunc("queue_length", "Items waiting.", func() float64 { return float64(len(queue)) }); err != nil {
		fmt.Println(err)
	}

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP queue_length Items waiting.
	// # TYPE queue_length gauge
	// queue_length 1
}

// A GaugeVecFunc reports a series for each thing that exists when it's
// scraped, here the queues of a map, and drops the series of those that
// are gone.
func ExampleScope_GaugeVecFunc() {
	reg := notch.NewRegistry()
	queues := map[string][]string{"emails": {"a", "b"}, "reports": {"c"}}
	if _, err := reg.Scope().GaugeVecFunc("queue_length", "Items waiting, by queue.", []string{"queue"}, func(v *notch.Values) {
		for name, items := range queues {
			v.Set(float64(len(items)), name)
		}
	}); err != nil {
		fmt.Println(err)
	}
	_, _ = reg.WriteTo(os.Stdout)

	delete(queues, "reports")
	queues["emails"] = append(queues["emails"], "d")
	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP queue_length Items waiting, by queue.
	// # TYPE queue_length gauge
	// queue_length{queue="emails"} 2
	// queue_length{queue="reports"} 1
	// # HELP queue_length Items waiting, by queue.
	// # TYPE queue_length gauge
	// queue_length{queue="emails"} 3
}

func ExampleCounterVec_Delete() {
	reg := notch.NewRegistry()
	queued := notch.Must(reg.Scope().CounterVec("jobs_queued_total", "Jobs queued, by queue.", []string{"queue"}))
	queued.With("emails").Add(3)
	queued.With("reports").Inc()

	// The reports queue was removed, so its series goes too.
	fmt.Println(queued.Delete("reports"), queued.Delete("reports"))

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// true false
	// # HELP jobs_queued_total Jobs queued, by queue.
	// # TYPE jobs_queued_total counter
	// jobs_queued_total{queue="emails"} 3
}

func ExampleCounterVec_Reset() {
	reg := notch.NewRegistry()
	newPool := func(name string) *notch.CounterVec {
		scope := reg.Scope().Tagged(notch.Labels{"pool": name})
		return notch.Must(scope.CounterVec("queries_total", "Queries, by outcome.", []string{"outcome"}))
	}
	primary, replica := newPool("primary"), newPool("replica")
	primary.With("ok").Inc()
	replica.With("ok").Add(2)
	replica.With("error").Inc()

	// Closing the replica pool deletes its series only.
	replica.Reset()

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP queries_total Queries, by outcome.
	// # TYPE queries_total counter
	// queries_total{pool="primary",outcome="ok"} 1
}

// A component rebuilt at runtime unregisters the func of the old instance
// before it registers the func of the new one.
func ExampleScope_GaugeFunc_unregister() {
	reg := notch.NewRegistry()
	scope := reg.Scope().Tagged(notch.Labels{"cache": "users"})
	unregister, err := scope.GaugeFunc("cache_entries", "Entries in the cache.", func() float64 { return 10 })
	if err != nil {
		fmt.Println(err)
	}

	// The cache is rebuilt.
	unregister()
	if _, err := scope.GaugeFunc("cache_entries", "Entries in the cache.", func() float64 { return 0 }); err != nil {
		fmt.Println(err)
	}

	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// # HELP cache_entries Entries in the cache.
	// # TYPE cache_entries gauge
	// cache_entries{cache="users"} 0
}

func ExampleWithUnit() {
	reg := notch.NewRegistry()
	db := reg.Scope().Sub("db")
	latency := notch.Must(db.Histogram("query_duration_seconds", "Query latency.", []float64{0.1, 1}, notch.WithUnit("seconds")))
	latency.Observe(0.25)
	if _, err := db.CounterFunc("sent_bytes_total", "Bytes sent.", func() float64 { return 2048 }, notch.WithUnit("bytes")); err != nil {
		fmt.Println(err)
	}

	// The name must end with the unit.
	_, err := db.Gauge("pool_size", "Connections in the pool.", notch.WithUnit("bytes"))
	fmt.Println(err)

	// The text format doesn't carry units; OTLP does.
	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// notch: invalid: metric name "db_pool_size" must end in _bytes for the unit "bytes"
	// # HELP db_query_duration_seconds Query latency.
	// # TYPE db_query_duration_seconds histogram
	// db_query_duration_seconds_bucket{le="0.1"} 0
	// db_query_duration_seconds_bucket{le="1"} 1
	// db_query_duration_seconds_bucket{le="+Inf"} 1
	// db_query_duration_seconds_sum 0.25
	// db_query_duration_seconds_count 1
	// # HELP db_sent_bytes_total Bytes sent.
	// # TYPE db_sent_bytes_total counter
	// db_sent_bytes_total 2048
}

// A histogram with native buckets only is written in the text format with
// its count and sum, and with its buckets in the protobuf format, which
// the handler serves to scrapers that prefer it, as Prometheus does when
// its scrape_native_histograms setting is on.
func ExampleWithNativeBuckets() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("request_duration_seconds", "Request latency.", nil, notch.WithNativeBuckets(0, 0)))
	for _, v := range []float64{0.015625, 0.03125, 0.25, 0.5} {
		latency.Observe(v)
	}
	_, _ = reg.WriteTo(os.Stdout)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.6,application/openmetrics-text;version=1.0.0;q=0.5,text/plain;version=0.0.4;q=0.4")
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)
	fmt.Println(rec.Header().Get("Content-Type"))
	// Output:
	// # HELP request_duration_seconds Request latency.
	// # TYPE request_duration_seconds histogram
	// request_duration_seconds_bucket{le="+Inf"} 4
	// request_duration_seconds_sum 0.796875
	// request_duration_seconds_count 4
	// application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited
}

// With WithNativeReset, a series whose native buckets reach their cap at
// least the given duration after it started starts again from zero,
// rather than halving its resolution for the rest of its life. Programs
// pick durations such as an hour; this one, a millisecond.
func ExampleWithNativeReset() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("request_duration_seconds", "Request latency.", nil,
		notch.WithNativeBuckets(0, 4), notch.WithNativeReset(time.Millisecond)))
	time.Sleep(2 * time.Millisecond)
	for _, v := range []float64{0.001, 0.01, 0.1, 1} {
		latency.Observe(v)
	}
	fmt.Println(latency.Count())
	// A fifth bucket: the series starts again, as after a restart, with
	// the observation that took it past its cap.
	latency.Observe(10)
	fmt.Println(latency.Count())
	latency.Observe(0.25)
	_, _ = reg.WriteTo(os.Stdout)
	// Output:
	// 4
	// 1
	// # HELP request_duration_seconds Request latency.
	// # TYPE request_duration_seconds histogram
	// request_duration_seconds_bucket{le="+Inf"} 2
	// request_duration_seconds_sum 10.25
	// request_duration_seconds_count 2
}

// A registry with UTF-8 names writes them quoted to scrapers that ask for
// them, as Prometheus 3 does, and escapes them for the others: with
// underscores by default, or with the scheme of their escaping parameter.
func ExampleWithUTF8Names() {
	reg := notch.NewRegistry(notch.WithUTF8Names())
	active := notch.Must(reg.Scope().IntGaugeVec("http.server.active_requests", "Requests in flight.", []string{"http.request.method"}))
	active.With("GET").Set(2)

	for _, accept := range []string{
		"text/plain;version=1.0.0;escaping=allow-utf-8",
		"text/plain;version=0.0.4",
		"text/plain;version=0.0.4;escaping=values",
	} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Accept", accept)
		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, req)
		fmt.Println(rec.Header().Get("Content-Type"))
		fmt.Print(rec.Body.String())
	}
	// Output:
	// text/plain; version=1.0.0; charset=utf-8; escaping=allow-utf-8
	// # HELP "http.server.active_requests" Requests in flight.
	// # TYPE "http.server.active_requests" gauge
	// {"http.server.active_requests","http.request.method"="GET"} 2
	// text/plain; version=0.0.4; charset=utf-8; escaping=underscores
	// # HELP http_server_active_requests Requests in flight.
	// # TYPE http_server_active_requests gauge
	// http_server_active_requests{http_request_method="GET"} 2
	// text/plain; version=0.0.4; charset=utf-8; escaping=values
	// # HELP U__http_2e_server_2e_active__requests Requests in flight.
	// # TYPE U__http_2e_server_2e_active__requests gauge
	// U__http_2e_server_2e_active__requests{U__http_2e_request_2e_method="GET"} 2
}

// A family with WithExemplars keeps the trace span of the latest value of
// each counter and bucket, which OpenMetrics output writes after the
// values, so a dashboard can link a spike or a slow request to its trace.
// The trace context usually comes from the span of the request's context,
// such as OpenTelemetry's trace.SpanContextFromContext(ctx).
func ExampleWithExemplars() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("request_duration_seconds", "Request latency.", []float64{0.1, 1}, notch.WithExemplars()))
	tc := notch.TraceContext{
		TraceID: [16]byte{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36},
		SpanID:  [8]byte{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7},
	}
	latency.ObserveWithExemplar(0.25, tc)
	latency.Observe(0.05)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text;version=1.0.0")
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, req)
	for line := range strings.Lines(rec.Body.String()) {
		// An exemplar ends with the time it was recorded, which changes
		// from run to run.
		if strings.Contains(line, " # ") {
			line = line[:strings.LastIndexByte(line, ' ')] + " <time>\n"
		}
		fmt.Print(line)
	}
	// Output:
	// # TYPE request_duration_seconds histogram
	// # HELP request_duration_seconds Request latency.
	// request_duration_seconds_bucket{le="0.1"} 1
	// request_duration_seconds_bucket{le="1.0"} 2 # {trace_id="4bf92f3577b34da6a3ce929d0e0e4736",span_id="00f067aa0ba902b7"} 0.25 <time>
	// request_duration_seconds_bucket{le="+Inf"} 2
	// request_duration_seconds_sum 0.3
	// request_duration_seconds_count 2
	// # EOF
}

// WithOpenMetrics2 makes the handler serve OpenMetrics 2.0 to scrapers
// that ask for it by version, as Prometheus 3.17 does with its
// openmetrics2 feature flag: a counter keeps its name, counters and
// histograms have their start times inline, after st@, and a histogram is
// one line, with its native buckets too.
func ExampleWithOpenMetrics2() {
	reg := notch.NewRegistry()
	jobs := notch.Must(reg.Scope().Counter("jobs_total", "Jobs run."))
	jobs.Add(3)
	queued := notch.Must(reg.Scope().IntGauge("queued_jobs", "Jobs waiting."))
	queued.Set(2)
	latency := notch.Must(reg.Scope().Histogram("job_duration_seconds", "Job run time.", []float64{0.5, 1}, notch.WithNativeBuckets(2, 0)))
	latency.Observe(0.25)
	latency.Observe(0.75)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text;version=2.0.0;escaping=allow-utf-8;q=0.8,*/*;q=0.7")
	rec := httptest.NewRecorder()
	reg.Handler(notch.WithOpenMetrics2()).ServeHTTP(rec, req)
	fmt.Println(rec.Header().Get("Content-Type"))
	for line := range strings.Lines(rec.Body.String()) {
		// A start time is when the series was created, which changes from
		// run to run.
		if i := strings.Index(line, " st@"); i >= 0 {
			line = line[:i] + " st@<time>\n"
		}
		fmt.Print(line)
	}
	// Output:
	// application/openmetrics-text; version=2.0.0; charset=utf-8
	// # TYPE job_duration_seconds histogram
	// # HELP job_duration_seconds Job run time.
	// job_duration_seconds {count:2,sum:1.0,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0,positive_spans:[-2:3],positive_buckets:[1,0,1],bucket:[0.5:1,1.0:2,+Inf:2]} st@<time>
	// # TYPE jobs_total counter
	// # HELP jobs_total Jobs run.
	// jobs_total 3 st@<time>
	// # TYPE queued_jobs gauge
	// # HELP queued_jobs Jobs waiting.
	// queued_jobs 2
	// # EOF
}
