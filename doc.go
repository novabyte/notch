// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package notch records counters, gauges and histograms in process and
// serves them in the Prometheus text format, OpenMetrics and the
// Prometheus protobuf format. It uses only the standard library.
// Updating live counters, gauges and classic histograms doesn't allocate.
// A stable registry can reuse a buffer across scrapes (see Registry.AppendText).
//
// # Quick start
//
// Create a registry, create metrics on a scope of it, and serve it:
//
//	reg := notch.NewRegistry()
//	api := reg.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api"})
//	requests := notch.Must(api.CounterVec("requests_total", "Requests handled.", []string{"code"}))
//	latency := notch.Must(api.Histogram("request_duration_seconds", "Request latency.", notch.DefaultBuckets()))
//	adminMux := http.NewServeMux()
//	adminMux.Handle("GET /metrics", reg.Handler()) // bind on an internal/admin listener
//
//	// In a request's handler:
//	defer latency.ObserveSince(time.Now())
//	requests.With("ok").Inc()
//
// # Registry and scopes
//
// A Registry holds metric families. There's no default registry: create
// one and pass a Scope of it to the code that records metrics. Metrics are
// created on scopes only: Registry.Scope returns the root scope, Scope.Sub
// prefixes names, and Scope.Tagged adds constant labels, so code written
// for the root scope works unchanged on a derived one.
//
// A library that records metrics takes a *Scope from the program, so the
// program chooses their registry, name prefix and labels. A program that
// wants none of them passes a scope from NewDiscard, whose metrics work but
// are never scraped or exported. A nil or zero *Scope creates nothing: its
// constructors return an error wrapping ErrInvalid. A Registry must come
// from NewRegistry: the zero Registry panics when used.
//
// Constructors validate names, label names, buckets and options, and
// return an error wrapping ErrInvalid or ErrConflict; Must panics on an
// error instead, for metrics created at startup. Registering a name again
// with the same type, help, label names, buckets and options returns the
// existing family, so a component with several instances, or rebuilt at
// runtime, can create its metrics in its constructor; give each instance
// its own Tagged scope, or they share series. Funcs are the exception: a
// second func for the same name and constant labels is an ErrConflict until
// the first is unregistered. A family's label names are the scope's
// constant ones, sorted, then its variable ones, so the same names split
// another way between constant and variable labels are an ErrConflict. A
// family also reserves the other names its samples are written with: a
// histogram foo reserves foo_bucket, foo_sum, foo_count and foo_created,
// and a counter foo_total reserves foo and foo_created.
//
// Registration takes the registry's lock and allocates, so create metrics
// once and keep their handles and Vecs, rather than create them for each
// request.
//
// # Metric types
//
//   - Counter: a uint64 that only goes up. Its name must end in _total.
//   - FloatCounter: a float64 that only goes up, such as seconds spent.
//   - Gauge: a float64 that goes up and down.
//   - IntGauge: an int64 that goes up and down with atomic adds, such as
//     requests in flight. It's written as a gauge.
//   - Histogram: observations counted in buckets with fixed upper bounds
//     (see DefaultBuckets and the other bucket helpers), written as classic
//     _bucket, _sum and _count series, with native buckets too if it has
//     them (see Native histograms).
//   - CounterFunc and GaugeFunc: values read from a function on each
//     scrape. CounterVecFunc and GaugeVecFunc set the values of a set of
//     series on each scrape, and the series they don't set are deleted.
//
// Values are cumulative and read when scraped; nothing is reset or
// reported in the background.
//
// # Labels and cardinality
//
// The Vec variants (CounterVec, GaugeVec, ..., the instances of the
// generic Vec) declare variable label names up front and return a series
// per combination of values with With, which panics on a wrong number of
// values (TryWith returns an error instead). With valid UTF-8 labels, a
// lookup of an existing series doesn't lock or allocate. Keep the returned
// handle to skip the lookup. Invalid UTF-8 is replaced with U+FFFD.
//
// Each Vec with variable labels defaults to a soft limit of 2,000 series
// across all Tagged scopes of the family. WithDefaultMaxSeries changes
// the registry default and WithMaxSeries overrides it for one family.
// Zero means unlimited. Scalars, callbacks and metrics registered by
// the collectors package do not inherit the limit.
//
// Past the limit, each distinct set of constant labels gets its own extra
// series with "__overflow__" for every variable label. Counters and
// histograms accumulate there, but Gauge.Set and IntGauge.Set overwrite
// the shared value. Keep constant labels and metric names bounded.
//
// Idle expiry is off by default. WithIdleTimeout drops series that
// weren't updated for a while. Updating a retained handle brings its
// series back, even past the cap. A Vec's Delete and Reset remove series
// for good: updates through an old handle never appear in later scrapes.
// Through a Tagged scope, they remove only series with that scope's
// constant labels.
// collectors.RegisterSelf shows the series of each family, its overflow
// lookups and its dropped series.
//
// # Names
//
// Metric and label names are classic Prometheus names by default:
// [a-zA-Z_:][a-zA-Z0-9_:]* for metrics, the same without colons for labels,
// and label names can't start with "__". A registry created with
// WithUTF8Names accepts any UTF-8 name without control characters, such as
// OpenTelemetry's http.server.active_requests:
//
//	reg := notch.NewRegistry(notch.WithUTF8Names())
//	active, err := reg.Scope().IntGaugeVec("http.server.active_requests", "Requests in flight.", []string{"http.request.method"})
//
// Registry.Handler writes such names quoted, as in
// {"http.server.active_requests","http.request.method"="GET"} 2, to
// scrapers that ask for UTF-8 names, and escaped with the scheme a
// scraper's escaping parameter names to the others: underscores, the
// default (http_server_active_requests), dots
// (http_dot_server_dot_active__requests) or values
// (U__http_2e_server_2e_active__requests). Classic names are written as
// they are. Since scrapers see the escaped names, registration checks them:
// a name that escapes to a name another family has or reserves is an
// ErrConflict, such as a gauge a.b next to a gauge a_b or a_dot_b, and
// label names of one family that escape to the same name in any scheme,
// or to one that starts with __, are an ErrInvalid.
//
// # Units
//
// WithUnit gives a family a unit, such as seconds or bytes, which its name
// must end with, before _total for a counter, as OpenMetrics requires:
// request_duration_seconds, cpu_seconds_total. OpenMetrics output and the
// otlp package carry units; the text format doesn't.
//
// # Native histograms
//
// WithNativeBuckets gives a histogram native buckets, as Prometheus calls
// its exponential histograms: buckets that grow by a constant factor,
// cover every value and are kept only where observations land, so no
// bounds need choosing up front. With nil or empty bounds, a histogram has
// native buckets only; with bounds, it has both kinds. Each series caps its
// buckets by halving its resolution down to schema -4.
//
//	latency, err := api.Histogram("request_duration_seconds", "Request latency.", nil, notch.WithNativeBuckets())
//
// The Prometheus protobuf format and OpenMetrics 2.0 carry native buckets,
// and the otlp package sends them as exponential histograms. The text
// format and OpenMetrics 1.0 write the classic buckets only: with native
// buckets only, a +Inf bucket, _sum and _count.
//
// # Exemplars
//
// WithExemplars makes a counter or histogram family keep exemplars: values
// recorded with the trace span they came from, by AddWithExemplar and
// ObserveWithExemplar (or ObserveDurationWithExemplar /
// ObserveSinceWithExemplar), which take the span's IDs as a TraceContext,
// so the package needs no tracing library:
//
//	sc := trace.SpanContextFromContext(ctx) // OpenTelemetry's
//	latency.ObserveDurationWithExemplar(d, notch.TraceContext{TraceID: sc.TraceID(), SpanID: sc.SpanID()})
//
// Exemplars are samples: a counter keeps its latest, and a histogram the
// latest of each bucket. OpenMetrics, the protobuf format and the otlp
// package carry them; the text format can't.
//
// # Exposition
//
// Registry.AppendText and Registry.WriteTo write every family with at
// least one series in the text format 0.0.4, families sorted by name and
// series by labels. Registry.Handler serves the format the scraper's Accept
// header prefers: the text format, OpenMetrics 1.0.0, the protobuf format,
// or OpenMetrics 2.0.0 when enabled with WithFormats,
// gzip-compressed when the scraper accepts it. In OpenMetrics 1.0, a
// counter foo_total is the family foo, and WithCreatedSamples adds the time
// each counter and histogram series was created. OpenMetrics 2.0 writes
// each series on one line, with the start times of counters and histograms
// inline and a histogram's buckets as one value. Scrapes write into pooled
// buffers of up to 16 MiB; a registry whose output needs a larger one keeps
// a buffer of the output's size, plus an eighth, between scrapes, until
// every scraped format's output fits the pool again.
//
// Scope.OnCollect runs a function before each full scrape, with the
// scrape's context, such as one that refreshes gauges from an expensive
// source. Keep callbacks short and honor cancellation: a blocked callback
// delays other full scrapes and exports of that registry.
// WithMaxRequestsInFlight limits the requests waiting or running in one
// handler. A scrape reads each series once, but not all of them at the
// same instant (see Histogram).
// The collectors package registers metrics about
// the Go runtime, the process and the registry itself, among others, and
// the otlp package pushes the metrics to an OpenTelemetry Protocol
// endpoint.
//
// # Contention
//
// Each series is updated with atomic operations, so one updated from many
// goroutines at once contends on its cache line, most for float counters,
// gauges and histograms, whose sums use a compare-and-swap loop.
// Histograms spread their writes over several cache lines by default,
// summed on scrape; WithStripes and WithAutoStripes do the same for
// counters and float counters, and WithoutStripes turns striping off. An
// IntGauge adds with one atomic instruction, so it contends less than a
// Gauge.
package notch
