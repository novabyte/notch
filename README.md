Notch
===

> Notch up counters, gauges, and histograms in Go, and read them as Prometheus, OpenTelemetry, or OpenMetrics.

It has no dependencies outside the standard library, and recording a value or scraping doesn't allocate.

Notch was created and is maintained by Chris Molozian ([@novabyte](https://github.com/novabyte)) and contributors.

## Features

* **Prometheus-native** - Cumulative counters, gauges, and classic and native histograms, written straight in the text format or OpenMetrics with escaping, `# HELP`, `# TYPE` and `# UNIT` lines, or in the Prometheus protobuf format or (opt-in) OpenMetrics 2.0, which carry native histograms. No reporter or translation layer.
* **No allocations** - Updates are atomic operations, label lookups of existing series hash without locking or allocating, and a scrape appends into a reused buffer.
* **Typed labels** - Label names are declared per family and values passed per series, so label sets stay consistent. Scopes add name prefixes and constant labels, and a library takes its scope from the program, which passes `notch.NewDiscard()` for no metrics.
* **Safe registration** - Names, labels, buckets and units are validated, registering the same metric twice returns the existing one, conflicts are errors instead of panics, and the names OpenMetrics needs are reserved. UTF-8 names such as OpenTelemetry's `http.server.request.duration` are opt-in per registry, quoted for Prometheus 3 in OpenMetrics and the text format, and escaped for older scrapers and Prometheus 3's protobuf scrapes.
* **Exemplars** - Counters and histograms can opt in to keeping the trace and span IDs of their latest values, written in OpenMetrics, the protobuf format and OTLP, without a tracing dependency or allocations.
* **Cardinality limits** - Cap the series of a family (extra label values go to an overflow series), drop series that stopped being updated (also when nothing scrapes them), and delete series the program no longer needs.
* **Low contention** - Histograms spread their writes over several cache lines by default, hot counters can opt in, and integer gauges for requests in flight or queue depths update with one atomic add.
* **Collectors** - The `collectors` package registers Go runtime metrics without stop-the-world pauses (the Prometheus Go client's defaults, and the runtime's others opt-in), process metrics, cgroup v2 CPU, memory and pressure metrics, build information, `database/sql` connection pool statistics, and the registry's own series counts, overflows, expired series and scrape times.
* **HTTP handler** - Serves the text format, or OpenMetrics (with opt-in `_created` samples, and an opt-out for Prometheus 2 rules that match `le` as the text format writes it) or the protobuf format to scrapers that prefer them, and, opt-in, the experimental OpenMetrics 2.0, with pooled buffers and gzip compression.
* **HTTP instrumentation** - The `httpmetrics` package records the latency and requests in flight of HTTP servers and clients, by method, status code and `ServeMux` route, with the OpenTelemetry semantic conventions' names, without allocating per client request and with one allocation per server request (the writer its handler gets).
* **Log counts** - The `slogmetrics` package wraps a `log/slog` handler to count the records a program logs, by level, as `log_messages_total{level}`, without allocating per record.
* **OTLP export** - The `otlp` package pushes metrics to an OpenTelemetry Collector or Prometheus over OTLP/HTTP, in protobuf or JSON, configured by the standard `OTEL_*` environment variables (TLS certificates included), with retries that honor `Retry-After`, an optional request size limit and a final export on shutdown, and writes them as JSON Lines files like OpenTelemetry's file exporter.
* **Overload protection** - The experimental `x/overload` package, outside the module's compatibility promise, sheds load from an HTTP, gRPC or ConnectRPC server when heuristics it reads from the server's metrics show overload, such as its latency or the time requests wait for its workers, with a token bucket whose limit it adapts several times a second, fair shares per client and priorities, and answers the requests it sheds in their own protocol, without depending on gRPC or ConnectRPC and without allocating per request.
* **Test helpers** - The `notchtest` package reads a registry's samples in tests and compares its output with expected text, with a line diff on mismatch.

Have a look at the [package documentation](https://pkg.go.dev/github.com/novabyte/notch) for the reference, and at [`example_test.go`](example_test.go), [`collectors/example_test.go`](collectors/example_test.go), [`otlp/example_test.go`](otlp/example_test.go), [`httpmetrics/example_test.go`](httpmetrics/example_test.go), [`slogmetrics/example_test.go`](slogmetrics/example_test.go), [`x/overload/example_test.go`](x/overload/example_test.go) and [`notchtest/example_test.go`](notchtest/example_test.go) for runnable examples.

## Getting Started

Notch requires Go 1.26 or later.

1. Add Notch to your module.

   ```sh
   go get github.com/novabyte/notch
   ```

2. Create a registry, register the collectors you want, create metrics on a scope of it, and serve it:

   ```go
   reg := notch.NewRegistry()
   if err := collectors.RegisterGo(reg.Scope()); err != nil {
       return err
   }

   api := reg.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api"})
   requests := notch.Must(api.CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
   latency := notch.Must(api.Histogram("request_duration_seconds", "Request latency.", notch.DefaultBuckets()))

   http.Handle("GET /metrics", reg.Handler())

   start := time.Now()
   // Handle a request.
   latency.ObserveSince(start)
   requests.With("ok").Inc()
   ```

## Versioning

Notch's first releases are v0.9.x, so it can run in production before its API is frozen at v1.0.0. Until then, a minor release may change the API, as Go allows for v0 modules; [CHANGELOG.md](CHANGELOG.md) lists each breaking change. The `x/overload` package and OpenMetrics 2.0 output are experimental and outside that promise: they may change in any release.

## Contribute

Bug reports and pull requests are welcome on GitHub. If you'd like to add a feature, please open an issue first to discuss it.

The codebase requires Go 1.26 or later and [Task](https://taskfile.dev). Run the tasks from the repository root:

```sh
task test       # run the tests with the race detector, then the allocation tests and the overload simulation without it
task bench      # run the benchmarks
task lint       # go vet and staticcheck for Linux, macOS and Windows, and gofmt and go mod tidy checks
task e2e        # run the end-to-end tests against Prometheus, the OpenTelemetry Collector, VictoriaMetrics and Grafana Alloy in Docker, with ConnectRPC's clients, and against the Prometheus Go client (SUITE=scrape, otlp, interop, rpc or diff for one)
task vulncheck  # check for known vulnerabilities
task soak       # run the soak test with the race detector for an hour (SOAKTIME=10m for less)
task fuzz       # run each fuzz test for a minute (FUZZTIME=10m for longer)
```

The end-to-end tests and the development tools (staticcheck, govulncheck) live in `internal/e2e`, a separate Go module, so none of their dependencies reach the `go.mod` of Notch.

## License

Apache 2.0, see [LICENSE](LICENSE).
