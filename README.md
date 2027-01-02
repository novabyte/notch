Notch
===

> Notch up counters, gauges, and histograms in Go, and read them as Prometheus, OpenTelemetry, or OpenMetrics.

Notch uses only the Go standard library. Record metrics in your request handlers and let the application decide when to scrape or export them.

Notch was created and is maintained by Chris Molozian ([@novabyte](https://github.com/novabyte)) and contributors.

## Project goals

* Keep the library and its ordinary tests free of third-party dependencies. Isolate interoperability tests in `internal/e2e` and development tools in `internal/tools`.
* Give applications ownership of their registries, callbacks and goroutines. Keep HTTP, gRPC, gRPC-Web and ConnectRPC overload protection opt-in.
* Store cumulative counters, gauges and histograms in the form Prometheus scrapes. Encode each format directly from the same series, without a separate reporting pipeline.
* Keep steady-state updates, lookups of existing series with valid UTF-8 labels and buffered encoding allocation-free. Measure contention, memory per series and scrape cost as concurrency and cardinality grow.
* Follow Go standard library conventions for package layout, naming, documentation, errors and examples. Prefer a small API and the simplest implementation that meets measured needs.
* Keep tests tied to distinct risks. Use fuzzing for input boundaries, race-enabled soaks for concurrent lifecycles, and benchmarks to justify optimizations.

## Features

* **Prometheus-native** - Cumulative counters, gauges, and classic and native histograms, written straight in the text format or OpenMetrics with escaping, `# HELP`, `# TYPE` and `# UNIT` lines, or in the Prometheus protobuf format or (opt-in) OpenMetrics 2.0, which carry native histograms. No reporter or translation layer.
* **Steady-state performance** - Update live counters, gauges and classic histograms, look up existing series with valid UTF-8 labels, and call `AppendText` on a stable registry with enough buffer space without allocating. New series, native bucket growth, expiry, some collectors and HTTP response headers can allocate.
* **Typed labels** - Label names are declared per family and values passed per series, so label sets stay consistent. Scopes add name prefixes and constant labels, and a library takes its scope from the program, which passes `notch.NewDiscard()` for no metrics.
* **Safe registration** - Names, labels, buckets and units are validated, registering the same metric twice returns the existing one, conflicts are errors instead of panics, and the names OpenMetrics needs are reserved. UTF-8 names such as OpenTelemetry's `http.server.request.duration` are opt-in per registry, quoted for Prometheus 3 in OpenMetrics and the text format, and escaped for older scrapers and Prometheus 3's protobuf scrapes.
* **Exemplars** - Counters and histograms can opt in to keeping the trace and span IDs of their latest values, written in OpenMetrics, the protobuf format and OTLP, without a tracing dependency or allocations.
* **Cardinality limits** - Each variable-label vector defaults to 2,000 series per family. Extra label combinations share an overflow series. Idle expiry is opt-in.
* **Low contention** - Histograms spread their writes over several cache lines by default, hot counters can opt in, and integer gauges for requests in flight or queue depths update with one atomic add.
* **Collectors** - The `collectors` package registers Go runtime metrics without stop-the-world pauses (`RegisterGo`, additive selective `WithRuntimeMetrics` / `WithRuntimeMetricFilter`, or all via `RegisterGoRuntimeMetrics`), Linux process and cgroup v2 CPU/memory/pressure metrics, build information, `database/sql` connection pool statistics, `RegisterDefaults` (skipping unsupported platform collectors), `notch_collector_read_errors_total` source health counters, and `RegisterSelf` registry metrics (series counts, overflows, expired series, scrape counts/times, rejected scrapes, callback panics, and invalid samples).
* **HTTP handler** - Serves Prometheus text, OpenMetrics 1.0 (with opt-in `_created` samples), Prometheus protobuf, and (opt-in) experimental OpenMetrics 2.0 via `WithFormats`, with pooled buffers, gzip compression, and a default concurrent scrape limit of 4 (`WithMaxRequestsInFlight`).
* **HTTP instrumentation** - The `httpmetrics` package records latency (with `error_type` on both servers and clients) and requests in flight using OpenTelemetry names, configured via `ServerConfig` / `ClientConfig` with request filtering, bounded RPC `Procedures` allowlisting, and `RecordPattern` for `http.TimeoutHandler`. With stable routes and series, the default wrappers add no allocations per client request and one per server request (the response writer).
* **RPC instrumentation** - The `rpcmetrics` package records ConnectRPC and gRPC server/client call durations, active calls, canonical status codes, and `error_type` via zero-allocation `Start`/`End` calls without importing any RPC framework.
* **Log counts** - The `slogmetrics` package wraps a `log/slog` handler to count the records a program logs, by level, as `log_messages_total{level}` (auto-striped by default), without allocating per record.
* **OTLP export** - The `otlp` package pushes cumulative metrics to an OpenTelemetry Collector or Prometheus over OTLP/HTTP in protobuf, with explicit configuration (`Config.Transport`, `Config.OnWarning`), gzip compression enabled by default, retries that honor `Retry-After`, an optional request size limit and a final export on shutdown.
* **Overload protection** - The `overload` package adapts admission to server capacity using saturation heuristics, an optional `Pool` helper, hard `MaxInFlight` backstops, per-client fair shares, priorities, live mode switching (`ModeEnforce`/`ModeDryRun`/`ModeOff`), and protocol-specific retry responses. It needs no RPC libraries.
* **Test helpers** - The `notchtest` package reads a registry's samples, families, native histograms, and exemplars directly in tests and compares text output with normalized label order and a line diff on mismatch.

Have a look at the [package documentation](https://pkg.go.dev/github.com/novabyte/notch) for the reference, and at [`example_test.go`](example_test.go), [`collectors/example_test.go`](collectors/example_test.go), [`otlp/example_test.go`](otlp/example_test.go), [`httpmetrics/example_test.go`](httpmetrics/example_test.go), [`rpcmetrics/example_test.go`](rpcmetrics/example_test.go), [`slogmetrics/example_test.go`](slogmetrics/example_test.go), [`overload/example_test.go`](overload/example_test.go) and [`notchtest/example_test.go`](notchtest/example_test.go) for runnable examples.

## Getting Started

Notch requires Go 1.26 or later.

1. Add Notch to your module.

   ```sh
   go get github.com/novabyte/notch
   ```

2. Create a registry, register the collectors you want, create metrics on a scope of it, and serve it:

   ```go
   reg := notch.NewRegistry()
   if err := collectors.RegisterDefaults(reg.Scope()); err != nil {
       return err
   }

   api := reg.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api"})
   requests := notch.Must(api.CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
   latency := notch.Must(api.Histogram("request_duration_seconds", "Request latency.", notch.DefaultBuckets()))

   // Serve /metrics on a dedicated internal/admin mux rather than the public API mux.
   adminMux := http.NewServeMux()
   adminMux.Handle("GET /metrics", reg.Handler(notch.WithMaxRequestsInFlight(2)))

   start := time.Now()
   // Handle a request.
   latency.ObserveSince(start)
   requests.With("ok").Inc()
   ```

## Operating a server

**Scrapes.** Each registry collects one scrape or export at a time. `Registry.Handler` defaults to 4 concurrent scrapes (`WithMaxRequestsInFlight(4)`); pass `0` to disable the cap. Additional GETs receive 503 and `Retry-After: 1` (counted by `notch_scrapes_rejected_total`). Keep callbacks short, honor the `OnCollect` context and never scrape the same registry from a callback. Cancellation cannot interrupt a callback that ignores it.

**Cardinality.** The default soft cap is 2,000 label combinations per vector family, including HTTP and RPC latency histograms, and variable label values default to a 1,024-byte length cap (`WithMaxLabelValueLength`, `0` disables). Set a registry series default with `notch.NewRegistry(notch.WithDefaultMaxSeries(500))` or override one family with `notch.WithMaxSeries(100)`. Zero disables the corresponding limit. Use `WithOnOverflow` and `WithOnCallbackPanic` to hook operational alerts. Scalars, callback families and metrics registered by the `collectors` package do not inherit the series cap.

Use `Tagged` for a fixed set of values such as service or region. Prefer route patterns over raw URLs and avoid user IDs. The cap is shared across scopes, but each distinct set of constant labels can add an extra `__overflow__` series. Counters and histograms accumulate there. For gauges, `Set` overwrites the shared value rather than summing the gauges.

`collectors.RegisterSelf` exposes `notch_series`, `notch_overflow_lookups_total`, `notch_scrapes_rejected_total`, `notch_callback_panics_total`, `notch_invalid_samples_total` and, when expiry is enabled, `notch_series_expired_total`. Check for increasing overflow counts before raising a cap. For dynamic families, `notch.WithIdleTimeout(15*time.Minute)` enables idle expiry. Updating a retained handle restores its series even above the cap.

Each scrape samples activity. Without scrapes, a lookup can sample the family once per idle timeout: on a miss at the cap, or when a new series brings the family to at least 1,024 live series and at least 25% growth since the last sample. The first sample after an update keeps that series for another timeout. A sampling lookup pays for scanning the family; ordinary hits do not. No timer runs, so idle series can remain after a burst if traffic slows. Use regular scrapes or explicit deletion when cleanup must not depend on growth.

**OTLP.** `MaxRequestSize` limits the uncompressed request, not the registry, per-series state, scratch space or retained buffer capacity. An oversized export sends nothing, even with gzip. Reduce cardinality or raise the limit to match the receiver. Export and shutdown can stop waiting for a busy registry when their context expires. Give shutdown its own deadline.

## Protecting HTTP and RPC servers

Mount HTTP routes and ConnectRPC services on a mux, or use a gRPC server's HTTP/2 `ServeHTTP` handler. Wrap the resulting `http.Handler` outside `httpmetrics` so rejected calls do not count as completed work. Keep CORS middleware outside both wrappers. For a server that records worker wait time and the number waiting or working, start in dry-run mode:

```go
scope := reg.Scope()
if err := collectors.RegisterGo(scope, collectors.WithRuntimeMetrics("/sched/latencies:seconds")); err != nil {
    return err
}
server := notch.Must(httpmetrics.NewServer(scope, httpmetrics.ServerConfig{}))
throttle := notch.Must(overload.NewThrottle(scope, overload.ThrottleConfig{
    Heuristics: overload.SaturationHeuristics(100*time.Millisecond, "worker_wait_seconds", "worker_requests"),
    Throughput: overload.HTTPThroughput().In(server.Scope()),
    Mode:       overload.ModeDryRun,
    Classify: func(r *http.Request) overload.Request {
        switch r.URL.Path {
        case "/healthz", "/grpc.health.v1.Health/Check":
            return overload.Request{Priority: overload.Critical}
        }
        return overload.Request{}
    },
}))
defer throttle.Close()
go throttle.Run(ctx)
handler := throttle.Wrap(server.Wrap(mux))
```

Serve `handler` for public API/RPC traffic and expose `/metrics` on a separate internal/admin listener. Cancel `ctx` to stop the control loop; `Close` stops limiting and unregisters its metrics. Use `overload.NewPool` or see [the worker-pool example](overload/example_test.go) for the two application metrics. Pair `httpmetrics` with `rpcmetrics` in ConnectRPC or `grpc-go` interceptors (and `overload.RPCThroughput()` / `overload.Acquire` for native gRPC) so trailer and streaming RPC errors are observed too. For fair shares, classify by a trusted, authenticated client identity—never from spoofable headers.

Measure queueing rather than total RPC duration when streams, slow clients or downstream delays can inflate latency. Choose a target several times the normal time spent holding a worker. Check for unresolved signals and compare `overload_would_shed_total` with useful throughput and recovery before switching to `overload.ModeEnforce` (via config or `throttle.SetMode`).

When shedding is enabled, overloaded HTTP and unary Connect requests receive 503 with `Retry-After` (429 for fair-share sheds). Rejected Connect streams receive an `unavailable` (or `resource_exhausted`) end-of-stream error with `Retry-After`. Rejected gRPC and gRPC-Web calls receive status 14 (or 8 for fair-share sheds) with retry pushback. Admission happens once per stream, not per message. Only retry operations that are safe to repeat.

## Versioning

Notch's pre-1.0 releases are v0.x, so it can run in production before its API is frozen at v1.0.0. Until then, a minor release may change the API, as Go allows for v0 modules; [CHANGELOG.md](CHANGELOG.md) lists each breaking change. OpenMetrics 2.0 output is experimental and outside that promise: it may change in any release.

## Contribute

Bug reports and pull requests are welcome on GitHub. If you'd like to add a feature, please open an issue first to discuss it.

The codebase requires Go 1.26 or later and [Task](https://taskfile.dev). Run the tasks from the repository root:

```sh
task test       # run the tests with the race detector, then the allocation tests and the overload simulation without it
task bench      # run the benchmarks
task lint       # go vet and staticcheck for Linux, macOS and Windows, and gofmt and go mod tidy checks
task e2e        # run the end-to-end tests against Prometheus and the OpenTelemetry Collector in Docker, and against the Prometheus Go client (SUITE=scrape, otlp or diff for one)
task vulncheck  # check for known vulnerabilities
task soak       # run the soak test with the race detector for an hour (SOAKTIME=10m for less)
task fuzz       # run each fuzz test for a minute (FUZZTIME=10m for longer)
```

The **Extended tests** workflow runs nightly and on demand. It runs the race-enabled soak for an hour and fuzzes each target for a minute, including overload and the differential suite. To replay a soak, use `go test -race -run '^TestSoak$' -timeout 65m -v . -args -soak=1h -soak.seed=SEED` with the logged seed. Scheduling can still differ. For a fuzz failure, restore the saved input under the failing package's `testdata/fuzz/` directory and run the `go test -run` command from the failure log.

## License

Apache 2.0, see [LICENSE](LICENSE).
