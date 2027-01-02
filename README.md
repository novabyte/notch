Notch
===

> Notch up counters, gauges, and histograms in Go, and read them as Prometheus, OpenTelemetry, or OpenMetrics.

It has no dependencies outside the standard library, and steady-state updates, lookups, and buffered scrapes don't allocate.

Notch was created and is maintained by Chris Molozian ([@novabyte](https://github.com/novabyte)) and contributors.

## Features

* **Prometheus-native** - Cumulative counters, gauges, and classic and native histograms, written straight in the text format or OpenMetrics with escaping, `# HELP`, `# TYPE` and `# UNIT` lines, or in the Prometheus protobuf format or (opt-in) OpenMetrics 2.0, which carry native histograms. No reporter or translation layer.
* **No steady-state allocations** - Updates are atomic operations, label lookups of existing series with valid UTF-8 labels hash without locking or allocating, and scrapes append into a reused buffer.
* **Typed labels** - Label names are declared per family and values passed per series, so label sets stay consistent. Scopes add name prefixes and constant labels, and a library takes its scope from the program, which passes `notch.NewDiscard()` for no metrics.
* **Safe registration** - Names, labels, buckets and units are validated, registering the same metric twice returns the existing one, conflicts are errors instead of panics, and the names OpenMetrics needs are reserved. UTF-8 names such as OpenTelemetry's `http.server.request.duration` are opt-in per registry, quoted for Prometheus 3 in OpenMetrics and the text format, and escaped for older scrapers and Prometheus 3's protobuf scrapes.
* **Exemplars** - Counters and histograms can opt in to keeping the trace and span IDs of their latest values, written in OpenMetrics, the protobuf format and OTLP, without a tracing dependency or allocations.
* **Cardinality limits** - Variable-label vectors default to 2,000 series per family (extra label combinations share an overflow series) and cap variable label value length. Idle expiry is opt-in, and series can be deleted explicitly.
* **Low contention** - Histograms spread their writes over several cache lines by default, hot counters can opt in, and integer gauges for requests in flight or queue depths update with one atomic add.
* **Collectors** - The `collectors` package registers Go runtime metrics without stop-the-world pauses (Prometheus defaults, or selected/all `runtime/metrics`), Linux process and cgroup v2 CPU/memory/pressure metrics, build information, `database/sql` connection pool statistics, and the registry's own health and scrape metrics.
* **HTTP handler** - Serves Prometheus text, OpenMetrics 1.0 (with opt-in `_created` samples), Prometheus protobuf, and opt-in experimental OpenMetrics 2.0, with pooled buffers, gzip compression, and bounded concurrent scrapes.
* **HTTP instrumentation** - The `httpmetrics` package records latency, errors and requests in flight for HTTP servers and clients using OpenTelemetry names, with routes from `ServeMux` patterns or custom routers, without allocating per client request and with one allocation per server request.
* **RPC instrumentation** - The `rpcmetrics` package records ConnectRPC and gRPC server and client call durations, active calls, canonical status codes and error types without allocating or importing any RPC framework.
* **Log counts** - The `slogmetrics` package wraps a `log/slog` handler to count the records a program logs, by level, as `log_messages_total{level}`, without allocating per record.
* **OTLP export** - The `otlp` package pushes cumulative metrics to an OpenTelemetry Collector or Prometheus over OTLP/HTTP in protobuf, with gzip compression by default, retries that honor `Retry-After`, an optional request size limit and a final export on shutdown.
* **Overload protection** - The `overload` package sheds load from HTTP, gRPC, gRPC-Web and ConnectRPC servers using saturation heuristics, hard concurrency backstops, per-client fair shares, request priorities and live mode switching, answering shed requests in the protocol they speak without depending on RPC libraries.
* **Test helpers** - The `notchtest` package reads a registry's samples, families, native histograms and exemplars directly in tests and compares text output with normalized label order and a line diff on mismatch.

Have a look at the [package documentation](https://pkg.go.dev/github.com/novabyte/notch) for the reference, and at [`example_test.go`](example_test.go), [`collectors/example_test.go`](collectors/example_test.go), [`otlp/example_test.go`](otlp/example_test.go), [`httpmetrics/example_test.go`](httpmetrics/example_test.go), [`rpcmetrics/example_test.go`](rpcmetrics/example_test.go), [`slogmetrics/example_test.go`](slogmetrics/example_test.go), [`overload/example_test.go`](overload/example_test.go) and [`notchtest/example_test.go`](notchtest/example_test.go) for runnable examples.

## Getting Started

Notch requires Go 1.26 or later.

1. Add Notch to your module.

   ```sh
   go get github.com/novabyte/notch
   ```

2. Create a registry, register the collectors you want, create metrics on a scope of it, and serve it on a dedicated internal/admin listener:

   ```go
   reg := notch.NewRegistry()
   if err := collectors.RegisterDefaults(reg.Scope()); err != nil {
       return err
   }

   api := reg.Scope().Sub("myapp").Tagged(notch.Labels{"service": "api"})
   requests := notch.Must(api.CounterVec("requests_total", "Requests handled, by code.", []string{"code"}))
   latency := notch.Must(api.Histogram("request_duration_seconds", "Request latency.", notch.DefaultBuckets()))

   adminMux := http.NewServeMux()
   adminMux.Handle("GET /metrics", reg.Handler())

   start := time.Now()
   // Handle a request.
   latency.ObserveSince(start)
   requests.With("ok").Inc()
   ```

## Protecting HTTP and RPC servers

Wrap an HTTP, ConnectRPC or gRPC handler with `overload.Throttle` starting in dry-run mode, and pair it with `httpmetrics` (or `rpcmetrics` for native gRPC interceptors):

```go
scope := reg.Scope()
if err := collectors.RegisterGoRuntimeMetrics(scope, "/sched/latencies:seconds"); err != nil {
    return err
}
wait := notch.Must(scope.Histogram("worker_wait_seconds", "Time requests waited for a worker.", notch.DefaultBuckets()))
inPool := notch.Must(scope.IntGauge("worker_requests", "Requests waiting for a worker or holding one."))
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
// Record wait and inPool around your bounded worker or DB pool; see overload/example_test.go.
_, _ = wait, inPool
handler := throttle.Wrap(server.Wrap(mux))
```

Keep `/metrics` on a separate internal listener, derive fair-share keys only from trusted authenticated identities, and see the [`overload` package documentation](https://pkg.go.dev/github.com/novabyte/notch/overload) and [worker-pool example](overload/example_test.go) for details.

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

The end-to-end tests and development tools live in `internal/e2e` and `internal/tools`, separate Go modules, so none of their dependencies reach the `go.mod` of Notch.

## License

Apache 2.0, see [LICENSE](LICENSE).
