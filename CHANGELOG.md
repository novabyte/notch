# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Until v1.0.0, a minor release may change the API; each such change is listed under Changed or Removed and starts with **Breaking:**.

## [Unreleased]

### Changed

- **Breaking:** `overload.Throttle.Wrap` no longer exempts CORS preflight `OPTIONS` requests as `Critical` by default when `Classify` is nil (all requests default to `Normal`), and degrades panicking `Classify` callbacks to `Normal` anonymous requests so `MaxInFlight` and rate limits remain enforced.
- **Breaking:** `rpcmetrics` servers now set `error_type` only for server-fault status codes (`unknown`, `deadline_exceeded`, `unimplemented`, `internal`, `unavailable`, `data_loss`, `_OTHER`) and panics (`"panic"`), matching `overload.RPCThroughput` goodput semantics while `rpc_status_code` continues to record every canonical status code.
- **Breaking:** `collectors.RegisterGoRuntimeMetrics` now validates requested runtime metric names against eligible `runtime/metrics` entries (returning `notch.ErrInvalid` on unknown or ineligible names) and returns `notch.ErrConflict` when re-registered in the same scope with a different name set.
- **Breaking:** `slogmetrics.NewHandler` now accepts `...notch.Option` directly instead of `Option` / `WithCounterOptions`.
- `otlp` now omits histogram and exponential-histogram `sum` fields when a series has observed negative values, rejects HTTP 2xx export responses exceeding the response size limit, and rejects endpoints with bare `#` fragments or raw whitespace.
- Cumulative series start times remain frozen at creation across wall-clock steps while gauges and exemplar timestamps track resynced wall time.

### Fixed

- `overload`: Fixed live `ModeDryRun` / `ModeEnforce` switching shed-rate underflow, isolated panicking loggers so fail-open admission and step recovery never crash, stopped holding the controller lock across signal callbacks (preventing reentrant `SetMode`/`Close` deadlocks), linearized `SetMode` and `Close` state transitions, eliminated shared mutable shed header slices and `ResponseWriter` pooling hazards in `Wrap`, matched lowercase `Trailer:grpc-status` headers for direct gRPC goodput, detected growing `__overflow__` series in `HTTPThroughput`/`RPCThroughput` to fall back to direct goodput, reset fair-share state on `ModeOff`, decoupled direct counter and per-selector registry timestamps from slow callbacks, escaped UTF-8 scopes in `Signal.In`, excluded `Critical` leases from direct goodput, and prevented reappearing idle or transient `CounterVecFunc` series from spiking rate or quantile deltas.
- Core registry: Fixed collector and `VecFunc` unregister/re-registration races during scrapes, staged `VecFunc` updates for atomic publication, kept slow scrape callbacks from blocking unrelated targeted reads (`overload`) while preserving per-func serialization, context cancellation, and zero-allocation named scalar reads, fixed double-counted wall-clock offsets on OpenMetrics 2.0 histogram exemplars and native histogram negative-sum ordering, enforced raw label-value length bounds before UTF-8 sanitization, cleaned up panicking vector callbacks without affecting sibling scopes, and checked scrape cancellation through the final family.
- `collectors`: Exempted internal self-collector metrics from label-value length caps and aligned `notch_callback_panics_total` help text with all recovered callbacks.
- `otlp`: Redacted credentials across nested, wrapped, multi-error, and panicking transport error trees, fixed `Run` cancellation cleanup on transport panics and `Shutdown` `OnWarning` reentrancy, fixed per-export high-water scratch buffer retention for mixed histogram sizes, and ensured compressed buffers shrink across zero-point exports.

## [0.10.0] - 2027-01-02

### Added

- `rpcmetrics`: New zero-dependency package recording ConnectRPC and `grpc-go` server and client call durations, active calls, canonical status codes, `error_type`, and trace exemplars without steady-state allocations (`Config`, `Start`/`End`/`EndPanic`, `CodeOK`, `Server.Scope`).
- `overload`: Added zero-allocation `Acquire`/`Lease`/`Decision`, hard `MaxInFlight` concurrency backstops (`Throttle.InFlight`, `ReasonInFlight`), `RPCThroughput`, live operating modes (`ModeEnforce`, `ModeDryRun`, `ModeOff` via `Throttle.Mode`/`SetMode`), `ThrottleConfig.Logger`, `Signal.In`, `Heuristic.Group`, and control-loop health metrics (`overload_state`, `overload_inflight`, `overload_fuse_blows_total`, `overload_clients_overflow_total`, `overload_last_step_timestamp_seconds`).
- `httpmetrics`: Added `Server.Scope()` for scoping overload throughput signals.
- `collectors`: Added `RegisterDefaults` (skipping unsupported platform collectors), optional metric-name selection on `RegisterGoRuntimeMetrics(scope, names...)`, and `RegisterSelf` metrics for rejected scrapes, callback panics, and invalid samples.
- `notchtest`: Added `Families` backed directly by registry collection for inspecting metadata, native histograms, start times, and exemplars.
- `slogmetrics`: Added `Option` / `WithCounterOptions` to `NewHandler` and enabled auto-striping by default on `log_messages_total`.
- Core: Added `WithDefaultMaxSeries`, `WithMaxLabelValueLength` (default 1,024 bytes), `WithAutoStripes`, `WithoutStripes`, `WithOnOverflow`, `WithOnCallbackPanic`, `Histogram.ObserveDurationWithExemplar`, `Histogram.ObserveSinceWithExemplar`, `WithFormats`, and `otlp.Config.OnWarning`.
- Added `SECURITY.md` documenting private vulnerability reporting and operational security guidance.

### Changed

- **Breaking:** Variable-label vectors default to 2,000 series per family (including HTTP and RPC latency histograms). `WithDefaultMaxSeries` sets the registry default, `WithMaxSeries` overrides one family, and zero disables the limit. Fixed-cardinality vectors in `slogmetrics` and `overload` opt out with `WithMaxSeries(0)`.
- **Breaking:** `CounterFunc`, `GaugeFunc`, `CounterVecFunc`, and `GaugeVecFunc` callbacks now accept `context.Context`. `Registry.OnCollect` was removed in favor of `Scope.OnCollect`, `Values.Set` panics on arity mismatch, 0-label `Scope.*Vec` is rejected, and collector families conflict with application metrics (`ErrConflict`).
- **Breaking:** `WithNativeBuckets()` takes no arguments (`WithNativeBucketFactor` and `WithNativeMaxBuckets` configure it separately), `WithNativeReset` was removed, `WithStripes(n)` requires `n >= 2`, and `WithDefaultMaxSeries` panics on negative values.
- **Breaking:** `Registry.Handler` replaced `WithoutOpenMetrics` and `WithOpenMetrics2` with `WithFormats(...Format)` and defaults `WithMaxRequestsInFlight` to 4 (`0` disables).
- **Breaking:** `otlp` now focuses on cumulative OTLP/HTTP protobuf export with explicit `Config` and typed `Compression` (`CompressionGzip` default, `CompressionNone`). Removed `Exporter.AppendJSON`, `Temporality`, `Config.Protocol`, `Config.Temporality`, `Config.Client` (replaced by `Config.Transport`), `Config.EnvCredentials`, `Config.Getenv`, and `OTEL_*` environment parsing; `AppendRequest` now takes `context.Context` and returns `([]byte, error)`, non-fatal warnings report via `Config.OnWarning` rather than `PartialSuccessError`, and `NewExporter` rejects non-`http`/`https` endpoints and disables redirects.
- **Breaking:** `httpmetrics` replaced functional options and `Route` middleware with `ServerConfig` and `ClientConfig` structs (`Server.Wrap` reads `http.ServeMux` patterns directly), and added an `error_type` label (`""`, 5xx, `"panic"`, `"timeout"`, `"canceled"`) to `http_server_request_duration_seconds`.
- **Breaking:** Promoted `github.com/novabyte/notch/x/overload` to `github.com/novabyte/notch/overload`. `Throttle.Admit` now returns `Decision` instead of `bool`, `ThrottleConfig.DryRun` was replaced by `Mode`, `WaitHeuristic` takes `(name, histogram, target)`, `Priority` is now `int8` (`Low = -1`, `Normal = 0`, `Critical = 1`), `ServerHeuristics`, `ConcurrencyHeuristic`, `ThrottleConfig.Now`, `ThrottleConfig.InitialLimit`, and `ThrottleConfig.Fuse`/`FusePolicy` were removed, and unlimited Prometheus gauges emit `0` instead of `+Inf`.
- **Breaking:** `collectors.RegisterProcess` is now Linux-only (matching `RegisterCgroup`), returning `errors.ErrUnsupported` on macOS and Windows. `RegisterGoRuntimeMetrics` now accepts variadic metric names (`func(*notch.Scope, ...string) error`).
- **Breaking:** `notchtest.Samples`, `Value`, and `Compare` select families by exact registered UTF-8 names without underscore-escaping collisions, and `Compare` normalizes label order on sample lines.
- Creating hundreds of thousands of series in a family before its first scrape no longer stalls when draining pending series, and families shrink oversized indexes, detached maps, and scrape buffers after bursts.
- With `WithIdleTimeout`, growing families of at least 1,024 series sweep after 25% growth and reclaim idle slots on lookups at capacity even without scrapes.
- `overload` shards its GCRA token bucket across 8 cache-line-padded shards above 5,000 RPS to reduce multi-core contention.

### Fixed

- Kept exemplar and `_created` timestamps resilient to wall-clock jumps and scheduling pauses.
- Prevented duplicate series, leftover entries, or panics during concurrent idle detach and reattach cycles.
- Protected non-zero gauges from `WithIdleTimeout` expiry and isolated `WithOnOverflow` callback panics.
- Honored context cancellation during scrapes and prevented double-stripping `_total_total` counter names or mis-negotiating `Accept` headers.
- Unregistering a vector callback that panics no longer leaves its series behind.
- `Histogram.ObserveDuration` and `ObserveSince` match `DurationBuckets` rounding, and `ExponentialBucketsRange` handles `hi/lo` overflow cleanly.
- `otlp` stops encoding oversized requests early before compression, honors context deadlines while waiting for collection, synchronizes request body `Read`/`Close`, rejects HTTP `<200` responses before reading bodies, closes redirected request bodies, handles `NaN`/`±Inf` in exponential histograms, detects malformed 2xx responses, and recursively redacts credentials in nested errors without mutating `*url.Error`.
- `overload` fails open before logging panics (even with finite `MaxLimit`), registers vector metrics atomically, refunds exact per-client token intervals on rejection, avoids starving `Low` traffic after another client's fair-share shed, avoids overcutting the limit while a post-overload queue drains, handles `HEAD` requests and gRPC media-type whitespace accurately, preserves `Flusher`/`Hijacker`/`ReaderFrom`/`StringWriter` and gRPC server-error goodput in `Wrap`, and filters `HTTPThroughput()`/`RPCThroughput()` to non-error completions.
- `httpmetrics` no longer mutates pooled response writers after handler return, records client latency immediately on `RoundTrip` return, captures `r.Method` before calling handlers, clones `Buckets`, closes `resp.Body` if a client exemplar callback panics, tracks status across `ReadFrom`/`FlushError`, and distinguishes `"timeout"` from `"canceled"` on server requests.
- `collectors` verifies procfs before trusting `/proc/self/fd` size on Linux, bounds procfs and cgroup file reads, selects the most specific matching `cgroup2` mount, retains previous cgroup limits on unreadable ancestors, returns `ErrUnsupported` when `RegisterProcess` reads no metrics, and skips non-cumulative Go runtime histograms.
- `notchtest.Samples`, `Value`, and `Compare` return `notch.ErrInvalid` on a nil registry instead of panicking.
- `slogmetrics` returns the receiver unchanged from `WithAttrs(nil)` and `WithAttrs([]slog.Attr{})`.

## [0.9.0] - 2026-12-18

The first preview release. It requires Go 1.26 or later and has no dependencies outside the standard library. The `x/overload` package and OpenMetrics 2.0 output are experimental and may change in any release.

### Added

- Counters, float counters, gauges, int gauges and histograms, with labeled families (`CounterVec`, `GaugeVec`, `HistogramVec`, ...). Bucket helpers give exact decimal bounds, such as 0.3 rather than 0.30000000000000004.
- A `Registry` with no global default. Metrics are created on scopes, which add name prefixes (`Sub`) and constant labels (`Tagged`). Registration validates names, labels and units, returns errors rather than panicking, and returns the existing metric when the same one is registered again.
- `NewDiscard` returns a scope whose metrics are never exported, for libraries used without metrics. It validates registrations as a registry does.
- Funcs that report values computed at scrape time (`CounterFunc`, `GaugeFunc`, `CounterVecFunc`, `GaugeVecFunc`), and `OnCollect` hooks that run before each scrape.
- Cardinality limits: `WithMaxSeries` caps a family's series, sending the rest to an overflow series, and `WithIdleTimeout` drops series that stop being updated. `Delete` and `Reset` remove series.
- Low contention: histograms, and counters with `WithStripes`, spread their writes over several cache lines.
- Allocation-free steady-state updates, lookups of existing series with valid UTF-8 labels and text encoding into a reusable buffer.
- `Registry.Handler` serves the Prometheus text format, OpenMetrics 1.0 and the Prometheus protobuf format, chosen by the scraper's `Accept` header, with gzip. Options add `_created` samples, keep Prometheus 2 on the text format, and limit concurrent scrapes.
- Native histograms (`WithNativeBuckets`), with an optional reset instead of lowering the resolution (`WithNativeReset`).
- Exemplars, opt-in per family (`WithExemplars`), recorded with `AddWithExemplar` and `ObserveWithExemplar` without a tracing dependency.
- UTF-8 metric and label names, opt-in per registry (`WithUTF8Names`), quoted for Prometheus 3 and escaped for older scrapers.
- **Experimental:** OpenMetrics 2.0 output, opt-in per handler (`WithOpenMetrics2`).
- The `collectors` package: Go runtime metrics (`RegisterGo`, `RegisterGoRuntimeMetrics`), process metrics on Linux, macOS and Windows (`RegisterProcess`), cgroup v2 metrics on Linux (`RegisterCgroup`), build information (`RegisterBuildInfo`), `database/sql` pool statistics (`RegisterDB`) and the registry's own metrics (`RegisterSelf`).
- The `httpmetrics` package records the latency and requests in flight of HTTP servers (`Server.Wrap`) and clients (`Client.Wrap`), with the OpenTelemetry semantic conventions' names and routes from `ServeMux` patterns or routers such as chi.
- The `slogmetrics` package counts the records a program logs with `log/slog`, by level.
- The `notchtest` package reads a registry's samples in tests and compares its output with expected text.
- The `otlp` package pushes metrics over OTLP/HTTP, in protobuf or JSON, to an OpenTelemetry Collector, Prometheus or another backend. It's configured by the standard `OTEL_*` environment variables, retries failed exports, exports one last time on `Shutdown`, and supports delta temporality.
- **Experimental:** the `x/overload` package sheds load from HTTP, gRPC and ConnectRPC servers when heuristics it reads from their metrics show overload, such as their latency or the time requests wait for a resource. A `Throttle` adapts its limit several times a second, with fair shares per client and priorities, and answers the requests it sheds in their own protocol.

[Unreleased]: https://github.com/novabyte/notch/compare/v0.10.0...HEAD
[0.10.0]: https://github.com/novabyte/notch/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/novabyte/notch/releases/tag/v0.9.0
