# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Until v1.0.0, a minor release may change the API; each such change is listed under Changed or Removed and starts with **Breaking:**.

## [Unreleased]

### Added

- `rpcmetrics`: New zero-dependency package recording ConnectRPC and `grpc-go` server/client call durations, active calls, canonical status codes, `error_type`, optional `Procedures` allowlists, and trace exemplars with zero steady-state allocations (`Start`/`End`/`EndPanic`).
- `overload`: Promoted from `x/overload` to `overload` with `NewPool`, `Acquire`/`Lease`/`Decision`, `MaxInFlight` hard concurrency backstop, `RPCThroughput`, `Mode` (`ModeEnforce`, `ModeDryRun`, `ModeOff`) with live `SetMode`, `StalePolicy` (`StaleFailOpen`, `StaleHoldLast`, `StaleFallbackLimit`), `OnStep`, `Signal.WhereNot`, `Signal.In`, and full SRE control-loop metrics.
- `httpmetrics`: Added `error_type` label on server metrics (`""`, 5xx, `"panic"`, `"timeout"`, `"canceled"`), `ServerConfig.Procedures` bounded RPC allowlist, `ServerConfig.Filter`, `RecordPattern` + `ServerConfig.CapturePattern` for `http.TimeoutHandler`, and `Scope`/`DurationMetric`/`ActiveMetric` descriptors.
- `collectors`: Added `RegisterDefaults`, additive selective `WithRuntimeMetrics` / `WithRuntimeMetricFilter` options on `RegisterGo` and `RegisterGoRuntimeMetrics`, `notch_collector_read_errors_total`, and `RegisterSelf` metrics `notch_scrapes_rejected_total`, `notch_callback_panics_total`, and `notch_invalid_samples_total`.
- `notchtest`: Added `Families` and `Exemplars` backed directly by registry collection for full metadata, native-histogram, start-time, and exemplar inspection.
- `slogmetrics`: Added `Option` / `WithCounterOptions` to `NewHandler` and enabled `notch.WithAutoStripes()` by default on `log_messages_total`.
- Core: Added `WithAutoStripes`, `WithoutStripes`, `WithMaxLabelValueLength` (default 1,024 bytes), `WithOnOverflow`, `WithOnCallbackPanic`, `Histogram.ObserveDurationWithExemplar`, `Histogram.ObserveSinceWithExemplar`, `WithFormats`, and `otlp.Config.OnWarning`.

### Changed

- **Breaking:** `CounterFunc`, `GaugeFunc`, `CounterVecFunc`, `GaugeVecFunc`, and `Scope.OnCollect` callbacks now accept `context.Context`; `Registry.OnCollect` was removed in favor of `Scope.OnCollect`; `Values.Set` panics on arity mismatch; 0-label `Scope.*Vec` is rejected; collector families conflict with application metrics (`ErrConflict`).
- **Breaking:** `WithNativeBuckets()` takes no arguments (`WithNativeBucketFactor` and `WithNativeMaxBuckets` configure it separately), `WithNativeReset` was removed, `WithStripes(n)` requires `n >= 2`, and `WithDefaultMaxSeries` panics on negative values.
- **Breaking:** `Registry.Handler` replaced `WithoutOpenMetrics` / `WithOpenMetrics2` with `WithFormats(...Format)` and defaults `WithMaxRequestsInFlight` to `4` (`0` disables).
- **Breaking:** `otlp` replaced `Config.Client` with `Config.Transport`, made `CompressionGzip` the default, changed `AppendRequest` to accept `context.Context` and return `([]byte, error)`, and separated warnings from `PartialSuccessError`.
- **Breaking:** `httpmetrics` replaced functional `Option`s with `ServerConfig` and `ClientConfig` structs.
- **Breaking:** `overload` replaced `DryRun` with `Mode`, removed `ServerHeuristics`, `ConcurrencyHeuristic`, and `ThrottleConfig.Now` (using Go's monotonic clock and `testing/synctest` in tests), changed `Priority` to `int8` (`Low = -1`, `Normal = 0`, `Critical = 1`), and emits `0` (not `+Inf`) on unlimited Prometheus gauges.
- **Breaking:** `collectors.RegisterProcess` is now Linux-only (matching `RegisterCgroup` and containerized Linux server deployments), returning `errors.ErrUnsupported` on macOS and Windows.
- **Breaking:** `notchtest.Samples`, `Value`, and `Compare` select families by exact registered UTF-8 names without underscore-escaping collisions; `Compare` normalizes label order on sample lines and `Families` reports zero `Created` / `NoStart: true` for `CounterFunc` families.

### Fixed

- Core & wire: Fixed wall-clock drift on exemplars/`_created`, `WithIdleTimeout` protecting non-zero gauges, `index.insert` half-occupancy rebuilds, shrinking detached/scrape/cell maps and large scrape buffers (`r.shown`, `r.labelBuf`), `CloseLong` varint encoding, `_total_total` double-stripping, `Accept` header negotiation, `WithOnOverflow` panic isolation, and scrape context cancellation.
- `otlp`: Rejects HTTP `<200` (including `101`) before reading bodies, closes redirected request bodies, handles `NaN`/`±Inf` in exponential histograms, detects malformed 2xx responses, shrinks buffers on zero-point/error exports and encoder scratch slices, recursively redacts nested `*url.Error` and body-read errors, and truncates error bytes before string allocation.
- `overload`: Fixed fail-open panic ordering (logging strictly outside `stepMu` and failing fully open even with finite `MaxLimit`), skipped/timed-out steps no longer refresh `StalePolicy` staleness, `StaleFallbackLimit` applies from open state, `Classify` panics fail open, fair-share sheds no longer starve `Low` traffic server-wide, preserved idle state across 1→8 shard expansion above 2,000 RPS, restored zero-allocation shed responses across all protocols with bounded media-type reflection and `HEAD` handling, preserved `Flusher`/`Hijacker`/`ReaderFrom`/`StringWriter` and gRPC server-error goodput detection in `Wrap`, scoped multi-pool `Pool.Heuristics` names with positive `<name>_queued` thresholds, and filtered `HTTPThroughput()`/`RPCThroughput()` by `error_type=""`.
- `httpmetrics` & `rpcmetrics`: Matched `DurationBuckets` rounding, fixed `ReadFrom` (`http.ErrContentLength`, `io.WriterTo`) and `FlushError` post-commit status tracking, captured `r.Method` pre-handler, cloned `Buckets`, kept `"seconds"` unit middleware-owned, closed `resp.Body` on client exemplar callback panics, rejected empty segments in `Procedures`, distinguished `"timeout"` from `"canceled"` on server requests, and fixed `rpcmetrics.GRPCStatusCode` unsigned bounds check on 32-bit platforms.
- `collectors`: Dropped system-wide `ENFILE` from `openFds = maxFds`, verified `PROC_SUPER_MAGIC` with `EINTR` retry and bracketed fd cross-check on Linux `statFds`, bounded procfs/cgroup file reads with buffer shrinking, reported cgroup parse/missing-key errors, fixed `readProcessStart` tick overflow, ranked `cgroup2` mounts by specificity, guarded empty cgroup roots, added tri-state ancestor limit probing, retained initial probe samples, returned `ErrUnsupported` when `RegisterProcess` reads 0 metrics, set `NoStart: true` on `RegisterSelf` historical counters, and skipped non-cumulative Go histograms and redundant midpoint sums.

## [0.10.0] - 2026-12-30

### Added

- `x/overload`: `ThrottleConfig.Logger` allows injecting a `*slog.Logger` for panic recovery logging (defaults to `slog.Default()`).
- `SECURITY.md` documenting private vulnerability reporting and operational security guidance.

### Changed

- **Breaking:** Variable-label vectors default to 2,000 series per family. `WithDefaultMaxSeries` sets the registry default, including for HTTP latency histograms. `WithMaxSeries` overrides it for one family. Zero means unlimited. Fixed-cardinality vectors in `slogmetrics` and `x/overload` opt out with `WithMaxSeries(0)`.
- **Breaking:** `otlp` now focuses on cumulative OTLP/HTTP protobuf export with explicit `Config` and typed `Compression` (`CompressionNone`, `CompressionGzip`); JSON encoding, delta/LowMemory temporality, `OTEL_*` environment variable parsing, and HTTP/2 string-matching retry heuristics were removed.
- **Breaking:** `collectors.RegisterProcess` now targets Linux and Windows (macOS process collection was removed) and uses standard library `os.Open` for `/proc` and cgroup reads.
- **Breaking:** `httpmetrics` collapsed `ServerOption` and `ClientOption` into a single `Option` type and removed `Route` (wrap `http.ServeMux` directly with `Server.Wrap`—placing middleware that copies the request outside `Wrap` or inside mux handlers—or use `WithRoute` for other routers).
- Creating hundreds of thousands of series in a family before its first scrape no longer pauses for several milliseconds each time the family's list of new series fills up.
- With `WithIdleTimeout`, a growing family of at least 1,024 series can now check for idle series after 25% growth instead of doubling. A full family can reclaim idle slots on a lookup that would otherwise overflow, even without scrapes.
- Families release empty detached-series maps and shrink oversized indexes and scrape lists after a burst.
- OTLP exports stop encoding oversized requests early when `MaxRequestSize` is set. The limit applies before compression.

### Fixed

- An OTLP export or shutdown waiting for another scrape can return when its context expires without sending an incomplete request.
- `otlp` checks already-canceled contexts before acquiring the export semaphore and copies `*url.Error` values instead of mutating them in place during URL redaction.
- `httpmetrics` no longer mutates pooled response writers after handler return.
- `x/overload` registers throttle vector metrics atomically and refunds the exact per-client token interval on rejection.
- `notchtest.Samples`, `Value`, and `Compare` return `notch.ErrInvalid` on a nil registry instead of panicking.
- `slogmetrics` returns the receiver unchanged from `WithAttrs(nil)` and `WithAttrs([]slog.Attr{})`.
- Unregistering a vector callback that panics no longer leaves its series behind, so a replacement can reuse the same labels.
- `x/overload` recognizes gRPC media types with whitespace before parameters and no longer treats unrelated types such as `application/grpc-websocket` as gRPC-Web.
- Deduplicated pending series changes before settling in `family.mergeChanges`, preventing duplicate series, leftover entries, or slice-bounds panics during concurrent idle detach/reattach cycles.
- Synchronized `otlp` request body `Read` and `Close` so a concurrent transport close cannot release export buffer ownership while a read is still in progress.
- `Histogram.ObserveDuration` and `ObserveSince` use `float64(d)/1e9` to match `DurationBuckets` rounding, and `ExponentialBucketsRange` falls back to log-space interpolation when `hi/lo` overflows.
- `httpmetrics.Client` records elapsed latency immediately after `RoundTrip` returns, before error classification and series lookup.
- `collectors.RegisterCgroup` retains the previous limit when any file in the cgroup limit hierarchy fails to read or parse.
- Empty text and protobuf scrapes reset the format's size estimate and release a retained oversized scrape buffer once no format needs it.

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
