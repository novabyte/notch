# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Until v1.0.0, a minor release may change the API; each such change is listed under Changed or Removed and starts with **Breaking:**.

## [Unreleased]

### Changed

- Creating hundreds of thousands of series in a family before its first scrape no longer pauses for several milliseconds each time the family's list of new series fills up.

## [0.9.0] - 2026-12-18

The first preview release. It requires Go 1.26 or later and has no dependencies outside the standard library. The `x/overload` package and OpenMetrics 2.0 output are experimental and may change in any release.

### Added

- Counters, float counters, gauges, int gauges and histograms, with labeled families (`CounterVec`, `GaugeVec`, `HistogramVec`, ...). Bucket helpers give exact decimal bounds, such as 0.3 rather than 0.30000000000000004.
- A `Registry` with no global default. Metrics are created on scopes, which add name prefixes (`Sub`) and constant labels (`Tagged`). Registration validates names, labels and units, returns errors rather than panicking, and returns the existing metric when the same one is registered again.
- `NewDiscard` returns a scope whose metrics are never exported, for libraries used without metrics. It validates registrations as a registry does.
- Funcs that report values computed at scrape time (`CounterFunc`, `GaugeFunc`, `CounterVecFunc`, `GaugeVecFunc`), and `OnCollect` hooks that run before each scrape.
- Cardinality limits: `WithMaxSeries` caps a family's series, sending the rest to an overflow series, and `WithIdleTimeout` drops series that stop being updated. `Delete` and `Reset` remove series.
- Low contention: histograms, and counters with `WithStripes`, spread their writes over several cache lines.
- No allocations when recording a value, looking up an existing series, or scraping.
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

[Unreleased]: https://github.com/novabyte/notch/compare/v0.9.0...HEAD
[0.9.0]: https://github.com/novabyte/notch/releases/tag/v0.9.0
