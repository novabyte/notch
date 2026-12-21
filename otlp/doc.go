// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package otlp pushes the metrics of a notch.Registry to an
// OpenTelemetry Protocol (OTLP) endpoint, such as an OpenTelemetry
// Collector or Prometheus, over OTLP/HTTP in the binary protobuf encoding
// or in JSON, and writes them as JSON Lines, the format of OpenTelemetry's
// file exporter.
//
//	exp, err := otlp.NewExporter(reg, otlp.Config{
//		Endpoint: "http://localhost:4318/v1/metrics",
//		Resource: map[string]string{"service.name": "myapp"},
//	})
//	if err != nil {
//		return err
//	}
//	go exp.Run(ctx, func(err error) { log.Print(err) })
//	...
//	// As the program exits, send the latest values.
//	if err := exp.Shutdown(context.Background()); err != nil {
//		log.Print(err)
//	}
//
// Run exports every Config.Interval, Export exports at any time, and
// Shutdown stops Run and exports one last time. An export sends the whole
// registry in one request, and retries it as the OTLP specification says
// (see Export). It scrapes the registry as Registry.AppendText does, and
// its encoding doesn't allocate once its buffer has grown and every series
// has its state: the encoded attributes of a series with labels, and with
// delta temporality its last values.
//
// Export, Run and Shutdown stop collecting if the export context expires
// or the uncompressed request exceeds Config.MaxRequestSize. They send
// no partial request and don't advance deltas. Cancellation is cooperative:
// a callback already running must return before collection can stop.
// The size limit applies to the request, not all memory used by a scrape.
// AppendRequest and AppendJSON always append the complete request.
//
// # Metrics
//
// Metrics keep their Prometheus names, units and labels, so Prometheus
// stores them as it would scrape them. Counters, float counters and
// counter funcs are monotonic sums, gauges, int gauges and gauge funcs
// gauges, and histograms explicit bucket histograms, or exponential
// histograms if they have native buckets (see notch.WithNativeBuckets),
// without their classic buckets, since an OTLP metric has one type. An
// exponential histogram's count includes its observations of NaN, as
// Prometheus counts them, though OTLP says it's the count of its buckets.
// Exemplars (see notch.WithExemplars) go with their data points. A unit
// (see notch.WithUnit) is sent in UCUM, such as s for seconds, when
// Prometheus' OTLP translation maps it back, and otherwise as a UCUM
// annotation, such as {items}, which the translation leaves out of names.
// Labels are string attributes, without those with empty values, as in
// Prometheus.
//
// A series' start time is the time of its _created sample in scrapes: when
// it was created, or for the counters and histograms of the Go runtime and
// process collectors, when the process started. Counter funcs and the
// cgroup collector's counters have none, as in scrapes, since their values
// may count from before they were registered: their points have a
// start_time_unix_nano of 0, unknown, and so does their first delta, which
// carries the whole total. A cumulative series keeps its start in every
// export, and a delta starts where the last one ended. The instrumentation
// scope is github.com/novabyte/notch, with the version of the module when
// the build records it.
//
// Prometheus' default translation strategy, UnderscoreEscapingWithSuffixes,
// drops the word total from inside a counter's name before it appends
// _total, so such a counter, such as go_gc_cycles_total_gc_cycles_total,
// arrives renamed. The other strategies keep every classic name.
//
// # Temporality
//
// Sums and histograms are cumulative unless Config.Temporality asks for
// deltas: Delta sends every one of them as its changes since the last
// successful export, and LowMemory all but counter funcs and the counters
// of the collectors package, which read their sources when collected, the
// specification's asynchronous counters. The registry stores cumulative
// values, so an Exporter keeps the values each series last sent.
//
// The next deltas count from what an export sent only if the endpoint
// accepted it, even with some points rejected (a *PartialSuccessError), so
// a failed export's changes go with the next one; but if the endpoint
// processed a request whose response was lost, the next export sends those
// changes again. A value lower than the one last sent is a reset, sent as
// it is. A NaN, such as a counter func may return, is sent as it is, and
// the next delta counts from the value before it. Exemplars go with the
// first successful export that started after they were recorded; on
// Windows, whose clock moves on only every few milliseconds, one recorded
// as an export starts may go with the next. AppendRequest and
// AppendJSON show what Export would send, but later deltas don't count
// from them.
//
// Prometheus' OTLP receiver drops delta sums and histograms unless a
// feature flag enables them, and still answers with success.
//
// # JSON
//
// With the protocol http/json, Export sends OTLP's JSON encoding, which is
// bigger and slower than the protobuf encoding, but readable by people and
// tools such as jq. Exporter.AppendJSON appends the same request on one
// line, whatever the protocol, for a program that writes JSON Lines. Both
// encodings read the same series and share the state of the Exporter, so
// an Exporter may use both.
//
// # Environment variables
//
// NewExporter reads the environment variables of the OpenTelemetry
// specification, with Config.Getenv or else os.Getenv, as the
// OpenTelemetry SDKs do. They configure an Exporter, but never create one.
// A field of Config comes first, then the variable for metrics, then the
// one for every signal, then the default. Values are trimmed, and a blank
// variable counts as unset.
//
//   - OTEL_EXPORTER_OTLP_METRICS_ENDPOINT is the URL metrics are posted to,
//     like Config.Endpoint. OTEL_EXPORTER_OTLP_ENDPOINT is a base URL that
//     v1/metrics is appended to.
//   - OTEL_EXPORTER_OTLP_METRICS_PROTOCOL and OTEL_EXPORTER_OTLP_PROTOCOL
//     are http/protobuf or http/json, like Config.Protocol, and apply only
//     without Config.Endpoint. With grpc, which isn't supported, the
//     environment's endpoint is ignored too.
//   - OTEL_EXPORTER_OTLP_METRICS_HEADERS and OTEL_EXPORTER_OTLP_HEADERS are
//     comma-separated name=value pairs with percent-encoded values. A
//     malformed pair is skipped, and the others are kept.
//   - OTEL_EXPORTER_OTLP_METRICS_COMPRESSION and
//     OTEL_EXPORTER_OTLP_COMPRESSION are gzip or none.
//   - OTEL_EXPORTER_OTLP_METRICS_TIMEOUT and OTEL_EXPORTER_OTLP_TIMEOUT are
//     the timeout of an export in milliseconds, 0 for none, which
//     OTEL_METRIC_EXPORT_TIMEOUT shortens.
//   - OTEL_METRIC_EXPORT_INTERVAL is the time between the exports of Run in
//     milliseconds.
//   - OTEL_RESOURCE_ATTRIBUTES holds resource attributes as comma-separated
//     key=value pairs with percent-encoded keys and values, and
//     OTEL_SERVICE_NAME replaces its service.name.
//   - OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE is cumulative,
//     delta or lowmemory, like Config.Temporality.
//   - OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE and
//     OTEL_EXPORTER_OTLP_CERTIFICATE are a PEM file of the certificates to
//     trust, and OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE,
//     OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE,
//     OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY and
//     OTEL_EXPORTER_OTLP_CLIENT_KEY a client certificate and its key, for
//     the client NewExporter makes without Config.Client.
//
// The headers and certificates are meant for the environment's endpoint,
// so with Config.Endpoint set, NewExporter reads them only if
// Config.EnvCredentials is, and it never reads the certificates with
// Config.Client set; it ignores the variables it doesn't read with a
// warning that names them. As the specification says, an invalid value is
// ignored, as if the variable weren't set, so the next one applies, with a
// warning logged by slog.Warn that names the variable and quotes its
// value, without passwords, query values and header values:
//
//	notch: ignoring OTEL_EXPORTER_OTLP_COMPRESSION="zstd", want gzip or none
//
// Invalid fields of Config aren't ignored: they're errors from
// NewExporter, wrapping notch.ErrInvalid.
package otlp
