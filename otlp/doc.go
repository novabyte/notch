// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package otlp pushes the cumulative metrics of a notch.Registry to an
// OpenTelemetry Protocol (OTLP) endpoint, such as an OpenTelemetry
// Collector or Prometheus, over OTLP/HTTP in the binary protobuf encoding.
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
// its encoding doesn't allocate once its buffer has grown and every labeled
// series has its cached attributes.
//
// Export, Run and Shutdown stop collecting if the export context expires
// or the uncompressed request exceeds Config.MaxRequestSize. They send
// no partial request. Cancellation is cooperative: a callback already
// running must return before collection can stop. The size limit applies
// to the request, not all memory used by a scrape. AppendRequest also
// honors context cancellation.
//
// # Metrics
//
// Metrics keep their Prometheus names, units and labels, so Prometheus
// stores them as it would scrape them. Counters, float counters and
// counter funcs are cumulative monotonic sums, gauges, int gauges and gauge
// funcs gauges, and histograms explicit bucket histograms, or exponential
// histograms if they have native buckets (see notch.WithNativeBuckets),
// without their classic buckets, since an OTLP metric has one type. An
// exponential histogram's count equals the sum of its finite positive,
// negative and zero buckets (excluding NaN and infinite observations, which
// OTLP exponential buckets cannot represent). A histogram's optional sum is
// omitted when its count is zero, it has observed negative values, or its
// sum is non-finite.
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
// cgroup and database/sql collectors' counters have none, as in scrapes,
// since their values may count from before they were registered: their
// points have a start_time_unix_nano of 0, unknown. The instrumentation
// scope is github.com/novabyte/notch, with the version of the module when
// the build records it.
//
// Prometheus' default translation strategy, UnderscoreEscapingWithSuffixes,
// drops the word total from inside a counter's name before it appends
// _total, so such a counter, such as go_gc_cycles_total_gc_cycles_total,
// arrives renamed. The other strategies keep every classic name.
package otlp
