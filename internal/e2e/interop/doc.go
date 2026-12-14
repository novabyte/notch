// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package interop is an end-to-end test of Registry.Handler against
// scrapers other than Prometheus, which compose.yaml starts:
// VictoriaMetrics' own scraper (vmagent's code), Grafana Alloy's
// prometheus.scrape and the OpenTelemetry Collector's prometheus receiver.
// All of them store what they scrape in VictoriaMetrics, Alloy and the
// Collector through remote write, and the test reads it back through
// VictoriaMetrics' Prometheus-compatible API. The test serves a registry
// on port 18090, at a path per scrape job, which the scrapers reach
// through host.docker.internal, updates its metrics for a few seconds,
// waits until each job stored two scrapes made after the last update,
// then compares every series VictoriaMetrics stored for the job with what
// it recorded. It encodes what the servers are known to store differently
// by design, by version where that changed: VictoriaMetrics drops NaN
// samples, rounds values that aren't integers to 12 or more significant
// digits and stores native histograms as buckets with vmrange labels,
// Alloy writes le as an OpenMetrics float (1.0) and the Collector adds
// its instrumentation scope as labels.
//
// VictoriaMetrics' job, vm, gets the text format, the only one it asks
// for. alloy and otel ask for OpenMetrics first, their default, and
// alloy-proto and otel-proto for the protobuf format, with native
// histograms.
//
// TestInterop skips unless NOTCH_E2E=1. From the repository root:
//
//	docker compose -f internal/e2e/interop/compose.yaml up -d --wait
//	NOTCH_E2E=1 go -C internal/e2e test -count=1 -v ./interop/
//	docker compose -f internal/e2e/interop/compose.yaml down -v
//
// VICTORIAMETRICS_IMAGE, ALLOY_IMAGE and COLLECTOR_IMAGE choose the
// images. The test listens on NOTCH_E2E_INTEROP_ADDR (:18090 by default,
// on every interface, since the scrapers reach it through the Docker
// bridge) and finds the servers at the ports compose.yaml publishes on
// NOTCH_E2E_INTEROP_HOST (localhost by default), or at the URLs in
// NOTCH_E2E_INTEROP_VM, NOTCH_E2E_INTEROP_ALLOY and
// NOTCH_E2E_INTEROP_COLLECTOR (the Collector's own metrics, which name
// its version). With NOTCH_E2E_ARTIFACTS set, it writes each job's last
// scrape, what it negotiated, the servers' versions and VictoriaMetrics'
// answers there.
package interop
