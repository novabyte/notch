// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package otlp is an end-to-end test of the otlp package against an
// OpenTelemetry Collector and Prometheus' OTLP receiver. compose.yaml
// starts them, and the tests push to them and read back what they stored:
// the Collector's file exporter writes what it receives to testdata, and
// Prometheus answers queries.
//
// The tests skip unless NOTCH_E2E=1. The Collector appends what it
// receives to files in testdata, and reads the tests' input files from
// testdata/in, which down -v leaves in place, so remove them before each
// run, as task e2e and the E2E workflow do. From the repository root:
//
//	rm -rf internal/e2e/otlp/testdata/*.json internal/e2e/otlp/testdata/in
//	docker compose -f internal/e2e/otlp/compose.yaml up -d --wait
//	NOTCH_E2E=1 go -C internal/e2e test -count=1 -v ./otlp/
//	docker compose -f internal/e2e/otlp/compose.yaml down -v
//
// COLLECTOR_IMAGE and PROMETHEUS_V3_IMAGE choose the images. The tests
// find the servers at the ports compose.yaml publishes, or at the URLs in
// NOTCH_E2E_OTLP_COLLECTOR (the OTLP/HTTP receiver),
// NOTCH_E2E_OTLP_COLLECTOR_AUTH (the receiver that wants a bearer token),
// NOTCH_E2E_OTLP_COLLECTOR_HEALTH, NOTCH_E2E_OTLP_COLLECTOR_TELEMETRY
// and NOTCH_E2E_OTLP_PROMETHEUS, and read the Collector's files from
// NOTCH_E2E_OTLP_DATA (testdata by default). With
// NOTCH_E2E_ARTIFACTS set, they write what the servers received and
// answered there.
package otlp
