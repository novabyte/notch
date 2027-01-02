// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package scrape is an end-to-end test of Registry.Handler, httpmetrics and
// the collectors against Prometheus 2 and 3 servers, with the settings that
// change what they ask for and store, which compose.yaml starts. The test
// serves the handlers on port 18080, which the servers scrape through
// host.docker.internal, records metrics while they do, then checks what the
// servers stored through their HTTP APIs against what it recorded. The
// Prometheus 3 servers have their openmetrics2 feature flag, and the jobs
// om2, om2-*, ct-om2 and st-om2 ask for OpenMetrics 2.0, which handlers with
// WithFormats(..., FormatOpenMetrics2) serve; om2-off's handler doesn't, so it gets OpenMetrics
// 1.0.
//
// TestScrape skips unless NOTCH_E2E=1. From the repository root:
//
//	docker compose -f internal/e2e/scrape/compose.yaml up -d --wait
//	NOTCH_E2E=1 go -C internal/e2e test -count=1 -v ./scrape/
//	docker compose -f internal/e2e/scrape/compose.yaml down -v
//
// PROMETHEUS_V3_IMAGE and PROMETHEUS_V2_IMAGE choose the images. The test
// listens on NOTCH_E2E_SCRAPE_ADDR (:18080 by default, on every interface,
// since the servers reach it through the Docker bridge) and finds the
// servers at the ports compose.yaml publishes on NOTCH_E2E_SCRAPE_HOST
// (localhost by default), or at the URLs in NOTCH_E2E_SCRAPE_V3,
// NOTCH_E2E_SCRAPE_V3_CT (with created timestamp ingestion),
// NOTCH_E2E_SCRAPE_V3_ST (with start timestamp storage),
// NOTCH_E2E_SCRAPE_V2 and NOTCH_E2E_SCRAPE_V2_NH (with native
// histograms). With NOTCH_E2E_ARTIFACTS set, it writes each job's last
// scrape, what it negotiated, the servers' API answers and promtool's
// results there.
//
// TestOpenMetrics2Parser needs no servers, so it runs without NOTCH_E2E:
// it decodes the OpenMetrics 2.0 the handlers serve with prometheus/common's
// decoder, whose parser checks each line against the specification's ABNF,
// and compares the families it decodes with what it recorded. task e2e and
// the E2E workflow run it with TestScrape; on its own:
//
//	go -C internal/e2e test -count=1 -run TestOpenMetrics2Parser ./scrape/
//
// The checks of the cgroup collector run only on Linux, and those of the
// process collector on Linux and Windows. On another system, or to
// cover the cgroup collector, run the test in a Linux container that
// publishes the handlers' port:
//
//	docker run --rm -p 18080:18080 --add-host host.docker.internal:host-gateway \
//		-v "$PWD":/src:ro -w /src -e NOTCH_E2E=1 -e NOTCH_E2E_SCRAPE_HOST=host.docker.internal \
//		golang:1.26 go -C internal/e2e test -count=1 -v ./scrape/
//
// compose.yaml publishes the servers' ports on 127.0.0.1 only, which
// host.docker.internal reaches with Docker Desktop. With Docker Engine on
// Linux, it doesn't: run the container with --network host in place of -p,
// --add-host and NOTCH_E2E_SCRAPE_HOST.
package scrape
