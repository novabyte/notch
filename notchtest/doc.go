// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package notchtest reads the metrics of a notch.Registry in tests of the
// code that records them. Samples, Value, Families and Exemplars collect
// directly from the registry (running its OnCollect functions and collectors)
// with full fidelity for UTF-8 names, units, start times, native histograms
// and exemplars; Compare compares text-format output with normalized label
// order.
//
//	reg := notch.NewRegistry()
//	srv := newServer(reg.Scope()) // the code under test
//	srv.handle(request)
//
//	if v, err := notchtest.Value(reg, "requests_total", notch.Labels{"code": "200"}); err != nil || v != 1 {
//		t.Errorf("requests_total{code=\"200\"} = %v, %v; want 1", v, err)
//	}
//	if err := notchtest.Compare(reg, `
//		# HELP requests_total Requests handled.
//		# TYPE requests_total counter
//		requests_total{code="200"} 1
//	`, "requests_total"); err != nil {
//		t.Error(err)
//	}
//
// Give each test a registry of its own, from notch.NewRegistry, and pass
// the code a scope of it. A scope from notch.NewDiscard won't do: the Vecs
// of its families add every series up in one, and its registry's scrapes
// are empty, so notchtest finds no samples in it.
//
// For Samples and Value, sample names match the registered family names
// exactly (without underscore escaping collisions in registries created with
// notch.WithUTF8Names): a counter's sample has the counter's name, and a
// histogram's samples are its _bucket samples (with le labels), its _sum and
// its _count. Values are float64s, so counts are exact up to 2^53. Use
// Families and Exemplars to inspect family metadata, native histogram buckets,
// start times and trace exemplars directly.
package notchtest
