// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package notchtest reads the metrics of a notch.Registry in tests of the
// code that records them. It reads them as a scraper does, from the text
// format Registry.AppendText writes, so each call scrapes the registry and
// runs its OnCollect functions, and it needs no other API of package
// notch.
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
// Names are those of the text format: a counter's sample has the
// counter's name, and a histogram's samples are its _bucket samples, with
// their le labels, its _sum and its _count. In a registry created with
// notch.WithUTF8Names, AppendText escapes names that aren't classic with
// underscores, so the samples and output of a.b_total are named a_b_total.
// The family, sample and label names given to Samples, Value and Compare
// may be either: a.b_total finds a_b_total. Values are float64s, so counts
// are exact up to 2^53.
package notchtest
