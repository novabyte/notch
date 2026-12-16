// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package diff is a differential test of notch against the Prometheus Go
// client, client_golang. TestDifferential generates a random but valid
// program for each of its seeds: families of counters, float counters,
// gauges, int gauges and histograms, classic and native, with help and
// label values that need escaping, constant labels, several instances of a
// family with different constant label values, and a sequence of updates,
// lookups, deletions, resets and scrapes. It applies the program to a
// notch registry and to a client_golang registry, then compares what
// client_golang gathers with notch's scrapes in the protobuf format,
// through Registry.Handler, and in the text format, through AppendText,
// both decoded with prometheus/common's expfmt, after it normalized them:
// label sets, values (NaN equal to NaN, -0 apart from 0), classic buckets,
// sums and counts, and native histograms' schema, zero bucket and buckets
// by index. Values are chosen so the sums don't depend on the order of the
// additions, which notch's stripes change, but in gauges and unstriped
// histograms, which both libraries add up in the order of the updates.
//
// The known differences it allows for are listed, with the reasons, in
// exceptions (diff_test.go). On a mismatch, it shrinks the program to the
// operations and families it needs to fail, and prints it with the seed
// and both normalized outputs. It needs no servers. From the repository
// root:
//
//	go -C internal/e2e test -count=1 ./diff/
//
// -diff.seeds sets the number of seeds (2000 by default, 200 with -short
// and 500 with -race, which slows the programs down 10 times and has
// nothing to check on their one goroutine), and -diff.seed runs one, to
// reproduce a failure:
//
//	go -C internal/e2e test -count=1 -run '^TestDifferential$' ./diff/ -args -diff.seed=42
//
// FuzzDifferential lets the fuzzer's bytes choose the programs. The fuzzer
// minimizes each input that reaches new code, for up to a minute by
// default, which a program's run makes slow, so give it less time:
//
//	go -C internal/e2e test -run '^$' -fuzz '^FuzzDifferential$' -fuzztime 60s -fuzzminimizetime 5s ./diff/
//
// Only this package imports client_golang.
package diff
