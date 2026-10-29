// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest_test

import (
	"fmt"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/notchtest"
)

func Example() {
	// The test passes the code a scope of a registry of its own.
	reg := notch.NewRegistry()
	requests := notch.Must(reg.Scope().CounterVec("requests_total", "Requests handled.", []string{"code"}))
	requests.With("200").Add(2)
	requests.With("404").Inc()

	v, err := notchtest.Value(reg, "requests_total", notch.Labels{"code": "200"})
	fmt.Println(v, err)

	err = notchtest.Compare(reg, `
		# HELP requests_total Requests handled.
		# TYPE requests_total counter
		requests_total{code="200"} 2
		requests_total{code="404"} 2
	`, "requests_total")
	fmt.Println(err)
	// Output:
	// 2 <nil>
	// notchtest: metrics differ (-want +got):
	//   # HELP requests_total Requests handled.
	//   # TYPE requests_total counter
	//   requests_total{code="200"} 2
	// - requests_total{code="404"} 2
	// + requests_total{code="404"} 1
}

func ExampleSamples() {
	reg := notch.NewRegistry()
	latency := notch.Must(reg.Scope().Histogram("latency_seconds", "Latency.", []float64{0.1, 1}))
	latency.Observe(0.05)
	latency.Observe(0.5)

	samples, err := notchtest.Samples(reg, "latency_seconds")
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, s := range samples {
		fmt.Println(s)
	}
	// Output:
	// latency_seconds_bucket{le="0.1"} 1
	// latency_seconds_bucket{le="1"} 2
	// latency_seconds_bucket{le="+Inf"} 2
	// latency_seconds_sum 0.55
	// latency_seconds_count 2
}
