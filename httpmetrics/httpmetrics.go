// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// other is the value of a method, status code or error type outside the
// known ones, as in the OpenTelemetry semantic conventions.
const other = "_OTHER"

// epoch is the origin of since.
var epoch = time.Now()

// since returns the monotonic time since epoch. Unlike time.Now, it doesn't
// read the wall clock, which takes longer on some systems. Tests replace
// it.
var since = func() time.Duration {
	return time.Since(epoch)
}

var histogramUnit = notch.WithUnit("seconds")

func defaultBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10}
}

// register registers a latency histogram with the variable labels
// labelNames and a gauge of requests in flight, both or neither.
func register(
	scope *notch.Scope,
	side string,
	labelNames []string,
	buckets []float64,
	extra []notch.Option,
	hasExemplars bool,
) (*notch.HistogramVec, *notch.IntGauge, string, string, error) {
	var durationHelp, activeHelp string
	if side == "server" {
		durationHelp = "Duration of HTTP server requests, until the handler returned."
		activeHelp = "Number of HTTP server requests being handled."
	} else {
		durationHelp = "Duration of HTTP client requests, until the response headers arrived."
		activeHelp = "Number of HTTP client requests waiting for their response headers."
	}

	var b []float64
	if buckets == nil {
		b = defaultBuckets()
	} else {
		b = slices.Clone(buckets)
	}

	hopts := make([]any, 0, len(extra)+2)
	for _, opt := range extra {
		if opt != nil {
			hopts = append(hopts, opt)
		}
	}
	// httpmetrics owns the seconds unit and exemplar flag.
	hopts = append(hopts, histogramUnit)
	if hasExemplars {
		hopts = append(hopts, notch.WithExemplars())
	}

	durationName := "http_" + side + "_request_duration_seconds"
	activeName := "http_" + side + "_active_requests"
	ms, err := link.Register(scope, []link.Spec{
		{Kind: link.Histogram, Name: durationName, Help: durationHelp, LabelNames: labelNames, Bounds: b, Options: hopts},
		{Kind: link.IntGauge, Name: activeName, Help: activeHelp},
	})
	if err != nil {
		return nil, nil, "", "", err
	}
	prefix := ""
	if link.ScopeMeta != nil {
		prefix, _, _ = link.ScopeMeta(scope)
	}
	return ms[0].(*notch.HistogramVec), ms[1].(*notch.IntGauge), prefix + durationName, prefix + activeName, nil
}

// method returns the label value of a request method: the method if it's
// a standard one, else "_OTHER". An empty method is GET, as in
// http.Request.
func method(m string) string {
	switch m {
	case "", http.MethodGet:
		return http.MethodGet
	case http.MethodHead:
		return http.MethodHead
	case http.MethodPost:
		return http.MethodPost
	case http.MethodPut:
		return http.MethodPut
	case http.MethodPatch:
		return http.MethodPatch
	case http.MethodDelete:
		return http.MethodDelete
	case http.MethodConnect:
		return http.MethodConnect
	case http.MethodOptions:
		return http.MethodOptions
	case http.MethodTrace:
		return http.MethodTrace
	}
	return other
}

// codes holds every status code from 000 to 999 as three digits.
var codes = func() string {
	var b strings.Builder
	b.Grow(3000)
	for i := range 1000 {
		if i < 100 {
			b.WriteByte('0')
		}
		if i < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.Itoa(i))
	}
	return b.String()
}()

// code returns the label value of a status code: its three digits, or
// "_OTHER" outside 0 to 999.
func code(c int) string {
	if c < 0 || c > 999 {
		return other
	}
	return codes[3*c : 3*c+3]
}
