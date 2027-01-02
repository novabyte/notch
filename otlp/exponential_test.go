// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// TestEncodeExponential checks that histograms with native buckets are
// exponential histograms, those with classic buckets too, with OTLP's
// bucket indexes one lower than Prometheus' keys.
func TestEncodeExponential(t *testing.T) {
	r := notch.NewRegistry()
	n := notch.Must(r.Scope().Histogram("native_seconds", "Native.", nil, notch.WithNativeBuckets(), notch.WithUnit("seconds")))
	for _, v := range []float64{0, 1, 2, 3, -1, math.NaN()} {
		n.Observe(v)
	}
	both := notch.Must(r.Scope().HistogramVec("both", "", []string{"k"}, []float64{1}, notch.WithNativeBucketFactor(2)))
	for _, v := range []float64{0.5, 1.5, 3} {
		both.With("a").Observe(v)
	}
	notch.Must(r.Scope().Histogram("empty", "", nil, notch.WithNativeBuckets()))

	e := newEncoder(nil, modulePath, "", time.Unix(0, 100))
	b, points := e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
	if points != 3 {
		t.Errorf("%d points, want 3", points)
	}
	req := decodeRequest(t, b)
	req.normalizeStarts(t, 100, 100+uint64(sinceStart(r)))
	got := req.render()
	want := `resource 
scope github.com/novabyte/notch 
both exponential temporality=2 ""
  {k=a} start=100 time=1000000000 count=3 sum=5 scale=0 zero=0 zt=2.938735877055719e-39 pos=-2:[1 0 1 1]
empty exponential temporality=2 ""
  {} start=100 time=1000000000 count=0 scale=3 zero=0 zt=2.938735877055719e-39
native_seconds exponential unit=s temporality=2 "Native."
  {} start=100 time=1000000000 count=5 scale=3 zero=1 zt=2.938735877055719e-39 neg=-1:[1] pos=-1:[1 0 0 0 0 0 0 0 1 0 0 0 0 1]
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestEncodeExponentialWide checks that buckets spread too wide for OTLP's
// dense counts are sent at a lower resolution.
func TestEncodeExponentialWide(t *testing.T) {
	r := notch.NewRegistry()
	h := notch.Must(r.Scope().Histogram("wide", "", nil, notch.WithNativeBuckets()))
	for _, v := range []float64{1e-30, 1e30, -1, -1e300} {
		h.Observe(v)
	}
	e := newEncoder(nil, modulePath, "", time.Unix(0, 0))
	b, _ := e.encode(context.Background(), nil, r, time.Unix(0, 1), false)
	p := decodeRequest(t, b).metrics[0].points[0]
	// At schema 3, the positive buckets span 1596 keys, and the negative
	// ones 7974, which schema 0 brings to 200 and 998.
	if p.scale != 0 || p.count != 4 {
		t.Fatalf("scale %d, count %d", p.scale, p.count)
	}
	for _, c := range []struct{ got, prefix string }{{p.pos, "-100:[1 0 0"}, {p.neg, "-1:[1 0 0"}} {
		if !strings.HasPrefix(c.got, c.prefix) || !strings.HasSuffix(c.got, " 0 1]") {
			t.Errorf("buckets %.40s...", c.got)
		}
	}
	if n := strings.Count(p.pos, " ") + 1; n != 200 {
		t.Errorf("%d positive buckets, want 200", n)
	}
	if n := strings.Count(p.neg, " ") + 1; n != 998 {
		t.Errorf("%d negative buckets, want 998", n)
	}
}

func TestExponentialHistogramInfAndSumInvariants(t *testing.T) {
	r := notch.NewRegistry()
	h := notch.Must(r.Scope().Histogram("exp_inf", "", nil, notch.WithNativeBuckets()))
	h.Observe(1)
	h.Observe(2)
	h.Observe(math.Inf(1))
	h.Observe(math.Inf(-1))
	h.Observe(math.NaN())

	e := newEncoder(nil, modulePath, "", time.Unix(0, 100))
	b, _ := e.encode(t.Context(), nil, r, time.Unix(1, 0), false)
	req := decodeRequest(t, b)
	p := req.metrics[0].points[0]
	if p.count != 2 {
		t.Errorf("exp count = %d, want 2 (excluding ±Inf and NaN)", p.count)
	}
	if p.hasSum {
		t.Errorf("exp hasSum = true (sum=%v), want omitted for non-finite sum", p.sum)
	}
	if p.neg != "" {
		t.Errorf("exp neg = %q, want empty (-Inf stripped)", p.neg)
	}
}
