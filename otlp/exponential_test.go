// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// TestEncodeExponential checks that histograms with native buckets are
// exponential histograms, those with classic buckets too, with OTLP's
// bucket indexes one lower than Prometheus' keys.
func TestEncodeExponential(t *testing.T) {
	r := notch.NewRegistry()
	n := notch.Must(r.Scope().Histogram("native_seconds", "Native.", nil, notch.WithNativeBuckets(0, 0), notch.WithUnit("seconds")))
	for _, v := range []float64{0, 1, 2, 3, -1, math.NaN()} {
		n.Observe(v)
	}
	both := notch.Must(r.Scope().HistogramVec("both", "", []string{"k"}, []float64{1}, notch.WithNativeBuckets(2, 0)))
	for _, v := range []float64{0.5, 1.5, 3} {
		both.With("a").Observe(v)
	}
	notch.Must(r.Scope().Histogram("empty", "", nil, notch.WithNativeBuckets(0, 0)))

	e := newEncoder(nil, modulePath, "", time.Unix(0, 100))
	b, points := e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
	if points != 3 {
		t.Errorf("%d points, want 3", points)
	}
	checkJSON(t, e, r, time.Unix(1, 0), b, points)
	req := decodeRequest(t, b)
	req.normalizeStarts(t, 100, 100+uint64(sinceStart(r)))
	got := req.render()
	want := `resource 
scope github.com/novabyte/notch 
both exponential temporality=2 ""
  {k=a} start=100 time=1000000000 count=3 sum=5 scale=0 zero=0 zt=2.938735877055719e-39 pos=-2:[1 0 1 1]
empty exponential temporality=2 ""
  {} start=100 time=1000000000 count=0 sum=0 scale=3 zero=0 zt=2.938735877055719e-39
native_seconds exponential unit=s temporality=2 "Native."
  {} start=100 time=1000000000 count=6 sum=NaN scale=3 zero=1 zt=2.938735877055719e-39 neg=-1:[1] pos=-1:[1 0 0 0 0 0 0 0 1 0 0 0 0 1]
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestEncodeExponentialWide checks that buckets spread too wide for OTLP's
// dense counts are sent at a lower resolution.
func TestEncodeExponentialWide(t *testing.T) {
	r := notch.NewRegistry()
	h := notch.Must(r.Scope().Histogram("wide", "", nil, notch.WithNativeBuckets(0, 0)))
	for _, v := range []float64{1e-30, 1e30, -1, -1e300} {
		h.Observe(v)
	}
	e := newEncoder(nil, modulePath, "", time.Unix(0, 0))
	b, points := e.encode(context.Background(), nil, r, time.Unix(0, 1), false)
	checkJSON(t, e, r, time.Unix(0, 1), b, points)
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

// zt is the zero threshold of native histograms, rendered as
// renderExponential renders it.
const zt = " zt=2.938735877055719e-39"

// TestDeltaExponential follows the deltas of a histogram with native
// buckets over exports, while its resolution is halved between them.
func TestDeltaExponential(t *testing.T) {
	r := notch.NewRegistry()
	hv := notch.Must(r.Scope().HistogramVec("h", "", []string{"k"}, nil, notch.WithNativeBuckets(2, 4), notch.WithStripes(1)))
	h := hv.With("a")
	d := newDeltaTest(t, r, false)
	st := d.starts()

	for _, v := range []float64{1, 2, -1} {
		h.Observe(v)
	}
	d.check(d.export(1), 1, map[string]string{"h{k=a}": fmt.Sprintf("exp count=3 sum=2 scale=0 zero=0%s neg=-1:[1] pos=-1:[1 1] @%d", zt, st["h{k=a}"])})

	// A fifth bucket halves the resolution: the buckets of 1, 2, 4 and 8
	// at schema 0 are those of 1, 2 to 4 and 8 at -1.
	h.Observe(4)
	h.Observe(8)
	want := "exp count=2 sum=12 scale=-1 zero=0" + zt + " pos=0:[1 1] @1s"
	// An encoding that isn't an export's doesn't change the next deltas.
	d.check(d.encode(2, false), 2, map[string]string{"h{k=a}": want})
	d.check(d.export(2), 2, map[string]string{"h{k=a}": want})
	d.check(d.export(3), 3, map[string]string{"h{k=a}": "exp count=0 sum=0 scale=-1 zero=0" + zt + " @2s"})
	// -3 makes a fifth bucket, which halves the resolution again.
	h.Observe(0)
	h.Observe(-3)
	d.check(d.export(4), 4, map[string]string{"h{k=a}": "exp count=2 sum=-3 scale=-2 zero=1" + zt + " neg=0:[1] @3s"})

	// A failed export's changes go with the next one, even after two more
	// halvings, which -1000 makes.
	h.Observe(-16)
	h.Observe(-1000)
	d.encode(5, true)
	d.discard()
	h.Observe(16)
	d.check(d.export(6), 6, map[string]string{"h{k=a}": "exp count=3 sum=-1000 scale=-4 zero=0" + zt + " neg=0:[2] pos=0:[1] @4s"})

	// A series deleted and created again starts from zero, at the
	// family's schema.
	hv.Delete("a")
	hv.With("a").Observe(2)
	st = d.starts()
	d.check(d.export(7), 7, map[string]string{"h{k=a}": fmt.Sprintf("exp count=1 sum=2 scale=0 zero=0%s pos=0:[1] @%d", zt, st["h{k=a}"])})
}

// TestNativeSubtract checks the deltas of native buckets: the last values
// are subtracted from the current ones that cover them, also after the
// resolution was halved since, and a count that went down, a reset that
// didn't make a new series, leaves the current values as they are.
func TestNativeSubtract(t *testing.T) {
	b := func(keyCounts ...int) []link.Bucket {
		var bs []link.Bucket
		for i := 0; i < len(keyCounts); i += 2 {
			bs = append(bs, link.Bucket{Key: int32(keyCounts[i]), Count: uint64(keyCounts[i+1])})
		}
		return bs
	}
	for _, tc := range []struct {
		name string
		last nativeValues
		cur  link.Series
		ok   bool
		// want is cur after, as render renders it.
		want string
	}{
		{"grown", nativeValues{count: 3, zero: 1, pos: b(1, 1, 2, 1)}, link.Series{Count: 6, ZeroCount: 2, Positive: b(0, 1, 1, 2, 2, 1), Negative: b(3, 1)}, true, "pos [{0 1} {1 1} {2 0}] neg [{3 1}] count 3 zero 1"},
		{"halved", nativeValues{count: 2, schema: 1, pos: b(1, 1, 2, 1)}, link.Series{Count: 3, Positive: b(1, 3)}, true, "pos [{1 1}] neg [] count 1 zero 0"},
		{"empty bucket gone", nativeValues{count: 1, pos: b(1, 0, 2, 1)}, link.Series{Count: 2, Positive: b(2, 2)}, true, "pos [{2 1}] neg [] count 1 zero 0"},
		{"count went down", nativeValues{count: 3, pos: b(1, 3)}, link.Series{Count: 2, Positive: b(1, 2)}, false, "pos [{1 2}] neg [] count 2 zero 0"},
		{"zero count went down", nativeValues{count: 1, zero: 1}, link.Series{Count: 1, Positive: b(1, 1)}, false, "pos [{1 1}] neg [] count 1 zero 0"},
		{"bucket went down", nativeValues{count: 2, pos: b(1, 2)}, link.Series{Count: 3, Positive: b(1, 1, 2, 2)}, false, "pos [{1 1} {2 2}] neg [] count 3 zero 0"},
		{"bucket gone", nativeValues{count: 1, pos: b(2, 1)}, link.Series{Count: 2, Positive: b(1, 2)}, false, "pos [{1 2}] neg [] count 2 zero 0"},
		{"bucket gone before the first", nativeValues{count: 1, neg: b(-2, 1)}, link.Series{Count: 3, Negative: b(-1, 3)}, false, "pos [] neg [{-1 3}] count 3 zero 0"},
		{"schema went up", nativeValues{count: 1, pos: b(1, 1)}, link.Series{Schema: 1, Count: 2, Positive: b(1, 2)}, false, "pos [{1 2}] neg [] count 2 zero 0"},
	} {
		s := tc.cur
		ok := tc.last.subtract(&s)
		got := fmt.Sprintf("pos %v neg %v count %d zero %d", s.Positive, s.Negative, s.Count, s.ZeroCount)
		if ok != tc.ok || got != tc.want {
			t.Errorf("%s: %v, %s, want %v, %s", tc.name, ok, got, tc.ok, tc.want)
		}
		if tc.last.schema > s.Schema {
			t.Errorf("%s: last values at schema %d, not merged into %d", tc.name, tc.last.schema, s.Schema)
		}
	}
}

// TestDeltaExponentialReset checks that a histogram series that starts
// again (see notch.WithNativeReset) starts a new delta stream, and a new
// cumulative one, at the time of its reset.
func TestDeltaExponentialReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		// A series created at once would start at 0, the encoders'
		// epoch, where a delta can't start.
		time.Sleep(time.Millisecond)
		h := notch.Must(r.Scope().Histogram("h", "", nil, notch.WithNativeBuckets(2, 2), notch.WithNativeReset(100*time.Millisecond), notch.WithStripes(1)))
		d := newDeltaTest(t, r, false)
		first := d.starts()["h{}"]
		h.Observe(1)
		d.check(d.export(1), 1, map[string]string{"h{}": fmt.Sprintf("exp count=1 sum=1 scale=0 zero=0%s pos=-1:[1] @%d", zt, first)})

		// A third bucket 200ms after the start resets the series, which
		// keeps the observation that made it reset.
		time.Sleep(200 * time.Millisecond)
		h.Observe(2)
		h.Observe(4)
		h.Observe(0.5)
		st := d.starts()["h{}"]
		if st != first+uint64(200*time.Millisecond) {
			t.Errorf("start %d after the reset, %d before", st, first)
		}
		d.check(d.export(2), 2, map[string]string{"h{}": fmt.Sprintf("exp count=2 sum=4.5 scale=0 zero=0%s pos=-2:[1 0 0 1] @%d", zt, st)})
		h.Observe(0.5)
		d.check(d.export(3), 3, map[string]string{"h{}": "exp count=1 sum=0.5 scale=0 zero=0" + zt + " pos=-2:[1] @2s"})
	})
}
