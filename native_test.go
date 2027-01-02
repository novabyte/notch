// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// schemaFactor returns a bucket factor that picks schema.
func schemaFactor(schema int) float64 {
	return math.Exp2(math.Exp2(float64(-schema))) * 1.000001
}

// TestNativeClientGolang compares the native buckets with those of the
// Prometheus Go client's tests (TestNativeHistogram in
// prometheus/histogram_test.go), whose spans and deltas are written here
// as spans and absolute counts. The client's zero threshold and reset
// options aren't offered, so their cases are left out.
func TestNativeClientGolang(t *testing.T) {
	for _, tc := range []struct {
		name         string
		observations []float64
		factor       float64
		maxBuckets   int
		want         string
	}{
		{"no observations", nil, 1.1, 0, "count=0 sum=0 schema=3 zt=2.938735877055719e-39 zero=0"},
		{"factor 1.1 results in schema 3", []float64{0, 1, 2, 3}, 1.1, 0, "count=4 sum=6 schema=3 zt=2.938735877055719e-39 zero=1 pos=[0:1 7:1 4:1][1 1 1]"},
		{"factor 1.2 results in schema 2", []float64{0, 1, 1.2, 1.4, 1.8, 2}, 1.2, 0, "count=6 sum=7.4 schema=2 zt=2.938735877055719e-39 zero=1 pos=[0:5][1 0 2 0 2]"},
		{
			"factor 4 results in schema -1",
			[]float64{0.0156251, 0.0625, 0.1, 0.25, 0.5, 1, 1.5, 2, 3, 3.5, 5, 6, 7, 33.33}, 4, 0,
			"count=14 sum=63.2581251 schema=-1 zt=2.938735877055719e-39 zero=0 pos=[-2:6][2 2 2 4 3 1]",
		},
		{
			"factor 17 results in schema -2",
			[]float64{0.0156251, 0.0625, 0.1, 0.25, 0.5, 1, 1.5, 2, 3, 3.5, 5, 6, 7, 33.33}, 17, 0,
			"count=14 sum=63.2581251 schema=-2 zt=2.938735877055719e-39 zero=0 pos=[-1:4][2 4 7 1]",
		},
		{"negative buckets", []float64{0, -1, -1.2, -1.4, -1.8, -2}, 1.2, 0, "count=6 sum=-7.4 schema=2 zt=2.938735877055719e-39 zero=1 neg=[0:5][1 0 2 0 2]"},
		{
			"negative and positive buckets",
			[]float64{0, -1, -1.2, -1.4, -1.8, -2, 1, 1.2, 1.4, 1.8, 2}, 1.2, 0,
			"count=11 sum=0 schema=2 zt=2.938735877055719e-39 zero=1 neg=[0:5][1 0 2 0 2] pos=[0:5][1 0 2 0 2]",
		},
		{"NaN observation", []float64{0, 1, 1.2, 1.4, 1.8, 2, math.NaN()}, 1.2, 0, "count=7 sum=NaN schema=2 zt=2.938735877055719e-39 zero=1 pos=[0:5][1 0 2 0 2]"},
		{"+Inf observation", []float64{0, 1, 1.2, 1.4, 1.8, 2, math.Inf(1)}, 1.2, 0, "count=7 sum=+Inf schema=2 zt=2.938735877055719e-39 zero=1 pos=[0:5 4092:1][1 0 2 0 2 1]"},
		{"-Inf observation", []float64{0, 1, 1.2, 1.4, 1.8, 2, math.Inf(-1)}, 1.2, 0, "count=7 sum=-Inf schema=2 zt=2.938735877055719e-39 zero=1 neg=[4097:1][1] pos=[0:5][1 0 2 0 2]"},
		{"limited buckets but nothing triggered", []float64{0, 1, 1.2, 1.4, 1.8, 2}, 1.2, 4, "count=6 sum=7.4 schema=2 zt=2.938735877055719e-39 zero=1 pos=[0:5][1 0 2 0 2]"},
		{"buckets limited by halving resolution", []float64{0, 1, 1.1, 1.2, 1.4, 1.8, 2, 3}, 1.2, 4, "count=8 sum=11.5 schema=1 zt=2.938735877055719e-39 zero=1 pos=[0:5][1 3 2 0 1]"},
		{"buckets limited by halving resolution, negative observations", []float64{0, -1, -1.1, -1.2, -1.4, -1.8, -2, -3}, 1.2, 4, "count=8 sum=-11.5 schema=1 zt=2.938735877055719e-39 zero=1 neg=[0:5][1 3 2 0 1]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := NewRegistry()
			opts := []Option{WithNativeBuckets(), WithoutStripes()}
			if tc.factor > 0 {
				opts = append(opts, WithNativeBucketFactor(tc.factor))
			}
			if tc.maxBuckets > 0 {
				opts = append(opts, WithNativeMaxBuckets(tc.maxBuckets))
			}
			h := Must(r.Scope().Histogram("h", "", nil, opts...))
			for _, v := range tc.observations {
				h.Observe(v)
			}
			fams := scrapeProto(t, r)
			if got := fams[0].metrics[0].hist.render(); got != tc.want {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

// nativeBound returns the upper bound of the bucket key at schema, as
// Prometheus computes it (getLe in the Prometheus Go client): from the
// bounds table with math.Ldexp, not the path nativeKey takes.
func nativeBound(key, schema int32) float64 {
	if schema < 0 {
		exp := int(key) << -schema
		if exp == 1024 {
			return math.MaxFloat64
		}
		return math.Ldexp(1, exp)
	}
	frac := nativeBounds[schema][key&(1<<schema-1)]
	exp := int(key>>schema) + 1
	if frac == 0.5 && exp == 1025 {
		return math.MaxFloat64
	}
	return math.Ldexp(frac, exp)
}

// checkNativeKey checks key, the key of a, a positive value, at schema
// against the bounds Prometheus computes for it, and against math.Log2.
func checkNativeKey(a float64, schema, key int32) error {
	if math.IsInf(a, 1) {
		if want := nativeKey(math.MaxFloat64, schema) + 1; key != want {
			return fmt.Errorf("+Inf at schema %d: key %d, want %d", schema, key, want)
		}
		return nil
	}
	// Subnormal bounds are rounded to the values a takes, so a may be
	// one.
	lo, hi := nativeBound(key-1, schema), nativeBound(key, schema)
	if !(lo < a || (lo == a && a < 0x1p-1022)) || !(a <= hi) {
		return fmt.Errorf("%v at schema %d: key %d, bounds (%v, %v]", a, schema, key, lo, hi)
	}
	approx := math.Log2(a) * math.Exp2(float64(schema))
	if d := float64(key) - approx; d < -0.01 || d > 1.01 {
		return fmt.Errorf("%v at schema %d: key %d, log2 times 2^schema %v", a, schema, key, approx)
	}
	return nil
}

// TestNativeBoundsNested checks that the bounds of each schema are every
// other bound of the next one, so halving the resolution merges buckets
// exactly into those values would go in at the lower schema.
func TestNativeBoundsNested(t *testing.T) {
	for s := 1; s <= maxSchema; s++ {
		if len(nativeBounds[s]) != 1<<s {
			t.Fatalf("schema %d: %d bounds", s, len(nativeBounds[s]))
		}
		for j, b := range nativeBounds[s-1] {
			if nativeBounds[s][2*j] != b {
				t.Errorf("schema %d bound %d is %v, schema %d bound %d %v", s, 2*j, nativeBounds[s][2*j], s-1, j, b)
			}
		}
		for j := 1; j < len(nativeBounds[s]); j++ {
			if !(nativeBounds[s][j] > nativeBounds[s][j-1]) {
				t.Errorf("schema %d: bound %d doesn't increase", s, j)
			}
		}
	}
	rng := rand.New(rand.NewPCG(3, 4))
	for range 100000 {
		a := math.Float64frombits(rng.Uint64() &^ (1 << 63))
		if math.IsNaN(a) || a == 0 {
			continue
		}
		for s := int32(minSchema + 1); s <= maxSchema; s++ {
			if got, want := nativeKey(a, s-1), (nativeKey(a, s)+1)>>1; got != want {
				t.Fatalf("%v: key %d at schema %d, but %d halved from schema %d", a, got, s-1, want, s)
			}
		}
	}
}

func TestPickSchema(t *testing.T) {
	for s := minSchema; s <= maxSchema; s++ {
		if got := pickSchema(schemaFactor(s)); int(got) != s {
			t.Errorf("pickSchema(%v) = %d, want %d", schemaFactor(s), got, s)
		}
	}
	for _, tc := range []struct {
		factor float64
		want   int8
	}{
		{1.1, 3}, {1.2, 2}, {2, 0}, {4, -1}, {17, -2}, {1.0001, 8}, {1e9, -4}, {math.Inf(1), -4},
	} {
		if got := pickSchema(tc.factor); got != tc.want {
			t.Errorf("pickSchema(%v) = %d, want %d", tc.factor, got, tc.want)
		}
	}
}

func TestNativeOptions(t *testing.T) {
	t.Parallel()
	r := NewRegistry()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"factor 1", errOf(r.Scope().Histogram("a", "", nil, WithNativeBucketFactor(1)))},
		{"factor 0.5", errOf(r.Scope().Histogram("b", "", nil, WithNativeBucketFactor(0.5)))},
		{"factor -2", errOf(r.Scope().Histogram("c", "", nil, WithNativeBucketFactor(-2)))},
		{"factor NaN", errOf(r.Scope().Histogram("d", "", nil, WithNativeBucketFactor(math.NaN())))},
		{"factor +Inf", errOf(r.Scope().Histogram("d2", "", nil, WithNativeBucketFactor(math.Inf(1))))},
		{"zero max", errOf(r.Scope().Histogram("e0", "", nil, WithNativeMaxBuckets(0)))},
		{"negative max", errOf(r.Scope().Histogram("e", "", nil, WithNativeMaxBuckets(-1)))},
		{"counter", errOf(r.Scope().Counter("f_total", "", WithNativeBuckets()))},
		{"gauge", errOf(r.Scope().Gauge("g", "", WithNativeBuckets()))},
		{"counter func", errOf(r.Scope().CounterFunc("h_total", "", func(context.Context) float64 { return 0 }, WithNativeBuckets()))},
		{"vec of counters", errOf(r.Scope().CounterVec("i_total", "", []string{"k"}, WithNativeBuckets()))},
	} {
		if !errors.Is(tc.err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", tc.name, tc.err)
		}
	}

	h := Must(r.Scope().Histogram("n", "", nil, WithNativeBuckets()))
	// Registering it again gives the same histogram if the options are
	// equivalent, and conflicts otherwise.
	for _, tc := range []struct {
		name   string
		bounds []float64
		opts   []Option
		want   error
	}{
		{"defaults", nil, []Option{WithNativeBucketFactor(1.1), WithNativeMaxBuckets(160)}, nil},
		{"factor of schema 3", nil, []Option{WithNativeBucketFactor(1.09051)}, nil},
		{"with nil", nil, []Option{WithNativeBuckets(), nil, WithUnit("")}, nil},
		{"no native", []float64{}, nil, ErrConflict},
		{"schema 2", nil, []Option{WithNativeBucketFactor(1.2)}, ErrConflict},
		{"max", nil, []Option{WithNativeMaxBuckets(100)}, ErrConflict},
		{"stripes", nil, []Option{WithNativeBuckets(), WithoutStripes()}, nil},
		{"and bounds", []float64{1}, []Option{WithNativeBuckets()}, ErrConflict},
	} {
		switch got, err := r.Scope().Histogram("n", "", tc.bounds, tc.opts...); {
		case !errors.Is(err, tc.want):
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		case err == nil && got != h:
			t.Errorf("%s: got another histogram, want the same", tc.name)
		}
	}
}

// TestNativeStripes checks the native buckets of striped histograms, of
// histograms with many classic buckets, and that every stripe's counts are
// read.
func TestNativeStripes(t *testing.T) {
	r := NewRegistry()
	for i, opts := range [][]Option{{WithStripes(16)}, {WithoutStripes()}, nil} {
		for _, bounds := range [][]float64{nil, ExponentialBuckets(1e-3, 1.5, 30)} {
			name := fmt.Sprintf("h%d_%d", i, len(bounds))
			t.Run(name, func(t *testing.T) {
				h := Must(r.Scope().Histogram(name, "", bounds, append(opts, WithNativeBucketFactor(2))...))
				var wg sync.WaitGroup
				for g := range 8 {
					wg.Go(func() {
						for i := range 1000 {
							h.Observe(float64(i%10+g) - 3)
						}
					})
				}
				wg.Wait()
				ls := nativeOf(h)
				pos, neg := make(map[int32]uint64), make(map[int32]uint64)
				var zero uint64
				for g := range 8 {
					for i := range 10 {
						switch v := float64(i+g) - 3; {
						case v > 0:
							pos[nativeKey(v, 0)] += 100
						case v < 0:
							neg[nativeKey(-v, 0)] += 100
						default:
							zero += 100
						}
					}
				}
				checkNativeBuckets(t, ls, pos, neg)
				if ls.Count != 8000 || ls.ZeroCount != zero || ls.Count != h.Count() || ls.Schema != 0 {
					t.Errorf("count %d (%d classic), zero %d, schema %d; want 8000, %d, 0", ls.Count, h.Count(), ls.ZeroCount, ls.Schema, zero)
				}
			})
		}
	}
}

// checkNativeBuckets checks that the native buckets of ls count what pos
// and neg have for their keys, and that there are no others.
func checkNativeBuckets(t *testing.T, ls link.Series, pos, neg map[int32]uint64) {
	t.Helper()
	for _, side := range []struct {
		name string
		got  []link.Bucket
		want map[int32]uint64
	}{{"positive", ls.Positive, pos}, {"negative", ls.Negative, neg}} {
		want := maps.Clone(side.want)
		for _, bk := range side.got {
			if want[bk.Key] != bk.Count {
				t.Errorf("schema %d: %s bucket %d counts %d, want %d", ls.Schema, side.name, bk.Key, bk.Count, want[bk.Key])
			}
			delete(want, bk.Key)
		}
		if len(want) > 0 {
			t.Errorf("schema %d: missing %s buckets %v", ls.Schema, side.name, want)
		}
	}
}

// TestNativeExpiry checks that a native series that idle expiry dropped
// comes back with its buckets, and that a deleted one starts again with
// none, at the family's schema.
func TestNativeExpiry(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	hv := Must(r.Scope().HistogramVec("h", "", []string{"k"}, nil, WithNativeMaxBuckets(2), WithIdleTimeout(time.Second)))
	h := hv.With("a")
	for _, v := range []float64{1, 2, 4, 8} {
		h.Observe(v)
	}
	before := nativeOf(h)
	if before.Schema != -2 || len(before.Positive) != 2 {
		t.Fatalf("schema %d with %d buckets, want -2 with 2", before.Schema, len(before.Positive))
	}
	for range 3 {
		clock.Add(int64(time.Second))
		scrape(r)
	}
	if got := scrape(r); got != "" {
		t.Fatalf("idle series still scraped: %q", got)
	}
	h.Observe(1)
	if got := renderProto(scrapeProto(t, r)); !strings.Contains(got, "count=5 sum=16 schema=-2 zt=2.938735877055719e-39 zero=0 pos=[0:2][2 3]") {
		t.Errorf("series brought back: %s", got)
	}
	if !hv.Delete("a") {
		t.Fatal("Delete returned false")
	}
	h.Observe(1)
	if hv.With("a") == h {
		t.Fatal("With returned the deleted series")
	}
	hv.With("a").Observe(2)
	if got := renderProto(scrapeProto(t, r)); !strings.Contains(got, "count=1 sum=2 schema=3 zt=2.938735877055719e-39 zero=0 pos=[8:1][1]") {
		t.Errorf("series created again: %s", got)
	}
	hv.Reset()
	if got := scrape(r); got != "" {
		t.Errorf("reset series still scraped: %q", got)
	}
}

// TestNativeCap checks that a series keeps its resolution with as many
// buckets as its cap, and halves it past the cap.
func TestNativeCap(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBucketFactor(schemaFactor(0)), WithNativeMaxBuckets(3), WithoutStripes()))
	for _, v := range []float64{1, 2, 4} {
		h.Observe(v)
	}
	if ls := nativeOf(h); ls.Schema != 0 {
		t.Errorf("3 buckets with a cap of 3: schema %d, want 0", ls.Schema)
	}
	h.Observe(8)
	if ls := nativeOf(h); ls.Schema != -1 {
		t.Errorf("4 buckets with a cap of 3: schema %d, want -1", ls.Schema)
	}
}

// TestNativeZeroThreshold checks that values at the zero threshold go in
// the zero bucket, and values just above it in a bucket of their own.
func TestNativeZeroThreshold(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets()))
	h.Observe(nativeZeroThreshold)
	h.Observe(-nativeZeroThreshold)
	h.Observe(math.Nextafter(nativeZeroThreshold, 1))
	if ls := nativeOf(h); ls.ZeroCount != 2 || len(ls.Positive) != 1 || len(ls.Negative) != 0 {
		t.Errorf("zero count %d, %d positive and %d negative buckets, want 2, 1 and 0", ls.ZeroCount, len(ls.Positive), len(ls.Negative))
	}
}

func TestNativeReadAlignsCounts(t *testing.T) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("dual_seconds", "", []float64{1, 10}, WithNativeBuckets()))
	h.Observe(0.5)
	h.Observe(5)
	h.Observe(20)
	h.Observe(math.NaN())

	ls := nativeOf(h)
	var sum uint64
	for _, c := range ls.Counts {
		sum += c
	}
	if sum != ls.Count {
		t.Errorf("sum(ls.Counts) = %d, ls.Count = %d, want equal", sum, ls.Count)
	}
}
