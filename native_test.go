// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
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
			h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets(tc.factor, tc.maxBuckets), WithStripes(1)))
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
		{"factor 1", errOf(r.Scope().Histogram("a", "", nil, WithNativeBuckets(1, 0)))},
		{"factor 0.5", errOf(r.Scope().Histogram("b", "", nil, WithNativeBuckets(0.5, 0)))},
		{"factor -2", errOf(r.Scope().Histogram("c", "", nil, WithNativeBuckets(-2, 0)))},
		{"factor NaN", errOf(r.Scope().Histogram("d", "", nil, WithNativeBuckets(math.NaN(), 0)))},
		{"negative max", errOf(r.Scope().Histogram("e", "", nil, WithNativeBuckets(0, -1)))},
		{"counter", errOf(r.Scope().Counter("f_total", "", WithNativeBuckets(0, 0)))},
		{"gauge", errOf(r.Scope().Gauge("g", "", WithNativeBuckets(0, 0)))},
		{"counter func", errOf(r.Scope().CounterFunc("h_total", "", func() float64 { return 0 }, WithNativeBuckets(0, 0)))},
		{"vec of counters", errOf(r.Scope().CounterVec("i_total", "", []string{"k"}, WithNativeBuckets(0, 0)))},
	} {
		if !errors.Is(tc.err, ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", tc.name, tc.err)
		}
	}

	h := Must(r.Scope().Histogram("n", "", nil, WithNativeBuckets(0, 0)))
	// Registering it again gives the same histogram if the options are
	// equivalent, and conflicts otherwise.
	for _, tc := range []struct {
		name   string
		bounds []float64
		opts   []Option
		want   error
	}{
		{"defaults", nil, []Option{WithNativeBuckets(1.1, 160)}, nil},
		{"factor of schema 3", nil, []Option{WithNativeBuckets(1.09051, 0)}, nil},
		{"with nil", nil, []Option{WithNativeBuckets(0, 0), nil, WithUnit("")}, nil},
		{"no native", []float64{}, nil, ErrConflict},
		{"schema 2", nil, []Option{WithNativeBuckets(1.2, 0)}, ErrConflict},
		{"max", nil, []Option{WithNativeBuckets(0, 100)}, ErrConflict},
		{"stripes", nil, []Option{WithNativeBuckets(0, 0), WithStripes(1)}, nil},
		{"and bounds", []float64{1}, []Option{WithNativeBuckets(0, 0)}, ErrConflict},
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
	for i, opts := range [][]Option{{WithStripes(16)}, {WithStripes(1)}, nil} {
		for _, bounds := range [][]float64{nil, ExponentialBuckets(1e-3, 1.5, 30)} {
			name := fmt.Sprintf("h%d_%d", i, len(bounds))
			t.Run(name, func(t *testing.T) {
				h := Must(r.Scope().Histogram(name, "", bounds, append(opts, WithNativeBuckets(2, 0))...))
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
	hv := Must(r.Scope().HistogramVec("h", "", []string{"k"}, nil, WithNativeBuckets(0, 2), WithIdleTimeout(time.Second)))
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

func TestNativeResetOptions(t *testing.T) {
	t.Parallel()
	r := NewRegistry()
	for _, tc := range []struct {
		name   string
		err    error
		prefix string
	}{
		{"zero", errOf(r.Scope().Histogram("a", "", nil, WithNativeBuckets(0, 0), WithNativeReset(0))), "notch: invalid: native reset after 0s"},
		{"negative", errOf(r.Scope().Histogram("b", "", nil, WithNativeBuckets(0, 0), WithNativeReset(-time.Second))), ""},
		{"no native buckets", errOf(r.Scope().Histogram("c", "", []float64{}, WithNativeReset(time.Hour))), ""},
		{"classic buckets", errOf(r.Scope().Histogram("d", "", DefaultBuckets(), WithNativeReset(time.Hour))), ""},
		{"counter", errOf(r.Scope().Counter("e_total", "", WithNativeReset(time.Hour))), ""},
		{"gauge vec", errOf(r.Scope().GaugeVec("f", "", []string{"k"}, WithNativeReset(time.Hour))), ""},
		{"discard", errOf(NewDiscard().Histogram("g", "", nil, WithNativeBuckets(0, 0), WithNativeReset(0))), ""},
	} {
		if !errors.Is(tc.err, ErrInvalid) || !strings.HasPrefix(fmt.Sprint(tc.err), tc.prefix) {
			t.Errorf("%s: got %v, want ErrInvalid starting with %q", tc.name, tc.err, tc.prefix)
		}
	}

	h := Must(r.Scope().Histogram("n", "", nil, WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	if got, err := r.Scope().Histogram("n", "", nil, WithNativeReset(time.Hour), WithNativeBuckets(1.1, 160)); err != nil || got != h {
		t.Errorf("same options: %p, %v, want the same histogram", got, err)
	}
	Must(r.Scope().Histogram("m", "", nil, WithNativeBuckets(0, 0)))
	for _, tc := range []struct {
		label string
		name  string
		opts  []Option
	}{
		{"no reset", "n", []Option{WithNativeBuckets(0, 0)}},
		{"other duration", "n", []Option{WithNativeBuckets(0, 0), WithNativeReset(time.Minute)}},
		{"reset added", "m", []Option{WithNativeBuckets(0, 0), WithNativeReset(time.Hour)}},
		{"other max", "n", []Option{WithNativeBuckets(0, 100), WithNativeReset(time.Hour)}},
		{"no native at all", "n", nil},
	} {
		if _, err := r.Scope().Histogram(tc.name, "", []float64{}, tc.opts...); !errors.Is(err, ErrConflict) {
			t.Errorf("%s: %v, want ErrConflict", tc.label, err)
		}
	}
}

// TestNativeReset checks that a series with WithNativeReset halves its
// resolution within the reset duration of its start, and after it starts
// again from zero at the family's schema, classic buckets and sum too,
// with the time of the reset as its start in every format and the
// observation that took it past its cap as its first; then that it halves
// its resolution again within the duration of the reset, and that a
// scrape resets it if the observation couldn't, once it read it.
func TestNativeReset(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	clock.Store(int64(10 * time.Second))
	h := Must(r.Scope().Histogram("h_seconds", "", []float64{1}, WithNativeBuckets(schemaFactor(0), 2), WithNativeReset(time.Minute), WithStripes(1)))
	check := func(step string, count uint64, sum float64, schema int32, created time.Duration) {
		t.Helper()
		ls := nativeOf(h)
		if ls.Count != count || h.Count() != count || ls.Sum != sum || h.Sum() != sum || ls.Schema != schema || ls.Created != created {
			t.Errorf("%s: count %d (classic %d), sum %v (%v), schema %d, created %v; want %d, %v, %d, %v",
				step, ls.Count, h.Count(), ls.Sum, h.Sum(), ls.Schema, ls.Created, count, sum, schema, created)
		}
	}
	for _, v := range []float64{1, 2, 4} {
		h.Observe(v)
	}
	check("at the start", 3, 7, -1, 10*time.Second)
	clock.Store(int64(69 * time.Second))
	h.Observe(16)
	check("59s after the start", 4, 23, -2, 10*time.Second)
	// The observation past the cap is discarded with the others, then
	// counted again as the first of the new period.
	clock.Store(int64(70 * time.Second))
	h.Observe(256)
	check("a minute after the start", 1, 256, 0, 70*time.Second)

	h.Observe(0.5)
	if got, want := scrape(r), `# TYPE h_seconds histogram
h_seconds_bucket{le="1"} 1
h_seconds_bucket{le="+Inf"} 2
h_seconds_sum 256.5
h_seconds_count 2
`; got != want {
		t.Errorf("text format:\n%s\nwant:\n%s", got, want)
	}
	if got, want := scrapeOpenMetrics(r, true), `# TYPE h_seconds histogram
h_seconds_bucket{le="1.0"} 1
h_seconds_bucket{le="+Inf"} 2
h_seconds_sum 256.5
h_seconds_count 2
h_seconds_created 1700000070.0
# EOF
`; got != want {
		t.Errorf("OpenMetrics:\n%s\nwant:\n%s", got, want)
	}
	if got, want := renderProto(scrapeProto(t, r)), `h_seconds type=4 ""
  {} histogram count=2 sum=256.5 buckets=[1:1] schema=0 zt=2.938735877055719e-39 zero=0 pos=[-1:1 8:1][1 1] created=1700000070.000000000
`; got != want {
		t.Errorf("protobuf:\n%s\nwant:\n%s", got, want)
	}
	if got, want := scrapeOpenMetrics2(r), `# TYPE h_seconds histogram
h_seconds {count:2,sum:256.5,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0,positive_spans:[-1:1,8:1],positive_buckets:[1,1],bucket:[1.0:1,+Inf:2]} st@1700000070.0
# EOF
`; got != want {
		t.Errorf("OpenMetrics 2.0:\n%s\nwant:\n%s", got, want)
	}
	if _, created := collectText(r); created["h_seconds{}"] != 70*time.Second {
		t.Errorf("link.Collect read the start %v, want 70s", created["h_seconds{}"])
	}

	h.Observe(8)
	check("within a minute of the reset", 3, 264.5, -3, 70*time.Second)
	clock.Store(int64(130 * time.Second))
	h.Observe(1e6)
	check("a minute after the reset", 1, 1e6, 0, 130*time.Second)

	// An observation past the cap that finds the native mutex held, as a
	// scrape holds it, leaves the reset to the next scrape that reads the
	// native buckets, which reads them, that observation's included, and
	// then resets the series.
	clock.Store(int64(200 * time.Second))
	h.Observe(1)
	n := seriesOf(h).nat()
	n.mu.Lock()
	h.Observe(2)
	n.mu.Unlock()
	if got := scrapeOpenMetrics(r, true); !strings.Contains(got, "h_seconds_count 3\nh_seconds_created 1700000130.0\n") {
		t.Errorf("OpenMetrics before the scrape that resets:\n%s", got)
	}
	if ls := nativeOf(h); ls.Count != 3 || ls.Sum != 1e6+3 || ls.Schema != 0 || len(ls.Positive) != 3 || ls.Created != 130*time.Second {
		t.Errorf("the scrape that resets: count %d, sum %v, schema %d, buckets %v, created %v; want 3, 1e6+3, 0, 3 buckets and 2m10s", ls.Count, ls.Sum, ls.Schema, ls.Positive, ls.Created)
	}
	check("after the scrape that reset", 0, 0, 0, 200*time.Second)
	if got := scrapeOpenMetrics(r, true); !strings.Contains(got, "h_seconds_count 0\nh_seconds_created 1700000200.0\n") {
		t.Errorf("OpenMetrics after the scrape that reset:\n%s", got)
	}
}

// TestNativeResetExport checks that a scrape that finds a series due a
// reset, because the observation that took it past its cap found the
// native mutex held, exports what the series counted, that observation
// included, with its start, and only then resets it, so the next scrape
// has the new start and nothing counted before it was lost from the
// scrapes.
func TestNativeResetExport(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	h := Must(r.Scope().Histogram("h_seconds", "", nil, WithNativeBuckets(schemaFactor(0), 2), WithNativeReset(time.Minute), WithStripes(1)))
	pastCap := func() {
		t.Helper()
		h.Observe(1)
		h.Observe(2)
		clock.Add(int64(time.Minute))
		n := seriesOf(h).nat()
		n.mu.Lock()
		h.Observe(4)
		n.mu.Unlock()
	}
	pastCap()
	if got, want := renderProto(scrapeProto(t, r)), `h_seconds type=4 ""
  {} histogram count=3 sum=7 schema=0 zt=2.938735877055719e-39 zero=0 pos=[0:3][1 1 1] created=1700000000.000000000
`; got != want {
		t.Errorf("protobuf scrape that resets:\n%s\nwant:\n%s", got, want)
	}
	if got, want := renderProto(scrapeProto(t, r)), `h_seconds type=4 ""
  {} histogram count=0 sum=0 schema=0 zt=2.938735877055719e-39 zero=0 created=1700000060.000000000
`; got != want {
		t.Errorf("protobuf scrape after the reset:\n%s\nwant:\n%s", got, want)
	}
	pastCap()
	if got, want := scrapeOpenMetrics2(r), `# TYPE h_seconds histogram
h_seconds {count:3,sum:7.0,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0,positive_spans:[0:3],positive_buckets:[1,1,1]} st@1700000060.0
# EOF
`; got != want {
		t.Errorf("OpenMetrics 2.0 scrape that resets:\n%s\nwant:\n%s", got, want)
	}
	if got, want := scrapeOpenMetrics2(r), `# TYPE h_seconds histogram
h_seconds {count:0,sum:0.0,schema:0,zero_threshold:2.938735877055719e-39,zero_count:0} st@1700000120.0
# EOF
`; got != want {
		t.Errorf("OpenMetrics 2.0 scrape after the reset:\n%s\nwant:\n%s", got, want)
	}
}

// TestNativeResetExemplars checks that a reset keeps a series' exemplars.
func TestNativeResetExemplars(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets(schemaFactor(0), 1), WithNativeReset(time.Second), WithExemplars()))
	h.ObserveWithExemplar(1, testTrace(0x01, true))
	clock.Store(int64(time.Second))
	h.Observe(2)
	ls := nativeOf(h)
	if ls.Count != 1 || len(ls.Exemplars) != 1 || ls.Exemplars[0].Value != 1 {
		t.Errorf("count %d, exemplars %v, want 1 and the exemplar of 1", ls.Count, ls.Exemplars)
	}
}

// resetChunks returns the indices of the chunks of the hot state of s, a
// series with native buckets, positive then negative ones.
func resetChunks(s *series) [2][]int32 {
	n := s.nat()
	n.mu.Lock()
	defer n.mu.Unlock()
	var idx [2][]int32
	for sign := range idx {
		if t := n.states[s.hotState()].tables[sign].Load(); t != nil {
			for _, sl := range t.sorted {
				idx[sign] = append(idx[sign], sl.idx)
			}
		}
	}
	return idx
}

// TestNativeResetMemory checks that a reset keeps the chunks that counted
// something since the series' last start, zeroed but for the observation
// that took the series past its cap, and drops the others, and drops every
// chunk if the series halved its resolution since.
func TestNativeResetMemory(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets(schemaFactor(8), 3), WithNativeReset(time.Second), WithStripes(1)))
	s := seriesOf(h)
	checkCounts := func(step string, pos map[int32]uint64) {
		t.Helper()
		ls := nativeOf(h)
		if ls.Schema != 8 || ls.Count != uint64(len(pos)) {
			t.Errorf("%s: schema %d with count %d, want 8 with %d", step, ls.Schema, ls.Count, len(pos))
		}
		checkNativeBuckets(t, ls, pos, nil)
	}
	// At schema 8, powers of 2 are 256 keys apart, 4 chunks of 64.
	for _, v := range []float64{1, 2, -1} {
		h.Observe(v)
	}
	clock.Store(int64(time.Second))
	h.Observe(4)
	if got := fmt.Sprint(resetChunks(s)); got != "[[0 4 8] [0]]" {
		t.Errorf("chunks after the first reset: %s", got)
	}
	checkCounts("after the first reset", map[int32]uint64{512: 1})
	clock.Store(int64(2 * time.Second))
	for _, v := range []float64{1, 2, 8} {
		h.Observe(v)
	}
	if got := fmt.Sprint(resetChunks(s)); got != "[[0 4 8 12] []]" {
		t.Errorf("chunks after the second reset: %s", got)
	}
	checkCounts("after the second reset", map[int32]uint64{768: 1})
	for _, v := range []float64{16, 1, 2} {
		h.Observe(v)
	}
	if ls := nativeOf(h); ls.Schema != -1 || ls.Count != 4 {
		t.Fatalf("schema %d with count %d, want -1 with 4", ls.Schema, ls.Count)
	}
	clock.Store(int64(3 * time.Second))
	h.Observe(1e10)
	key := nativeKey(1e10, 8)
	if got, want := fmt.Sprint(resetChunks(s)), fmt.Sprintf("[[%d] []]", key>>chunkBits); got != want {
		t.Errorf("chunks after a reset at another schema: %s, want %s", got, want)
	}
	checkCounts("after a reset at another schema", map[int32]uint64{key: 1})
}

// TestNativeResetAllocations checks that observations after a reset don't
// allocate where observations landed before it, and that a reset that
// keeps every chunk doesn't either.
func TestNativeResetAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	r := NewRegistry()
	clock := fakeClock(r)
	h := Must(r.Scope().Histogram("h", "", DefaultBuckets(), WithNativeBuckets(0, 1), WithNativeReset(time.Second)))
	// Each of -0.1 and 0.2 takes the series past its cap of one bucket,
	// which then starts again with it, so each period counts in the
	// chunks of both.
	h.Observe(0.2)
	if n := testing.AllocsPerRun(100, func() {
		for _, v := range []float64{-0.1, 0.2} {
			clock.Add(int64(time.Second))
			h.Observe(v)
			h.Observe(0)
			h.Observe(math.NaN())
		}
	}); n != 0 {
		t.Errorf("observations and the resets past the cap: %v allocations, want 0", n)
	}
	if ls := nativeOf(h); ls.Count != 3 || h.Count() != 3 || ls.ZeroCount != 1 || ls.Created != time.Duration(clock.Load()) {
		t.Errorf("count %d (classic %d, %d zero) since %v, want 3 (1 zero) since %v", ls.Count, h.Count(), ls.ZeroCount, ls.Created, time.Duration(clock.Load()))
	}
}

// TestNativeCap checks that a series keeps its resolution with as many
// buckets as its cap, and halves it past the cap, and that a reset starts
// counting its buckets again: as many as the cap after it don't reset it
// again.
func TestNativeCap(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets(schemaFactor(0), 3), WithStripes(1)))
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

	hr := Must(r.Scope().Histogram("hr", "", nil, WithNativeBuckets(schemaFactor(0), 3), WithNativeReset(time.Minute), WithStripes(1)))
	for _, v := range []float64{1, 2, 4} {
		hr.Observe(v)
	}
	clock.Add(int64(time.Minute))
	hr.Observe(8) // past the cap a minute after the start: a reset
	created := seriesOf(hr).created
	if ls := nativeOf(hr); ls.Count != 1 || ls.Schema != 0 || created != int64(time.Minute) {
		t.Fatalf("after the reset: count %d, schema %d, created %v", ls.Count, ls.Schema, created)
	}
	for _, v := range []float64{16, 32} {
		hr.Observe(v)
	}
	if ls := nativeOf(hr); ls.Count != 3 || ls.Schema != 0 || seriesOf(hr).created != created {
		t.Errorf("3 buckets after the reset: count %d, schema %d, created %v, want 3, 0 and no reset", ls.Count, ls.Schema, seriesOf(hr).created)
	}
}

// TestNativeZeroThreshold checks that values at the zero threshold go in
// the zero bucket, and values just above it in a bucket of their own, with
// and without WithNativeReset.
func TestNativeZeroThreshold(t *testing.T) {
	r := NewRegistry()
	for _, opts := range [][]Option{
		{WithNativeBuckets(0, 0)},
		{WithNativeBuckets(0, 0), WithNativeReset(time.Hour)},
	} {
		h := Must(r.Scope().Histogram("h"+strconv.Itoa(len(opts)), "", nil, opts...))
		h.Observe(nativeZeroThreshold)
		h.Observe(-nativeZeroThreshold)
		h.Observe(math.Nextafter(nativeZeroThreshold, 1))
		if ls := nativeOf(h); ls.ZeroCount != 2 || len(ls.Positive) != 1 || len(ls.Negative) != 0 {
			t.Errorf("%d options: zero count %d, %d positive and %d negative buckets, want 2, 1 and 0", len(opts), ls.ZeroCount, len(ls.Positive), len(ls.Negative))
		}
	}
}
