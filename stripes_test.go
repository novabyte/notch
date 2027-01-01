// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/novabyte/notch/internal/link"
)

func TestStripes(t *testing.T) {
	for _, n := range []int{-1, 0, 1} {
		if _, err := applyOptions([]Option{WithStripes(n)}, kindCounter, false, 0); !errors.Is(err, ErrInvalid) {
			t.Errorf("WithStripes(%d) = %v, want ErrInvalid", n, err)
		}
	}
	for _, tc := range []struct{ n, want int }{{2, 2}, {3, 4}, {9, 16}, {1000, maxStripes}} {
		o, err := applyOptions([]Option{WithStripes(tc.n)}, kindCounter, false, 0)
		if err != nil || o.stripes != tc.want {
			t.Errorf("WithStripes(%d) = %d, %v, want %d", tc.n, o.stripes, err, tc.want)
		}
	}
	// Histograms are striped unless WithoutStripes is given; counters aren't.
	for _, tc := range []struct {
		k    kind
		opts []Option
		want int
	}{
		{kindHistogram, nil, autoStripes},
		{kindHistogram, []Option{WithAutoStripes()}, autoStripes},
		{kindHistogram, []Option{WithoutStripes()}, 0},
		{kindHistogram, []Option{WithStripes(4)}, 4},
		{kindCounter, nil, 0},
		{kindCounter, []Option{WithAutoStripes()}, autoStripes},
		{kindCounter, []Option{WithoutStripes()}, 0},
		{kindFloatCounter, nil, 0},
		{kindGauge, []Option{WithoutStripes()}, 0},
	} {
		if o, err := applyOptions(tc.opts, tc.k, false, 0); err != nil || o.stripes != tc.want {
			t.Errorf("%s with %d options: stripes %d, %v, want %d", tc.k, len(tc.opts), o.stripes, err, tc.want)
		}
	}
	for _, tc := range []struct{ stripes, want int }{{0, 1}, {2, 2}, {maxStripes, maxStripes}} {
		for _, vec := range []bool{false, true} {
			if got := stripeCount(tc.stripes, vec); got != tc.want {
				t.Errorf("stripeCount(%d, %v) = %d, want %d", tc.stripes, vec, got, tc.want)
			}
		}
	}
	procs := runtime.GOMAXPROCS(0)
	if n := stripeCount(autoStripes, false); n < 1 || n > maxAutoStripes || n&(n-1) != 0 || n < min(procs, maxAutoStripes) {
		t.Errorf("stripeCount(autoStripes, false) = %d with GOMAXPROCS %d", n, procs)
	}
	if n := stripeCount(autoStripes, true); n < 1 || n > maxAutoStripesLabeled || n&(n-1) != 0 || n < min(procs, maxAutoStripesLabeled) {
		t.Errorf("stripeCount(autoStripes, true) = %d with GOMAXPROCS %d", n, procs)
	}
	// Only families with variable labels pick fewer auto stripes; tagged
	// scalar histograms get full auto stripes.
	sr := NewRegistry()
	for _, tc := range []struct {
		f    *family
		want int
	}{
		{seriesOf(Must(sr.Scope().Histogram("plain", "", []float64{}))).fam, stripeCount(autoStripes, false)},
		{seriesOf(Must(sr.Scope().Tagged(Labels{"a": "b"}).Histogram("tagged", "", []float64{}))).fam, stripeCount(autoStripes, false)},
		{seriesOf(Must(sr.Scope().HistogramVec("vec", "", []string{"a"}, []float64{})).With("b")).fam, stripeCount(autoStripes, true)},
		{seriesOf(Must(sr.Scope().HistogramVec("vec16", "", []string{"a"}, []float64{}, WithStripes(16))).With("b")).fam, 16},
	} {
		if tc.f.nstripes != tc.want {
			t.Errorf("%s: %d stripes, want %d", tc.f.name, tc.f.nstripes, tc.want)
		}
	}

	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", "", WithStripes(8)))
	fc := Must(r.Scope().FloatCounter("f_total", "", WithStripes(8)))
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				c.Inc()
				fc.Add(0.5)
			}
		})
	}
	wg.Wait()
	if c.Value() != 8000 || fc.Value() != 4000 {
		t.Errorf("counter %d, float counter %v, want 8000 and 4000", c.Value(), fc.Value())
	}
	if got, want := scrape(r), "# TYPE c_total counter\nc_total 8000\n# TYPE f_total counter\nf_total 4000\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestStripedHistogram(t *testing.T) {
	r := NewRegistry()
	bounds := LinearBuckets(1, 1, 20)
	h := Must(r.Scope().Histogram("h", "", bounds, WithStripes(4)))
	f := h.s.fam
	if f.nstripes != 4 || f.histStride%(cacheLine/8) != 0 || f.histStride < len(bounds)+2 || len(h.s.cells) != 4*f.histStride {
		t.Fatalf("%d stripes of %d words, %d words in all", f.nstripes, f.histStride, len(h.s.cells))
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 2100 {
				h.Observe(float64(i % 21))
			}
		})
	}
	wg.Wait()
	if h.Count() != 8*2100 || h.Sum() != 8*100*210 {
		t.Errorf("count %d sum %v, want %d and %d", h.Count(), h.Sum(), 8*2100, 8*100*210)
	}
	out := scrape(r)
	for _, line := range []string{`h_bucket{le="1"} 1600`, `h_bucket{le="10"} 8800`, `h_bucket{le="20"} 16800`, `h_bucket{le="+Inf"} 16800`, "h_sum 168000", "h_count 16800"} {
		if !strings.Contains(out, line+"\n") {
			t.Errorf("output lacks %q:\n%s", line, out)
		}
	}
}

// TestStripesIdentity checks that stripes aren't part of a family's
// identity: the first registration sets them, and later ones with other
// stripes get the same family, while collectors cannot share application
// families at all.
func TestStripesIdentity(t *testing.T) {
	r := NewRegistry()
	a := Must(r.Scope().Counter("a_total", "", WithStripes(4)))
	if Must(r.Scope().Counter("a_total", "")) != a || Must(r.Scope().Counter("a_total", "", WithoutStripes())) != a {
		t.Error("registering a striped counter again without stripes gave another counter")
	}
	if a.s.fam.nstripes != 4 {
		t.Errorf("the counter has %d stripes, want the first registration's 4", a.s.fam.nstripes)
	}
	if Must(r.Scope().Counter("b_total", "")) != Must(r.Scope().Counter("b_total", "", WithStripes(8))) {
		t.Error("registering a counter again with stripes gave another counter")
	}
	if u := Must(r.Scope().Histogram("u", "", []float64{}, WithoutStripes())); u.s.fam.nstripes != 1 || len(u.s.cells) != 2 {
		t.Errorf("WithoutStripes histogram: %d stripes, %d words, want 1 and 2", u.s.fam.nstripes, len(u.s.cells))
	}
	h := Must(r.Scope().Histogram("h", "", []float64{}))
	prev := runtime.GOMAXPROCS(runtime.GOMAXPROCS(0) + 3)
	defer runtime.GOMAXPROCS(prev)
	for _, opt := range []Option{WithAutoStripes(), WithoutStripes(), WithStripes(2)} {
		if Must(r.Scope().Histogram("h", "", []float64{}, opt)) != h {
			t.Error("reregistering histogram with another striping option gave another histogram")
		}
	}
	_, err := link.AddCollector(r.Scope(), "c", nil, func(reg link.Registrar) (func(), error) {
		_, err := reg([]link.Metric{{Kind: link.Counter, Name: "a_total"}})
		return nil, err
	})
	if !errors.Is(err, ErrConflict) {
		t.Errorf("a collector registering an application counter: %v, want ErrConflict", err)
	}
	_, err = link.AddCollector(r.Scope(), "c", nil, func(reg link.Registrar) (func(), error) {
		_, regErr := reg([]link.Metric{{Kind: link.Histogram, Name: "h", Bounds: []float64{}}})
		return nil, regErr
	})
	if !errors.Is(err, ErrConflict) {
		t.Errorf("a collector registering an application histogram: %v, want ErrConflict", err)
	}
}
