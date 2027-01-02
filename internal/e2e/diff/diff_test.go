// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package diff

import (
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/race"
)

var (
	seedsFlag = flag.Int("diff.seeds", 2000, "number of seeds TestDifferential runs, from 0 (200 with -short, 500 with -race)")
	seedFlag  = flag.Int64("diff.seed", -1, "the one seed TestDifferential runs, to reproduce a failure")
)

// An exception is a known, intentional difference between notch and
// client_golang, or a limit of a format, which the comparison allows for.
// The code that applies one names it in a comment.
type exception struct{ name, why string }

var exceptions = []exception{
	{"labelOrder", "notch writes a series' constant labels first, sorted, then its variable ones in their declared order, " +
		"and client_golang sorts them all by name; neither format gives the order a meaning, so label pairs are compared as sets"},
	{"seriesOrder", "notch sorts the series of a family by their label pairs as it writes them (constant labels first, values escaped), " +
		"client_golang by the values of its sorted label pairs; neither format requires an order, so series are compared sorted"},
	{"floatCounterNonFinite", "notch's FloatCounter.Add ignores NaN and +Inf, as its doc says, where client_golang's Counter.Add poisons the counter; " +
		"NaN and +Inf increments go to notch only, which must not change"},
	{"infBucket", "the protobuf format leaves the +Inf bucket implicit (the count) and the text format writes it; " +
		"a last +Inf bucket is dropped when it equals the count, and kept, so it shows, when it doesn't"},
	{"textNative", "the text format can't carry native buckets, so native histograms are compared through the protobuf format only, " +
		"and in the text format by their classic buckets, sum and count"},
	{"textHelpBlanks", "the text format separates the help from the name with blanks, so parsers drop the help's leading blanks and tabs; " +
		"they're trimmed from client_golang's help before it's compared with notch's text scrape"},
	{"textHelpTrailingCR", "notch trims trailing carriage returns from # HELP in text and OpenMetrics formats so CRLF line endings cannot break strict OpenMetrics parsers"},
	{"timestamps", "created timestamps differ by when each library created a series, and exemplars aren't recorded, " +
		"so neither is compared; neither library writes sample timestamps"},
}

// TestDifferential applies random programs, one per seed, to notch and to
// client_golang, and compares what they expose.
func TestDifferential(t *testing.T) {
	first, n := int64(0), int64(*seedsFlag)
	set := false
	flag.Visit(func(f *flag.Flag) { set = set || f.Name == "diff.seeds" })
	switch {
	case set:
	case testing.Short():
		n = min(n, 200)
	case race.Enabled:
		// The programs run on one goroutine, so the race detector has
		// little to check, and makes them 10 times slower.
		n = min(n, 500)
	}
	if *seedFlag >= 0 {
		first, n = *seedFlag, 1
	}
	start := time.Now()
	tl := tally{}
	var failed []int64
	for seed := first; seed < first+n; seed++ {
		p := generate(newRandSource(uint64(seed)))
		if run(p, tl) == nil {
			continue
		}
		failed = append(failed, seed)
		if len(failed) == 1 {
			t.Errorf("seed %d (go -C internal/e2e test -count=1 -run '^TestDifferential$' ./diff/ -args -diff.seed=%d):\n%s",
				seed, seed, report(p))
		}
	}
	if len(failed) > 0 {
		t.Errorf("%d of %d seeds failed: %v", len(failed), n, failed)
	}
	t.Logf("%d seeds in %v", n, time.Since(start).Round(time.Millisecond))
	if n >= 1000 {
		for _, name := range reached {
			if tl[name] == 0 {
				t.Errorf("no program reached %q", name)
			}
		}
	}
	if testing.Verbose() {
		for _, name := range slices.Sorted(maps.Keys(tl)) {
			t.Logf("%6d %s", tl[name], name)
		}
	}
}

// reached are the cases every run of 1000 seeds or more must reach.
var reached = []string{
	"Counter", "CounterVec", "FloatCounter", "FloatCounterVec", "Gauge", "GaugeVec",
	"IntGauge", "IntGaugeVec", "Histogram", "HistogramVec",
	"instances with different constant labels", "split tags", "namespace or subsystem", "help with leading blanks",
	"native histogram without classic buckets", "native histogram with classic buckets",
	"histogram with only the +Inf bucket", "native histogram with notch's default factor",
	"bounds ending in +Inf", "bound -0", "bound 0", "negative bound",
	"histogram domain eighths", "histogram domain tiny", "histogram domain wide",
	"histogram with more than 34 bounds", "family with many label values",
	"Counter.Add", "Counter.Inc", "FloatCounter.Add", "FloatCounter NaN", "FloatCounter +Inf", "FloatCounter -0",
	"Gauge.Set", "Gauge.Add", "Gauge.Sub", "Gauge.Inc", "Gauge.Dec", "Gauge NaN", "Gauge +Inf", "Gauge -Inf", "Gauge -0",
	"IntGauge.Set", "IntGauge.Add", "IntGauge.Sub", "IntGauge.Inc", "IntGauge.Dec",
	"Histogram.Observe", "Histogram NaN", "Histogram +Inf", "Histogram -Inf", "Histogram -0",
	"native observation in the zero bucket", "Counter increment of 2^53",
	"Delete", "Reset", "check", "cached handle",
	"Delete of a series", "Delete of no series", "update through a stale handle", "check of a family without series",
}

// FuzzDifferential is TestDifferential with programs the fuzzer's bytes
// choose. It reads the first KiB of an input, enough for a few families
// and tens of operations: the fuzzer minimizes every input that reaches
// new code, running the program again for each part of it it tries to
// drop, so longer inputs stall it.
func FuzzDifferential(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("\x00\x04\x01\x00\x02\x03\x01\x00\x00\xff\x10\x20\x30"))
	f.Add([]byte("\x05\x04\x03\x02\x01\x00\x7f\x80\xfe\xff\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee"))
	f.Add([]byte(strings.Repeat("\x04\x01\x02\x03", 64)))
	f.Add([]byte(strings.Repeat("\x9c\x31\xe7\x05\x48\xd2\x7a\x13\x66\xbf", 40)))
	r := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{256, 1 << 10} {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		p := generate(&byteSource{data[:min(len(data), 1<<10)]})
		if run(p, nil) != nil {
			t.Fatalf("input %q:\n%s", data, report(p))
		}
	})
}

// report shrinks p, which fails, and describes the failure of what's left:
// the program and the normalized outputs.
func report(p *program) string {
	small := shrink(p)
	fl := run(small, nil)
	if fl == nil {
		small = p
		if fl = run(p, nil); fl == nil {
			return "the failure didn't happen again"
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "at %s: %s\n", fl.where, fl.what)
	fmt.Fprintf(&b, "minimal program (%d of %d families, %d of %d operations):\n%s",
		len(small.fams), len(p.fams), len(small.ops), len(p.ops), small)
	if fl.want != "" || fl.got != "" {
		fmt.Fprintf(&b, "--- %s:\n%s--- %s:\n%s--- diff (- %s, + %s):\n%s",
			fl.wantName, fl.want, fl.gotName, fl.got, fl.wantName, fl.gotName, lineDiff(fl.want, fl.got))
	}
	b.WriteString("allowed differences:\n")
	for _, e := range exceptions {
		fmt.Fprintf(&b, "  %s: %s\n", e.name, e.why)
	}
	return b.String()
}

// shrink returns a smaller program that still fails, without the
// operations, then the families, it doesn't need.
func shrink(p *program) *program {
	for chunk := max(len(p.ops)/2, 1); ; chunk /= 2 {
		for i := 0; i < len(p.ops); {
			if q := p.withoutOps(i, min(i+chunk, len(p.ops))); run(q, nil) != nil {
				p = q
			} else {
				i += chunk
			}
		}
		if chunk == 1 {
			break
		}
	}
	for i := len(p.fams) - 1; i >= 0 && len(p.fams) > 1; i-- {
		if q := p.withoutFamily(i); run(q, nil) != nil {
			p = q
		}
	}
	return p
}

func (p *program) withoutOps(i, j int) *program {
	q := &program{fams: p.fams}
	q.ops = append(append(q.ops, p.ops[:i]...), p.ops[j:]...)
	return q
}

func (p *program) withoutFamily(fi int) *program {
	q := &program{}
	q.fams = append(append(q.fams, p.fams[:fi]...), p.fams[fi+1:]...)
	for _, o := range p.ops {
		switch {
		case o.kind == opCheck:
		case o.fam == fi:
			continue
		case o.fam > fi:
			o.fam--
		}
		q.ops = append(q.ops, o)
	}
	return q
}

// TestDifferentialOpenMetricsAndDownscale checks OpenMetrics 2.0 via expfmt
// on random programs, OpenMetrics 1.0 via expfmt on non-negative programs
// (with units, exemplars, and trailing CR in help), and low
// WithNativeMaxBuckets downscaling against client_golang.
func TestDifferentialOpenMetricsAndDownscale(t *testing.T) {
	seeds := 50
	if testing.Short() {
		seeds = 10
	}
	for seed := range seeds {
		p := generate(newRandSource(uint64(seed)))
		if fl := runWithOM2(p); fl != nil {
			t.Fatalf("seed %d OM2: %s: %s", seed, fl.where, fl.what)
		}
	}

	// Low nativeMax downscaling equivalence against client_golang.
	for _, maxBuckets := range []int{8, 16} {
		t.Run(fmt.Sprintf("downscale_%d", maxBuckets), func(t *testing.T) {
			nr := notch.NewRegistry()
			nh := notch.Must(nr.Scope().Histogram("lat_seconds", "Latency.\r", []float64{0.1, 1},
				notch.WithNativeBucketFactor(1.1), notch.WithNativeMaxBuckets(maxBuckets)))
			pr := prometheus.NewPedanticRegistry()
			ph := prometheus.NewHistogram(prometheus.HistogramOpts{
				Name:                           "lat_seconds",
				Help:                           "Latency.\r",
				Buckets:                        []float64{0.1, 1},
				NativeHistogramBucketFactor:    1.1,
				NativeHistogramMaxBucketNumber: uint32(maxBuckets),
			})
			pr.MustRegister(ph)
			for i := -30; i <= 30; i++ {
				var v float64
				if i < 0 {
					v = 1 / float64(int(1)<<min(-i, 20))
				} else {
					v = float64(int(1) << min(i, 20))
				}
				nh.Observe(v)
				ph.Observe(v)
			}
			gathered, err := pr.Gather()
			if err != nil {
				t.Fatal(err)
			}
			ns := &notchSide{
				reg:     nr,
				handler: nr.Handler(notch.WithFormats(notch.FormatText, notch.FormatOpenMetrics, notch.FormatProtobuf, notch.FormatOpenMetrics2)),
			}
			pb, err := ns.scrapeProto()
			if err != nil {
				t.Fatal(err)
			}
			if got, want := render(pb), render(gathered); got != want {
				t.Errorf("protobuf downscale(%d) mismatch:\n%s", maxBuckets, lineDiff(want, got))
			}
			om2, err := ns.scrapeOpenMetrics2()
			if err != nil {
				t.Fatal(err)
			}
			if got, want := render(om2), render(om2View(gathered)); got != want {
				t.Errorf("OM2 downscale(%d) mismatch:\n%s", maxBuckets, lineDiff(want, got))
			}
			if _, err := ns.scrapeOpenMetrics1(); err != nil {
				t.Errorf("OM1 decode failed: %v", err)
			}
		})
	}
}
