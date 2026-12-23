// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"time"
)

const (
	// maxStripes caps the number of cells a striped metric spreads its
	// writes over.
	maxStripes = 64
	// maxAutoStripes caps the number of cells picked from GOMAXPROCS.
	maxAutoStripes = 16
	// maxAutoStripesLabeled caps it for families with labels, which may
	// have many series.
	maxAutoStripesLabeled = 4
	// autoStripes is the stripes option of WithStripes(0).
	autoStripes = -1
)

// An Option configures a metric family when it's registered. Options are
// part of the family's identity, except WithStripes: registering the same
// name again with different options is a conflict.
type Option func(*options)

type options struct {
	maxSeries int
	idle      time.Duration
	// stripes is 0 without stripes, autoStripes for a count picked from
	// GOMAXPROCS, or a power of two from 2 to maxStripes. WithStripes(1)
	// sets 1 until applyOptions makes it 0, so a histogram can tell it
	// from no option, which means autoStripes.
	stripes int
	unit    string
	// hasNative is set by WithNativeBuckets. applyOptions turns
	// nativeFactor into nativeSchema, so factors with the same schema
	// match, and sets nativeMax if it's 0.
	hasNative bool
	// exemplars is set by WithExemplars.
	exemplars    bool
	nativeSchema int8
	// nativeResetSet is set by WithNativeReset, with nativeReset, so
	// applyOptions can tell WithNativeReset(0) from no option.
	nativeResetSet bool
	nativeFactor   float64
	nativeMax      int
	nativeReset    time.Duration
}

// WithMaxSeries overrides the registry's default limit of 2,000 series
// for a family with variable labels (see WithDefaultMaxSeries). Zero
// disables the cap for this family. A negative limit is an ErrInvalid.
//
// Once the family has n series, new label combinations share an overflow
// series. Its variable labels are all "__overflow__" and its constant
// labels keep their values. That combination is reserved even before the
// family fills and doesn't count against the cap. Counter increments and
// histogram observations accumulate. On a Gauge or IntGauge, Set replaces
// the shared value; it doesn't sum the overflowing gauges.
//
// The cap is per family, not per scope: the series a family has through
// every Tagged scope it's registered from count together, and once it's
// full, the new label values of each scope get that scope's overflow
// series. One scope can fill the cap for the others. Keep the set of
// scopes bounded: use variable labels, not Tagged or Sub, for values
// supplied by requests. The limit bounds neither the number of scopes
// nor the size of the label values.
//
// The cap is soft. A series an idle timeout removed (see WithIdleTimeout)
// comes back when a handle the program kept to it is updated, even past
// the cap, while its label values, asked for again, get the overflow
// series. So the program's handles, not the label values it receives,
// decide by how much a family can exceed n.
func WithMaxSeries(n int) Option {
	return func(o *options) { o.maxSeries = n }
}

// WithIdleTimeout removes the series of a labeled family that haven't been
// updated for at least d. Each scrape samples activity. A sample that
// sees an update keeps the series for at least another d. No timer runs.
//
// If no sample has started for d, a lookup that would overflow a full
// family can sample it and reuse a freed slot. A lookup that creates a
// series can also sample a family with at least 1,024 live series and
// at least 25% more than the last sample left. Without scrapes, idle
// series can remain indefinitely if growth stops below that threshold.
// Sampling takes time proportional to the family's size. Lookups of
// existing series never start a sample.
//
// A handle to a removed series stays valid: updating it puts
// the same series back with its value. Asking the family for the same
// label values puts it back too until the garbage collector frees it,
// unless the family is full (see WithMaxSeries); after that, the values
// get a new series that starts from zero. It needs label names.
func WithIdleTimeout(d time.Duration) Option {
	return func(o *options) { o.idle = d }
}

// WithStripes spreads the writes of each series of a counter, float
// counter or histogram family over n cells, each on its own cache line, and
// sums them on scrape. It cuts contention on a series updated from many
// goroutines at once, at the cost of n times the memory per series and of
// reading n cells per series on scrape. n is rounded up to a power of two
// and capped at 64, and WithStripes(1) turns stripes off. n <= 0 picks
// GOMAXPROCS, rounded up to a power of two and capped at 16, or at 4 for a
// family with labels (constant or variable), which may have many series.
// Other kinds take no stripes: WithStripes with any count but 1 is an
// ErrInvalid for them.
//
// Stripes are a performance setting, not part of a family's identity: the
// first registration of a family sets them, and registering it again with
// other stripes returns it as it is, with the stripes it has.
//
// Histograms are striped as with WithStripes(0) unless the option says
// otherwise, since their sum is a float added with a compare-and-swap loop,
// which slows down several times when goroutines observe the same series
// at once. A stripe holds the bucket counts and the sum, rounded up to a
// cache line, so WithStripes(1) saves memory for histograms with many
// series, or observed from one goroutine at a time. A striped histogram
// adds its sum up per stripe, so the last digits of _sum can depend on the
// stripes observations landed in. Counters and float counters aren't
// striped unless the option says so.
func WithStripes(n int) Option {
	return func(o *options) {
		switch {
		case n <= 0:
			o.stripes = autoStripes
		case n == 1:
			o.stripes = 1
		default:
			o.stripes = 1 << bits.Len(uint(min(n, maxStripes)-1))
		}
	}
}

// WithUnit sets the unit of a metric family, such as "seconds" or "bytes".
// As OpenMetrics requires, the family's name must end with an underscore
// and the unit, before _total for counters (as in
// request_duration_seconds and cpu_seconds_total), and the unit may hold
// only the characters of a metric name; otherwise registration returns an
// ErrInvalid. The name checked is the full one, with the scope's prefix.
// OpenMetrics output writes the unit, and the otlp package sends it; the
// text format doesn't carry units. A name that isn't classic, in a registry
// with UTF-8 names, may no longer end with its unit once escaped with dots
// or values, which double underscores; OpenMetrics output with those
// schemes writes no unit for it. An empty unit is none, the default.
func WithUnit(unit string) Option {
	return func(o *options) { o.unit = unit }
}

// WithNativeBuckets gives a histogram family native buckets, as Prometheus
// calls them: exponential buckets with no fixed range, kept only where
// observations landed, which Prometheus stores as one sample per scrape
// rather than a series per bucket. Each bucket's upper bound is a
// constant factor times its lower bound, at most factor: Prometheus
// defines the bounds of the factors 2^(2^-s) for each schema s from -4
// (65536) to 8 (1.0027), and the family takes the largest of them not
// above factor, so 1.1 gives 1.0905 (schema 3) and 2 gives 2 (schema 0).
// maxBuckets caps the buckets with observations of each series: an
// observation that takes a series past it halves the series' resolution,
// merging its buckets in pairs, down to schema -4 (or starts the series
// again, see WithNativeReset; a scrape that finds a series due a reset
// writes it, over the cap, before it resets it). WithNativeBuckets(0, 0)
// picks factor 1.1
// and 160 buckets, as Prometheus suggests. A factor that isn't 0 or above
// 1, or a negative maxBuckets, is an ErrInvalid.
//
// Values within 2^-128 of zero go in the zero bucket, and NaN in no
// bucket, but every observation is counted. The histogram keeps its
// classic buckets: with nil or empty bounds it has native buckets only,
// and with bounds it has both, as in the Prometheus Go client, so
// dashboards can move from one to the other. Native buckets take more
// memory than a few classic ones: a series allocates 64 buckets at a time
// (512 bytes) where observations land, once.
//
// The Prometheus protobuf format carries native buckets, which
// Registry.Handler serves to scrapers that ask for it (Prometheus does
// when its scrape_native_histograms setting is on), and so does
// OpenMetrics 2.0, which it serves with WithOpenMetrics2; the otlp package
// sends them as exponential histograms. The text format and OpenMetrics
// 1.0 write the classic buckets: with native buckets only, a +Inf bucket,
// _sum and _count.
func WithNativeBuckets(factor float64, maxBuckets int) Option {
	return func(o *options) {
		o.hasNative = true
		o.nativeFactor = factor
		o.nativeMax = maxBuckets
	}
}

// WithNativeReset makes the series of a histogram family with native
// buckets (see WithNativeBuckets) start again from zero instead of halving
// their resolution, when an observation takes one past its bucket cap at
// least d after it started or was last reset, as the Prometheus Go
// client's NativeHistogramMinResetDuration does. Halving lasts for the
// life of a series, so one burst of widely spread values lowers its
// resolution for good; a reset brings it back to the family's resolution.
// Within d of its start, a series halves its resolution as it does
// without the option.
//
// A reset is a counter reset: what the series counted since it was last
// scraped or exported is lost from rates and increases, as when a program
// restarts. The observation that took it past its cap is recorded again
// after the reset, as the first of the new start, unless a scrape held the
// series when it came: then the next scrape that reads its native buckets
// (in the protobuf format, OpenMetrics 2.0 or OTLP) resets it, after it
// read what the series counted, that observation included. A reset clears
// all of the series' counts, those of its classic buckets, its sum and its
// count too, so they agree in every format, and the time of the reset
// becomes the series' start: its _created sample in OpenMetrics 1.0, its
// created timestamp in the protobuf format, its start time in OpenMetrics
// 2.0 and in OTLP. It keeps the series' exemplars, and, unless the series
// halved its resolution since its last start, the memory of its native
// buckets where observations landed, so later observations in the same
// ranges don't allocate. An observation recorded while a reset runs is
// lost, though its exemplar may be kept.
//
// d must be above 0, and the family must have native buckets; otherwise
// registration returns an ErrInvalid. Like the other options, d is part of
// the family's identity.
func WithNativeReset(d time.Duration) Option {
	return func(o *options) {
		o.nativeResetSet = true
		o.nativeReset = d
	}
}

// WithExemplars makes the series of a counter, float counter or histogram
// family keep exemplars: values recorded with the trace span they came
// from, by Counter.AddWithExemplar, FloatCounter.AddWithExemplar and
// Histogram.ObserveWithExemplar, so a dashboard can link a spike or a slow
// bucket to a trace. A counter keeps the latest exemplar, and a histogram
// the latest of each classic bucket, including +Inf. A histogram with
// native buckets only keeps up to 8, the latest in each of 8 ranges of
// absolute values between powers of 4, which wrap around every factor of
// 65536 (1 to 4 shares one with 65536 to 262144), so slow outliers aren't
// replaced by common values. Exemplars take memory in each series of the
// family, a slot per counter or bucket. Series of families without the
// option don't grow, and the WithExemplar methods record their values
// without an exemplar there.
//
// OpenMetrics output writes the exemplars after the values of counters
// and buckets, the Prometheus protobuf format carries them (a histogram
// with native buckets only writes its +Inf bucket there for the latest,
// as the Prometheus Go client does, for scrapers that read it as a classic
// one), and the otlp package sends them; the text format can't. The option
// on any other kind of metric is an ErrInvalid.
func WithExemplars() Option {
	return func(o *options) { o.exemplars = true }
}

// stripeCount returns the number of cells for the stripes option of a
// family, with labels or without.
func stripeCount(stripes int, labeled bool) int {
	switch {
	case stripes == autoStripes:
		n := min(runtime.GOMAXPROCS(0), maxAutoStripes)
		if labeled {
			n = min(n, maxAutoStripesLabeled)
		}
		return 1 << bits.Len(uint(n-1))
	case stripes > 1:
		return stripes
	}
	return 1
}

func applyOptions(opts []Option, k kind, labeled bool, defaultMaxSeries int) (options, error) {
	var o options
	if labeled && k != kindCounterFunc && k != kindGaugeFunc {
		o.maxSeries = defaultMaxSeries
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	switch {
	case o.stripes == 0 && k == kindHistogram:
		o.stripes = autoStripes
	case o.stripes == 1:
		o.stripes = 0
	}
	switch {
	case o.maxSeries < 0:
		return o, fmt.Errorf("%w: max series %d", ErrInvalid, o.maxSeries)
	case o.idle < 0:
		return o, fmt.Errorf("%w: idle timeout %v", ErrInvalid, o.idle)
	case (o.maxSeries > 0 || o.idle > 0) && !labeled:
		return o, fmt.Errorf("%w: max series and idle timeout need label names", ErrInvalid)
	case o.stripes != 0 && k != kindCounter && k != kindFloatCounter && k != kindHistogram:
		return o, fmt.Errorf("%w: stripes only apply to counters and histograms", ErrInvalid)
	case o.exemplars && k != kindCounter && k != kindFloatCounter && k != kindHistogram:
		return o, fmt.Errorf("%w: exemplars only apply to counters and histograms", ErrInvalid)
	}
	if o.nativeResetSet {
		switch {
		case !o.hasNative || k != kindHistogram:
			return o, fmt.Errorf("%w: native reset needs native buckets", ErrInvalid)
		case o.nativeReset <= 0:
			return o, fmt.Errorf("%w: native reset after %v", ErrInvalid, o.nativeReset)
		}
	}
	if o.hasNative {
		switch {
		case k != kindHistogram:
			return o, fmt.Errorf("%w: native buckets only apply to histograms", ErrInvalid)
		case o.nativeFactor != 0 && !(o.nativeFactor > 1):
			return o, fmt.Errorf("%w: native bucket factor %v", ErrInvalid, o.nativeFactor)
		case o.nativeMax < 0:
			return o, fmt.Errorf("%w: native max buckets %d", ErrInvalid, o.nativeMax)
		}
		if o.nativeFactor == 0 {
			o.nativeFactor = defaultNativeFactor
		}
		if o.nativeMax == 0 {
			o.nativeMax = defaultNativeMax
		}
		// A series has fewer buckets than that at every schema.
		o.nativeMax = min(o.nativeMax, math.MaxInt32)
		o.nativeSchema = pickSchema(o.nativeFactor)
		o.nativeFactor = 0
	}
	return o, nil
}
