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
	// maxAutoStripesLabeled caps it for families with variable labels,
	// which may have many series.
	maxAutoStripesLabeled = 4
	// autoStripes is the normalized stripes value for WithAutoStripes.
	autoStripes = -1
)

type stripesMode uint8

const (
	stripesDefault stripesMode = iota
	stripesFixed
	stripesAuto
	stripesOff
)

// An Option configures a metric family when it's registered. Options are
// part of the family's identity, except striping options: registering the
// same name again with different options is a conflict.
type Option func(*options)

type options struct {
	maxSeries int
	idle      time.Duration
	// stripes is 0 without stripes, autoStripes for a count picked from
	// GOMAXPROCS, or a power of two from 2 to maxStripes. WithoutStripes
	// sets noStripes until applyOptions normalizes it to 0, so histograms
	// can distinguish it from no option (autoStripes).
	stripes int
	unit    string
	// hasNative is set by WithNativeBuckets, WithNativeBucketFactor or
	// WithNativeMaxBuckets. applyOptions turns nativeFactor into
	// nativeSchema and sets default nativeMax if unset.
	hasNative bool
	// exemplars is set by WithExemplars.
	exemplars    bool
	nativeSchema int8
	nativeFactor float64
	nativeMax    int

	// Transient validation flags cleared at the end of applyOptions so
	// equivalent normalized options compare equal in desc.diff.
	maxSeriesSet    bool
	idleSet         bool
	stripesMode     stripesMode
	nativeFactorSet bool
	nativeMaxSet    bool
}

// WithMaxSeries overrides the registry's default limit of 2,000 series
// for a family with variable labels (see WithDefaultMaxSeries). Zero
// disables the cap for this family. A negative limit, or passing the
// option to a scalar or callback family, is an ErrInvalid.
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
// nor the size of the label values (see WithMaxLabelValueLength).
//
// The cap is soft. A series an idle timeout removed (see WithIdleTimeout)
// comes back when a handle the program kept to it is updated, even past
// the cap, while its label values, asked for again, get the overflow
// series. So the program's handles, not the label values it receives,
// decide by how much a family can exceed n.
func WithMaxSeries(n int) Option {
	return func(o *options) {
		o.maxSeries = n
		o.maxSeriesSet = true
	}
}

// WithIdleTimeout removes the series of a labeled family that haven't been
// updated for at least d. Non-zero Gauge and IntGauge series are kept until
// they return to zero. Each scrape samples activity. A sample that sees an
// update keeps the series for at least another d. No timer runs.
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
// get a new series that starts from zero. Passing the option to a scalar
// or callback family, or a negative duration, is an ErrInvalid.
func WithIdleTimeout(d time.Duration) Option {
	return func(o *options) {
		o.idle = d
		o.idleSet = true
	}
}

// WithStripes spreads the writes of each series of a counter, float
// counter or histogram family over n cells, each on its own cache line, and
// sums them on scrape. n must be at least 2; it is rounded up to a power
// of two and capped at 64. Use WithAutoStripes to size stripes from
// GOMAXPROCS, or WithoutStripes to disable striping.
//
// Stripes are a performance setting, not part of a family's identity: the
// first registration of a family sets them, and registering it again with
// other stripes returns it as it is, with the stripes it has.
//
// Histograms use WithAutoStripes unless another striping option is given.
// Counters and float counters aren't striped unless requested. Other
// metric kinds return ErrInvalid for WithStripes or WithAutoStripes.
func WithStripes(n int) Option {
	return func(o *options) {
		o.stripes = n
		o.stripesMode = stripesFixed
	}
}

// WithAutoStripes spreads writes over a power-of-two number of cache lines
// picked from GOMAXPROCS, capped at 16 (or at 4 for a Vec with variable
// labels). It applies to counters, float counters and histograms.
func WithAutoStripes() Option {
	return func(o *options) {
		o.stripesMode = stripesAuto
	}
}

// WithoutStripes disables striping for a counter, float counter or
// histogram family, saving memory for high-cardinality histograms or
// single-writer metrics.
func WithoutStripes() Option {
	return func(o *options) {
		o.stripesMode = stripesOff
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

// WithNativeBuckets gives a histogram family native (exponential) buckets
// with Prometheus's suggested defaults: bucket factor 1.1 (schema 3, actual
// factor ~1.0905) and a target limit of 160 populated buckets per series.
// Use WithNativeBucketFactor and WithNativeMaxBuckets to customize them.
//
// Each bucket's upper bound is a constant factor times its lower bound:
// Prometheus defines schemas s from -4 (factor 65536) to 8 (factor ~1.0027)
// with factor 2^(2^-s). Factors below ~1.0027 clamp to schema 8 and factors
// above 65536 clamp to schema -4. When observations exceed the target
// bucket limit, the series halves its resolution (merging buckets in pairs)
// down to schema -4, so the bucket limit is a soft target rather than a
// hard memory ceiling.
//
// Values within 2^-128 of zero go in the zero bucket, and NaN in no
// bucket, but every observation is counted. With nil or empty classic
// bounds the histogram has native buckets only; with classic bounds it has
// both. Native buckets allocate 64 buckets (512 bytes) per populated chunk.
func WithNativeBuckets() Option {
	return func(o *options) { o.hasNative = true }
}

// WithNativeBucketFactor enables native buckets on a histogram with the
// largest Prometheus schema whose factor 2^(2^-s) is at most factor (clamped
// to schema 8 for very small factors and schema -4 for very large ones).
// factor must be finite and greater than 1.
func WithNativeBucketFactor(factor float64) Option {
	return func(o *options) {
		o.hasNative = true
		o.nativeFactor = factor
		o.nativeFactorSet = true
	}
}

// WithNativeMaxBuckets enables native buckets on a histogram with a target
// limit of maxBuckets populated buckets per series before halving
// resolution down to schema -4. maxBuckets must be positive.
func WithNativeMaxBuckets(maxBuckets int) Option {
	return func(o *options) {
		o.hasNative = true
		o.nativeMax = maxBuckets
		o.nativeMaxSet = true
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
// family, with variable labels or without.
func stripeCount(stripes int, vec bool) int {
	switch {
	case stripes == autoStripes:
		n := min(runtime.GOMAXPROCS(0), maxAutoStripes)
		if vec {
			n = min(n, maxAutoStripesLabeled)
		}
		return 1 << bits.Len(uint(n-1))
	case stripes > 1:
		return stripes
	}
	return 1
}

func applyOptions(opts []Option, k kind, vec bool, defaultMaxSeries int) (options, error) {
	var o options
	if vec && k != kindCounterFunc && k != kindGaugeFunc {
		o.maxSeries = defaultMaxSeries
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	switch o.stripesMode {
	case stripesDefault:
		if k == kindHistogram {
			o.stripes = autoStripes
		}
	case stripesAuto:
		o.stripes = autoStripes
	case stripesOff:
		o.stripes = 0
	case stripesFixed:
		if o.stripes < 2 {
			return o, fmt.Errorf("%w: stripes %d must be at least 2 (use WithAutoStripes or WithoutStripes)", ErrInvalid, o.stripes)
		}
		o.stripes = 1 << bits.Len(uint(min(o.stripes, maxStripes)-1))
	}
	switch {
	case o.maxSeries < 0:
		return o, fmt.Errorf("%w: max series %d", ErrInvalid, o.maxSeries)
	case o.idle < 0:
		return o, fmt.Errorf("%w: idle timeout %v", ErrInvalid, o.idle)
	case (o.maxSeriesSet || o.idleSet) && (k == kindCounterFunc || k == kindGaugeFunc):
		return o, fmt.Errorf("%w: max series and idle timeout don't apply to funcs", ErrInvalid)
	case (o.maxSeriesSet || o.idleSet) && !vec:
		return o, fmt.Errorf("%w: max series and idle timeout need label names", ErrInvalid)
	case o.stripes != 0 && k != kindCounter && k != kindFloatCounter && k != kindHistogram:
		return o, fmt.Errorf("%w: stripes only apply to counters and histograms", ErrInvalid)
	case o.exemplars && k != kindCounter && k != kindFloatCounter && k != kindHistogram:
		return o, fmt.Errorf("%w: exemplars only apply to counters and histograms", ErrInvalid)
	}
	if o.hasNative {
		switch {
		case k != kindHistogram:
			return o, fmt.Errorf("%w: native buckets only apply to histograms", ErrInvalid)
		case o.nativeFactorSet && (!(o.nativeFactor > 1) || math.IsInf(o.nativeFactor, 0)):
			return o, fmt.Errorf("%w: native bucket factor %v", ErrInvalid, o.nativeFactor)
		case o.nativeMaxSet && o.nativeMax <= 0:
			return o, fmt.Errorf("%w: native max buckets %d", ErrInvalid, o.nativeMax)
		}
		if !o.nativeFactorSet {
			o.nativeFactor = defaultNativeFactor
		}
		if !o.nativeMaxSet {
			o.nativeMax = defaultNativeMax
		}
		// A series has fewer buckets than that at every schema.
		o.nativeMax = min(o.nativeMax, math.MaxInt32)
		o.nativeSchema = pickSchema(o.nativeFactor)
		o.nativeFactor = 0
	}
	o.maxSeriesSet = false
	o.idleSet = false
	o.stripesMode = stripesDefault
	o.nativeFactorSet = false
	o.nativeMaxSet = false
	return o, nil
}
