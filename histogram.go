// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"math"
	"strconv"
	"time"
)

// A Histogram counts observations in buckets with fixed upper bounds, and
// keeps their sum. It's written in the classic Prometheus format: a
// cumulative _bucket series per bound with an le label, then _sum and
// _count. WithNativeBuckets adds native buckets, or replaces the classic
// ones with nil bounds. Its methods are safe for concurrent use and don't
// allocate on live series, except for an observation of a histogram with
// native buckets that lands where none of its buckets were yet (see
// WithNativeBuckets). Histograms come from a Scope or a HistogramVec: the
// zero value isn't usable, and a Histogram must not be copied after
// creation; retain and pass the returned pointer.
//
// A scrape reads a series' count and its sum one after the other, while
// observations go on, so they aren't one snapshot: _count always matches
// the buckets, but _sum may include more or fewer of the observations
// recorded during the scrape, and Count and Sum read them apart too.
// Negative observations make the sum go down. OpenMetrics 1.0 output
// writes _sum even when it's negative or NaN, which the OpenMetrics 1.0
// specification forbids and strict parsers reject, because Prometheus
// accepts it and the Prometheus Go client writes it too.
type Histogram struct {
	_ [0]*Histogram // so the handle types don't convert to each other
	s series
}

// Observe records v. NaN is counted in the +Inf bucket and makes the sum
// NaN, as in the Prometheus client libraries; native buckets count it in
// none of their buckets.
func (h *Histogram) Observe(v float64) {
	s := &h.s
	if s.is(flagDiscard) {
		return
	}
	f := s.fam
	c := s.cells
	if f.nstripes > 1 {
		c = c[stripe(f.nstripes)*f.histStride:]
	}
	if f.hasNative {
		s.observeNative(c, v)
		return
	}
	if v < 0 && !s.is(flagHasNegative) {
		s.set(flagHasNegative, true)
	}
	c[bucket(f.bounds, v)].Add(1)
	addFloat(&c[len(f.bounds)+1], v)
	s.touch()
}

// ObserveWithExemplar records v, and records it as the exemplar of its
// bucket with the trace span tc and the time, if the family keeps
// exemplars (see WithExemplars) and tc has a trace ID.
func (h *Histogram) ObserveWithExemplar(v float64, tc TraceContext) {
	s := &h.s
	if s.is(flagDiscard) {
		return
	}
	f := s.fam
	c := s.cells
	if f.nstripes > 1 {
		c = c[stripe(f.nstripes)*f.histStride:]
	}
	var i int
	if f.hasNative {
		i = s.observeNative(c, v)
		if len(f.bounds) == 0 {
			i = nativeExemplarSlot(v)
		}
	} else {
		if v < 0 && !s.is(flagHasNegative) {
			s.set(flagHasNegative, true)
		}
		i = bucket(f.bounds, v)
		c[i].Add(1)
		addFloat(&c[len(f.bounds)+1], v)
		s.touch()
	}
	s.exemplar(i, math.Float64bits(v), tc)
}

// ObserveDuration records d in seconds, using the same conversion as
// DurationBuckets so an observation equal to a duration bound lands in
// its bucket.
func (h *Histogram) ObserveDuration(d time.Duration) {
	h.Observe(float64(d) / 1e9)
}

// ObserveDurationWithExemplar records d in seconds with the trace span tc,
// using the same conversion as DurationBuckets.
func (h *Histogram) ObserveDurationWithExemplar(d time.Duration, tc TraceContext) {
	h.ObserveWithExemplar(float64(d)/1e9, tc)
}

// ObserveSince records the seconds elapsed since start. It suits a deferred
// call: defer h.ObserveSince(time.Now()).
func (h *Histogram) ObserveSince(start time.Time) {
	h.ObserveDuration(time.Since(start))
}

// ObserveSinceWithExemplar records the seconds elapsed since start with
// the trace span tc.
func (h *Histogram) ObserveSinceWithExemplar(start time.Time, tc TraceContext) {
	h.ObserveDurationWithExemplar(time.Since(start), tc)
}

// Count returns the number of observations.
func (h *Histogram) Count() uint64 {
	s := &h.s
	if s.is(flagDiscard) {
		return 0
	}
	var n uint64
	for i := range len(s.fam.bounds) + 1 {
		n += s.bucketCount(i)
	}
	return n
}

// Sum returns the sum of observations.
func (h *Histogram) Sum() float64 {
	s := &h.s
	if s.is(flagDiscard) {
		return 0
	}
	return s.histSum()
}

// load replaces the bucket counts (not cumulative, +Inf last) and the sum
// of an unstriped histogram, for collectors that mirror a distribution
// kept elsewhere.
func (h *Histogram) load(counts []uint64, sum float64) {
	s := &h.s
	if s.fam.nstripes != 1 {
		panic("notch: LoadHistogram requires an unstriped histogram")
	}
	for i, n := range counts[:len(s.fam.bounds)+1] {
		s.cells[i].Store(n)
	}
	if sum < 0 && !s.is(flagHasNegative) {
		s.set(flagHasNegative, true)
	}
	s.cells[len(s.fam.bounds)+1].Store(math.Float64bits(sum))
}

// bucket returns the index of the first bound v is at most, or
// len(bounds) for the +Inf bucket (including NaN): the number of bounds
// below v, counted without branches.
func bucket(bounds []float64, v float64) int {
	if math.IsNaN(v) {
		return len(bounds)
	}
	i, n := 0, len(bounds)
	for n > 16 {
		half := n / 2
		if bounds[i+half-1] < v {
			i += half
			n -= half
		} else {
			n = half
		}
	}
	below := 0
	for _, b := range bounds[i : i+n] {
		if b < v {
			below++
		}
	}
	return i + below
}

// DefaultBuckets returns bucket bounds in seconds from 5ms to 10s, the
// defaults of the Prometheus client libraries, suited to request latency.
// The slice is new on every call.
func DefaultBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
}

// LinearBuckets returns count bounds, the first start and each next one
// width larger. The bounds after the first are computed from their index
// and rounded to 15 significant digits, so LinearBuckets(0.1, 0.1, 10) ends
// at 1, not at 0.9999999999999999. It panics if count < 1, width <= 0, or
// start or width isn't finite.
func LinearBuckets(start, width float64, count int) []float64 {
	if count < 1 || !(width > 0) || math.IsNaN(start) || math.IsInf(start, 0) || math.IsInf(width, 0) {
		panic("notch: LinearBuckets needs count >= 1, finite start and finite width > 0")
	}
	bounds := make([]float64, count)
	bounds[0] = start
	for i := 1; i < count; i++ {
		bounds[i] = start + float64(i)*width
	}
	roundBounds(bounds, count)
	return bounds
}

// ExponentialBuckets returns count bounds, the first start and each next
// one factor times larger. The bounds after the first are computed from
// their index and rounded to 15 significant digits, like LinearBuckets. It
// panics if count < 1, start <= 0, factor <= 1, or start or factor isn't
// finite.
func ExponentialBuckets(start, factor float64, count int) []float64 {
	if count < 1 || !(start > 0) || !(factor > 1) || math.IsInf(start, 0) || math.IsInf(factor, 0) {
		panic("notch: ExponentialBuckets needs count >= 1, finite start > 0 and finite factor > 1")
	}
	bounds := make([]float64, count)
	bounds[0] = start
	logStart, logFactor := math.Log(start), math.Log(factor)
	for i := 1; i < count; i++ {
		p := math.Pow(factor, float64(i))
		if math.IsInf(p, 1) {
			bounds[i] = math.Exp(logStart + float64(i)*logFactor)
		} else {
			bounds[i] = start * p
		}
	}
	roundBounds(bounds, count)
	return bounds
}

// ExponentialBucketsRange returns count bounds growing by a constant
// factor from lo to hi. The bounds between lo and hi are rounded to 15
// significant digits, like LinearBuckets. It panics if count < 2, lo <= 0,
// hi <= lo, or lo or hi isn't finite.
func ExponentialBucketsRange(lo, hi float64, count int) []float64 {
	if count < 2 || !(lo > 0) || !(hi > lo) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
		panic("notch: ExponentialBucketsRange needs count >= 2, finite lo > 0 and finite hi > lo")
	}
	bounds := make([]float64, count)
	bounds[0] = lo
	if ratio := hi / lo; math.IsInf(ratio, 0) {
		logLo, logHi := math.Log(lo), math.Log(hi)
		for i := 1; i < count-1; i++ {
			t := float64(i) / float64(count-1)
			bounds[i] = math.Exp((1-t)*logLo + t*logHi)
		}
	} else {
		for i := 1; i < count-1; i++ {
			bounds[i] = lo * math.Pow(ratio, float64(i)/float64(count-1))
		}
	}
	bounds[count-1] = hi
	roundBounds(bounds, count-1)
	return bounds
}

// roundBounds rounds bounds[1:end], computed bounds, to 15 significant
// digits, which removes the error of the computation from bounds such as
// 0.3. A bound keeps its computed value if rounding would take it to or
// past one of its neighbors.
func roundBounds(bounds []float64, end int) {
	var buf [32]byte
	for i := 1; i < end; i++ {
		next := math.Inf(1)
		if i+1 < len(bounds) {
			next = bounds[i+1]
		}
		r, err := strconv.ParseFloat(string(strconv.AppendFloat(buf[:0], bounds[i], 'g', 15, 64)), 64)
		if err == nil && r > bounds[i-1] && r < next {
			bounds[i] = r
		}
	}
}

// DurationBuckets returns bounds in seconds for durations, each the float64
// nearest to it, so 1118ms gives 1.118, not 1.1179999999999999.
func DurationBuckets(ds ...time.Duration) []float64 {
	bounds := make([]float64, len(ds))
	for i, d := range ds {
		// One correctly rounded division, which Duration.Seconds isn't.
		bounds[i] = float64(d) / 1e9
	}
	return bounds
}
