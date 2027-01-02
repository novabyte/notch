// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// Field numbers of the OTLP messages, from opentelemetry-proto v1.
const (
	// ExportMetricsServiceRequest
	requestResourceMetrics = 1

	// ResourceMetrics
	resourceMetricsResource     = 1
	resourceMetricsScopeMetrics = 2

	// Resource
	resourceAttributes = 1

	// ScopeMetrics
	scopeMetricsScope   = 1
	scopeMetricsMetrics = 2

	// InstrumentationScope
	scopeName    = 1
	scopeVersion = 2

	// Metric
	metricName        = 1
	metricDescription = 2
	metricUnit        = 3
	metricGauge       = 5
	metricSum         = 7
	metricHistogram   = 9
	metricExponential = 10

	// Gauge, Sum and Histogram
	dataPoints             = 1
	aggregationTemporality = 2
	sumIsMonotonic         = 3

	// NumberDataPoint
	numberStart      = 2
	numberTime       = 3
	numberAsDouble   = 4
	numberAsInt      = 6
	numberAttributes = 7

	// HistogramDataPoint
	histogramStart          = 2
	histogramTime           = 3
	histogramCount          = 4
	histogramSum            = 5
	histogramBucketCounts   = 6
	histogramExplicitBounds = 7
	histogramAttributes     = 9

	// ExponentialHistogramDataPoint
	expAttributes    = 1
	expStart         = 2
	expTime          = 3
	expCount         = 4
	expSum           = 5
	expScale         = 6
	expZeroCount     = 7
	expPositive      = 8
	expNegative      = 9
	expZeroThreshold = 14

	// ExponentialHistogramDataPoint.Buckets
	bucketsOffset = 1
	bucketsCounts = 2

	// KeyValue
	keyValueKey   = 1
	keyValueValue = 2

	// AnyValue
	anyValueString = 1
)

// temporalityCumulative is AGGREGATION_TEMPORALITY_CUMULATIVE.
const temporalityCumulative = 2

// encoder appends a registry's metrics as an ExportMetricsServiceRequest.
// It's the link.Visitor that link.Collect calls for each family and series.
type encoder struct {
	// resource and scope are the encoded resource and scope fields.
	resource []byte
	scope    []byte
	// epoch is when the registry was created, in Unix nanoseconds (see
	// link.Clock). A series' start time is epoch plus its
	// link.Series.Created, the wall clock time scrapes write for it.
	epoch uint64

	b        []byte
	reg      any
	now      uint64
	lazyTime bool
	// Only exports have a size limit and a cancelable scrape. Cache the
	// method value passed to CollectUntil so each scrape needn't allocate.
	limit    int
	padding  int
	tooLarge bool
	ctx      context.Context
	stop     func() bool
	// metric and data are the offsets of the content of the open Metric
	// and of its Gauge, Sum or Histogram, if metric isn't 0.
	metric, data int
	points       int
	// bounds is the explicit_bounds field of the open Metric's points.
	bounds    []byte
	maxBounds int
	// Per-export high-water marks of e.series scratch slices, captured before
	// fitExponential downscales native buckets.
	maxCounts    int
	maxPositive  int
	maxNegative  int
	maxExemplars int

	// states caches the encoded attributes of labeled series.
	states states

	family link.Family
	series link.Series
	// startMask is 0 while the open Metric is a family's whose series have
	// no known start time, a counter func's or one with link.Family.NoStart,
	// and all ones otherwise.
	startMask uint64
}

func newEncoder(resource map[string]string, scope, version string, epoch time.Time) *encoder {
	e := &encoder{epoch: uint64(epoch.UnixNano()), states: newStates()}
	e.stop = e.stopped
	var at int
	e.resource, at = wire.OpenMessage(nil, resourceMetricsResource)
	for _, k := range slices.Sorted(maps.Keys(resource)) {
		e.resource = appendKeyValue(e.resource, resourceAttributes, strings.ToValidUTF8(k, "\uFFFD"), strings.ToValidUTF8(resource[k], "\uFFFD"))
	}
	e.resource = wire.CloseMessage(e.resource, at)
	e.scope, at = wire.OpenMessage(nil, scopeMetricsScope)
	e.scope = wire.AppendString(e.scope, scopeName, scope)
	if version != "" {
		e.scope = wire.AppendString(e.scope, scopeVersion, version)
	}
	e.scope = wire.CloseMessage(e.scope, at)
	return e
}

// begin starts an encoding of reg into b at now. If now is zero, the wall
// clock timestamp and registry epoch are captured lazily on the first
// family callback, after any OnCollect hooks and scrape wait have finished.
func (e *encoder) begin(b []byte, reg any, now time.Time) {
	e.b, e.reg, e.metric, e.points = b, reg, 0, 0
	if now.IsZero() {
		e.now, e.lazyTime = 0, true
	} else {
		e.now, e.lazyTime = uint64(now.UnixNano()), false
	}
	e.tooLarge, e.padding, e.maxBounds = false, 0, 0
	e.maxCounts, e.maxPositive, e.maxNegative, e.maxExemplars = 0, 0, 0, 0
	e.bounds = e.bounds[:0]
	e.states.begin()
}

// full checks a lower bound before copying a potentially large field.
// Four open protobuf messages (resource, scope, metric and data) can
// each shrink by three bytes on close. Check the exact size at the end.
func (e *encoder) full(extra int) bool {
	if e.limit > 0 && len(e.b)-e.padding > e.limit-extra {
		e.tooLarge = true
	}
	return e.tooLarge
}

func (e *encoder) stopped() bool {
	return e.ctx.Err() != nil || e.tooLarge || (e.metric != 0 && e.full(0))
}

// collect honors ctx cancellation and size limits during Export and
// AppendRequest. An oversized header matters only if a family has series,
// so don't skip the hooks or reject an empty registry.
func (e *encoder) collect(ctx context.Context, reg any, v link.Visitor) {
	e.ctx = ctx
	link.CollectUntil(ctx, reg, v, &e.family, &e.series, e.stop)
}

// end releases the scrape's references, even if a callback panicked.
func (e *encoder) end(completed bool) {
	e.states.end(completed)
	if cap(e.bounds) > largeScratchBytes && e.maxBounds <= cap(e.bounds)/8 {
		e.bounds = nil
	}
	if cap(e.series.Counts) > largeStateOrder && e.maxCounts <= cap(e.series.Counts)/8 {
		e.series.Counts = nil
	}
	if cap(e.series.Positive) > largeStateOrder && e.maxPositive <= cap(e.series.Positive)/8 {
		e.series.Positive = nil
	}
	if cap(e.series.Negative) > largeStateOrder && e.maxNegative <= cap(e.series.Negative)/8 {
		e.series.Negative = nil
	}
	if cap(e.series.Exemplars) > largeStateOrder && e.maxExemplars <= cap(e.series.Exemplars)/8 {
		e.series.Exemplars = nil
	}
	e.ctx, e.reg, e.b, e.series.LabelValues = nil, nil, nil, nil
}

// startFamily starts the series of the family f.
func (e *encoder) startFamily(f *link.Family) {
	e.states.family(f.Name)
	e.startMask = ^uint64(0)
	if f.NoStart || f.Func {
		e.startMask = 0
	}
}

// startPoint starts the data point of s, a series of the open Metric: it
// fits the buckets of a native histogram, finds the cached attributes if
// s has labels, and returns the state, start time and time of the point.
// The start time is 0, unknown, for a counter func or a family with
// link.Family.NoStart.
func (e *encoder) startPoint(s *link.Series) (st *seriesState, start, at uint64) {
	e.points++
	e.maxCounts = max(e.maxCounts, len(s.Counts))
	e.maxPositive = max(e.maxPositive, len(s.Positive))
	e.maxNegative = max(e.maxNegative, len(s.Negative))
	e.maxExemplars = max(e.maxExemplars, len(s.Exemplars))
	f := &e.family
	if f.Kind == link.Histogram && f.Native {
		fitExponential(s)
	}
	if len(s.LabelValues) > 0 {
		if st = e.states.next(s); st == nil {
			st = e.states.find(f, s, attributesField(f))
		}
	}
	start = (e.epoch + uint64(s.Created)) & e.startMask
	start, at = e.times(start)
	return st, start, at
}

// gauge reports whether the open Metric is a gauge's, whose points have no
// start time.
func (e *encoder) gauge() bool {
	return e.family.Kind == link.Gauge || e.family.Kind == link.IntGauge
}

// number returns the value of s, a series of the open Metric of a counter
// or a gauge: an integer i if isInt is set, and otherwise a double d. A
// counter's is an integer unless it's above 2^63.
func (e *encoder) number(s *link.Series) (i int64, d float64, isInt bool) {
	switch {
	case e.family.Kind == link.IntGauge:
		return s.Int, 0, true
	case e.family.Kind == link.Counter && s.Uint <= math.MaxInt64:
		return int64(s.Uint), 0, true
	case e.family.Kind == link.Counter:
		return 0, float64(s.Uint), false
	}
	return 0, s.Float, false
}

// encode appends the metrics of reg to b, and returns the extended buffer
// and the number of data points.
func (e *encoder) encode(ctx context.Context, b []byte, reg any, now time.Time) ([]byte, int) {
	e.begin(b, reg, now)
	completed := false
	defer func() { e.end(completed) }()
	e.padding = 4 * 3 // see full
	if e.limit > 0 && len(e.resource) > e.limit {
		// Avoid copying the header. Family will reject it on the first
		// non-empty family, before reading its series.
		e.collect(ctx, reg, e)
		return b, 0
	}
	var rm, sm int
	e.b, rm = wire.OpenLong(e.b, requestResourceMetrics)
	e.b = append(e.b, e.resource...)
	e.b, sm = wire.OpenLong(e.b, resourceMetricsScopeMetrics)
	e.b = append(e.b, e.scope...)
	e.collect(ctx, reg, e)
	if e.tooLarge || ctx.Err() != nil {
		return b, 0
	}
	completed = true
	e.closeMetric()
	e.b = wire.CloseLong(e.b, sm)
	e.b = wire.CloseLong(e.b, rm)
	return e.b, e.points
}

// Family starts the Metric of f. See link.Visitor.
func (e *encoder) Family(f *link.Family) {
	if e.lazyTime {
		epoch, _ := link.Clock(e.reg)
		e.epoch = uint64(epoch.UnixNano())
		e.now = uint64(time.Now().UnixNano())
		e.lazyTime = false
	}
	e.closeMetric()
	if e.limit > 0 && (len(e.resource) > e.limit || e.full(len(f.Name)+len(f.Help))) {
		e.tooLarge = true
		return
	}
	e.startFamily(f)
	e.b, e.metric = wire.OpenLong(e.b, scopeMetricsMetrics)
	e.b = wire.AppendString(e.b, metricName, f.Name)
	if f.Help != "" {
		e.b = wire.AppendString(e.b, metricDescription, f.Help)
	}
	if f.Unit != "" {
		if e.limit > 0 && ucumUnit(f.Unit) == "" && e.full(len(f.Unit)) {
			return
		}
		e.b = appendUnit(e.b, metricUnit, f.Unit)
	}
	switch f.Kind {
	case link.Counter, link.FloatCounter:
		e.b, e.data = wire.OpenLong(e.b, metricSum)
		e.b = wire.AppendVarint(e.b, aggregationTemporality, temporalityCumulative)
		e.b = wire.AppendVarint(e.b, sumIsMonotonic, 1)
	case link.Gauge, link.IntGauge:
		e.b, e.data = wire.OpenLong(e.b, metricGauge)
	case link.Histogram:
		data := metricHistogram
		if f.Native {
			data = metricExponential
		}
		e.bounds = e.bounds[:0]
		if !f.Native && len(f.Bounds) > 0 {
			if e.full(16 * len(f.Bounds)) {
				return
			}
			e.bounds = wire.AppendTag(e.bounds, histogramExplicitBounds, wire.Bytes)
			e.bounds = binary.AppendUvarint(e.bounds, uint64(8*len(f.Bounds)))
			for _, v := range f.Bounds {
				e.bounds = binary.LittleEndian.AppendUint64(e.bounds, math.Float64bits(v))
			}
			e.maxBounds = max(e.maxBounds, len(e.bounds))
		}
		e.b, e.data = wire.OpenLong(e.b, data)
		e.b = wire.AppendVarint(e.b, aggregationTemporality, temporalityCumulative)
	}
}

func (e *encoder) closeMetric() {
	if e.metric == 0 {
		return
	}
	e.b = wire.CloseLong(e.b, e.data)
	e.b = wire.CloseLong(e.b, e.metric)
	e.metric = 0
}

// attributesField returns the number of the attributes field of the
// points of the family f.
func attributesField(f *link.Family) int {
	switch {
	case f.Kind != link.Histogram:
		return numberAttributes
	case f.Native:
		return expAttributes
	}
	return histogramAttributes
}

// times returns the start time and the time of a point of the open Metric
// that starts at start. Start times are on the registry's clock and now on
// the wall clock, which may be behind it, and a series created during the
// encoding starts after now. Receivers take a cumulative start that moves
// for a reset, so such a point's time is raised to its start instead.
func (e *encoder) times(start uint64) (uint64, uint64) {
	if e.gauge() {
		return start, e.now
	}
	return start, max(start, e.now)
}

// attributesTooLarge checks labels before startPoint can copy them into
// a state key. Even with one-byte lengths each KeyValue has four tags and
// four lengths.
func (e *encoder) attributesTooLarge(s *link.Series) bool {
	n := 0
	for i, v := range s.LabelValues {
		if v != "" {
			n += 8 + len(e.family.LabelNames[i]) + len(v)
			if e.full(n) {
				return true
			}
		}
	}
	return false
}

// Series appends the data point of s to the open Metric. See
// link.Visitor.
func (e *encoder) Series(s *link.Series) {
	if e.limit > 0 && e.attributesTooLarge(s) {
		return
	}
	st, start, at := e.startPoint(s)
	var attrs string
	if st != nil {
		attrs = st.key[4:]
	}
	if e.family.Kind == link.Histogram {
		e.appendHistogram(e.family.Native, s, start, at, attrs)
		return
	}
	var fixed [27]byte
	n := 0
	if !e.gauge() {
		n = wire.PutFixed64(fixed[:], numberStart, start)
	}
	n += wire.PutFixed64(fixed[n:], numberTime, at)
	if i, d, isInt := e.number(s); isInt {
		n += wire.PutFixed64(fixed[n:], numberAsInt, uint64(i))
	} else {
		n += wire.PutFixed64(fixed[n:], numberAsDouble, math.Float64bits(d))
	}
	if size := len(attrs) + n; size < 0x80 && len(s.Exemplars) == 0 {
		e.b = append(e.b, dataPoints<<3|wire.Bytes, byte(size))
		e.b = append(e.b, attrs...)
		e.b = append(e.b, fixed[:n]...)
		return
	}
	var p int
	e.b, p = wire.OpenMessage(e.b, dataPoints)
	e.b = append(e.b, attrs...)
	e.b = append(e.b, fixed[:n]...)
	if len(s.Exemplars) > 0 {
		e.appendExemplars(numberExemplars, s, start, at)
	}
	e.b = wire.CloseMessage(e.b, p)
}

// appendHistogram appends the data point of s, a series of the open
// Metric of a histogram, with its start time, its time and its encoded
// attributes. It's an exponential histogram's if native is set.
func (e *encoder) appendHistogram(native bool, s *link.Series, start, at uint64, attrs string) {
	var p int
	e.b, p = wire.OpenMessage2(e.b, dataPoints)
	e.b = append(e.b, attrs...)
	emitSum := s.Count > 0 && !s.HasNegative && !math.IsNaN(s.Sum) && !math.IsInf(s.Sum, 0)
	if native {
		e.b = wire.AppendFixed64(e.b, expStart, start)
		e.b = wire.AppendFixed64(e.b, expTime, at)
		e.b = wire.AppendFixed64(e.b, expCount, s.Count)
		if emitSum {
			e.b = wire.AppendDouble(e.b, expSum, s.Sum)
		}
		e.b = wire.AppendSint(e.b, expScale, int64(s.Schema))
		e.b = wire.AppendFixed64(e.b, expZeroCount, s.ZeroCount)
		if e.limit > 0 && e.full(int(span(s.Positive)+span(s.Negative))) {
			return
		}
		e.b = appendExponentialBuckets(e.b, expPositive, s.Positive)
		e.b = appendExponentialBuckets(e.b, expNegative, s.Negative)
		e.b = wire.AppendDouble(e.b, expZeroThreshold, s.ZeroThreshold)
		if len(s.Exemplars) > 0 {
			e.appendExemplars(expExemplars, s, start, at)
		}
		e.b = wire.CloseMessage2(e.b, p)
		return
	}
	e.b = wire.AppendFixed64(e.b, histogramStart, start)
	e.b = wire.AppendFixed64(e.b, histogramTime, at)
	e.b = wire.AppendFixed64(e.b, histogramCount, s.Count)
	if emitSum {
		e.b = wire.AppendDouble(e.b, histogramSum, s.Sum)
	}
	if e.full(8*len(s.Counts) + len(e.bounds)) {
		return
	}
	e.b = wire.AppendTag(e.b, histogramBucketCounts, wire.Bytes)
	e.b = binary.AppendUvarint(e.b, uint64(8*len(s.Counts)))
	n := len(e.b)
	e.b = slices.Grow(e.b, 8*len(s.Counts))[:n+8*len(s.Counts)]
	for i, c := range s.Counts {
		binary.LittleEndian.PutUint64(e.b[n+8*i:], c)
	}
	e.b = append(e.b, e.bounds...)
	if len(s.Exemplars) > 0 {
		e.appendExemplars(histogramExemplars, s, start, at)
	}
	e.b = wire.CloseMessage2(e.b, p)
}

// appendKeyValue appends a KeyValue with a string value as the field num.
func appendKeyValue(b []byte, num int, key, value string) []byte {
	b, kv := wire.OpenMessage(b, num)
	b = wire.AppendString(b, keyValueKey, key)
	b, av := wire.OpenMessage(b, keyValueValue)
	b = wire.AppendString(b, anyValueString, value)
	b = wire.CloseMessage(b, av)
	return wire.CloseMessage(b, kv)
}

// appendUnit appends unit, a unit of OpenMetrics such as seconds, as the
// field num. A unit Prometheus' OTLP translation maps from UCUM is written
// as that UCUM unit, such as s for seconds, and any other one as a UCUM
// annotation, such as {requests}, which the translation leaves out of
// names. So Prometheus keeps the name, which already ends with the unit.
func appendUnit(b []byte, num int, unit string) []byte {
	if u := ucumUnit(unit); u != "" {
		return wire.AppendString(b, num, u)
	}
	b = wire.AppendTag(b, num, wire.Bytes)
	b = binary.AppendUvarint(b, uint64(len(unit)+2))
	b = append(b, '{')
	b = append(b, unit...)
	return append(b, '}')
}

// ucumUnit returns the UCUM unit Prometheus' OTLP translation maps to
// unit, or "" if there's none. Each maps back to unit in the current
// translation and in its older versions.
func ucumUnit(unit string) string {
	switch unit {
	case "seconds":
		return "s"
	case "milliseconds":
		return "ms"
	case "microseconds":
		return "us"
	case "nanoseconds":
		return "ns"
	case "minutes":
		return "min"
	case "hours":
		return "h"
	case "days":
		return "d"
	case "bytes":
		return "By"
	case "kibibytes":
		return "KiBy"
	case "mebibytes":
		return "MiBy"
	case "gibibytes":
		return "GiBy"
	case "megabytes":
		return "MBy"
	case "gigabytes":
		return "GBy"
	case "terabytes":
		return "TBy"
	case "meters":
		return "m"
	case "grams":
		return "g"
	case "volts":
		return "V"
	case "amperes":
		return "A"
	case "joules":
		return "J"
	case "watts":
		return "W"
	case "hertz":
		return "Hz"
	case "celsius":
		return "Cel"
	case "percent":
		return "%"
	case "ratio":
		return "1"
	}
	return ""
}
