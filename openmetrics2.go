// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"cmp"
	"math"
	"slices"
	"strconv"

	"github.com/novabyte/notch/internal/link"
)

// appendStart appends the start time of a series of f, created, as
// OpenMetrics 2.0 writes it after a sample's value: st@ and the time, as
// appendCreated writes it.
func (f *family) appendStart(b []byte, created int64) []byte {
	b = append(b, " st@"...)
	return f.reg.appendCreated(b, created)
}

// appendOpenMetrics2Histogram appends the composite value of s, a series
// of the histogram family f, its start time, unless f has noStart, and its
// exemplars. Its values and start time, which a reset changes (see
// WithNativeReset), are read together into the registry's link.Series, so
// native buckets are read once. With native buckets, its count is what
// they counted, which is also its +Inf bucket, so the two agree, and its
// native buckets add up to it but for NaN, which sets the sum to NaN
// before it's counted. The classic buckets are read before the native
// counts and counted after them (see observeNative), so they never count
// more. A histogram with classic buckets writes the exemplars of its
// buckets in their order, and one with native buckets only all of its
// own, sorted by value.
func (f *family) appendOpenMetrics2Histogram(b []byte, s *series) []byte {
	ls := &f.reg.series
	f.fillSeries(ls, s)
	count := ls.Count
	b = append(b, "{count:"...)
	b = strconv.AppendUint(b, count, 10)
	b = append(b, ",sum:"...)
	b = appendOpenMetricsFloat(b, ls.Sum)
	if f.hasNative {
		b = append(b, ",schema:"...)
		b = strconv.AppendInt(b, int64(ls.Schema), 10)
		b = append(b, ",zero_threshold:"...)
		b = appendOpenMetricsFloat(b, ls.ZeroThreshold)
		b = append(b, ",zero_count:"...)
		b = strconv.AppendUint(b, ls.ZeroCount, 10)
		b = appendOpenMetrics2Buckets(b, ",negative_spans:[", "],negative_buckets:[", ls.Negative)
		b = appendOpenMetrics2Buckets(b, ",positive_spans:[", "],positive_buckets:[", ls.Positive)
	}
	nativeOnly := f.hasNative && len(f.bounds) == 0
	if !nativeOnly {
		b = append(b, ",bucket:["...)
		for i, n := range cumulative(ls.Counts[:len(f.bounds)]) {
			b = append(b, f.omBounds[i]...)
			b = append(b, ':')
			b = strconv.AppendUint(b, n, 10)
			b = append(b, ',')
		}
		b = append(b, "+Inf:"...)
		b = strconv.AppendUint(b, count, 10)
		b = append(b, ']')
	}
	b = append(b, '}')
	if !f.noStart {
		b = f.appendStart(b, int64(ls.Created))
	}
	if nativeOnly {
		slices.SortFunc(ls.Exemplars, func(x, y link.Exemplar) int { return cmp.Compare(x.Value, y.Value) })
	}
	for i := range ls.Exemplars {
		x := &ls.Exemplars[i]
		e := exemplarValue{traceID: x.TraceID, spanID: x.SpanID, bits: math.Float64bits(x.Value), time: int64(x.Time)}
		b = f.appendOpenMetricsExemplarValue(b, &e)
	}
	return b
}

// appendOpenMetrics2Buckets appends the native buckets bs, if there are
// any, as their spans, after spansKey, and their counts, after countsKey,
// with the empty buckets the spans cover (see nativeSpans). Both keys end
// with the list's [.
func appendOpenMetrics2Buckets(b []byte, spansKey, countsKey string, bs []link.Bucket) []byte {
	if len(bs) == 0 {
		return b
	}
	b = append(b, spansKey...)
	for offset, length := range nativeSpans(bs) {
		if b[len(b)-1] != '[' {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, int64(offset), 10)
		b = append(b, ':')
		b = strconv.AppendUint(b, uint64(length), 10)
	}
	b = append(b, countsKey...)
	for n := range spanCounts(bs) {
		if b[len(b)-1] != '[' {
			b = append(b, ',')
		}
		b = strconv.AppendUint(b, n, 10)
	}
	return append(b, ']')
}
