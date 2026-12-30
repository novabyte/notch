// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// protoContentType is the media type of the Prometheus protobuf format:
// io.prometheus.client.MetricFamily messages, each after its length.
const protoContentType = "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited"

// Field numbers of client_model's metrics.proto. It's proto2, so repeated
// numbers aren't packed.
const (
	// MetricFamily
	pbFamilyName   = 1
	pbFamilyHelp   = 2
	pbFamilyType   = 3
	pbFamilyMetric = 4
	pbFamilyUnit   = 5

	// MetricType
	pbCounter   = 0
	pbGauge     = 1
	pbHistogram = 4

	// Metric
	pbMetricLabel     = 1
	pbMetricGauge     = 2
	pbMetricCounter   = 3
	pbMetricHistogram = 7

	// LabelPair
	pbLabelName  = 1
	pbLabelValue = 2

	// Gauge and Counter
	pbValue           = 1
	pbCounterExemplar = 2
	pbCounterCreated  = 3

	// Histogram
	pbHistCount         = 1
	pbHistSum           = 2
	pbHistBucket        = 3
	pbHistSchema        = 5
	pbHistZeroThreshold = 6
	pbHistZeroCount     = 7
	pbHistNegativeSpan  = 9
	pbHistNegativeDelta = 10
	pbHistPositiveSpan  = 12
	pbHistPositiveDelta = 13
	pbHistCreated       = 15
	pbHistExemplars     = 16

	// Bucket
	pbBucketCount    = 1
	pbBucketUpper    = 2
	pbBucketExemplar = 3

	// Exemplar
	pbExemplarLabel     = 1
	pbExemplarValue     = 2
	pbExemplarTimestamp = 3

	// BucketSpan
	pbSpanOffset = 1
	pbSpanLength = 2

	// google.protobuf.Timestamp
	pbSeconds = 1
	pbNanos   = 2
)

// appendProtoContext runs the OnCollect functions, then appends every
// metric family with at least one series to b in the Prometheus protobuf
// format, and returns the extended buffer. It's AppendText in another
// format: families are sorted by name, series by labels, and with a buffer
// large enough it doesn't allocate, with the same exceptions. It reports
// whether it scraped: if ctx is done before the scrape starts, it returns
// b as it is and false. Histograms with native buckets have them, and
// counters and histograms their created timestamps, as in the Prometheus
// Go client, if they have a start time (see family.hasStart). Names that
// aren't classic, in a registry with UTF-8 names, are escaped with the
// scheme esc, or written as they are with escapeNone. Protobuf holds any
// name, but as in the Prometheus Go client, scrapers that don't ask for
// UTF-8 names get them escaped.
func (r *Registry) appendProtoContext(ctx context.Context, b []byte, lb *lazyBuffer, esc escaping) ([]byte, bool) {
	start := -1
	ls := &r.series
	ok := r.scrapeContext(ctx, func(f *family, list []*series) {
		if start < 0 {
			b = r.grow(lb.take(b), formatProto)
			start = len(b)
		}
		familyName, labelNames := f.name, f.labelNames
		if esc != escapeNone {
			n := f.names(esc)
			familyName = n.name
			if n.labelNames != nil {
				labelNames = n.labelNames
			}
		}
		// The message's length goes before it. Families, and the Metric
		// and Histogram messages of histograms, are usually 128 bytes or
		// more, so their lengths take 4 bytes, as in wire.OpenLong, and
		// they don't move.
		b = append(b, 0, 0, 0, 0)
		msg := len(b)
		b = wire.AppendString(b, pbFamilyName, familyName)
		b = wire.AppendString(b, pbFamilyHelp, f.validHelp)
		b = wire.AppendVarint(b, pbFamilyType, f.kind.protoType())
		long := f.kind == kindHistogram
		for _, s := range list {
			var m int
			if long {
				b, m = wire.OpenLong(b, pbFamilyMetric)
			} else {
				b, m = wire.OpenMessage(b, pbFamilyMetric)
			}
			for i, name := range labelNames {
				var p int
				b, p = wire.OpenMessage(b, pbMetricLabel)
				b = wire.AppendString(b, pbLabelName, name)
				b = wire.AppendString(b, pbLabelValue, s.values[i])
				b = wire.CloseMessage(b, p)
			}
			f.fillSeries(ls, s)
			b = f.appendProtoValue(b, s, ls)
			if long {
				b = wire.CloseLong(b, m)
			} else {
				b = wire.CloseMessage(b, m)
			}
		}
		if f.unit != "" {
			b = wire.AppendString(b, pbFamilyUnit, f.unit)
		}
		b = wire.CloseLong(b, msg)
		// ls is the registry's, so it's only touched under the scrape's
		// lock, and it keeps no series of this scrape alive.
		ls.LabelValues = nil
	})
	if ok {
		var size int64
		if start >= 0 {
			size = int64(len(b) - start)
		}
		r.sizes[formatProto].Store(size)
		if !pastPool(size) {
			r.releaseBig()
		}
	}
	return b, ok
}

func (k kind) protoType() uint64 {
	switch {
	case k.isCounter():
		return pbCounter
	case k == kindHistogram:
		return pbHistogram
	}
	return pbGauge
}

// appendProtoValue appends the Counter, Gauge or Histogram of s, whose
// values ls holds.
func (f *family) appendProtoValue(b []byte, s *series, ls *link.Series) []byte {
	var p int
	switch f.kind {
	case kindCounter, kindFloatCounter, kindCounterFunc:
		b, p = wire.OpenMessage(b, pbMetricCounter)
		v := ls.Float
		if f.kind == kindCounter {
			v = float64(ls.Uint)
		}
		b = wire.AppendDouble(b, pbValue, v)
		if len(ls.Exemplars) > 0 {
			b = f.appendProtoExemplar(b, pbCounterExemplar, &ls.Exemplars[0])
		}
		// See family.hasStart.
		if f.kind != kindCounterFunc && !f.noStart {
			b = f.reg.appendProtoTimestamp(b, pbCounterCreated, s.created)
		}
	case kindGauge, kindGaugeFunc, kindIntGauge:
		b, p = wire.OpenMessage(b, pbMetricGauge)
		v := ls.Float
		if f.kind == kindIntGauge {
			v = float64(ls.Int)
		}
		b = wire.AppendDouble(b, pbValue, v)
	case kindHistogram:
		b, p = wire.OpenLong(b, pbMetricHistogram)
		b = f.appendProtoHistogram(b, ls)
		return wire.CloseLong(b, p)
	}
	return wire.CloseMessage(b, p)
}

// appendProtoHistogram appends the fields of a Histogram. A histogram with
// native buckets counts the observations they counted (see readNative),
// which include those its classic buckets counted, so its cumulative
// classic counts never exceed the count, the implicit +Inf bucket. Its
// exemplars go in its classic buckets, a +Inf bucket written for its own
// or, with native buckets only, for the latest (see appendProtoInfBucket),
// and, with native buckets, in its exemplars too. Its created timestamp,
// unless f has noStart, is the one read with its counts, which a reset
// changes.
func (f *family) appendProtoHistogram(b []byte, ls *link.Series) []byte {
	b = wire.AppendVarint(b, pbHistCount, ls.Count)
	b = wire.AppendDouble(b, pbHistSum, ls.Sum)
	x := 0
	for i, n := range cumulative(ls.Counts[:len(f.bounds)]) {
		var p int
		b, p = wire.OpenMessage(b, pbHistBucket)
		b = wire.AppendVarint(b, pbBucketCount, n)
		b = wire.AppendDouble(b, pbBucketUpper, f.bounds[i])
		if x < len(ls.Exemplars) && ls.Exemplars[x].Bucket == i {
			b = f.appendProtoExemplar(b, pbBucketExemplar, &ls.Exemplars[x])
			x++
		}
		b = wire.CloseMessage(b, p)
	}
	if x < len(ls.Exemplars) {
		b = f.appendProtoInfBucket(b, ls.Exemplars[x:], ls.Count)
	}
	if f.hasNative {
		b = wire.AppendSint(b, pbHistSchema, int64(ls.Schema))
		b = wire.AppendDouble(b, pbHistZeroThreshold, ls.ZeroThreshold)
		b = wire.AppendVarint(b, pbHistZeroCount, ls.ZeroCount)
		b = appendSpans(b, pbHistNegativeSpan, pbHistNegativeDelta, ls.Negative)
		b = appendSpans(b, pbHistPositiveSpan, pbHistPositiveDelta, ls.Positive)
	}
	if !f.noStart {
		b = f.reg.appendProtoTimestamp(b, pbHistCreated, int64(ls.Created))
	}
	if f.hasNative {
		b = f.appendProtoNativeExemplars(b, ls)
	}
	return b
}

// appendSpans appends the native buckets bs as BucketSpans, the field
// spanNum, then the delta of each bucket's count from the previous one,
// the field deltaNum, with the empty buckets the spans cover (see
// nativeSpans).
func appendSpans(b []byte, spanNum, deltaNum int, bs []link.Bucket) []byte {
	for offset, length := range nativeSpans(bs) {
		b = appendSpan(b, spanNum, offset, length)
	}
	var prev int64
	for n := range spanCounts(bs) {
		b = wire.AppendSint(b, deltaNum, int64(n)-prev)
		prev = int64(n)
	}
	return b
}

func appendSpan(b []byte, num int, offset int32, length uint32) []byte {
	b, p := wire.OpenMessage(b, num)
	b = wire.AppendSint(b, pbSpanOffset, int64(offset))
	b = wire.AppendVarint(b, pbSpanLength, uint64(length))
	return wire.CloseMessage(b, p)
}

// appendProtoTimestamp appends created, a time of the registry's clock, as
// a google.protobuf.Timestamp, the field num.
func (r *Registry) appendProtoTimestamp(b []byte, num int, created int64) []byte {
	t := r.startUnixNano + created
	sec, ns := t/1e9, t%1e9
	if ns < 0 {
		sec, ns = sec-1, ns+1e9
	}
	b, p := wire.OpenMessage(b, num)
	if sec != 0 {
		b = wire.AppendVarint(b, pbSeconds, uint64(sec))
	}
	if ns != 0 {
		b = wire.AppendVarint(b, pbNanos, uint64(ns))
	}
	return wire.CloseMessage(b, p)
}
