// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/novabyte/notch/internal/wire"
)

// The decoded form of the Prometheus protobuf format. Decoding is strict:
// a field the encoder shouldn't write, a field out of order, a value that
// doesn't add up or a missing field fails the test.
type (
	pbFamily struct {
		name, help, unit string
		typ              uint64
		metrics          []pbMetric
	}
	pbMetric struct {
		labels  []string
		kind    string // counter, gauge or histogram
		value   float64
		created string // seconds.nanoseconds, or "-" if there's none
		hist    pbHist
		// exemplar is a counter's, rendered by decodeProtoExemplar.
		exemplar string
	}
	pbHist struct {
		count   uint64
		sum     float64
		buckets []string // upper bound:cumulative count
		native  bool
		schema  int32
		zt      float64
		zero    uint64
		// Each span is offset:length, and counts are absolute.
		negSpans, posSpans   []string
		negCounts, posCounts []int64
		// bucketExemplars has the exemplar of each classic bucket, or "",
		// and exemplars the Histogram's, rendered by decodeProtoExemplar.
		bucketExemplars, exemplars []string
	}
)

type pbField struct {
	num, typ int
	v        uint64
	data     []byte
}

// pbFailure is the problem a decoding function found: it panics with it,
// and decodeProtoErr recovers it, so the decoding stops at the first one
// without calling t.Fatal, which goroutines other than the test's can't.
type pbFailure struct{ err error }

func pbFailf(format string, args ...any) {
	panic(pbFailure{fmt.Errorf(format, args...)})
}

// pbFields calls fn for each field of the message b, and fails if they
// don't come in the order of their numbers, as the Prometheus Go client
// writes them, or if a field that isn't repeated comes twice.
func pbFields(b []byte, repeated map[int]bool, fn func(f pbField)) {
	last := 0
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 || tag>>3 == 0 {
			pbFailf("malformed tag: %x", b)
		}
		b = b[n:]
		f := pbField{num: int(tag >> 3), typ: int(tag & 7)}
		switch f.typ {
		case wire.Varint:
			if f.v, n = binary.Uvarint(b); n <= 0 {
				pbFailf("malformed varint: %x", b)
			}
		case wire.Fixed64:
			if len(b) < 8 {
				pbFailf("short fixed64: %x", b)
			}
			f.v, n = binary.LittleEndian.Uint64(b), 8
		case wire.Bytes:
			size, m := binary.Uvarint(b)
			if m <= 0 || size > uint64(len(b)-m) {
				pbFailf("malformed length: %x", b)
			}
			n = m + int(size)
			f.data = b[m:n]
		default:
			pbFailf("field %d of wire type %d", f.num, f.typ)
		}
		b = b[n:]
		if f.num < last || (f.num == last && !repeated[f.num]) {
			pbFailf("field %d after field %d", f.num, last)
		}
		last = f.num
		fn(f)
	}
}

func pbWant(f pbField, typ int, msg string) {
	if f.typ != typ {
		pbFailf("%s: field %d of wire type %d, want %d", msg, f.num, f.typ, typ)
	}
}

func unzigzag(v uint64) int64 {
	return int64(v>>1) ^ -int64(v&1)
}

// decodeProto decodes delimited MetricFamily messages, and fails the test
// at the first problem.
func decodeProto(t *testing.T, b []byte) []pbFamily {
	t.Helper()
	fams, err := decodeProtoErr(b)
	if err != nil {
		t.Fatal(err)
	}
	return fams
}

// decodeProtoErr is decodeProto for goroutines other than the test's: it
// returns the first problem as an error.
func decodeProtoErr(b []byte) (fams []pbFamily, err error) {
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(pbFailure)
			if !ok {
				panic(r)
			}
			fams, err = nil, f.err
		}
	}()
	for len(b) > 0 {
		size, n := binary.Uvarint(b)
		if n <= 0 || size > uint64(len(b)-n) {
			pbFailf("malformed delimiter: %x", b)
		}
		fams = append(fams, decodeFamily(b[n:n+int(size)]))
		b = b[n+int(size):]
	}
	return fams, nil
}

func decodeFamily(b []byte) pbFamily {
	var f pbFamily
	seen := make(map[int]bool)
	pbFields(b, map[int]bool{pbFamilyMetric: true}, func(fd pbField) {
		seen[fd.num] = true
		switch fd.num {
		case pbFamilyName:
			pbWant(fd, wire.Bytes, "MetricFamily")
			f.name = string(fd.data)
		case pbFamilyHelp:
			pbWant(fd, wire.Bytes, "MetricFamily")
			f.help = string(fd.data)
		case pbFamilyType:
			pbWant(fd, wire.Varint, "MetricFamily")
			f.typ = fd.v
		case pbFamilyMetric:
			pbWant(fd, wire.Bytes, "MetricFamily")
			f.metrics = append(f.metrics, decodeMetric(fd.data, f.typ))
		case pbFamilyUnit:
			pbWant(fd, wire.Bytes, "MetricFamily")
			f.unit = string(fd.data)
		default:
			pbFailf("MetricFamily: unexpected field %d", fd.num)
		}
	})
	if !seen[pbFamilyName] || !seen[pbFamilyHelp] || !seen[pbFamilyType] || len(f.metrics) == 0 {
		pbFailf("MetricFamily %q without its name, help, type or metrics", f.name)
	}
	return f
}

// decodeLabelPair decodes a LabelPair, which must have both its name and
// its value, as name=value.
func decodeLabelPair(b []byte) string {
	var name, value string
	n := 0
	pbFields(b, nil, func(l pbField) {
		pbWant(l, wire.Bytes, "LabelPair")
		n++
		switch l.num {
		case pbLabelName:
			name = string(l.data)
		case pbLabelValue:
			value = string(l.data)
		default:
			pbFailf("LabelPair: unexpected field %d", l.num)
		}
	})
	if n != 2 {
		pbFailf("LabelPair with %d fields", n)
	}
	return name + "=" + value
}

func decodeMetric(b []byte, typ uint64) pbMetric {
	m := pbMetric{created: "-"}
	pbFields(b, map[int]bool{pbMetricLabel: true}, func(fd pbField) {
		pbWant(fd, wire.Bytes, "Metric")
		switch {
		case fd.num == pbMetricLabel:
			m.labels = append(m.labels, decodeLabelPair(fd.data))
		case fd.num == pbMetricGauge && typ == pbGauge:
			m.kind = "gauge"
			n := 0
			pbFields(fd.data, nil, func(v pbField) {
				if v.num != pbValue {
					pbFailf("Gauge: unexpected field %d", v.num)
				}
				pbWant(v, wire.Fixed64, "Gauge")
				m.value = math.Float64frombits(v.v)
				n++
			})
			if n != 1 {
				pbFailf("Gauge without a value")
			}
		case fd.num == pbMetricCounter && typ == pbCounter:
			m.kind = "counter"
			n := 0
			pbFields(fd.data, nil, func(v pbField) {
				switch v.num {
				case pbValue:
					pbWant(v, wire.Fixed64, "Counter")
					m.value = math.Float64frombits(v.v)
					n++
				case pbCounterExemplar:
					pbWant(v, wire.Bytes, "Counter")
					m.exemplar = decodeProtoExemplar(v.data)
				case pbCounterCreated:
					pbWant(v, wire.Bytes, "Counter")
					m.created = decodeTimestamp(v.data)
				default:
					pbFailf("Counter: unexpected field %d", v.num)
				}
			})
			if n != 1 {
				pbFailf("Counter without a value")
			}
		case fd.num == pbMetricHistogram && typ == pbHistogram:
			m.kind = "histogram"
			m.hist, m.created = decodeHist(fd.data)
		default:
			pbFailf("Metric: unexpected field %d of a family of type %d", fd.num, typ)
		}
	})
	if m.kind == "" {
		pbFailf("Metric without a value")
	}
	return m
}

func decodeTimestamp(b []byte) string {
	var sec, ns int64
	pbFields(b, nil, func(f pbField) {
		pbWant(f, wire.Varint, "Timestamp")
		switch f.num {
		case pbSeconds:
			sec = int64(f.v)
		case pbNanos:
			ns = int64(f.v)
			if ns <= 0 || ns >= 1e9 {
				pbFailf("Timestamp with %d nanoseconds", ns)
			}
		default:
			pbFailf("Timestamp: unexpected field %d", f.num)
		}
	})
	return fmt.Sprintf("%d.%09d", sec, ns)
}

// parseProtoTime returns the nanoseconds since the epoch of a time
// decodeTimestamp rendered.
func parseProtoTime(s string) (int64, error) {
	sec, ns, _ := strings.Cut(s, ".")
	a, err := strconv.ParseInt(sec, 10, 64)
	if err != nil {
		return 0, err
	}
	b, err := strconv.ParseInt(ns, 10, 64)
	if err != nil {
		return 0, err
	}
	return a*1e9 + b, nil
}

// decodeHist decodes a Histogram, and checks that its counts add up: the
// classic buckets are cumulative, up to the count, and the native buckets
// add up to the count (at most, if the sum is NaN). It also checks its
// exemplars (see checkHistExemplars).
func decodeHist(b []byte) (pbHist, string) {
	var h pbHist
	created := "-"
	var uppers []float64
	var cums []uint64
	var negDeltas, posDeltas []int64
	var negLen, posLen int64
	seen := make(map[int]bool)
	repeated := map[int]bool{pbHistBucket: true, pbHistNegativeSpan: true, pbHistNegativeDelta: true, pbHistPositiveSpan: true, pbHistPositiveDelta: true, pbHistExemplars: true}
	pbFields(b, repeated, func(f pbField) {
		seen[f.num] = true
		switch f.num {
		case pbHistCount:
			pbWant(f, wire.Varint, "Histogram")
			h.count = f.v
		case pbHistSum:
			pbWant(f, wire.Fixed64, "Histogram")
			h.sum = math.Float64frombits(f.v)
		case pbHistBucket:
			pbWant(f, wire.Bytes, "Histogram")
			var cum uint64
			var upper float64
			var exemplar string
			n := 0
			pbFields(f.data, nil, func(g pbField) {
				n++
				switch g.num {
				case pbBucketCount:
					pbWant(g, wire.Varint, "Bucket")
					cum = g.v
				case pbBucketUpper:
					pbWant(g, wire.Fixed64, "Bucket")
					upper = math.Float64frombits(g.v)
				case pbBucketExemplar:
					pbWant(g, wire.Bytes, "Bucket")
					exemplar = decodeProtoExemplar(g.data)
					n--
				default:
					pbFailf("Bucket: unexpected field %d", g.num)
				}
			})
			if n != 2 {
				pbFailf("Bucket with %d fields", n)
			}
			uppers, cums = append(uppers, upper), append(cums, cum)
			h.buckets = append(h.buckets, fmt.Sprintf("%v:%d", upper, cum))
			h.bucketExemplars = append(h.bucketExemplars, exemplar)
		case pbHistSchema:
			pbWant(f, wire.Varint, "Histogram")
			h.schema = int32(unzigzag(f.v))
		case pbHistZeroThreshold:
			pbWant(f, wire.Fixed64, "Histogram")
			h.zt = math.Float64frombits(f.v)
		case pbHistZeroCount:
			pbWant(f, wire.Varint, "Histogram")
			h.zero = f.v
		case pbHistNegativeSpan, pbHistPositiveSpan:
			pbWant(f, wire.Bytes, "Histogram")
			var offset, length int64
			pbFields(f.data, nil, func(g pbField) {
				pbWant(g, wire.Varint, "BucketSpan")
				switch g.num {
				case pbSpanOffset:
					offset = unzigzag(g.v)
				case pbSpanLength:
					length = int64(g.v)
				default:
					pbFailf("BucketSpan: unexpected field %d", g.num)
				}
			})
			s := fmt.Sprintf("%d:%d", offset, length)
			if f.num == pbHistNegativeSpan {
				h.negSpans = append(h.negSpans, s)
				negLen += length
			} else {
				h.posSpans = append(h.posSpans, s)
				posLen += length
			}
		case pbHistNegativeDelta:
			pbWant(f, wire.Varint, "Histogram")
			negDeltas = append(negDeltas, unzigzag(f.v))
		case pbHistPositiveDelta:
			pbWant(f, wire.Varint, "Histogram")
			posDeltas = append(posDeltas, unzigzag(f.v))
		case pbHistCreated:
			pbWant(f, wire.Bytes, "Histogram")
			created = decodeTimestamp(f.data)
		case pbHistExemplars:
			pbWant(f, wire.Bytes, "Histogram")
			h.exemplars = append(h.exemplars, decodeProtoExemplar(f.data))
		default:
			pbFailf("Histogram: unexpected field %d", f.num)
		}
	})
	if !seen[pbHistCount] || !seen[pbHistSum] {
		pbFailf("Histogram without its count or sum")
	}
	h.native = seen[pbHistSchema]
	if h.native != seen[pbHistZeroThreshold] || h.native != seen[pbHistZeroCount] || (!h.native && (negLen > 0 || posLen > 0)) {
		pbFailf("Histogram with some of the native fields: %v", seen)
	}
	if int64(len(negDeltas)) != negLen || int64(len(posDeltas)) != posLen {
		pbFailf("spans of %d and %d buckets, %d and %d deltas", negLen, posLen, len(negDeltas), len(posDeltas))
	}
	for i, n := range cums {
		if n > h.count || i > 0 && (n < cums[i-1] || !(uppers[i] > uppers[i-1])) {
			pbFailf("classic buckets %v with the count %d", h.buckets, h.count)
		}
	}
	checkHistExemplars(h, uppers, cums)
	if h.native {
		total := h.zero
		for _, ds := range []struct {
			deltas []int64
			counts *[]int64
		}{{negDeltas, &h.negCounts}, {posDeltas, &h.posCounts}} {
			var c int64
			for _, d := range ds.deltas {
				c += d
				if c < 0 {
					pbFailf("native bucket with the count %d", c)
				}
				*ds.counts = append(*ds.counts, c)
				total += uint64(c)
			}
		}
		if total != h.count && !(math.IsNaN(h.sum) && total < h.count) {
			pbFailf("native buckets add up to %d, but the count is %d (sum %v)", total, h.count, h.sum)
		}
	}
	return h, created
}

// checkHistExemplars checks the +Inf bucket and the exemplars of h, whose
// classic buckets have the upper bounds uppers and the counts cums, as the
// Prometheus Go client writes them. The +Inf bucket, which the count
// implies, is written only to carry an exemplar, with the count: the +Inf
// bucket's, or, in a histogram with native buckets only, which has no
// other bucket, the latest of its exemplars, so a scraper that reads it as
// a classic histogram gets one. Only native histograms have exemplars of
// their own, and those with classic buckets too have the buckets'.
func checkHistExemplars(h pbHist, uppers []float64, cums []uint64) {
	n := len(uppers)
	inf := n > 0 && math.IsInf(uppers[n-1], 1)
	if inf && (cums[n-1] != h.count || h.bucketExemplars[n-1] == "") {
		pbFailf("+Inf bucket %s with the exemplar %q, and the count %d", h.buckets[n-1], h.bucketExemplars[n-1], h.count)
	}
	switch {
	case !h.native:
		if len(h.exemplars) > 0 {
			pbFailf("classic histogram with the exemplars %v", h.exemplars)
		}
	case n == 0 || n == 1 && inf:
		if (len(h.exemplars) > 0) != inf {
			pbFailf("histogram with native buckets only, the buckets %v and the exemplars %v", h.buckets, h.exemplars)
		}
		if inf {
			latest, lt := "", int64(0)
			for _, x := range h.exemplars {
				_, ts, _ := strings.Cut(x, "@")
				at, err := parseProtoTime(ts)
				if err != nil {
					pbFailf("exemplar %q: %v", x, err)
				}
				if latest == "" || at > lt {
					latest, lt = x, at
				}
			}
			if h.bucketExemplars[0] != latest {
				pbFailf("+Inf bucket with the exemplar %s, but the latest of %v is %s", h.bucketExemplars[0], h.exemplars, latest)
			}
		}
	default:
		var xs []string
		for _, x := range h.bucketExemplars {
			if x != "" {
				xs = append(xs, x)
			}
		}
		if !slices.Equal(xs, h.exemplars) {
			pbFailf("buckets with the exemplars %v, histogram with %v", xs, h.exemplars)
		}
	}
}

// render writes h in a form that's easy to compare.
func (h pbHist) render() string {
	s := fmt.Sprintf("count=%d sum=%v", h.count, h.sum)
	if len(h.buckets) > 0 {
		buckets := append([]string(nil), h.buckets...)
		for i, x := range h.bucketExemplars {
			if x != "" {
				buckets[i] += "#" + x
			}
		}
		s += fmt.Sprintf(" buckets=%v", buckets)
	}
	if h.native {
		s += fmt.Sprintf(" schema=%d zt=%v zero=%d", h.schema, h.zt, h.zero)
		if len(h.negSpans) > 0 {
			s += fmt.Sprintf(" neg=%v%v", h.negSpans, h.negCounts)
		}
		if len(h.posSpans) > 0 {
			s += fmt.Sprintf(" pos=%v%v", h.posSpans, h.posCounts)
		}
	}
	if len(h.exemplars) > 0 {
		s += fmt.Sprintf(" exemplars=%v", h.exemplars)
	}
	return s
}

func renderProto(fams []pbFamily) string {
	var b strings.Builder
	for _, f := range fams {
		fmt.Fprintf(&b, "%s type=%d %q", f.name, f.typ, f.help)
		if f.unit != "" {
			fmt.Fprintf(&b, " unit=%s", f.unit)
		}
		b.WriteByte('\n')
		for _, m := range f.metrics {
			fmt.Fprintf(&b, "  {%s} %s ", strings.Join(m.labels, ","), m.kind)
			if m.kind == "histogram" {
				b.WriteString(m.hist.render())
			} else {
				fmt.Fprint(&b, m.value)
			}
			if m.exemplar != "" {
				fmt.Fprintf(&b, " exemplar=%s", m.exemplar)
			}
			fmt.Fprintf(&b, " created=%s\n", m.created)
		}
	}
	return b.String()
}
