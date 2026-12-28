// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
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
// doesn't add up or a missing field returns an error.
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

// pbFields calls fn for each field of the message b, returning an error if
// fields aren't ordered by number (as the Prometheus Go client writes them)
// or if a non-repeated field appears twice.
func pbFields(b []byte, repeated map[int]bool, fn func(f pbField) error) error {
	last := 0
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 || tag>>3 == 0 {
			return fmt.Errorf("malformed tag: %x", b)
		}
		b = b[n:]
		f := pbField{num: int(tag >> 3), typ: int(tag & 7)}
		switch f.typ {
		case wire.Varint:
			if f.v, n = binary.Uvarint(b); n <= 0 {
				return fmt.Errorf("malformed varint: %x", b)
			}
		case wire.Fixed64:
			if len(b) < 8 {
				return fmt.Errorf("short fixed64: %x", b)
			}
			f.v, n = binary.LittleEndian.Uint64(b), 8
		case wire.Bytes:
			size, m := binary.Uvarint(b)
			if m <= 0 || size > uint64(len(b)-m) {
				return fmt.Errorf("malformed length: %x", b)
			}
			n = m + int(size)
			f.data = b[m:n]
		default:
			return fmt.Errorf("field %d of wire type %d", f.num, f.typ)
		}
		b = b[n:]
		if f.num < last || (f.num == last && !repeated[f.num]) {
			return fmt.Errorf("field %d after field %d", f.num, last)
		}
		last = f.num
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}

func pbWant(f pbField, typ int, msg string) error {
	if f.typ != typ {
		return fmt.Errorf("%s: field %d of wire type %d, want %d", msg, f.num, f.typ, typ)
	}
	return nil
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

// decodeProtoErr decodes delimited MetricFamily messages and returns the
// first problem as an error.
func decodeProtoErr(b []byte) ([]pbFamily, error) {
	var fams []pbFamily
	for len(b) > 0 {
		size, n := binary.Uvarint(b)
		if n <= 0 || size > uint64(len(b)-n) {
			return nil, fmt.Errorf("malformed delimiter: %x", b)
		}
		fam, err := decodeFamily(b[n : n+int(size)])
		if err != nil {
			return nil, err
		}
		fams = append(fams, fam)
		b = b[n+int(size):]
	}
	return fams, nil
}

func decodeFamily(b []byte) (pbFamily, error) {
	var f pbFamily
	seen := make(map[int]bool)
	err := pbFields(b, map[int]bool{pbFamilyMetric: true}, func(fd pbField) error {
		seen[fd.num] = true
		switch fd.num {
		case pbFamilyName:
			if err := pbWant(fd, wire.Bytes, "MetricFamily"); err != nil {
				return err
			}
			f.name = string(fd.data)
		case pbFamilyHelp:
			if err := pbWant(fd, wire.Bytes, "MetricFamily"); err != nil {
				return err
			}
			f.help = string(fd.data)
		case pbFamilyType:
			if err := pbWant(fd, wire.Varint, "MetricFamily"); err != nil {
				return err
			}
			f.typ = fd.v
		case pbFamilyMetric:
			if err := pbWant(fd, wire.Bytes, "MetricFamily"); err != nil {
				return err
			}
			m, err := decodeMetric(fd.data, f.typ)
			if err != nil {
				return err
			}
			f.metrics = append(f.metrics, m)
		case pbFamilyUnit:
			if err := pbWant(fd, wire.Bytes, "MetricFamily"); err != nil {
				return err
			}
			f.unit = string(fd.data)
		default:
			return fmt.Errorf("MetricFamily: unexpected field %d", fd.num)
		}
		return nil
	})
	if err != nil {
		return pbFamily{}, err
	}
	if !seen[pbFamilyName] || !seen[pbFamilyHelp] || !seen[pbFamilyType] || len(f.metrics) == 0 {
		return pbFamily{}, fmt.Errorf("MetricFamily %q without its name, help, type or metrics", f.name)
	}
	return f, nil
}

// decodeLabelPair decodes a LabelPair, which must have both its name and
// its value, as name=value.
func decodeLabelPair(b []byte) (string, error) {
	var name, value string
	n := 0
	err := pbFields(b, nil, func(l pbField) error {
		if err := pbWant(l, wire.Bytes, "LabelPair"); err != nil {
			return err
		}
		n++
		switch l.num {
		case pbLabelName:
			name = string(l.data)
		case pbLabelValue:
			value = string(l.data)
		default:
			return fmt.Errorf("LabelPair: unexpected field %d", l.num)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if n != 2 {
		return "", fmt.Errorf("LabelPair with %d fields", n)
	}
	return name + "=" + value, nil
}

func decodeMetric(b []byte, typ uint64) (pbMetric, error) {
	m := pbMetric{created: "-"}
	err := pbFields(b, map[int]bool{pbMetricLabel: true}, func(fd pbField) error {
		if err := pbWant(fd, wire.Bytes, "Metric"); err != nil {
			return err
		}
		switch {
		case fd.num == pbMetricLabel:
			lp, err := decodeLabelPair(fd.data)
			if err != nil {
				return err
			}
			m.labels = append(m.labels, lp)
		case fd.num == pbMetricGauge && typ == pbGauge:
			m.kind = "gauge"
			n := 0
			if err := pbFields(fd.data, nil, func(v pbField) error {
				if v.num != pbValue {
					return fmt.Errorf("Gauge: unexpected field %d", v.num)
				}
				if err := pbWant(v, wire.Fixed64, "Gauge"); err != nil {
					return err
				}
				m.value = math.Float64frombits(v.v)
				n++
				return nil
			}); err != nil {
				return err
			}
			if n != 1 {
				return errors.New("Gauge without a value")
			}
		case fd.num == pbMetricCounter && typ == pbCounter:
			m.kind = "counter"
			n := 0
			if err := pbFields(fd.data, nil, func(v pbField) error {
				switch v.num {
				case pbValue:
					if err := pbWant(v, wire.Fixed64, "Counter"); err != nil {
						return err
					}
					m.value = math.Float64frombits(v.v)
					n++
				case pbCounterExemplar:
					if err := pbWant(v, wire.Bytes, "Counter"); err != nil {
						return err
					}
					ex, err := decodeProtoExemplar(v.data)
					if err != nil {
						return err
					}
					m.exemplar = ex
				case pbCounterCreated:
					if err := pbWant(v, wire.Bytes, "Counter"); err != nil {
						return err
					}
					ts, err := decodeTimestamp(v.data)
					if err != nil {
						return err
					}
					m.created = ts
				default:
					return fmt.Errorf("Counter: unexpected field %d", v.num)
				}
				return nil
			}); err != nil {
				return err
			}
			if n != 1 {
				return errors.New("Counter without a value")
			}
		case fd.num == pbMetricHistogram && typ == pbHistogram:
			m.kind = "histogram"
			h, created, err := decodeHist(fd.data)
			if err != nil {
				return err
			}
			m.hist, m.created = h, created
		default:
			return fmt.Errorf("Metric: unexpected field %d of a family of type %d", fd.num, typ)
		}
		return nil
	})
	if err != nil {
		return pbMetric{}, err
	}
	if m.kind == "" {
		return pbMetric{}, errors.New("Metric without a value")
	}
	return m, nil
}

func decodeTimestamp(b []byte) (string, error) {
	var sec, ns int64
	err := pbFields(b, nil, func(f pbField) error {
		if err := pbWant(f, wire.Varint, "Timestamp"); err != nil {
			return err
		}
		switch f.num {
		case pbSeconds:
			sec = int64(f.v)
		case pbNanos:
			ns = int64(f.v)
			if ns <= 0 || ns >= 1e9 {
				return fmt.Errorf("Timestamp with %d nanoseconds", ns)
			}
		default:
			return fmt.Errorf("Timestamp: unexpected field %d", f.num)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d.%09d", sec, ns), nil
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

// decodeProtoExemplar decodes an Exemplar of the protobuf format, which
// must have the label trace_id, perhaps span_id, a value and a timestamp,
// and renders it as trace:span=value@timestamp.
func decodeProtoExemplar(b []byte) (string, error) {
	var labels []string
	var value, ts string
	err := pbFields(b, map[int]bool{pbExemplarLabel: true}, func(f pbField) error {
		switch f.num {
		case pbExemplarLabel:
			if err := pbWant(f, wire.Bytes, "Exemplar"); err != nil {
				return err
			}
			lp, err := decodeLabelPair(f.data)
			if err != nil {
				return err
			}
			labels = append(labels, lp)
		case pbExemplarValue:
			if err := pbWant(f, wire.Fixed64, "Exemplar"); err != nil {
				return err
			}
			value = fmt.Sprint(math.Float64frombits(f.v))
		case pbExemplarTimestamp:
			if err := pbWant(f, wire.Bytes, "Exemplar"); err != nil {
				return err
			}
			t, err := decodeTimestamp(f.data)
			if err != nil {
				return err
			}
			ts = t
		default:
			return fmt.Errorf("Exemplar: unexpected field %d", f.num)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	var trace, span string
	switch {
	case len(labels) == 1 && strings.HasPrefix(labels[0], "trace_id="):
		trace = labels[0][len("trace_id="):]
	case len(labels) == 2 && strings.HasPrefix(labels[0], "trace_id=") && strings.HasPrefix(labels[1], "span_id="):
		trace, span = labels[0][len("trace_id="):], labels[1][len("span_id="):]
	default:
		return "", fmt.Errorf("Exemplar with the labels %q", labels)
	}
	if _, err := hex.DecodeString(trace + span); err != nil || len(trace) != 32 || (span != "" && len(span) != 16) {
		return "", fmt.Errorf("Exemplar with the trace ID %q and span ID %q", trace, span)
	}
	if value == "" || ts == "" {
		return "", errors.New("Exemplar without its value or timestamp")
	}
	return trace + ":" + span + "=" + value + "@" + ts, nil
}

// decodeHist decodes a Histogram, and checks that its counts add up: the
// classic buckets are cumulative, up to the count, and the native buckets
// add up to the count (at most, if the sum is NaN). It also checks its
// exemplars (see checkHistExemplars).
func decodeHist(b []byte) (pbHist, string, error) {
	var h pbHist
	created := "-"
	var uppers []float64
	var cums []uint64
	var negDeltas, posDeltas []int64
	var negLen, posLen int64
	seen := make(map[int]bool)
	repeated := map[int]bool{pbHistBucket: true, pbHistNegativeSpan: true, pbHistNegativeDelta: true, pbHistPositiveSpan: true, pbHistPositiveDelta: true, pbHistExemplars: true}
	err := pbFields(b, repeated, func(f pbField) error {
		seen[f.num] = true
		switch f.num {
		case pbHistCount:
			if err := pbWant(f, wire.Varint, "Histogram"); err != nil {
				return err
			}
			h.count = f.v
		case pbHistSum:
			if err := pbWant(f, wire.Fixed64, "Histogram"); err != nil {
				return err
			}
			h.sum = math.Float64frombits(f.v)
		case pbHistBucket:
			if err := pbWant(f, wire.Bytes, "Histogram"); err != nil {
				return err
			}
			var cum uint64
			var upper float64
			var exemplar string
			n := 0
			if err := pbFields(f.data, nil, func(g pbField) error {
				n++
				switch g.num {
				case pbBucketCount:
					if err := pbWant(g, wire.Varint, "Bucket"); err != nil {
						return err
					}
					cum = g.v
				case pbBucketUpper:
					if err := pbWant(g, wire.Fixed64, "Bucket"); err != nil {
						return err
					}
					upper = math.Float64frombits(g.v)
				case pbBucketExemplar:
					if err := pbWant(g, wire.Bytes, "Bucket"); err != nil {
						return err
					}
					ex, err := decodeProtoExemplar(g.data)
					if err != nil {
						return err
					}
					exemplar = ex
					n--
				default:
					return fmt.Errorf("Bucket: unexpected field %d", g.num)
				}
				return nil
			}); err != nil {
				return err
			}
			if n != 2 {
				return fmt.Errorf("Bucket with %d fields", n)
			}
			uppers, cums = append(uppers, upper), append(cums, cum)
			h.buckets = append(h.buckets, fmt.Sprintf("%v:%d", upper, cum))
			h.bucketExemplars = append(h.bucketExemplars, exemplar)
		case pbHistSchema:
			if err := pbWant(f, wire.Varint, "Histogram"); err != nil {
				return err
			}
			h.schema = int32(unzigzag(f.v))
		case pbHistZeroThreshold:
			if err := pbWant(f, wire.Fixed64, "Histogram"); err != nil {
				return err
			}
			h.zt = math.Float64frombits(f.v)
		case pbHistZeroCount:
			if err := pbWant(f, wire.Varint, "Histogram"); err != nil {
				return err
			}
			h.zero = f.v
		case pbHistNegativeSpan, pbHistPositiveSpan:
			if err := pbWant(f, wire.Bytes, "Histogram"); err != nil {
				return err
			}
			var offset, length int64
			if err := pbFields(f.data, nil, func(g pbField) error {
				if err := pbWant(g, wire.Varint, "BucketSpan"); err != nil {
					return err
				}
				switch g.num {
				case pbSpanOffset:
					offset = unzigzag(g.v)
				case pbSpanLength:
					length = int64(g.v)
				default:
					return fmt.Errorf("BucketSpan: unexpected field %d", g.num)
				}
				return nil
			}); err != nil {
				return err
			}
			s := fmt.Sprintf("%d:%d", offset, length)
			if f.num == pbHistNegativeSpan {
				h.negSpans = append(h.negSpans, s)
				negLen += length
			} else {
				h.posSpans = append(h.posSpans, s)
				posLen += length
			}
		case pbHistNegativeDelta:
			if err := pbWant(f, wire.Varint, "Histogram"); err != nil {
				return err
			}
			negDeltas = append(negDeltas, unzigzag(f.v))
		case pbHistPositiveDelta:
			if err := pbWant(f, wire.Varint, "Histogram"); err != nil {
				return err
			}
			posDeltas = append(posDeltas, unzigzag(f.v))
		case pbHistCreated:
			if err := pbWant(f, wire.Bytes, "Histogram"); err != nil {
				return err
			}
			ts, err := decodeTimestamp(f.data)
			if err != nil {
				return err
			}
			created = ts
		case pbHistExemplars:
			if err := pbWant(f, wire.Bytes, "Histogram"); err != nil {
				return err
			}
			ex, err := decodeProtoExemplar(f.data)
			if err != nil {
				return err
			}
			h.exemplars = append(h.exemplars, ex)
		default:
			return fmt.Errorf("Histogram: unexpected field %d", f.num)
		}
		return nil
	})
	if err != nil {
		return pbHist{}, "", err
	}
	if !seen[pbHistCount] || !seen[pbHistSum] {
		return pbHist{}, "", errors.New("Histogram without its count or sum")
	}
	h.native = seen[pbHistSchema]
	if h.native != seen[pbHistZeroThreshold] || h.native != seen[pbHistZeroCount] || (!h.native && (negLen > 0 || posLen > 0)) {
		return pbHist{}, "", fmt.Errorf("Histogram with some of the native fields: %v", seen)
	}
	if int64(len(negDeltas)) != negLen || int64(len(posDeltas)) != posLen {
		return pbHist{}, "", fmt.Errorf("spans of %d and %d buckets, %d and %d deltas", negLen, posLen, len(negDeltas), len(posDeltas))
	}
	for i, n := range cums {
		if n > h.count || i > 0 && (n < cums[i-1] || !(uppers[i] > uppers[i-1])) {
			return pbHist{}, "", fmt.Errorf("classic buckets %v with the count %d", h.buckets, h.count)
		}
	}
	if err := checkHistExemplars(h, uppers, cums); err != nil {
		return pbHist{}, "", err
	}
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
					return pbHist{}, "", fmt.Errorf("native bucket with the count %d", c)
				}
				*ds.counts = append(*ds.counts, c)
				total += uint64(c)
			}
		}
		if total != h.count && !(math.IsNaN(h.sum) && total < h.count) {
			return pbHist{}, "", fmt.Errorf("native buckets add up to %d, but the count is %d (sum %v)", total, h.count, h.sum)
		}
	}
	return h, created, nil
}

// checkHistExemplars checks the +Inf bucket and the exemplars of h, whose
// classic buckets have the upper bounds uppers and the counts cums, as the
// Prometheus Go client writes them.
func checkHistExemplars(h pbHist, uppers []float64, cums []uint64) error {
	n := len(uppers)
	inf := n > 0 && math.IsInf(uppers[n-1], 1)
	if inf && (cums[n-1] != h.count || h.bucketExemplars[n-1] == "") {
		return fmt.Errorf("+Inf bucket %s with the exemplar %q, and the count %d", h.buckets[n-1], h.bucketExemplars[n-1], h.count)
	}
	switch {
	case !h.native:
		if len(h.exemplars) > 0 {
			return fmt.Errorf("classic histogram with the exemplars %v", h.exemplars)
		}
	case n == 0 || n == 1 && inf:
		if (len(h.exemplars) > 0) != inf {
			return fmt.Errorf("histogram with native buckets only, the buckets %v and the exemplars %v", h.buckets, h.exemplars)
		}
		if inf {
			latest, lt := "", int64(0)
			for _, x := range h.exemplars {
				_, ts, _ := strings.Cut(x, "@")
				at, err := parseProtoTime(ts)
				if err != nil {
					return fmt.Errorf("exemplar %q: %w", x, err)
				}
				if latest == "" || at > lt {
					latest, lt = x, at
				}
			}
			if h.bucketExemplars[0] != latest {
				return fmt.Errorf("+Inf bucket with the exemplar %s, but the latest of %v is %s", h.bucketExemplars[0], h.exemplars, latest)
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
			return fmt.Errorf("buckets with the exemplars %v, histogram with %v", xs, h.exemplars)
		}
	}
	return nil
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
