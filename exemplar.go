// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// A TraceContext identifies the trace span an exemplar links a value to,
// by the IDs of W3C Trace Context and OpenTelemetry: OpenTelemetry's
// trace.TraceID and trace.SpanID are assignable to its fields. A zero
// TraceID is no trace, so an update with it records no exemplar, and a
// zero SpanID is no span.
type TraceContext struct {
	TraceID [16]byte
	SpanID  [8]byte
}

// The exemplar slots of a series are in the capacity of its cells, after
// their length, so series of families without exemplars take no more
// memory and their updates read nothing more. A slot is exemplarWords
// words: a sequence number, odd while a write is in progress and 0 before
// the first, the trace ID in two words, the span ID, the bits of the value
// (the increment itself for a Counter) and the time on the registry's
// clock.
const (
	exSeq = iota
	exTraceHi
	exTraceLo
	exSpan
	exValue
	exTime
	exemplarWords
)

// nativeExemplars is the number of exemplar slots of a histogram with
// native buckets only, by the range of its values (see nativeExemplarSlot).
const nativeExemplars = 8

// exemplarSlots returns the number of exemplar slots of the series of a
// family: none without WithExemplars, one per classic bucket for a
// histogram, nativeExemplars for one with native buckets only, and one for
// a counter.
func exemplarSlots(d *desc) int {
	switch {
	case !d.exemplars:
		return 0
	case d.kind == kindHistogram && d.hasNative && len(d.bounds) == 0:
		return nativeExemplars
	case d.kind == kindHistogram:
		return len(d.bounds) + 1
	}
	return 1
}

// nativeExemplarSlot returns the exemplar slot of v in a histogram with
// native buckets only: the slots hold absolute values from 4^i up to
// 4^(i+1), for i modulo nativeExemplars.
func nativeExemplarSlot(v float64) int {
	_, exp := math.Frexp(v)
	return ((exp - 1) >> 1) & (nativeExemplars - 1)
}

// exemplar records an exemplar of the value bits v in slot i of s, unless
// tc has no trace or the family keeps no exemplars. Exemplars are samples,
// so a write that finds the slot being written by another gives up rather
// than wait: the other is as recent.
func (s *series) exemplar(i int, v uint64, tc TraceContext) {
	ex := s.cells[len(s.cells):cap(s.cells)]
	if len(ex) == 0 || tc.TraceID == ([16]byte{}) {
		return
	}
	w := ex[i*exemplarWords : (i+1)*exemplarWords]
	seq := w[exSeq].Load()
	if seq&1 != 0 || !w[exSeq].CompareAndSwap(seq, seq+1) {
		return
	}
	now := s.fam.reg.now()
	w[exTraceHi].Store(binary.BigEndian.Uint64(tc.TraceID[:8]))
	w[exTraceLo].Store(binary.BigEndian.Uint64(tc.TraceID[8:]))
	w[exSpan].Store(binary.BigEndian.Uint64(tc.SpanID[:]))
	w[exValue].Store(v)
	w[exTime].Store(uint64(now))
	w[exSeq].Store(seq + 2)
}

// exemplarValue is an exemplar read from a slot.
type exemplarValue struct {
	traceID [16]byte
	spanID  [8]byte
	bits    uint64
	time    int64
}

// readExemplar reads the slot w into e, and reports whether it holds an
// exemplar. It reads again if a write was in progress, and after a few
// tries, if writes keep it busy, it gives up: an exemplar is a sample.
func readExemplar(w []atomic.Uint64, e *exemplarValue) bool {
	w = w[:exemplarWords]
	for range 100 {
		seq := w[exSeq].Load()
		if seq == 0 {
			return false
		}
		if seq&1 == 0 {
			hi, lo, span := w[exTraceHi].Load(), w[exTraceLo].Load(), w[exSpan].Load()
			v, t := w[exValue].Load(), w[exTime].Load()
			if w[exSeq].Load() == seq {
				binary.BigEndian.PutUint64(e.traceID[:8], hi)
				binary.BigEndian.PutUint64(e.traceID[8:], lo)
				binary.BigEndian.PutUint64(e.spanID[:], span)
				e.bits, e.time = v, int64(t)
				return true
			}
		}
		runtime.Gosched()
	}
	return false
}

// appendExemplars appends the exemplars of s, a series of f, to xs.
func (f *family) appendExemplars(xs []link.Exemplar, s *series) []link.Exemplar {
	ex := s.cells[len(s.cells):cap(s.cells)]
	nativeOnly := f.hasNative && len(f.bounds) == 0
	wallOff := f.reg.wallOffset.Load()
	for i := 0; i < len(ex); i += exemplarWords {
		var e exemplarValue
		if !readExemplar(ex[i:], &e) {
			continue
		}
		x := link.Exemplar{TraceID: e.traceID, SpanID: e.spanID, Time: time.Duration(e.time + wallOff)}
		if f.kind == kindCounter {
			x.Uint = e.bits
		} else {
			x.Value = math.Float64frombits(e.bits)
		}
		if f.kind == kindHistogram && !nativeOnly {
			x.Bucket = i / exemplarWords
		}
		xs = append(xs, x)
	}
	return xs
}

// appendOpenMetricsExemplar appends the exemplar of slot i of s, a series
// of f, if it has one, as OpenMetrics writes it after a counter's or a
// bucket's value: # {trace_id="...",span_id="..."} value timestamp. The
// +Inf bucket of a histogram with native buckets only, the only bucket it
// writes, has the latest of its exemplars. In OpenMetrics 1.0 (om1 == true),
// non-finite exemplar values (NaN and ±Inf) are omitted.
func (f *family) appendOpenMetricsExemplar(b []byte, s *series, i int, om1 bool) []byte {
	ex := s.cells[len(s.cells):cap(s.cells)]
	var e exemplarValue
	finite := func(x *exemplarValue) bool {
		if !om1 || f.kind == kindCounter {
			return true
		}
		v := math.Float64frombits(x.bits)
		return !math.IsNaN(v) && !math.IsInf(v, 0)
	}
	if f.hasNative && len(f.bounds) == 0 {
		found := false
		for j := 0; j < len(ex); j += exemplarWords {
			var x exemplarValue
			if readExemplar(ex[j:], &x) && finite(&x) && (!found || x.time > e.time) {
				e, found = x, true
			}
		}
		if !found {
			return b
		}
	} else if !readExemplar(ex[i*exemplarWords:], &e) || !finite(&e) {
		return b
	}
	e.time += f.reg.wallOffset.Load()
	return f.appendOpenMetricsExemplarValue(b, &e)
}

// appendOpenMetricsExemplarValue appends e, an exemplar of a series of f,
// with e.time already adjusted by the registry's wall offset.
func (f *family) appendOpenMetricsExemplarValue(b []byte, e *exemplarValue) []byte {
	b = append(b, ` # {trace_id="`...)
	b = hex.AppendEncode(b, e.traceID[:])
	if e.spanID != ([8]byte{}) {
		b = append(b, `",span_id="`...)
		b = hex.AppendEncode(b, e.spanID[:])
	}
	b = append(b, `"} `...)
	if f.kind == kindCounter {
		b = strconv.AppendUint(b, e.bits, 10)
	} else {
		b = appendOpenMetricsFloat(b, math.Float64frombits(e.bits))
	}
	b = append(b, ' ')
	return f.reg.appendCreated(b, e.time)
}

// appendProtoExemplar appends x, an exemplar of a series of f, as the
// Exemplar field num: its trace and span IDs as the labels trace_id and
// span_id, as in OpenMetrics, its value and its timestamp.
func (f *family) appendProtoExemplar(b []byte, num int, x *link.Exemplar) []byte {
	b, p := wire.OpenMessage(b, num)
	b = appendProtoHexLabel(b, "trace_id", x.TraceID[:])
	if x.SpanID != ([8]byte{}) {
		b = appendProtoHexLabel(b, "span_id", x.SpanID[:])
	}
	v := x.Value
	if f.kind == kindCounter {
		v = float64(x.Uint)
	}
	b = wire.AppendDouble(b, pbExemplarValue, v)
	b = f.reg.appendProtoTimestamp(b, pbExemplarTimestamp, int64(x.Time))
	return wire.CloseMessage(b, p)
}

func appendProtoHexLabel(b []byte, name string, id []byte) []byte {
	b, p := wire.OpenMessage(b, pbExemplarLabel)
	b = wire.AppendString(b, pbLabelName, name)
	b = wire.AppendTag(b, pbLabelValue, wire.Bytes)
	b = append(b, byte(2*len(id)))
	b = hex.AppendEncode(b, id)
	return wire.CloseMessage(b, p)
}

// appendProtoInfBucket appends the +Inf bucket of a histogram of f, which
// the count implies, to carry an exemplar, as the Prometheus Go client
// does: xs[0], the +Inf bucket's, or, in a histogram with native buckets
// only, whose xs are all of its exemplars, the latest, as in OpenMetrics.
// Scrapers that read such a histogram as a classic one, as Prometheus does
// without native histograms, read only the buckets' exemplars.
func (f *family) appendProtoInfBucket(b []byte, xs []link.Exemplar, count uint64) []byte {
	x := &xs[0]
	if f.hasNative && len(f.bounds) == 0 {
		for i := range xs {
			if xs[i].Time > x.Time {
				x = &xs[i]
			}
		}
	}
	b, p := wire.OpenMessage(b, pbHistBucket)
	b = wire.AppendVarint(b, pbBucketCount, count)
	b = wire.AppendDouble(b, pbBucketUpper, math.Inf(1))
	b = f.appendProtoExemplar(b, pbBucketExemplar, x)
	return wire.CloseMessage(b, p)
}

// appendProtoNativeExemplars appends the exemplars of a histogram of f
// with native buckets, whose values ls holds, as its Histogram's
// exemplars, which Prometheus reads for native histograms.
func (f *family) appendProtoNativeExemplars(b []byte, ls *link.Series) []byte {
	for i := range ls.Exemplars {
		b = f.appendProtoExemplar(b, pbHistExemplars, &ls.Exemplars[i])
	}
	return b
}
