// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"math"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// Field numbers of exemplars in the OTLP messages.
const (
	// The exemplars of NumberDataPoint, HistogramDataPoint and
	// ExponentialHistogramDataPoint.
	numberExemplars    = 5
	histogramExemplars = 8
	expExemplars       = 11

	// Exemplar
	exemplarTime     = 2
	exemplarAsDouble = 3
	exemplarSpanID   = 4
	exemplarTraceID  = 5
	exemplarAsInt    = 6
)

// exemplarDouble returns the value of x, an exemplar of the open Metric,
// and reports whether it's a double: a counter's is an integer, x.Uint,
// unless it's above 2^63.
func (e *encoder) exemplarDouble(x *link.Exemplar) (float64, bool) {
	switch {
	case e.family.Kind != link.Counter:
		return x.Value, true
	case x.Uint > math.MaxInt64:
		return float64(x.Uint), true
	}
	return 0, false
}

// exemplarTimeAt returns the timestamp of exemplar x in a point starting
// at start and ending at at. Like start times, exemplar times are on the
// registry's clock, which may be slightly ahead of or behind the point's
// bounds.
func (e *encoder) exemplarTimeAt(x *link.Exemplar, start, at uint64) uint64 {
	t := min(e.epoch+uint64(x.Time), at)
	if start != 0 && t < start {
		t = start
	}
	return t
}

// appendExemplars appends the exemplars of s, a series of the open Metric,
// as the Exemplar fields num of a point starting at start with time at.
func (e *encoder) appendExemplars(num int, s *link.Series, start, at uint64) {
	for i := range s.Exemplars {
		if e.limit > 0 && e.full(0) {
			return
		}
		x := &s.Exemplars[i]
		t := e.exemplarTimeAt(x, start, at)
		var p int
		e.b, p = wire.OpenMessage(e.b, num)
		e.b = wire.AppendFixed64(e.b, exemplarTime, t)
		v, double := e.exemplarDouble(x)
		if double {
			e.b = wire.AppendDouble(e.b, exemplarAsDouble, v)
		}
		if x.SpanID != ([8]byte{}) {
			e.b = wire.AppendTag(e.b, exemplarSpanID, wire.Bytes)
			e.b = append(e.b, byte(len(x.SpanID)))
			e.b = append(e.b, x.SpanID[:]...)
		}
		e.b = wire.AppendTag(e.b, exemplarTraceID, wire.Bytes)
		e.b = append(e.b, byte(len(x.TraceID)))
		e.b = append(e.b, x.TraceID[:]...)
		if !double {
			e.b = wire.AppendFixed64(e.b, exemplarAsInt, x.Uint)
		}
		e.b = wire.CloseMessage(e.b, p)
	}
}
