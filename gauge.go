// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"math"
)

// A Gauge is a float64 that can go up and down. Its methods are safe for
// concurrent use and don't allocate on live series. Gauges come from a
// Scope or a GaugeVec: the zero value isn't usable, and a Gauge must not
// be copied after creation; retain and pass the returned pointer.
type Gauge struct {
	_ [0]*Gauge // so the handle types don't convert to each other
	s series
}

// Set sets the gauge to v.
func (g *Gauge) Set(v float64) {
	s := &g.s
	if s.is(flagDiscard) {
		return
	}
	s.bits.Store(math.Float64bits(v))
	s.touch()
}

// Add adds v, which may be negative, to the gauge.
func (g *Gauge) Add(v float64) {
	s := &g.s
	if s.is(flagDiscard) {
		return
	}
	addFloat(&s.bits, v)
	s.touch()
}

// Sub subtracts v from the gauge.
func (g *Gauge) Sub(v float64) {
	g.Add(-v)
}

// Inc adds 1 to the gauge.
func (g *Gauge) Inc() {
	g.Add(1)
}

// Dec subtracts 1 from the gauge.
func (g *Gauge) Dec() {
	g.Add(-1)
}

// Value returns the gauge's value.
func (g *Gauge) Value() float64 {
	if g.s.is(flagDiscard) {
		return 0
	}
	return math.Float64frombits(g.s.bits.Load())
}

// An IntGauge is an int64 that can go up and down, such as the number of
// requests in flight or the length of a queue. It's updated with atomic
// adds, which stay fast when many goroutines update the same gauge at once,
// unlike a Gauge's compare-and-swap loop. It's written as a gauge, with an
// integer value, so an IntGauge and a Gauge can't share a name. Its
// methods are safe for concurrent use and don't allocate on live series.
// Int gauges come from a Scope or an IntGaugeVec: the zero value isn't
// usable, and an IntGauge must not be copied after creation; retain and
// pass the returned pointer.
//
// An IntGauge isn't striped: WithStripes and WithAutoStripes return
// ErrInvalid, as for a Gauge, since Set would have to clear every stripe.
// Values wrap around on overflow.
type IntGauge struct {
	_ [0]*IntGauge // so the handle types don't convert to each other
	s series
}

// Set sets the gauge to v.
func (g *IntGauge) Set(v int64) {
	s := &g.s
	if s.is(flagDiscard) {
		return
	}
	s.bits.Store(uint64(v))
	s.touch()
}

// Add adds n, which may be negative, to the gauge.
func (g *IntGauge) Add(n int64) {
	s := &g.s
	if s.is(flagDiscard) {
		return
	}
	s.bits.Add(uint64(n))
	s.touch()
}

// Sub subtracts n from the gauge.
func (g *IntGauge) Sub(n int64) {
	g.Add(-n)
}

// Inc adds 1 to the gauge.
func (g *IntGauge) Inc() {
	g.Add(1)
}

// Dec subtracts 1 from the gauge.
func (g *IntGauge) Dec() {
	g.Add(-1)
}

// Value returns the gauge's value.
func (g *IntGauge) Value() int64 {
	if g.s.is(flagDiscard) {
		return 0
	}
	return int64(g.s.bits.Load())
}
