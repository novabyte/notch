// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"math"
	"sync/atomic"
)

// A Counter is a count that only goes up. Its methods are safe for
// concurrent use and don't allocate on live series. Counters come from a
// Scope or a CounterVec: the zero value isn't usable, and a Counter must
// not be copied after creation; retain and pass the returned pointer.
type Counter struct {
	_ [0]*Counter // so the handle types don't convert to each other
	s series
}

// Inc adds 1 to the counter.
func (c *Counter) Inc() {
	c.Add(1)
}

// Add adds n to the counter.
func (c *Counter) Add(n uint64) {
	s := &c.s
	if s.is(flagDiscard) {
		return
	}
	if len(s.cells) == 0 {
		s.bits.Add(n)
	} else {
		s.cells[stripe(len(s.cells)/cellWords)*cellWords].Add(n)
	}
	s.touch()
}

// AddWithExemplar adds n to the counter, and records it as the counter's
// exemplar with the trace span tc and the time, if its family keeps
// exemplars (see WithExemplars) and tc has a trace ID.
func (c *Counter) AddWithExemplar(n uint64, tc TraceContext) {
	if c.s.is(flagDiscard) {
		return
	}
	c.Add(n)
	c.s.exemplar(0, n, tc)
}

// Value returns the counter's value.
func (c *Counter) Value() uint64 {
	s := &c.s
	if s.is(flagDiscard) {
		return 0
	}
	if len(s.cells) == 0 {
		return s.bits.Load()
	}
	var n uint64
	for i := 0; i < len(s.cells); i += cellWords {
		n += s.cells[i].Load()
	}
	return n
}

// set replaces the value of an unstriped counter, for collectors that
// mirror a cumulative count kept elsewhere.
func (c *Counter) set(n uint64) {
	if len(c.s.cells) != 0 {
		panic("notch: SetCounter requires an unstriped counter")
	}
	c.s.bits.Store(n)
}

// A FloatCounter is a float64 that only goes up, such as a total in
// seconds. Its methods are safe for concurrent use and don't allocate on
// live series. Float counters come from a Scope or a FloatCounterVec: the
// zero value isn't usable, and a FloatCounter must not be copied after
// creation; retain and pass the returned pointer.
type FloatCounter struct {
	_ [0]*FloatCounter // so the handle types don't convert to each other
	s series
}

// Add adds v to the counter. It panics if v is negative, since a counter
// can't go down, and ignores NaN and +Inf.
func (c *FloatCounter) Add(v float64) {
	if !(v >= 0) || math.IsInf(v, 1) {
		checkIncrement(v)
		return
	}
	s := &c.s
	if s.is(flagDiscard) {
		return
	}
	if len(s.cells) == 0 {
		addFloat(&s.bits, v)
	} else {
		addFloat(&s.cells[stripe(len(s.cells)/cellWords)*cellWords], v)
	}
	s.touch()
}

// AddWithExemplar adds v to the counter, and records it as the counter's
// exemplar with the trace span tc and the time, if its family keeps
// exemplars (see WithExemplars) and tc has a trace ID. It panics if v is
// negative, and ignores NaN and +Inf, as Add does.
func (c *FloatCounter) AddWithExemplar(v float64, tc TraceContext) {
	if !(v >= 0) || math.IsInf(v, 1) {
		checkIncrement(v)
		return
	}
	if c.s.is(flagDiscard) {
		return
	}
	c.Add(v)
	c.s.exemplar(0, math.Float64bits(v), tc)
}

// Value returns the counter's value.
func (c *FloatCounter) Value() float64 {
	s := &c.s
	if s.is(flagDiscard) {
		return 0
	}
	if len(s.cells) == 0 {
		return math.Float64frombits(s.bits.Load())
	}
	var v float64
	for i := 0; i < len(s.cells); i += cellWords {
		v += math.Float64frombits(s.cells[i].Load())
	}
	return v
}

// set replaces the value of an unstriped float counter, for collectors
// that mirror a cumulative total kept elsewhere.
func (c *FloatCounter) set(v float64) {
	if len(c.s.cells) != 0 {
		panic("notch: SetFloatCounter requires an unstriped float counter")
	}
	c.s.bits.Store(math.Float64bits(v))
}

// checkIncrement panics if v, an increment of a FloatCounter that isn't
// zero or more, is negative rather than NaN.
func checkIncrement(v float64) {
	if v < 0 {
		panic(fmt.Sprintf("notch: float counter can't decrease, got an increment of %v", v))
	}
}

// addFloat adds v to the float64 stored as bits in u.
func addFloat(u *atomic.Uint64, v float64) {
	for {
		old := u.Load()
		if u.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}
