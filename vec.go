// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import "unsafe"

// A Vec is a metric family with variable labels, whose series are of type
// T. A Scope's CounterVec, FloatCounterVec, GaugeVec, IntGaugeVec and
// HistogramVec methods return one, as the type of the same name. Its
// methods are safe for concurrent use. Vecs come from a Scope: the zero
// value isn't usable.
type Vec[T Counter | FloatCounter | Gauge | IntGauge | Histogram] struct {
	_ [0]*T // so the Vec types don't convert to each other
	v view
}

// A CounterVec is a counter family with variable labels, whose With
// returns the *Counter of the given label values. See Vec for its methods.
type CounterVec = Vec[Counter]

// A FloatCounterVec is a float counter family with variable labels, whose
// With returns the *FloatCounter of the given label values. See Vec for
// its methods.
type FloatCounterVec = Vec[FloatCounter]

// A GaugeVec is a gauge family with variable labels, whose With returns
// the *Gauge of the given label values. See Vec for its methods.
type GaugeVec = Vec[Gauge]

// An IntGaugeVec is an int gauge family with variable labels, whose With
// returns the *IntGauge of the given label values. See Vec for its
// methods.
type IntGaugeVec = Vec[IntGauge]

// A HistogramVec is a histogram family with variable labels, whose With
// returns the *Histogram of the given label values. See Vec for its
// methods.
type HistogramVec = Vec[Histogram]

// With returns the series with the given variable label values, in the
// order the label names were declared, creating it if needed. It panics if
// the number of values is wrong; TryWith returns an error instead. Looking
// up an existing series with valid UTF-8 labels doesn't allocate. Keep the
// returned handle to skip the lookup on hot paths. Once the family is full
// (2,000 series by default), new label combinations get the overflow series.
// In capped families, values that are all "__overflow__" always get it.
// See WithDefaultMaxSeries and WithMaxSeries.
func (v *Vec[T]) With(values ...string) *T {
	s, err := v.v.with(values)
	if err != nil {
		panic(err)
	}
	return (*T)(unsafe.Pointer(s))
}

// TryWith is With, but returns an error wrapping ErrInvalid, rather than
// panicking, if the number of values is wrong.
func (v *Vec[T]) TryWith(values ...string) (*T, error) {
	s, err := v.v.with(values)
	return (*T)(unsafe.Pointer(s)), err
}

// Delete removes the series with the given variable label values from the
// family, and reports whether there was one, which there isn't if the
// number of values is wrong. Scrapes no longer write the series, and
// With creates a new one for the values, starting from zero. A handle to
// the deleted series stays valid, and its Value still counts, but its
// updates are never scraped or exported again, and nothing reports them:
// unlike a series WithIdleTimeout dropped, it doesn't come back. So delete
// a series once nothing updates it, and get handles again with With after
// a delete. Deleting the "__overflow__" values deletes the overflow series
// of WithMaxSeries, and a deleted series frees its place under the cap.
func (v *Vec[T]) Delete(values ...string) bool {
	return v.v.delete(values)
}

// Reset deletes, as Delete does, every series of the family with the
// constant label values of the scope v came from, including the overflow
// series. Through a scope without those constant labels, it deletes every
// series of the family.
func (v *Vec[T]) Reset() {
	v.v.reset()
}
