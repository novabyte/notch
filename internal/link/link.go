// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package link gives the collectors, httpmetrics, notchtest, otlp, overload
// and rpcmetrics packages the parts of package notch they need that aren't exported. Package notch sets the
// functions when it's initialized. Registries, scopes and handles are
// passed as any, since this package can't import notch.
package link

import (
	"context"
	"time"
)

// Kind is the type of a metric a collector registers or Collect reads.
type Kind uint8

// The kinds of metrics. A collector can register all of them but IntGauge,
// which only Collect reads.
const (
	Counter Kind = iota + 1
	FloatCounter
	Gauge
	Histogram
	IntGauge
)

// Metric describes a metric a collector registers.
type Metric struct {
	Kind Kind
	Name string
	Help string
	// Unit is the unit the name ends with, if any (see notch.WithUnit).
	Unit string
	// Bounds are a histogram's bucket upper bounds.
	Bounds []float64
	// Labels are constant labels added to the scope's.
	Labels map[string]string
	// LabelNames are variable label names. A metric with them is a family
	// whose series the collector creates with With, shown to scrapes at
	// once, and Start doesn't apply to them.
	LabelNames []string
	// Start, if not zero, is when a counter's or histogram's values
	// started counting, if before the registration. It's the start of a
	// series the Registrar creates, rather than the time it creates it.
	Start time.Time
	// NoStart is set if when a counter's or histogram's values started
	// counting isn't known, such as totals that predate the process.
	// Scrapes then write no start for the family's series, as for a
	// CounterFunc's, Collect sets Family.NoStart, and Start is ignored.
	// A family the program registered first doesn't have it.
	NoStart bool
}

// A Registrar registers the metrics ms of a collector, all or none: if
// one of them can't be registered, none is. It returns their series in
// order, as a *notch.Counter, *notch.FloatCounter, *notch.Gauge or
// *notch.Histogram, or for a metric with LabelNames its family, as a
// *notch.CounterVec, *notch.FloatCounterVec, *notch.GaugeVec or
// *notch.HistogramVec.
type Registrar func(ms []Metric) ([]any, error)

// A Spec describes a metric Register registers, with the arguments of the
// notch.Scope constructor of its kind.
type Spec struct {
	Kind       Kind
	Name       string
	Help       string
	LabelNames []string
	// Vec returns the family's Vec handle even when LabelNames is empty,
	// so callers can Reset it.
	Vec bool
	// Bounds are a histogram's bucket upper bounds.
	Bounds []float64
	// Options are notch.Option values.
	Options []any
}

var (
	// AddCollector adds the collector name to scope, a *notch.Scope,
	// for owner, which must be comparable (nil, or a pointer to the
	// collector's source), and returns a function that removes it. If
	// name was added to scope already, it returns nil and the remove
	// function of that collector if it was for the same owner, and an
	// error wrapping notch.ErrConflict otherwise. build registers the
	// collector's metrics in scope with one call of register, and returns
	// the function that updates them, which runs once, then at the start
	// of every scrape of the registry, or nil if they never change.
	// Scrapes leave out the series register creates until that first
	// update, or until build returns if update is nil. Registrations of
	// collectors in a registry are serialized, but don't wait for scrapes.
	//
	// remove drops the update function and deletes the series register
	// created, and those of its families with variable labels for the
	// constant labels of their scopes, then the registry no longer
	// references the collector or owner, and name can be added to scope
	// again. Calling it again does nothing, and it doesn't wait for
	// scrapes: one that started before it returned may still call update
	// once. On a registry of notch.NewDiscard, AddCollector does nothing
	// and returns nil, with a remove function that does nothing. A nil or
	// zero scope is an error wrapping notch.ErrInvalid.
	AddCollector func(scope any, name string, owner any, build func(register Registrar) (update func(), err error)) (remove func(), err error)

	// ExtendCollector adds or incrementally extends a stateless collector
	// named name in scope. On the first call for name in scope, existing is
	// nil; on subsequent calls, existing is the state returned by the prior
	// call. build runs serialized against scrapes of the collector.
	ExtendCollector func(scope any, name string, build func(existing any, register Registrar) (state any, update func(), err error)) error

	// Register registers specs in scope, a *notch.Scope, as its
	// constructors would one at a time, but all or none: if one of them
	// can't be registered, none is. It returns their handles in order, as
	// the constructors would: a *notch.Counter, *notch.FloatCounter,
	// *notch.Gauge, *notch.IntGauge or *notch.Histogram, or for a spec
	// with LabelNames its Vec. A nil or zero scope is an error wrapping
	// notch.ErrInvalid.
	Register func(scope any, specs []Spec) ([]any, error)

	// RegistryOf returns the *notch.Registry that scope, a *notch.Scope,
	// creates metrics in, for Collect, Clock and ReadStats, or nil for a
	// nil or zero scope.
	RegistryOf func(scope any) any

	// ScopeMeta returns the name prefix and constant label names and values
	// of scope, a *notch.Scope, or empty values for a nil or zero scope.
	// The returned slices are immutable.
	ScopeMeta func(scope any) (prefix string, names, values []string)

	// SetCounter replaces the value of an unstriped *notch.Counter.
	SetCounter func(c any, v uint64)

	// SetFloatCounter replaces the value of an unstriped
	// *notch.FloatCounter.
	SetFloatCounter func(c any, v float64)

	// LoadHistogram replaces the bucket counts (not cumulative, +Inf
	// last) and the sum of an unstriped *notch.Histogram.
	LoadHistogram func(h any, counts []uint64, sum float64)

	// CollectUntil is Collect with an optional stop predicate for exports.
	// It checks stop between hooks, families and series. Like the visitor,
	// stop must not scrape the registry.
	CollectUntil func(ctx context.Context, reg any, v Visitor, f *Family, s *Series, stop func() bool)

	// CollectNamed is Collect for the families whose names want accepts:
	// it fills f and s, and calls v, only for those families and their
	// series, and sweeps idle series only in them. It runs the updates of
	// the collectors and vec funcs that fill them, so they're up to date,
	// but no OnCollect function, and it doesn't count as a scrape in
	// ReadStats. It gives up if ctx expires while waiting for the scrape
	// slot. want is called with each family's name, as registered, during
	// the call, and must not scrape the registry.
	CollectNamed func(ctx context.Context, reg any, want func(name string) bool, v Visitor, f *Family, s *Series)

	// Clock returns when reg, a *notch.Registry, was created, as the
	// registry recorded it on the wall clock (without a monotonic
	// reading), and the time since then on the monotonic clock. start is
	// the zero of Series.Created and Exemplar.Time, which scrapes add them
	// to for their wall clock times, such as OpenMetrics' _created
	// samples.
	Clock func(reg any) (start time.Time, elapsed time.Duration)

	// ReadStats fills st with the counts reg, a *notch.Registry, keeps
	// about itself, reusing st.Families. The first call makes reg count
	// its scrapes and their duration from then on.
	ReadStats func(reg any, st *Stats)

	// AppendTextFamilies appends the text format output of reg (a *notch.Registry)
	// for the families whose raw names are keys in found (or every family if
	// found is nil), setting found[name] = true for each emitted family.
	AppendTextFamilies func(reg any, dst []byte, found map[string]bool) []byte
)

// Stats holds the counts ReadStats reads.
type Stats struct {
	// Scrapes counts the scrapes in every format since the first call of
	// ReadStats, and ScrapeTime adds up their durations.
	Scrapes    uint64
	ScrapeTime time.Duration
	// ScrapesRejected counts HTTP scrape requests rejected with 503 because
	// WithMaxRequestsInFlight was reached.
	ScrapesRejected uint64
	// CallbackPanics counts isolated panics in OnCollect, CounterFunc,
	// GaugeFunc, CounterVecFunc and GaugeVecFunc callbacks.
	CallbackPanics uint64
	// InvalidSamples counts counter callback samples omitted because they
	// were negative or NaN.
	InvalidSamples uint64
	// Families has the families with variable labels, sorted by name.
	Families []FamilyStats
}

// FamilyStats holds the counts of a family with variable labels.
type FamilyStats struct {
	Name string
	// Series counts the series as WithMaxSeries does: without the
	// overflow series, the ones idle expiry removed and the deleted ones.
	Series int64
	// Capped is set if the family has a max series, and Overflows counts
	// the lookups of label values that got the overflow series.
	Capped    bool
	Overflows uint64
	// Idle is set if the family has an idle timeout, and Expired counts
	// the series idle expiry removed, including ones that came back.
	Idle    bool
	Expired uint64
}

// Family describes a metric family Collect reads. CounterFunc families
// are FloatCounter, and GaugeFunc families Gauge.
type Family struct {
	Kind Kind
	Name string
	Help string
	// Unit is the family's unit, or empty if it has none.
	Unit string
	// LabelNames are the constant label names, sorted, then the variable
	// ones in the order they were declared.
	LabelNames []string
	// Bounds are a histogram's bucket upper bounds, without +Inf.
	Bounds []float64
	// Func is set for CounterFunc and GaugeFunc families.
	Func bool
	// NoStart is set for the families a collector's registration created
	// with Metric.NoStart: when their series' values started counting
	// isn't known, so scrapes write no start for them. Series.Created
	// still tells a series from one created again under the same labels.
	NoStart bool
	// Native is set for histograms with native buckets (see
	// notch.WithNativeBuckets), whose series fill the native fields of
	// Series. Their classic buckets are still in Bounds and Counts: with
	// native buckets only, Bounds is empty.
	Native bool
}

// Series holds the values of a series Collect reads.
type Series struct {
	// LabelValues are in the order of the family's LabelNames.
	LabelValues []string
	// Created is when the series was created, as a time since the
	// registry was (see Clock). Cumulative values count from then. A
	// series idle expiry dropped keeps it when it comes back, but values
	// that get a new series after the garbage collector freed the old
	// one get a new time.
	Created time.Duration
	// Uint is a Counter's value.
	Uint uint64
	// Int is an IntGauge's value.
	Int int64
	// Float is a FloatCounter's or a Gauge's value.
	Float float64
	// Counts are a histogram's bucket counts, not cumulative, +Inf last.
	Counts []uint64
	// Sum is a histogram's sum.
	Sum float64
	// Count is a histogram's count of observations: the sum of Counts or,
	// with native buckets, the observations they counted, the zero
	// bucket's, the other buckets' and those of NaN, which are in no
	// bucket.
	Count uint64
	// Schema, ZeroThreshold, ZeroCount, Positive and Negative are the
	// native buckets of a histogram whose Family.Native is set, and keep
	// their capacity like Counts. Positive and Negative hold the buckets
	// with observations, by key. A bucket of Negative counts the negative
	// values whose absolute values its key covers.
	Schema             int32
	ZeroThreshold      float64
	ZeroCount          uint64
	Positive, Negative []Bucket
	// Exemplars are the exemplars of a counter or histogram whose family
	// records them (see notch.WithExemplars), the latest of each slot, in
	// the order of their slots: a histogram's are in the order of the
	// classic buckets their values are in. It keeps its capacity like
	// Counts, and is empty for other series.
	Exemplars []Exemplar
}

// An Exemplar is a value recorded with the trace span it came from.
type Exemplar struct {
	TraceID [16]byte
	// SpanID is zero if the caller gave none.
	SpanID [8]byte
	// Uint is the value of a Counter's exemplar, the increment, and Value
	// the value of the others'.
	Uint  uint64
	Value float64
	// Time is when the exemplar was recorded, as a time since the registry
	// was created (see Series.Created).
	Time time.Duration
	// Bucket is the index of the classic bucket of a histogram's exemplar,
	// len(Family.Bounds) for the +Inf bucket, where every exemplar of a
	// histogram with native buckets only is.
	Bucket int
}

// A Bucket is a native histogram bucket: values above 2^((Key-1)*2^-Schema)
// up to 2^(Key*2^-Schema), as in Prometheus, and the observations it
// counted.
type Bucket struct {
	Key   int32
	Count uint64
}

// Downscale merges the buckets bs, sorted by key, in pairs into those of
// the schema one lower, in place, and returns them: each key k becomes
// ceil(k/2), as Prometheus merges buckets.
func Downscale(bs []Bucket) []Bucket {
	out := bs[:0]
	for _, b := range bs {
		b.Key = (b.Key + 1) >> 1
		if n := len(out); n > 0 && out[n-1].Key == b.Key {
			out[n-1].Count += b.Count
		} else {
			out = append(out, b)
		}
	}
	return out
}

// Collect runs the OnCollect functions of reg, a *notch.Registry, with
// ctx and visits each visible family and its series in scrape order.
// If ctx expires before collection starts, no hooks or visitor methods
// run. The caller can reuse f and s, including their slice buffers.
func Collect(ctx context.Context, reg any, v Visitor, f *Family, s *Series) {
	CollectUntil(ctx, reg, v, f, s, nil)
}

// A Visitor receives the families and series Collect reads. The values
// are reused for the next family or series, so they're only valid during
// the call. A Visitor must not scrape the registry.
type Visitor interface {
	Family(f *Family)
	Series(s *Series)
}

// EscapeUnderscores replaces each rune of name that is not valid in a
// classic Prometheus metric name (or label name when label is true) with
// an underscore. Classic names are returned unchanged without allocating.
func EscapeUnderscores(name string, label bool) string {
	clean := true
	for i, r := range name {
		if !isClassicRune(r, i, label) {
			clean = false
			break
		}
	}
	if clean {
		return name
	}
	b := make([]byte, 0, len(name))
	for i, r := range name {
		if isClassicRune(r, i, label) {
			b = append(b, byte(r))
		} else {
			b = append(b, '_')
		}
	}
	return string(b)
}

func isClassicRune(r rune, i int, label bool) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9' && i > 0 || r == ':' && !label
}
