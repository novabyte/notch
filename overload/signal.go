// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// A Signal is a value a Throttle reads at each step: the value a function
// returns (Func), or a value read from the metrics of a registry, summed
// over the series of the family (see Where and WhereNot), or a combination
// of others (Ratio, InFlight).
//
// The name of a registry signal is that of the samples it reads, as
// Registry.AppendText writes them: a counter's or a gauge's name, a
// histogram's name for the histogram, or a histogram's name with _count,
// _sum or _bucket for its count, its sum or its cumulative bucket counts
// (Where with le selects one bucket). Rate, Quantile and Mean are computed
// from per-series changes since their previous value, so expiring or
// deleting one series in a vector does not inflate surviving series, and
// the first observation has no value for them. Series missing at one
// observation and present at the next start from zero.
//
// A throttle reads the registry signals of all its heuristics with one read
// of the registry per step, bounded by the step's interval, of only the
// families the signals name. The read runs the funcs and collectors that
// fill those families, such as the Go runtime's, but no OnCollect function:
// a family that a program updates in an OnCollect function has the value
// of the last scrape, so read such a value with a Func signal instead. A
// throttle whose signals are all funcs doesn't read the registry.
type Signal struct {
	op       signalOp
	name     string
	q        float64
	min      float64
	floor    float64
	where    []labelPair
	notWhere []labelPair
	args     []Signal
	fn       func() (float64, bool)
}

type signalOp uint8

const (
	opNone signalOp = iota
	opGauge
	opRate
	opQuantile
	opMean
	opRatio
	opInFlight
	opFunc
)

type labelPair struct {
	name, value string
}

func compareLabelPair(a, b labelPair) int {
	if c := cmp.Compare(a.name, b.name); c != 0 {
		return c
	}
	return cmp.Compare(a.value, b.value)
}

func canonicalizePairs(pairs []labelPair) []labelPair {
	slices.SortFunc(pairs, compareLabelPair)
	return slices.Compact(pairs)
}

// Func is the value fn returns at each step, if it reports one, for a
// signal the registry doesn't have, such as the length of a queue the
// server keeps. A value that isn't finite (NaN or ±Inf) is none. The
// throttle calls fn from the goroutine that steps it, once per step, and fn
// must not call the throttle's Step. Where, WhereNot, In and MinSamples
// don't apply to it.
func Func(fn func() (float64, bool)) Signal {
	return Signal{op: opFunc, fn: fn}
}

// Gauge is the current value of the samples named name: a gauge, any
// counter, or a histogram's _count, _sum or _bucket samples, but not a
// histogram itself (see Reading.Unresolved).
func Gauge(name string) Signal {
	return Signal{op: opGauge, name: name}
}

// Rate is the increase per second of the samples named name, such as a
// counter or a histogram's _count, since the previous observation, computed
// per series before summing. A per-series decrease or new Created timestamp
// is taken as a reset of that series only.
func Rate(name string) Signal {
	return Signal{op: opRate, name: name}
}

// Quantile is the q-quantile (0 <= q <= 1) of the observations the histogram
// name counted since the signal's previous value, interpolated within its
// buckets as Prometheus' histogram_quantile does. A histogram with native
// buckets (see notch.WithNativeBuckets) is read from those, interpolated
// exponentially within a bucket as Prometheus 3 does; otherwise its classic
// buckets are interpolated linearly, and observations above its highest
// bound count as that bound. The resolution of its buckets around a
// threshold limits how soon a heuristic sees the threshold crossed.
//
// It has no value until the histogram counted observations, so its window
// grows until it has some (see MinSamples). Of n observations, every
// quantile above 1 - 1/n would be the largest, which one slow request sets:
// Quantile reads those at the rank of the largest but one, so that among
// fewer than 1/(1-q) observations (100 for the 99th percentile) it takes
// two slow requests to raise a high quantile, not one. The maximum (q of 1)
// is still the largest.
func Quantile(name string, q float64) Signal {
	return Signal{op: opQuantile, name: name, q: q}
}

// Mean is the mean of the observations the histogram name counted since the
// signal's previous value, like Quantile.
func Mean(name string) Signal {
	return Signal{op: opMean, name: name}
}

// Ratio is num divided by den, with no value when den is 0, or when the
// ratio isn't finite.
func Ratio(num, den Signal) Signal {
	return Signal{op: opRatio, args: []Signal{num, den}}
}

// InFlight is the time requests spend in the server by Little's law: the
// value of the gauge inflight, the requests in progress, divided by the
// rate of completed, a counter or a histogram's _count of the requests that
// completed since the previous observation. It rises as soon as requests
// pile up, where a latency histogram counts them only once they complete.
// The count of a moment says little about a quiet server, so while at most
// floor requests are in flight it's scaled down by their share of floor,
// and 0 if none completed; while more are and none completed, it's +Inf,
// the only value that isn't finite a signal has. A negative floor is
// invalid.
func InFlight(inflight, completed string, floor int) Signal {
	return Signal{op: opInFlight, floor: float64(floor), args: []Signal{Gauge(inflight), Rate(completed)}}
}

// Where returns the signal of only the series with the given label values,
// the constant labels of a Tagged scope included. On a Ratio or InFlight,
// it applies to both of its signals.
func (s Signal) Where(labels notch.Labels) Signal {
	if len(labels) == 0 {
		return s
	}
	if s.op == opRatio || s.op == opInFlight {
		s.args = []Signal{s.args[0].Where(labels), s.args[1].Where(labels)}
		return s
	}
	where := slices.Clone(s.where)
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		where = append(where, labelPair{name, labels[name]})
	}
	s.where = canonicalizePairs(where)
	return s
}

// WhereNot returns the signal excluding any series that matches any of the
// given label name/value pairs. Multiple calls accumulate exclusions, so
// callers can exclude several values of the same label (for example,
// streaming routes or 5xx status codes). Unlike Where, a family that lacks
// an excluded label name is not rejected. On a Ratio or InFlight, it
// applies to both of its signals.
func (s Signal) WhereNot(labels notch.Labels) Signal {
	if len(labels) == 0 {
		return s
	}
	if s.op == opRatio || s.op == opInFlight {
		s.args = []Signal{s.args[0].WhereNot(labels), s.args[1].WhereNot(labels)}
		return s
	}
	notWhere := slices.Clone(s.notWhere)
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		notWhere = append(notWhere, labelPair{name, labels[name]})
	}
	s.notWhere = canonicalizePairs(notWhere)
	return s
}

// In binds s to the name prefix and constant labels of scope, allowing
// signals built from unprefixed metric names (such as HTTPThroughput) to
// read metrics registered in a Sub or Tagged scope. A nil or root scope
// returns s unchanged. On a Ratio or InFlight, it applies to both signals.
func (s Signal) In(scope *notch.Scope) Signal {
	if scope == nil || link.ScopeMeta == nil {
		return s
	}
	prefix, names, values := link.ScopeMeta(scope)
	if prefix == "" && len(names) == 0 {
		return s
	}
	return s.applyScope(prefix, names, values)
}

func (s Signal) applyScope(prefix string, names, values []string) Signal {
	if s.op == opFunc || s.op == opNone {
		return s
	}
	if s.op == opRatio || s.op == opInFlight {
		s.args = []Signal{
			s.args[0].applyScope(prefix, names, values),
			s.args[1].applyScope(prefix, names, values),
		}
		return s
	}
	if prefix != "" && s.name != "" {
		s.name = prefix + s.name
	}
	if len(names) > 0 {
		where := slices.Clone(s.where)
		for i, name := range names {
			where = append(where, labelPair{name, values[i]})
		}
		s.where = canonicalizePairs(where)
	}
	return s
}

// MinSamples returns a Quantile or Mean signal that has no value until the
// histogram counted n observations since its previous value: its window
// grows until it has them, so a few slow requests don't make a quiet server
// look overloaded, and a server with little traffic is judged over a longer
// time. A negative n is invalid.
func (s Signal) MinSamples(n int) Signal {
	s.min = float64(n)
	return s
}

// String describes the signal, as in quantile(0.99, latency_seconds).
func (s Signal) String() string {
	var b strings.Builder
	switch s.op {
	case opGauge:
		b.WriteString("gauge(")
	case opRate:
		b.WriteString("rate(")
	case opQuantile:
		fmt.Fprintf(&b, "quantile(%v, ", s.q)
	case opMean:
		b.WriteString("mean(")
	case opRatio:
		return "ratio(" + s.args[0].String() + ", " + s.args[1].String() + ")"
	case opInFlight:
		return fmt.Sprintf("inflight(%s, %s, %v)", s.args[0], s.args[1], s.floor)
	case opFunc:
		return "func"
	default:
		return "none"
	}
	b.WriteString(s.name)
	if len(s.where) > 0 || len(s.notWhere) > 0 {
		b.WriteByte('{')
		wrote := 0
		for _, p := range s.where {
			if wrote > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s=\"%s\"", p.name, escapeLabelValue(p.value))
			wrote++
		}
		for _, p := range s.notWhere {
			if wrote > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s!=\"%s\"", p.name, escapeLabelValue(p.value))
			wrote++
		}
		b.WriteByte('}')
	}
	b.WriteByte(')')
	return b.String()
}

// A Heuristic names a signal of possible overload, hot when the signal's
// value is above its threshold.
type Heuristic struct {
	Name      string
	Signal    Signal
	Threshold float64

	// Binary marks a signal that stays near 0 until requests queue, such
	// as the time requests wait for a resource: its value says whether the
	// server is overloaded, not how far it is from it, so a Throttle leaves
	// it out of the headroom that sets how fast it raises its limit. Within
	// a bottleneck Group, a step where only non-Binary heuristics are hot
	// while a Binary heuristic is known and cool means slow requests that
	// don't queue (see Report.Slow).
	Binary bool

	// Group identifies the bottleneck resource this heuristic measures
	// (such as "pool" or "cpu"). Binary gating applies per Group so that
	// unrelated resources' Binary signals do not veto one another. Empty
	// Group puts all ungrouped heuristics in one default group.
	Group string
}

// A Reading is the value of a heuristic at an observation. Valid is false
// when the signal had no value: its metrics weren't in the registry, it's
// the first observation of a signal that needs two, a histogram counted too
// few observations, its value wasn't finite, as after a NaN observation,
// or its Func reported none.
type Reading struct {
	Name  string
	Value float64
	// Threshold is the heuristic's Threshold, above which the reading is
	// hot.
	Threshold float64
	Valid     bool
	Hot       bool
	// Unresolved reports that the signal names a metric the registry
	// doesn't have, or has no series of, or label names the metric doesn't
	// have, as a misspelled name does, or a metric its type doesn't fit, as
	// Quantile of a gauge or Gauge of a histogram does: the heuristic can't
	// be hot until the metric is there.
	Unresolved bool
}

func escapeLabelValue(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}
