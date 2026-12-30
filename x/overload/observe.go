// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// An observer computes the signals of heuristics: it calls the functions of
// Func signals, and adapts the metrics of a registry to the others. Each
// observation reads the families of the registry its signals name, and
// their series, through link.CollectNamed, as values rather than text to
// parse, in buffers it reuses, so it doesn't allocate once they've grown.
// It reads the metrics that are already there, such as the Go runtime's
// from collectors.RegisterGoRuntimeMetrics and the HTTP server's from
// httpmetrics, and keeps none of its own. Observe isn't safe for concurrent
// use.
type observer struct {
	reader   registryReader
	nodes    []*node
	all      []*node // every node compile made
	now      time.Time
	readings []Reading
	pos, neg []link.Bucket
	scratch  []float64
}

// A node computes a signal. The nodes of Rate, Quantile and Mean keep the
// samples of their previous value, at baseAt, to compute the change from.
type node struct {
	op       signalOp
	sel      *selector
	q        float64
	min      float64
	floor    float64
	num, den *node
	fn       func() (float64, bool)
	base     sample
	baseAt   time.Time
	based    bool
}

// newObserver returns an observer of the heuristics hs in the metrics of
// reg. Heuristics need distinct, non-empty names.
func newObserver(reg *notch.Registry, hs ...Heuristic) (*observer, error) {
	o := &observer{}
	o.reader.reg = reg
	o.reader.want = o.reader.wants
	seen := map[string]bool{}
	for _, h := range hs {
		if h.Name == "" || seen[h.Name] {
			return nil, fmt.Errorf("%w: heuristic name %q", notch.ErrInvalid, h.Name)
		}
		seen[h.Name] = true
		if math.IsNaN(h.Threshold) {
			return nil, fmt.Errorf("%w: heuristic %q threshold NaN", notch.ErrInvalid, h.Name)
		}
		n, err := o.compile(h.Signal)
		if err != nil {
			return nil, fmt.Errorf("heuristic %q: %w", h.Name, err)
		}
		o.nodes = append(o.nodes, n)
		o.readings = append(o.readings, Reading{Name: h.Name, Threshold: h.Threshold})
	}
	return o, nil
}

func (o *observer) compile(s Signal) (*node, error) {
	n := &node{op: s.op, q: s.q, min: s.min, floor: s.floor, fn: s.fn}
	o.all = append(o.all, n)
	switch s.op {
	case opFunc:
		if s.fn == nil {
			return nil, fmt.Errorf("%w: Func(nil)", notch.ErrInvalid)
		}
		return n, nil
	case opRatio, opInFlight:
		if s.floor < 0 {
			return nil, fmt.Errorf("%w: InFlight floor %v", notch.ErrInvalid, s.floor)
		}
		var err error
		if n.num, err = o.compile(s.args[0]); err != nil {
			return nil, err
		}
		if n.den, err = o.compile(s.args[1]); err != nil {
			return nil, err
		}
		return n, nil
	case opGauge, opRate, opQuantile, opMean:
	default:
		return nil, fmt.Errorf("%w: zero Signal", notch.ErrInvalid)
	}
	if s.name == "" {
		return nil, fmt.Errorf("%w: signal without a name", notch.ErrInvalid)
	}
	if s.op == opQuantile && !(s.q >= 0 && s.q <= 1) {
		return nil, fmt.Errorf("%w: quantile %v", notch.ErrInvalid, s.q)
	}
	n.sel = o.reader.selectSignal(s)
	return n, nil
}

// forget makes every node take a fresh base at the next observation, as at
// the first one, so that its rates, means and quantiles have no value then.
func (o *observer) forget() {
	for _, n := range o.all {
		n.based = false
	}
}

// Observe reads the registry and returns the readings of the heuristics,
// in their order, at now. The slice is reused by the next call.
func (o *observer) Observe(now time.Time) []Reading {
	o.reader.read()
	o.now = now
	for i, n := range o.nodes {
		r := &o.readings[i]
		r.Value, r.Valid = o.eval(n)
		r.Hot = r.Valid && r.Value > r.Threshold
		r.Unresolved = !o.resolved(n)
	}
	return o.readings
}

// resolved reports whether the selectors of n were bound at the last
// observation, to families that fit their signals.
func (o *observer) resolved(n *node) bool {
	switch n.op {
	case opRatio, opInFlight:
		return o.resolved(n.num) && o.resolved(n.den)
	case opFunc:
		return true
	}
	return n.sel.bound && n.fits()
}

// fits reports whether the samples the selector of n read at the last
// observation are of the kind its signal needs: a histogram for Quantile
// and Mean, and a counter's, a gauge's or a histogram's _count, _sum or
// _bucket samples for Gauge and Rate.
func (n *node) fits() bool {
	return (n.sel.role == roleHist) == (n.op == opQuantile || n.op == opMean)
}

// rankOf returns the rank of the q-quantile among n observations, q × n,
// but at most n - 1 for a q below 1 of at least 2 observations, so that
// the largest observation alone sets no quantile but the maximum.
func rankOf(q, n float64) float64 {
	if q < 1 && n >= 2 {
		return min(q*n, n-1)
	}
	return q * n
}

// eval returns the value of the signal of n, which is finite but for
// InFlight's +Inf. It's called once per observation, since it moves the
// base of the changes forward.
func (o *observer) eval(n *node) (float64, bool) {
	switch n.op {
	case opFunc:
		v, ok := n.fn()
		return finite(v, ok)
	case opRatio:
		a, okA := o.eval(n.num)
		b, okB := o.eval(n.den)
		if !okA || !okB || b == 0 {
			return 0, false
		}
		return finite(a/b, true)
	case opInFlight:
		a, okA := o.eval(n.num)
		b, okB := o.eval(n.den)
		switch {
		case !okA:
			return 0, false
		case a <= 0:
			return 0, true
		case !okB || b <= 0:
			if a <= n.floor {
				return 0, true
			}
			if !okB {
				return 0, false
			}
			return math.Inf(1), true
		}
		return a / b * min(1, a/n.floor), true
	}
	cur := &n.sel.cur
	found := cur.found && n.fits()
	if n.op == opGauge {
		return finite(cur.value, found)
	}
	if !found {
		var zero sample
		n.rebase(&zero, o.now)
		return 0, false
	}
	if !n.based {
		n.rebase(cur, o.now)
		return 0, false
	}
	dt := o.now.Sub(n.baseAt).Seconds()
	if dt <= 0 {
		return 0, false
	}
	base := &n.base
	var v float64
	switch n.op {
	case opRate:
		d := cur.value - base.value
		if d < 0 {
			d = cur.value
		}
		v = d / dt
	case opMean:
		dc, ds := cur.count-base.count, cur.sum-base.sum
		if dc < 0 {
			dc, ds = cur.count, cur.sum
		}
		if dc <= 0 || dc < n.min {
			return 0, false
		}
		v = ds / dc
	case opQuantile:
		if !cur.hist {
			return 0, false
		}
		if cur.native {
			var ok bool
			if v, ok = o.nativeQuantile(n, cur); !ok {
				return 0, false
			}
			break
		}
		if len(cur.les) < 2 {
			return 0, false
		}
		d := append(o.scratch[:0], cur.counts...)
		o.scratch = d
		if slices.Equal(cur.les, base.les) {
			for i := range d {
				d[i] -= base.counts[i]
				if d[i] < 0 {
					copy(d, cur.counts)
					break
				}
			}
		}
		total := d[len(d)-1]
		if total <= 0 || total < n.min {
			return 0, false
		}
		v = quantile(n.q, cur.les, d)
	}
	n.rebase(cur, o.now)
	return finite(v, true)
}

// finite returns v, ok, but no value for a v that isn't finite: a NaN, as
// the mean of a histogram that observed one, would make the throttle's
// limit NaN.
func finite(v float64, ok bool) (float64, bool) {
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func (n *node) rebase(cur *sample, now time.Time) {
	b := &n.base
	b.found, b.hist, b.native = cur.found, cur.hist, cur.native
	b.value, b.sum, b.count = cur.value, cur.sum, cur.count
	b.schema, b.zt, b.zero = cur.schema, cur.zt, cur.zero
	if n.op == opQuantile {
		b.les = append(b.les[:0], cur.les...)
		b.counts = append(b.counts[:0], cur.counts...)
		b.pos = append(b.pos[:0], cur.pos...)
		b.neg = append(b.neg[:0], cur.neg...)
	}
	n.baseAt, n.based = now, true
}

// quantile returns the q-quantile of the cumulative bucket counts cum with
// upper bounds les, the last +Inf, as Prometheus' histogram_quantile does,
// but at the rank of rankOf.
func quantile(q float64, les, cum []float64) float64 {
	last := len(les) - 1
	rank := rankOf(q, cum[last])
	i := 0
	for i < last && cum[i] < rank {
		i++
	}
	if i == last {
		return les[last-1]
	}
	lower, below := 0.0, 0.0
	if i > 0 {
		lower, below = les[i-1], cum[i-1]
	} else if les[0] <= 0 {
		return les[0]
	}
	in := cum[i] - below
	if in <= 0 {
		return lower
	}
	return lower + (les[i]-lower)*(rank-below)/in
}
