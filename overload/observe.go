// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"maps"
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
// Observe isn't safe for concurrent use.
type observer struct {
	reader         registryReader
	nodes          []*node
	all            []*node // every node compile made
	now            time.Time
	explicitNow    bool
	readings       []Reading
	pos, neg       []link.Bucket
	accPos, accNeg []link.Bucket
	accTmp         []link.Bucket
	scratch        []float64
	scratchOne     []float64
}

// seriesSnap holds one series's baseline state for per-series delta
// computation.
type seriesSnap struct {
	created int64
	gen     uint64
	value   float64
	sum     float64
	count   float64
	les     []float64
	counts  []float64
	native  bool
	schema  int32
	zt      float64
	zero    uint64
	pos     []link.Bucket
	neg     []link.Bucket
}

// A node computes a signal. The nodes of Rate, Quantile and Mean keep
// per-series snapshots of their previous value, at baseAt, to compute the
// change from without aggregate dip corruption when a series expires.
type node struct {
	op         signalOp
	sel        *selector
	q          float64
	min        float64
	floor      float64
	num, den   *node
	fn         func() (float64, bool)
	seriesBase map[string]*seriesSnap
	// absent and prevAbsent remember the created timestamp of previously seen
	// series that disappeared (e.g. idle expiry or a temporary callback panic),
	// rotated at maxAbsentSeries so memory stays bounded without permanently
	// suppressing first-interval deltas of genuinely brand-new series.
	absent     map[string]int64
	prevAbsent map[string]int64
	peakSeries int
	gen        uint64
	baseAt     time.Time
	based      bool
}

const maxAbsentSeries = 4096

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
	if s.min < 0 || math.IsNaN(s.min) || math.IsInf(s.min, 0) {
		return nil, fmt.Errorf("%w: MinSamples %v", notch.ErrInvalid, s.min)
	}
	n := &node{op: s.op, q: s.q, min: s.min, floor: s.floor, fn: s.fn}
	o.all = append(o.all, n)
	switch s.op {
	case opFunc:
		if s.fn == nil {
			return nil, fmt.Errorf("%w: Func(nil)", notch.ErrInvalid)
		}
		return n, nil
	case opRatio, opInFlight:
		if s.floor < 0 || math.IsNaN(s.floor) || math.IsInf(s.floor, 0) {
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
	if s.op == opRate || s.op == opMean || s.op == opQuantile {
		n.seriesBase = map[string]*seriesSnap{}
	}
	n.sel = o.reader.selectSignal(s)
	return n, nil
}

// forget makes every node take a fresh base at the next observation, as at
// the first one, so that its rates, means and quantiles have no value then.
func (o *observer) forget() {
	for _, n := range o.all {
		n.based = false
		if len(n.seriesBase) > 0 {
			clear(n.seriesBase)
		}
		if len(n.absent) > 0 {
			clear(n.absent)
		}
		if len(n.prevAbsent) > 0 {
			clear(n.prevAbsent)
		}
	}
}

// ObserveContext reads the registry bounded by ctx and returns the readings
// of the heuristics in their order, the observation timestamp (capturing
// the post-wait read time when now is zero), and ok reporting whether the
// registry read completed before ctx expired. The slice is reused by the
// next call.
func (o *observer) ObserveContext(ctx context.Context, now time.Time) ([]Reading, time.Time, bool) {
	if !o.reader.read(ctx) {
		return nil, time.Time{}, false
	}
	o.explicitNow = !now.IsZero()
	if now.IsZero() {
		now = o.reader.readAt
	}
	o.now = now
	for i, n := range o.nodes {
		r := &o.readings[i]
		r.Value, r.Valid = o.eval(n)
		r.Hot = r.Valid && r.Value > r.Threshold
		r.Unresolved = !o.resolved(n)
	}
	return o.readings, now, true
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
	sel := n.sel
	cur := &sel.cur
	found := cur.found && n.fits()
	if n.op == opGauge {
		return finite(cur.value, found)
	}
	now := o.now
	if !o.explicitNow && !sel.readAt.IsZero() {
		now = sel.readAt
	}
	if !found {
		n.clearBase(now)
		return 0, false
	}
	if !n.based {
		n.rebase(sel, now)
		return 0, false
	}
	dt := now.Sub(n.baseAt).Seconds()
	if dt <= 0 {
		return 0, false
	}
	var v float64
	switch n.op {
	case opRate:
		var total float64
		for i := range sel.seriesLen {
			sd := &sel.series[i]
			snap := n.seriesBase[string(sd.key)]
			if snap == nil && n.wasAbsent(sd) {
				n.recordSnap(sd, n.gen)
				continue
			}
			d := sd.value
			if snap != nil && snap.created == sd.created && sd.value >= snap.value {
				d = sd.value - snap.value
			}
			total += d
		}
		v = total / dt
	case opMean:
		var dcTotal, dsTotal float64
		for i := range sel.seriesLen {
			sd := &sel.series[i]
			snap := n.seriesBase[string(sd.key)]
			if snap == nil && n.wasAbsent(sd) {
				n.recordSnap(sd, n.gen)
				continue
			}
			dc, ds := sd.count, sd.sum
			if snap != nil && snap.created == sd.created && sd.count >= snap.count {
				dc = sd.count - snap.count
				ds = sd.sum - snap.sum
			}
			dcTotal += dc
			dsTotal += ds
		}
		if dcTotal <= 0 || dcTotal < n.min {
			n.pruneVanished(sel)
			return 0, false
		}
		v = dsTotal / dcTotal
	case opQuantile:
		if sel.seriesLen > 0 && sel.series[0].native {
			var ok bool
			if v, ok = o.nativeQuantileSeries(n, sel); !ok {
				n.pruneVanished(sel)
				return 0, false
			}
			break
		}
		var ok bool
		if v, ok = o.classicQuantileSeries(n, sel); !ok {
			n.pruneVanished(sel)
			return 0, false
		}
	}
	n.rebase(sel, now)
	return finite(v, true)
}

func (o *observer) classicQuantileSeries(n *node, sel *selector) (float64, bool) {
	var les []float64
	var acc []float64
	for i := range sel.seriesLen {
		sd := &sel.series[i]
		if len(sd.les) < 2 || len(sd.counts) != len(sd.les) {
			continue
		}
		snap := n.seriesBase[string(sd.key)]
		if snap == nil && n.wasAbsent(sd) {
			n.recordSnap(sd, n.gen)
			continue
		}
		if les == nil {
			les = sd.les
			acc = o.scratch[:0]
			for range les {
				acc = append(acc, 0)
			}
			o.scratch = acc
		} else if !slices.Equal(les, sd.les) {
			continue
		}
		d := append(o.scratchOne[:0], sd.counts...)
		o.scratchOne = d
		if snap != nil && snap.created == sd.created && slices.Equal(sd.les, snap.les) {
			for j := range d {
				d[j] -= snap.counts[j]
				if d[j] < 0 {
					copy(d, sd.counts)
					break
				}
			}
		}
		for j := range acc {
			acc[j] += d[j]
		}
	}
	if len(les) < 2 {
		return 0, false
	}
	total := acc[len(acc)-1]
	if total <= 0 || total < n.min {
		return 0, false
	}
	return quantile(n.q, les, acc), true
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

func (n *node) markAbsent(k string, created int64) {
	if n.absent == nil {
		n.absent = map[string]int64{}
	} else if len(n.absent) >= maxAbsentSeries {
		n.prevAbsent = n.absent
		n.absent = map[string]int64{}
	}
	n.absent[k] = created
}

func (n *node) wasAbsent(sd *seriesData) bool {
	if len(n.absent) > 0 {
		if created, ok := n.absent[string(sd.key)]; ok {
			delete(n.absent, string(sd.key))
			return created == sd.created
		}
	}
	if len(n.prevAbsent) > 0 {
		if created, ok := n.prevAbsent[string(sd.key)]; ok {
			delete(n.prevAbsent, string(sd.key))
			return created == sd.created
		}
	}
	return false
}

// pruneVanished drops disappeared series from seriesBase when a window has
// too few samples to advance baseAt, keeping seriesBase bounded without
// disturbing active baselines.
func (n *node) pruneVanished(sel *selector) {
	if len(n.seriesBase) == 0 {
		return
	}
	n.gen++
	gen := n.gen
	for i := range sel.seriesLen {
		if snap := n.seriesBase[string(sel.series[i].key)]; snap != nil {
			snap.gen = gen
		}
	}
	for k, snap := range n.seriesBase {
		if snap.gen != gen {
			n.markAbsent(k, snap.created)
			delete(n.seriesBase, k)
		}
	}
	if n.peakSeries >= 64 && len(n.seriesBase) <= n.peakSeries/8 {
		m := make(map[string]*seriesSnap, len(n.seriesBase))
		maps.Copy(m, n.seriesBase)
		n.seriesBase = m
		n.peakSeries = len(m)
	}
}

func (n *node) clearBase(now time.Time) {
	if len(n.seriesBase) > 0 {
		for k, snap := range n.seriesBase {
			n.markAbsent(k, snap.created)
		}
		clear(n.seriesBase)
		if n.peakSeries >= 64 {
			n.seriesBase = map[string]*seriesSnap{}
			n.peakSeries = 0
		}
	}
	n.baseAt, n.based = now, true
}

func (n *node) recordSnap(sd *seriesData, gen uint64) {
	if len(n.absent) > 0 {
		delete(n.absent, string(sd.key))
	}
	if len(n.prevAbsent) > 0 {
		delete(n.prevAbsent, string(sd.key))
	}
	snap := n.seriesBase[string(sd.key)]
	if snap == nil {
		snap = &seriesSnap{}
		n.seriesBase[string(sd.key)] = snap
	}
	snap.created = sd.created
	snap.gen = gen
	snap.value = sd.value
	snap.sum = sd.sum
	snap.count = sd.count
	snap.native = sd.native
	snap.schema = sd.schema
	snap.zt = sd.zt
	snap.zero = sd.zero
	if n.op == opQuantile {
		snap.les = append(snap.les[:0], sd.les...)
		snap.counts = append(snap.counts[:0], sd.counts...)
		snap.pos = append(snap.pos[:0], sd.pos...)
		snap.neg = append(snap.neg[:0], sd.neg...)
	}
}

func (n *node) rebase(sel *selector, now time.Time) {
	n.gen++
	gen := n.gen
	for i := range sel.seriesLen {
		n.recordSnap(&sel.series[i], gen)
	}
	for k, snap := range n.seriesBase {
		if snap.gen != gen {
			n.markAbsent(k, snap.created)
			delete(n.seriesBase, k)
		}
	}
	if len(n.seriesBase) > n.peakSeries {
		n.peakSeries = len(n.seriesBase)
	} else if n.peakSeries >= 64 && len(n.seriesBase) <= n.peakSeries/8 {
		m := make(map[string]*seriesSnap, len(n.seriesBase))
		maps.Copy(m, n.seriesBase)
		n.seriesBase = m
		n.peakSeries = len(m)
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
