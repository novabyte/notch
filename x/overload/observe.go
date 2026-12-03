// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// A Signal is a value a Throttle reads at each step: the value a function
// returns (Func), or a value read from the metrics of a registry, summed
// over the series of the family (see Where), or a combination of others
// (Ratio, InFlight).
//
// The name of a registry signal is that of the samples it reads, as
// Registry.AppendText writes them: a counter's or a gauge's name, a
// histogram's name for the histogram, or a histogram's name with _count,
// _sum or _bucket for its count, its sum or its cumulative bucket counts
// (Where with le selects one bucket). Rate, Quantile and Mean are computed
// from the change since their previous value, so the first observation has
// none for them. Their samples that are missing from the registry at one
// observation and there at the next start from zero, as the series notch
// creates do.
//
// A throttle reads the registry signals of all its heuristics with one read
// of the registry per step, serialized with its scrapes, of only the
// families the signals name. The read runs the funcs and collectors that
// fill those families, such as the Go runtime's, but no OnCollect function:
// a family that a program updates in an OnCollect function has the value
// of the last scrape, so read such a value with a Func signal instead. A
// throttle whose signals are all funcs doesn't read the registry.
type Signal struct {
	op    signalOp
	name  string
	q     float64
	min   float64
	floor float64
	where []labelPair
	args  []Signal
	fn    func() (float64, bool)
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

// Func is the value fn returns at each step, if it reports one, for a
// signal the registry doesn't have, such as the length of a queue the
// server keeps. A value that isn't finite (NaN or ±Inf) is none. The
// throttle calls fn from the goroutine that steps it, once per step, and fn
// must not call the throttle's Step. Where and MinSamples don't apply to
// it.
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
// counter or a histogram's _count, since the previous observation, as for
// Gauge. A decrease is taken as a counter reset (and so is a series removed
// by idle expiry or deletion, which overestimates the rate once).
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
	if s.op == opRatio || s.op == opInFlight {
		s.args = []Signal{s.args[0].Where(labels), s.args[1].Where(labels)}
		return s
	}
	where := slices.Clone(s.where)
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		where = append(where, labelPair{name, labels[name]})
	}
	s.where = where
	return s
}

// MinSamples returns a Quantile or Mean signal that has no value until the
// histogram counted n observations since its previous value: its window
// grows until it has them, so a few slow requests don't make a quiet server
// look overloaded, and a server with little traffic is judged over a longer
// time.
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
	if len(s.where) > 0 {
		b.WriteByte('{')
		for i, p := range s.where {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s=\"%s\"", p.name, escapeLabelValue(p.value))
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
	// it out of the headroom that sets how fast it raises its limit. Once a
	// throttle has one, a step where only heuristics that aren't Binary are
	// hot means slow requests that don't queue (see Report.Slow).
	Binary bool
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
	reg      *notch.Registry
	nodes    []*node
	all      []*node // every node compile made
	sels     []*selector
	now      time.Time
	readings []Reading
	want     func(string) bool

	// family and series are the values link.Collect fills, and active
	// holds the selectors that read the family it's reading. merged, pos,
	// neg, scratch and num are scratch space.
	family   link.Family
	series   link.Series
	active   []*selector
	merged   []link.Bucket
	pos, neg []link.Bucket
	scratch  []float64
	num      []byte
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

// A selector collects the values its name selects from the series that
// match its labels. Its role, labels and le are set for the family
// link.CollectNamed is reading: labels holds the index in the family's
// label names of each label of where (-1 for le), and le, if not -1, is the
// bucket a _bucket selector's le selects. bound reports whether a family
// of the last observation had its name and labels.
type selector struct {
	name   string
	where  []labelPair
	cur    sample
	role   role
	labels []int
	le     int
	bound  bool
}

// A role is what a selector reads from the series of a family.
type role uint8

const (
	roleValue  role = iota + 1 // a counter's or a gauge's value
	roleHist                   // a histogram
	roleCount                  // a histogram's count
	roleSum                    // a histogram's sum
	roleBucket                 // a histogram's cumulative bucket counts
)

// A sample holds the values of a selector, summed over its series. les are
// the classic bucket bounds, +Inf last, and counts their cumulative counts.
// If native is set, the native buckets of the series are merged at the
// lowest schema among them: zero in the zero bucket, which spans ±zt, and
// the others in pos and neg, as in link.Series.
type sample struct {
	found  bool
	value  float64
	hist   bool
	les    []float64
	counts []float64
	sum    float64
	count  float64

	native   bool
	schema   int32
	zt       float64
	zero     uint64
	pos, neg []link.Bucket
}

// newObserver returns an observer of the heuristics hs in the metrics of
// reg. Heuristics need distinct, non-empty names.
func newObserver(reg *notch.Registry, hs ...Heuristic) (*observer, error) {
	o := &observer{reg: reg}
	o.want = o.wants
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
	for _, sel := range o.sels {
		if sel.name == s.name && slices.Equal(sel.where, s.where) {
			n.sel = sel
			return n, nil
		}
	}
	n.sel = &selector{name: s.name, where: s.where, labels: make([]int, 0, len(s.where))}
	o.sels = append(o.sels, n.sel)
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
	for _, s := range o.sels {
		s.cur.reset()
		s.bound = false
	}
	if len(o.sels) > 0 {
		link.CollectNamed(o.reg, o.want, (*visitor)(o), &o.family, &o.series)
		// Keep neither the last series nor the last family in memory.
		o.series.Ref, o.series.LabelValues = nil, nil
		o.family.LabelNames, o.family.Bounds = nil, nil
		o.active = o.active[:0]
	}
	o.now = now
	for i, n := range o.nodes {
		r := &o.readings[i]
		r.Value, r.Valid = o.eval(n)
		r.Hot = r.Valid && r.Value > r.Threshold
		r.Unresolved = !o.resolved(n)
	}
	return o.readings
}

// wants reports whether a selector may read the family name, for
// link.CollectNamed: whether its name is name, or a histogram's sample of
// name.
func (o *observer) wants(name string) bool {
	for _, s := range o.sels {
		switch rest, ok := cutName(s.name, name, false); {
		case !ok:
		case rest == "", rest == "_count", rest == "_sum", rest == "_bucket":
			return true
		}
	}
	return false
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

func (s *sample) reset() {
	*s = sample{les: s.les[:0], counts: s.counts[:0], pos: s.pos[:0], neg: s.neg[:0]}
}

// visitor is the observer as the link.Visitor of its reads.
type visitor observer

// Family picks the selectors that read the family f. See link.Visitor.
func (v *visitor) Family(f *link.Family) {
	o := (*observer)(v)
	o.active = o.active[:0]
	for _, s := range o.sels {
		if s.bind(f, &o.num) {
			s.bound = true
			o.active = append(o.active, s)
		}
	}
}

// Series adds the values of s to the selectors that match it. See
// link.Visitor.
func (v *visitor) Series(s *link.Series) {
	o := (*observer)(v)
	for _, sel := range o.active {
		if sel.matches(s.LabelValues) {
			o.add(sel, s)
		}
	}
}

// bind sets the role of s in the family f, and reports whether s reads it.
func (s *selector) bind(f *link.Family, num *[]byte) bool {
	rest, ok := cutName(s.name, f.Name, false)
	if !ok {
		return false
	}
	hist := f.Kind == link.Histogram
	switch {
	case rest == "" && hist:
		s.role = roleHist
	case rest == "":
		s.role = roleValue
	case !hist:
		return false
	case rest == "_count":
		s.role = roleCount
	case rest == "_sum":
		s.role = roleSum
	case rest == "_bucket":
		s.role = roleBucket
	default:
		return false
	}
	s.le = -1
	s.labels = s.labels[:0]
	for _, p := range s.where {
		i := labelIndex(f.LabelNames, p.name)
		if i < 0 {
			if s.role != roleBucket || p.name != "le" {
				return false
			}
			le := bucketIndex(f.Bounds, p.value, num)
			if le < 0 || s.le >= 0 && s.le != le {
				return false
			}
			s.le = le
		}
		s.labels = append(s.labels, i)
	}
	return true
}

func (s *selector) matches(values []string) bool {
	for i, j := range s.labels {
		if j >= 0 && (j >= len(values) || values[j] != s.where[i].value) {
			return false
		}
	}
	return true
}

func (o *observer) add(sel *selector, s *link.Series) {
	c := &sel.cur
	c.found = true
	switch sel.role {
	case roleValue:
		switch o.family.Kind {
		case link.Counter:
			c.value += float64(s.Uint)
		case link.IntGauge:
			c.value += float64(s.Int)
		default:
			c.value += s.Float
		}
	case roleCount:
		c.value += float64(s.Count)
	case roleSum:
		c.value += s.Sum
	case roleBucket:
		var n uint64
		for i, k := range s.Counts {
			n += k
			if sel.le < 0 || i == sel.le {
				c.value += float64(n)
			}
		}
	case roleHist:
		c.hist = true
		c.sum += s.Sum
		c.count += float64(s.Count)
		c.addClassic(o.family.Bounds, s.Counts)
		if o.family.Native {
			o.addNative(c, s)
		}
	}
}

// addClassic adds the bucket counts of a series, not cumulative, +Inf last,
// of a histogram with bounds to s.
func (s *sample) addClassic(bounds []float64, counts []uint64) {
	if len(s.les) == 0 {
		s.les = append(append(s.les, bounds...), math.Inf(1))
		for range s.les {
			s.counts = append(s.counts, 0)
		}
	}
	if len(counts) != len(s.les) {
		return
	}
	var n uint64
	for i, k := range counts {
		n += k
		s.counts[i] += float64(n)
	}
}

// addNative merges the native buckets of s into those of c, at the lower of
// their schemas.
func (o *observer) addNative(c *sample, s *link.Series) {
	if !c.native {
		c.native = true
		c.schema, c.zt, c.zero = s.Schema, s.ZeroThreshold, s.ZeroCount
		c.pos = append(c.pos, s.Positive...)
		c.neg = append(c.neg, s.Negative...)
		return
	}
	for c.schema > s.Schema {
		c.pos, c.neg = link.Downscale(c.pos), link.Downscale(c.neg)
		c.schema--
	}
	c.zt = max(c.zt, s.ZeroThreshold)
	c.zero += s.ZeroCount
	shift := s.Schema - c.schema
	c.pos, o.merged = mergeBuckets(o.merged[:0], c.pos, s.Positive, shift), c.pos
	c.neg, o.merged = mergeBuckets(o.merged[:0], c.neg, s.Negative, shift), c.neg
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
	if !n.based {
		n.rebase(cur, o.now)
		return 0, false
	}
	dt := o.now.Sub(n.baseAt).Seconds()
	if !found || dt <= 0 {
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

// nativeQuantile returns the quantile of n from the native buckets of cur,
// of the observations since the base of n. A base of a higher schema is
// merged down to cur's, which keeps its counts, and a cur of a higher schema
// is merged down to the base's to subtract it. If a count went down, which
// is a reset, the observations are all of cur's, at its schema.
func (o *observer) nativeQuantile(n *node, cur *sample) (float64, bool) {
	d := nativeBuckets{schema: cur.schema, zt: cur.zt, zero: float64(cur.zero), count: cur.count, sum: cur.sum, pos: cur.pos, neg: cur.neg}
	if b := &n.base; b.native {
		for b.schema > cur.schema {
			b.pos, b.neg = link.Downscale(b.pos), link.Downscale(b.neg)
			b.schema--
		}
		shift := cur.schema - b.schema
		o.pos = mergeBuckets(o.pos[:0], nil, cur.pos, shift)
		o.neg = mergeBuckets(o.neg[:0], nil, cur.neg, shift)
		if cur.count >= b.count && cur.zero >= b.zero && subtract(&o.pos, b.pos) && subtract(&o.neg, b.neg) {
			d = nativeBuckets{
				schema: b.schema, zt: cur.zt, zero: float64(cur.zero - b.zero),
				count: cur.count - b.count, sum: cur.sum - b.sum, pos: o.pos, neg: o.neg,
			}
		}
	}
	if d.count <= 0 || d.count < n.min {
		return 0, false
	}
	return d.quantile(n.q)
}

// nativeBuckets are the native buckets of count observations at schema:
// zero of them in the zero bucket, which spans ±zt, and the others in pos
// and neg, as in link.Series, but for NaN observations, which are in none.
type nativeBuckets struct {
	schema     int32
	zt, zero   float64
	count, sum float64
	pos, neg   []link.Bucket
}

// quantile returns the q-quantile of the observations of d as Prometheus'
// histogram_quantile does for native histograms since Prometheus 3.0. It
// finds the bucket of the rank q × count, counting from the highest bucket
// when q >= 0.5 unless the sum is NaN, then interpolates within it:
// exponentially, as if its observations were spread evenly over the
// buckets of a finer schema, or linearly in the zero bucket, whose bound
// toward a side without buckets is 0. A rank past the buckets, among NaN
// observations, has no value, where Prometheus returns NaN. A rank rankOf
// lowers to count - 1 counts from the lowest bucket, so that it lands at
// the top of the bucket of the largest observation but one, as for classic
// buckets, rather than at the bottom of the largest's.
func (d *nativeBuckets) quantile(q float64) (float64, bool) {
	total := len(d.neg) + 1 + len(d.pos)
	forward := q < 0.5 || math.IsNaN(d.sum)
	rank := q * d.count
	if r := rankOf(q, d.count); r < rank {
		forward, rank = true, r
	}
	if !forward {
		rank = (1 - q) * d.count
	}
	var seen, in float64
	at := -1
	for j := range total {
		i := j
		if !forward {
			i = total - 1 - j
		}
		c := d.bucket(i)
		if c == 0 {
			continue
		}
		seen += c
		at, in = i, c
		if seen >= rank {
			break
		}
	}
	if at < 0 {
		return 0, false
	}
	seen = min(seen, d.count)
	if seen < rank {
		return 0, false
	}
	if forward {
		rank -= seen - in
	} else {
		rank = seen - rank
	}
	f := rank / in
	nn := len(d.neg)
	w := math.Ldexp(1, -int(d.schema))
	switch {
	case at == nn:
		lo, hi := d.zeroBounds()
		return lo + (hi-lo)*f, true
	case at > nn:
		k := float64(d.pos[at-nn-1].Key)
		return math.Exp2((k - 1 + f) * w), true
	}
	k := float64(d.neg[nn-1-at].Key)
	return -math.Exp2((k - f) * w), true
}

// bucket returns the count of the bucket i in the order of their values:
// the negative buckets from the lowest value, the zero bucket, then the
// positive buckets.
func (d *nativeBuckets) bucket(i int) float64 {
	switch nn := len(d.neg); {
	case i < nn:
		return float64(d.neg[nn-1-i].Count)
	case i == nn:
		return d.zero
	}
	return float64(d.pos[i-len(d.neg)-1].Count)
}

func (d *nativeBuckets) zeroBounds() (float64, float64) {
	lo, hi := -d.zt, d.zt
	switch {
	case len(d.neg) == 0 && len(d.pos) > 0:
		lo = 0
	case len(d.pos) == 0 && len(d.neg) > 0:
		hi = 0
	}
	return lo, hi
}

// mergeBuckets appends the buckets a and b, sorted by key, to out, those of
// b merged down shift schemas first, and returns out. Each schema down maps
// the key k to ceil(k/2).
func mergeBuckets(out, a, b []link.Bucket, shift int32) []link.Bucket {
	i := 0
	for _, bk := range b {
		bk.Key = int32((int64(bk.Key) + 1<<shift - 1) >> shift)
		for i < len(a) && a[i].Key <= bk.Key {
			out = addBucket(out, a[i])
			i++
		}
		out = addBucket(out, bk)
	}
	for ; i < len(a); i++ {
		out = addBucket(out, a[i])
	}
	return out
}

func addBucket(bs []link.Bucket, b link.Bucket) []link.Bucket {
	if n := len(bs); n > 0 && bs[n-1].Key == b.Key {
		bs[n-1].Count += b.Count
		return bs
	}
	return append(bs, b)
}

// subtract subtracts the counts of base from those of the buckets *cur,
// both sorted by key, and drops the buckets left empty. It reports whether
// cur covered every count of base; if not, *cur is left partly subtracted.
func subtract(cur *[]link.Bucket, base []link.Bucket) bool {
	c := *cur
	i := 0
	for _, b := range base {
		for i < len(c) && c[i].Key < b.Key {
			i++
		}
		if b.Count == 0 {
			continue
		}
		if i == len(c) || c[i].Key != b.Key || c[i].Count < b.Count {
			return false
		}
		c[i].Count -= b.Count
	}
	*cur = slices.DeleteFunc(c, func(b link.Bucket) bool { return b.Count == 0 })
	return true
}

// cutName reports whether want starts with name as the text format writes
// it, and returns the rest of want. AppendText replaces the characters that
// classic names can't hold with underscores (see notch.WithUTF8Names), in
// label names if label is set.
func cutName(want, name string, label bool) (string, bool) {
	j := 0
	for i, r := range name {
		c := byte('_')
		if r < utf8.RuneSelf && classicChar(byte(r), i, label) {
			c = byte(r)
		}
		if j == len(want) || want[j] != c {
			return "", false
		}
		j++
	}
	return want[j:], true
}

func classicChar(c byte, i int, label bool) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= '0' && c <= '9' && i > 0 || c == ':' && !label
}

// labelIndex returns the index in names of the label name want, as the text
// format writes it, or -1.
func labelIndex(names []string, want string) int {
	for i, n := range names {
		if rest, ok := cutName(want, n, true); ok && rest == "" {
			return i
		}
	}
	return -1
}

// bucketIndex returns the index of the classic bucket whose le label the
// text format writes as le, len(bounds) for +Inf, or -1.
func bucketIndex(bounds []float64, le string, num *[]byte) int {
	if le == "+Inf" {
		return len(bounds)
	}
	for i, b := range bounds {
		*num = strconv.AppendFloat((*num)[:0], b, 'g', -1, 64)
		if string(*num) == le {
			return i
		}
	}
	return -1
}

func escapeLabelValue(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}
