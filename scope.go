// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/novabyte/notch/internal/link"
)

// Labels are constant labels, by name.
type Labels map[string]string

// A Scope creates metrics with a name prefix and constant labels. Get the
// root scope from Registry.Scope, or from NewDiscard for metrics that go
// nowhere, then derive scopes with Sub and Tagged. Scopes are cheap,
// immutable and safe for concurrent use. A nil or zero *Scope creates
// nothing: its constructors return an error wrapping ErrInvalid, Sub and
// Tagged return it as it is, and OnCollect drops its function. Code whose
// scope is optional should use NewDiscard instead of nil.
//
// Every metric constructor validates its arguments and registers a metric
// family under the full name. Registering a name again with the same type,
// help, label names, buckets and options returns the existing family (and,
// for metrics without labels, the same series), so constructors are
// idempotent; any difference is an ErrConflict. The same family can be
// registered from scopes whose constant labels have different values, but
// its label names must be the same, in the same order: the constant ones
// first, sorted, then the variable ones, so the same names split another
// way between constant and variable labels are an ErrConflict. The scopes
// of NewDiscard compare registrations as a registry does (see NewDiscard).
// A family's series caps (see WithMaxSeries) count the series of every
// scope it's registered from together.
//
// Registration takes the registry's lock and allocates, so create metrics
// once, such as in a constructor, and keep the handles and Vecs they
// return, rather than create them for each request or event; With on a
// kept Vec doesn't allocate for an existing series.
type Scope struct {
	reg    *Registry
	prefix string
	names  []string // constant label names, sorted
	values []string // constant label values, by name
}

// OnCollect registers fn to run at the start of every full scrape of the
// registry s creates metrics in, before any metric is read, so it can
// update gauges or other metrics from a source that is expensive to read
// more often. fn gets the context of the scrape: an HTTP scrape's request
// context, the context of an otlp export, or context.Background() for
// AppendText and WriteTo. Full scrapes serialize OnCollect calls, so fn
// never runs concurrently with itself or another full scrape's functions,
// without blocking named collection. fn must not scrape the registry.
//
// A scope from NewDiscard, and scopes derived from it, drop fn, and so
// does a nil or zero scope. OnCollect returns a function that removes fn:
// scrapes that start after it returns don't call fn, though one already
// running may still call it once. Calling it again does nothing.
func (s *Scope) OnCollect(fn func(context.Context)) (remove func()) {
	if !s.valid() {
		return noRemove
	}
	return s.reg.onCollect(fn)
}

// valid reports whether s creates metrics: whether it's neither nil nor
// the zero Scope.
func (s *Scope) valid() bool {
	return s != nil && s.reg != nil
}

// Sub returns a scope whose metric names are prefixed with name and an
// underscore. Names are validated when metrics are created. On a nil or
// zero scope, it returns the scope as it is.
func (s *Scope) Sub(name string) *Scope {
	if name == "" || !s.valid() {
		return s
	}
	return &Scope{reg: s.reg, prefix: s.prefix + name + "_", names: s.names, values: s.values}
}

// Tagged returns a scope that adds labels to every metric it creates. A
// label already set on s is overridden. Label names are validated when
// metrics are created. On a nil or zero scope, it returns the scope as it
// is.
func (s *Scope) Tagged(labels Labels) *Scope {
	if !s.valid() || len(labels) == 0 {
		return s
	}
	merged := make(map[string]string, len(s.names)+len(labels))
	for i, name := range s.names {
		merged[name] = s.values[i]
	}
	maps.Copy(merged, labels)
	names := slices.Sorted(maps.Keys(merged))
	values := make([]string, len(names))
	for i, name := range names {
		values[i] = merged[name]
	}
	values, _ = validValues(values)
	return &Scope{reg: s.reg, prefix: s.prefix, names: names, values: values}
}

// key identifies the scope, for collectors registered once per scope. Each
// part is prefixed with its length, so parts that hold the separator don't
// make two scopes alike.
func (s *Scope) key(collector string) string {
	b := appendKeyPart(nil, collector)
	b = appendKeyPart(b, s.prefix)
	for i, name := range s.names {
		b = appendKeyPart(b, name)
		b = appendKeyPart(b, s.values[i])
	}
	return string(b)
}

func appendKeyPart(b []byte, part string) []byte {
	b = strconv.AppendInt(b, int64(len(part)), 10)
	b = append(b, ':')
	return append(b, part...)
}

// desc validates a registration and returns its desc.
func (s *Scope) desc(name, help string, k kind, labelNames []string, bounds []float64, opts []Option) (*desc, error) {
	full := s.prefix + name
	if valid := validMetricName(full) || s.reg.utf8 && validUTF8Name(full); !valid {
		return nil, fmt.Errorf("%w: metric name %q", ErrInvalid, full)
	}
	switch {
	case k.isCounter():
		if !strings.HasSuffix(full, "_total") {
			return nil, fmt.Errorf("%w: counter name %q must end in _total", ErrInvalid, full)
		}
		if full == "_total" {
			// OpenMetrics would write the family without a name.
			return nil, fmt.Errorf("%w: counter name %q needs a name before _total", ErrInvalid, full)
		}
	case k == kindHistogram:
		var err error
		if bounds, err = checkBounds(bounds); err != nil {
			return nil, fmt.Errorf("%w (%q)", err, full)
		}
	}
	names := append(slices.Clip(s.names), labelNames...)
	if err := checkLabelNames(names, k, s.reg.utf8); err != nil {
		return nil, fmt.Errorf("%w (%q)", err, full)
	}
	o, err := applyOptions(opts, k, len(labelNames) > 0, s.reg.defaultMaxSeries)
	if err != nil {
		return nil, fmt.Errorf("%w (%q)", err, full)
	}
	if err := checkUnit(full, o.unit, k); err != nil {
		return nil, err
	}
	return &desc{name: full, help: help, kind: k, labelNames: names, consts: len(s.names), bounds: bounds, options: o}, nil
}

// family validates a registration and returns its family.
func (s *Scope) family(name, help string, k kind, labelNames []string, bounds []float64, opts []Option) (*family, error) {
	if !s.valid() {
		return nil, errNilScope
	}
	d, err := s.desc(name, help, k, labelNames, bounds, opts)
	if err != nil {
		return nil, err
	}
	fams, err := s.reg.register([]*desc{d})
	if err != nil {
		return nil, err
	}
	return fams[0], nil
}

// series returns the series of f with the scope's constant label values,
// the only one if f has no variable labels. fn is stored in a created
// series, and isNew reports whether this call created it.
func (s *Scope) series(f *family, fn func(context.Context) float64) (ser *series, isNew bool) {
	return f.get(f.hashConst(s.values), s.values, nil, fn, false)
}

// collector is a collector added to a registry (see addCollector).
type collector struct {
	owner any
	state any
	hook  *hook
	// owned holds the series without variable labels the collector's
	// registration created, and views the families with variable labels
	// it registered, seen through its scopes.
	owned []*series
	views []view
	// families are the names of the families it registered.
	families []string

	// mu serializes updates against removal; closed prevents a concurrent
	// update from resurrecting series after removeCollector resets views.
	mu     sync.Mutex
	closed atomic.Bool
}

// addCollector adds the collector name to the registry once per scope,
// and returns a function that removes it. See link.AddCollector.
func (s *Scope) addCollector(name string, owner any, build func(link.Registrar) (func(), error)) (func(), error) {
	r := s.reg
	if r.discard {
		return noRemove, nil
	}
	key := s.key(name)
	r.addMu.Lock()
	defer r.addMu.Unlock()
	if c, ok := r.collectors[key]; ok {
		if c.owner != owner {
			return nil, fmt.Errorf("%w: collector %q in the scope belongs to another %T", ErrConflict, name, c.owner)
		}
		return func() { r.removeCollector(key, c) }, nil
	}
	c := &collector{owner: owner}
	// If build or update fails or panics, the collector isn't added, so
	// it doesn't keep the series it created, which a retry wouldn't own.
	added := false
	defer func() {
		if !added {
			c.drop()
		}
	}()
	update, err := build(func(ms []link.Metric) ([]any, error) {
		return s.register(ms, c)
	})
	if err != nil {
		return nil, err
	}
	if update != nil {
		update()
	}
	for _, ser := range c.owned {
		ser.set(flagHidden, false)
	}
	added = true
	r.collectors[key] = c
	if update != nil {
		c.hook = &hook{
			update: func() {
				c.runUpdate(update)
			},
			families: c.families,
		}
		r.mu.Lock()
		r.hooks = append(r.hooks, c.hook)
		r.mu.Unlock()
	}
	return func() { r.removeCollector(key, c) }, nil
}

// extendCollector adds or incrementally extends a collector in scope. See
// link.ExtendCollector.
func (s *Scope) extendCollector(name string, build func(any, link.Registrar) (any, func(), error)) error {
	r := s.reg
	if r.discard {
		return nil
	}
	key := s.key(name)
	r.addMu.Lock()
	defer r.addMu.Unlock()
	c, exists := r.collectors[key]
	if !exists {
		c = &collector{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prevOwned, prevViews, prevFams := len(c.owned), len(c.views), len(c.families)
	added := false
	defer func() {
		if !added {
			for _, ser := range c.owned[prevOwned:] {
				ser.fam.deleteOwn(ser)
			}
			c.owned = c.owned[:prevOwned]
			c.views = c.views[:prevViews]
			c.families = c.families[:prevFams]
		}
	}()
	state, update, err := build(c.state, func(ms []link.Metric) ([]any, error) {
		return s.register(ms, c)
	})
	if err != nil {
		return err
	}
	c.state = state
	if exists && len(c.owned) == prevOwned && len(c.views) == prevViews {
		added = true
		return nil
	}
	if update != nil {
		update()
	}
	for _, ser := range c.owned[prevOwned:] {
		ser.set(flagHidden, false)
	}
	added = true
	if !exists {
		r.collectors[key] = c
		if update != nil {
			c.hook = &hook{
				update: func() {
					c.runUpdate(update)
				},
				families: slices.Clone(c.families),
			}
			r.mu.Lock()
			r.hooks = append(r.hooks, c.hook)
			r.mu.Unlock()
		}
		return nil
	}
	if update != nil {
		newHook := &hook{
			update: func() {
				c.runUpdate(update)
			},
			families: slices.Clone(c.families),
		}
		r.mu.Lock()
		if c.hook == nil {
			r.hooks = append(r.hooks, newHook)
		} else if i := slices.Index(r.hooks, c.hook); i >= 0 {
			next := slices.Clone(r.hooks)
			next[i] = newHook
			r.hooks = next
		} else {
			r.hooks = append(r.hooks, newHook)
		}
		c.hook = newHook
		r.mu.Unlock()
	}
	return nil
}

func (c *collector) runUpdate(update func()) {
	c.mu.Lock()
	defer func() {
		c.mu.Unlock()
		if c.closed.Load() {
			c.tryDeleteAll()
		}
	}()
	if c.closed.Load() {
		c.deleteAll()
		return
	}
	update()
}

func (c *collector) deleteAll() {
	for _, ser := range c.owned {
		ser.fam.deleteOwn(ser)
	}
	for i := range c.views {
		c.views[i].reset()
	}
	c.owned = nil
	c.views = nil
}

func (c *collector) tryDeleteAll() {
	if c.mu.TryLock() {
		c.deleteAll()
		c.mu.Unlock()
	}
}

// drop deletes the series of a collector that wasn't added, which are
// still hidden, and the series of its views. The caller holds the
// registry's addMu.
func (c *collector) drop() {
	c.deleteAll()
	c.owner = nil
	c.hook = nil
	c.families = nil
}

// removeCollector removes the collector c added under key, if it's still
// there: it drops its update and deletes the series it created, after
// which its scope can add it again.
func (r *Registry) removeCollector(key string, c *collector) {
	r.addMu.Lock()
	defer r.addMu.Unlock()
	if r.collectors[key] != c {
		return
	}
	delete(r.collectors, key)
	hook := c.hook
	c.owner = nil
	c.hook = nil
	c.families = nil
	c.closed.Store(true)
	if hook != nil {
		r.removeHook(hook)
	}
	c.tryDeleteAll()
}

func linkKind(lk link.Kind, allowIntGauge bool) (kind, bool) {
	switch lk {
	case link.Counter:
		return kindCounter, true
	case link.FloatCounter:
		return kindFloatCounter, true
	case link.Gauge:
		return kindGauge, true
	case link.IntGauge:
		if allowIntGauge {
			return kindIntGauge, true
		}
	case link.Histogram:
		return kindHistogram, true
	}
	return 0, false
}

func handleOf(ser *series) any {
	switch ser.fam.kind {
	case kindCounter:
		return ser.counter()
	case kindFloatCounter:
		return ser.floatCounter()
	case kindGauge:
		return ser.gauge()
	case kindIntGauge:
		return ser.intGauge()
	default:
		return ser.histogram()
	}
}

// register registers the metrics of collector c all at once, and returns
// their series. The series it creates are hidden from scrapes, and
// appended to c.owned; the views of the families with variable labels
// are appended to c.views. See link.Registrar.
func (s *Scope) register(ms []link.Metric, c *collector) ([]any, error) {
	ds := make([]*desc, len(ms))
	scopes := make([]*Scope, len(ms))
	for i, m := range ms {
		sc := s
		if len(m.Labels) > 0 {
			for _, name := range slices.Sorted(maps.Keys(m.Labels)) {
				if slices.Contains(s.names, name) {
					return nil, fmt.Errorf("%w: label %q of %q is a constant label of the scope", ErrConflict, name, s.prefix+m.Name)
				}
			}
			sc = s.Tagged(m.Labels)
		}
		k, ok := linkKind(m.Kind, false)
		if !ok {
			return nil, fmt.Errorf("%w: metric kind %d of %q", ErrInvalid, m.Kind, s.prefix+m.Name)
		}
		// Collectors replace the values of their series with load and
		// set, which need them unstriped.
		opts := []Option{WithoutStripes(), WithUnit(m.Unit)}
		if len(m.LabelNames) > 0 {
			opts = append(opts, WithMaxSeries(0))
		}
		d, err := sc.desc(m.Name, m.Help, k, m.LabelNames, m.Bounds, opts)
		if err != nil {
			return nil, err
		}
		d.collector = true
		d.noStart = m.NoStart
		ds[i], scopes[i] = d, sc
	}
	fams, err := s.reg.register(ds)
	if err != nil {
		return nil, err
	}
	out := make([]any, len(fams))
	for i, f := range fams {
		if !slices.Contains(c.families, f.name) {
			c.families = append(c.families, f.name)
		}
		if len(ms[i].LabelNames) > 0 {
			v := newView(f, scopes[i].values)
			c.views = append(c.views, v)
			out[i] = vecOf(v)
			continue
		}
		ser, isNew := f.getHidden(f.hashConst(scopes[i].values), scopes[i].values)
		if isNew {
			c.owned = append(c.owned, ser)
			// Scrapes leave the series out until it's shown, so nothing
			// reads created yet. The start is a wall clock time, converted
			// with wallBase alone, so scrapes write it exactly rather
			// than off by the time between two readings of the clocks.
			if start := ms[i].Start; !start.IsZero() && !ms[i].NoStart {
				ser.created = min(ser.created, start.UnixNano()-s.reg.wallBase())
			}
		}
		out[i] = handleOf(ser)
	}
	return out, nil
}

// vecOf returns the Vec of the family of v.
func vecOf(v view) any {
	switch v.fam.kind {
	case kindCounter:
		return &CounterVec{v: v}
	case kindFloatCounter:
		return &FloatCounterVec{v: v}
	case kindGauge:
		return &GaugeVec{v: v}
	case kindIntGauge:
		return &IntGaugeVec{v: v}
	default: // registerAll and register accept no other kind
		return &HistogramVec{v: v}
	}
}

// registerAll registers the metrics specs all at once, as the constructors
// would one at a time, and returns their handles. See link.Register.
func (s *Scope) registerAll(specs []link.Spec) ([]any, error) {
	ds := make([]*desc, len(specs))
	for i, sp := range specs {
		k, ok := linkKind(sp.Kind, true)
		if !ok {
			return nil, fmt.Errorf("%w: metric kind %d of %q", ErrInvalid, sp.Kind, s.prefix+sp.Name)
		}
		opts := make([]Option, len(sp.Options))
		for j, o := range sp.Options {
			if o == nil {
				continue
			}
			opt, ok := o.(Option)
			if !ok {
				return nil, fmt.Errorf("%w: option %T for %q is not a notch.Option", ErrInvalid, o, s.prefix+sp.Name)
			}
			opts[j] = opt
		}
		d, err := s.desc(sp.Name, sp.Help, k, sp.LabelNames, sp.Bounds, opts)
		if err != nil {
			return nil, err
		}
		ds[i] = d
	}
	fams, err := s.reg.register(ds)
	if err != nil {
		return nil, err
	}
	out := make([]any, len(fams))
	for i, f := range fams {
		if len(specs[i].LabelNames) > 0 || specs[i].Vec {
			v := newView(f, s.values)
			if s.reg.discard {
				v.discard = s.reg.discardSeries(f)
			}
			out[i] = vecOf(v)
			continue
		}
		ser, _ := s.series(f, nil)
		out[i] = handleOf(ser)
	}
	return out, nil
}

// checkBounds validates histogram bucket upper bounds and returns a copy
// without a trailing +Inf, which is implicit.
func checkBounds(bounds []float64) ([]float64, error) {
	if n := len(bounds); n > 0 && math.IsInf(bounds[n-1], 1) {
		bounds = bounds[:n-1]
	}
	for i, b := range bounds {
		if math.IsNaN(b) || math.IsInf(b, 0) {
			return nil, fmt.Errorf("%w: bucket bound %v", ErrInvalid, b)
		}
		if i > 0 && b <= bounds[i-1] {
			return nil, fmt.Errorf("%w: bucket bounds must increase, %v follows %v", ErrInvalid, b, bounds[i-1])
		}
	}
	return slices.Clone(bounds), nil
}

// fixed returns the series of a family without variable labels.
func (s *Scope) fixed(name, help string, k kind, bounds []float64, opts []Option) (*series, error) {
	f, err := s.family(name, help, k, nil, bounds, opts)
	if err != nil {
		return nil, err
	}
	ser, _ := s.series(f, nil)
	return ser, nil
}

// labeled returns the view of a family with variable labels.
func (s *Scope) labeled(name, help string, k kind, labelNames []string, bounds []float64, opts []Option) (view, error) {
	if !s.valid() {
		return view{}, errNilScope
	}
	if len(labelNames) == 0 {
		return view{}, fmt.Errorf("%w: %q needs label names; use the non-Vec constructor", ErrInvalid, s.prefix+name)
	}
	f, err := s.family(name, help, k, labelNames, bounds, opts)
	if err != nil {
		return view{}, err
	}
	v := newView(f, s.values)
	if s.reg.discard {
		v.discard = s.reg.discardSeries(f)
	}
	return v, nil
}

// function registers a CounterFunc or GaugeFunc.
func (s *Scope) function(name, help string, k kind, fn func(context.Context) float64, opts []Option) (func(), error) {
	switch {
	case !s.valid():
		return nil, errNilScope
	case fn == nil:
		return nil, fmt.Errorf("%w: nil func for %q", ErrInvalid, s.prefix+name)
	}
	f, err := s.family(name, help, k, nil, nil, opts)
	if err != nil {
		return nil, err
	}
	if s.reg.discard {
		// A scope of NewDiscard never calls fn, so it doesn't keep it: the
		// series only marks the labels as taken.
		fn = nil
	}
	ser, isNew := s.series(f, fn)
	if !isNew {
		return nil, fmt.Errorf("%w: %q already has a func for labels %q", ErrConflict, f.name, s.values)
	}
	return func() {
		if ser.extra != nil && ser.extra.more != nil {
			ser.extra.more.fn.Store(nil)
		}
		f.deleteOwn(ser)
	}, nil
}

// Counter returns the counter name, which must end in _total.
func (s *Scope) Counter(name, help string, opts ...Option) (*Counter, error) {
	ser, err := s.fixed(name, help, kindCounter, nil, opts)
	if err != nil {
		return nil, err
	}
	return ser.counter(), nil
}

// CounterVec returns the counter family name, which must end in _total,
// with the variable labels labelNames.
func (s *Scope) CounterVec(name, help string, labelNames []string, opts ...Option) (*CounterVec, error) {
	v, err := s.labeled(name, help, kindCounter, labelNames, nil, opts)
	if err != nil {
		return nil, err
	}
	return &CounterVec{v: v}, nil
}

// FloatCounter returns the float counter name, which must end in _total.
func (s *Scope) FloatCounter(name, help string, opts ...Option) (*FloatCounter, error) {
	ser, err := s.fixed(name, help, kindFloatCounter, nil, opts)
	if err != nil {
		return nil, err
	}
	return ser.floatCounter(), nil
}

// FloatCounterVec returns the float counter family name, which must end in
// _total, with the variable labels labelNames.
func (s *Scope) FloatCounterVec(name, help string, labelNames []string, opts ...Option) (*FloatCounterVec, error) {
	v, err := s.labeled(name, help, kindFloatCounter, labelNames, nil, opts)
	if err != nil {
		return nil, err
	}
	return &FloatCounterVec{v: v}, nil
}

// Gauge returns the gauge name.
func (s *Scope) Gauge(name, help string, opts ...Option) (*Gauge, error) {
	ser, err := s.fixed(name, help, kindGauge, nil, opts)
	if err != nil {
		return nil, err
	}
	return ser.gauge(), nil
}

// GaugeVec returns the gauge family name with the variable labels
// labelNames.
func (s *Scope) GaugeVec(name, help string, labelNames []string, opts ...Option) (*GaugeVec, error) {
	v, err := s.labeled(name, help, kindGauge, labelNames, nil, opts)
	if err != nil {
		return nil, err
	}
	return &GaugeVec{v: v}, nil
}

// IntGauge returns the int gauge name. WithStripes with any count but 1 is
// an ErrInvalid.
func (s *Scope) IntGauge(name, help string, opts ...Option) (*IntGauge, error) {
	ser, err := s.fixed(name, help, kindIntGauge, nil, opts)
	if err != nil {
		return nil, err
	}
	return ser.intGauge(), nil
}

// IntGaugeVec returns the int gauge family name with the variable labels
// labelNames. WithStripes with any count but 1 is an ErrInvalid.
func (s *Scope) IntGaugeVec(name, help string, labelNames []string, opts ...Option) (*IntGaugeVec, error) {
	v, err := s.labeled(name, help, kindIntGauge, labelNames, nil, opts)
	if err != nil {
		return nil, err
	}
	return &IntGaugeVec{v: v}, nil
}

// Histogram returns the histogram name with the bucket upper bounds
// bounds, which must increase. A +Inf bucket is always added. With nil or
// empty bounds, the histogram has only that bucket, its sum and its count,
// unless it has native buckets (see WithNativeBuckets), which are then
// its only buckets.
func (s *Scope) Histogram(name, help string, bounds []float64, opts ...Option) (*Histogram, error) {
	ser, err := s.fixed(name, help, kindHistogram, bounds, opts)
	if err != nil {
		return nil, err
	}
	return ser.histogram(), nil
}

// HistogramVec returns the histogram family name with the variable labels
// labelNames and the bucket upper bounds bounds (see Histogram).
func (s *Scope) HistogramVec(name, help string, labelNames []string, bounds []float64, opts ...Option) (*HistogramVec, error) {
	v, err := s.labeled(name, help, kindHistogram, labelNames, bounds, opts)
	if err != nil {
		return nil, err
	}
	return &HistogramVec{v: v}, nil
}

// CounterFunc registers the counter name, which must end in _total, whose
// value fn returns on each scrape. fn must return a non-negative, non-NaN
// value that never decreases, must be safe to call concurrently with the
// code that changes its source, and must not scrape the registry. Negative
// or NaN return values are omitted and counted as invalid samples.
// WithUnit is the only option that applies to funcs.
//
// Registering another func for the same full name (with the scope's
// prefix) and constant label values is an ErrConflict until the first is
// unregistered: unregister removes the func and its series, after which
// they can be registered again, for example by a component rebuilt at
// runtime. The family stays registered, so a new func needs the same help
// and unit. Calling unregister again does nothing, and it doesn't wait for
// scrapes: one that started before it returned may still call the removed
// func once. On error, unregister is nil.
func (s *Scope) CounterFunc(name, help string, fn func(context.Context) float64, opts ...Option) (unregister func(), err error) {
	return s.function(name, help, kindCounterFunc, fn, opts)
}

// GaugeFunc registers the gauge name, whose value fn returns on each
// scrape. fn must be safe to call concurrently with the code that changes
// its source, and must not scrape the registry. WithUnit is the only
// option that applies to funcs. Registering another func for the same
// full name and constant label values is an ErrConflict until the first
// is unregistered, as for CounterFunc.
func (s *Scope) GaugeFunc(name, help string, fn func(context.Context) float64, opts ...Option) (unregister func(), err error) {
	return s.function(name, help, kindGaugeFunc, fn, opts)
}

func arityError(name string, want, got int) error {
	return fmt.Errorf("%w: %q takes %d label values, got %d", ErrInvalid, name, want, got)
}
