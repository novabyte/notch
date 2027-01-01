// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

// Values receives the values of the series of a CounterVecFunc or
// GaugeVecFunc at the start of a scrape. The function borrows Values
// only for the duration of the call. It may call Set from several
// goroutines but must wait for them to finish before returning. Do not
// retain Values: a later scrape may reuse it, so a late Set could write
// to that scrape.
type Values struct {
	vf *vecFunc
}

// Set sets the value of the series with the variable label values
// labelValues, creating the series if needed, and reports whether it did.
// It panics if the number of label values doesn't match the family's
// variable labels (matching Vec.With). It returns false if the family's
// series with those label values belongs to another func, if the func
// isn't running, or (for CounterVecFunc) if value is negative or NaN.
// Set doesn't allocate for an existing series with valid UTF-8 label
// values.
func (v *Values) Set(value float64, labelValues ...string) bool {
	vf := v.vf
	f := vf.v.fam
	if want := len(f.labelNames) - len(vf.v.cv); len(labelValues) != want {
		panic(arityError(f.name, want, len(labelValues)))
	}
	if f.kind == kindCounterFunc && (value < 0 || math.IsNaN(value)) {
		f.reg.invalidSamples.Add(1)
		return false
	}
	// A Values kept past its call, or used from several goroutines, must
	// not write cells while another goroutine reads or writes them.
	vf.setMu.Lock()
	defer vf.setMu.Unlock()
	if !vf.running {
		return false
	}
	vv, _ := validValues(labelValues)
	h := hashMore(f.reg.seed, vf.v.hash, vv)
	s := f.index.lookup(h, vf.v.cv, vv)
	if s != nil {
		if _, ok := vf.cells[s]; !ok {
			return false
		}
	} else {
		var isNew bool
		if s, isNew = f.get(h, vf.v.cv, vv, nil, false); !isNew {
			if _, ok := vf.cells[s]; !ok {
				return false
			}
		} else {
			vf.cells[s] = vf.gen
			if len(vf.cells) > vf.cellsPeak {
				vf.cellsPeak = len(vf.cells)
			}
		}
	}
	s.bits.Store(math.Float64bits(value))
	vf.cells[s] = vf.gen
	return true
}

// vecFunc is a CounterVecFunc or GaugeVecFunc registered through a scope.
type vecFunc struct {
	v      view
	fn     func(context.Context, *Values)
	values Values
	// closed is set once the func is unregistered. Then whoever holds mu
	// next deletes its series: the unregistration, or the scrape that was
	// running fn, so the unregistration doesn't wait for fn.
	closed atomic.Bool

	// mu is held while fn runs. cells holds the generation that last set
	// each series; values live in series.bits.
	mu        sync.Mutex
	cells     map[*series]uint64
	cellsPeak int
	gen       uint64
	// running is set while fn runs. Set changes cells only while it's set,
	// both under setMu.
	setMu   sync.Mutex
	running bool
}

// collect runs the func, then deletes the series it didn't set. If fn
// panics, it recovers, reports the panic, and returns true so the family
// is omitted from this scrape.
func (vf *vecFunc) collect(ctx context.Context) (panicked bool) {
	vf.mu.Lock()
	defer func() {
		// Check closed after unlocking so we can't miss an unregister
		// that found mu held, even if fn panics.
		vf.mu.Unlock()
		if vf.closed.Load() {
			vf.tryDeleteAll()
		}
	}()
	if vf.closed.Load() {
		vf.deleteAll()
		return false
	}
	vf.gen++
	if panicked = vf.call(ctx); panicked {
		return true
	}
	for s, gen := range vf.cells {
		if gen != vf.gen {
			delete(vf.cells, s)
			s.fam.deleteOwn(s)
		}
	}
	if vf.cellsPeak >= largeSeriesList && len(vf.cells) <= vf.cellsPeak/8 {
		m := make(map[*series]uint64, len(vf.cells))
		for s, gen := range vf.cells {
			m[s] = gen
		}
		vf.cells = m
		vf.cellsPeak = len(m)
	}
	return false
}

// call calls fn with running set and recovers panics. The caller holds vf.mu.
func (vf *vecFunc) call(ctx context.Context) (panicked bool) {
	vf.setRunning(true)
	defer func() {
		vf.setRunning(false)
		if rec := recover(); rec != nil {
			panicked = true
			vf.v.fam.reg.reportCallbackPanic(vf.v.fam.name, rec)
		}
	}()
	vf.fn(ctx, &vf.values)
	return false
}

func (vf *vecFunc) setRunning(on bool) {
	vf.setMu.Lock()
	vf.running = on
	vf.setMu.Unlock()
}

// deleteAll deletes the series of the func. The caller holds vf.mu.
func (vf *vecFunc) deleteAll() {
	for s := range vf.cells {
		delete(vf.cells, s)
		s.fam.deleteOwn(s)
	}
	vf.cellsPeak = 0
}

func (vf *vecFunc) tryDeleteAll() {
	if vf.mu.TryLock() {
		vf.deleteAll()
		vf.mu.Unlock()
	}
}

// unregister removes the func from the registry, then deletes its series,
// or leaves them to the scrape running fn, if one is.
func (vf *vecFunc) unregister(remove func()) {
	if vf.closed.Swap(true) {
		return
	}
	if remove != nil {
		remove()
	}
	vf.tryDeleteAll()
	r := vf.v.fam.reg
	r.mu.Lock()
	defer r.mu.Unlock()
	f := vf.v.fam
	r.vecFuncs[f] = slices.DeleteFunc(r.vecFuncs[f], func(o *vecFunc) bool { return o == vf })
	if len(r.vecFuncs[f]) == 0 {
		delete(r.vecFuncs, f)
	}
}

// vecFunction registers a CounterVecFunc or GaugeVecFunc.
func (s *Scope) vecFunction(name, help string, k kind, labelNames []string, fn func(context.Context, *Values), opts []Option) (func(), error) {
	switch {
	case !s.valid():
		return nil, errNilScope
	case fn == nil:
		return nil, fmt.Errorf("%w: nil func for %q", ErrInvalid, s.prefix+name)
	case len(labelNames) == 0:
		return nil, fmt.Errorf("%w: %q needs label names; use a CounterFunc or GaugeFunc", ErrInvalid, s.prefix+name)
	}
	d, err := s.desc(name, help, k, labelNames, nil, opts)
	if err != nil {
		return nil, err
	}
	fams, err := s.reg.register([]*desc{d})
	if err != nil {
		return nil, err
	}
	f := fams[0]
	r := s.reg
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.vecFuncs[f] {
		if slices.Equal(o.v.cv, s.values) {
			return nil, fmt.Errorf("%w: %q already has a func for labels %q", ErrConflict, d.name, s.values)
		}
	}
	vf := &vecFunc{v: newView(f, s.values)}
	if r.vecFuncs == nil {
		r.vecFuncs = make(map[*family][]*vecFunc)
	}
	r.vecFuncs[f] = append(r.vecFuncs[f], vf)
	if r.discard {
		// A scope of NewDiscard never calls fn, so it doesn't keep it: the
		// entry only marks the labels as taken.
		return func() { vf.unregister(nil) }, nil
	}
	vf.fn = fn
	vf.values.vf = vf
	vf.cells = make(map[*series]uint64)
	h := &hook{updateCtx: vf.collect, fam: f, families: []string{f.name}}
	r.hooks = append(r.hooks, h)
	return func() { vf.unregister(func() { r.removeHook(h) }) }, nil
}

// CounterVecFunc registers the counter family name, which must end in
// _total, with the variable labels labelNames, whose series and values fn
// sets on each scrape: fn calls Set on the Values it's given for each
// series, and the series it doesn't set are deleted, so the family has
// the series of the last call, such as one per queue or connection pool
// that exists. Each value must be non-negative, non-NaN and never decrease
// for the same label values. fn runs at the start of each scrape with the
// scrape's context, never concurrently with itself, and must not scrape
// the registry. WithUnit is the only option that applies to funcs. Like
// CounterFunc, the family has no created timestamps, and the otlp package
// sends it as an asynchronous counter.
//
// Registering another func for the same full name (with the scope's
// prefix) and constant label values is an ErrConflict until the first is
// unregistered: unregister removes the func and deletes its series, after
// which they can be registered again, for example by a component rebuilt
// at runtime. The family stays registered, so a new func needs the same
// help, label names and unit. Calling unregister again does nothing, and
// it doesn't wait for scrapes: one that started before it returned may
// still call the removed func once. On error, unregister is nil.
func (s *Scope) CounterVecFunc(name, help string, labelNames []string, fn func(context.Context, *Values), opts ...Option) (unregister func(), err error) {
	return s.vecFunction(name, help, kindCounterFunc, labelNames, fn, opts)
}

// GaugeVecFunc registers the gauge family name with the variable labels
// labelNames, whose series and values fn sets on each scrape, as
// CounterVecFunc does for counters:
//
//	unregister, err := scope.GaugeVecFunc("queue_length", "Items waiting.", []string{"queue"}, func(ctx context.Context, v *notch.Values) {
//		for _, q := range queues.All() {
//			v.Set(float64(q.Len()), q.Name)
//		}
//	})
func (s *Scope) GaugeVecFunc(name, help string, labelNames []string, fn func(context.Context, *Values), opts ...Option) (unregister func(), err error) {
	return s.vecFunction(name, help, kindGaugeFunc, labelNames, fn, opts)
}
