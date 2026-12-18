// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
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
// It returns false if the number of values is wrong, if the family's
// series with those label values belongs to another func, such as one
// unregistered while it ran whose series aren't deleted yet, or if the
// func isn't running. Set doesn't allocate for a series
// that already exists, so neither does a scrape whose function sets the
// same series as the last one.
func (v *Values) Set(value float64, labelValues ...string) bool {
	vf := v.vf
	f := vf.v.fam
	if len(labelValues) != len(f.labelNames)-len(vf.v.cv) {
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
	var c *funcCell
	if s != nil {
		if c = vf.cells[s]; c == nil {
			return false
		}
	} else {
		c = new(funcCell)
		var isNew bool
		if s, isNew = f.get(h, vf.v.cv, vv, c.load, false); !isNew {
			if c = vf.cells[s]; c == nil {
				return false
			}
		} else {
			vf.cells[s] = c
		}
	}
	c.bits.Store(math.Float64bits(value))
	c.gen = vf.gen
	return true
}

// vecFunc is a CounterVecFunc or GaugeVecFunc registered through a scope.
type vecFunc struct {
	v      view
	fn     func(*Values)
	values Values
	// closed is set once the func is unregistered. Then whoever holds mu
	// next deletes its series: the unregistration, or the scrape that was
	// running fn, so the unregistration doesn't wait for fn.
	closed atomic.Bool

	// mu is held while fn runs. cells holds the value of each series the
	// func set, and the collection that last set it, gen.
	mu    sync.Mutex
	cells map[*series]*funcCell
	gen   uint64
	// running is set while fn runs. Set changes cells only while it's set,
	// both under setMu.
	setMu   sync.Mutex
	running bool
}

type funcCell struct {
	bits atomic.Uint64
	gen  uint64
}

func (c *funcCell) load() float64 {
	return math.Float64frombits(c.bits.Load())
}

// collect runs the func, then deletes the series it didn't set.
func (vf *vecFunc) collect() {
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
		return
	}
	vf.gen++
	vf.call()
	for s, c := range vf.cells {
		if c.gen != vf.gen {
			delete(vf.cells, s)
			s.fam.deleteOwn(s)
		}
	}
}

// call calls fn with running set. The caller holds vf.mu.
func (vf *vecFunc) call() {
	vf.setRunning(true)
	defer vf.setRunning(false)
	vf.fn(&vf.values)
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
func (s *Scope) vecFunction(name, help string, k kind, labelNames []string, fn func(*Values), opts []Option) (func(), error) {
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
	if d.maxSeries > 0 || d.idle > 0 {
		return nil, fmt.Errorf("%w: max series and idle timeout don't apply to funcs (%q)", ErrInvalid, d.name)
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
	vf.cells = make(map[*series]*funcCell)
	h := &hook{update: vf.collect, families: []string{f.name}}
	r.hooks = append(r.hooks, h)
	return func() { vf.unregister(func() { r.removeHook(h) }) }, nil
}

// CounterVecFunc registers the counter family name, which must end in
// _total, with the variable labels labelNames, whose series and values fn
// sets on each scrape: fn calls Set on the Values it's given for each
// series, and the series it doesn't set are deleted, so the family has
// the series of the last call, such as one per queue or connection pool
// that exists. Each value must never decrease for the same label values.
// fn runs at the start of each scrape, as an OnCollect function does,
// never concurrently with itself, and must not scrape the registry.
// WithUnit is the only option that applies to funcs. Like CounterFunc, the
// family has no created timestamps, and the otlp package sends it as an
// asynchronous counter.
//
// Registering another func for the same full name (with the scope's
// prefix) and constant label values is an ErrConflict until the first is
// unregistered: unregister removes the func and deletes its series, after
// which they can be registered again, for example by a component rebuilt
// at runtime. The family stays registered, so a new func needs the same
// help, label names and unit. Calling unregister again does nothing, and
// it doesn't wait for scrapes: one that started before it returned may
// still call the removed func once. On error, unregister is nil.
func (s *Scope) CounterVecFunc(name, help string, labelNames []string, fn func(*Values), opts ...Option) (unregister func(), err error) {
	return s.vecFunction(name, help, kindCounterFunc, labelNames, fn, opts)
}

// GaugeVecFunc registers the gauge family name with the variable labels
// labelNames, whose series and values fn sets on each scrape, as
// CounterVecFunc does for counters:
//
//	unregister, err := scope.GaugeVecFunc("queue_length", "Items waiting.", []string{"queue"}, func(v *notch.Values) {
//		for _, q := range queues.All() {
//			v.Set(float64(q.Len()), q.Name)
//		}
//	})
func (s *Scope) GaugeVecFunc(name, help string, labelNames []string, fn func(*Values), opts ...Option) (unregister func(), err error) {
	return s.vecFunction(name, help, kindGaugeFunc, labelNames, fn, opts)
}
