// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"hash/maphash"
	"time"
)

// NewDiscard returns a scope whose metrics work but go nowhere, for code
// that takes a *Scope when the program wants no metrics, as io.Discard is
// a writer whose output goes nowhere:
//
//	server, err := httpmetrics.NewServer(notch.NewDiscard())
//
// The scope is the root scope of a registry of its own, which is never
// scraped or exported. Metrics created on it, or on the scopes Sub and
// Tagged derive from it, count, and Value, Count and Sum read them, but
// they aren't kept beyond their handles: once the scope, the scopes
// derived from it and their metrics are unreachable, the garbage
// collector frees them, with the registry. A call costs one small
// allocation.
//
// Registrations are checked as in a registry created with the same
// options, within that registry only: names are classic unless opts has
// WithUTF8Names, registering a metric again returns the existing one, and
// a registration that differs from an earlier one with the same name, or
// that needs a name another family reserves, is an ErrConflict. Code that
// works with the scope works with a registry created with the same
// options. Scopes from other calls to NewDiscard don't conflict with it,
// as scopes of other registries don't.
//
// The Vecs of a family registered on the scope share one series, whatever
// their label values, so memory grows with the number of distinct
// registrations, not with label values: With returns that series for any
// values, without allocating, the updates of every series add up in it,
// Delete reports false and Reset does nothing. Funcs registered on the
// scope are never called, and it doesn't keep them, only the constant
// labels they were registered for. The Register functions of the collectors package return
// nil on it without reading or registering anything. Its OnCollect drops
// the functions it's given, and its registry, which nothing can scrape,
// writes nothing.
//
// So the scope isn't for tests that check what code records: the Value of
// a Vec's series is the sum over all its label values, and nothing can be
// scraped. Such tests pass the code a scope of a registry from
// NewRegistry, then read its metrics with package notchtest, or the
// values of the code's handles.
func NewDiscard(opts ...RegistryOption) *Scope {
	// The registry, its root scope and its options are one allocation,
	// and the registry makes its maps when it first writes them.
	d := new(struct {
		reg  Registry
		root Scope
		o    registryOptions
	})
	for _, opt := range opts {
		if opt != nil {
			opt(&d.o)
		}
	}
	r := &d.reg
	r.root = &d.root
	r.root.reg = r
	r.seed = maphash.MakeSeed()
	r.utf8 = d.o.utf8
	r.discard = true
	r.scrapeSlot = discardSlot
	r.now = discardNow
	r.startUnixNano = discardStart.UnixNano()
	return r.root
}

// discardSlot serializes the scrapes of the registries of NewDiscard,
// which run nothing and read nothing, so that they don't allocate a slot
// each.
var discardSlot = make(chan struct{}, 1)

// discardStart starts the clock that the registries of NewDiscard share,
// so that they don't allocate one each.
var discardStart = time.Now()

func discardNow() int64 {
	return int64(time.Since(discardStart))
}

// discardSeries returns the series every lookup of a Vec of f returns, f
// being a family of a registry of NewDiscard, creating it the first time.
// No index holds it.
func (r *Registry) discardSeries(f *family) *series {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.vecSeries[f]
	if s == nil {
		s = f.newSeries(0, nil, f.overflowValues, nil, true)
		if r.vecSeries == nil {
			r.vecSeries = make(map[*family]*series)
		}
		r.vecSeries[f] = s
	}
	return s
}
