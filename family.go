// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"hash/maphash"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"weak"
)

// overflowValue is the value of every variable label of the series that
// collects writes past a family's max series.
const overflowValue = "__overflow__"

// kind is the type of a metric family.
type kind uint8

const (
	kindCounter kind = iota + 1
	kindFloatCounter
	kindGauge
	kindIntGauge
	kindHistogram
	kindCounterFunc
	kindGaugeFunc
)

func (k kind) String() string {
	switch k {
	case kindCounter:
		return "counter"
	case kindFloatCounter:
		return "float counter"
	case kindGauge:
		return "gauge"
	case kindIntGauge:
		return "int gauge"
	case kindHistogram:
		return "histogram"
	case kindCounterFunc:
		return "counter func"
	case kindGaugeFunc:
		return "gauge func"
	}
	return "unknown"
}

// isCounter reports whether the type of a family of kind k is counter: a
// counter's, a float counter's or a counter func's.
func (k kind) isCounter() bool {
	return k == kindCounter || k == kindFloatCounter || k == kindCounterFunc
}

// typeName is the family's type on its # TYPE line.
func (k kind) typeName() string {
	switch {
	case k.isCounter():
		return "counter"
	case k == kindHistogram:
		return "histogram"
	}
	return "gauge"
}

// desc identifies a metric family. Registering a name again must give an
// equal desc.
type desc struct {
	name string
	help string
	kind kind
	// labelNames are the names of the scope's constant labels, sorted,
	// then the variable label names in the order they were declared.
	labelNames []string
	// consts is the number of constant label names in labelNames.
	consts int
	bounds []float64
	options
	// collector is set if a collector registered the family, which
	// requires unstriped series and cannot share a family with application
	// metrics.
	collector bool
	// noStart is set if a collector registered the family with
	// link.Metric.NoStart.
	noStart bool
}

// vec reports whether d has variable labels. Registrations of a family
// agree on it, since they agree on its label names and how many are
// constant.
func (d *desc) vec() bool {
	return len(d.labelNames) > d.consts
}

// hasStart reports whether the series of f have a start time, which
// scrapes write: a counter's or a histogram's, but not a counter func's
// or one of a family with noStart, since when their values started
// counting isn't known.
func (f *family) hasStart() bool {
	return !f.noStart && (f.kind == kindCounter || f.kind == kindFloatCounter || f.kind == kindHistogram)
}

// reservedNames are the metric names the family's samples are written
// with, in the text format or in OpenMetrics, where counter foo_total
// belongs to the family foo and has a foo_created sample. A name that isn't
// classic also reserves the names its samples are written with when it's
// escaped in each scheme, as scrapers without UTF-8 support see them.
func (d *desc) reservedNames() []string {
	names := d.sampleNames(d.name)
	if !validMetricName(d.name) {
		for _, esc := range []escaping{escapeUnderscores, escapeDots, escapeValues} {
			names = append(names, d.sampleNames(escapeName(d.name, esc, false))...)
		}
	}
	return names
}

func (d *desc) sampleNames(name string) []string {
	switch {
	case d.kind == kindHistogram:
		return []string{name, name + "_bucket", name + "_sum", name + "_count", name + "_created"}
	case d.kind.isCounter():
		base := strings.TrimSuffix(name, "_total")
		return []string{name, base, base + "_created"}
	}
	return []string{name}
}

// family holds the series of one metric name.
//
// A series of a family is in one of these states:
//
//   - live: in index, where lookups find it without a lock, and listed by
//     scrapes unless flagHidden is set. create and getHidden add it under
//     mu, and link counts it in live (but for the overflow series).
//   - detached: an idle sweep, which runs during a scrape or after a
//     series creation (see trySweep), one at a time, and holds mu while it
//     checks a chunk of index (it releases mu between chunks), found it
//     idle (see series.expired, where touched settles the race with
//     updates), set flagDetached, moved it from index to detached as a
//     weak pointer, and counted it in expired. Handles to it still update
//     it.
//   - reattached: live again with its values. An update through a handle
//     sees flagDetached and calls reattach, and a lookup of its label
//     values calls create, which takes it from detached unless the family
//     is full. Both hold mu, link it again and clear flagDetached.
//   - deleted: Delete and Reset remove it from index or detached under mu
//     and clear flagDetached, so no update reattaches it and no lookup
//     finds it again; a func's unregister and a collector's removal remove
//     it from index, since their families have no idle timeout. Handles to
//     it still update it, but nothing reads it anymore.
//   - freed: once nothing references a detached or deleted series, the
//     garbage collector frees it, and the next sweep drops its weak
//     pointer from detached, under mu.
//
// mu guards index changes, detached, flagDetached, flagLinked and the
// changes list; flagHidden changes under the registry's addMu (see
// Scope.addCollector), and mayHide is set before the first hidden series
// is added; sorted and flagListed are only touched under the registry's
// scrape slot.
type family struct {
	desc
	reg *Registry

	// The fields up to index are set at registration and read by updates
	// and lookups, so they share no cache line with the fields that change
	// as series come and go (see index).
	nstripes   int // cells per series of a counter or histogram, 1 if unstriped
	histStride int // words per histogram stripe: the bucket counts, the sum, nativeWords if native, padding
	// overflows counts the lookups that got the overflow series. It's set
	// on every family with variable labels, on a cache line of its own, so
	// that counting doesn't slow down lookups of other series.
	overflows        *paddedCount
	overflowNotified atomic.Bool
	// sweeps is set in a family with an idle timeout.
	sweeps *sweepState

	// index holds the series. Lookups read it without a lock.
	index index
	// mu serializes the changes to index and detached.
	mu sync.Mutex
	// detached holds the idle series removed from index that may still be
	// referenced by handles, so updating a handle, or asking for its label
	// values again, gets the same series back. A hash without series has
	// no entry. detachedPeak tracks the peak key count for map compaction.
	detached     map[uint64][]weak.Pointer[series]
	detachedPeak int
	// live counts the series in index, except overflow series.
	live atomic.Int64
	// changes holds the series linked to or unlinked from index since the
	// last listing (see list): nil if there were none, or relistAll once
	// they outgrew the family, and the next listing reads index instead.
	changes atomic.Pointer[[]*series]
	// mayHide is set once a series of the family was created hidden, so
	// that scrapes check flagHidden only in such families.
	mayHide atomic.Bool
	// unlinked is set once a series was unlinked since the last listing
	// (see track), and unlinkedCount counts unlinks since the last
	// compaction of changes. Both are guarded by mu.
	unlinked      bool
	unlinkedCount int
	// expired counts the series sweep removed.
	expired atomic.Uint64

	// sorted holds the series sorted by labels, with flagListed set.
	// skipScrape omits the family from the current scrape after a callback
	// panic. Both are only touched under the registry's scrape slot.
	sorted     []*series
	skipScrape bool

	// Rendered once at registration.
	//
	// plain holds the names as they are, which scrapes write in every
	// escaping scheme, unless utf8 is set: in a registry with UTF-8 names,
	// if one of the names isn't classic, utf8 holds them in each scheme.
	plain nameSet
	utf8  *utf8Names
	// validHelp is help with each run of invalid UTF-8 replaced by U+FFFD.
	validHelp string
	// les are the `le="<bound>"` labels of a histogram's buckets, ending
	// with +Inf, as the text format writes them, then as OpenMetrics does,
	// with 1.0 for 1 (see textLes and omLes).
	les []string
	// omBounds are the bounds of a histogram, without +Inf, as OpenMetrics
	// writes them in its le labels, for OpenMetrics 2.0's composite values.
	omBounds       []string
	overflowValues []string // overflowValue per label name
}

func newFamily(r *Registry, d *desc) *family {
	f := &family{desc: *d, reg: r, nstripes: stripeCount(d.stripes, d.vec())}
	if d.vec() && !r.discard {
		f.overflows = new(paddedCount)
	}
	if d.idle > 0 {
		f.sweeps = new(sweepState)
		f.sweeps.last.Store(r.now())
	}
	if d.kind == kindHistogram {
		f.histStride = len(d.bounds) + 2
		if d.hasNative {
			f.histStride += nativeWords
		}
		if f.nstripes > 1 || d.exemplars {
			f.histStride = (f.histStride + cellWords - 1) / cellWords * cellWords
		}
	}

	f.validHelp = strings.ToValidUTF8(d.help, "\uFFFD")
	f.setNames()

	if d.kind == kindHistogram {
		n := len(d.bounds) + 1
		f.les = make([]string, 2*n)
		f.omBounds = make([]string, len(d.bounds))
		for i, b := range d.bounds {
			num, om := string(appendFloat(nil, b)), string(appendOpenMetricsFloat(nil, b))
			f.les[i] = `le="` + num + `"`
			f.les[n+i] = f.les[i]
			if om != num {
				f.les[n+i] = `le="` + om + `"`
			}
			f.omBounds[i] = om
		}
		f.les[n-1] = `le="+Inf"`
		f.les[2*n-1] = `le="+Inf"`
	}
	f.overflowValues = make([]string, len(d.labelNames))
	for i := range f.overflowValues {
		f.overflowValues[i] = overflowValue
	}
	return f
}

// textLes returns the le labels of the buckets of f, a histogram family,
// as the text format writes them.
func (f *family) textLes() []string {
	return f.les[:len(f.les)/2]
}

// omLes returns the le labels of the buckets of f, a histogram family, as
// OpenMetrics writes them.
func (f *family) omLes() []string {
	return f.les[len(f.les)/2:]
}

// hashConst hashes the constant label values cv of f, starting from its
// number of label names. hashMore continues with the variable values, so
// the hash of a series doesn't depend on which of its values are
// constant. Values are hashed by position, so the same strings in a
// different split or order hash differently.
func (f *family) hashConst(cv []string) uint64 {
	return hashMore(f.reg.seed, uint64(len(f.labelNames)), cv)
}

func hashMore(seed maphash.Seed, h uint64, vv []string) uint64 {
	for _, v := range vv {
		h ^= maphash.String(seed, v)
		h *= 0x9e3779b97f4a7c15
		h ^= h >> 32
	}
	return h
}

// validValues returns vv with invalid UTF-8 replaced by U+FFFD, as label
// values are written, so values that would be written the same way are
// the same series. It copies vv only if a value changes, which changed
// reports.
func validValues(vv []string) (valid []string, changed bool) {
	for i, v := range vv {
		if !utf8.ValidString(v) {
			out := slices.Clone(vv)
			for j := i; j < len(out); j++ {
				out[j] = strings.ToValidUTF8(out[j], "\uFFFD")
			}
			return out, true
		}
	}
	return vv, false
}

// get returns the series with the hash h and the label values cv and vv,
// creating it if needed. See create.
func (f *family) get(h uint64, cv, vv []string, fn func(context.Context) float64, overflow bool) (*series, bool) {
	if s := f.index.lookup(h, cv, vv); s != nil {
		return s, false
	}
	return f.create(h, cv, vv, fn, overflow)
}

// full reports whether the family has reached its max series.
func (f *family) full() bool {
	return f.maxSeries > 0 && f.live.Load() >= int64(f.maxSeries)
}

func (f *family) recordOverflow() {
	if f.overflows != nil {
		f.overflows.Add(1)
	}
	if fn := f.reg.onOverflow; fn != nil && !f.overflowNotified.Load() && f.overflowNotified.CompareAndSwap(false, true) {
		f.callOnOverflow(fn)
	}
}

func (f *family) callOnOverflow(fn func(string)) {
	defer func() {
		if rec := recover(); rec != nil {
			f.reg.reportCallbackPanic(f.name, rec)
		}
	}()
	fn(f.name)
}

func (f *family) overflowSeries(overflowHash uint64, cv []string) *series {
	f.recordOverflow()
	s, _ := f.get(overflowHash, cv, f.overflowValues[len(cv):], nil, true)
	return s
}

// create returns the series with the hash h and the label values cv and
// vv, creating it, or bringing it back if it was detached, if needed. It
// returns nil if the family is full, unless overflow is set, which marks a
// created series as the overflow series. Only an update through a handle
// brings a detached series back into a full family (see reattach), so
// label values received from outside can't exceed the cap. fn is stored
// in a created series, and isNew reports whether this call created it.
func (f *family) create(h uint64, cv, vv []string, fn func(context.Context) float64, overflow bool) (s *series, isNew bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s = f.index.lookup(h, cv, vv); s != nil {
		return s, false
	}
	if !overflow && f.full() {
		return nil, false
	}
	if s = f.takeDetached(h, cv, vv); s != nil {
		s.touched.Store(1)
		s.set(flagDetached, false)
		f.link(s)
		return s, false
	}
	s = f.newSeries(h, cv, vv, fn, overflow)
	f.link(s)
	return s, true
}

// getHidden returns the series of a family without variable labels for
// the constant label values cv, creating it hidden if needed, and reports
// whether it created it. It's for collectors, whose families have no
// options, so neither a cap nor an idle timeout applies.
func (f *family) getHidden(h uint64, cv []string) (s *series, isNew bool) {
	if s = f.index.lookup(h, cv, nil); s != nil {
		return s, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if s = f.index.lookup(h, cv, nil); s != nil {
		return s, false
	}
	s = f.newSeries(h, cv, nil, nil, false)
	s.set(flagHidden, true)
	f.mayHide.Store(true)
	f.link(s)
	return s, true
}

func (f *family) newSeries(h uint64, cv, vv []string, fn func(context.Context) float64, overflow bool) *series {
	s := &series{fam: f, hash: h, created: f.reg.now()}
	if f.reg.discard {
		flags := flagDiscard
		if overflow {
			flags |= flagOverflow
		}
		s.flags.Store(flags)
		if len(cv) > 0 || len(vv) > 0 {
			values := make([]string, 0, len(cv)+len(vv))
			s.values = append(append(values, cv...), vv...)
		}
		return s
	}
	switch {
	case f.hasNative:
		s.extra = &newNativeBuckets(f.nativeSchema).seriesExtra
	case f.idle > 0 || fn != nil:
		s.extra = new(seriesExtra)
		if fn != nil {
			m := &extraMore{}
			holder := fn
			m.fn.Store(&holder)
			s.extra.more = m
		}
	}
	if s.extra != nil {
		s.extra.lastActive.Store(s.created)
	}
	if overflow {
		s.flags.Store(flagOverflow)
	}
	s.touched.Store(1)

	values := make([]string, 0, len(cv)+len(vv))
	s.values = append(append(values, cv...), vv...)
	s.labels = string(appendLabelPairs(nil, f.keys(), s.values))
	ownValues(s.values, s.labels)
	ex := exemplarSlots(&f.desc) * exemplarWords
	switch {
	case f.nstripes > 1 && (f.kind == kindCounter || f.kind == kindFloatCounter):
		s.cells = alignedCells(f.nstripes*cellWords, ex)
	case f.nstripes > 1 && f.kind == kindHistogram:
		s.cells = alignedCells(f.nstripes*f.histStride, ex)
	case f.kind == kindHistogram && ex > 0:
		s.cells = alignedCells(f.histStride, ex)
	case f.kind == kindHistogram:
		s.cells = make([]atomic.Uint64, f.histStride)
	case ex > 0 && (f.kind == kindCounter || f.kind == kindFloatCounter):
		s.cells = make([]atomic.Uint64, 0, ex)
	}
	return s
}

// ownValues replaces the label values of a new series with copies the
// series owns, so it doesn't keep a caller's buffer alive, or change with
// a buffer a zero-copy string reuses. Each value is a substring of the
// series' rendered labels if it's in them, as it is unless it needed
// escaping, and the others are sliced from one new string.
func ownValues(values []string, labels string) {
	var stack [8]bool
	var escaped []bool
	if len(values) <= len(stack) {
		escaped = stack[:len(values)]
	} else {
		escaped = make([]bool, len(values))
	}
	rest := 0
	for i, v := range values {
		if j := strings.Index(labels, v); j >= 0 {
			values[i] = labels[j : j+len(v)]
		} else {
			escaped[i] = true
			rest += len(v)
		}
	}
	if rest == 0 {
		return
	}
	var b strings.Builder
	b.Grow(rest)
	for i, v := range values {
		if escaped[i] {
			b.WriteString(v)
		}
	}
	joined := b.String()
	for i, v := range values {
		if escaped[i] {
			values[i] = joined[:len(v)]
			joined = joined[len(v):]
		}
	}
}

// link adds s to the index. The caller holds f.mu.
func (f *family) link(s *series) {
	f.index.insert(s)
	s.set(flagLinked, true)
	if !s.is(flagOverflow) {
		f.live.Add(1)
	}
	// Clearing or setting flagLinked before reading flagListed settles the
	// race with a listing (see series.settle).
	if !s.is(flagListed) {
		f.track(s)
	}
}

// unlink removes s from the index. The caller holds f.mu. A lookup that
// read s before may still return it.
func (f *family) unlink(s *series) {
	f.index.remove(s)
	s.set(flagLinked, false)
	f.unlinked = true
	f.unlinkedCount++
	if !s.is(flagOverflow) {
		f.live.Add(-1)
	}
	if f.index.n == 0 {
		if !f.reg.discard {
			f.changes.Store(&relistAll)
		}
		return
	}
	if s.is(flagListed) {
		f.track(s)
	} else if pending := f.changes.Load(); pending != nil && len(*pending) >= largeSeriesList && f.index.n <= len(*pending)/2 {
		f.changes.Store(&relistAll)
	}
}

// takeDetached removes and returns the detached series with the given
// label values if the garbage collector hasn't freed it. The caller holds
// f.mu.
func (f *family) takeDetached(h uint64, cv, vv []string) *series {
	ws := f.detached[h]
	for i, w := range ws {
		if s := w.Value(); s != nil && s.matches(cv, vv) {
			f.setDetached(h, slices.Delete(ws, i, i+1))
			return s
		}
	}
	return nil
}

func (f *family) setDetached(h uint64, ws []weak.Pointer[series]) {
	if len(ws) == 0 {
		delete(f.detached, h)
		if len(f.detached) == 0 {
			f.detached = nil
			f.detachedPeak = 0
		}
	} else {
		f.detached[h] = ws
		if len(f.detached) > f.detachedPeak {
			f.detachedPeak = len(f.detached)
		}
	}
}

func (f *family) compactDetached() {
	if f.detached == nil || f.detachedPeak < largeSeriesList || len(f.detached) > f.detachedPeak/8 {
		return
	}
	m := make(map[uint64][]weak.Pointer[series], len(f.detached))
	maps.Copy(m, f.detached)
	f.detached = m
	f.detachedPeak = len(m)
}

// reattach puts a detached series that was updated back into its family,
// even if the family is full.
func (f *family) reattach(s *series) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !s.is(flagDetached) {
		return
	}
	wp := weak.Make(s)
	ws := f.detached[s.hash]
	i := slices.Index(ws, wp)
	if i < 0 {
		return
	}
	f.setDetached(s.hash, slices.Delete(ws, i, i+1))
	s.touched.Store(1)
	s.set(flagDetached, false)
	f.link(s)
}

// deleteSeries removes the series with the hash h and the label values cv
// and vv, from the index or from the detached series, and reports whether
// there was one. Unlike a detached series, a deleted one doesn't come back:
// its detached flag is cleared, so updating a handle to it doesn't
// reattach it, and the next lookup of its values creates a new series.
func (f *family) deleteSeries(h uint64, cv, vv []string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.index.lookup(h, cv, vv); s != nil {
		f.unlink(s)
		f.index.compact()
		return true
	}
	if s := f.takeDetached(h, cv, vv); s != nil {
		s.set(flagDetached, false)
		return true
	}
	return false
}

// deleteOwn deletes s, as deleteSeries does, if it's still in the family.
// Unlike deleteSeries, it never deletes another series with the same label
// values, such as one created after s was deleted. Only the series of
// funcs and collectors are deleted this way, and their families have no
// idle timeout, so s is never detached.
func (f *family) deleteOwn(s *series) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.index.lookup(s.hash, s.values, nil) == s {
		f.unlink(s)
		f.index.compact()
	}
}

// deleteAll deletes, as deleteSeries does, every series whose label values
// start with the constant values cv.
func (f *family) deleteAll(cv []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.index.each(func(s *series) {
		if slices.Equal(s.values[:len(cv)], cv) {
			f.unlink(s)
		}
	})
	f.index.compact()
	for h, ws := range f.detached {
		kept := slices.DeleteFunc(ws, func(w weak.Pointer[series]) bool {
			s := w.Value()
			if s == nil {
				return true
			}
			if slices.Equal(s.values[:len(cv)], cv) {
				s.set(flagDetached, false)
				return true
			}
			return false
		})
		f.setDetached(h, kept)
	}
}
