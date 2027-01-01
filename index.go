// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"sync/atomic"
	"unsafe"
)

// minIndexSlots is the size of an index's first table.
const minIndexSlots = 8

// removed marks the slot of a series removed from an index, so lookups
// probe past it.
var removed = new(series)

// index holds the series of a family by the hash of their label values,
// in an open-addressing table with linear probing. Lookups read it without
// a lock. Changes are made under the family's lock: a series is stored
// into a free slot atomically, a removed one is replaced with removed, and
// a resize fills a new table and then publishes it, so a lookup sees
// either table whole.
type index struct {
	table atomic.Pointer[indexTable]
	// Every lookup reads table, and n and used change with each series
	// added or removed, so they're on another cache line.
	_ [cacheLine - unsafe.Sizeof(atomic.Pointer[indexTable]{})]byte
	// n counts the series in the table, and used the slots that aren't
	// nil, which removed slots stay, so lookups always reach a nil one.
	n, used int
}

type indexTable struct {
	slots []atomic.Pointer[series]
	mask  uint64
}

// lookup returns the series with the hash h and the constant and variable
// label values cv and vv, if it's in the index.
func (x *index) lookup(h uint64, cv, vv []string) *series {
	t := x.table.Load()
	if t == nil {
		return nil
	}
	for i := h & t.mask; ; i = (i + 1) & t.mask {
		s := t.slots[i].Load()
		if s == nil {
			return nil
		}
		if s.hash == h && s != removed && s.matches(cv, vv) {
			return s
		}
	}
}

// insert adds s, which isn't in the index. The caller holds the family's
// lock. A table is rebuilt once live series exceed half its slots or total
// non-nil slots (including tombstones) exceed three quarters, avoiding O(n)
// rebuilds on delete/insert churn at half occupancy.
func (x *index) insert(s *series) {
	t := x.table.Load()
	if t == nil || 2*(x.n+1) > len(t.slots) || 4*(x.used+1) > 3*len(t.slots) {
		t = x.resize(2 * (x.n + 1))
	}
	for i := s.hash & t.mask; ; i = (i + 1) & t.mask {
		switch t.slots[i].Load() {
		case nil:
			x.used++
			fallthrough
		case removed:
			t.slots[i].Store(s)
			x.n++
			return
		}
	}
}

// remove removes s from the index. The caller holds the family's lock.
func (x *index) remove(s *series) {
	t := x.table.Load()
	if t == nil {
		return
	}
	for i := s.hash & t.mask; ; i = (i + 1) & t.mask {
		switch t.slots[i].Load() {
		case nil:
			return
		case s:
			t.slots[i].Store(removed)
			x.n--
			return
		}
	}
}

// compact rebuilds a table with more than a quarter removed slots or
// at most an eighth live slots. The caller holds the family's lock.
func (x *index) compact() {
	t := x.table.Load()
	if t == nil {
		return
	}
	size := len(t.slots)
	if x.used-x.n > size/4 || size > minIndexSlots && x.n <= size/8 {
		x.resize(4 * x.n)
	}
}

// resize publishes a table of at least n slots, a power of two, with the
// series of the current one. The caller holds the family's lock.
func (x *index) resize(n int) *indexTable {
	size := minIndexSlots
	for size < n {
		size *= 2
	}
	t := &indexTable{slots: make([]atomic.Pointer[series], size), mask: uint64(size - 1)}
	x.used = 0
	if old := x.table.Load(); old != nil {
		for i := range old.slots {
			s := old.slots[i].Load()
			if s == nil || s == removed {
				continue
			}
			j := s.hash & t.mask
			for t.slots[j].Load() != nil {
				j = (j + 1) & t.mask
			}
			t.slots[j].Store(s)
			x.used++
		}
	}
	x.table.Store(t)
	return t
}

// each calls fn for every series in the index. The caller holds the
// family's lock; fn may remove the series it's called with.
func (x *index) each(fn func(*series)) {
	if t := x.table.Load(); t != nil {
		t.each(0, len(t.slots), fn)
	}
}

// each calls fn for every series in the slots i to j-1 of t. The caller
// holds the family's lock; fn may remove the series it's called with.
func (t *indexTable) each(i, j int, fn func(*series)) {
	for ; i < j; i++ {
		if s := t.slots[i].Load(); s != nil && s != removed {
			fn(s)
		}
	}
}
