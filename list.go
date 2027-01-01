// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"cmp"
	"slices"
	"strings"
	"unsafe"
)

const largeSeriesList = 1024

// relistAll is the changes list of a family whose next listing reads its
// index.
var relistAll []*series

// track adds s, linked but not listed, or listed but unlinked, to the
// changes for the next listing. A full list first drops the series that
// were linked and unlinked again, or the other way around, so it doesn't
// keep series a churning family deleted; it has none unless a series was
// unlinked since the last listing, so it's scanned only then. Once it
// holds as many series as the index, the listing reads the index instead.
// The caller holds f.mu.
func (f *family) track(s *series) {
	if f.reg.discard {
		return
	}
	p := f.changes.Load()
	switch {
	case p == &relistAll:
		return
	case p == nil:
		f.changes.Store(&[]*series{s})
		return
	case len(*p) == cap(*p) && f.unlinkedCount >= max(1, cap(*p)/4):
		*p = slices.DeleteFunc(*p, (*series).settled)
		f.unlinkedCount = 0
	}
	if len(*p) >= f.index.n {
		f.changes.Store(&relistAll)
		return
	}
	*p = append(*p, s)
}

// list returns the family's series sorted by labels. The caller holds the
// registry's scrape slot. After series were added or removed, it drops
// the removed ones from the last list and merges the added ones in, sorted
// by themselves, which costs O(n + k log n) for n series and k changes
// rather than a sort of every series. A series may have been removed and
// added again since the last list, or the other way around; its flags
// settle it (see series.settle): flagLinked tells whether it's in the
// index now, and flagListed whether it's in sorted.
func (f *family) list() []*series {
	switch f.changes.Load() {
	case nil:
		return f.sorted
	case &relistAll:
		f.listAll()
	default:
		f.mergeChanges()
	}
	if capacity := cap(f.sorted); capacity >= largeSeriesList && len(f.sorted) <= capacity/8 {
		f.sorted = append([]*series(nil), f.sorted...)
	}
	return f.sorted
}

func (f *family) mergeChanges() {
	f.mu.Lock()
	p := f.changes.Swap(nil)
	unlinked := f.unlinked
	f.unlinked = false
	f.unlinkedCount = 0
	f.mu.Unlock()
	if p == &relistAll {
		f.listAll()
		return
	}
	// A series linked or unlinked after the lock was released is in the
	// next list's changes, unless its flags settled it here. If any series
	// was unlinked, the same series may appear more than once; deduplicate
	// so each series is settled at most once per listing.
	changes := *p
	if unlinked && len(changes) > 1 {
		slices.SortFunc(changes, comparePtr)
		changes = slices.Compact(changes)
	}
	var few [maxFound]*series
	dropped, ndropped, fresh := few[:0], 0, changes[:0]
	for _, s := range changes {
		switch s.settle() {
		case -1:
			ndropped++
			if len(dropped) < maxFound {
				dropped = append(dropped, s)
			}
		case 1:
			fresh = append(fresh, s)
		}
	}
	clear(changes[len(fresh):])
	if ndropped > maxFound || ndropped > 0 && !f.dropFound(dropped) {
		f.sorted = slices.DeleteFunc(f.sorted, func(s *series) bool { return !s.is(flagListed) })
	}
	slices.SortFunc(fresh, compareLabels)
	f.sorted = mergeSorted(f.sorted, fresh)
}

// maxFound is the most series a listing drops with binary searches (see
// dropFound) rather than with a pass over every series' flags.
const maxFound = 64

// dropFound removes the series dropped, at most maxFound, from sorted,
// finding each with a binary search, and reports whether it did. It
// doesn't if they're too many for that to beat checking the flags of every
// series. The caller holds the registry's scrape slot.
func (f *family) dropFound(dropped []*series) bool {
	if len(dropped) > len(f.sorted)/16 {
		return false
	}
	var positions [maxFound]int
	at := positions[:0]
	for _, s := range dropped {
		i, _ := slices.BinarySearchFunc(f.sorted, s.labels, func(e *series, labels string) int {
			return strings.Compare(e.labels, labels)
		})
		for i < len(f.sorted) && f.sorted[i] != s && f.sorted[i].labels == s.labels {
			i++
		}
		if i == len(f.sorted) || f.sorted[i] != s {
			return false
		}
		at = append(at, i)
	}
	slices.Sort(at)
	w := at[0]
	for j, i := range at {
		end := len(f.sorted)
		if j+1 < len(at) {
			end = at[j+1]
		}
		w += copy(f.sorted[w:], f.sorted[i+1:end])
	}
	clear(f.sorted[w:])
	f.sorted = f.sorted[:w]
	return true
}

// listAll lists the family's series from its index, once its changes
// since the last list outgrew it. The caller holds the registry's scrape
// slot.
func (f *family) listAll() {
	for _, s := range f.sorted {
		s.set(flagListed, false)
	}
	clear(f.sorted)
	f.sorted = f.sorted[:0]
	f.mu.Lock()
	f.changes.Store(nil)
	f.unlinked = false
	f.unlinkedCount = 0
	f.index.each(func(s *series) {
		f.sorted = append(f.sorted, s)
	})
	f.mu.Unlock()
	// A series unlinked since then isn't listed: unlink didn't track it.
	f.sorted = slices.DeleteFunc(f.sorted, func(s *series) bool { return s.settle() != 1 })
	slices.SortFunc(f.sorted, compareLabels)
}

// mergeSorted merges fresh into sorted, both sorted by labels, and returns
// the result, which may reuse either. It moves the series of sorted that
// go after a fresh one by blocks, from the end, and finds where each fresh
// one goes with a binary search, unless there are many.
func mergeSorted(sorted, fresh []*series) []*series {
	n, k := len(sorted), len(fresh)
	switch {
	case k == 0:
		return sorted
	case n == 0:
		return fresh
	}
	sorted = slices.Grow(sorted, k)[:n+k]
	i, w := n, n+k // sorted[:i] is still to merge, sorted[w:] merged
	for j := k - 1; j >= 0; j-- {
		var at int
		if k <= n/16 {
			at, _ = slices.BinarySearchFunc(sorted[:i], fresh[j], compareLabels)
		} else {
			for at = i; at > 0 && compareLabels(sorted[at-1], fresh[j]) >= 0; at-- {
			}
		}
		w -= i - at
		copy(sorted[w:], sorted[at:i])
		i = at
		w--
		sorted[w] = fresh[j]
	}
	return sorted
}

func compareLabels(a, b *series) int {
	return strings.Compare(a.labels, b.labels)
}

func comparePtr(a, b *series) int {
	return cmp.Compare(uintptr(unsafe.Pointer(a)), uintptr(unsafe.Pointer(b)))
}
