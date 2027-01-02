// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import "slices"

// view is a family seen through a scope: the scope's constant label
// values are bound, the rest are given per series.
type view struct {
	fam *family
	cv  []string
	// hash is the hash of cv, which every series' hash starts with, and
	// overflowHash the hash of the overflow series.
	hash, overflowHash uint64
	// discard is the one series the Vecs of a family of a NewDiscard
	// registry share, which every lookup returns. It's nil in other views.
	discard *series
}

func newView(f *family, cv []string) view {
	h := f.hashConst(cv)
	return view{fam: f, cv: cv, hash: h, overflowHash: hashMore(f.reg.seed, h, f.overflowValues[len(cv):])}
}

// with returns the series for the variable label values vv.
func (v *view) with(vv []string) (*series, error) {
	f := v.fam
	if n := len(f.labelNames) - len(v.cv); len(vv) != n {
		return nil, arityError(f.name, n, len(vv))
	}
	if v.discard != nil {
		return v.discard, nil
	}
	h := hashMore(f.reg.seed, v.hash, vv)
	if s := f.index.lookup(h, v.cv, vv); s != nil {
		return s, nil
	}
	maxLen := 0
	if !f.collector {
		maxLen = f.reg.maxLabelValueLength
	}
	overflow := f.overflowValues[len(v.cv):]
	// The overflow values themselves get the overflow series, which takes
	// no place under the cap, whether or not the family is full.
	if h == v.overflowHash && (f.maxSeries > 0 || maxLen > 0) && slices.Equal(vv, overflow) {
		s, _ := f.get(h, v.cv, overflow, nil, true)
		return s, nil
	}
	// Check raw byte lengths before UTF-8 sanitization so oversized invalid
	// inputs cannot allocate before routing to the overflow series.
	if maxLen > 0 && overMaxLength(vv, maxLen) {
		return f.overflowSeries(v.overflowHash, v.cv), nil
	}
	// Stored values are valid UTF-8, so only values without a series may
	// need replacing.
	if valid, changed := validValues(vv); changed {
		vv = valid
		h = hashMore(f.reg.seed, v.hash, vv)
		if s := f.index.lookup(h, v.cv, vv); s != nil {
			return s, nil
		}
		if maxLen > 0 && overMaxLength(vv, maxLen) {
			return f.overflowSeries(v.overflowHash, v.cv), nil
		}
	}
	// A concurrent creation may have filled the family. Since link adds
	// a series to the index before counting it, a second lookup finds it.
	// Only a miss can start an idle sweep to free a slot.
	if !f.full() {
		if s, isNew := f.create(h, v.cv, vv, nil, false); s != nil {
			if isNew && f.idle > 0 {
				f.trySweep()
			}
			return s, nil
		}
	} else if s := f.index.lookup(h, v.cv, vv); s != nil {
		return s, nil
	} else if f.idle > 0 && f.sweepIfDue() {
		if s, _ := f.create(h, v.cv, vv, nil, false); s != nil {
			return s, nil
		}
	}
	return f.overflowSeries(v.overflowHash, v.cv), nil
}

func overMaxLength(vv []string, maxLen int) bool {
	for _, s := range vv {
		if len(s) > maxLen {
			return true
		}
	}
	return false
}

// delete deletes the series with the variable label values vv, and
// reports whether there was one, which there isn't if the number of
// values is wrong.
func (v *view) delete(vv []string) bool {
	f := v.fam
	if len(vv) != len(f.labelNames)-len(v.cv) || v.discard != nil {
		return false
	}
	maxLen := 0
	if !f.collector {
		maxLen = f.reg.maxLabelValueLength
	}
	if maxLen > 0 && overMaxLength(vv, maxLen) {
		overflow := f.overflowValues[len(v.cv):]
		if !slices.Equal(vv, overflow) {
			return false
		}
	}
	vv, _ = validValues(vv)
	return f.deleteSeries(hashMore(f.reg.seed, v.hash, vv), v.cv, vv)
}

// reset deletes the series with the view's constant label values.
func (v *view) reset() {
	if v.discard != nil {
		return
	}
	v.fam.deleteAll(v.cv)
}
