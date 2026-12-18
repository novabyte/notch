// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"encoding/binary"

	"github.com/novabyte/notch/internal/link"
)

// states holds what an encoder keeps of the series it encodes: their
// attributes, encoded once, and with delta temporality the values the last
// successful export sent. Cumulative series without labels have none.
type states struct {
	// series is keyed by the family's number in fams, in 4 bytes, then the
	// series' encoded attributes.
	series map[string]*seriesState
	key    []byte
	// fams numbers the families by name from 1, and fam is the number of
	// the family being encoded.
	fams map[string]uint32
	fam  uint32
	// order holds the states in the order the last encoding found them,
	// which the next one most likely finds them in too: comparing a
	// series' labels with them is faster than a lookup in series.
	order []*seriesState
	// gen counts encodings, and seen counts the series the current one
	// found.
	gen  uint32
	seen int
}

// seriesState is the state of one series.
type seriesState struct {
	// key is the series' key in states.series, its encoded attributes
	// from byte 4 on.
	key string
	// values points to the label values of the series, if it has labels.
	// Each series has a slice of its own that never changes, so a series
	// of the family with the same one is the same series.
	values *string
	gen    uint32
	fam    uint32
	// delta is set if the series' values are deltas.
	delta *deltaSeries
}

func newStates() states {
	return states{series: make(map[string]*seriesState), fams: make(map[string]uint32)}
}

// deltaState is a seriesState with its deltaSeries, allocated together.
type deltaState struct {
	seriesState
	deltaSeries
}

// begin starts an encoding.
func (c *states) begin() {
	c.gen++
	c.seen = 0
}

// family starts the series of the family name.
func (c *states) family(name string) {
	c.fam = c.fams[name]
	if c.fam == 0 {
		c.fam = uint32(len(c.fams) + 1)
		c.fams[name] = c.fam
	}
}

// end ends an encoding, and drops the states of the series it didn't
// find, except the delta states of series still in memory: series idle
// expiry dropped keep theirs while they may come back with their values.
func (c *states) end() {
	clear(c.order[c.seen:])
	c.order = c.order[:c.seen]
	if c.seen == len(c.series) {
		return
	}
	for k, st := range c.series {
		if st.gen != c.gen && (st.delta == nil || st.delta.ref() == nil) {
			delete(c.series, k)
		}
	}
}

// next returns the state the last encoding found next, if it's that of s,
// a series of the current family, which then counts as found, or else nil.
// It's short enough to be inlined; find finds the others.
func (c *states) next(s *link.Series) *seriesState {
	if c.seen < len(c.order) {
		if o := c.order[c.seen]; o.fam == c.fam && o.values == firstValue(s.LabelValues) {
			o.gen = c.gen
			c.seen++
			return o
		}
	}
	return nil
}

// find returns the state of s, a series of the current family whose
// attributes are the field num, that next didn't return, creating it if
// needed, with a delta state if delta is set.
func (c *states) find(f *link.Family, s *link.Series, num int, delta bool) *seriesState {
	st := c.lookup(f, s, num, delta)
	if c.seen < len(c.order) {
		c.order[c.seen] = st
	} else {
		c.order = append(c.order, st)
	}
	st.gen = c.gen
	c.seen++
	return st
}

// firstValue returns the first of the label values v, or nil.
func firstValue(v []string) *string {
	if len(v) == 0 {
		return nil
	}
	return &v[0]
}

// lookup encodes the attributes of s to find its state in the map,
// creating it if needed.
func (c *states) lookup(f *link.Family, s *link.Series, num int, delta bool) *seriesState {
	c.key = binary.LittleEndian.AppendUint32(c.key[:0], c.fam)
	c.key = appendAttributes(c.key, num, f.LabelNames, s.LabelValues)
	st := c.series[string(c.key)]
	if st == nil {
		if delta {
			d := new(deltaState)
			st = &d.seriesState
			st.delta = &d.deltaSeries
		} else {
			st = new(seriesState)
		}
		st.key = string(c.key)
		st.fam = c.fam
		c.series[st.key] = st
	}
	st.values = firstValue(s.LabelValues)
	return st
}

// appendAttributes appends the labels with the names and values as the
// attributes field num. Labels with empty values are left out, since
// Prometheus treats them as absent.
func appendAttributes(b []byte, num int, names, values []string) []byte {
	for i, name := range names {
		if v := values[i]; v != "" {
			b = appendKeyValue(b, num, name, v)
		}
	}
	return b
}
