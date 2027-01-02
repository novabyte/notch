// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"encoding/binary"
	"maps"

	"github.com/novabyte/notch/internal/link"
)

// states caches the encoded attributes of labeled series across encodings.
// Series without labels have no entry.
type states struct {
	// series is keyed by the family's number in fams, in 4 bytes, then the
	// series' encoded attributes.
	series map[string]*seriesState
	key    []byte
	maxKey int
	// fams numbers the families by name from 1, and fam is the number of
	// the family being encoded.
	fams map[string]uint32
	fam  uint32
	// order holds the states in the order the last encoding found them,
	// which the next one most likely finds them in too: comparing a
	// series' labels with them is faster than a lookup in series.
	order []*seriesState
	// gen counts encodings, seen counts the series the current one found,
	// added counts newly inserted entries in the current encoding, and
	// peakSeries tracks the high-water mark of series for map shrinking.
	gen        uint32
	seen       int
	added      int
	peakSeries int
}

// seriesState is the cached encoded attributes of one labeled series.
type seriesState struct {
	// key is the series' key in states.series, its encoded attributes
	// from byte 4 on.
	key string
	// values points to the label values of the series. Each series has a
	// slice of its own that never changes, so a series of the family with
	// the same pointer is the same series.
	values *string
	gen    uint32
	fam    uint32
	fresh  bool
}

const (
	largeStateOrder   = 1024
	largeScratchBytes = 64 << 10
)

func newStates() states {
	return states{series: make(map[string]*seriesState), fams: make(map[string]uint32)}
}

func (c *states) begin() {
	c.gen++
	c.seen = 0
	c.added = 0
	c.maxKey = 0
	c.key = c.key[:0]
}

func (c *states) family(name string) {
	c.fam = c.fams[name]
	if c.fam == 0 {
		c.fam = uint32(len(c.fams) + 1)
		c.fams[name] = c.fam
	}
}

func (c *states) end(completed bool) {
	if cap(c.key) > largeScratchBytes && c.maxKey <= cap(c.key)/8 {
		c.key = nil
	}
	if !completed {
		if c.added > 0 {
			for k, st := range c.series {
				if st.fresh {
					delete(c.series, k)
				}
			}
			clear(c.order)
			c.order = c.order[:0]
		}
		return
	}
	if c.added > 0 {
		for _, st := range c.order[:c.seen] {
			st.fresh = false
		}
	}
	clear(c.order[c.seen:])
	c.order = c.order[:c.seen]
	if capacity := cap(c.order); capacity >= largeStateOrder && len(c.order) <= capacity/8 {
		c.order = append([]*seriesState(nil), c.order...)
	}
	if c.seen != len(c.series) {
		for k, st := range c.series {
			if st.gen != c.gen {
				delete(c.series, k)
			}
		}
	}
	if c.peakSeries >= largeStateOrder && len(c.series) <= c.peakSeries/8 {
		next := make(map[string]*seriesState, len(c.series))
		maps.Copy(next, c.series)
		c.series = next
		c.peakSeries = len(c.series)
	}
}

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

func (c *states) find(f *link.Family, s *link.Series, num int) *seriesState {
	st := c.lookup(f, s, num)
	if c.seen < len(c.order) {
		c.order[c.seen] = st
	} else {
		c.order = append(c.order, st)
	}
	st.gen = c.gen
	c.seen++
	return st
}

func firstValue(v []string) *string {
	if len(v) == 0 {
		return nil
	}
	return &v[0]
}

func (c *states) lookup(f *link.Family, s *link.Series, num int) *seriesState {
	c.key = binary.LittleEndian.AppendUint32(c.key[:0], c.fam)
	c.key = appendAttributes(c.key, num, f.LabelNames, s.LabelValues)
	c.maxKey = max(c.maxKey, len(c.key))
	st := c.series[string(c.key)]
	if st == nil {
		st = &seriesState{
			key:   string(c.key),
			fam:   c.fam,
			fresh: true,
		}
		c.series[st.key] = st
		c.added++
		if len(c.series) > c.peakSeries {
			c.peakSeries = len(c.series)
		}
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
