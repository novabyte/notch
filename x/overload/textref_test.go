// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/novabyte/notch"
)

// textObserver is the observer as it was when it scraped the registry with
// AppendText and parsed the text format, the reference the tests compare
// the observer's readings with. It reads the classic buckets of histograms
// with native buckets, the only ones the text format has. A signal whose
// type doesn't fit its samples, or whose value isn't finite but for
// InFlight's +Inf, has no value.
type textObserver struct {
	reg      *notch.Registry
	nodes    []*textNode
	sels     []*textSelector
	buf      []byte
	scratch  []float64
	now      time.Time
	readings []Reading
}

type textNode struct {
	op       signalOp
	sel      *textSelector
	q        float64
	min      float64
	floor    float64
	num, den *textNode
	base     textSample
	baseAt   time.Time
	based    bool
}

// A textSelector's where has the label values escaped as in the text
// format.
type textSelector struct {
	name  string
	where []labelPair
	cur   textSample
	pos   int
}

type textSample struct {
	found  bool
	value  float64
	hist   bool
	les    []float64
	counts []float64
	sum    float64
	count  float64
}

func newTextObserver(reg *notch.Registry, hs ...Heuristic) (*textObserver, error) {
	o := &textObserver{reg: reg}
	for _, h := range hs {
		n, err := o.compile(h.Signal)
		if err != nil {
			return nil, fmt.Errorf("heuristic %q: %w", h.Name, err)
		}
		o.nodes = append(o.nodes, n)
		o.readings = append(o.readings, Reading{Name: h.Name, Threshold: h.Threshold})
	}
	return o, nil
}

func (o *textObserver) compile(s Signal) (*textNode, error) {
	n := &textNode{op: s.op, q: s.q, min: s.min, floor: s.floor}
	switch s.op {
	case opRatio, opInFlight:
		var err error
		if n.num, err = o.compile(s.args[0]); err != nil {
			return nil, err
		}
		if n.den, err = o.compile(s.args[1]); err != nil {
			return nil, err
		}
		return n, nil
	case opGauge, opRate, opQuantile, opMean:
	default:
		return nil, fmt.Errorf("%w: zero Signal", notch.ErrInvalid)
	}
	var where []labelPair
	for _, p := range s.where {
		where = append(where, labelPair{p.name, escapeLabelValue(p.value)})
	}
	for _, sel := range o.sels {
		if sel.name == s.name && slices.Equal(sel.where, where) {
			n.sel = sel
			return n, nil
		}
	}
	n.sel = &textSelector{name: s.name, where: where}
	o.sels = append(o.sels, n.sel)
	return n, nil
}

func (o *textObserver) Observe(now time.Time) []Reading {
	o.buf = o.reg.AppendText(o.buf[:0])
	for _, s := range o.sels {
		s.cur.reset()
		s.pos = 0
	}
	o.parse(o.buf)
	o.now = now
	for i, n := range o.nodes {
		r := &o.readings[i]
		r.Value, r.Valid = o.eval(n)
		r.Hot = r.Valid && r.Value > r.Threshold
	}
	return o.readings
}

func (s *textSample) reset() {
	s.found, s.hist = false, false
	s.value, s.sum, s.count = 0, 0, 0
	s.les, s.counts = s.les[:0], s.counts[:0]
}

func (o *textObserver) parse(b []byte) {
	for len(b) > 0 {
		line := b
		if i := bytes.IndexByte(b, '\n'); i >= 0 {
			line, b = b[:i], b[i+1:]
		} else {
			b = nil
		}
		if len(line) > 0 && line[0] != '#' {
			o.parseLine(line)
		}
	}
}

func (o *textObserver) parseLine(line []byte) {
	n := 0
	for n < len(line) && line[n] != '{' && line[n] != ' ' {
		n++
	}
	name, rest := line[:n], line[n:]
	var labels []byte
	if len(rest) > 0 && rest[0] == '{' {
		end := labelsEnd(rest)
		if end < 0 {
			return
		}
		labels, rest = rest[1:end], rest[end+1:]
	}
	rest = bytes.TrimLeft(rest, " ")
	if i := bytes.IndexByte(rest, ' '); i >= 0 {
		rest = rest[:i]
	}
	parsed := false
	var v float64
	for _, s := range o.sels {
		suffix, ok := s.match(name)
		if !ok || !matchLabels(labels, s.where) {
			continue
		}
		if !parsed {
			var err error
			if v, err = strconv.ParseFloat(string(rest), 64); err != nil {
				return
			}
			parsed = true
		}
		s.add(suffix, labels, v)
	}
}

const (
	suffixNone = iota
	suffixBucket
	suffixSum
	suffixCount
)

func (s *textSelector) match(name []byte) (int, bool) {
	if len(name) < len(s.name) || string(name[:len(s.name)]) != s.name {
		return 0, false
	}
	switch string(name[len(s.name):]) {
	case "":
		return suffixNone, true
	case "_bucket":
		return suffixBucket, true
	case "_sum":
		return suffixSum, true
	case "_count":
		return suffixCount, true
	}
	return 0, false
}

func (s *textSelector) add(suffix int, labels []byte, v float64) {
	c := &s.cur
	switch suffix {
	case suffixNone:
		c.found = true
		c.value += v
	case suffixSum:
		c.sum += v
	case suffixCount:
		c.count += v
	case suffixBucket:
		raw, ok := labelValue(labels, "le")
		if !ok {
			return
		}
		le, err := strconv.ParseFloat(string(raw), 64)
		if err != nil {
			return
		}
		c.found, c.hist = true, true
		switch {
		case s.pos == len(c.les):
			c.les = append(c.les, le)
			c.counts = append(c.counts, 0)
		case c.les[s.pos] != le:
			i := slices.Index(c.les, le)
			if i < 0 {
				return
			}
			s.pos = i
		}
		c.counts[s.pos] += v
		if math.IsInf(le, 1) {
			s.pos = 0
		} else {
			s.pos++
		}
	}
}

func (o *textObserver) eval(n *textNode) (float64, bool) {
	switch n.op {
	case opRatio:
		a, okA := o.eval(n.num)
		b, okB := o.eval(n.den)
		if !okA || !okB || b == 0 {
			return 0, false
		}
		return finite(a/b, true)
	case opInFlight:
		a, okA := o.eval(n.num)
		b, okB := o.eval(n.den)
		switch {
		case !okA:
			return 0, false
		case a <= 0:
			return 0, true
		case !okB || b <= 0:
			if a <= n.floor {
				return 0, true
			}
			if !okB {
				return 0, false
			}
			return math.Inf(1), true
		}
		return a / b * min(1, a/n.floor), true
	}
	cur := &n.sel.cur
	// The samples of a histogram's name are its buckets, and Quantile and
	// Mean read only those.
	found := cur.found && cur.hist == (n.op == opQuantile || n.op == opMean)
	if n.op == opGauge {
		return finite(cur.value, found)
	}
	if !found {
		var zero textSample
		n.rebase(&zero, o.now)
		return 0, false
	}
	if !n.based {
		n.rebase(cur, o.now)
		return 0, false
	}
	dt := o.now.Sub(n.baseAt).Seconds()
	if dt <= 0 {
		return 0, false
	}
	base := &n.base
	var v float64
	switch n.op {
	case opRate:
		d := cur.value - base.value
		if d < 0 {
			d = cur.value
		}
		v = d / dt
	case opMean:
		dc, ds := cur.count-base.count, cur.sum-base.sum
		if dc < 0 {
			dc, ds = cur.count, cur.sum
		}
		if dc <= 0 || dc < n.min {
			return 0, false
		}
		v = ds / dc
	case opQuantile:
		if !cur.hist || len(cur.les) < 2 {
			return 0, false
		}
		d := append(o.scratch[:0], cur.counts...)
		o.scratch = d
		if slices.Equal(cur.les, base.les) {
			for i := range d {
				d[i] -= base.counts[i]
				if d[i] < 0 {
					copy(d, cur.counts)
					break
				}
			}
		}
		total := d[len(d)-1]
		if total <= 0 || total < n.min {
			return 0, false
		}
		v = quantile(n.q, cur.les, d)
	}
	n.rebase(cur, o.now)
	return finite(v, true)
}

func (n *textNode) rebase(cur *textSample, now time.Time) {
	b := &n.base
	b.found, b.hist = cur.found, cur.hist
	b.value, b.sum, b.count = cur.value, cur.sum, cur.count
	b.les = append(b.les[:0], cur.les...)
	b.counts = append(b.counts[:0], cur.counts...)
	n.baseAt, n.based = now, true
}

// labelsEnd returns the index of the brace that closes the label set b
// starts with, or -1.
func labelsEnd(b []byte) int {
	quoted := false
	for i := 1; i < len(b); i++ {
		switch b[i] {
		case '\\':
			i++
		case '"':
			quoted = !quoted
		case '}':
			if !quoted {
				return i
			}
		}
	}
	return -1
}

// labelValue returns the escaped value of the label name in labels, the
// pairs between the braces of a sample.
func labelValue(labels []byte, name string) ([]byte, bool) {
	for len(labels) > 0 {
		eq := bytes.IndexByte(labels, '=')
		if eq < 0 || eq+1 >= len(labels) || labels[eq+1] != '"' {
			return nil, false
		}
		j := eq + 2
		for j < len(labels) && labels[j] != '"' {
			if labels[j] == '\\' {
				j++
			}
			j++
		}
		if j >= len(labels) {
			return nil, false
		}
		if string(labels[:eq]) == name {
			return labels[eq+2 : j], true
		}
		labels = labels[j+1:]
		if len(labels) > 0 && labels[0] == ',' {
			labels = labels[1:]
		}
	}
	return nil, false
}

func matchLabels(labels []byte, where []labelPair) bool {
	for _, p := range where {
		v, ok := labelValue(labels, p.name)
		if !ok || string(v) != p.value {
			return false
		}
	}
	return true
}
