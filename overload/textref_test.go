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

// textObserver is a reference observer that scrapes the registry with
// AppendText and computes per-series deltas by label set, for FuzzObserve
// parity checks.
type textObserver struct {
	reg      *notch.Registry
	nodes    []*textNode
	sels     []*textSelector
	buf      []byte
	now      time.Time
	readings []Reading
}

type textNode struct {
	op         signalOp
	sel        *textSelector
	q          float64
	min        float64
	floor      float64
	num, den   *textNode
	seriesBase map[string]*textSeries
	baseAt     time.Time
	based      bool
}

type textSelector struct {
	name     string
	where    []labelPair
	notWhere []labelPair
	cur      textSample
	series   map[string]*textSeries
}

type textSeries struct {
	value  float64
	hist   bool
	les    []float64
	counts []float64
	sum    float64
	count  float64
}

type textSample struct {
	found bool
	value float64
	hist  bool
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
	if s.op == opRate || s.op == opMean || s.op == opQuantile {
		n.seriesBase = map[string]*textSeries{}
	}
	var where, notWhere []labelPair
	for _, p := range s.where {
		where = append(where, labelPair{p.name, escapeLabelValue(p.value)})
	}
	for _, p := range s.notWhere {
		notWhere = append(notWhere, labelPair{p.name, escapeLabelValue(p.value)})
	}
	for _, sel := range o.sels {
		if sel.name == s.name && slices.Equal(sel.where, where) && slices.Equal(sel.notWhere, notWhere) {
			n.sel = sel
			return n, nil
		}
	}
	n.sel = &textSelector{name: s.name, where: where, notWhere: notWhere, series: map[string]*textSeries{}}
	o.sels = append(o.sels, n.sel)
	return n, nil
}

func (o *textObserver) Observe(now time.Time) []Reading {
	o.buf = o.reg.AppendText(o.buf[:0])
	for _, s := range o.sels {
		s.cur = textSample{}
		clear(s.series)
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
		if !ok || !matchLabels(labels, s.where) || matchesAnyLabel(labels, s.notWhere) {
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

func (s *textSelector) seriesFor(key string) *textSeries {
	ts := s.series[key]
	if ts == nil {
		ts = &textSeries{}
		s.series[key] = ts
	}
	return ts
}

func (s *textSelector) add(suffix int, labels []byte, v float64) {
	c := &s.cur
	switch suffix {
	case suffixNone:
		c.found = true
		c.value += v
		key := string(stripLabel(labels, "le"))
		s.seriesFor(key).value += v
	case suffixSum:
		s.seriesFor(string(labels)).sum += v
	case suffixCount:
		s.seriesFor(string(labels)).count += v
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
		key := string(stripLabel(labels, "le"))
		ts := s.seriesFor(key)
		ts.hist = true
		ts.les = append(ts.les, le)
		ts.counts = append(ts.counts, v)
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
	sel := n.sel
	cur := &sel.cur
	found := cur.found && cur.hist == (n.op == opQuantile || n.op == opMean)
	if n.op == opGauge {
		return finite(cur.value, found)
	}
	if !found {
		clear(n.seriesBase)
		n.baseAt, n.based = o.now, true
		return 0, false
	}
	if !n.based {
		n.rebase(sel, o.now)
		return 0, false
	}
	dt := o.now.Sub(n.baseAt).Seconds()
	if dt <= 0 {
		return 0, false
	}
	var v float64
	switch n.op {
	case opRate:
		var total float64
		for k, ts := range sel.series {
			d := ts.value
			if base := n.seriesBase[k]; base != nil && ts.value >= base.value {
				d = ts.value - base.value
			}
			total += d
		}
		v = total / dt
	case opMean:
		var dcTotal, dsTotal float64
		for k, ts := range sel.series {
			dc, ds := ts.count, ts.sum
			if base := n.seriesBase[k]; base != nil && ts.count >= base.count {
				dc = ts.count - base.count
				ds = ts.sum - base.sum
			}
			dcTotal += dc
			dsTotal += ds
		}
		if dcTotal <= 0 || dcTotal < n.min {
			return 0, false
		}
		v = dsTotal / dcTotal
	case opQuantile:
		if !cur.hist {
			return 0, false
		}
		var les, acc []float64
		for k, ts := range sel.series {
			if len(ts.les) < 2 {
				continue
			}
			if les == nil {
				les = ts.les
				acc = make([]float64, len(les))
			}
			d := slices.Clone(ts.counts)
			if base := n.seriesBase[k]; base != nil && slices.Equal(ts.les, base.les) {
				for j := range d {
					d[j] -= base.counts[j]
					if d[j] < 0 {
						copy(d, ts.counts)
						break
					}
				}
			}
			for j := range acc {
				acc[j] += d[j]
			}
		}
		if len(les) < 2 {
			return 0, false
		}
		total := acc[len(acc)-1]
		if total <= 0 || total < n.min {
			return 0, false
		}
		v = quantile(n.q, les, acc)
	}
	n.rebase(sel, o.now)
	return finite(v, true)
}

func (n *textNode) rebase(sel *textSelector, now time.Time) {
	clear(n.seriesBase)
	for k, ts := range sel.series {
		n.seriesBase[k] = &textSeries{
			value:  ts.value,
			hist:   ts.hist,
			les:    slices.Clone(ts.les),
			counts: slices.Clone(ts.counts),
			sum:    ts.sum,
			count:  ts.count,
		}
	}
	n.baseAt, n.based = now, true
}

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

func stripLabel(labels []byte, name string) []byte {
	var out []byte
	for len(labels) > 0 {
		eq := bytes.IndexByte(labels, '=')
		if eq < 0 || eq+1 >= len(labels) || labels[eq+1] != '"' {
			break
		}
		j := eq + 2
		for j < len(labels) && labels[j] != '"' {
			if labels[j] == '\\' {
				j++
			}
			j++
		}
		if j >= len(labels) {
			break
		}
		pair := labels[:j+1]
		if string(labels[:eq]) != name {
			if len(out) > 0 {
				out = append(out, ',')
			}
			out = append(out, pair...)
		}
		labels = labels[j+1:]
		if len(labels) > 0 && labels[0] == ',' {
			labels = labels[1:]
		}
	}
	return out
}

func matchLabels(labels []byte, where []labelPair) bool {
	for _, p := range where {
		v, ok := labelValue(labels, p.name)
		if !ok {
			if p.value == "" && p.name != "le" {
				continue
			}
			return false
		}
		if string(v) != p.value {
			return false
		}
	}
	return true
}

func matchesAnyLabel(labels []byte, notWhere []labelPair) bool {
	for _, p := range notWhere {
		if v, ok := labelValue(labels, p.name); ok && string(v) == p.value {
			return true
		}
	}
	return false
}
