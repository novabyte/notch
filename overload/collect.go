// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// registryOf confines the untyped scope lookup to the registry adapter.
func registryOf(scope *notch.Scope) *notch.Registry {
	reg, _ := link.RegistryOf(scope).(*notch.Registry)
	return reg
}

// A registryReader is the link.Visitor for one observer. It compiles all
// signals, including throughput, into selectors before the first read.
// Each read rebinds them: a family may appear after the throttle starts.
type registryReader struct {
	reg  *notch.Registry
	sels []*selector
	want func(string) bool

	family link.Family
	series link.Series
	active []*selector
	num    []byte
	readAt time.Time
}

// selectSignal shares one sample across signals with the same name and
// Where filters. Only quantiles need to retain histogram buckets, and only
// Rate/Mean/Quantile need per-series snapshots.
func (o *registryReader) selectSignal(s Signal) *selector {
	scalar := s.op == opGauge || s.op == opRate
	perSeries := s.op == opRate || s.op == opMean || s.op == opQuantile
	for _, sel := range o.sels {
		if sel.name == s.name && slices.Equal(sel.where, s.where) {
			sel.buckets = sel.buckets || s.op == opQuantile
			sel.scalar = sel.scalar || scalar
			sel.perSeries = sel.perSeries || perSeries
			return sel
		}
	}
	sel := &selector{
		name:      s.name,
		where:     s.where,
		labels:    make([]int, 0, len(s.where)),
		scalar:    scalar,
		buckets:   s.op == opQuantile,
		perSeries: perSeries,
	}
	o.sels = append(o.sels, sel)
	return sel
}

// read collects the selected families from the registry, bounded by ctx.
// It returns false if ctx was canceled or expired before collection
// completed.
func (o *registryReader) read(ctx context.Context) bool {
	o.readAt = time.Time{}
	if len(o.sels) == 0 {
		o.readAt = time.Now()
		return true
	}
	if ctx.Err() != nil {
		return false
	}
	for _, s := range o.sels {
		s.cur = sample{}
		s.seriesLen = 0
		s.bound = false
		s.readAt = time.Time{}
		s.overflowFound = false
		s.overflowVal = 0
	}
	defer func() {
		o.series.LabelValues = nil
		o.family = link.Family{}
		o.active = o.active[:0]
		for _, s := range o.sels {
			if cap(s.series) > 64 && s.seriesLen <= cap(s.series)/8 {
				next := make([]seriesData, s.seriesLen, max(16, s.seriesLen*2))
				copy(next, s.series[:s.seriesLen])
				s.series = next
			}
		}
	}()
	link.CollectNamed(ctx, o.reg, o.want, o, &o.family, &o.series)
	if ctx.Err() != nil {
		return false
	}
	if o.readAt.IsZero() {
		o.readAt = time.Now()
	}
	return true
}

// A selector collects the values its name selects from the series that
// match its Where filters. Its role, labels and le are set for the family
// link.CollectNamed is reading.
type selector struct {
	name                       string
	where                      []labelPair
	scalar, buckets, perSeries bool
	trackOverflow              bool
	overflowFound              bool
	overflowVal                float64
	cur                        sample
	series                     []seriesData
	seriesLen                  int
	role                       role
	labels                     []int
	le                         int
	bound                      bool
	readAt                     time.Time
}

// seriesData holds one series's snapshot for per-series delta tracking,
// reusing its buffers across observations so steady-state reads do not
// allocate.
type seriesData struct {
	key     []byte
	created int64
	value   float64
	sum     float64
	count   float64
	les     []float64
	counts  []float64
	native  bool
	schema  int32
	zt      float64
	zero    uint64
	pos     []link.Bucket
	neg     []link.Bucket
}

// A role is what a selector reads from the series of a family.
type role uint8

const (
	roleValue  role = iota + 1 // a counter's or a gauge's value
	roleHist                   // a histogram
	roleCount                  // a histogram's count
	roleSum                    // a histogram's sum
	roleBucket                 // a histogram's cumulative bucket counts
)

// A sample holds the aggregate value of a selector for gauges.
type sample struct {
	found bool
	value float64
}

// wants is the name-only prefilter for link.CollectNamed. A scalar
// signal may name either a family or a histogram sample. Mean and
// Quantile can only name a whole family, even if its name ends in _sum.
func (o *registryReader) wants(name string) bool {
	for _, s := range o.sels {
		if s.match(name) != 0 {
			return true
		}
	}
	return false
}

// match returns roleValue for an exact match (bind checks the family
// kind), a histogram sample role for a suffix, or zero for no match.
func (s *selector) match(name string) role {
	rest, ok := cutName(s.name, name, false)
	if !ok {
		return 0
	}
	if rest == "" {
		return roleValue
	}
	if s.scalar {
		switch rest {
		case "_count":
			return roleCount
		case "_sum":
			return roleSum
		case "_bucket":
			return roleBucket
		}
	}
	return 0
}

// Family picks the selectors that read the family f. See link.Visitor.
func (o *registryReader) Family(f *link.Family) {
	now := time.Now()
	if o.readAt.IsZero() {
		o.readAt = now
	}
	o.active = o.active[:0]
	for _, s := range o.sels {
		if s.bind(f, &o.num) {
			s.bound = true
			s.readAt = now
			o.active = append(o.active, s)
		}
	}
}

// Series adds the values of s to the selectors that match it. See
// link.Visitor.
func (o *registryReader) Series(s *link.Series) {
	for _, sel := range o.active {
		if sel.matches(s.LabelValues) {
			o.add(sel, s)
		} else if sel.trackOverflow {
			o.addOverflow(sel, s)
		}
	}
}

const overflowLabelValue = "__overflow__"

func (o *registryReader) addOverflow(sel *selector, s *link.Series) {
	overflowed := false
	for i, j := range sel.labels {
		if j < 0 || j >= len(s.LabelValues) {
			return
		}
		v := s.LabelValues[j]
		if v == overflowLabelValue {
			overflowed = true
			continue
		}
		if v != sel.where[i].value {
			return
		}
	}
	if !overflowed {
		return
	}
	sel.overflowFound = true
	switch sel.role {
	case roleValue:
		switch o.family.Kind {
		case link.Counter:
			sel.overflowVal += float64(s.Uint)
		case link.IntGauge:
			sel.overflowVal += float64(s.Int)
		default:
			sel.overflowVal += s.Float
		}
	case roleCount:
		sel.overflowVal += float64(s.Count)
	case roleSum:
		sel.overflowVal += s.Sum
	}
}

// bind sets the role of s in the family f, and reports whether s reads it.
func (s *selector) bind(f *link.Family, num *[]byte) bool {
	r := s.match(f.Name)
	if r == 0 || r != roleValue && f.Kind != link.Histogram {
		return false
	}
	if r == roleValue && f.Kind == link.Histogram {
		r = roleHist
	}
	s.le = -1
	s.labels = s.labels[:0]
	for _, p := range s.where {
		i := labelIndex(f.LabelNames, p.name)
		if i < 0 {
			if p.value == "" && p.name != "le" {
				s.labels = append(s.labels, -1)
				continue
			}
			if r != roleBucket || p.name != "le" {
				return false
			}
			le := bucketIndex(f.Bounds, p.value, num)
			if le < 0 || s.le >= 0 && s.le != le {
				return false
			}
			s.le = le
		}
		s.labels = append(s.labels, i)
	}
	s.role = r
	return true
}

func (s *selector) matches(values []string) bool {
	for i, j := range s.labels {
		if j >= 0 && (j >= len(values) || values[j] != s.where[i].value) {
			return false
		}
	}
	return true
}

func (o *registryReader) add(sel *selector, s *link.Series) {
	c := &sel.cur
	c.found = true
	var val float64
	switch sel.role {
	case roleValue:
		switch o.family.Kind {
		case link.Counter:
			val = float64(s.Uint)
		case link.IntGauge:
			val = float64(s.Int)
		default:
			val = s.Float
		}
		c.value += val
	case roleCount:
		val = float64(s.Count)
		c.value += val
	case roleSum:
		val = s.Sum
		c.value += val
	case roleBucket:
		var n uint64
		for i, k := range s.Counts {
			n += k
			if i == sel.le {
				val = float64(n)
				break
			}
			if sel.le < 0 {
				val += float64(n)
			}
		}
		c.value += val
	case roleHist:
	}
	if !sel.perSeries {
		return
	}
	sd := sel.nextSeries()
	sd.key = appendSeriesKey(sd.key[:0], o.family.Name, s.LabelValues)
	if o.family.Func {
		sd.created = 0
	} else {
		sd.created = int64(s.Created)
	}
	sd.value = val
	sd.native = false
	sd.sum = 0
	sd.count = 0
	sd.les = sd.les[:0]
	sd.counts = sd.counts[:0]
	sd.pos = sd.pos[:0]
	sd.neg = sd.neg[:0]
	if sel.role == roleHist {
		sd.sum = s.Sum
		sd.count = float64(s.Count)
		if sel.buckets {
			if o.family.Native {
				sd.native = true
				sd.schema = s.Schema
				sd.zt = s.ZeroThreshold
				sd.zero = s.ZeroCount
				sd.pos = append(sd.pos, s.Positive...)
				sd.neg = append(sd.neg, s.Negative...)
			} else if len(s.Counts) == len(o.family.Bounds)+1 {
				sd.les = append(append(sd.les, o.family.Bounds...), math.Inf(1))
				var n uint64
				for _, k := range s.Counts {
					n += k
					sd.counts = append(sd.counts, float64(n))
				}
			}
		}
	}
}

func (s *selector) nextSeries() *seriesData {
	if s.seriesLen < len(s.series) {
		sd := &s.series[s.seriesLen]
		s.seriesLen++
		return sd
	}
	s.series = append(s.series, seriesData{})
	s.seriesLen++
	return &s.series[len(s.series)-1]
}

// appendSeriesKey encodes a family name and label values unambiguously into
// b without allocations.
func appendSeriesKey(b []byte, family string, values []string) []byte {
	b = binary.AppendUvarint(b, uint64(len(family)))
	b = append(b, family...)
	for _, v := range values {
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
	}
	return b
}

// cutName reports whether want starts with name as the text format writes
// it, and returns the rest of want. AppendText replaces the characters that
// classic names can't hold with underscores (see notch.WithUTF8Names), in
// label names if label is set.
func cutName(want, name string, label bool) (string, bool) {
	j := 0
	for i, r := range name {
		c := byte('_')
		if r < utf8.RuneSelf && classicChar(byte(r), i, label) {
			c = byte(r)
		}
		if j == len(want) || want[j] != c {
			return "", false
		}
		j++
	}
	return want[j:], true
}

func classicChar(c byte, i int, label bool) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c >= '0' && c <= '9' && i > 0 || c == ':' && !label
}

// labelIndex returns the index in names of the label name want, as the text
// format writes it, or -1.
func labelIndex(names []string, want string) int {
	for i, n := range names {
		if rest, ok := cutName(want, n, true); ok && rest == "" {
			return i
		}
	}
	return -1
}

// bucketIndex returns the index of the classic bucket whose le label the
// text format writes as le, len(bounds) for +Inf, or -1.
func bucketIndex(bounds []float64, le string, num *[]byte) int {
	if le == "+Inf" {
		return len(bounds)
	}
	for i, b := range bounds {
		*num = strconv.AppendFloat((*num)[:0], b, 'g', -1, 64)
		if string(*num) == le {
			return i
		}
	}
	return -1
}
