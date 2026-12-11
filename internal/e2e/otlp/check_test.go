// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch/otlp"
)

// A window is the ticks from+1 to to: what a series recorded in them is a
// delta, or with from 0, its cumulative values.
type window struct{ from, to int }

func (s *series) counter(w window) uint64 {
	var n uint64
	for k := w.from + 1; k <= w.to; k++ {
		n += s.add(k)
	}
	return n
}

func (s *series) floatCounter(w window) float64 {
	var n float64
	for k := w.from + 1; k <= w.to; k++ {
		n += s.addF(k)
	}
	return n
}

func (s *series) observations(w window) []float64 {
	var vs []float64
	for k := w.from + 1; k <= w.to; k++ {
		for _, o := range s.obs(k) {
			vs = append(vs, o.v)
		}
	}
	return vs
}

type wantExemplar struct {
	traceID, spanID string
	value           float64
	isInt           bool
}

// wantExemplars returns the latest exemplar of each slot recorded in the
// window.
func (f *family) wantExemplars(s *series, w window) []wantExemplar {
	slots := map[int]wantExemplar{}
	for k := w.from + 1; k <= w.to; k++ {
		if s.ex != 0 {
			tc := traceContext(s.ex, k, true)
			if f.kind == counterKind {
				slots[0] = wantExemplar{hex.EncodeToString(tc.TraceID[:]), hex.EncodeToString(tc.SpanID[:]), float64(s.add(k)), true}
			} else {
				slots[0] = wantExemplar{hex.EncodeToString(tc.TraceID[:]), hex.EncodeToString(tc.SpanID[:]), s.addF(k), false}
			}
		}
		if s.obs == nil {
			continue
		}
		for _, o := range s.obs(k) {
			if o.ex == 0 {
				continue
			}
			tc := traceContext(o.ex, k, o.span)
			e := wantExemplar{traceID: hex.EncodeToString(tc.TraceID[:]), value: o.v}
			if o.span {
				e.spanID = hex.EncodeToString(tc.SpanID[:])
			}
			slots[f.exemplarSlot(o.v)] = e
		}
	}
	var out []wantExemplar
	for _, e := range slots {
		out = append(out, e)
	}
	return out
}

// exemplarSlot is the slot of an exemplar of v: its classic bucket, or for
// native buckets only, its power of 4 modulo 8.
func (f *family) exemplarSlot(v float64) int {
	if len(f.bounds) > 0 {
		return classicBucket(f.bounds, v)
	}
	_, exp := math.Frexp(v)
	return ((exp - 1) >> 1) & 7
}

func classicBucket(bounds []float64, v float64) int {
	for i, b := range bounds {
		if v <= b {
			return i
		}
	}
	return len(bounds)
}

var zeroThreshold = math.Ldexp(1, -128)

// startSkew is how much earlier than the start of its point an exemplar's
// time may be, for a delta point after the first of its series. Exemplar
// times are on the registry's clock, its wall clock start plus its
// monotonic time, and such a point starts at the time of the previous
// point, on the wall clock, which macOS reads to the microsecond. Other
// points start at or before their exemplars, exactly, and start and
// exemplar times are at most the time of their point, exactly: the
// exporter raises a cumulative point's time to its start, which never
// moves, and clamps a delta's start and exemplar times to the point's
// time.
const startSkew = uint64(time.Millisecond)

// expIndex returns the OTLP index of the bucket of |v| at the scale: the
// i with base^i < |v| <= base^(i+1).
func expIndex(v float64, scale int) int {
	v = math.Abs(v)
	if frac, exp := math.Frexp(v); frac == 0.5 {
		j := exp - 1
		if scale >= 0 {
			return j<<scale - 1
		}
		return -((-j) >> -scale) - 1
	}
	return int(math.Ceil(math.Log2(v)*math.Ldexp(1, scale))) - 1
}

// nativeBuckets counts the observations in the zero bucket and the
// buckets of each sign at the scale.
func nativeBuckets(vs []float64, scale int) (zero uint64, pos, neg map[int]uint64) {
	pos, neg = map[int]uint64{}, map[int]uint64{}
	for _, v := range vs {
		switch {
		case math.Abs(v) <= zeroThreshold:
			zero++
		case v > 0:
			pos[expIndex(v, scale)]++
		default:
			neg[expIndex(v, scale)]++
		}
	}
	return zero, pos, neg
}

func denseBuckets(b *buckets) map[int]uint64 {
	m := map[int]uint64{}
	if b == nil {
		return m
	}
	for i, n := range b.BucketCounts {
		if n != 0 {
			m[b.Offset+i] = uint64(n)
		}
	}
	return m
}

func sumOf(vs []float64) float64 {
	var s float64
	for _, v := range vs {
		s += v
	}
	return s
}

func near(a, b float64) bool {
	return a == b || math.Abs(a-b) <= 1e-9*max(1, math.Abs(a), math.Abs(b))
}

// collectorFamily reports whether the name is of a family of the
// collectors package.
func collectorFamily(name string) bool {
	return strings.HasPrefix(name, "go_") || strings.HasPrefix(name, "notch_") || strings.HasPrefix(name, "process_")
}

// deltaKind reports whether the sums or histograms of a family are deltas
// with the temporality.
func deltaKind(f *family, name, kind string, temp otlp.Temporality) bool {
	switch {
	case kind != "sum" && kind != "histogram" && kind != "exponentialHistogram":
		return false
	case temp == otlp.Delta:
		return true
	case temp == otlp.LowMemory && kind == "sum":
		return !(collectorFamily(name) || f != nil && f.kind == counterFuncKind)
	}
	return temp == otlp.LowMemory
}

// check checks the requests of an exporter with the temporality, which
// exported after the ticks, field by field.
func (a *app) check(t *testing.T, reqs []request, temp otlp.Temporality, ticks []int) {
	t.Helper()
	if len(reqs) != len(ticks) {
		t.Fatalf("%d requests, want %d", len(reqs), len(ticks))
	}
	type last struct {
		tick        int
		start, time uint64
	}
	seen := map[string]last{}
	for i, r := range reqs {
		k := ticks[i]
		if len(r.ScopeMetrics) != 1 {
			t.Fatalf("request %d: %d scopes", i, len(r.ScopeMetrics))
		}
		sc := r.ScopeMetrics[0]
		if sc.Scope.Name != "github.com/novabyte/notch" || sc.Scope.Version != "" {
			t.Errorf("request %d: scope %+v, want github.com/novabyte/notch without a version (the module is replaced by a directory)", i, sc.Scope)
		}
		names := map[string]bool{}
		for _, m := range sc.Metrics {
			if names[m.Name] {
				t.Errorf("request %d: %s twice", i, m.Name)
			}
			names[m.Name] = true
			f := a.family(m.Name)
			d, kind := m.data()
			if f == nil && !collectorFamily(m.Name) {
				t.Errorf("request %d: unexpected metric %s", i, m.Name)
				continue
			}
			delta := deltaKind(f, m.Name, kind, temp)
			if kind == "sum" || kind == "histogram" || kind == "exponentialHistogram" {
				want := 2
				if delta {
					want = 1
				}
				if d.AggregationTemporality != want {
					t.Errorf("%s: aggregation temporality %d, want %d", m.Name, d.AggregationTemporality, want)
				}
			}
			if kind == "sum" && !d.IsMonotonic {
				t.Errorf("%s: sum isn't monotonic", m.Name)
			}
			if f != nil {
				f.checkMetric(t, &m, kind)
			}
			for j := range d.DataPoints {
				p := &d.DataPoints[j]
				attrs, _ := headers(p.Attributes)
				key := m.Name + "{" + labelsKey(attrs) + "}"
				prev, ok := seen[key]
				switch {
				case kind == "gauge":
					if p.StartTimeUnixNano != 0 {
						t.Errorf("%s: gauge with a start time", key)
					}
				case f != nil && f.kind == counterFuncKind && (!delta || !ok):
					// A counter func's start isn't known: its cumulative
					// points and its first delta have none.
					if p.StartTimeUnixNano != 0 {
						t.Errorf("%s: counter func with the start %d", key, p.StartTimeUnixNano)
					}
				case p.StartTimeUnixNano == 0 || p.StartTimeUnixNano > p.TimeUnixNano:
					t.Errorf("%s: start %d, time %d", key, p.StartTimeUnixNano, p.TimeUnixNano)
				case ok && delta && uint64(p.StartTimeUnixNano) != prev.time:
					t.Errorf("%s: delta starts at %d, not at the previous point's time %d", key, p.StartTimeUnixNano, prev.time)
				case ok && !delta && uint64(p.StartTimeUnixNano) != prev.start:
					t.Errorf("%s: cumulative start moved from %d to %d", key, prev.start, p.StartTimeUnixNano)
				}
				seen[key] = last{k, uint64(p.StartTimeUnixNano), uint64(p.TimeUnixNano)}
				if f == nil {
					continue
				}
				s := f.seriesOf(attrs)
				if s == nil {
					t.Errorf("%s: unexpected series", key)
					continue
				}
				w := window{0, k}
				if delta && ok {
					w.from = prev.tick
				}
				f.checkPoint(t, key, s, p, w)
			}
		}
		for _, f := range a.fams {
			if !names[f.name] {
				t.Errorf("request %d: no %s", i, f.name)
			}
		}
	}
}

func (f *family) checkMetric(t *testing.T, m *metric, kind string) {
	t.Helper()
	want := map[famKind]string{counterKind: "sum", floatCounterKind: "sum", counterFuncKind: "sum", histogramKind: "histogram"}[f.kind]
	if want == "" {
		want = "gauge"
	}
	if f.native {
		want = "exponentialHistogram"
	}
	if kind != want {
		t.Errorf("%s: %s, want %s", f.name, kind, want)
	}
	if m.Unit != f.ucum {
		t.Errorf("%s: unit %q, want %q", f.name, m.Unit, f.ucum)
	}
	if m.Description != f.help {
		t.Errorf("%s: description %q, want %q", f.name, m.Description, f.help)
	}
}

func (f *family) checkPoint(t *testing.T, key string, s *series, p *point, w window) {
	t.Helper()
	value := func() (float64, bool) {
		switch {
		case p.AsInt != nil:
			return float64(*p.AsInt), true
		case p.AsDouble != nil:
			return float64(*p.AsDouble), false
		}
		return 0, false
	}
	switch f.kind {
	case counterKind:
		want := s.counter(w)
		switch {
		case want > math.MaxInt64:
			if p.AsDouble == nil || float64(*p.AsDouble) != float64(want) {
				t.Errorf("%s: %+v, want as_double %v", key, p, float64(want))
			}
		case want == 0:
			if v, _ := value(); v != 0 {
				t.Errorf("%s: %v, want 0", key, v)
			}
		case p.AsInt == nil || uint64(*p.AsInt) != want:
			t.Errorf("%s: as_int %v (as_double %v), want as_int %d", key, p.AsInt, p.AsDouble, want)
		}
	case floatCounterKind, counterFuncKind:
		want := 0.0
		if f.kind == floatCounterKind {
			want = s.floatCounter(w)
		} else {
			want = s.value(w.to) - s.value(w.from)
		}
		if v, isInt := value(); isInt || !near(v, want) {
			t.Errorf("%s: %v (as_int %v), want as_double %v", key, v, isInt, want)
		}
	case gaugeKind, gaugeFuncKind:
		if v, isInt := value(); isInt || v != s.value(w.to) {
			t.Errorf("%s: %v (as_int %v), want as_double %v", key, v, isInt, s.value(w.to))
		}
	case intGaugeKind:
		if p.AsInt == nil || int64(*p.AsInt) != s.ivalue(w.to) {
			t.Errorf("%s: as_int %v, want %d", key, p.AsInt, s.ivalue(w.to))
		}
	case histogramKind:
		vs := s.observations(w)
		if uint64(p.Count) != uint64(len(vs)) || !near(float64(p.Sum), sumOf(vs)) {
			t.Errorf("%s: count %d and sum %v, want %d and %v", key, p.Count, p.Sum, len(vs), sumOf(vs))
		}
		if p.Min != nil || p.Max != nil {
			t.Errorf("%s: min %v and max %v, want none", key, p.Min, p.Max)
		}
		if f.native {
			checkNative(t, key, f, p, vs)
		} else {
			want := make([]uint64, len(f.bounds)+1)
			for _, v := range vs {
				want[classicBucket(f.bounds, v)]++
			}
			got := make([]uint64, len(p.BucketCounts))
			for i, n := range p.BucketCounts {
				got[i] = uint64(n)
			}
			bounds := make([]float64, len(p.ExplicitBounds))
			for i, b := range p.ExplicitBounds {
				bounds[i] = float64(b)
			}
			if !slices.Equal(got, want) || !slices.Equal(bounds, f.bounds) {
				t.Errorf("%s: buckets %v with bounds %v, want %v with %v", key, got, bounds, want, f.bounds)
			}
		}
	}
	checkExemplars(t, key, p, f.wantExemplars(s, w), w.from > 0)
}

func checkNative(t *testing.T, key string, f *family, p *point, vs []float64) {
	t.Helper()
	if f.scale != anyScale && p.Scale != f.scale || p.Scale < -4 || p.Scale > 8 {
		t.Errorf("%s: scale %d, want %d", key, p.Scale, f.scale)
	}
	if float64(p.ZeroThreshold) != zeroThreshold {
		t.Errorf("%s: zero threshold %v, want %v", key, p.ZeroThreshold, zeroThreshold)
	}
	if len(p.BucketCounts) > 0 || len(p.ExplicitBounds) > 0 {
		t.Errorf("%s: classic buckets in an exponential histogram", key)
	}
	zero, pos, neg := nativeBuckets(vs, p.Scale)
	gotPos, gotNeg := denseBuckets(p.Positive), denseBuckets(p.Negative)
	if uint64(p.ZeroCount) != zero || !maps.Equal(gotPos, pos) || !maps.Equal(gotNeg, neg) {
		t.Errorf("%s: scale %d, zero %d, positive %v, negative %v; want zero %d, positive %v, negative %v", key, p.Scale, p.ZeroCount, gotPos, gotNeg, zero, pos, neg)
	}
}

// checkExemplars checks the exemplars of a point, a delta after the first
// of its series if later is set.
func checkExemplars(t *testing.T, key string, p *point, want []wantExemplar, later bool) {
	t.Helper()
	skew := uint64(0)
	if later {
		skew = startSkew
	}
	if len(p.Exemplars) != len(want) {
		t.Errorf("%s: %d exemplars, want %d: %+v", key, len(p.Exemplars), len(want), p.Exemplars)
		return
	}
	for _, w := range want {
		i := slices.IndexFunc(p.Exemplars, func(e exemplar) bool { return e.TraceID == w.traceID })
		if i < 0 {
			t.Errorf("%s: no exemplar with trace ID %s", key, w.traceID)
			continue
		}
		e := p.Exemplars[i]
		ok := e.SpanID == w.spanID && len(e.FilteredAttributes) == 0 &&
			uint64(e.TimeUnixNano)+skew >= uint64(p.StartTimeUnixNano) && e.TimeUnixNano <= p.TimeUnixNano
		if w.isInt {
			ok = ok && e.AsInt != nil && float64(*e.AsInt) == w.value
		} else {
			ok = ok && e.AsDouble != nil && float64(*e.AsDouble) == w.value
		}
		if !ok {
			t.Errorf("%s: exemplar %+v (as_int %v, as_double %v), want %+v within the point's %d to %d", key, e, e.AsInt, e.AsDouble, w, p.StartTimeUnixNano, p.TimeUnixNano)
		}
	}
}

// escapeName escapes a name with underscores, as OpenMetrics output does
// for scrapers without UTF-8 support.
func escapeName(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == ':' {
			return r
		}
		return '_'
	}, s)
}

// createdSamples parses the _created samples of an OpenMetrics scrape,
// by family and labels without empty values, in Unix nanoseconds.
func createdSamples(t *testing.T, om []byte) map[string]uint64 {
	t.Helper()
	created := map[string]uint64{}
	sc := bufio.NewScanner(bytes.NewReader(om))
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		name, rest, _ := strings.Cut(line, " ")
		labels := ""
		if i := strings.IndexByte(line, '{'); i >= 0 {
			name = line[:i]
			j := strings.LastIndexByte(line, '}')
			labels, rest = line[i+1:j], strings.TrimSpace(line[j+1:])
		}
		value, _, _ := strings.Cut(rest, " ")
		attrs := map[string]string{}
		for labels != "" {
			k, v, _ := strings.Cut(labels, `="`)
			end := 0
			for end < len(v) && v[end] != '"' {
				if v[end] == '\\' {
					end++
				}
				end++
			}
			if val, err := strconv.Unquote(`"` + v[:end] + `"`); err == nil && val != "" {
				attrs[k] = val
			}
			labels = strings.TrimPrefix(v[min(end+1, len(v)):], ",")
		}
		base, ok := strings.CutSuffix(name, "_created")
		if !ok {
			continue
		}
		secs, frac, _ := strings.Cut(value, ".")
		s, err1 := strconv.ParseUint(secs, 10, 64)
		ns, err2 := strconv.ParseUint((frac + "000000000")[:9], 10, 64)
		if err1 != nil || err2 != nil {
			t.Fatalf("OpenMetrics: invalid _created value in %q", line)
		}
		created[base+"{"+labelsKey(attrs)+"}"] = s*1e9 + ns
	}
	return created
}

// createdKey returns the key of createdSamples of a series of an OTLP
// metric.
func createdKey(name, kind string, attrs map[string]string) string {
	if kind == "sum" {
		name = strings.TrimSuffix(name, "_total")
	}
	escaped := map[string]string{}
	for k, v := range attrs {
		escaped[escapeName(k)] = v
	}
	return escapeName(name) + "{" + labelsKey(escaped) + "}"
}

// checkCreated checks that the start time of every sum and histogram point
// is the _created sample of its series in an OpenMetrics scrape of the
// registry, to the nanosecond: of every point, or with deltas, of the
// first of each series. A delta starts at its point's time if that's
// earlier.
func (a *app) checkCreated(t *testing.T, reqs []request, om []byte, firstOnly bool) {
	t.Helper()
	created := createdSamples(t, om)
	compared := 0
	done := map[string]bool{}
	for _, r := range reqs {
		for _, m := range r.metrics(t) {
			d, kind := m.data()
			if kind == "gauge" {
				continue
			}
			if f := a.family(m.Name); f != nil && f.kind == counterFuncKind {
				continue
			}
			for _, p := range d.DataPoints {
				attrs, _ := headers(p.Attributes)
				key := createdKey(m.Name, kind, attrs)
				if firstOnly && done[key] {
					continue
				}
				done[key] = true
				want, ok := created[key]
				if d.AggregationTemporality == 1 {
					want = min(want, uint64(p.TimeUnixNano))
				}
				switch {
				case !ok:
					t.Errorf("%s: no _created sample %s in the OpenMetrics scrape", m.Name, key)
				case uint64(p.StartTimeUnixNano) != want:
					t.Errorf("%s: start %d, _created %d (%+d ns)", key, p.StartTimeUnixNano, want, int64(p.StartTimeUnixNano)-int64(want))
				}
				compared++
			}
		}
	}
	t.Logf("%d start times equal the _created samples", compared)
}
