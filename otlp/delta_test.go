// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// deltaTest encodes the requests of a registry with delta temporality,
// and with cumulative temporality to read the start times of its series.
// Both start the registry's clock at the Unix epoch, so a series' first
// start time is its link.Series.Created. Each delta encoding is made in
// JSON too, by an encoder of its own, and must decode to the same.
type deltaTest struct {
	t              *testing.T
	r              *notch.Registry
	e, json, cumul *encoder
	temporality    map[string]uint64
}

func newDeltaTest(t *testing.T, r *notch.Registry, async bool) *deltaTest {
	e := newEncoder(nil, modulePath, "", time.Unix(0, 0))
	e.deltas = newDeltas(async)
	json := newEncoder(nil, modulePath, "", time.Unix(0, 0))
	json.deltas = newDeltas(async)
	return &deltaTest{t: t, r: r, e: e, json: json, cumul: newEncoder(nil, modulePath, "", time.Unix(0, 0))}
}

// tick waits until the clock of r moves on, so an encoding that starts
// next starts after what was recorded before the call. Windows' clock
// moves on only every few milliseconds.
func tick(r *notch.Registry) {
	_, start := link.Clock(r)
	for {
		if _, now := link.Clock(r); now > start {
			return
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// points returns the points of a request by metric name and attributes,
// such as c_total{k=a}, and records the temporality of each metric.
func (d *deltaTest) points(b []byte) map[string]point {
	d.t.Helper()
	d.temporality = make(map[string]uint64)
	out := make(map[string]point)
	for _, m := range decodeRequest(d.t, b).metrics {
		d.temporality[m.name] = m.temporality
		for _, p := range m.points {
			out[m.name+"{"+strings.Join(p.attrs, ",")+"}"] = p
		}
	}
	return out
}

// encode encodes a request at now, in seconds, staged as an export's if
// stage is set.
func (d *deltaTest) encode(now int64, stage bool) map[string]point {
	d.t.Helper()
	b, _ := d.e.encode(context.Background(), nil, d.r, time.Unix(now, 0), stage)
	js, _ := d.json.encodeJSON(context.Background(), nil, d.r, time.Unix(now, 0), stage)
	if got, want := decodeJSONRequest(d.t, js).render(), decodeRequest(d.t, b).render(); got != want {
		d.t.Errorf("JSON:\n%s\nprotobuf:\n%s", got, want)
	}
	return d.points(b)
}

// commit commits the export in flight, and discard discards it.
func (d *deltaTest) commit() {
	d.e.deltas.commit()
	d.json.deltas.commit()
}

func (d *deltaTest) discard() {
	d.e.deltas.discard()
	d.json.deltas.discard()
}

// states returns the number of states of series the encoders keep.
func (d *deltaTest) states() int {
	d.t.Helper()
	n := len(d.e.states.series)
	if m := len(d.json.states.series); m != n {
		d.t.Errorf("the JSON encoder keeps %d states, the protobuf one %d", m, n)
	}
	return n
}

// export encodes a request at now, in seconds, as an export that
// succeeds.
func (d *deltaTest) export(now int64) map[string]point {
	d.t.Helper()
	p := d.encode(now, true)
	d.commit()
	return p
}

// starts returns the start times of the cumulative points.
func (d *deltaTest) starts() map[string]uint64 {
	d.t.Helper()
	// Late enough that no start time is clamped to it.
	b, _ := d.cumul.encode(context.Background(), nil, d.r, time.Unix(1<<32, 0), false)
	out := make(map[string]uint64)
	for k, p := range d.points(b) {
		out[k] = p.start
	}
	return out
}

// check compares the points with want, each a value and a start time,
// such as "int 5 @1s", "count=1 sum=0.5 buckets=[1 0] @123" (a start
// time in nanoseconds) or "exp count=1 ..." (see renderExponential), and
// their time with now, in seconds.
func (d *deltaTest) check(got map[string]point, now int64, want map[string]string) {
	d.t.Helper()
	for k, w := range want {
		p, ok := got[k]
		if !ok {
			d.t.Errorf("no point %s", k)
			continue
		}
		v := p.value
		if strings.HasPrefix(w, "count=") {
			v = fmt.Sprintf("count=%d sum=%v buckets=%v", p.count, p.sum, p.buckets)
		}
		if strings.HasPrefix(w, "exp ") {
			v = "exp " + p.renderExponential()
		}
		i := strings.LastIndex(w, " @")
		if i < 0 {
			d.t.Fatalf("%s: want %q has no start time", k, w)
		}
		start, err := strconv.ParseUint(strings.TrimSuffix(w[i+2:], "s"), 10, 64)
		if err != nil {
			d.t.Fatalf("%s: want %q: %v", k, w, err)
		}
		if strings.HasSuffix(w, "s") {
			start *= uint64(time.Second)
		}
		at := fmt.Sprint(p.start)
		if p.start%uint64(time.Second) == 0 {
			at = fmt.Sprintf("%ds", p.start/uint64(time.Second))
		}
		if v != w[:i] || p.start != start || p.time != uint64(now)*uint64(time.Second) {
			d.t.Errorf("%s: got %s @%s until %d, want %s until %d", k, v, at, p.time, w, now)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			d.t.Errorf("unexpected point %s", k)
		}
	}
}

// TestDeltaSequence follows the deltas of each kind of sum and of
// histograms over several exports, and checks that gauges, int gauges
// with integer values too, stay gauges. A counter func's first delta has no
// start, since its start isn't known.
func TestDeltaSequence(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	fc := notch.Must(r.Scope().FloatCounter("f_total", ""))
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1}))
	g := notch.Must(r.Scope().Gauge("g", ""))
	ig := notch.Must(r.Scope().IntGaugeVec("depth", "", []string{"q"})).With("a")
	var fn float64
	if _, err := r.Scope().CounterFunc("fn_total", "", func() float64 { return fn }); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().GaugeFunc("gf", "", func() float64 { return fn }); err != nil {
		t.Fatal(err)
	}
	d := newDeltaTest(t, r, true)
	st := d.starts()

	c.Add(5)
	fc.Add(1.5)
	h.Observe(0.5)
	g.Set(3)
	ig.Set(7)
	fn = 10
	d.check(d.export(1), 1, map[string]string{
		"c_total{}":  fmt.Sprintf("int 5 @%d", st["c_total{}"]),
		"f_total{}":  fmt.Sprintf("double 1.5 @%d", st["f_total{}"]),
		"fn_total{}": "double 10 @0s",
		"h{}":        fmt.Sprintf("count=1 sum=0.5 buckets=[1 0] @%d", st["h{}"]),
		"g{}":        "double 3 @0s",
		"gf{}":       "double 10 @0s",
		"depth{q=a}": "int 7 @0s",
	})
	for _, name := range []string{"c_total", "f_total", "fn_total", "h"} {
		if d.temporality[name] != protoDelta {
			t.Errorf("%s: temporality %d", name, d.temporality[name])
		}
	}

	c.Add(2)
	fc.Add(0.25)
	h.Observe(2)
	h.Observe(0.25)
	g.Set(1)
	ig.Set(3)
	fn = 15
	d.check(d.export(2), 2, map[string]string{
		"c_total{}":  "int 2 @1s",
		"f_total{}":  "double 0.25 @1s",
		"fn_total{}": "double 5 @1s",
		"h{}":        "count=2 sum=2.25 buckets=[1 1] @1s",
		"g{}":        "double 1 @0s",
		"gf{}":       "double 15 @0s",
		"depth{q=a}": "int 3 @0s",
	})

	ig.Set(math.MinInt64)
	d.check(d.export(3), 3, map[string]string{
		"c_total{}":  "int 0 @2s",
		"f_total{}":  "double 0 @2s",
		"fn_total{}": "double 0 @2s",
		"h{}":        "count=0 sum=0 buckets=[0 0] @2s",
		"g{}":        "double 1 @0s",
		"gf{}":       "double 15 @0s",
		"depth{q=a}": "int -9223372036854775808 @0s",
	})
}

// addTestCollector adds a collector to r, as the collectors package adds
// them, with a counter, a float counter, a labeled counter and a histogram
// whose values it sets from *n at the start of every scrape.
func addTestCollector(t *testing.T, r *notch.Registry, n *uint64) {
	t.Helper()
	_, err := link.AddCollector(r.Scope(), "test", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{
			{Kind: link.Counter, Name: "col_total"},
			{Kind: link.FloatCounter, Name: "colf_total"},
			{Kind: link.Counter, Name: "colv_total", LabelNames: []string{"k"}},
			{Kind: link.Histogram, Name: "colh", Bounds: []float64{1}},
		})
		if err != nil {
			return nil, err
		}
		c, f, cv, h := ms[0].(*notch.Counter), ms[1].(*notch.FloatCounter), ms[2].(*notch.CounterVec), ms[3].(*notch.Histogram)
		return func() {
			link.SetCounter(c, *n)
			link.SetFloatCounter(f, float64(*n)/2)
			link.SetCounter(cv.With("a"), 2**n)
			link.LoadHistogram(h, []uint64{*n, 1}, float64(*n))
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// deltaFamilies returns the families of the series e keeps delta values
// of, sorted.
func deltaFamilies(e *encoder) []string {
	names := make(map[uint32]string)
	for name, n := range e.states.fams {
		names[n] = name
	}
	var out []string
	for _, st := range e.states.series {
		if st.delta != nil {
			out = append(out, names[st.fam])
		}
	}
	slices.Sort(out)
	return out
}

// TestDeltaLowMemoryCollectors checks that low memory temporality keeps
// counter funcs and the counters of collectors cumulative, without delta
// values, and sends the collectors' histograms as deltas, and that delta
// temporality sends them all as deltas, in protobuf and in JSON.
func TestDeltaLowMemoryCollectors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		async  bool
		want   func(st map[string]uint64) map[string]string
		deltas []string
	}{
		{
			name: "LowMemory",
			want: func(st map[string]uint64) map[string]string {
				return map[string]string{
					"c_total{}":       "int 1 @1s",
					"fn_total{}":      "double 7 @0s",
					"col_total{}":     fmt.Sprintf("int 5 @%d", st["col_total{}"]),
					"colf_total{}":    fmt.Sprintf("double 2.5 @%d", st["colf_total{}"]),
					"colv_total{k=a}": fmt.Sprintf("int 10 @%d", st["colv_total{k=a}"]),
					"colh{}":          "count=2 sum=2 buckets=[2 0] @1s",
				}
			},
			deltas: []string{"c_total", "colh"},
		},
		{
			name:  "Delta",
			async: true,
			want: func(map[string]uint64) map[string]string {
				return map[string]string{
					"c_total{}":       "int 1 @1s",
					"fn_total{}":      "double 0 @1s",
					"col_total{}":     "int 2 @1s",
					"colf_total{}":    "double 1 @1s",
					"colv_total{k=a}": "int 4 @1s",
					"colh{}":          "count=2 sum=2 buckets=[2 0] @1s",
				}
			},
			deltas: []string{"c_total", "col_total", "colf_total", "colh", "colv_total", "fn_total"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := notch.NewRegistry()
			c := notch.Must(r.Scope().Counter("c_total", ""))
			if _, err := r.Scope().CounterFunc("fn_total", "", func() float64 { return 7 }); err != nil {
				t.Fatal(err)
			}
			n := uint64(3)
			addTestCollector(t, r, &n)
			d := newDeltaTest(t, r, tc.async)
			st := d.starts()
			c.Add(3)
			d.export(1)
			c.Inc()
			n = 5
			d.check(d.export(2), 2, tc.want(st))
			for name, temporality := range d.temporality {
				want := uint64(protoDelta)
				if !tc.async && name != "c_total" && name != "colh" {
					want = protoCumulative
				}
				if temporality != want {
					t.Errorf("%s: temporality %d, want %d", name, temporality, want)
				}
			}
			for _, e := range []*encoder{d.e, d.json} {
				if got := deltaFamilies(e); !slices.Equal(got, tc.deltas) {
					t.Errorf("delta values of %q, want %q", got, tc.deltas)
				}
			}
		})
	}
}

// TestDeltaFailed checks that the deltas after failed exports, and after
// encodings that weren't exports, count from the last successful export.
func TestDeltaFailed(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1}))
	d := newDeltaTest(t, r, true)
	c.Add(5)
	h.Observe(0.5)
	d.export(1)

	c.Add(1)
	h.Observe(2)
	d.check(d.encode(2, true), 2, map[string]string{
		"c_total{}": "int 1 @1s",
		"h{}":       "count=1 sum=2 buckets=[0 1] @1s",
	})
	d.discard()
	c.Add(1)
	d.check(d.encode(3, false), 3, map[string]string{
		"c_total{}": "int 2 @1s",
		"h{}":       "count=1 sum=2 buckets=[0 1] @1s",
	})
	c.Add(1)
	d.check(d.export(4), 4, map[string]string{
		"c_total{}": "int 3 @1s",
		"h{}":       "count=1 sum=2 buckets=[0 1] @1s",
	})
	d.check(d.export(5), 5, map[string]string{
		"c_total{}": "int 0 @4s",
		"h{}":       "count=0 sum=0 buckets=[0 0] @4s",
	})
}

// TestDeltaReset checks that values that go down start again from the
// last export.
func TestDeltaReset(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().Counter("c_total", ""))
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1}, notch.WithStripes(1)))
	fn := 10.0
	if _, err := r.Scope().CounterFunc("fn_total", "", func() float64 { return fn }); err != nil {
		t.Fatal(err)
	}
	d := newDeltaTest(t, r, true)
	// A collector sets its counters and loads its histograms.
	link.SetCounter(c, 100)
	link.LoadHistogram(h, []uint64{4, 2}, 9)
	d.export(1)

	link.SetCounter(c, 30)
	link.LoadHistogram(h, []uint64{5, 0}, 1)
	fn = 4
	d.check(d.export(2), 2, map[string]string{
		"c_total{}":  "int 30 @1s",
		"h{}":        "count=5 sum=1 buckets=[5 0] @1s",
		"fn_total{}": "double 4 @1s",
	})
	link.SetCounter(c, 35)
	link.LoadHistogram(h, []uint64{6, 1}, 3)
	fn = 4.5
	d.check(d.export(3), 3, map[string]string{
		"c_total{}":  "int 5 @2s",
		"h{}":        "count=2 sum=2 buckets=[1 1] @2s",
		"fn_total{}": "double 0.5 @2s",
	})
}

// TestDeltaNaN checks that a NaN of a counter func, or of the sum of a
// histogram a collector loads, is sent, but not counted from: the next
// delta counts from the value before it.
func TestDeltaNaN(t *testing.T) {
	r := notch.NewRegistry()
	fn := 100.0
	if _, err := r.Scope().CounterFunc("fn_total", "", func() float64 { return fn }); err != nil {
		t.Fatal(err)
	}
	h := notch.Must(r.Scope().Histogram("h", "", []float64{1}, notch.WithStripes(1)))
	d := newDeltaTest(t, r, true)
	st := d.starts()
	link.LoadHistogram(h, []uint64{1, 0}, 1)
	d.check(d.export(1), 1, map[string]string{
		"fn_total{}": "double 100 @0s",
		"h{}":        fmt.Sprintf("count=1 sum=1 buckets=[1 0] @%d", st["h{}"]),
	})
	fn = math.NaN()
	link.LoadHistogram(h, []uint64{2, 0}, math.NaN())
	d.check(d.export(2), 2, map[string]string{"fn_total{}": "double NaN @1s", "h{}": "count=1 sum=NaN buckets=[1 0] @1s"})
	fn = 110
	link.LoadHistogram(h, []uint64{3, 0}, 3)
	d.check(d.export(3), 3, map[string]string{"fn_total{}": "double 10 @2s", "h{}": "count=1 sum=2 buckets=[1 0] @2s"})
	fn = 120
	d.check(d.export(4), 4, map[string]string{"fn_total{}": "double 10 @3s", "h{}": "count=0 sum=0 buckets=[0 0] @3s"})
}

// TestDeltaDeleted checks that a series deleted and created again starts
// a new delta stream, and that an export in flight doesn't commit the
// values of the deleted series to the new one.
func TestDeltaDeleted(t *testing.T) {
	r := notch.NewRegistry()
	cv := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
	d := newDeltaTest(t, r, true)
	cv.With("a").Add(5)
	cv.With("b").Add(1)
	d.export(1)

	cv.With("a").Add(1)
	d.encode(2, true)
	if !cv.Delete("a") {
		t.Fatal("not deleted")
	}
	cv.With("a").Add(2)
	st := d.starts()
	d.check(d.encode(3, false), 3, map[string]string{
		"c_total{k=a}": fmt.Sprintf("int 2 @%d", st["c_total{k=a}"]),
		"c_total{k=b}": "int 0 @1s",
	})
	d.commit()
	d.check(d.export(4), 4, map[string]string{
		"c_total{k=a}": fmt.Sprintf("int 2 @%d", st["c_total{k=a}"]),
		"c_total{k=b}": "int 0 @2s",
	})
	d.check(d.export(5), 5, map[string]string{
		"c_total{k=a}": "int 0 @4s",
		"c_total{k=b}": "int 0 @4s",
	})
}

// TestDeltaDeletedSameTime checks TestDeltaDeleted's cases with the series
// deleted and created again at the same time on the registry's clock, as
// on Windows, whose clock moves on only every few milliseconds, so the two
// series have the same link.Series.Created.
func TestDeltaDeletedSameTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		// A series created at once would start at 0, the encoders'
		// epoch, where a delta can't start. In the bubble, the clock moves
		// on only when the test sleeps.
		time.Sleep(time.Millisecond)
		cv := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
		d := newDeltaTest(t, r, true)
		cv.With("a").Add(5)
		start := d.starts()["c_total{k=a}"]
		d.export(1)

		cv.With("a").Add(1)
		d.encode(2, true)
		if !cv.Delete("a") {
			t.Fatal("not deleted")
		}
		cv.With("a").Add(2)
		if again := d.starts()["c_total{k=a}"]; again != start {
			t.Fatalf("created again at %d, want the first series' time, %d", again, start)
		}
		want := map[string]string{"c_total{k=a}": fmt.Sprintf("int 2 @%d", start)}
		d.check(d.encode(3, false), 3, want)
		d.commit()
		d.check(d.export(4), 4, want)
	})
}

// TestDeltaStates checks that a series idle expiry dropped keeps its state
// while it may come back, and that the state of a series dropped or
// deleted goes once the garbage collector frees it, in any encoding, and
// doesn't change otherwise. A series that comes back keeps its start time,
// and one created again under the same labels gets a new one.
func TestDeltaStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		// A series created at once would start at 0, the encoders'
		// epoch, where a delta can't start.
		time.Sleep(time.Millisecond)
		cv := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}, notch.WithIdleTimeout(100*time.Millisecond)))
		held := cv.With("held")
		held.Add(5)
		func() { cv.With("dropped").Add(3) }()
		dv := notch.Must(r.Scope().CounterVec("d_total", "", []string{"k"}))
		for i := range 4 {
			dv.With(fmt.Sprint(i)).Inc()
		}
		d := newDeltaTest(t, r, true)
		before := d.starts()
		d.export(1)
		dv.Delete("0")
		dv.Delete("1")
		for i := range 2 {
			time.Sleep(200 * time.Millisecond)
			d.export(int64(2 + i))
		}
		d.check(d.export(4), 4, map[string]string{"d_total{k=2}": "int 0 @3s", "d_total{k=3}": "int 0 @3s"})
		runtime.GC()
		runtime.GC()
		d.encode(5, false)
		if n := d.states(); n != 3 {
			t.Errorf("state of %d series, want the held one and those of d_total left", n)
		}

		held.Add(2)
		cv.With("dropped").Inc()
		st := d.starts()
		d.check(d.export(6), 6, map[string]string{
			"c_total{k=held}":    "int 2 @1s",
			"c_total{k=dropped}": fmt.Sprintf("int 1 @%d", st["c_total{k=dropped}"]),
			"d_total{k=2}":       "int 0 @4s",
			"d_total{k=3}":       "int 0 @4s",
		})
		if h0, h1 := before["c_total{k=held}"], st["c_total{k=held}"]; h1 != h0 {
			t.Errorf("held series: start %d, then %d, want it kept", h0, h1)
		}
		if d0, d1 := before["c_total{k=dropped}"], st["c_total{k=dropped}"]; d1 != d0+uint64(400*time.Millisecond) {
			t.Errorf("series created again: start %d, then %d, want 400ms later", d0, d1)
		}

		dv.Reset()
		d.export(7)
		runtime.GC()
		runtime.GC()
		d.export(8)
		if n := d.states(); n != 2 {
			t.Errorf("state of %d series, want those of c_total", n)
		}
	})
}

// TestDeltaStateAdded checks that a series whose state has no delta values,
// as one an encoder kept for its attributes alone, gets them: its first
// delta counts its whole value from its start.
func TestDeltaStateAdded(t *testing.T) {
	r := notch.NewRegistry()
	c := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"})).With("a")
	c.Add(5)
	d := newDeltaTest(t, r, true)
	st := d.starts()
	for _, e := range []*encoder{d.e, d.json} {
		deltas := e.deltas
		e.deltas = nil
		e.encode(context.Background(), nil, r, time.Unix(1, 0), false)
		e.deltas = deltas
		if n := len(e.states.series); n != 1 || e.states.order[0].delta != nil {
			t.Fatalf("%d states, want 1 without delta values", n)
		}
	}
	d.check(d.export(2), 2, map[string]string{"c_total{k=a}": fmt.Sprintf("int 5 @%d", st["c_total{k=a}"])})
	c.Add(2)
	d.check(d.export(3), 3, map[string]string{"c_total{k=a}": "int 2 @2s"})
}

// TestExportDelta follows deltas over exports in each protocol, whose
// responses are in its encoding: a failure's changes go with the next
// export, and a partial success commits them, so the next delta starts
// where it ended.
func TestExportDelta(t *testing.T) {
	status := string(wire.AppendString(wire.AppendVarint(nil, 1, 3), 2, "no"))
	for _, tc := range []struct {
		name, protocol, ctype string
		failed, partial, ok   string
	}{
		{"Protobuf", "http/protobuf", protobufContentType, status, string(encodeResponse(1, "rejected")), string(encodeResponse(0, ""))},
		{"JSON", "http/json", jsonContentType, `{"message":"no"}`, `{"partialSuccess":{"rejectedDataPoints":"1","errorMessage":"rejected"}}`, "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := notch.NewRegistry()
			c := notch.Must(r.Scope().Counter("c_total", "", notch.WithExemplars()))
			notch.Must(r.Scope().Gauge("g", "")).Set(1)
			h := notch.Must(r.Scope().Histogram("h", "", []float64{1}))
			rc, url := newReceiver(t)
			rc.ctype = tc.ctype
			e := mustExporter(t, r, Config{Endpoint: url, Protocol: tc.protocol, Temporality: Delta})
			var end uint64
			for i, step := range []struct {
				add       uint64
				exemplar  bool
				observe   float64
				status    int
				body      string
				want      error
				c, h      string
				exemplars int
			}{
				{5, true, 0.5, 0, "", nil, "int 5", "[1 0]", 1},
				{2, true, 2, http.StatusBadRequest, tc.failed, &StatusError{StatusCode: 400, Message: "no"}, "int 2", "[0 1]", 1},
				{1, true, 0.5, 0, tc.partial, &PartialSuccessError{Rejected: 1, Message: "rejected"}, "int 3", "[1 1]", 1},
				{4, false, 3, 0, tc.ok, nil, "int 4", "[0 1]", 0},
				{0, false, -1, 0, "", nil, "int 0", "[1 0]", 0},
			} {
				if step.exemplar {
					c.AddWithExemplar(step.add, traceContext(byte(i+1), false))
				} else {
					c.Add(step.add)
				}
				h.Observe(step.observe)
				rc.mu.Lock()
				rc.status, rc.body = step.status, []byte(step.body)
				rc.mu.Unlock()
				tick(r)
				checkExportErr(t, e.Export(t.Context()), step.want)
				reqs, _ := rc.requests(t)
				if len(reqs) != i+1 {
					t.Fatalf("export %d: %d requests, want %d", i, len(reqs), i+1)
				}
				req := reqs[i]
				if len(req.metrics) != 3 || req.metrics[1].data != "gauge" || len(req.metrics[0].points) != 1 || len(req.metrics[2].points) != 1 {
					t.Fatalf("export %d:\n%s", i, req.render())
				}
				cm, hm := req.metrics[0], req.metrics[2]
				p := cm.points[0]
				if cm.temporality != protoDelta || hm.temporality != protoDelta {
					t.Errorf("export %d: temporalities %d and %d, want delta", i, cm.temporality, hm.temporality)
				}
				if gh := fmt.Sprint(hm.points[0].buckets); p.value != step.c || gh != step.h || len(p.exemplars) != step.exemplars {
					t.Errorf("export %d: %s %s with %d exemplars, want %s %s with %d", i, p.value, gh, len(p.exemplars), step.c, step.h, step.exemplars)
				}
				if i > 0 && p.start != end {
					t.Errorf("export %d: start %d, want %d, the end of the last committed delta", i, p.start, end)
				}
				if step.status == 0 {
					end = p.time
				}
			}
		})
	}
}

// addNoStartCollector adds a collector to r whose counter, labeled counter
// and histogram have no start time (link.Metric.NoStart), as the cgroup
// collector's counters, with values it sets from *n at the start of every
// scrape.
func addNoStartCollector(t *testing.T, r *notch.Registry, n *uint64) {
	t.Helper()
	_, err := link.AddCollector(r.Scope(), "nostart", nil, func(register link.Registrar) (func(), error) {
		ms, err := register([]link.Metric{
			{Kind: link.Counter, Name: "ns_total", NoStart: true},
			{Kind: link.Counter, Name: "nsv_total", LabelNames: []string{"k"}, NoStart: true},
			{Kind: link.Histogram, Name: "nsh", Bounds: []float64{1}, NoStart: true},
		})
		if err != nil {
			return nil, err
		}
		c, cv, h := ms[0].(*notch.Counter), ms[1].(*notch.CounterVec), ms[2].(*notch.Histogram)
		return func() {
			link.SetCounter(c, *n)
			link.SetCounter(cv.With("a"), 2**n)
			link.LoadHistogram(h, []uint64{*n, 1}, float64(*n))
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestNoStart checks the points of the series of families with
// link.Family.NoStart, in protobuf and in JSON: cumulative ones, also the
// counters with LowMemory, which keeps the collectors' counters
// cumulative, have a start time of 0, unknown, in every export, while other
// series keep theirs, and the first delta of a series, with LowMemory or
// Delta, has no start either and carries its whole value, like a counter
// func's first delta, and the next ones start where the last committed one
// ended.
func TestNoStart(t *testing.T) {
	r := notch.NewRegistry()
	n := uint64(5)
	addNoStartCollector(t, r, &n)
	notch.Must(r.Scope().Counter("c_total", "")).Inc()
	notch.Must(r.Scope().Histogram("h", "", []float64{1})).Observe(0.5)
	for _, temporality := range []Temporality{Cumulative, LowMemory} {
		epoch := time.Unix(1000, 0)
		pb, js := newEncoder(nil, modulePath, "", epoch), newEncoder(nil, modulePath, "", epoch)
		if temporality == LowMemory {
			pb.deltas, js.deltas = newDeltas(false), newDeltas(false)
		}
		for k, now := range []time.Time{epoch.Add(time.Hour), epoch.Add(2 * time.Hour)} {
			ns := uint64(now.UnixNano())
			b, _ := pb.encode(context.Background(), nil, r, now, true)
			j, _ := js.encodeJSON(context.Background(), nil, r, now, true)
			if pb.deltas != nil {
				pb.deltas.commit()
				js.deltas.commit()
			}
			points := 0
			for i, req := range []request{decodeRequest(t, b), decodeJSONRequest(t, j)} {
				for _, m := range req.metrics {
					for _, p := range m.points {
						key := pointKey(m, p)
						if !strings.HasPrefix(m.name, "ns") {
							if p.start == 0 {
								t.Errorf("%v %d, export %d: %s has no start", temporality, i, k, key)
							}
							continue
						}
						points++
						var wantStart uint64
						wantTemporality := uint64(protoCumulative)
						if temporality == LowMemory && m.name == "nsh" {
							wantTemporality = protoDelta
							if k > 0 {
								wantStart = uint64(epoch.Add(time.Hour).UnixNano())
							}
						}
						if p.start != wantStart || p.time != ns || m.temporality != wantTemporality {
							t.Errorf("%v %d, export %d: %s: start %d, time %d, temporality %d, want %d, %d and %d", temporality, i, k, key, p.start, p.time, m.temporality, wantStart, ns, wantTemporality)
						}
					}
				}
			}
			if points != 6 {
				t.Errorf("%v, export %d: %d points of the collector, want 6", temporality, k, points)
			}
		}
	}

	r = notch.NewRegistry()
	n = 5
	addNoStartCollector(t, r, &n)
	d := newDeltaTest(t, r, true)
	for k, start := range d.starts() {
		if start != 0 {
			t.Errorf("cumulative %s: start %d, want none", k, start)
		}
	}
	d.check(d.export(10), 10, map[string]string{
		"ns_total{}":     "int 5 @0s",
		"nsv_total{k=a}": "int 10 @0s",
		"nsh{}":          "count=6 sum=5 buckets=[5 1] @0s",
	})
	n = 8
	d.check(d.export(20), 20, map[string]string{
		"ns_total{}":     "int 3 @10s",
		"nsv_total{k=a}": "int 6 @10s",
		"nsh{}":          "count=3 sum=3 buckets=[3 0] @10s",
	})
	// A failed export doesn't move the start, and a lower value is a reset,
	// sent as it is.
	d.encode(30, true)
	d.discard()
	n = 2
	d.check(d.export(40), 40, map[string]string{
		"ns_total{}":     "int 2 @20s",
		"nsv_total{k=a}": "int 4 @20s",
		"nsh{}":          "count=3 sum=2 buckets=[2 1] @20s",
	})
}
