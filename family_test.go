// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func TestIdleTimeout(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().GaugeVec("g", "", []string{"k"}, WithIdleTimeout(time.Minute)))
	a := v.With("a")
	a.Set(0)
	b := v.With("b")
	b.Set(2)

	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"a\"} 0\ng{k=\"b\"} 2\n"; got != want {
		t.Fatalf("first scrape: got %q, want %q", got, want)
	}
	now.Store(int64(30 * time.Second))
	b.Set(3)
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"a\"} 0\ng{k=\"b\"} 3\n"; got != want {
		t.Fatalf("after 30s: got %q, want %q", got, want)
	}
	now.Store(int64(61 * time.Second))
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"b\"} 3\n"; got != want {
		t.Fatalf("after 61s: got %q, want %q", got, want)
	}
	if !seriesOf(a).is(flagDetached) || detachedCount(t, v.v.fam) != 1 || v.v.fam.live.Load() != 1 {
		t.Fatalf("a detached %v, %d detached, %d live", seriesOf(a).is(flagDetached), detachedCount(t, v.v.fam), v.v.fam.live.Load())
	}

	a.Add(4)
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"a\"} 4\ng{k=\"b\"} 3\n"; got != want {
		t.Fatalf("after updating a held handle: got %q, want %q", got, want)
	}
	if detachedCount(t, v.v.fam) != 0 || v.v.fam.live.Load() != 2 {
		t.Fatalf("%d detached, %d live", detachedCount(t, v.v.fam), v.v.fam.live.Load())
	}

	a.Set(0)
	b.Set(0)
	now.Store(int64(200 * time.Second))
	scrape(r)
	now.Store(int64(300 * time.Second))
	if got, want := scrape(r), ""; got != want {
		t.Fatalf("after 300s: got %q, want %q", got, want)
	}
	if v.With("a") != a {
		t.Fatal("With didn't return the detached series a handle still references")
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"a\"} 0\n"; got != want {
		t.Fatalf("after With: got %q, want %q", got, want)
	}
}

// TestSeriesCreated checks that a series keeps its creation time when
// idle expiry drops it and a handle brings it back, that a dropped series
// nothing references is forgotten once the garbage collector frees it, and
// that its label values starting again from zero get a series with a new
// creation time.
func TestSeriesCreated(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Second)))
	now.Store(int64(5 * time.Second))
	held := v.With("held")
	held.Inc()
	func() { v.With("dropped").Inc() }()
	scrape(r)
	now.Store(int64(7 * time.Second))
	if got := scrape(r); got != "" {
		t.Fatalf("idle series still written: %q", got)
	}
	if n := detachedCount(t, v.v.fam); n != 2 {
		t.Fatalf("%d detached, want 2", n)
	}
	// The garbage collector frees the dropped series, and the next scrape
	// forgets it, though it may take more than one collection.
	n := 0
	if !collectUntil(func() bool {
		scrape(r)
		n = detachedCount(t, v.v.fam)
		return n == 1
	}) {
		t.Fatalf("%d series detached after 5s of garbage collections, want only the held one: the dropped series wasn't freed", n)
	}
	now.Store(int64(9 * time.Second))
	held.Inc()
	if n := detachedCount(t, v.v.fam); n != 0 {
		t.Fatalf("%d detached after updating the held series, want 0", n)
	}
	dropped := v.With("dropped")
	if got := dropped.Value(); got != 0 {
		t.Fatalf("dropped series came back with %d, want a new series", got)
	}

	_, created := collectText(r)
	for _, tc := range []struct {
		name string
		s    *series
		want time.Duration
	}{
		{"held", seriesOf(held), 5 * time.Second},
		{"dropped", seriesOf(dropped), 9 * time.Second},
	} {
		key := `c_total{k="` + tc.name + `"}`
		if time.Duration(tc.s.created) != tc.want || created[key] != tc.want {
			t.Errorf("%s: created %v, collected %v, want %v", tc.name, time.Duration(tc.s.created), created[key], tc.want)
		}
	}
}

func TestHashCollisions(t *testing.T) {
	r := NewRegistry()
	f := Must(r.Scope().CounterVec("c_total", "", []string{"a", "b"})).v.fam
	a := f.newSeries(42, nil, []string{"x", "y"}, nil, false)
	b := f.newSeries(42, nil, []string{"x", "z"}, nil, false)
	c := f.newSeries(42, nil, []string{"x", "w"}, nil, false)
	f.mu.Lock()
	f.link(a)
	f.link(b)
	f.link(c)
	f.mu.Unlock()
	for _, s := range []*series{a, b, c} {
		if got := f.index.lookup(42, nil, s.values); got != s {
			t.Errorf("lookup of %v returned %v", s.values, got)
		}
		if got, created := f.get(42, nil, s.values, nil, false); got != s || created {
			t.Errorf("get of %v returned %v, %v", s.values, got, created)
		}
	}
	if got := f.index.lookup(42, nil, []string{"x", "v"}); got != nil {
		t.Errorf("lookup of missing values returned %v", got.values)
	}
	// Series whose constant label values differ collide too.
	d := f.newSeries(42, []string{"q"}, []string{"y"}, nil, false)
	f.mu.Lock()
	f.link(d)
	f.mu.Unlock()
	if got := f.index.lookup(42, []string{"q"}, []string{"y"}); got != d {
		t.Errorf("lookup of q, y returned %v", got)
	}
	if got := f.index.lookup(42, []string{"p"}, []string{"y"}); got != nil {
		t.Errorf("lookup of p, y returned %v", got.values)
	}
	if !f.deleteSeries(42, []string{"q"}, []string{"y"}) {
		t.Error("deleteSeries of q, y = false, want true")
	}
	order := []*series{b, c, a}
	for i, s := range order {
		if !f.deleteSeries(42, nil, s.values) {
			t.Errorf("deleteSeries of %v = false, want true", s.values)
		}
		if f.index.lookup(42, nil, s.values) != nil {
			t.Errorf("deleted %v still found", s.values)
		}
		for _, o := range order[i+1:] {
			if f.index.lookup(42, nil, o.values) != o {
				t.Errorf("deleting %v lost %v", s.values, o.values)
			}
		}
	}
	if f.index.n != 0 || f.live.Load() != 0 {
		t.Errorf("after deleting: %d indexed, %d live, want 0", f.index.n, f.live.Load())
	}
	seed := r.seed
	if hashMore(seed, f.hashConst([]string{"ab"}), []string{"c"}) == hashMore(seed, f.hashConst([]string{"a"}), []string{"bc"}) {
		t.Error("hash ignores value boundaries")
	}
	if hashMore(seed, f.hashConst([]string{"a"}), []string{"b"}) != hashMore(seed, f.hashConst(nil), []string{"a", "b"}) {
		t.Error("hash depends on which values are constant")
	}
}

func TestIndex(t *testing.T) {
	r := NewRegistry()
	f := Must(r.Scope().CounterVec("c_total", "", []string{"k"})).v.fam
	var x index
	if x.lookup(1, nil, []string{"0"}) != nil {
		t.Fatal("lookup in an empty index found a series")
	}
	const n = 1000
	all := make([]*series, n)
	for i := range all {
		// Few distinct hashes, so probes run long and cross removed slots.
		all[i] = f.newSeries(uint64(i%7), nil, []string{fmt.Sprint(i)}, nil, false)
		x.insert(all[i])
	}
	check := func(when string, removedUpTo int) {
		t.Helper()
		t0 := x.table.Load()
		if 2*x.used > len(t0.slots) || x.n != n-removedUpTo {
			t.Fatalf("%s: %d series, %d of %d slots used", when, x.n, x.used, len(t0.slots))
		}
		for i, s := range all {
			got := x.lookup(s.hash, nil, s.values)
			if want := (*series)(nil); i >= removedUpTo {
				want = s
				if got != want {
					t.Fatalf("%s: lookup of %v = %v", when, s.values, got)
				}
			} else if got != nil {
				t.Fatalf("%s: removed %v still found", when, s.values)
			}
		}
		seen := 0
		x.each(func(*series) { seen++ })
		if seen != x.n {
			t.Fatalf("%s: each saw %d of %d series", when, seen, x.n)
		}
	}
	check("after inserting", 0)
	for _, s := range all[:900] {
		x.remove(s)
	}
	check("after removing", 900)
	before := len(x.table.Load().slots)
	x.compact()
	if after := len(x.table.Load().slots); after >= before || x.used != x.n {
		t.Errorf("compact went from %d to %d slots, %d used for %d series", before, after, x.used, x.n)
	}
	check("after compacting", 900)
	for _, s := range all[:900] {
		x.insert(s)
	}
	check("after inserting again", 0)
}

func TestMaxSeriesDetached(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(1), WithIdleTimeout(time.Second)))
	a := v.With("a")
	a.Inc()
	scrape(r)
	now.Store(int64(2 * time.Second))
	scrape(r)
	f := v.v.fam
	if !seriesOf(a).is(flagDetached) || f.live.Load() != 0 {
		t.Fatalf("a detached %v, %d live", seriesOf(a).is(flagDetached), f.live.Load())
	}
	b := v.With("b")
	b.Inc()
	if seriesOf(b).is(flagOverflow) || f.live.Load() != 1 {
		t.Fatalf("b overflow %v, %d live", seriesOf(b).is(flagOverflow), f.live.Load())
	}
	// Past the cap, new values overflow, and so do the values of a
	// detached series: label values can't take the family over its cap.
	if c := v.With("c"); !seriesOf(c).is(flagOverflow) {
		t.Error("c didn't overflow")
	}
	if got := v.With("a"); !seriesOf(got).is(flagOverflow) || !seriesOf(a).is(flagDetached) {
		t.Errorf("With(\"a\") in a full family: overflow %v, a detached %v", seriesOf(got).is(flagOverflow), seriesOf(a).is(flagDetached))
	}
	// Updating the held handle brings a back, over the cap.
	a.Inc()
	if seriesOf(a).is(flagDetached) || f.live.Load() != 2 || v.With("a") != a {
		t.Errorf("a not brought back: detached %v, %d live", seriesOf(a).is(flagDetached), f.live.Load())
	}
	if got, want := scrape(r), "# TYPE c_total counter\nc_total{k=\"__overflow__\"} 0\nc_total{k=\"a\"} 2\nc_total{k=\"b\"} 1\n"; got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestMaxSeriesExpiredValues(t *testing.T) {
	// With the garbage collector off, expired series nothing references
	// stay reachable through their weak pointers.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(2), WithIdleTimeout(time.Second)))
	for gen := range 5 {
		for i := range 2 {
			v.With(fmt.Sprint(gen, i)).Inc()
		}
		scrape(r)
		now.Add(int64(2 * time.Second))
		scrape(r)
	}
	v.With("x").Inc()
	v.With("y").Inc()
	for gen := range 5 {
		for i := range 2 {
			v.With(fmt.Sprint(gen, i)).Inc()
		}
	}
	if live := v.v.fam.live.Load(); live != 2 {
		t.Errorf("%d live series, want the cap of 2", live)
	}
	if out := scrape(r); !strings.Contains(out, "c_total{k=\"__overflow__\"} 10\n") {
		t.Errorf("the values of expired series didn't overflow:\n%s", out)
	}
}

func TestMaxSeriesSameValue(t *testing.T) {
	const writers, rounds = 8, 2000
	for range rounds {
		r := NewRegistry()
		v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(1)))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				<-start
				v.With("x").Inc()
			})
		}
		close(start)
		wg.Wait()
		if out := scrape(r); out != "# TYPE c_total counter\nc_total{k=\"x\"} 8\n" {
			t.Fatalf("writes went to another series than the first:\n%s", out)
		}
	}
}

// TestIndexGrowth checks that an index doubles its table once it's half
// full, so it takes 2 to 4 slots per series, and that compacting it leaves
// it at most a quarter full.
func TestIndexGrowth(t *testing.T) {
	f := Must(NewRegistry().Scope().CounterVec("c_total", "", []string{"k"})).v.fam
	var x index
	all := make([]*series, 20000)
	prev := 0
	for i := range all {
		all[i] = f.newSeries(uint64(i)*0x9e3779b97f4a7c15, nil, []string{strconv.Itoa(i)}, nil, false)
		x.insert(all[i])
		size := len(x.table.Load().slots)
		if size != prev && prev != 0 && size != 2*prev {
			t.Fatalf("with %d series, the table went from %d to %d slots, want %d", x.n, prev, size, 2*prev)
		}
		if size > minIndexSlots && (size < 2*x.n || size > 4*x.n) {
			t.Fatalf("%d series in %d slots, want 2 to 4 per series", x.n, size)
		}
		prev = size
	}
	// Removing 17,000 leaves more than a quarter of the 65,536 slots
	// removed, so compact rebuilds the table.
	for _, s := range all[:17000] {
		x.remove(s)
	}
	x.compact()
	if size := len(x.table.Load().slots); size < 4*x.n || size >= 8*x.n || x.used != x.n {
		t.Errorf("compacted %d series into %d slots, %d used, want 4 to 8 per series", x.n, size, x.used)
	}
}

// TestListIncremental checks the list scrapes read after series were
// created, deleted, detached by idle sweeps and reattached by updates, in
// every order, including series removed and added again between two
// lists, and after a reset whose changes outgrow the family.
func TestListIncremental(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Second)))
	f := v.v.fam
	rng := rand.New(rand.NewPCG(1, 2))
	held := make(map[string]*Counter)
	change := func() {
		for range rng.IntN(24) {
			k := strconv.Itoa(rng.IntN(300))
			switch rng.IntN(8) {
			case 0:
				v.Delete(k)
			case 1:
				held[k] = v.With(k)
			case 2:
				if h := held[k]; h != nil {
					h.Inc()
				}
			default:
				v.With(k).Inc()
			}
		}
	}
	relists := 0
	for round := range 1000 {
		change()
		if rng.IntN(3) == 0 {
			now.Add(int64(time.Second))
			f.sweep()
			change()
		}
		if round%97 == 96 {
			v.Reset()
			change()
		}
		if f.changes.Load() == &relistAll {
			relists++
		}
		if !checkList(t, f) {
			t.Fatal("the family changed while nothing else ran")
		}
		if t.Failed() {
			t.Fatalf("round %d", round)
		}
	}
	if relists == 0 {
		t.Error("no list read the index")
	}
}

// TestIdleTimeoutWithoutScrapes checks that a family with an idle timeout
// whose label values keep changing stays bounded without scrapes: the
// lookups that create series sweep it, but not while scrapes do.
func TestIdleTimeoutWithoutScrapes(t *testing.T) {
	r := NewRegistry()
	r.sweepFloor = 64
	now := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(0), WithIdleTimeout(10*time.Second)))
	f := v.v.fam
	held := v.With("held")
	// 10 new series a second for 5 minutes, 3,000 in all: sweeps keep the
	// family between about 100 and 300 series.
	for i := range 300 {
		now.Add(int64(time.Second))
		for j := range 10 {
			v.With(strconv.Itoa(i*10 + j)).Inc()
		}
		held.Inc()
	}
	if live := f.live.Load(); live > 300 {
		t.Errorf("%d live series of 3,000 created, want at most 300", live)
	}
	if f.expired.Load() == 0 {
		t.Error("no series expired")
	}
	if seriesOf(held).is(flagDetached) || v.With("held") != held {
		t.Error("a series updated every second expired")
	}

	// A scrape every 5 seconds sweeps the family, so no lookup does, even
	// when the family more than doubles between scrapes.
	scrape(r)
	swept := f.sweeps.last.Load()
	for i := range 60 {
		now.Add(int64(time.Second))
		n := 10
		if i%5 == 2 {
			n = 1000
		}
		for j := range n {
			v.With(fmt.Sprint("s", i, "-", j)).Inc()
		}
		if got := f.sweeps.last.Load(); got != swept {
			t.Fatalf("a lookup swept the family at %v, %v after a scrape did", time.Duration(got), time.Duration(got-swept))
		}
		if i%5 == 4 {
			scrape(r)
			swept = f.sweeps.last.Load()
		}
	}

	// A lookup doesn't wait for a sweep that's running.
	now.Add(int64(time.Minute))
	f.sweeps.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for j := range 2 * int(f.live.Load()) {
			v.With(fmt.Sprint("w", j)).Inc()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("a lookup waited for a running sweep")
	}
	f.sweeps.mu.Unlock()
	<-done
}

// TestLabelValuesCopied checks that a series keeps copies of its label
// values, not the caller's strings, whether or not they needed escaping.
func TestLabelValuesCopied(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().Tagged(Labels{"c": "const"}).CounterVec("c_total", "", []string{"a", "b", "e"}))
	buf := []byte(`plain"quoted\`)
	plain, quoted := unsafe.String(&buf[0], 5), unsafe.String(&buf[5], len(buf)-5)
	c := v.With(plain, quoted, "")
	c.Inc()
	start := uintptr(unsafe.Pointer(&buf[0]))
	for i, val := range seriesOf(c).values {
		if p := uintptr(unsafe.Pointer(unsafe.StringData(val))); len(val) > 0 && p >= start && p < start+uintptr(len(buf)) {
			t.Errorf("label value %d, %q, is in the caller's buffer", i, val)
		}
	}
	copy(buf, "XXXXXXXXXXXXX")
	if got, want := scrape(r), "# TYPE c_total counter\nc_total{c=\"const\",a=\"plain\",b=\"\\\"quoted\\\\\",e=\"\"} 1\n"; got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if v.With("plain", `"quoted\`, "") != c {
		t.Error("the label values didn't find their series after the buffer changed")
	}
}

// TestMaxSeriesOverflowValues checks that the overflow values get the
// overflow series before the family is full, which takes no place under
// the cap, and that deleting them deletes it.
func TestMaxSeriesOverflowValues(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().Tagged(Labels{"t": "x"}).CounterVec("c_total", "", []string{"a", "b"}, WithMaxSeries(2)))
	f := v.v.fam
	o := v.With(overflowValue, overflowValue)
	o.Inc()
	if !seriesOf(o).is(flagOverflow) || f.live.Load() != 0 {
		t.Fatalf("the overflow values got a series with overflow %v, and %d live", seriesOf(o).is(flagOverflow), f.live.Load())
	}
	v.With("1", overflowValue).Inc()
	v.With("2", "2").Inc()
	if f.live.Load() != 2 {
		t.Fatalf("%d live series, want 2", f.live.Load())
	}
	if got := v.With("3", "3"); got != o {
		t.Fatal("the family's overflow went to another series than the overflow values'")
	}
	o.Inc()
	if n := f.overflows.Load(); n != 1 {
		t.Errorf("%d overflow lookups, want 1", n)
	}
	want := "# TYPE c_total counter\nc_total{t=\"x\",a=\"1\",b=\"__overflow__\"} 1\nc_total{t=\"x\",a=\"2\",b=\"2\"} 1\nc_total{t=\"x\",a=\"__overflow__\",b=\"__overflow__\"} 2\n"
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if !v.Delete(overflowValue, overflowValue) {
		t.Fatal("deleting the overflow values deleted nothing")
	}
	if got := v.With(overflowValue, overflowValue); got == o || !seriesOf(got).is(flagOverflow) || got.Value() != 0 {
		t.Errorf("after deleting it, the overflow values got the same series %v, overflow %v, value %d", got == o, seriesOf(got).is(flagOverflow), got.Value())
	}
}

// TestIdleTimeoutUpdates checks that every update method keeps its series
// from expiring: a series updated between two sweeps stays.
func TestIdleTimeoutUpdates(t *testing.T) {
	t.Parallel()
	tc := TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}}
	for _, c := range []struct {
		name   string
		update func(r *Registry) func()
	}{
		{"FloatCounter.Add", func(r *Registry) func() {
			v := Must(r.Scope().FloatCounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Second)))
			return func() { v.With("x").Add(1) }
		}},
		{"FloatCounter.AddWithExemplar", func(r *Registry) func() {
			v := Must(r.Scope().FloatCounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Second), WithExemplars()))
			return func() { v.With("x").AddWithExemplar(1, tc) }
		}},
		{"Histogram.Observe", func(r *Registry) func() {
			v := Must(r.Scope().HistogramVec("h", "", []string{"k"}, DefaultBuckets(), WithIdleTimeout(time.Second)))
			return func() { v.With("x").Observe(1) }
		}},
		{"Histogram.ObserveWithExemplar", func(r *Registry) func() {
			v := Must(r.Scope().HistogramVec("h", "", []string{"k"}, DefaultBuckets(), WithIdleTimeout(time.Second), WithExemplars()))
			return func() { v.With("x").ObserveWithExemplar(1, tc) }
		}},
		{"native Observe", func(r *Registry) func() {
			v := Must(r.Scope().HistogramVec("h", "", []string{"k"}, nil, WithIdleTimeout(time.Second), WithNativeBuckets()))
			return func() { v.With("x").Observe(1) }
		}},
		{"native Observe of zero", func(r *Registry) func() {
			v := Must(r.Scope().HistogramVec("h", "", []string{"k"}, nil, WithIdleTimeout(time.Second), WithNativeBuckets()))
			return func() { v.With("x").Observe(0) }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := NewRegistry()
			clock := fakeClock(r)
			update := c.update(r)
			update()
			for i := range 3 {
				scrape(r)
				clock.Add(int64(2 * time.Second))
				update()
				if got := scrape(r); !strings.Contains(got, `k="x"`) {
					t.Errorf("%s: the series updated before scrape %d expired", c.name, i+2)
					break
				}
			}
		})
	}
}

// TestOverflowValuesUncapped checks that in a family without a series cap
// or label length cap, the overflow values are a series like any other,
// counted as live.
func TestOverflowValuesUncapped(t *testing.T) {
	r := NewRegistry(WithMaxLabelValueLength(0))
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(0)))
	v.With(overflowValue).Inc()
	if n := v.v.fam.live.Load(); n != 1 || seriesOf(v.With(overflowValue)).is(flagOverflow) {
		t.Errorf("live = %d, overflow flag %v, want 1 and no flag", n, seriesOf(v.With(overflowValue)).is(flagOverflow))
	}
}

// TestListChurn checks the sorted list scrapes read after more series of
// a family were deleted than it has left, which relists it, and after a
// few were deleted and created again with the same labels, which drops
// them from the list one by one.
func TestListChurn(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
	for i := range 40 {
		v.With(strconv.Itoa(i)).Inc()
	}
	scrape(r)
	for i := range 30 {
		v.Delete(strconv.Itoa(i))
	}
	if got := strings.Count(scrape(r), "c_total{"); got != 10 {
		t.Errorf("after deleting 30 of 40 series, the scrape has %d, want 10", got)
	}
	for i := range 30 {
		v.With(strconv.Itoa(i)).Inc()
	}
	scrape(r)
	v.Delete("5")
	v.With("5").Add(7)
	got := scrape(r)
	if strings.Count(got, `c_total{k="5"}`) != 1 || !strings.Contains(got, `c_total{k="5"} 7`) || strings.Count(got, "c_total{") != 40 {
		t.Errorf("after deleting a series and creating it again, got:\n%s", got)
	}
}

// TestListGrowth checks that a family tracks the series it gains between
// two listings, however many, also after it lost one, so its next listing
// merges them in rather than reading its index, and that creating and
// deleting series without listings keeps the changes short.
func TestListGrowth(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithMaxSeries(0)))
	f := v.v.fam
	tracked := func(want int, what string) {
		t.Helper()
		f.mu.Lock()
		defer f.mu.Unlock()
		p := f.changes.Load()
		if p == &relistAll {
			t.Errorf("%s: the next listing reads the index, want %d series tracked", what, want)
			return
		}
		n := 0
		if p != nil {
			n = len(*p)
		}
		if n != want {
			t.Errorf("%s: %d series tracked, want %d", what, n, want)
		}
	}
	for i := range 1000 {
		v.With(strconv.Itoa(i))
	}
	tracked(1000, "a new family of 1,000 series")
	checkList(t, f)
	for i := range 3000 {
		v.With("a" + strconv.Itoa(i))
	}
	tracked(3000, "3,000 series added to 1,000")
	checkList(t, f)
	v.Delete("0")
	for i := range 2000 {
		v.With("b" + strconv.Itoa(i))
	}
	tracked(2001, "2,000 series added after a deletion")
	checkList(t, f)
	for i := range 10000 {
		k := "c" + strconv.Itoa(i)
		v.With(k).Inc()
		v.Delete(k)
	}
	f.mu.Lock()
	if p := f.changes.Load(); p == &relistAll || p != nil && len(*p) > 8 {
		t.Errorf("10,000 series created and deleted: the next listing reads the index or more than 8 series are tracked")
	}
	f.mu.Unlock()
	if !checkList(t, f) {
		t.Fatal("the family changed while nothing else ran")
	}
	if got := strings.Count(scrape(r), "c_total{"); got != 5999 {
		t.Errorf("the scrape has %d series, want 5,999", got)
	}
}

func TestFloatCounterIgnoresInfAndBucketHelpers(t *testing.T) {
	r := NewRegistry()
	fc := Must(r.Scope().FloatCounter("fc_total", "", WithExemplars()))
	fc.Add(1.5)
	fc.Add(math.Inf(1))
	fc.Add(math.NaN())
	fc.AddWithExemplar(math.Inf(1), testTrace(0x01, true))
	mustPanic(t, "FloatCounter.Add(-Inf)", func() { fc.Add(math.Inf(-1)) })
	if got := fc.Value(); got != 1.5 {
		t.Errorf("FloatCounter value = %v, want 1.5", got)
	}

	mustPanic(t, "LinearBuckets NaN start", func() { LinearBuckets(math.NaN(), 1, 3) })
	mustPanic(t, "LinearBuckets Inf width", func() { LinearBuckets(0, math.Inf(1), 3) })
	mustPanic(t, "ExponentialBuckets Inf factor", func() { ExponentialBuckets(1, math.Inf(1), 3) })
	mustPanic(t, "ExponentialBucketsRange Inf max", func() { ExponentialBucketsRange(1, math.Inf(1), 3) })

	bs := ExponentialBucketsRange(1e-100, 1e100, 5)
	if len(bs) != 5 || bs[0] != 1e-100 || math.IsNaN(bs[4]) || math.IsInf(bs[4], 0) {
		t.Errorf("ExponentialBucketsRange(1e-100, 1e100, 5) = %v", bs)
	}
}

func TestIndexChurnAndMapShrink(t *testing.T) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("churn_total", "", []string{"k"}, WithMaxSeries(0)))
	f := cv.v.fam
	for i := range 32 {
		cv.With(strconv.Itoa(i)).Inc()
	}
	initialCap := len(f.index.table.Load().slots)
	for round := range 50 {
		for i := range 8 {
			cv.Delete(strconv.Itoa(round*8 + i))
			cv.With(strconv.Itoa(32 + round*8 + i)).Inc()
		}
	}
	if got := len(f.index.table.Load().slots); got > initialCap*2 {
		t.Errorf("index table grew from %d to %d under steady-state churn", initialCap, got)
	}

	sc := r.Scope()
	if sc.Tagged(nil) != sc || sc.Tagged(Labels{}) != sc {
		t.Error("Tagged with empty labels allocated a new Scope")
	}
}

func TestOnOverflowPanicIsolatedAndScrapeCancel(t *testing.T) {
	r := NewRegistry(WithOnOverflow(func(string) { panic("overflow-cb-boom") }))
	cv := Must(r.Scope().CounterVec("ov_total", "", []string{"k"}, WithMaxSeries(1)))
	cv.With("a").Inc()
	// Overflow must not crash With even though onOverflow panics.
	cv.With("b").Inc()
	if r.callbackPanics.Load() != 1 {
		t.Errorf("callbackPanics = %d, want 1", r.callbackPanics.Load())
	}
	if !strings.Contains(scrape(r), `ov_total{k="__overflow__"} 1`) {
		t.Errorf("overflow series missing:\n%s", scrape(r))
	}

	// scrapeFamilies with stop == nil must honor ctx cancellation while waiting on scrapeSlot.
	r.scrapeSlot <- struct{}{}
	defer func() { <-r.scrapeSlot }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if completed := r.scrapeFamilies(ctx, nil, nil, func(*family, []*series) {
		t.Error("visitor ran for canceled scrape")
	}); completed {
		t.Error("scrapeFamilies completed despite canceled ctx")
	}
}
