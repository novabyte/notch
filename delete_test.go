// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func TestDelete(t *testing.T) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("c_total", "", []string{"k", "j"}))
	a := cv.With("a", "1")
	a.Add(5)
	cv.With("b", "1").Inc()

	if !cv.Delete("a", "1") {
		t.Fatal("Delete of an existing series returned false")
	}
	if cv.Delete("a", "1") {
		t.Error("second Delete returned true")
	}
	if cv.Delete("x", "1") {
		t.Error(`Delete("x", "1") = true, want false`)
	}
	for _, values := range [][]string{{"b"}, {"b", "1", "2"}, nil} {
		if cv.Delete(values...) {
			t.Errorf("Delete(%q) with a wrong number of values = true, want false", values)
		}
	}
	if got, want := scrape(r), "# TYPE c_total counter\nc_total{k=\"b\",j=\"1\"} 1\n"; got != want {
		t.Fatalf("after Delete: got %q, want %q", got, want)
	}

	// The kept handle stays valid, but its updates aren't scraped, and the
	// values get a new series.
	a.Inc()
	if a.Value() != 6 {
		t.Errorf("deleted handle = %d, want 6", a.Value())
	}
	if got, want := scrape(r), "# TYPE c_total counter\nc_total{k=\"b\",j=\"1\"} 1\n"; got != want {
		t.Fatalf("an update through a deleted handle brought it back: %q", got)
	}
	if n := cv.v.fam.live.Load(); n != 1 {
		t.Errorf("live = %d, want 1", n)
	}
	b := cv.With("a", "1")
	if b == a || b.Value() != 0 {
		t.Errorf("With after Delete returned the deleted series or a value of %d", b.Value())
	}
	b.Inc()
	a.Inc()
	if got, want := scrape(r), "# TYPE c_total counter\nc_total{k=\"a\",j=\"1\"} 1\nc_total{k=\"b\",j=\"1\"} 1\n"; got != want {
		t.Errorf("after With: got %q, want %q", got, want)
	}

	cv.Reset()
	if got := scrape(r); got != "" {
		t.Errorf("after Reset: %q", got)
	}
	if n := cv.v.fam.live.Load(); n != 0 || cv.v.fam.index.n != 0 {
		t.Errorf("after Reset: live %d, %d indexed", n, cv.v.fam.index.n)
	}

	// Delete fixes invalid UTF-8 in values as With does.
	cv.With("a\xff", "1").Inc()
	if !cv.Delete("a\xfe", "1") {
		t.Error("Delete with values written the same way returned false")
	}
	if got := scrape(r); got != "" {
		t.Errorf("after Delete of invalid UTF-8: %q", got)
	}
}

// TestDeleteScopes checks that a vec from a Tagged scope deletes and
// resets only the series with its constant label values, and that the
// same label names split another way are a conflict.
func TestDeleteScopes(t *testing.T) {
	r := NewRegistry()
	api := Must(r.Scope().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"code"}))
	admin := Must(r.Scope().Tagged(Labels{"service": "admin"}).CounterVec("rpc_total", "", []string{"code"}))
	if _, err := r.Scope().CounterVec("rpc_total", "", []string{"service", "code"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("the family without constant labels: got %v, want an ErrConflict", err)
	}
	for _, code := range []string{"ok", "error"} {
		api.With(code).Inc()
		admin.With(code).Inc()
	}
	if api.Delete("api", "ok") {
		t.Error("a Tagged vec's Delete with the constant values passed again returned true")
	}
	if !api.Delete("ok") {
		t.Fatal("api.Delete(\"ok\") returned false")
	}
	want := `# TYPE rpc_total counter
rpc_total{service="admin",code="error"} 1
rpc_total{service="admin",code="ok"} 1
rpc_total{service="api",code="error"} 1
`
	if got := scrape(r); got != want {
		t.Fatalf("after api.Delete: got:\n%s\nwant:\n%s", got, want)
	}
	if !admin.Delete("error") {
		t.Fatal("admin.Delete(\"error\") returned false")
	}
	api.With("ok").Inc()
	admin.Reset()
	want = `# TYPE rpc_total counter
rpc_total{service="api",code="error"} 1
rpc_total{service="api",code="ok"} 1
`
	if got := scrape(r); got != want {
		t.Fatalf("after admin.Reset: got:\n%s\nwant:\n%s", got, want)
	}
	api.Reset()
	if got := scrape(r); got != "" {
		t.Errorf("after api.Reset: %q", got)
	}
}

// TestDeleteMaxSeries checks that a family with a cap records the values
// past it in an overflow series, whose variable labels are all
// "__overflow__", that a deleted series frees its place under the cap,
// and that deleting the overflow values deletes the overflow series.
func TestDeleteMaxSeries(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().Tagged(Labels{"svc": "x"}).CounterVec("x_total", "", []string{"k", "j"}, WithMaxSeries(2)))
	f := v.v.fam
	a := v.With("a", "1")
	a.Inc()
	v.With("b", "1").Inc()
	if c := v.With("c", "1"); !seriesOf(c).is(flagOverflow) {
		t.Fatal("c didn't overflow")
	}
	v.With("c", "1").Inc()
	v.With("d", "2").Add(2)
	if v.With("a", "1") != a {
		t.Error("existing series not returned at the cap")
	}
	want := `# TYPE x_total counter
x_total{svc="x",k="__overflow__",j="__overflow__"} 3
x_total{svc="x",k="a",j="1"} 1
x_total{svc="x",k="b",j="1"} 1
`
	if got := scrape(r); got != want || f.live.Load() != 2 {
		t.Fatalf("%d live, got:\n%s\nwant:\n%s", f.live.Load(), got, want)
	}
	if !v.Delete("a", "1") || f.live.Load() != 1 {
		t.Fatalf("Delete(\"a\", \"1\"): %d live", f.live.Load())
	}
	c := v.With("c", "1")
	if seriesOf(c).is(flagOverflow) || f.live.Load() != 2 {
		t.Fatalf("c overflow %v after a deletion freed a place, %d live", seriesOf(c).is(flagOverflow), f.live.Load())
	}
	c.Inc()
	if d := v.With("d", "1"); !seriesOf(d).is(flagOverflow) {
		t.Error("d didn't overflow in a full family")
	}
	want = `# TYPE x_total counter
x_total{svc="x",k="__overflow__",j="__overflow__"} 3
x_total{svc="x",k="b",j="1"} 1
x_total{svc="x",k="c",j="1"} 1
`
	if got := scrape(r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}

	// The overflow series isn't counted under the cap, so deleting it
	// frees no place, and the next write past the cap creates it again.
	overflow := v.With("e", "1")
	if !v.Delete("__overflow__", "__overflow__") || f.live.Load() != 2 {
		t.Fatalf("Delete of the overflow values: %d live", f.live.Load())
	}
	if got := v.With("e", "1"); !seriesOf(got).is(flagOverflow) || got == overflow || got.Value() != 0 {
		t.Errorf("write past the cap after deleting the overflow series: overflow %v, same %v, value %d", seriesOf(got).is(flagOverflow), got == overflow, got.Value())
	}
	v.With("e", "1").Add(3)
	want = `# TYPE x_total counter
x_total{svc="x",k="__overflow__",j="__overflow__"} 3
x_total{svc="x",k="b",j="1"} 1
x_total{svc="x",k="c",j="1"} 1
`
	if got := scrape(r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}

	v.Reset()
	if f.live.Load() != 0 || f.index.n != 0 {
		t.Fatalf("after Reset: %d live, %d indexed", f.live.Load(), f.index.n)
	}
	for _, k := range []string{"p", "q"} {
		if seriesOf(v.With(k, "1")).is(flagOverflow) {
			t.Errorf("%s overflowed after Reset", k)
		}
	}
	if !seriesOf(v.With("s", "1")).is(flagOverflow) {
		t.Error("the cap doesn't hold after Reset")
	}
}

// TestDeleteIdle checks that deleting a series that idle expiry removed
// forgets it, and that neither a kept handle nor its label values bring
// back a deleted series, detached or not.
func TestDeleteIdle(t *testing.T) {
	// With the garbage collector off, the weak pointers of detached
	// series stay valid.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	r := NewRegistry()
	now := fakeClock(r)
	v := Must(r.Scope().GaugeVec("g", "", []string{"k"}, WithIdleTimeout(time.Second), WithMaxSeries(10)))
	f := v.v.fam
	a := v.With("a")
	a.Set(1)
	b := v.With("b")
	b.Set(2)
	scrape(r)
	now.Store(int64(2 * time.Second))
	b.Set(3)
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"b\"} 3\n"; got != want {
		t.Fatalf("after expiry: got %q, want %q", got, want)
	}
	if !seriesOf(a).is(flagDetached) || detachedCount(t, f) != 1 {
		t.Fatalf("a detached %v, %d detached", seriesOf(a).is(flagDetached), detachedCount(t, f))
	}
	if !v.Delete("a") {
		t.Fatal("Delete of a detached series returned false")
	}
	if seriesOf(a).is(flagDetached) || detachedCount(t, f) != 0 {
		t.Fatalf("after Delete: a detached %v, %d detached", seriesOf(a).is(flagDetached), detachedCount(t, f))
	}
	a.Set(4)
	if got := v.With("a"); got == a || got.Value() != 0 {
		t.Errorf("With after deleting a detached series returned it, or a value of %v", got.Value())
	}

	// b's touched flag was cleared by the last scrape, so the next update
	// takes the slow path of idle expiry, which must not bring b back.
	scrape(r)
	if !v.Delete("b") {
		t.Fatal("Delete of an indexed series returned false")
	}
	b.Set(5)
	if seriesOf(b).is(flagDetached) || v.With("b") == b {
		t.Error("an update through a deleted handle brought it back")
	}
	if got, want := scrape(r), "# TYPE g gauge\ng{k=\"a\"} 0\ng{k=\"b\"} 0\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}

	// Reset forgets detached series too.
	now.Store(int64(10 * time.Second))
	scrape(r)
	now.Store(int64(20 * time.Second))
	if got := scrape(r); got != "" || detachedCount(t, f) != 2 {
		t.Fatalf("after expiry: %q, %d detached", got, detachedCount(t, f))
	}
	v.Reset()
	if detachedCount(t, f) != 0 || f.live.Load() != 0 {
		t.Errorf("after Reset: %d detached, %d live", detachedCount(t, f), f.live.Load())
	}
}

func TestUnregisterFunc(t *testing.T) {
	r := NewRegistry()
	unregister, err := r.Scope().GaugeFunc("f", "Help.", func() float64 { return 1 })
	if err != nil {
		t.Fatal(err)
	}
	if u, err := r.Scope().GaugeFunc("f", "Help.", func() float64 { return 2 }); !errors.Is(err, ErrConflict) || u != nil {
		t.Fatalf("second GaugeFunc: %v", err)
	}
	unregister()
	unregister()
	if got := scrape(r); got != "" {
		t.Errorf("after unregister: %q", got)
	}
	unregister, err = r.Scope().GaugeFunc("f", "Help.", func() float64 { return 2 })
	if err != nil {
		t.Fatalf("GaugeFunc after unregister: %v", err)
	}
	if got, want := scrape(r), "# HELP f Help.\n# TYPE f gauge\nf 2\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	// The family stays registered.
	unregister()
	if _, err := r.Scope().GaugeFunc("f", "Other help.", func() float64 { return 3 }); !errors.Is(err, ErrConflict) {
		t.Errorf("GaugeFunc with other help after unregister: %v", err)
	}
	if _, err := r.Scope().CounterFunc("f", "Help.", func() float64 { return 3 }); err == nil {
		t.Error("CounterFunc of a gauge func's name succeeded")
	}

	// The full name counts, whatever the scope's prefix.
	sub := r.Scope().Sub("app")
	unregister, err = sub.CounterFunc("ticks_total", "", func() float64 { return 4 })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().CounterFunc("app_ticks_total", "", func() float64 { return 5 }); !errors.Is(err, ErrConflict) {
		t.Errorf("CounterFunc of the same full name: %v", err)
	}
	unregister()
	unregister, err = r.Scope().CounterFunc("app_ticks_total", "", func() float64 { return 5 })
	if err != nil {
		t.Errorf("CounterFunc after unregister: %v", err)
	}
	if got, want := scrape(r), "# TYPE app_ticks_total counter\napp_ticks_total 5\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	unregister()
}

// TestUnregisterFuncScopes checks that unregistering a func removes only
// its series, whatever the series of other funcs and Vecs with the same
// label values.
func TestUnregisterFuncScopes(t *testing.T) {
	r := NewRegistry()
	unregisters := map[string]func(){}
	for _, svc := range []string{"api", "admin"} {
		u, err := r.Scope().Tagged(Labels{"service": svc}).GaugeFunc("up", "", func() float64 { return 1 })
		if err != nil {
			t.Fatal(err)
		}
		unregisters[svc] = u
	}
	unregisters["api"]()
	if got, want := scrape(r), "# TYPE up gauge\nup{service=\"admin\"} 1\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	again, err := r.Scope().Tagged(Labels{"service": "api"}).GaugeFunc("up", "", func() float64 { return 0 })
	if err != nil {
		t.Errorf("GaugeFunc after unregister: %v", err)
	}
	// The first func's unregister doesn't remove the func registered in its
	// place.
	unregisters["api"]()
	if got, want := scrape(r), "# TYPE up gauge\nup{service=\"admin\"} 1\nup{service=\"api\"} 0\n"; got != want {
		t.Errorf("after a second unregister: got %q, want %q", got, want)
	}
	again()
}

// TestUnregisterFuncDuringScrape checks that a func can unregister itself
// and register its replacement while it's called, as unregister doesn't
// wait for scrapes.
func TestUnregisterFuncDuringScrape(t *testing.T) {
	r := NewRegistry()
	var unregister func()
	replace := func() float64 {
		unregister()
		if _, err := r.Scope().GaugeFunc("f", "", func() float64 { return 2 }); err != nil {
			t.Error(err)
		}
		return 1
	}
	var err error
	if unregister, err = r.Scope().GaugeFunc("f", "", replace); err != nil {
		t.Fatal(err)
	}
	done := make(chan string, 1)
	go func() { done <- scrape(r) }()
	select {
	case got := <-done:
		if got != "# TYPE f gauge\nf 1\n" {
			t.Errorf("scrape that replaced the func: %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("unregister from a func blocked the scrape")
	}
	if got, want := scrape(r), "# TYPE f gauge\nf 2\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestDeleteCollectors checks that deleting other series leaves the series
// of collectors alone.
func TestDeleteCollectors(t *testing.T) {
	r := NewRegistry()
	if _, err := link.AddCollector(r.Scope(), "k", nil, gaugeCollector("collected", func() float64 { return 7 })); err != nil {
		t.Fatal(err)
	}
	v := Must(r.Scope().GaugeVec("g", "", []string{"k"}))
	v.With("a").Set(1)
	v.Reset()
	if got, want := scrape(r), "# TYPE collected gauge\ncollected 7\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestDeleteConcurrent deletes and resets series while other goroutines
// look them up, update them through kept handles, scrape and register
// funcs, then checks the families' invariants and the cap.
func TestDeleteConcurrent(t *testing.T) {
	const capped, keys, workers, iterations = 8, 32, 4, 2000
	r := NewRegistry()
	now := fakeClock(r)
	plain := Must(r.Scope().CounterVec("plain_total", "", []string{"k"}, WithStripes(4)))
	tagged := Must(r.Scope().Tagged(Labels{"t": "1"}).HistogramVec("tagged", "", []string{"k"}, []float64{1}, WithMaxSeries(capped)))
	other := Must(r.Scope().Tagged(Labels{"t": "2"}).HistogramVec("tagged", "", []string{"k"}, []float64{1}, WithMaxSeries(capped)))
	idle := Must(r.Scope().GaugeVec("idle", "", []string{"k"}, WithIdleTimeout(time.Nanosecond), WithMaxSeries(capped)))

	var stop atomic.Bool
	var wg, bg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			held := idle.With(fmt.Sprint(w))
			for i := range iterations {
				k := fmt.Sprint((i * (w + 1)) % keys)
				plain.With(k).Inc()
				tagged.With(k).Observe(0.5)
				other.With(k).Observe(2)
				held.Add(1)
				idle.With(k).Set(1)
				if i%100 == 0 {
					runtime.Gosched()
				}
			}
		})
		wg.Go(func() {
			for i := range iterations {
				k := fmt.Sprint((i * (w + 3)) % keys)
				plain.Delete(k)
				tagged.Delete(k)
				idle.Delete(k)
				switch i % 200 {
				case 0:
					tagged.Reset()
				case 50:
					idle.Reset()
				case 100:
					tagged.Delete(overflowValue)
				case 150:
					plain.Reset()
				}
			}
		})
	}
	bg.Go(func() {
		for !stop.Load() {
			now.Add(int64(time.Millisecond))
			out := scrape(r)
			if n := strings.Count(out, "tagged_count{t=\"1\",k=") - strings.Count(out, "tagged_count{t=\"1\",k=\"__overflow__\"}"); n > capped {
				t.Errorf("%d series of tagged{t=\"1\"}, over the cap of %d", n, capped)
			}
		}
	})
	bg.Go(func() {
		sc := r.Scope().Tagged(Labels{"t": "1"})
		for i := 0; !stop.Load(); i++ {
			unregister, err := sc.GaugeFunc("f", "", func() float64 { return float64(i) })
			if err != nil {
				t.Errorf("GaugeFunc after unregister: %v", err)
				return
			}
			unregister()
		}
	})
	wg.Wait()
	stop.Store(true)
	bg.Wait()

	for _, f := range []*family{plain.v.fam, tagged.v.fam, idle.v.fam} {
		soakCheckFamily(t, f)
		limit := int64(f.maxSeries)
		if f.idle > 0 {
			// Each worker's handle and With result may reattach a swept series.
			limit += 2 * workers
		}
		if f.maxSeries > 0 && f.live.Load() > limit {
			t.Errorf("%s: %d live series, over the limit of %d", f.name, f.live.Load(), limit)
		}
	}
	// Lookups still find every series in the index, and missing values
	// get new series.
	for k := range keys {
		c := plain.With(fmt.Sprint(k))
		c.Inc()
		if plain.With(fmt.Sprint(k)) != c {
			t.Fatalf("key %d: With returned another series", k)
		}
	}
}

// TestResetTaggedDetached checks that Reset through a Tagged view deletes
// the view's idle series that expiry removed, and keeps those of other
// views, which come back when their handles are updated, and forgets the
// ones the garbage collector freed.
func TestResetTaggedDetached(t *testing.T) {
	r := NewRegistry()
	now := fakeClock(r)
	opts := []Option{WithIdleTimeout(time.Second)}
	a := Must(r.Scope().Tagged(Labels{"t": "a"}).CounterVec("c_total", "", []string{"k"}, opts...))
	b := Must(r.Scope().Tagged(Labels{"t": "b"}).CounterVec("c_total", "", []string{"k"}, opts...))
	f := a.v.fam
	ax, by := a.With("x"), b.With("y")
	ax.Inc()
	by.Add(2)
	func() { b.With("z").Inc() }()
	scrape(r)
	now.Add(int64(2 * time.Second))
	if got := scrape(r); got != "" || detachedCount(t, f) != 3 {
		t.Fatalf("%d detached, scrape %q, want 3 and nothing", detachedCount(t, f), got)
	}
	// b's z is referenced by nothing, so the garbage collector frees it.
	freed := 0
	if !collectUntil(func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		freed = 0
		for _, ws := range f.detached {
			for _, w := range ws {
				if w.Value() == nil {
					freed++
				}
			}
		}
		return freed == 1
	}) {
		t.Fatalf("%d detached series freed after 5s of garbage collections, want only b's z, which nothing references", freed)
	}
	a.Reset()
	if n := detachedCount(t, f); n != 1 {
		t.Fatalf("%d detached after a's Reset, want only b's y", n)
	}
	if seriesOf(ax).is(flagDetached) {
		t.Error("a's x is still detached after Reset, so an update would bring it back")
	}
	ax.Inc()
	by.Inc()
	if got := a.With("x"); got == ax || got.Value() != 0 {
		t.Errorf("a's x came back after Reset: %d", got.Value())
	}
	want := `# TYPE c_total counter
c_total{t="a",k="x"} 0
c_total{t="b",k="y"} 3
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}
