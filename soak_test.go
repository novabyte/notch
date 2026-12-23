// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

var (
	soakTime = flag.Duration("soak", 0, "how long TestSoak runs (default 1s, 250ms with -short)")
	soakSeed = flag.Uint64("soak.seed", 0, "seed of TestSoak's random inputs (default random)")
)

// TestSoak updates, scrapes and registers metrics of one registry from
// many goroutines at once, with a series cap, an idle timeout, stripes,
// collectors, deletions and unregistered funcs, and checks invariants
// throughout and at the end. It runs for a second, or a quarter of one
// with -short; run it for longer with -soak, as task soak does. A run that
// hasn't reached every path by then goes on until it has, for up to a
// minute more. Its random inputs come from a seed it logs, which -soak.seed
// sets; the goroutines still interleave differently in every run.
func TestSoak(t *testing.T) {
	d := *soakTime
	switch {
	case d != 0:
	case testing.Short():
		d = 250 * time.Millisecond
	default:
		d = time.Second
	}
	seed := *soakSeed
	for seed == 0 {
		seed = rand.Uint64()
	}
	t.Logf("seed %d", seed)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("failed with seed %d: run with -soak.seed=%d for the same random inputs", seed, seed)
		}
	})
	newRand := soakRands(seed)
	const (
		exactCap, exactKeys = 32, 64
		idleCap, idleKeys   = 64, 100000
		heldCap, heldKeys   = 2, 4
		histKeys            = 8
		churnCap, churnKeys = 16, 48
		depthCap            = 24
	)
	r := NewRegistry(WithDefaultMaxSeries(0))
	sweepOften(r)
	clock := fakeClock(r)
	keys := make([]string, idleKeys)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}

	exact := Must(r.Scope().CounterVec("exact_total", "", []string{"k"}, WithMaxSeries(exactCap)))
	idle := Must(r.Scope().CounterVec("idle_total", "", []string{"k"}, WithMaxSeries(idleCap), WithIdleTimeout(time.Second)))
	held := Must(r.Scope().CounterVec("held_total", "", []string{"k"}, WithMaxSeries(heldCap), WithIdleTimeout(time.Second), WithStripes(4)))
	idleHist := Must(r.Scope().HistogramVec("idle_seconds", "", []string{"k"}, DefaultBuckets(), WithIdleTimeout(time.Second), WithStripes(4)))
	hist := Must(r.Scope().HistogramVec("lat_seconds", "", []string{"k"}, DefaultBuckets()))
	work := Must(r.Scope().FloatCounter("work_seconds_total", "", WithStripes(0)))
	steps := Must(r.Scope().Counter("steps_total", "", WithStripes(0)))
	inflight := Must(r.Scope().Gauge("inflight", ""))
	inflightInt := Must(r.Scope().IntGauge("inflight_int", ""))
	// depth is incremented and decremented through the same handle, so
	// every series it shows ends at zero, even after deletions, expiry and
	// overflow.
	depth := Must(r.Scope().IntGaugeVec("depth", "", []string{"k"}, WithMaxSeries(depthCap), WithIdleTimeout(time.Second)))
	// churn_total is deleted from and reset through two tagged views.
	churnOpts := []Option{WithMaxSeries(churnCap), WithIdleTimeout(time.Second)}
	churns := []*CounterVec{
		Must(r.Scope().Tagged(Labels{"t": "a"}).CounterVec("churn_total", "", []string{"k"}, churnOpts...)),
		Must(r.Scope().Tagged(Labels{"t": "b"}).CounterVec("churn_total", "", []string{"k"}, churnOpts...)),
	}
	// grown_total only grows, but for resets, faster than scrapes list it.
	grown := Must(r.Scope().CounterVec("grown_total", "", []string{"k"}))
	var funcCalls atomic.Int64
	if _, err := r.Scope().GaugeFunc("func", "", func() float64 { return float64(funcCalls.Add(1)) }); err != nil {
		t.Fatal(err)
	}
	// Self metrics count the series, overflow lookups and expired series
	// of the families above, and the scrapes.
	if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
		t.Fatal(err)
	}

	var (
		stop                              atomic.Bool
		writes, observations, workQuarter atomic.Int64
		comebacks, deletions, collectors  atomic.Int64
		wg                                sync.WaitGroup
	)
	// Every loop calls failed once an iteration, and yields there once in
	// GOMAXPROCS calls. With few Ps, the loops that never block would keep
	// the others, such as the scraper that advances the clock, waiting a
	// time slice each; with many, yielding less often keeps them from all
	// waiting for the scheduler's lock. Yields aren't inputs, so they don't
	// come from the seed.
	procs := runtime.GOMAXPROCS(0)
	failed := func() bool {
		if rand.IntN(procs) == 0 {
			runtime.Gosched()
		}
		if t.Failed() {
			stop.Store(true)
		}
		return stop.Load()
	}
	native := startNativeSoak(t, r, clock, &wg, newRand, failed)
	utf8Names := startUTF8Soak(t, &wg, newRand, failed)
	exemplars := startExemplarSoak(t, r, clock, &wg, newRand, failed)
	discard := startDiscardSoak(t, &wg, newRand, failed)
	om2 := startOpenMetrics2Soak(t, r, clock, &wg, newRand, failed)
	vecFuncs := startVecFuncSoak(t, r, &wg, newRand, failed)
	unscraped := startUnscrapedSoak(t, &wg, newRand, failed)

	// Writers to the capped family without expiry, whose total must be
	// exact, and to the histograms, striped counters and gauges.
	for range 4 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				k := keys[rng.IntN(exactKeys)]
				exact.With(k).Inc()
				steps.Inc()
				writes.Add(1)
				inflight.Add(1)
				inflightInt.Inc()
				d := depth.With(k)
				d.Add(2)
				hist.With(keys[rng.IntN(histKeys)]).Observe(rng.ExpFloat64() / 10)
				observations.Add(1)
				work.Add(0.25)
				workQuarter.Add(1)
				idleHist.With(k).Observe(0.1)
				d.Sub(2)
				inflightInt.Dec()
				inflight.Add(-1)
			}
		})
	}
	// Transient writers to idle_total, which don't keep handles, so their
	// series expire, make room for others and are garbage collected.
	for range 2 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				idle.With(keys[rng.IntN(idleKeys)]).Inc()
			}
		})
	}
	// Holders keep a handle to a held_total series while it expires and
	// comes back.
	for range 8 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				k := keys[rng.IntN(heldKeys)]
				h := held.With(k)
				for range 1 + rng.IntN(20) {
					if seriesOf(h).is(flagDetached) {
						comebacks.Add(1)
					}
					h.Inc()
					time.Sleep(time.Duration(rng.IntN(8000)) * time.Microsecond)
					if seriesOf(h).is(flagDetached) {
						comebacks.Add(1)
					}
					// A full family overflows the values of a detached
					// series, but never gives them another series.
					if got := held.With(k); got != h && !seriesOf(h).is(flagOverflow) && !seriesOf(got).is(flagOverflow) {
						t.Errorf("held_total{k=%q}: With returned %p (overflow %v) while %p (detached %v) is held", k, got, seriesOf(got).is(flagOverflow), h, seriesOf(h).is(flagDetached))
						return
					}
				}
			}
		})
	}
	// A patient holder keeps its handle through two scrapes a second apart
	// on the clock, which must expire its series, and brings it back. The
	// holders above depend on timing, and on a slow machine a short run may
	// see none of theirs come back.
	patient := Must(r.Scope().CounterVec("patient_total", "", []string{"k"}, WithIdleTimeout(time.Second)))
	wg.Go(func() {
		var buf []byte
		for !failed() {
			h := patient.With("k")
			h.Inc()
			for range 2 {
				clock.Add(int64(time.Second))
				buf = r.AppendText(buf[:0])
			}
			if !seriesOf(h).is(flagDetached) {
				t.Error("patient_total: a held series wasn't expired by two scrapes a second apart")
				return
			}
			comebacks.Add(1)
			h.Inc()
			time.Sleep(10 * time.Millisecond)
		}
	})
	// Churners write to churn_total, and delete series they hold, which
	// then never come back.
	for range soakChurners {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				v := churns[rng.IntN(len(churns))]
				k := keys[rng.IntN(churnKeys)]
				v.With(k).Inc()
				if rng.IntN(4) != 0 {
					continue
				}
				h := v.With(k)
				h.Inc()
				if !v.Delete(k) {
					continue
				}
				deletions.Add(1)
				h.Inc()
				if got := v.With(k); got == h && !seriesOf(h).is(flagOverflow) {
					t.Errorf("churn_total{k=%q}: With returned the deleted %p (detached %v)", k, h, seriesOf(h).is(flagDetached))
					return
				}
			}
		})
	}
	// A deleter deletes and resets churn_total through all its views, its
	// overflow series, and series of idle_seconds.
	deleteRng := newRand()
	wg.Go(func() {
		for i := 0; !failed(); i++ {
			v := churns[deleteRng.IntN(len(churns))]
			switch i % 100 {
			case 0:
				v.Reset()
			case 50:
				for _, c := range churns {
					c.Reset()
				}
			case 25, 75:
				v.Delete(overflowValue)
			default:
				if v.Delete(keys[deleteRng.IntN(churnKeys)]) {
					deletions.Add(1)
				}
				churns[0].Delete(keys[deleteRng.IntN(churnKeys)])
				idleHist.Delete(keys[deleteRng.IntN(exactKeys)])
				depth.Delete(keys[deleteRng.IntN(exactKeys)])
				if i%1000 == 999 {
					depth.Reset()
				}
			}
			time.Sleep(time.Duration(deleteRng.IntN(100)) * time.Microsecond)
		}
	})
	// Registration in the meantime: idempotent registrations of the
	// families above, new families up to a bound, collectors, and funcs
	// unregistered and registered again.
	wg.Go(func() {
		var unregisters [3]func()
		for i := 0; !failed(); i++ {
			fs := r.Scope().Tagged(Labels{"i": strconv.Itoa(i % 3)})
			if u := unregisters[i%3]; u != nil {
				u()
			}
			u, err := fs.GaugeFunc("replaced", "", func() float64 { return 1 })
			if err != nil {
				t.Error(err)
			}
			unregisters[i%3] = u
			if v := Must(r.Scope().CounterVec("exact_total", "", []string{"k"}, WithMaxSeries(exactCap))); v.v.fam != exact.v.fam {
				t.Error("registering exact_total again returned another family")
			}
			sc := r.Scope().Sub("reg").Tagged(Labels{"i": strconv.Itoa(i % 10)})
			Must(sc.Counter(fmt.Sprintf("c%d_total", i%50), "")).Inc()
			// A collector of a scope of its own, built while scrapes run.
			if i%10 == 0 && i < 1000 {
				cs := r.Scope().Sub("reg").Tagged(Labels{"c": strconv.Itoa(i / 10)})
				_, err := link.AddCollector(cs, "soak", nil, func(register link.Registrar) (func(), error) {
					hs, err := register([]link.Metric{{Kind: link.Gauge, Name: "collected"}})
					if err != nil {
						return nil, err
					}
					collectors.Add(1)
					g := hs[0].(*Gauge)
					return func() { g.Add(1) }, nil
				})
				if err != nil {
					t.Error(err)
				}
			}
			time.Sleep(100 * time.Microsecond)
		}
	})
	// The garbage collector clears the weak pointers of expired series.
	wg.Go(func() {
		for !failed() {
			runtime.GC()
			time.Sleep(50 * time.Millisecond)
		}
	})
	// A grower adds series to grown_total up to 4,096, then resets it, and
	// counts the listings that took a list of 64 or more of its changes:
	// once a listing read it after a reset, nothing unlinks its series, so
	// the list grows without being scanned (see track).
	var bigMerges atomic.Int64
	wg.Go(func() {
		f := grown.v.fam
		for !failed() {
			var big *[]*series
			for i := 0; i < 4096 && !failed(); i++ {
				grown.With(keys[i]).Inc()
				if i%64 == 0 {
					f.mu.Lock()
					p := f.changes.Load()
					if big != nil && p != big {
						bigMerges.Add(1)
						big = nil
					}
					if p != nil && p != &relistAll && len(*p) >= 64 {
						big = p
					}
					f.mu.Unlock()
				}
				if i%256 == 255 {
					time.Sleep(time.Millisecond)
				}
			}
			grown.Reset()
		}
	})
	// Structural checks of the families with an idle timeout and of
	// grown_total, and of the lists scrapes read.
	wg.Go(func() {
		for !failed() {
			for _, f := range []*family{idle.v.fam, held.v.fam, idleHist.v.fam, churns[0].v.fam, depth.v.fam, native.reset.v.fam, grown.v.fam} {
				soakCheckFamily(t, f)
				checkList(t, f)
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	// Two scrapers. One advances the clock by the idle timeout, so series
	// expire after a scrape without updates.
	for scraper := range 2 {
		wg.Go(func() {
			prev := make(map[string]float64)
			var buf []byte
			for !failed() {
				if scraper == 0 {
					clock.Add(int64(time.Second))
				}
				buf = r.AppendText(buf[:0])
				samples := soakSamples(t, string(buf))
				soakCheckScrape(t, samples, prev, exactCap, churnCap)
				prev = samples
			}
		})
	}
	// A scraper through link.Collect, as other formats scrape. Series
	// can't be created after the clock's time.
	wg.Go(func() {
		prev := make(map[string]float64)
		for !failed() {
			out, created := collectText(r)
			now := time.Duration(clock.Load())
			samples := soakSamples(t, out)
			soakCheckScrape(t, samples, prev, exactCap, churnCap)
			prev = samples
			for s, c := range created {
				if c > now {
					t.Errorf("%s created at %v, after the clock's %v", s, c, now)
				}
			}
		}
	})
	// A scraper in OpenMetrics with created samples, whose output must
	// follow the specification and have the samples of the text format.
	// Series can't be created after the clock's time, and native_reset_seconds'
	// counts go down only with a later start (see nativeSoak.checkStarts).
	wg.Go(func() {
		prev := make(map[string]float64)
		prevStarts := make(map[string]int64)
		var buf []byte
		for !failed() {
			buf = r.appendOpenMetrics(buf[:0], true)
			now := r.startUnixNano + clock.Load()
			out := string(buf)
			if err := checkOpenMetrics(out); err != nil {
				t.Errorf("OpenMetrics scrape: %v", err)
				continue
			}
			starts := make(map[string]int64)
			for line := range strings.Lines(out) {
				if name, value, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " "); strings.Contains(name, "_created") {
					c, err := parseCreated(value)
					if err != nil || c > now {
						t.Errorf("%s created at %s (%v), after the clock's %d", name, value, err, now)
					}
					if labels, ok := strings.CutPrefix(name, "native_reset_seconds_created"); ok {
						starts[labels] = c
					}
				}
			}
			samples := soakSamples(t, normalizeOpenMetrics(out))
			soakCheckScrape(t, samples, prev, exactCap, churnCap)
			native.checkStarts(t, samples, prev, starts, prevStarts)
			prev, prevStarts = samples, starts
		}
	})

	// The paths every run must reach while it runs. A slow machine, such as
	// an emulated one, may not reach them all in d, so the run goes on
	// until it has, for up to a minute more.
	paths := []struct {
		name    string
		reached func() bool
	}{
		{"held series brought back", func() bool { return comebacks.Load() > 0 }},
		{"series deleted", func() bool { return deletions.Load() > 0 }},
		{"exact_total overflow lookups", func() bool { return exact.v.fam.overflows.Load() > 0 }},
		{"idle_total series expired", func() bool { return idle.v.fam.expired.Load() > 0 }},
		{"collectors built after the first", func() bool { return collectors.Load() > 1 }},
		{"native_churn_seconds and native_reset_seconds series checked", func() bool { return native.checked.Load() > 0 }},
		{"native_reset_seconds resets seen", func() bool { return native.resets.Load() > 0 }},
		{"native_reset_seconds resets by reads, after they read the series", func() bool { return native.scrapeResets.Load() > 0 }},
		{"native_direct_seconds resets", func() bool { return native.directResets.Load() > 0 }},
		{"exemplars checked", func() bool { return exemplars.checked.Load() > 0 }},
		{"scrapes in every scheme", func() bool { return utf8Names.scrapes.Load() >= int64(numEscapings) }},
		{"exemplars checked in OpenMetrics 2.0", func() bool { return om2.checked.Load() > 0 }},
		{"soak_vecfunc scrapes checked", func() bool { return vecFuncs.checked.Load() > 0 }},
		{"soak_vecfunc funcs registered again", func() bool { return vecFuncs.registrations.Load() > 0 }},
		{"soak_unscraped_total swept by lookups", func() bool { return unscraped.fam.expired.Load() > 0 }},
		{"soak_unscraped_total series brought back", func() bool { return unscraped.comebacks.Load() > 0 }},
		{"grown_total listings that merged 64 or more new series", func() bool { return bigMerges.Load() > 0 }},
	}
	missing := func() []string {
		var names []string
		for _, p := range paths {
			if !p.reached() {
				names = append(names, p.name)
			}
		}
		return names
	}
	time.Sleep(d)
	if m := missing(); len(m) > 0 {
		start := time.Now()
		for deadline := start.Add(time.Minute); len(missing()) > 0 && !failed() && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
		}
		t.Logf("ran %v more to reach %s", time.Since(start).Round(time.Millisecond), strings.Join(m, "; "))
	}
	if m := missing(); len(m) > 0 && !t.Failed() {
		t.Errorf("paths not reached: %s", strings.Join(m, "; "))
	}
	stop.Store(true)
	wg.Wait()
	if t.Failed() {
		return
	}

	samples := soakSamples(t, scrape(r))
	soakCheckScrape(t, samples, nil, exactCap, churnCap)
	var total, count float64
	for s, v := range samples {
		switch {
		case strings.HasPrefix(s, "exact_total{"):
			total += v
		case strings.HasPrefix(s, "lat_seconds_count{"):
			count += v
		}
	}
	if total != float64(writes.Load()) {
		t.Errorf("exact_total adds up to %v, want %d writes", total, writes.Load())
	}
	if count != float64(observations.Load()) {
		t.Errorf("lat_seconds counts %v observations, want %d", count, observations.Load())
	}
	native.check(t, samples)
	utf8Names.check(t)
	exemplars.check(t)
	discard.check(t, samples)
	om2.check(t, r)
	vecFuncs.check(t, r)
	unscraped.check(t)
	// Every lookup that got the overflow series of exact_total was counted,
	// and incremented it once.
	if got, want := samples[`exact_total{k="__overflow__"}`], float64(exact.v.fam.overflows.Load()); got != want {
		t.Errorf("exact_total's overflow series = %v, but %v overflow lookups", got, want)
	}
	if n := exact.v.fam.live.Load(); n != exactCap {
		t.Errorf("exact_total has %d series, want its cap of %d", n, exactCap)
	}
	if got, want := steps.Value(), uint64(writes.Load()); got != want {
		t.Errorf("steps_total = %d, want %d", got, want)
	}
	if got, want := work.Value(), float64(workQuarter.Load())/4; got != want {
		t.Errorf("work_seconds_total = %v, want %v", got, want)
	}
	if v := inflight.Value(); v != 0 {
		t.Errorf("inflight = %v after every Add(1) was undone", v)
	}
	if v := inflightInt.Value(); v != 0 {
		t.Errorf("inflight_int = %d after every Inc was undone", v)
	}
	for s, v := range samples {
		if strings.HasPrefix(s, "depth{") && v != 0 {
			t.Errorf("%s = %v after every Add(2) was undone", s, v)
		}
	}
	soakCheckFamily(t, idle.v.fam)
	soakCheckFamily(t, held.v.fam)
	soakCheckFamily(t, patient.v.fam)
	soakCheckFamily(t, idleHist.v.fam)
	soakCheckFamily(t, exact.v.fam)
	soakCheckFamily(t, churns[0].v.fam)
	soakCheckFamily(t, depth.v.fam)
	soakCheckFamily(t, native.reset.v.fam)
	soakCheckFamily(t, grown.v.fam)
	t.Logf("%v: %d writes, %d observations, %d scrapes, %d held series brought back, %d series deleted, %d overflow lookups, %d idle_total series expired, %d collectors built, %d grown_total listings merging 64 or more series", d, writes.Load(), observations.Load(), funcCalls.Load(), comebacks.Load(), deletions.Load(), exact.v.fam.overflows.Load(), idle.v.fam.expired.Load(), collectors.Load(), bigMerges.Load())
}

// soakRands returns a function that returns a source of random inputs
// for a goroutine of TestSoak, each its own stream of seed. Only the test's
// goroutine calls it, so each goroutine gets the same stream in every run.
func soakRands(seed uint64) func() *rand.Rand {
	var stream uint64
	return func() *rand.Rand {
		stream++
		return rand.New(rand.NewPCG(seed, stream))
	}
}

// soakChurners is the number of goroutines that write to churn_total.
const soakChurners = 4

// soakCheckScrape checks a scrape: the caps of exact_total and
// churn_total, also as the self metrics count them, the counters of
// exact_total and of the self metrics never going down since the previous
// scrape prev, the funcs registered again, the int gauges' values, and
// the histograms' buckets. depth's writers hold handles, which
// bring their series back past its cap if they expired, so its cap isn't
// checked. A churner's With(k).Inc() brings back a series a scrape removed
// between the two calls, past the cap, so churn_total may go over its cap
// by one series per churner.
func soakCheckScrape(t *testing.T, samples, prev map[string]float64, exactCap, churnCap int) {
	t.Helper()
	exactSeries, churnSeries := 0, 0
	for s, v := range samples {
		switch {
		case strings.HasPrefix(s, "depth{"):
			if v < 0 || v != math.Trunc(v) {
				t.Errorf("%s = %v, want a whole number >= 0", s, v)
			}
		case s == "inflight_int":
			if v < 0 || v > 4 {
				t.Errorf("%s = %v with 4 writers", s, v)
			}
		case strings.HasPrefix(s, "churn_total{"):
			if !strings.HasSuffix(s, `,k="__overflow__"}`) {
				churnSeries++
			}
		case strings.HasPrefix(s, "self_overflows_total{") || strings.HasPrefix(s, "self_expired_total{") || s == "self_scrapes_total" || s == "self_scrape_seconds_total":
			if p, ok := prev[s]; ok && v < p {
				t.Errorf("%s went from %v to %v", s, p, v)
			}
		case s == `self_series{family="exact_total"}`:
			if v > float64(exactCap) {
				t.Errorf("%s = %v, over the cap of %d", s, v, exactCap)
			}
		case s == `self_series{family="churn_total"}`:
			if v > float64(churnCap+soakChurners) {
				t.Errorf("%s = %v, over the cap of %d plus %d", s, v, churnCap, soakChurners)
			}
		case strings.HasPrefix(s, "replaced{"):
			if v != 1 {
				t.Errorf("%s = %v, want 1", s, v)
			}
		case strings.HasPrefix(s, "reg_collected{"):
			if v == 0 {
				t.Errorf("%s scraped before its collector's first update", s)
			}
		case strings.HasPrefix(s, "exact_total{"):
			if s != `exact_total{k="__overflow__"}` {
				exactSeries++
			}
			if p, ok := prev[s]; ok && v < p {
				t.Errorf("%s went from %v to %v", s, p, v)
			}
		case strings.HasSuffix(s, `,le="+Inf"}`) || strings.HasSuffix(s, `{le="+Inf"}`):
			name, labels, _ := strings.Cut(strings.TrimSuffix(s, `le="+Inf"}`), "_bucket{")
			labels = strings.TrimSuffix(labels, ",")
			countKey := name + "_count"
			if labels != "" {
				countKey += "{" + labels + "}"
			}
			if c, ok := samples[countKey]; !ok || c != v {
				t.Errorf("%s = %v, but %s = %v", s, v, countKey, c)
			}
			last := 0.0
			// native_seconds and ex_native_seconds have native buckets
			// only.
			bounds := DefaultBuckets()
			switch name {
			case "native_seconds", "ex_native_seconds":
				bounds = nil
			}
			for _, b := range bounds {
				key := name + "_bucket{"
				if labels != "" {
					key += labels + ","
				}
				key += `le="` + strconv.FormatFloat(b, 'g', -1, 64) + `"}`
				bv, ok := samples[key]
				if !ok || bv < last || bv > v {
					t.Errorf("%s = %v (present %v) after %v, +Inf %v", key, bv, ok, last, v)
				}
				last = bv
			}
		}
	}
	if exactSeries > exactCap {
		t.Errorf("exact_total has %d series, over its cap of %d", exactSeries, exactCap)
	}
	if churnSeries > churnCap+soakChurners {
		t.Errorf("churn_total has %d series, over its cap of %d plus %d", churnSeries, churnCap, soakChurners)
	}
}

// nativeSoak observes histograms with native buckets during TestSoak, over
// a range wide enough to halve their resolution many times.
type nativeSoak struct {
	// all is never deleted, so its counts must add up to observations,
	// and each of its buckets must count the values it tallied. churn has
	// few buckets, and its series are deleted and created again, so new
	// ones halve their resolution again. reset's series start again from
	// zero (see WithNativeReset) at least a second apart on the clock,
	// which the scrapers advance, and expire when idle.
	all, churn, reset *HistogramVec
	observations      atomic.Int64
	// tally counts the values observed in each series of all, by k.
	tally [nativeSoakKeys]nativeTally
	// direct is reset by a goroutine of its own, while observations go on.
	// Its family resets only then. directBefore and directAfter are the
	// observations that had started before the last reset began and once
	// it returned (see startedCount), under the native mutex of direct: its
	// final count is the observations that started after the reset, so it
	// counts all of those after directAfter and none of those before
	// directBefore.
	direct                    *Histogram
	directObservations        atomic.Int64
	directResets              atomic.Int64
	directBefore, directAfter uint64
	// resets counts the resets the protobuf scraper saw, and scrapeResets
	// those that its scrapes and the checker's reads did after they read a
	// series.
	resets, scrapeResets atomic.Int64
	// The writers of churn hold pause for reading while they observe, and
	// record the series they wrote in held, which a checker reads while it
	// holds pause.
	pause   sync.RWMutex
	mu      sync.Mutex
	held    map[*Histogram]bool
	checked atomic.Int64
}

// nativeSoakKeys is the number of series of nativeSoak's all.
const nativeSoakKeys = 4

// nativeTally counts observed values by their native bucket at schema 8,
// the highest, from which halving the resolution merges buckets.
type nativeTally struct {
	pos, neg  map[int32]uint64
	zero, nan uint64
}

func (nt *nativeTally) add(v float64) {
	switch a := math.Abs(v); {
	case v != v:
		nt.nan++
	case a <= nativeZeroThreshold:
		nt.zero++
	case v > 0:
		nt.pos[nativeKey(a, maxSchema)]++
	default:
		nt.neg[nativeKey(a, maxSchema)]++
	}
}

// at returns the counts of m, buckets at schema 8, at schema s, merged
// as halving the resolution merges them.
func at(m map[int32]uint64, s int32) map[int32]uint64 {
	out := make(map[int32]uint64)
	for key, n := range m {
		for range maxSchema - s {
			key = (key + 1) >> 1
		}
		out[key] += n
	}
	return out
}

func startNativeSoak(t *testing.T, r *Registry, clock *atomic.Int64, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *nativeSoak {
	// reset's series have fewer buckets than the values take at schema -4,
	// so they reset often.
	const churnMax, churnKeys, resetMax = 8, 8, 4
	ns := &nativeSoak{
		all:   Must(r.Scope().HistogramVec("native_seconds", "", []string{"k"}, nil, WithNativeBuckets(schemaFactor(8), 20))),
		churn: Must(r.Scope().HistogramVec("native_churn_seconds", "", []string{"k"}, DefaultBuckets(), WithNativeBuckets(schemaFactor(8), churnMax), WithIdleTimeout(time.Second), WithStripes(4))),
		reset: Must(r.Scope().HistogramVec("native_reset_seconds", "", []string{"k"}, DefaultBuckets(), WithNativeBuckets(schemaFactor(8), resetMax), WithNativeReset(time.Second), WithIdleTimeout(time.Second), WithStripes(4))),
		// The clock never gets that far, so only the resetter below resets.
		direct: Must(r.Scope().Histogram("native_direct_seconds", "", DefaultBuckets(), WithNativeBuckets(schemaFactor(8), resetMax), WithNativeReset(1<<62), WithStripes(4))),
		held:   make(map[*Histogram]bool),
	}
	for i := range ns.tally {
		ns.tally[i] = nativeTally{pos: make(map[int32]uint64), neg: make(map[int32]uint64)}
	}
	value := func(rng *rand.Rand) float64 {
		v := math.Exp(rng.NormFloat64() * 8)
		switch rng.IntN(8) {
		case 0:
			return -v
		case 1:
			return 0
		case 2:
			if rng.IntN(4) == 0 {
				return math.NaN()
			}
		}
		return v
	}
	for range 4 {
		rng := newRand()
		wg.Go(func() {
			var tally [nativeSoakKeys]nativeTally
			for i := range tally {
				tally[i] = nativeTally{pos: make(map[int32]uint64), neg: make(map[int32]uint64)}
			}
			defer func() {
				ns.mu.Lock()
				defer ns.mu.Unlock()
				for i, nt := range tally {
					all := &ns.tally[i]
					for k, n := range nt.pos {
						all.pos[k] += n
					}
					for k, n := range nt.neg {
						all.neg[k] += n
					}
					all.zero += nt.zero
					all.nan += nt.nan
				}
			}()
			for !failed() {
				for range 50 {
					k, v := rng.IntN(nativeSoakKeys), value(rng)
					ns.all.With(strconv.Itoa(k)).Observe(v)
					tally[k].add(v)
					ns.observations.Add(1)
				}
				ns.direct.Observe(value(rng))
				ns.directObservations.Add(1)
				ns.pause.RLock()
				h := ns.churn.With(strconv.Itoa(rng.IntN(churnKeys)))
				hr := ns.reset.With(strconv.Itoa(rng.IntN(4)))
				for range 1 + rng.IntN(50) {
					h.Observe(value(rng))
					hr.Observe(value(rng))
				}
				ns.mu.Lock()
				ns.held[h] = true
				ns.held[hr] = true
				ns.mu.Unlock()
				ns.pause.RUnlock()
			}
		})
	}
	deleteRng := newRand()
	wg.Go(func() {
		for !failed() {
			ns.churn.Delete(strconv.Itoa(deleteRng.IntN(churnKeys)))
			time.Sleep(time.Duration(deleteRng.IntN(2000)) * time.Microsecond)
		}
	})
	// The resetter of direct. Each reset is a nanosecond later on the
	// clock, so its start always moves. Right after a reset, direct counts
	// only observations that started after it began.
	resetRng := newRand()
	wg.Go(func() {
		s := seriesOf(ns.direct)
		n := s.nat()
		for !failed() {
			n.mu.Lock()
			before := startedCount(s)
			s.reset(clock.Add(1))
			count := classicCount(s)
			after := startedCount(s)
			ns.directBefore, ns.directAfter = before, after
			n.mu.Unlock()
			if count > after-before {
				t.Errorf("native_direct_seconds counts %d right after a reset, which only %d observations started during or after", count, after-before)
			}
			ns.directResets.Add(1)
			time.Sleep(time.Duration(resetRng.IntN(2000)) * time.Microsecond)
		}
	})
	// Now and then, with the writers of churn and reset stopped, the native
	// buckets of each series they wrote must count as many observations as
	// its classic ones: none was lost or counted twice while observations,
	// scrapes, halvings of the resolution and resets raced.
	wg.Go(func() {
		for !failed() {
			time.Sleep(20 * time.Millisecond)
			ns.pause.Lock()
			ns.mu.Lock()
			for h := range ns.held {
				f := seriesOf(h).fam
				name := f.name
				// Observations that take a series of reset past its cap
				// while its native mutex is held, as a scrape holds it,
				// leave it due a reset, which the next read does after it
				// reads them, unless it's within a second of its start.
				if f.nativeReset > 0 {
					n := seriesOf(h).nat()
					n.mu.Lock()
					for i := range f.nativeMax + 1 {
						h.Observe(math.Pow(1e10, float64(10+i)))
					}
					n.mu.Unlock()
				}
				// The scrapers still read the series, and a read that finds
				// one due a reset resets it after, so the classic count is
				// the one read with the native buckets.
				ls := nativeOf(h)
				var count uint64
				for _, n := range ls.Counts {
					count += n
				}
				if ls.Count != count {
					t.Errorf("%s{%s}: native buckets count %d, classic ones %d", name, seriesOf(h).labels, ls.Count, count)
				}
				next := nativeOf(h)
				reset := next.Created != ls.Created
				if reset {
					ns.scrapeResets.Add(1)
					if next.Count != 0 || h.Count() != 0 {
						t.Errorf("%s{%s}: counts %d and %d after the read that reset it", name, seriesOf(h).labels, next.Count, h.Count())
					}
				}
				if n := len(ls.Positive) + len(ls.Negative); n > f.nativeMax && ls.Schema > minSchema && !reset {
					t.Errorf("%s{%s}: %d buckets at schema %d", name, seriesOf(h).labels, n, ls.Schema)
				}
				ns.checked.Add(1)
			}
			clear(ns.held)
			ns.mu.Unlock()
			ns.pause.Unlock()
		}
	})
	// A scraper in the protobuf format: decodeProto checks that every
	// histogram's buckets add up to its count, and native_seconds' counts
	// never go down, nor native_reset_seconds' but with a later start,
	// which is never after the clock's time. A read finds a series of
	// native_reset_seconds over its cap, at a schema above the lowest, when
	// it was due a reset, which the read does after it reads the series, or
	// when observations took it past its cap while the read held it, which
	// the next read resets (see WithNativeReset). Either way, two reads in a
	// row over the cap at the same schema and start mean the second was due
	// and reset it, so the read after them has a later start.
	wg.Go(func() {
		prev := make(map[string]uint64)
		type period struct {
			count          uint64
			start          int64
			schema         int32
			due, confirmed bool
		}
		prevReset := make(map[string]period)
		var buf []byte
		for !failed() {
			buf = r.appendProto(buf[:0])
			now := r.startUnixNano + clock.Load()
			fams, err := decodeProtoErr(buf)
			if err != nil {
				t.Error(err)
				return
			}
			for _, f := range fams {
				switch f.name {
				case "native_seconds":
					for _, m := range f.metrics {
						k := m.labels[0]
						if m.hist.count < prev[k] {
							t.Errorf("native_seconds{%s} counted %d, then %d", k, prev[k], m.hist.count)
						}
						prev[k] = m.hist.count
					}
				case "native_reset_seconds", "native_direct_seconds":
					for _, m := range f.metrics {
						k := f.name + "{" + strings.Join(m.labels, ",") + "}"
						p := prevReset[k]
						cur := period{count: m.hist.count, start: protoTime(t, m.created), schema: m.hist.schema}
						cur.due = f.name == "native_reset_seconds" && pbBuckets(m.hist) > resetMax && m.hist.schema > minSchema
						switch {
						case cur.start > now:
							t.Errorf("%s started at %d, after the clock's %d", k, cur.start, now)
						case cur.start < p.start || cur.start == p.start && cur.count < p.count:
							t.Errorf("%s counted %d since %d, then %d since %d", k, p.count, p.start, cur.count, cur.start)
						case cur.start == p.start && p.confirmed:
							t.Errorf("%s was read over its cap of %d buckets at schema %d twice since %d, but the second read didn't reset it", k, resetMax, p.schema, p.start)
						case cur.start > p.start && p.start != 0:
							ns.resets.Add(1)
						}
						if cur.due {
							ns.scrapeResets.Add(1)
						}
						cur.confirmed = cur.due && p.due && cur.start == p.start && cur.schema == p.schema
						prevReset[k] = cur
					}
				}
			}
		}
	})
	return ns
}

// pbBuckets returns the native buckets of h that counted something.
func pbBuckets(h pbHist) int {
	n := 0
	for _, c := range slices.Concat(h.posCounts, h.negCounts) {
		if c != 0 {
			n++
		}
	}
	return n
}

// checkStarts checks the series of reset in a scrape in OpenMetrics with
// created samples, samples, whose starts are by labels, against those of
// the previous scrape, prev and prevStarts: a series' count goes down only
// with a later start, and its start never goes back. It counts the resets
// it sees.
func (ns *nativeSoak) checkStarts(t *testing.T, samples, prev map[string]float64, starts, prevStarts map[string]int64) {
	t.Helper()
	for labels, start := range starts {
		key := "native_reset_seconds_count" + labels
		p, ok := prevStarts[labels]
		switch {
		case !ok:
		case start < p || start == p && samples[key] < prev[key]:
			t.Errorf("native_reset_seconds%s counted %v since %d, then %v since %d", labels, prev[key], p, samples[key], start)
		case start > p:
			ns.resets.Add(1)
		}
	}
}

// protoTime returns the nanoseconds since the epoch of a created time
// decodeTimestamp rendered.
func protoTime(t *testing.T, s string) int64 {
	t.Helper()
	ns, err := parseProtoTime(s)
	if err != nil {
		t.Errorf("created time %q: %v", s, err)
	}
	return ns
}

// check checks the final scrape samples and a final protobuf scrape: the
// counts of native_seconds add up to the observations in both, and its
// series halved their resolution.
func (ns *nativeSoak) check(t *testing.T, samples map[string]float64) {
	var text float64
	for s, v := range samples {
		if strings.HasPrefix(s, "native_seconds_count{") {
			text += v
		}
	}
	var proto uint64
	var schemas []int32
	for _, f := range decodeProto(t, ns.all.v.fam.reg.appendProto(nil)) {
		if f.name == "native_seconds" {
			for _, m := range f.metrics {
				proto += m.hist.count
				schemas = append(schemas, m.hist.schema)
				if m.hist.schema == maxSchema {
					t.Errorf("native_seconds{%s} kept schema 8", m.labels[0])
				}
			}
		}
	}
	if want := ns.observations.Load(); text != float64(want) || proto != uint64(want) {
		t.Errorf("native_seconds counts %v observations in the text format, %d in protobuf, want %d", text, proto, want)
	}
	// Every bucket of native_seconds counts exactly the values that belong
	// to it at its final schema: none was lost or counted twice while its
	// resolution was halved.
	for k := range nativeSoakKeys {
		ls, nt := nativeOf(ns.all.With(strconv.Itoa(k))), &ns.tally[k]
		checkNativeBuckets(t, ls, at(nt.pos, ls.Schema), at(nt.neg, ls.Schema))
		var n uint64
		for _, m := range []map[int32]uint64{nt.pos, nt.neg} {
			for _, c := range m {
				n += c
			}
		}
		if ls.ZeroCount != nt.zero || ls.Count != n+nt.zero+nt.nan {
			t.Errorf("native_seconds{k=%q}: zero bucket %d, count %d, want %d and %d (%d NaN)", strconv.Itoa(k), ls.ZeroCount, ls.Count, nt.zero, n+nt.zero+nt.nan, nt.nan)
		}
	}
	// Every observation of direct counted itself started and done, and
	// what direct counts since its last reset are the observations that
	// started after it: none was lost or counted twice while resets raced
	// with them.
	s := seriesOf(ns.direct)
	started, observations := startedCount(s), uint64(ns.directObservations.Load())
	count := ns.direct.Count()
	if ls := nativeOf(ns.direct); ls.Count != count || started != observations || count > started-ns.directBefore || count < started-ns.directAfter {
		t.Errorf("native_direct_seconds: native count %d, classic %d, %d observations started, want %d, %d to %d of them since the last of %d resets",
			ls.Count, count, started, observations, started-ns.directAfter, started-ns.directBefore, ns.directResets.Load())
	}
	checkNativeDone(t, s)
	// With the writers stopped, each series of reset counts as many
	// observations in its native buckets as in its classic ones.
	f := ns.reset.v.fam
	var list []*series
	f.mu.Lock()
	f.index.each(func(s *series) { list = append(list, s) })
	f.mu.Unlock()
	for _, s := range list {
		// The read may reset the series after it, so the classic count is
		// read before.
		count := s.histogram().Count()
		if ls := nativeOf(s.histogram()); ls.Count != count {
			t.Errorf("native_reset_seconds{%s}: native buckets count %d, classic ones %d", s.labels, ls.Count, count)
		}
		checkNativeDone(t, s)
	}
	t.Logf("native: %d observations, schemas %v, %d native_churn_seconds and native_reset_seconds series checked, %d resets seen (%d by scrapes), %d direct resets", ns.observations.Load(), schemas, ns.checked.Load(), ns.resets.Load(), ns.scrapeResets.Load(), ns.directResets.Load())
}

// sweepOften makes the sweeps of the families of r, which has none yet,
// release their lock every 16 slots of their index, so updates,
// creations, deletions and comebacks run between the chunks of a sweep,
// and indexes are resized in the middle of one, and makes lookups that
// create series sweep families of 16 series or more, so they sweep the
// families with an idle timeout while scrapes do too.
func sweepOften(r *Registry) {
	r.sweepChunk, r.sweepFloor = 16, 16
}

// utf8Soak updates a registry with UTF-8 names and scrapes it in every
// format, its names quoted or escaped with each scheme in turn.
type utf8Soak struct {
	r                 *Registry
	requests, churned *CounterVec
	writes, scrapes   atomic.Int64
}

func startUTF8Soak(t *testing.T, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *utf8Soak {
	r := NewRegistry(WithUTF8Names())
	sweepOften(r)
	clock := fakeClock(r)
	us := &utf8Soak{
		r:        r,
		requests: Must(r.Scope().Tagged(Labels{"service.name": "api"}).CounterVec("soak.requests_total", "Requests.", []string{"http.method", "k"}, WithMaxSeries(24))),
		churned:  Must(r.Scope().CounterVec("soak.churn_total", "", []string{"churn.key"}, WithMaxSeries(8), WithIdleTimeout(time.Second))),
	}
	latency := Must(r.Scope().HistogramVec("soak.latency_seconds", "Latency.", []string{"http.route"}, DefaultBuckets(), WithUnit("seconds")))
	plain := Must(r.Scope().Gauge("soak_plain", ""))
	// Label values with quotes and backslashes, which escaping label names
	// copies from the rendered label pairs.
	methods := []string{"GET", `odd"method\`, `\\"`}
	for range 2 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				k := strconv.Itoa(rng.IntN(16))
				us.requests.With(methods[rng.IntN(len(methods))], k).Inc()
				us.writes.Add(1)
				latency.With("/r/" + k).Observe(rng.ExpFloat64())
				plain.Add(1)
				ck := strconv.Itoa(rng.IntN(32))
				us.churned.With(ck).Inc()
				if rng.IntN(8) == 0 {
					us.churned.Delete(ck)
				}
			}
		})
	}
	// Each scheme in turn, in every format. Counters never go down from
	// one scrape in a scheme to the next.
	wg.Go(func() {
		var prev [numEscapings]map[string]float64
		var buf []byte
		for i := 0; !failed(); i++ {
			esc := escaping(i % int(numEscapings))
			clock.Add(int64(time.Second / 4))
			buf = r.appendTextEscaped(buf[:0], esc)
			samples := soakSamples(t, string(buf))
			for s, v := range samples {
				if p, ok := prev[esc][s]; ok && strings.Contains(s, "requests_total") && v < p {
					t.Errorf("%s went down from %v to %v (%v)", s, p, v, esc)
				}
			}
			prev[esc] = samples
			buf = r.appendOpenMetricsEscaped(buf[:0], true, esc)
			if err := checkOpenMetrics(string(buf)); err != nil {
				t.Errorf("OpenMetrics scrape, %v: %v", esc, err)
			}
			buf = r.appendProtoEscaped(buf[:0], esc)
			buf = r.appendOpenMetrics2(buf[:0], esc)
			if err := checkOpenMetrics2(string(buf)); err != nil {
				t.Errorf("OpenMetrics 2.0 scrape, %v: %v", esc, err)
			}
			us.scrapes.Add(1)
		}
	})
	// The index and detached series of the family whose series expire and
	// are deleted.
	wg.Go(func() {
		for !failed() {
			soakCheckFamily(t, us.churned.v.fam)
			time.Sleep(10 * time.Millisecond)
		}
	})
	return us
}

// check checks that the counts of soak.requests_total add up to its
// writes in every scheme, and that protobuf has its names.
func (us *utf8Soak) check(t *testing.T) {
	for esc := range numEscapings {
		prefix := escapeName("soak.requests_total", esc, false) + "{"
		if esc == escapeNone {
			prefix = `{"soak.requests_total",`
		}
		var total float64
		for s, v := range soakSamples(t, string(us.r.appendTextEscaped(nil, esc))) {
			if strings.HasPrefix(s, prefix) {
				total += v
			}
		}
		if want := us.writes.Load(); total != float64(want) {
			t.Errorf("soak.requests_total adds up to %v (%v), want %d writes", total, esc, want)
		}
		want := escapeName("soak.requests_total", esc, false)
		if fams := decodeProto(t, us.r.appendProtoEscaped(nil, esc)); !slices.ContainsFunc(fams, func(f pbFamily) bool { return f.name == want }) {
			t.Errorf("protobuf, %v: no family %s", esc, want)
		}
	}
	soakCheckFamily(t, us.requests.v.fam)
	soakCheckFamily(t, us.churned.v.fam)
	t.Logf("UTF-8 names: %d writes, %d scrapes", us.writes.Load(), us.scrapes.Load())
}

// exemplarSoak records exemplars from many goroutines during TestSoak, in
// families whose series expire and are deleted, while a scraper reads
// them in OpenMetrics and protobuf and checks that each is one a writer
// wrote (see exemplarFrom), never a mix of two writes.
type exemplarSoak struct {
	writes, checked atomic.Int64
}

func startExemplarSoak(t *testing.T, r *Registry, clock *atomic.Int64, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *exemplarSoak {
	es := &exemplarSoak{}
	counters := Must(r.Scope().CounterVec("ex_total", "", []string{"k"}, WithExemplars(), WithMaxSeries(8), WithIdleTimeout(time.Second)))
	floats := Must(r.Scope().FloatCounter("ex_float_total", "", WithExemplars(), WithStripes(4)))
	hist := Must(r.Scope().HistogramVec("ex_seconds", "", []string{"k"}, DefaultBuckets(), WithExemplars(), WithStripes(4)))
	native := Must(r.Scope().Histogram("ex_native_seconds", "", nil, WithNativeBuckets(0, 0), WithExemplars()))
	for range 4 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				x := rng.Uint64()
				tc, n, v := exemplarFrom(x)
				k := strconv.Itoa(int(x % 12))
				counters.With(k).AddWithExemplar(n, tc)
				floats.AddWithExemplar(v, tc)
				hist.With(k[:1]).ObserveWithExemplar(v, tc)
				native.ObserveWithExemplar(v, tc)
				if x%64 == 0 {
					counters.Delete(k)
				}
				es.writes.Add(1)
			}
		})
	}
	check := func(x *link.Exemplar, k kind, now int64) {
		if err := checkExemplar(x, k, time.Duration(now)); err != nil {
			t.Error(err)
		}
		es.checked.Add(1)
	}
	wg.Go(func() {
		var buf []byte
		for !failed() {
			buf = r.appendOpenMetrics(buf[:0], false)
			now := clock.Load()
			for line := range strings.Lines(string(buf)) {
				xs, err := lineExemplars(line, r)
				for i := range xs {
					switch {
					case len(xs) > 1:
						t.Errorf("%d exemplars on %q", len(xs), line)
					case strings.HasPrefix(line, "ex_total{"):
						check(&xs[i], kindCounter, now)
					case strings.HasPrefix(line, "ex_float_total "):
						check(&xs[i], kindFloatCounter, now)
					case strings.HasPrefix(line, "ex_seconds_bucket{"), strings.HasPrefix(line, "ex_native_seconds_bucket{"), strings.HasPrefix(line, "ex_om2_seconds_bucket{"):
						check(&xs[i], kindHistogram, now)
					default:
						t.Errorf("exemplar on %q", line)
					}
				}
				if err != nil {
					t.Error(err)
				}
			}
			buf = r.appendProto(buf[:0])
			now = clock.Load()
			fams, err := decodeProtoErr(buf)
			if err != nil {
				t.Error(err)
				return
			}
			for _, f := range fams {
				k := kindHistogram
				switch f.name {
				case "ex_total":
					k = kindCounter
				case "ex_float_total":
					k = kindFloatCounter
				}
				for _, m := range f.metrics {
					for _, s := range append(append([]string{m.exemplar}, m.hist.bucketExemplars...), m.hist.exemplars...) {
						if s == "" {
							continue
						}
						if !strings.HasPrefix(f.name, "ex_") {
							t.Errorf("exemplar in %s", f.name)
						}
						x, err := parseProtoExemplar(s, r)
						if err != nil {
							t.Error(err)
							continue
						}
						check(&x, k, now)
					}
				}
			}
		}
	})
	// Other formats read the exemplars through link.Collect.
	wg.Go(func() {
		var lf link.Family
		var ls link.Series
		v := &collectExemplars{fn: func(k kind, x *link.Exemplar) { check(x, k, clock.Load()) }}
		for !failed() {
			link.Collect(context.Background(), r, v, &lf, &ls)
		}
	})
	return es
}

func (es *exemplarSoak) check(t *testing.T) {
	t.Logf("exemplars: %d writes, %d exemplars checked", es.writes.Load(), es.checked.Load())
}

// discardSoak updates and registers metrics of a scope from NewDiscard
// during TestSoak, next to the registry's, and checks that no update is
// lost and that none of them reaches the registry.
type discardSoak struct {
	vec                  *CounterVec
	counter              *Counter
	hist                 *HistogramVec
	writes, observations atomic.Int64
}

func startDiscardSoak(t *testing.T, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *discardSoak {
	d := NewDiscard()
	ds := &discardSoak{
		vec:     Must(d.CounterVec("soak_discard_total", "", []string{"k"})),
		counter: Must(d.Counter("soak_discard_one_total", "")),
		hist:    Must(d.Tagged(Labels{"g": "", "k": ""}).HistogramVec("soak_discard_seconds", "", []string{"m"}, nil, WithNativeBuckets(0, 4))),
	}
	fn := func() float64 { t.Error("NewDiscard's scope called a func"); return 0 }
	for i := range 2 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				x := rng.Uint64()
				k := strconv.FormatUint(x%100000, 10)
				ds.vec.With(k).Inc()
				ds.counter.Inc()
				ds.writes.Add(1)
				if x%64 != 0 {
					continue
				}
				// Registering again from many goroutines gives the same
				// metrics, and a conflicting registration fails.
				if v, err := d.CounterVec("soak_discard_total", "", []string{"k"}); err != nil || v.v.fam != ds.vec.v.fam {
					t.Errorf("registering soak_discard_total again: %v", err)
					return
				}
				if c, err := d.Counter("soak_discard_one_total", ""); err != nil || c != ds.counter {
					t.Errorf("registering soak_discard_one_total again returned %p, %v, not %p", c, err, ds.counter)
					return
				}
				if _, err := d.Gauge("soak_discard_one_total", ""); err == nil {
					t.Error("NewDiscard's scope registered a gauge with a counter's name")
					return
				}
				// Each goroutine has its own labels, so only it registers
				// and unregisters funcs for them.
				s := d.Tagged(Labels{"k": k, "g": strconv.Itoa(i)})
				h, err := s.HistogramVec("soak_discard_seconds", "", []string{"m"}, nil, WithNativeBuckets(0, 4))
				if err != nil {
					t.Error(err)
					return
				}
				h.With(k).Observe(float64(x%4096) / 1024)
				ds.observations.Add(1)
				unregister, err := s.GaugeFunc("soak_discard_up", "", fn)
				if err != nil {
					t.Error(err)
					return
				}
				if _, err := s.GaugeFunc("soak_discard_up", "", fn); err == nil {
					t.Error("NewDiscard's scope registered a second func")
					return
				}
				unregister()
			}
		})
	}
	return ds
}

func (ds *discardSoak) check(t *testing.T, samples map[string]float64) {
	// The Vecs of a family share one series, which every view counts in.
	if got, want := ds.vec.With("x").Value(), uint64(ds.writes.Load()); got != want || ds.counter.Value() != want {
		t.Errorf("soak_discard_total = %d and soak_discard_one_total = %d, want %d writes", got, ds.counter.Value(), want)
	}
	if got, want := ds.hist.With("x").Count(), uint64(ds.observations.Load()); got != want {
		t.Errorf("soak_discard_seconds counts %d observations, want %d", got, want)
	}
	for s := range samples {
		if strings.HasPrefix(s, "soak_discard") {
			t.Errorf("NewDiscard's %s in the registry", s)
		}
	}
	t.Logf("NewDiscard: %d writes", ds.writes.Load())
}

// openMetrics2Soak observes histograms with classic and native buckets
// during TestSoak, NaN and exemplars too, while a scraper reads the
// registry in OpenMetrics 2.0 and checks every scrape (see
// checkOpenMetrics2): each histogram's +Inf bucket is its count, its
// classic buckets never exceed it and its native ones add up to it, though
// observations go on, its count never goes down, and every exemplar is one
// a writer wrote (see exemplarFrom).
type openMetrics2Soak struct {
	observations, scrapes, checked atomic.Int64
}

func startOpenMetrics2Soak(t *testing.T, r *Registry, clock *atomic.Int64, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *openMetrics2Soak {
	ms := &openMetrics2Soak{}
	hist := Must(r.Scope().HistogramVec("ex_om2_seconds", "", []string{"k"}, DefaultBuckets(), WithNativeBuckets(schemaFactor(8), 16), WithExemplars()))
	// A registry of its own holds few histograms, which a scraper reads
	// many times more often than the registry's, and some of whose
	// observations are NaN, which their native buckets don't count: an
	// unstriped one with bounds around zero, a striped one, one with
	// native buckets only, and one that a goroutine resets all the time,
	// so it's often empty, but for NaN, whose sum must be NaN as soon as a
	// scrape counts it.
	small := NewRegistry()
	hs := []*Histogram{
		Must(small.Scope().Histogram("both_seconds", "", []float64{-1, 0, 1, 10}, WithNativeBuckets(schemaFactor(8), 8))),
		Must(small.Scope().Histogram("unstriped_seconds", "", []float64{-1, 0, 1, 10}, WithNativeBuckets(0, 4), WithStripes(1))),
		Must(small.Scope().Histogram("native_seconds", "", nil, WithNativeBuckets(0, 8))),
		Must(small.Scope().Histogram("reset_seconds", "", []float64{0, 1}, WithNativeBuckets(schemaFactor(8), 6), WithNativeReset(time.Hour), WithStripes(1))),
	}
	wg.Go(func() {
		s := seriesOf(hs[3])
		n := s.nat()
		for !failed() {
			n.mu.Lock()
			s.reset(small.now())
			n.mu.Unlock()
			runtime.Gosched()
		}
	})
	// Observers of the unstriped series that resets contend for its sum.
	for range 4 {
		rng := newRand()
		wg.Go(func() {
			for i := 0; !failed(); i++ {
				v := math.Exp(rng.NormFloat64() * 10)
				switch i % 10 {
				case 0:
					v = -v
				case 1:
					v = math.NaN()
				}
				hs[3].Observe(v)
			}
		})
	}
	for range 4 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				x := rng.Uint64()
				for _, h := range hs {
					switch v := math.Exp(rng.NormFloat64() * 4); rng.IntN(8) {
					case 0:
						h.Observe(math.NaN())
					case 1, 2:
						h.Observe(-v)
					default:
						h.Observe(v)
					}
				}
				h := hist.With(strconv.Itoa(int(x % 4)))
				switch x >> 62 {
				case 0:
					h.Observe(math.NaN())
				case 1:
					h.Observe(-math.Exp(rng.NormFloat64() * 8))
				default:
					tc, _, v := exemplarFrom(x)
					h.ObserveWithExemplar(v, tc)
				}
				ms.observations.Add(1)
			}
		})
	}
	wg.Go(func() {
		var buf []byte
		for !failed() {
			buf = small.appendOpenMetrics2(buf[:0], escapeNone)
			if err := checkOpenMetrics2(string(buf)); err != nil {
				t.Errorf("OpenMetrics 2.0 scrape: %v", err)
			}
			buf = small.appendOpenMetrics(buf[:0], true)
			if err := checkOpenMetrics(string(buf)); err != nil {
				t.Errorf("OpenMetrics scrape: %v", err)
			}
			buf = small.appendProto(buf[:0])
			if _, err := decodeProtoErr(buf); err != nil {
				t.Error(err)
			}
			ms.scrapes.Add(1)
		}
	})
	wg.Go(func() {
		prev := make(map[string]uint64)
		var buf []byte
		for !failed() {
			buf = r.appendOpenMetrics2(buf[:0], escapeNone)
			now := clock.Load()
			out := string(buf)
			if err := checkOpenMetrics2(out); err != nil {
				t.Errorf("OpenMetrics 2.0 scrape: %v", err)
				continue
			}
			ms.scrapes.Add(1)
			for line := range strings.Lines(out) {
				k := kindHistogram
				switch {
				case strings.HasPrefix(line, "ex_total"):
					k = kindCounter
				case strings.HasPrefix(line, "ex_om2_seconds{"):
					series, rest, _ := strings.Cut(line, " {count:")
					n, _, ok := strings.Cut(rest, ",")
					count, err := strconv.ParseUint(n, 10, 64)
					if !ok || err != nil || count < prev[series] {
						t.Errorf("%s counted %d, then %s (%v)", series, prev[series], rest, err)
					}
					prev[series] = count
				case strings.HasPrefix(line, "ex_"):
				default:
					continue
				}
				xs, err := lineExemplars(line, r)
				if err != nil {
					t.Error(err)
				}
				for i := range xs {
					if err := checkExemplar(&xs[i], k, time.Duration(now)); err != nil {
						t.Error(err)
					}
					ms.checked.Add(1)
				}
			}
		}
	})
	return ms
}

// check checks that a final scrape in OpenMetrics 2.0 counts every
// observation of ex_om2_seconds.
func (ms *openMetrics2Soak) check(t *testing.T, r *Registry) {
	out := string(r.appendOpenMetrics2(nil, escapeNone))
	if err := checkOpenMetrics2(out); err != nil {
		t.Errorf("OpenMetrics 2.0 scrape: %v", err)
	}
	var total uint64
	for line := range strings.Lines(out) {
		if _, rest, ok := strings.Cut(line, "ex_om2_seconds{"); ok {
			_, rest, _ = strings.Cut(rest, " {count:")
			count, _, ok := strings.Cut(rest, ",")
			n, err := strconv.ParseUint(count, 10, 64)
			if !ok || err != nil {
				t.Errorf("ex_om2_seconds line without a count (%v): %q", err, line)
				continue
			}
			total += n
		}
	}
	if want := uint64(ms.observations.Load()); total != want {
		t.Errorf("ex_om2_seconds counts %d observations in OpenMetrics 2.0, want %d", total, want)
	}
	t.Logf("OpenMetrics 2.0: %d observations, %d scrapes, %d exemplars checked", ms.observations.Load(), ms.scrapes.Load(), ms.checked.Load())
}

// vecFuncKeys is the number of keys whose series soak_vecfunc may have.
const vecFuncKeys = 32

// vecFuncSoak runs a GaugeVecFunc during TestSoak whose series are those
// of a set of keys that writers change, while another goroutine registers
// and unregisters a func of the same family through a tagged scope, and a
// scraper checks that each scrape has exactly the series the func set in
// it, with their values (see checkScrape).
type vecFuncSoak struct {
	mu   sync.Mutex
	live [vecFuncKeys]bool
	// sets holds the keys the func set in its last calls, by generation,
	// which it also sets as the value of the series k="gen".
	sets [64]vecFuncSet
	gen  int

	checked, registrations atomic.Int64
}

type vecFuncSet struct {
	gen  int
	keys [vecFuncKeys]bool
}

func startVecFuncSoak(t *testing.T, r *Registry, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *vecFuncSoak {
	vs := &vecFuncSoak{}
	keys := make([]string, vecFuncKeys)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	_, err := r.Scope().Tagged(Labels{"t": "a"}).GaugeVecFunc("soak_vecfunc", "", []string{"k"}, func(v *Values) {
		vs.mu.Lock()
		defer vs.mu.Unlock()
		vs.gen++
		set := &vs.sets[vs.gen%len(vs.sets)]
		set.gen, set.keys = vs.gen, vs.live
		for i, live := range vs.live {
			if live && !v.Set(float64(i), keys[i]) {
				t.Errorf(`soak_vecfunc{t="a",k=%q}: Set failed`, keys[i])
			}
		}
		v.Set(float64(vs.gen), "gen")
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		rng := newRand()
		wg.Go(func() {
			for !failed() {
				i := rng.IntN(vecFuncKeys)
				vs.mu.Lock()
				vs.live[i] = !vs.live[i]
				vs.mu.Unlock()
				runtime.Gosched()
			}
		})
	}
	// The func of t="b" comes and goes, and its series with it.
	tagged := r.Scope().Tagged(Labels{"t": "b"})
	fn := func(v *Values) { v.Set(1, "x") }
	wg.Go(func() {
		for !failed() {
			unregister, err := tagged.GaugeVecFunc("soak_vecfunc", "", []string{"k"}, fn)
			if err != nil {
				t.Errorf(`soak_vecfunc of t="b": %v`, err)
				return
			}
			if _, err := tagged.GaugeVecFunc("soak_vecfunc", "", []string{"k"}, fn); err == nil {
				t.Error(`soak_vecfunc of t="b" registered twice`)
				return
			}
			unregister()
			vs.registrations.Add(1)
			runtime.Gosched()
		}
	})
	wg.Go(func() {
		var buf []byte
		for !failed() {
			buf = r.AppendText(buf[:0])
			if vs.checkScrape(t, string(buf), false) {
				vs.checked.Add(1)
			}
		}
	})
	return vs
}

// checkScrape checks the series of soak_vecfunc in a scrape against the
// keys the func set in it, if its generation is still in sets, and
// reports whether it was. A final scrape must have the func's last call.
func (vs *vecFuncSoak) checkScrape(t *testing.T, out string, final bool) bool {
	var keys [vecFuncKeys]bool
	gen := 0
	for line := range strings.Lines(out) {
		rest, ok := strings.CutPrefix(line, "soak_vecfunc{")
		if !ok {
			continue
		}
		labels, value, _ := strings.Cut(strings.TrimSuffix(rest, "\n"), "} ")
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			t.Errorf("soak_vecfunc{%s} %s: %v", labels, value, err)
			return false
		}
		switch labels {
		case `t="b",k="x"`:
			// Its func is unregistered at the end.
			if v != 1 || final {
				t.Errorf("soak_vecfunc{%s} = %v, want 1, and none in the final scrape", labels, v)
			}
			continue
		case `t="a",k="gen"`:
			gen = int(v)
			continue
		}
		k, ok := strings.CutPrefix(labels, `t="a",k="`)
		i, err := strconv.Atoi(strings.TrimSuffix(k, `"`))
		if !ok || err != nil || i < 0 || i >= vecFuncKeys || float64(i) != v || keys[i] {
			t.Errorf("unexpected soak_vecfunc{%s} %s", labels, value)
			return false
		}
		keys[i] = true
	}
	if gen <= 0 {
		t.Errorf("a scrape without soak_vecfunc's generation")
		return false
	}
	vs.mu.Lock()
	set, last := vs.sets[gen%len(vs.sets)], vs.gen
	vs.mu.Unlock()
	if final && gen != last {
		t.Errorf("the final scrape has soak_vecfunc's generation %d, want %d", gen, last)
	}
	if set.gen != gen {
		return false
	}
	if keys != set.keys {
		t.Errorf("soak_vecfunc's generation %d has the keys %v, want %v", gen, keys, set.keys)
	}
	return true
}

// check checks a final scrape and the family of soak_vecfunc.
func (vs *vecFuncSoak) check(t *testing.T, r *Registry) {
	if !vs.checkScrape(t, scrape(r), true) {
		t.Error("the final scrape of soak_vecfunc wasn't checked")
	}
	r.mu.Lock()
	f := r.families["soak_vecfunc"]
	r.mu.Unlock()
	soakCheckFamily(t, f)
	t.Logf("GaugeVecFunc: %d scrapes checked, %d funcs registered again", vs.checked.Load(), vs.registrations.Load())
}

// unscrapedSoak churns a family with an idle timeout in a registry of its
// own, which is never scraped, so only the lookups that create its series
// sweep it (see trySweep), while holders keep handles through the sweeps,
// a deleter deletes series, and a checker checks the family and lists it
// as a scrape does (see checkList).
type unscrapedSoak struct {
	fam                      *family
	created, comebacks, full atomic.Int64
}

func startUnscrapedSoak(t *testing.T, wg *sync.WaitGroup, newRand func() *rand.Rand, failed func() bool) *unscrapedSoak {
	r := NewRegistry(WithDefaultMaxSeries(0))
	sweepOften(r)
	clock := fakeClock(r)
	v := Must(r.Scope().CounterVec("soak_unscraped_total", "", []string{"k"}, WithIdleTimeout(time.Second)))
	us := &unscrapedSoak{fam: v.v.fam}
	var next atomic.Int64
	// Churners create series of new label values and keep no handle. They
	// pause every 32 series, so sweeps, in chunks of 16 slots, keep up.
	for range 4 {
		wg.Go(func() {
			for !failed() {
				n := next.Add(1)
				v.With(strconv.FormatInt(n, 10)).Inc()
				us.created.Add(1)
				if n%32 == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	// The clock moves by the idle timeout every millisecond.
	wg.Go(func() {
		for !failed() {
			clock.Add(int64(time.Second))
			time.Sleep(time.Millisecond)
		}
	})
	// Holders update their series, and now and then leave it alone until a
	// sweep detaches it (for up to a second, which a loaded machine's
	// sweeps may need); an update brings it back, with its value.
	for i := range 2 {
		rng := newRand()
		wg.Go(func() {
			k := "held" + strconv.Itoa(i)
			h := v.With(k)
			for n := uint64(1); !failed(); n++ {
				if seriesOf(h).is(flagDetached) {
					us.comebacks.Add(1)
				}
				h.Inc()
				if got := h.Value(); got != n {
					t.Errorf("soak_unscraped_total{k=%q} = %d, want %d", k, got, n)
					return
				}
				if got := v.With(k); got != h {
					t.Errorf("soak_unscraped_total{k=%q}: With returned %p while %p is held", k, got, h)
					return
				}
				if rng.IntN(4) != 0 {
					time.Sleep(time.Duration(rng.IntN(4000)) * time.Microsecond)
					continue
				}
				for range 1000 {
					if seriesOf(h).is(flagDetached) || failed() {
						break
					}
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	deleteRng := newRand()
	wg.Go(func() {
		for !failed() {
			v.Delete(strconv.FormatInt(next.Load()-deleteRng.Int64N(64), 10))
			time.Sleep(time.Duration(deleteRng.IntN(200)) * time.Microsecond)
		}
	})
	checkRng := newRand()
	wg.Go(func() {
		for !failed() {
			soakCheckFamily(t, us.fam)
			if checkList(t, us.fam) {
				us.full.Add(1)
			}
			time.Sleep(time.Duration(checkRng.IntN(40)) * time.Millisecond)
		}
	})
	return us
}

// check checks the family once the goroutines stopped. How many series
// stay depends on how fast sweeps run, in chunks of 16 slots, next to the
// churners; TestIdleTimeoutWithoutScrapes checks the bound.
func (us *unscrapedSoak) check(t *testing.T) {
	soakCheckFamily(t, us.fam)
	checkList(t, us.fam)
	created, live := us.created.Load(), us.fam.live.Load()
	t.Logf("unscraped: %d series created, %d live, %d expired, %d held series brought back, %d lists checked against the index", created, live, us.fam.expired.Load(), us.comebacks.Load(), us.full.Load())
}
