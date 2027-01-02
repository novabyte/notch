// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// statsCollector returns the build of a collector that shows link.ReadStats
// as collectors.RegisterSelf does, under the names self_*.
func statsCollector(r *Registry) func(link.Registrar) (func(), error) {
	return func(register link.Registrar) (func(), error) {
		hs, err := register([]link.Metric{
			{Kind: link.Gauge, Name: "self_series", LabelNames: []string{"family"}},
			{Kind: link.Counter, Name: "self_overflows_total", LabelNames: []string{"family"}},
			{Kind: link.Counter, Name: "self_expired_total", LabelNames: []string{"family"}},
			{Kind: link.Counter, Name: "self_scrapes_total"},
			{Kind: link.FloatCounter, Name: "self_scrape_seconds_total"},
		})
		if err != nil {
			return nil, err
		}
		series, overflows, expired := hs[0].(*GaugeVec), hs[1].(*CounterVec), hs[2].(*CounterVec)
		scrapes, seconds := hs[3].(*Counter), hs[4].(*FloatCounter)
		var st link.Stats
		return func() {
			link.ReadStats(r, &st)
			link.SetCounter(scrapes, st.Scrapes)
			link.SetFloatCounter(seconds, st.ScrapeTime.Seconds())
			for _, f := range st.Families {
				series.With(f.Name).Set(float64(f.Series))
				if f.Capped {
					link.SetCounter(overflows.With(f.Name), f.Overflows)
				}
				if f.Idle {
					link.SetCounter(expired.With(f.Name), f.Expired)
				}
			}
		}, nil
	}
}

func TestReadStats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry()
		capped := Must(r.Scope().CounterVec("capped_total", "", []string{"k"}, WithMaxSeries(2)))
		idle := Must(r.Scope().Tagged(Labels{"t": "1"}).GaugeVec("idle", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		plain := Must(r.Scope().HistogramVec("plain", "", []string{"k"}, []float64{}, WithMaxSeries(0)))
		Must(r.Scope().GaugeVecFunc("callback", "", []string{"k"}, func(context.Context, *Values) {}))
		// Families without variable labels are left out, even with constant
		// labels.
		Must(r.Scope().Tagged(Labels{"t": "1"}).Counter("fixed_total", ""))
		if _, err := r.Scope().GaugeFunc("func", "", func(context.Context) float64 { return 1 }); err != nil {
			t.Fatal(err)
		}
		if _, err := link.AddCollector(r.Scope(), "k", nil, gaugeCollector("collected", func() float64 { return 1 })); err != nil {
			t.Fatal(err)
		}

		var st link.Stats
		read := func() map[string]link.FamilyStats {
			t.Helper()
			link.ReadStats(r, &st)
			m := make(map[string]link.FamilyStats)
			for _, f := range st.Families {
				m[f.Name] = f
			}
			if !slices.IsSortedFunc(st.Families, func(a, b link.FamilyStats) int { return strings.Compare(a.Name, b.Name) }) {
				t.Errorf("families not sorted: %+v", st.Families)
			}
			return m
		}
		want := map[string]link.FamilyStats{
			"callback":     {Name: "callback"},
			"capped_total": {Name: "capped_total", Capped: true},
			"idle":         {Name: "idle", Capped: true, Idle: true},
			"plain":        {Name: "plain"},
		}
		if got := read(); !maps.Equal(got, want) {
			t.Fatalf("empty families: got %+v, want %+v", got, want)
		}
		if st.Scrapes != 0 || st.ScrapeTime != 0 {
			t.Errorf("before any scrape: %d scrapes, %v", st.Scrapes, st.ScrapeTime)
		}

		// Lookups of existing series and of the overflow values aren't
		// overflow lookups; With and Get of other values past the cap are.
		capped.With("a").Inc()
		capped.With("b").Inc()
		capped.With("c").Inc()
		capped.With("a").Inc()
		capped.With(overflowValue).Inc()
		if _, err := capped.TryWith("d"); err != nil {
			t.Fatal(err)
		}
		idle.With("a").Set(0)
		idle.With("b").Set(0)
		plain.With("a").Observe(1)
		want["capped_total"] = link.FamilyStats{Name: "capped_total", Series: 2, Capped: true, Overflows: 2}
		want["idle"] = link.FamilyStats{Name: "idle", Series: 2, Capped: true, Idle: true}
		want["plain"] = link.FamilyStats{Name: "plain", Series: 1}
		if got := read(); !maps.Equal(got, want) {
			t.Fatalf("after updates: got %+v, want %+v", got, want)
		}

		// Scrapes are counted once ReadStats was called. A hook advances the
		// clock, so each scrape takes 5ms.
		r.Scope().OnCollect(func(context.Context) { time.Sleep(5 * time.Millisecond) })
		scrape(r)
		time.Sleep(time.Minute)
		idle.With("b").Set(0)
		scrape(r)
		// a expired, then came back.
		idle.With("a").Set(2)
		time.Sleep(time.Minute)
		idle.With("b").Set(3)
		scrape(r)
		// Deleted series lower the count and aren't expired.
		idle.Delete("b")
		plain.Delete("a")
		want["idle"] = link.FamilyStats{Name: "idle", Series: 1, Capped: true, Idle: true, Expired: 1}
		want["plain"] = link.FamilyStats{Name: "plain"}
		if got := read(); !maps.Equal(got, want) {
			t.Errorf("after scrapes: got %+v, want %+v", got, want)
		}
		if st.Scrapes != 3 || st.ScrapeTime != 15*time.Millisecond {
			t.Errorf("%d scrapes in %v, want 3 in 15ms", st.Scrapes, st.ScrapeTime)
		}
		link.Collect(context.Background(), r, nopVisitor{}, new(link.Family), new(link.Series))
		if link.ReadStats(r, &st); st.Scrapes != 4 || st.ScrapeTime != 20*time.Millisecond {
			t.Errorf("after link.Collect: %d scrapes in %v, want 4 in 20ms", st.Scrapes, st.ScrapeTime)
		}
	})
}

func TestStatsCollector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRegistry(WithDefaultMaxSeries(1))
		v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithIdleTimeout(time.Minute)))
		v.With("a").Inc()
		v.With("b").Inc()
		if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
			t.Fatal(err)
		}
		if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
			t.Fatalf("second registration: %v", err)
		}
		r.Scope().OnCollect(func(context.Context) { time.Sleep(250 * time.Millisecond) })
		// The registration's update created the self metrics' series, but read
		// the counts before.
		want := `c_total{k="__overflow__"} 1
c_total{k="a"} 1
self_expired_total{family="c_total"} 0
self_overflows_total{family="c_total"} 1
self_scrape_seconds_total 0
self_scrapes_total 0
self_series{family="c_total"} 1
self_series{family="self_expired_total"} 1
self_series{family="self_overflows_total"} 1
self_series{family="self_series"} 4
`
		if got := samplesOnly(scrape(r)); got != want {
			t.Errorf("first scrape: got:\n%s\nwant:\n%s", got, want)
		}
		// Both series of c_total expire, the overflow series too.
		time.Sleep(time.Minute)
		scrape(r)
		want = `self_expired_total{family="c_total"} 2
self_overflows_total{family="c_total"} 1
self_scrape_seconds_total 0.5
self_scrapes_total 2
self_series{family="c_total"} 0
self_series{family="self_expired_total"} 1
self_series{family="self_overflows_total"} 1
self_series{family="self_series"} 4
`
		if got := samplesOnly(scrape(r)); got != want {
			t.Errorf("third scrape: got:\n%s\nwant:\n%s", got, want)
		}
	})
}
