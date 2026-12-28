// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func TestIntGauge(t *testing.T) {
	r := NewRegistry()
	g := Must(r.Scope().IntGauge("queue_depth", "Items waiting."))
	g.Set(10)
	g.Add(5)
	g.Sub(2)
	g.Inc()
	g.Dec()
	g.Dec()
	if got := g.Value(); got != 12 {
		t.Errorf("int gauge = %d, want 12", got)
	}
	n := Must(r.Scope().Tagged(Labels{"pool": "db"}).IntGauge("negative", ""))
	n.Add(-3)
	big := Must(r.Scope().IntGauge("big", ""))
	big.Set(math.MinInt64)
	v := Must(r.Scope().Sub("app").IntGaugeVec("in_flight", "", []string{"route"}))
	v.With("/a").Inc()
	v.With("/b").Add(2)
	v.With("/b").Dec()

	want := `# TYPE app_in_flight gauge
app_in_flight{route="/a"} 1
app_in_flight{route="/b"} 1
# TYPE big gauge
big -9223372036854775808
# TYPE negative gauge
negative{pool="db"} -3
# HELP queue_depth Items waiting.
# TYPE queue_depth gauge
queue_depth 12
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	// Integers past 2^53 aren't written in float notation.
	g.Set(1<<62 + 1)
	if got, want := scrape(r), "\nqueue_depth 4611686018427387905\n"; !strings.Contains(got, want) {
		t.Errorf("output lacks %q:\n%s", want, got)
	}
	g.Set(math.MaxInt64)
	g.Inc()
	if g.Value() != math.MinInt64 {
		t.Errorf("MaxInt64 + 1 = %d, want MinInt64", g.Value())
	}
}

func TestIntGaugeCollect(t *testing.T) {
	r := NewRegistry()
	g := Must(r.Scope().IntGauge("g", ""))
	g.Set(-42)
	Must(r.Scope().IntGaugeVec("v", "", []string{"k"})).With("a").Set(12345)
	checkCollect(t, r)

	// link.Collect reads int gauges as int gauges, exact beyond 2^53.
	for _, want := range []int64{1<<53 + 1, math.MaxInt64, math.MinInt64} {
		g.Set(want)
		var c intVisitor
		link.Collect(context.Background(), r, &c, new(link.Family), new(link.Series))
		if len(c.kinds) == 0 || c.kinds[0] != link.IntGauge || c.values[0] != want {
			t.Errorf("link.Collect read kinds %v, values %v, want %d", c.kinds, c.values, want)
		}
	}
}

// intVisitor records the kind and int value of every series.
type intVisitor struct {
	kind   link.Kind
	kinds  []link.Kind
	values []int64
}

func (v *intVisitor) Family(f *link.Family) { v.kind = f.Kind }

func (v *intVisitor) Series(s *link.Series) {
	v.kinds = append(v.kinds, v.kind)
	v.values = append(v.values, s.Int)
}

// TestIntGaugeIdle checks that every update of an int gauge touches its
// series, which keeps it from idle expiry.
func TestIntGaugeIdle(t *testing.T) {
	r := NewRegistry()
	v := Must(r.Scope().IntGaugeVec("g", "", []string{"k"}, WithIdleTimeout(time.Minute)))
	for _, tc := range []struct {
		name   string
		update func(*IntGauge)
	}{
		{"Set", func(g *IntGauge) { g.Set(1) }},
		{"Add", func(g *IntGauge) { g.Add(1) }},
		{"Sub", func(g *IntGauge) { g.Sub(1) }},
		{"Inc", func(g *IntGauge) { g.Inc() }},
		{"Dec", func(g *IntGauge) { g.Dec() }},
	} {
		g := v.With(tc.name)
		g.s.touched.Store(0)
		tc.update(g)
		if g.s.touched.Load() == 0 {
			t.Errorf("%s didn't touch the series", tc.name)
		}
	}
}

func BenchmarkIntGauge(b *testing.B) {
	g := Must(NewRegistry().Scope().IntGauge("g", ""))
	b.Run("Set", func(b *testing.B) {
		for b.Loop() {
			g.Set(1)
		}
	})
	b.Run("Add", func(b *testing.B) {
		for b.Loop() {
			g.Add(1)
		}
	})
	b.Run("AddParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				g.Add(1)
			}
		})
	})
}
