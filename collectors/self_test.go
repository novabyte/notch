// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// selfSamples returns the samples of the self metrics in a scrape, but
// the scrape duration, whose value varies.
func selfSamples(out string) string {
	var b strings.Builder
	for line := range strings.Lines(out) {
		if strings.HasPrefix(line, "notch_") && !strings.HasPrefix(line, "notch_scrape_duration_seconds_total ") {
			b.WriteString(line)
		}
	}
	return b.String()
}

func TestSelfCollector(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		r.Scope().OnCollect(func(context.Context) { time.Sleep(time.Millisecond) })
		capped := notch.Must(r.Scope().CounterVec("capped_total", "", []string{"k"}, notch.WithMaxSeries(1)))
		idle := notch.Must(r.Scope().GaugeVec("idle", "", []string{"k"}, notch.WithIdleTimeout(time.Nanosecond), notch.WithMaxSeries(0)))
		plain := notch.Must(r.Scope().Tagged(notch.Labels{"t": "1"}).CounterVec("plain_total", "", []string{"k"}))
		notch.Must(r.Scope().Tagged(notch.Labels{"t": "1"}).Counter("fixed_total", ""))
		if _, err := r.Scope().GaugeFunc("func", "", func(context.Context) float64 { return 1 }); err != nil {
			t.Fatal(err)
		}
		if err := RegisterBuildInfo(r.Scope()); err != nil {
			t.Fatal(err)
		}
		capped.With("a").Inc()
		capped.With("b").Inc()
		capped.With("c").Inc()
		plain.With("a").Inc()
		plain.With("b").Inc()
		idle.With("a").Set(0)
		if err := RegisterSelf(r.Scope()); err != nil {
			t.Fatal(err)
		}

		out := scrape(r)
		want := `notch_callback_panics_total 0
notch_invalid_samples_total 0
notch_overflow_lookups_total{family="capped_total"} 2
notch_overflow_lookups_total{family="plain_total"} 0
notch_scrapes_rejected_total 0
notch_scrapes_total 0
notch_series{family="capped_total"} 1
notch_series{family="idle"} 1
notch_series{family="notch_overflow_lookups_total"} 2
notch_series{family="notch_series"} 6
notch_series{family="notch_series_expired_total"} 1
notch_series{family="plain_total"} 2
notch_series_expired_total{family="idle"} 0
`
		if got := selfSamples(out); got != want {
			t.Errorf("first scrape: got:\n%s\nwant:\n%s", got, want)
		}
		if !strings.Contains(out, "# HELP notch_scrape_duration_seconds_total ") || !strings.Contains(out, "\nnotch_scrape_duration_seconds_total 0\n") {
			t.Errorf("no scrape duration of 0 in the first scrape:\n%s", out)
		}

		// The first scrape kept the idle series, the second removes it, and
		// the third shows it.
		time.Sleep(time.Millisecond)
		scrape(r)
		plain.Delete("b")
		out = scrape(r)
		want = `notch_callback_panics_total 0
notch_invalid_samples_total 0
notch_overflow_lookups_total{family="capped_total"} 2
notch_overflow_lookups_total{family="plain_total"} 0
notch_scrapes_rejected_total 0
notch_scrapes_total 2
notch_series{family="capped_total"} 1
notch_series{family="idle"} 0
notch_series{family="notch_overflow_lookups_total"} 2
notch_series{family="notch_series"} 6
notch_series{family="notch_series_expired_total"} 1
notch_series{family="plain_total"} 1
notch_series_expired_total{family="idle"} 1
`
		if got := selfSamples(out); got != want {
			t.Errorf("third scrape: got:\n%s\nwant:\n%s", got, want)
		}
		if v := scrapeSamples(t, r).value(t, "notch_scrape_duration_seconds_total"); !(v > 0) {
			t.Errorf("notch_scrape_duration_seconds_total = %v after 2 scrapes, want more than 0", v)
		}

		// In another scope, the self metrics count each other's families.
		if err := RegisterSelf(r.Scope().Sub("app")); err != nil {
			t.Fatal(err)
		}
		vals := scrapeSamples(t, r)
		for _, s := range []string{`notch_series{family="app_notch_series"}`, `app_notch_series{family="notch_series"}`} {
			if v := vals.value(t, s); v != 9 {
				t.Errorf("%s = %v, want 9", s, v)
			}
		}
	})
}

// TestSelfCollectorFamilyLabel checks that the self metrics, which have a
// family label, can't be registered in a scope with a family label.
func TestSelfCollectorFamilyLabel(t *testing.T) {
	r := notch.NewRegistry()
	if err := RegisterSelf(r.Scope().Tagged(notch.Labels{"family": "x"})); err == nil {
		t.Error("a scope with a family label: no error")
	}
	if out := scrape(r); len(out) != 0 {
		t.Errorf("a failed registration left metrics:\n%s", out)
	}
}

func TestSelfCollectorNoStart(t *testing.T) {
	r := notch.NewRegistry()
	capped := notch.Must(r.Scope().CounterVec("capped_total", "", []string{"k"}, notch.WithMaxSeries(1)))
	capped.With("a").Inc()
	capped.With("b").Inc()
	idle := notch.Must(r.Scope().GaugeVec("idle", "", []string{"k"}, notch.WithIdleTimeout(time.Nanosecond), notch.WithMaxSeries(0)))
	idle.With("a").Set(0)
	if err := RegisterSelf(r.Scope()); err != nil {
		t.Fatal(err)
	}
	var noStart = map[string]bool{}
	link.Collect(t.Context(), r, &noStartVisitor{noStart: noStart}, new(link.Family), new(link.Series))
	for _, name := range []string{
		"notch_overflow_lookups_total",
		"notch_series_expired_total",
		"notch_scrapes_rejected_total",
		"notch_callback_panics_total",
		"notch_invalid_samples_total",
	} {
		if !noStart[name] {
			t.Errorf("%s: NoStart = false, want true", name)
		}
	}
	if noStart["notch_scrapes_total"] {
		t.Error("notch_scrapes_total: NoStart = true, want false")
	}
}

type noStartVisitor struct{ noStart map[string]bool }

func (v *noStartVisitor) Family(f *link.Family) { v.noStart[f.Name] = f.NoStart }
func (v *noStartVisitor) Series(*link.Series)   {}

func TestSelfCollectorExemptFromMaxLabelValueLength(t *testing.T) {
	var overflowed []string
	r := notch.NewRegistry(
		notch.WithMaxLabelValueLength(8),
		notch.WithOnOverflow(func(family string) {
			overflowed = append(overflowed, family)
		}),
	)
	longName := "very_long_application_requests_total"
	v := notch.Must(r.Scope().CounterVec(longName, "", []string{"k"}))
	v.With("ok").Inc()
	if err := RegisterSelf(r.Scope()); err != nil {
		t.Fatal(err)
	}
	out := scrape(r)
	if !strings.Contains(out, `notch_series{family="`+longName+`"} 1`) {
		t.Errorf("self collector truncated/overflowed family name %q:\n%s", longName, out)
	}
	if strings.Contains(out, `notch_series{family="__overflow__"}`) {
		t.Errorf("self collector routed internal family name to __overflow__:\n%s", out)
	}
	if len(overflowed) != 0 {
		t.Errorf("WithOnOverflow called during self-collector scrape: %v", overflowed)
	}
}
