// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// RegisterSelf registers metrics about the registry of s itself in s:
//
//   - notch_series, the series of each family with variable labels, as
//     WithMaxSeries counts them: without the overflow series, the series
//     idle expiry removed and the deleted ones;
//   - notch_overflow_lookups_total, for each family capped by default or
//     by WithMaxSeries, the lookups (With or TryWith) of label values
//     that got the overflow series because the family was full or a label
//     value exceeded WithMaxLabelValueLength;
//   - notch_series_expired_total, for each family with an idle timeout,
//     the series idle expiry removed, including the ones that came back;
//   - notch_scrapes_total and notch_scrape_duration_seconds_total, the
//     scrapes of the registry in every format (the otlp package's exports
//     included) and the time they took, from the start of the OnCollect
//     functions to the end of the encoding, without writing the response;
//   - notch_scrapes_rejected_total, HTTP scrape requests rejected with
//     503 Service Unavailable because WithMaxRequestsInFlight was reached;
//   - notch_callback_panics_total, panics recovered from OnCollect, func,
//     WithOnOverflow, and overload Classify callbacks;
//   - notch_invalid_samples_total, counter callback samples omitted
//     because they were negative or NaN.
//
// The per-family metrics have a family label with the family's name.
// Families without variable labels are left out, since their number of
// series is set by the scopes the program creates rather than by label
// values. The self metrics' own vectors and callback vectors are included
// in notch_series but are uncapped. A deleted series lowers notch_series
// and isn't counted as expired.
//
// The registry counts overflow lookups and expired series whether the
// self metrics are registered or not, which costs nothing on updates and
// on lookups of existing series. It counts scrapes once RegisterSelf was
// called, from then on. The values are read at the start of every scrape,
// so the series idle expiry removes during a scrape, and its duration,
// show in the next one. Registering the self metrics again in the same
// scope does nothing.
func RegisterSelf(s *notch.Scope) error {
	_, err := link.AddCollector(s, "self", nil, func(register link.Registrar) (func(), error) {
		c := &selfCollector{reg: link.RegistryOf(s)}
		var p plan
		p.gaugeVec(&c.series, "notch_series", "Series of each family with variable labels, without the overflow series.", "family")
		p.noStart = true
		p.counterVec(&c.overflows, "notch_overflow_lookups_total", "Lookups of label values that got the overflow series because a family was full or a label value exceeded the maximum length.", "family")
		p.counterVec(&c.expired, "notch_series_expired_total", "Series idle expiry removed from a family.", "family")
		p.counter(&c.scrapesRejected, "notch_scrapes_rejected_total", "HTTP scrape requests rejected because the in-flight scrape limit was reached.")
		p.counter(&c.callbackPanics, "notch_callback_panics_total", "Panics recovered from callbacks.")
		p.counter(&c.invalidSamples, "notch_invalid_samples_total", "Counter callback samples omitted because they were negative or NaN.")
		p.noStart = false
		p.counter(&c.scrapes, "notch_scrapes_total", "Scrapes of the registry in every format.")
		p.floatCounter(&c.scrapeTime, "notch_scrape_duration_seconds_total", "Time spent in scrapes of the registry, without writing the response.")
		if err := p.register(register); err != nil {
			return nil, err
		}
		return c.update, nil
	})
	return err
}

// selfCollector mirrors the counts a registry keeps about itself.
type selfCollector struct {
	reg   any // a *notch.Registry
	stats link.Stats

	series             *notch.GaugeVec
	overflows, expired *notch.CounterVec
	scrapes            *notch.Counter
	scrapeTime         *notch.FloatCounter
	scrapesRejected    *notch.Counter
	callbackPanics     *notch.Counter
	invalidSamples     *notch.Counter
}

func (c *selfCollector) update() {
	link.ReadStats(c.reg, &c.stats)
	link.SetCounter(c.scrapes, c.stats.Scrapes)
	link.SetFloatCounter(c.scrapeTime, c.stats.ScrapeTime.Seconds())
	link.SetCounter(c.scrapesRejected, c.stats.ScrapesRejected)
	link.SetCounter(c.callbackPanics, c.stats.CallbackPanics)
	link.SetCounter(c.invalidSamples, c.stats.InvalidSamples)
	for _, f := range c.stats.Families {
		c.series.With(f.Name).Set(float64(f.Series))
		if f.Capped {
			link.SetCounter(c.overflows.With(f.Name), f.Overflows)
		}
		if f.Idle {
			link.SetCounter(c.expired.With(f.Name), f.Expired)
		}
	}
}
