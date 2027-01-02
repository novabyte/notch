// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"fmt"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// plan lists the metrics of a collector, to register them all at once.
type plan struct {
	metrics []link.Metric
	dsts    []any
	// start, if not zero, is when the counters and histograms started
	// counting, and noStart is set if that isn't known.
	start   time.Time
	noStart bool
}

func (p *plan) add(dst any, m link.Metric) {
	m.Unit = unitOf(m.Kind, m.Name)
	p.metrics = append(p.metrics, m)
	p.dsts = append(p.dsts, dst)
}

func (p *plan) counter(dst **notch.Counter, name, help string) {
	p.add(dst, link.Metric{Kind: link.Counter, Name: name, Help: help, Start: p.start, NoStart: p.noStart})
}

func (p *plan) floatCounter(dst **notch.FloatCounter, name, help string) {
	p.add(dst, link.Metric{Kind: link.FloatCounter, Name: name, Help: help, Start: p.start, NoStart: p.noStart})
}

func (p *plan) gauge(dst **notch.Gauge, name, help string) {
	p.add(dst, link.Metric{Kind: link.Gauge, Name: name, Help: help})
}

// labeledGauge is a gauge with constant labels added to the scope's.
func (p *plan) labeledGauge(dst **notch.Gauge, name, help string, labels map[string]string) {
	p.add(dst, link.Metric{Kind: link.Gauge, Name: name, Help: help, Labels: labels})
}

func (p *plan) histogram(dst **notch.Histogram, name, help string, bounds []float64) {
	p.add(dst, link.Metric{Kind: link.Histogram, Name: name, Help: help, Bounds: bounds, Start: p.start, NoStart: p.noStart})
}

// gaugeVec is a gauge family with variable labels.
func (p *plan) gaugeVec(dst **notch.GaugeVec, name, help string, labelNames ...string) {
	p.add(dst, link.Metric{Kind: link.Gauge, Name: name, Help: help, LabelNames: labelNames})
}

// counterVec is a counter family with variable labels.
func (p *plan) counterVec(dst **notch.CounterVec, name, help string, labelNames ...string) {
	p.add(dst, link.Metric{Kind: link.Counter, Name: name, Help: help, LabelNames: labelNames, NoStart: p.noStart})
}

// readErrors registers the shared collector source health counter vector
// notch_collector_read_errors_total{collector,source} with consistent identity
// across collectors that share a scope.
func (p *plan) readErrors(dst **notch.CounterVec) {
	p.add(dst, link.Metric{
		Kind:       link.Counter,
		Name:       "notch_collector_read_errors_total",
		Help:       "Number of collector source read or parse errors.",
		LabelNames: []string{"collector", "source"},
	})
}

// unitOf returns the unit a metric's name ends with, before _total for
// counters, if it's one of the base units collectors use: seconds or
// bytes.
func unitOf(k link.Kind, name string) string {
	if k == link.Counter || k == link.FloatCounter {
		name = strings.TrimSuffix(name, "_total")
	}
	for _, unit := range []string{"seconds", "bytes"} {
		if strings.HasSuffix(name, "_"+unit) {
			return unit
		}
	}
	return ""
}

// register registers the metrics with register, all or none, and stores
// their series where the plan was told to.
func (p *plan) register(register link.Registrar) error {
	series, err := register(p.metrics)
	if err != nil {
		return err
	}
	for i, dst := range p.dsts {
		switch d := dst.(type) {
		case **notch.Counter:
			*d = series[i].(*notch.Counter)
		case **notch.FloatCounter:
			*d = series[i].(*notch.FloatCounter)
		case **notch.Gauge:
			*d = series[i].(*notch.Gauge)
		case **notch.Histogram:
			*d = series[i].(*notch.Histogram)
		case **notch.GaugeVec:
			*d = series[i].(*notch.GaugeVec)
		case **notch.CounterVec:
			*d = series[i].(*notch.CounterVec)
		default:
			panic(fmt.Sprintf("notch: collectors: plan destination of unknown type %T", dst))
		}
	}
	return nil
}
