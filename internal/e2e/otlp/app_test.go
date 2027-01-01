// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/otlp"
)

type famKind int

const (
	counterKind famKind = iota
	floatCounterKind
	counterFuncKind
	gaugeKind
	intGaugeKind
	gaugeFuncKind
	histogramKind
)

// anyScale is the scale of native buckets whose resolution the histogram
// halves as the test goes.
const anyScale = math.MinInt

// family describes a family of the test app, what it records at each
// tick and what OTLP carries.
type family struct {
	name, help string
	unit       string
	ucum       string
	kind       famKind
	labels     []string
	constant   notch.Labels
	bounds     []float64
	native     bool
	factor     float64
	maxBuckets int
	scale      int
	exemplars  bool
	series     []series
}

type series struct {
	values []string
	// attrs are the attributes OTLP carries: the labels without empty
	// values.
	attrs map[string]string
	// add and addF are the increments of counters at tick k, ex the
	// exemplar ID of each increment, value and ivalue the values of
	// gauges and funcs at tick k, and obs the observations of histograms
	// at tick k.
	add    func(k int) uint64
	addF   func(k int) float64
	ex     int
	value  func(k int) float64
	ivalue func(k int) int64
	obs    func(k int) []observation
}

type observation struct {
	v    float64
	ex   int
	span bool
}

func traceContext(id, k int, span bool) notch.TraceContext {
	var tc notch.TraceContext
	hex.Decode(tc.TraceID[:], []byte("4bf92f3577b34da6a3ce929d0e0e0000"))
	tc.TraceID[14], tc.TraceID[15] = byte(id), byte(k)
	if span {
		hex.Decode(tc.SpanID[:], []byte("00f067aa0ba90000"))
		tc.SpanID[6], tc.SpanID[7] = byte(id), byte(k)
	}
	return tc
}

func constant[T any](v T) func(int) T { return func(int) T { return v } }

func obsOf(vs ...float64) func(int) []observation {
	o := make([]observation, len(vs))
	for i, v := range vs {
		o[i] = observation{v: v}
	}
	return constant(o)
}

// unitWords maps the units of WithUnit the test uses to their UCUM form
// and the word Prometheus' OTLP translation appends for it.
var unitWords = map[string][2]string{
	"seconds": {"s", "seconds"}, "milliseconds": {"ms", "milliseconds"}, "microseconds": {"us", "microseconds"},
	"nanoseconds": {"ns", "nanoseconds"}, "minutes": {"min", "minutes"}, "hours": {"h", "hours"}, "days": {"d", "days"},
	"bytes": {"By", "bytes"}, "kibibytes": {"KiBy", "kibibytes"}, "mebibytes": {"MiBy", "mebibytes"},
	"gibibytes": {"GiBy", "gibibytes"}, "megabytes": {"MBy", "megabytes"}, "gigabytes": {"GBy", "gigabytes"},
	"terabytes": {"TBy", "terabytes"}, "meters": {"m", "meters"}, "grams": {"g", "grams"}, "volts": {"V", "volts"},
	"amperes": {"A", "amperes"}, "joules": {"J", "joules"}, "watts": {"W", "watts"}, "hertz": {"Hz", "hertz"},
	"celsius": {"Cel", "celsius"}, "percent": {"%", "percent"}, "ratio": {"1", "ratio"},
	"items": {"{items}", ""}, "cpu_seconds": {"{cpu_seconds}", ""},
}

// families returns the families of the test app; with units, a gauge for
// each unit too.
func families(units bool) []family {
	fs := []family{
		{name: "e2e_requests_total", help: "Requests handled.", kind: counterKind, exemplars: true,
			series: []series{{add: constant[uint64](10), ex: 1}}},
		{name: "e2e_cpu_seconds_total", help: "CPU time spent.", unit: "seconds", kind: floatCounterKind, exemplars: true,
			series: []series{{addF: constant(0.25), ex: 2}}},
		{name: "e2e_temperature_celsius", help: "A temperature.", unit: "celsius", kind: gaugeKind,
			series: []series{{value: func(k int) float64 { return 20.5 + float64(k) }}}},
		{name: "e2e_memory_bytes", help: "Memory in use.", unit: "bytes", kind: gaugeKind,
			series: []series{{value: func(k int) float64 { return 1.5e9 + 1024*float64(k) }}}},
		{name: "e2e_cache_ratio", help: "A ratio.", unit: "ratio", kind: gaugeKind,
			series: []series{{value: constant(0.5)}}},
		{name: "e2e_queue_items", help: "Items queued.", unit: "items", kind: intGaugeKind,
			series: []series{{ivalue: func(k int) int64 { return 3 * int64(k) }}}},
		{name: "e2e_big", help: "An int gauge above 2^53.", kind: intGaugeKind,
			series: []series{{ivalue: func(k int) int64 { return 1<<53 + 1 + int64(k) }}}},
		{name: "e2e_neg", help: "A negative int gauge.", kind: intGaugeKind,
			series: []series{{ivalue: func(k int) int64 { return -(1 << 60) - int64(k) }}}},
		{name: "e2e_http_requests_total", help: "HTTP requests by method and code.", kind: counterKind, labels: []string{"method", "code"},
			series: []series{
				{values: []string{"GET", "200"}, add: constant[uint64](3)},
				{values: []string{"GET", "404"}, add: constant[uint64](2)},
				{values: []string{"POST", "500"}, add: constant[uint64](1)},
				{values: []string{"PUT", ""}, add: constant[uint64](1)},
			}},
		{name: "e2e_tagged_total", help: "A counter with a constant label.", kind: counterKind, constant: notch.Labels{"region": "eu"},
			series: []series{{add: constant[uint64](5)}}},
		{name: "e2e_huge_total", help: "A counter above MaxInt64.", kind: counterKind,
			series: []series{{add: func(k int) uint64 {
				if k == 1 {
					return 1<<63 + 5
				}
				return 0
			}}}},
		{name: "e2e_func_total", help: "A counter func.", kind: counterFuncKind,
			series: []series{{value: func(k int) float64 { return 100 * float64(k) }}}},
		{name: "e2e_func_bytes", help: "A gauge func.", unit: "bytes", kind: gaugeFuncKind,
			series: []series{{value: func(k int) float64 { return 4096 * float64(k) }}}},
		{name: "e2e_quoted", help: "Help with \"quotes\", a \\ backslash, <html> & ünïcode.", kind: gaugeKind,
			series: []series{{value: constant(1.0)}}},
		{name: "e2e_latency_seconds", help: "Classic latency.", unit: "seconds", kind: histogramKind, bounds: []float64{0.1, 0.5, 1, 5}, exemplars: true,
			series: []series{{obs: constant([]observation{{v: 0.05}, {v: 0.3, ex: 8, span: true}, {v: 0.7}, {v: 2}, {v: 10}})}}},
		{name: "e2e_signed", help: "Classic with negative and zero observations.", kind: histogramKind, bounds: []float64{-1, 0, 1},
			series: []series{{obs: obsOf(-2, 0, 0.5)}}},
		{name: "e2e_native_seconds", help: "Native only.", unit: "seconds", kind: histogramKind, native: true, scale: 3, exemplars: true,
			series: []series{{obs: constant([]observation{{v: 0}, {v: -0.5, ex: 10, span: true}, {v: 1}, {v: 1.5, ex: 11, span: true}, {v: 3}, {v: 100, ex: 12}, {v: 1e-40}})}}},
		{name: "e2e_native_coarse", help: "Native only, factor 2.", kind: histogramKind, native: true, factor: 2, scale: 0,
			series: []series{{obs: obsOf(0.75, 1000, -3)}}},
		{name: "e2e_native_capped", help: "Native only, 4 buckets.", kind: histogramKind, native: true, factor: 1.1, maxBuckets: 4, scale: anyScale,
			series: []series{{obs: func(k int) []observation {
				return []observation{{v: math.Ldexp(1, k)}, {v: math.Ldexp(1, -k)}}
			}}}},
		{name: "e2e_both_seconds", help: "Classic and native.", unit: "seconds", kind: histogramKind, labels: []string{"route"},
			bounds: []float64{0.5, 1, 2}, native: true, factor: 1.1, maxBuckets: 160, scale: 3, exemplars: true,
			series: []series{
				{values: []string{"/a"}, obs: constant([]observation{{v: 0.25}, {v: 0.75, ex: 13, span: true}, {v: 1.5}, {v: 4}})},
				{values: []string{"/b"}, obs: obsOf(0.125)},
			}},
		{name: "http.server.request.duration", help: "Duration of HTTP server requests.", kind: histogramKind,
			labels: []string{"http.request.method", "http.response.status_code"},
			bounds: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}, exemplars: true,
			series: []series{
				{values: []string{"GET", "200"}, obs: obsOf(0.02)},
				{values: []string{"POST", "201"}, obs: constant([]observation{{v: 0.3, ex: 14, span: true}})},
			}},
		{name: "http.server.active_requests", help: "Requests in flight.", kind: intGaugeKind, labels: []string{"http.request.method"},
			series: []series{
				{values: []string{"GET"}, ivalue: func(k int) int64 { return int64(k) }},
				{values: []string{"POST"}, ivalue: func(k int) int64 { return 2 * int64(k) }},
			}},
		{name: "my.app.jobs_total", help: "Jobs.", kind: counterKind, labels: []string{"job.kind"},
			series: []series{{values: []string{"a"}, add: constant[uint64](1)}}},
		{name: "e2e.utf8_bytes", help: "UTF-8 name with a unit.", unit: "bytes", kind: gaugeKind,
			series: []series{{value: constant(7.0)}}},
		{name: "café.orders_total", help: "Non-ASCII name.", kind: counterKind,
			series: []series{{add: constant[uint64](1)}}},
	}
	if units {
		for i, u := range slices.Sorted(maps.Keys(unitWords)) {
			fs = append(fs, family{name: "e2e_unit_" + u, help: "Unit " + u + ".", unit: u, kind: gaugeKind,
				series: []series{{value: constant(float64(i + 1))}}})
		}
	}
	for i := range fs {
		f := &fs[i]
		if f.unit != "" {
			f.ucum = unitWords[f.unit][0]
		}
		for j := range f.series {
			s := &f.series[j]
			s.attrs = map[string]string{}
			maps.Copy(s.attrs, f.constant)
			for k, name := range f.labels {
				if s.values[k] != "" {
					s.attrs[name] = s.values[k]
				}
			}
		}
	}
	return fs
}

// app is a registry with the families of families, and the collectors.
type app struct {
	reg   *notch.Registry
	fams  []family
	tick  atomic.Int64
	steps []func(k int)
}

type appOptions struct {
	collectors bool
	units      bool
}

func newApp(t *testing.T, o appOptions) *app {
	t.Helper()
	a := &app{reg: notch.NewRegistry(notch.WithUTF8Names()), fams: families(o.units)}
	for i := range a.fams {
		if err := a.register(&a.fams[i]); err != nil {
			t.Fatal(err)
		}
	}
	if o.collectors {
		for _, err := range []error{collectors.RegisterGo(a.reg.Scope()), collectors.RegisterGoRuntimeMetrics(a.reg.Scope()), collectors.RegisterSelf(a.reg.Scope())} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := collectors.RegisterProcess(a.reg.Scope()); err != nil && !errors.Is(err, errors.ErrUnsupported) {
			t.Fatal(err)
		}
	}
	return a
}

func (a *app) register(f *family) error {
	var opts []notch.Option
	if f.unit != "" {
		opts = append(opts, notch.WithUnit(f.unit))
	}
	if f.exemplars {
		opts = append(opts, notch.WithExemplars())
	}
	if f.native {
		opts = append(opts, notch.WithNativeBuckets())
		if f.factor > 0 {
			opts = append(opts, notch.WithNativeBucketFactor(f.factor))
		}
		if f.maxBuckets > 0 {
			opts = append(opts, notch.WithNativeMaxBuckets(f.maxBuckets))
		}
	}
	s := a.reg.Scope()
	if f.constant != nil {
		s = a.reg.Scope().Tagged(f.constant)
	}
	switch f.kind {
	case counterKind:
		var vec *notch.CounterVec
		var one *notch.Counter
		var err error
		if f.labels == nil {
			one, err = s.Counter(f.name, f.help, opts...)
		} else {
			vec, err = s.CounterVec(f.name, f.help, f.labels, opts...)
		}
		if err != nil {
			return err
		}
		for _, ser := range f.series {
			a.steps = append(a.steps, func(k int) {
				c := one
				if vec != nil {
					c = vec.With(ser.values...)
				}
				if ser.ex != 0 {
					c.AddWithExemplar(ser.add(k), traceContext(ser.ex, k, true))
				} else {
					c.Add(ser.add(k))
				}
			})
		}
	case floatCounterKind:
		c, err := s.FloatCounter(f.name, f.help, opts...)
		if err != nil {
			return err
		}
		ser := f.series[0]
		a.steps = append(a.steps, func(k int) { c.AddWithExemplar(ser.addF(k), traceContext(ser.ex, k, true)) })
	case counterFuncKind, gaugeFuncKind:
		ser := f.series[0]
		fn := func(context.Context) float64 { return ser.value(int(a.tick.Load())) }
		var err error
		if f.kind == counterFuncKind {
			_, err = s.CounterFunc(f.name, f.help, fn, opts...)
		} else {
			_, err = s.GaugeFunc(f.name, f.help, fn, opts...)
		}
		return err
	case gaugeKind:
		g, err := s.Gauge(f.name, f.help, opts...)
		if err != nil {
			return err
		}
		ser := f.series[0]
		a.steps = append(a.steps, func(k int) { g.Set(ser.value(k)) })
	case intGaugeKind:
		if f.labels == nil {
			g, err := s.IntGauge(f.name, f.help, opts...)
			if err != nil {
				return err
			}
			ser := f.series[0]
			a.steps = append(a.steps, func(k int) { g.Set(ser.ivalue(k)) })
			return nil
		}
		vec, err := s.IntGaugeVec(f.name, f.help, f.labels, opts...)
		if err != nil {
			return err
		}
		for _, ser := range f.series {
			a.steps = append(a.steps, func(k int) { vec.With(ser.values...).Set(ser.ivalue(k)) })
		}
	case histogramKind:
		var vec *notch.HistogramVec
		var one *notch.Histogram
		var err error
		if f.labels == nil {
			one, err = s.Histogram(f.name, f.help, f.bounds, opts...)
		} else {
			vec, err = s.HistogramVec(f.name, f.help, f.labels, f.bounds, opts...)
		}
		if err != nil {
			return err
		}
		for _, ser := range f.series {
			a.steps = append(a.steps, func(k int) {
				h := one
				if vec != nil {
					h = vec.With(ser.values...)
				}
				for _, o := range ser.obs(k) {
					if o.ex != 0 {
						h.ObserveWithExemplar(o.v, traceContext(o.ex, k, o.span))
					} else {
						h.Observe(o.v)
					}
				}
			})
		}
	}
	return nil
}

// step records the values of tick k.
func (a *app) step(k int) {
	a.tick.Store(int64(k))
	for _, s := range a.steps {
		s(k)
	}
}

func (a *app) family(name string) *family {
	for i := range a.fams {
		if a.fams[i].name == name {
			return &a.fams[i]
		}
	}
	return nil
}

func (f *family) seriesOf(attrs map[string]string) *series {
	key := labelsKey(attrs)
	for i := range f.series {
		if labelsKey(f.series[i].attrs) == key {
			return &f.series[i]
		}
	}
	return nil
}

// export exports after each tick, recording it first if it's a new one.
func (a *app) export(t *testing.T, exp *otlp.Exporter, ticks []int) {
	t.Helper()
	var last time.Time
	for _, k := range ticks {
		if k != int(a.tick.Load()) {
			a.step(k)
		}
		waitNextMillisecond(last)
		last = time.Now()
		if err := exp.Export(t.Context()); err != nil {
			t.Fatalf("export of tick %d: %v", k, err)
		}
	}
}

// openMetrics scrapes the registry in OpenMetrics with _created samples.
func (a *app) openMetrics(t *testing.T) []byte {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/openmetrics-text; version=1.0.0; charset=utf-8")
	a.reg.Handler(notch.WithCreatedSamples()).ServeHTTP(rec, req)
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/openmetrics-text") {
		t.Fatalf("scrape: Content-Type %q", rec.Header().Get("Content-Type"))
	}
	artifact(t, "openmetrics.txt", rec.Body.Bytes())
	return rec.Body.Bytes()
}
