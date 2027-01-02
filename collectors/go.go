// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"math"
	"runtime"
	"runtime/debug"
	rtmetrics "runtime/metrics"
	"slices"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// maxGoBounds caps the bucket bounds of a runtime histogram.
const maxGoBounds = 30

// maxGCPauses is the length of the runtime's GC pause history.
// debug.ReadGCStats allocates its Pause unless it has the capacity for
// two of them and 3 more, and its PauseEnd unless it has one.
const maxGCPauses = len(runtime.MemStats{}.PauseNs)

// goExactSums maps the runtime histograms whose sum the runtime reports to
// the metric that holds it.
var goExactSums = map[string]string{
	"/gc/heap/allocs-by-size:bytes": "/gc/heap/allocs:bytes",
	"/gc/heap/frees-by-size:bytes":  "/gc/heap/frees:bytes",
}

// goDefaultMetrics are the runtime metrics RegisterGo mirrors, those the
// Prometheus Go client exports by default. RegisterGoRuntimeMetrics
// mirrors the others.
var goDefaultMetrics = []string{"/gc/gogc:percent", "/gc/gomemlimit:bytes", "/sched/gomaxprocs:threads"}

// A GoOption configures which runtime/metrics entries RegisterGo or
// RegisterGoRuntimeMetrics exports.
type GoOption func(*goConfig)

type goConfig struct {
	names   []string
	filters []func(string) bool
}

// WithRuntimeMetrics selects specific runtime/metrics names (for example
// "/sched/latencies:seconds") to export. Passed to RegisterGo, it adds those
// runtime metrics alongside the default Go metrics without enabling all ~60
// runtime families. Passed to RegisterGoRuntimeMetrics, it restricts
// registration to only the selected runtime metrics (combined with any
// WithRuntimeMetricFilter options).
func WithRuntimeMetrics(names ...string) GoOption {
	list := slices.Clone(names)
	return func(c *goConfig) {
		c.names = append(c.names, list...)
	}
}

// WithRuntimeMetricFilter selects runtime/metrics entries for which match
// returns true (called with the runtime/metrics name such as
// "/sched/latencies:seconds"). Passed to RegisterGo, matching entries are
// added alongside the default Go metrics. Passed to RegisterGoRuntimeMetrics,
// it restricts registration to matching entries (combined with any
// WithRuntimeMetrics options).
func WithRuntimeMetricFilter(match func(name string) bool) GoOption {
	return func(c *goConfig) {
		if match != nil {
			c.filters = append(c.filters, match)
		}
	}
}

func (cfg *goConfig) hasSelection() bool {
	return len(cfg.names) > 0 || len(cfg.filters) > 0
}

func (cfg *goConfig) matches(name string) bool {
	if slices.Contains(cfg.names, name) {
		return true
	}
	for _, fn := range cfg.filters {
		if fn(name) {
			return true
		}
	}
	return false
}

// RegisterGo registers metrics about the Go runtime in s, the ones the
// Prometheus Go client registers by default (since its v1.20), with its
// names and types, and its help texts except those of the gauges of
// runtime metrics:
//
//   - go_info, a gauge of 1 with the Go version in its version label;
//   - go_goroutines, the number of goroutines;
//   - go_threads, the number of OS threads the runtime created, from
//     runtime.ThreadCreateProfile, as the Prometheus Go client counts them;
//   - the go_memstats_ metrics the Prometheus Go client has by default
//     (but for go_memstats_heap_alloc_bytes' help, which doesn't name
//     go_memstats_alloc_bytes), computed from the runtime/metrics package,
//     which unlike runtime.ReadMemStats doesn't stop the world, as the
//     client computes them (for example, go_memstats_heap_inuse_bytes is
//     /memory/classes/heap/objects:bytes plus
//     /memory/classes/heap/unused:bytes);
//   - go_memstats_last_gc_time_seconds, the Unix time of the last garbage
//     collection in seconds, or 0 before the first, from
//     runtime/debug.ReadGCStats, since the runtime metrics don't have it
//     (it doesn't stop the world either);
//   - go_gc_gogc_percent, go_gc_gomemlimit_bytes and
//     go_sched_gomaxprocs_threads, gauges of the runtime metrics
//     /gc/gogc:percent, /gc/gomemlimit:bytes and /sched/gomaxprocs:threads,
//     if the runtime has them, with the runtime's descriptions as help (to
//     which the client adds " Sourced from " and the runtime metric's
//     name).
//
// Two of the client's default metrics are left out, so dashboards built
// for its defaults work but for the panels that use them.
// go_memstats_alloc_bytes is the same value as
// go_memstats_heap_alloc_bytes, and in OpenMetrics it and the counter
// go_memstats_alloc_bytes_total are both the family
// go_memstats_alloc_bytes, so the counter reserves its name, and
// registering the gauge too would be a notch.ErrConflict. The
// go_gc_duration_seconds summary isn't there since there are no summaries;
// RegisterGoRuntimeMetrics' go_sched_pauses_total_gc_seconds histogram
// covers its pauses (each stop-the-world pause on its own, where the
// summary adds up those of a cycle).
//
// Additional runtime/metrics entries (such as "/sched/latencies:seconds" for
// package overload) can be added selectively with WithRuntimeMetrics or
// WithRuntimeMetricFilter, or all of them can be registered with
// RegisterGoRuntimeMetrics.
//
// The values are read when the collector is registered, then on each
// scrape with a single runtime/metrics.Read call, ReadGCStats and
// ThreadCreateProfile, none of which allocates. Calling RegisterGo again
// in the same scope adds any newly requested runtime metrics and
// deduplicates those already registered by RegisterGo or
// RegisterGoRuntimeMetrics.
func RegisterGo(s *notch.Scope, opts ...GoOption) error {
	var cfg goConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := addGoBaseCollector(s); err != nil {
		return err
	}
	if cfg.hasSelection() {
		return addGoRuntimeMetrics(s, cfg)
	}
	return nil
}

// RegisterGoRuntimeMetrics registers in s the metrics of the
// runtime/metrics package that RegisterGo leaves out, which the Prometheus
// Go client exports with its MetricsAll option: every runtime metric but
// the GODEBUG and deprecated ones and RegisterGo's three. Without options it
// adds about 60 families, 7 of them histograms, and about 250 samples (as of
// Go 1.26). Pass WithRuntimeMetrics or WithRuntimeMetricFilter to register
// only the runtime metrics needed (for example "/sched/latencies:seconds" for
// package overload). Register it with RegisterGo, in the same scope: the two
// register different metrics.
//
// The metrics are named like the Prometheus Go client names them: go_,
// then the metric's path and unit with the characters invalid in a name
// replaced by underscores, then _total for cumulative values (so
// /gc/cycles/total:gc-cycles is go_gc_cycles_total_gc_cycles_total, which
// Prometheus' default OTLP translation renames; see the package
// documentation). Cumulative values are counters, other values gauges and
// cumulative distributions histograms, with the metric's description as help
// (to which the client adds " Sourced from " and the metric's name).
// Non-cumulative distributions are skipped.
//
// A runtime histogram has many fine buckets; its bounds are thinned to the
// first 30 of the runtime's bucket edges that are each at least twice the
// previous one (for the time histograms, about 64ns to 34s), and every
// runtime bucket is counted in the first bound at or above its upper edge,
// or in +Inf. Runtime buckets exclude their upper edge, where Prometheus
// buckets include it, so the le of each bound is the largest float64 below
// its edge, as in the Prometheus Go client (6.399999999999999e-08 for the
// edge 64ns). The heap allocation and free size distributions get the
// client's bounds; it thins the time histograms further, to about 7 edges
// some ten times apart, up to about 0.1s. The runtime doesn't report the
// sum of most of its distributions, so their _sum is an estimate that puts
// every observation at the middle of its runtime bucket (at the finite
// edge of an unbounded one). The heap allocation and free size
// distributions use the exact byte totals the runtime reports.
//
// The values are read when the collector is registered, then on each
// scrape with a single runtime/metrics.Read call, which doesn't allocate.
// Calling RegisterGoRuntimeMetrics again in the same scope adds any newly
// requested runtime metrics and deduplicates those already registered by
// RegisterGo or RegisterGoRuntimeMetrics.
func RegisterGoRuntimeMetrics(s *notch.Scope, opts ...GoOption) error {
	var cfg goConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return addGoRuntimeMetrics(s, cfg)
}

func addGoBaseCollector(s *notch.Scope) error {
	_, err := link.AddCollector(s, "go", nil, func(register link.Registrar) (func(), error) {
		c, err := newGoBaseCollector(register)
		if err != nil {
			return nil, err
		}
		return c.update, nil
	})
	return err
}

func addGoRuntimeMetrics(s *notch.Scope, cfg goConfig) error {
	return link.ExtendCollector(s, "goruntime", func(existing any, register link.Registrar) (any, func(), error) {
		var c *goCollector
		if existing != nil {
			c = existing.(*goCollector)
		}
		c, err := extendGoRuntimeCollector(c, register, cfg)
		if err != nil {
			return nil, nil, err
		}
		if c == nil || len(c.samples) == 0 {
			return c, nil, nil
		}
		return c, c.update, nil
	})
}

// goCollector mirrors runtime metrics, one sample per metric. memStats and
// the fields after it are empty for RegisterGoRuntimeMetrics' collector.
type goCollector struct {
	samples    []rtmetrics.Sample
	targets    []goTarget
	seen       map[string]bool
	memStats   []goMemStat
	goroutines *notch.Gauge
	threads    *notch.Gauge
	lastGC     *notch.Gauge
	gcStats    debug.GCStats
	primed     bool
}

// goTarget is the metric a runtime sample updates. At most one field is
// set.
type goTarget struct {
	counter      *notch.Counter
	floatCounter *notch.FloatCounter
	gauge        *notch.Gauge
	hist         *goHistogram
}

// goHistogram mirrors a runtime histogram with fewer buckets.
type goHistogram struct {
	h *notch.Histogram
	// bucket is the index of our bucket counting each runtime bucket.
	bucket []int
	// mid is the value each runtime bucket's observations add to the sum.
	mid []float64
	// sum is the index of the sample holding the exact sum, or -1.
	sum    int
	counts []uint64
}

func newGoBaseCollector(register link.Registrar) (*goCollector, error) {
	c := &goCollector{}
	var descs []rtmetrics.Description
	for _, d := range rtmetrics.All() {
		if !slices.Contains(goDefaultMetrics, d.Name) {
			continue
		}
		descs = append(descs, d)
		c.samples = append(c.samples, rtmetrics.Sample{Name: d.Name})
	}
	p := plan{start: processStart()}
	c.memStats, c.samples = newGoMemStats(&p, c.samples)
	c.targets = make([]goTarget, len(c.samples))
	for i, d := range descs {
		name, ok := goMetricName(d.Name, d.Cumulative)
		if !ok {
			continue
		}
		t := &c.targets[i]
		switch {
		case d.Kind == rtmetrics.KindUint64 && d.Cumulative:
			p.counter(&t.counter, name, d.Description)
		case d.Kind == rtmetrics.KindFloat64 && d.Cumulative:
			p.floatCounter(&t.floatCounter, name, d.Description)
		default:
			p.gauge(&t.gauge, name, d.Description)
		}
	}
	var info *notch.Gauge
	c.gcStats = debug.GCStats{
		Pause:    make([]time.Duration, 0, 2*maxGCPauses+3),
		PauseEnd: make([]time.Time, 0, maxGCPauses),
	}
	p.gauge(&c.goroutines, "go_goroutines", "Number of goroutines that currently exist.")
	p.gauge(&c.threads, "go_threads", "Number of OS threads created.")
	p.gauge(&c.lastGC, "go_memstats_last_gc_time_seconds", "Number of seconds since 1970 of last garbage collection.")
	p.labeledGauge(&info, "go_info", "Information about the Go environment.", map[string]string{"version": runtime.Version()})
	if err := p.register(register); err != nil {
		return nil, err
	}
	if info != nil {
		info.Set(1)
	}
	return c, nil
}

func extendGoRuntimeCollector(existing *goCollector, register link.Registrar, cfg goConfig) (*goCollector, error) {
	hasSelection := cfg.hasSelection()
	var descs []rtmetrics.Description
	var addSamples []rtmetrics.Sample
	hasHist := false
	for _, d := range rtmetrics.All() {
		switch {
		case strings.HasPrefix(d.Name, "/godebug/"), strings.HasPrefix(d.Description, "Deprecated"):
			continue
		case d.Kind != rtmetrics.KindUint64 && d.Kind != rtmetrics.KindFloat64 && d.Kind != rtmetrics.KindFloat64Histogram:
			continue
		case d.Kind == rtmetrics.KindFloat64Histogram && !d.Cumulative:
			// Prometheus/Notch histograms are cumulative distributions.
			continue
		case slices.Contains(goDefaultMetrics, d.Name):
			continue
		case existing != nil && existing.seen[d.Name]:
			continue
		case hasSelection && !cfg.matches(d.Name):
			continue
		}
		if d.Kind == rtmetrics.KindFloat64Histogram {
			hasHist = true
		}
		descs = append(descs, d)
		addSamples = append(addSamples, rtmetrics.Sample{Name: d.Name})
	}
	if len(descs) == 0 {
		return existing, nil
	}
	baseLen := 0
	var existingSamples []rtmetrics.Sample
	if existing != nil {
		baseLen = len(existing.samples)
		existingSamples = existing.samples
	}
	findSample := func(name string) int {
		if idx := sampleIndex(existingSamples, name); idx >= 0 {
			return idx
		}
		if idx := sampleIndex(addSamples, name); idx >= 0 {
			return baseLen + idx
		}
		return -1
	}
	// Ensure exact sum dependencies for selected histograms are included in
	// samples even when a filter selected only the histogram itself.
	for _, d := range descs {
		if d.Kind != rtmetrics.KindFloat64Histogram {
			continue
		}
		if exact, ok := goExactSums[d.Name]; ok && findSample(exact) < 0 {
			addSamples = append(addSamples, rtmetrics.Sample{Name: exact})
		}
	}
	addTargets := make([]goTarget, len(addSamples))
	if hasHist && len(addSamples) > 0 {
		rtmetrics.Read(addSamples)
	}
	p := plan{start: processStart()}
	for i, d := range descs {
		hist := d.Kind == rtmetrics.KindFloat64Histogram
		name, ok := goMetricName(d.Name, d.Cumulative && !hist)
		if !ok {
			continue
		}
		t := &addTargets[i]
		switch {
		case hist:
			v := addSamples[i].Value
			if v.Kind() != rtmetrics.KindFloat64Histogram {
				continue
			}
			t.hist = newGoHistogram(&p, name, d.Description, v.Float64Histogram())
			if exact, ok := goExactSums[d.Name]; ok && t.hist != nil {
				t.hist.sum = findSample(exact)
			}
		case d.Kind == rtmetrics.KindUint64 && d.Cumulative:
			p.counter(&t.counter, name, d.Description)
		case d.Kind == rtmetrics.KindFloat64 && d.Cumulative:
			p.floatCounter(&t.floatCounter, name, d.Description)
		default:
			p.gauge(&t.gauge, name, d.Description)
		}
	}
	if err := p.register(register); err != nil {
		return nil, err
	}
	c := existing
	if c == nil {
		c = &goCollector{seen: make(map[string]bool, len(descs))}
		c.samples = addSamples
		c.targets = addTargets
		c.primed = hasHist
	} else {
		c.samples = append(c.samples, addSamples...)
		c.targets = append(c.targets, addTargets...)
		c.primed = false
	}
	for _, d := range descs {
		c.seen[d.Name] = true
	}
	return c, nil
}

// goMetricName returns the Prometheus name of a runtime metric, or false
// if the name has no unit.
func goMetricName(name string, cumulative bool) (string, bool) {
	path, unit, ok := strings.Cut(strings.TrimPrefix(name, "/"), ":")
	if !ok || path == "" || unit == "" {
		return "", false
	}
	b := make([]byte, 0, len(name)+16)
	b = append(b, "go_"...)
	b = appendNamePart(b, path)
	b = append(b, '_')
	b = appendNamePart(b, strings.ReplaceAll(unit, "/", "_per_"))
	if cumulative {
		b = append(b, "_total"...)
	}
	return string(b), true
}

// appendNamePart appends s with every byte that isn't an ASCII letter,
// digit or underscore replaced by an underscore.
func appendNamePart(b []byte, s string) []byte {
	for i := range len(s) {
		switch c := s[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_':
			b = append(b, c)
		default:
			b = append(b, '_')
		}
	}
	return b
}

// newGoHistogram returns the mirror of a runtime histogram, whose
// histogram p sets when it registers.
func newGoHistogram(p *plan, name, help string, rh *rtmetrics.Float64Histogram) *goHistogram {
	if len(rh.Buckets) != len(rh.Counts)+1 {
		return nil
	}
	bounds := goBounds(rh.Buckets)
	g := &goHistogram{
		bucket: make([]int, len(rh.Counts)),
		mid:    make([]float64, len(rh.Counts)),
		sum:    -1,
		counts: make([]uint64, len(bounds)+1),
	}
	for i := range rh.Counts {
		lo, hi := rh.Buckets[i], rh.Buckets[i+1]
		g.bucket[i], _ = slices.BinarySearch(bounds, hi)
		g.mid[i] = midpoint(lo, hi)
	}
	// A runtime bucket excludes its upper edge, and the bound of a
	// Prometheus bucket is in it.
	for i, b := range bounds {
		bounds[i] = math.Nextafter(b, math.Inf(-1))
	}
	p.histogram(&g.h, name, help, bounds)
	return g
}

// goBounds picks histogram bounds among the runtime's bucket edges: the
// first maxGoBounds upper edges that are finite, positive and at least
// twice the previous bound.
func goBounds(edges []float64) []float64 {
	bounds := []float64{}
	for _, e := range edges[min(1, len(edges)):] {
		if e > 0 && !math.IsInf(e, 1) && (len(bounds) == 0 || e >= 2*bounds[len(bounds)-1]) {
			bounds = append(bounds, e)
			if len(bounds) == maxGoBounds {
				break
			}
		}
	}
	return bounds
}

// midpoint returns the middle of the bucket [lo, hi), or its finite edge
// if the other one is infinite.
func midpoint(lo, hi float64) float64 {
	switch {
	case math.IsNaN(lo) || math.IsNaN(hi):
		return 0
	case math.IsInf(lo, -1) && math.IsInf(hi, 1):
		return 0
	case math.IsInf(lo, -1):
		return hi
	case math.IsInf(hi, 1):
		return lo
	}
	return lo + (hi-lo)/2
}

func (c *goCollector) update() {
	if c.primed {
		c.primed = false
	} else if len(c.samples) > 0 {
		rtmetrics.Read(c.samples)
	}
	for i := range c.samples {
		v := c.samples[i].Value
		t := &c.targets[i]
		switch v.Kind() {
		case rtmetrics.KindUint64:
			switch {
			case t.counter != nil:
				link.SetCounter(t.counter, v.Uint64())
			case t.gauge != nil:
				t.gauge.Set(float64(v.Uint64()))
			}
		case rtmetrics.KindFloat64:
			switch {
			case t.floatCounter != nil:
				link.SetFloatCounter(t.floatCounter, v.Float64())
			case t.gauge != nil:
				t.gauge.Set(v.Float64())
			}
		case rtmetrics.KindFloat64Histogram:
			if t.hist != nil {
				t.hist.update(v.Float64Histogram(), c.samples)
			}
		}
	}
	for i := range c.memStats {
		c.memStats[i].update(c.samples)
	}
	if c.goroutines == nil {
		return
	}
	c.goroutines.Set(float64(runtime.NumGoroutine()))
	threads, _ := runtime.ThreadCreateProfile(nil)
	c.threads.Set(float64(threads))
	debug.ReadGCStats(&c.gcStats)
	c.lastGC.Set(float64(c.gcStats.LastGC.UnixNano()) / 1e9)
}

func (g *goHistogram) update(rh *rtmetrics.Float64Histogram, samples []rtmetrics.Sample) {
	if len(rh.Counts) != len(g.bucket) {
		return
	}
	clear(g.counts)
	var sum float64
	if g.sum >= 0 {
		for i, n := range rh.Counts {
			g.counts[g.bucket[i]] += n
		}
		if v := samples[g.sum].Value; v.Kind() == rtmetrics.KindUint64 {
			sum = float64(v.Uint64())
		}
	} else {
		for i, n := range rh.Counts {
			g.counts[g.bucket[i]] += n
			if n > 0 {
				sum += float64(n) * g.mid[i]
			}
		}
	}
	link.LoadHistogram(g.h, g.counts, sum)
}
