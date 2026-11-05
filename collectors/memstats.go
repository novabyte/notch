// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	rtmetrics "runtime/metrics"
	"slices"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// goMemStatDefs are the go_memstats_ metrics of the Prometheus Go client's
// Go collector (goRuntimeMemStats in its go_collector.go), with its help
// texts, and the runtime metrics whose values add up to each, as its
// memStatsFromRM computes them. go_memstats_alloc_bytes is left out (see
// RegisterGo), so go_memstats_heap_alloc_bytes' help doesn't name it.
var goMemStatDefs = []struct {
	name, help string
	counter    bool
	sources    []string
}{
	{
		name:    "go_memstats_alloc_bytes_total",
		help:    "Total number of bytes allocated in heap until now, even if released already. Equals to /gc/heap/allocs:bytes.",
		counter: true,
		sources: []string{"/gc/heap/allocs:bytes"},
	},
	{
		name:    "go_memstats_sys_bytes",
		help:    "Number of bytes obtained from system. Equals to /memory/classes/total:byte.",
		sources: []string{"/memory/classes/total:bytes"},
	},
	{
		name:    "go_memstats_mallocs_total",
		help:    "Total number of heap objects allocated, both live and gc-ed. Semantically a counter version for go_memstats_heap_objects gauge. Equals to /gc/heap/allocs:objects + /gc/heap/tiny/allocs:objects.",
		counter: true,
		sources: []string{"/gc/heap/allocs:objects", "/gc/heap/tiny/allocs:objects"},
	},
	{
		name:    "go_memstats_frees_total",
		help:    "Total number of heap objects frees. Equals to /gc/heap/frees:objects + /gc/heap/tiny/allocs:objects.",
		counter: true,
		sources: []string{"/gc/heap/frees:objects", "/gc/heap/tiny/allocs:objects"},
	},
	{
		name:    "go_memstats_heap_alloc_bytes",
		help:    "Number of heap bytes allocated and currently in use. Equals to /memory/classes/heap/objects:bytes.",
		sources: []string{"/memory/classes/heap/objects:bytes"},
	},
	{
		name:    "go_memstats_heap_sys_bytes",
		help:    "Number of heap bytes obtained from system. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes + /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes.",
		sources: []string{"/memory/classes/heap/objects:bytes", "/memory/classes/heap/unused:bytes", "/memory/classes/heap/released:bytes", "/memory/classes/heap/free:bytes"},
	},
	{
		name:    "go_memstats_heap_idle_bytes",
		help:    "Number of heap bytes waiting to be used. Equals to /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes.",
		sources: []string{"/memory/classes/heap/released:bytes", "/memory/classes/heap/free:bytes"},
	},
	{
		name:    "go_memstats_heap_inuse_bytes",
		help:    "Number of heap bytes that are in use. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes",
		sources: []string{"/memory/classes/heap/objects:bytes", "/memory/classes/heap/unused:bytes"},
	},
	{
		name:    "go_memstats_heap_released_bytes",
		help:    "Number of heap bytes released to OS. Equals to /memory/classes/heap/released:bytes.",
		sources: []string{"/memory/classes/heap/released:bytes"},
	},
	{
		name:    "go_memstats_heap_objects",
		help:    "Number of currently allocated objects. Equals to /gc/heap/objects:objects.",
		sources: []string{"/gc/heap/objects:objects"},
	},
	{
		name:    "go_memstats_stack_inuse_bytes",
		help:    "Number of bytes obtained from system for stack allocator in non-CGO environments. Equals to /memory/classes/heap/stacks:bytes.",
		sources: []string{"/memory/classes/heap/stacks:bytes"},
	},
	{
		name:    "go_memstats_stack_sys_bytes",
		help:    "Number of bytes obtained from system for stack allocator. Equals to /memory/classes/heap/stacks:bytes + /memory/classes/os-stacks:bytes.",
		sources: []string{"/memory/classes/heap/stacks:bytes", "/memory/classes/os-stacks:bytes"},
	},
	{
		name:    "go_memstats_mspan_inuse_bytes",
		help:    "Number of bytes in use by mspan structures. Equals to /memory/classes/metadata/mspan/inuse:bytes.",
		sources: []string{"/memory/classes/metadata/mspan/inuse:bytes"},
	},
	{
		name:    "go_memstats_mspan_sys_bytes",
		help:    "Number of bytes used for mspan structures obtained from system. Equals to /memory/classes/metadata/mspan/inuse:bytes + /memory/classes/metadata/mspan/free:bytes.",
		sources: []string{"/memory/classes/metadata/mspan/inuse:bytes", "/memory/classes/metadata/mspan/free:bytes"},
	},
	{
		name:    "go_memstats_mcache_inuse_bytes",
		help:    "Number of bytes in use by mcache structures. Equals to /memory/classes/metadata/mcache/inuse:bytes.",
		sources: []string{"/memory/classes/metadata/mcache/inuse:bytes"},
	},
	{
		name:    "go_memstats_mcache_sys_bytes",
		help:    "Number of bytes used for mcache structures obtained from system. Equals to /memory/classes/metadata/mcache/inuse:bytes + /memory/classes/metadata/mcache/free:bytes.",
		sources: []string{"/memory/classes/metadata/mcache/inuse:bytes", "/memory/classes/metadata/mcache/free:bytes"},
	},
	{
		name:    "go_memstats_buck_hash_sys_bytes",
		help:    "Number of bytes used by the profiling bucket hash table. Equals to /memory/classes/profiling/buckets:bytes.",
		sources: []string{"/memory/classes/profiling/buckets:bytes"},
	},
	{
		name:    "go_memstats_gc_sys_bytes",
		help:    "Number of bytes used for garbage collection system metadata. Equals to /memory/classes/metadata/other:bytes.",
		sources: []string{"/memory/classes/metadata/other:bytes"},
	},
	{
		name:    "go_memstats_other_sys_bytes",
		help:    "Number of bytes used for other system allocations. Equals to /memory/classes/other:bytes.",
		sources: []string{"/memory/classes/other:bytes"},
	},
	{
		name:    "go_memstats_next_gc_bytes",
		help:    "Number of heap bytes when next garbage collection will take place. Equals to /gc/heap/goal:bytes.",
		sources: []string{"/gc/heap/goal:bytes"},
	},
}

// goMemStat is a go_memstats_ metric, the sum of the samples at sources.
type goMemStat struct {
	counter *notch.Counter
	gauge   *notch.Gauge
	sources []int
}

// newGoMemStats returns the go_memstats_ metrics, whose series p sets
// when it registers, and samples with a sample appended for each runtime
// metric they need that isn't there yet.
func newGoMemStats(p *plan, samples []rtmetrics.Sample) ([]goMemStat, []rtmetrics.Sample) {
	ms := make([]goMemStat, len(goMemStatDefs))
	for i, def := range goMemStatDefs {
		m := &ms[i]
		for _, name := range def.sources {
			j := sampleIndex(samples, name)
			if j < 0 {
				j = len(samples)
				samples = append(samples, rtmetrics.Sample{Name: name})
			}
			m.sources = append(m.sources, j)
		}
		if def.counter {
			p.counter(&m.counter, def.name, def.help)
		} else {
			p.gauge(&m.gauge, def.name, def.help)
		}
	}
	return ms, samples
}

// sampleIndex returns the index of the sample of the runtime metric name
// in samples, or -1.
func sampleIndex(samples []rtmetrics.Sample, name string) int {
	return slices.IndexFunc(samples, func(s rtmetrics.Sample) bool { return s.Name == name })
}

// update sets m from samples, read by runtime/metrics.Read. A runtime
// metric the runtime doesn't have counts as 0.
func (m *goMemStat) update(samples []rtmetrics.Sample) {
	var v uint64
	for _, i := range m.sources {
		if s := samples[i].Value; s.Kind() == rtmetrics.KindUint64 {
			v += s.Uint64()
		}
	}
	if m.counter != nil {
		link.SetCounter(m.counter, v)
	} else {
		m.gauge.Set(float64(v))
	}
}
