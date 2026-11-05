// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"runtime"
	"runtime/debug"
	rtmetrics "runtime/metrics"
	"slices"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// clientGolangGoMetrics are the metrics of the Prometheus Go client's Go
// collector besides the runtime ones, with their types and help texts: a
// copy of newBaseGoCollector and goRuntimeMemStats in its go_collector.go
// (v1.25.0).
var clientGolangGoMetrics = []struct {
	name, typ, help string
}{
	{"go_goroutines", "gauge", "Number of goroutines that currently exist."},
	{"go_threads", "gauge", "Number of OS threads created."},
	{"go_gc_duration_seconds", "summary", "A summary of the wall-time pause (stop-the-world) duration in garbage collection cycles."},
	{"go_memstats_last_gc_time_seconds", "gauge", "Number of seconds since 1970 of last garbage collection."},
	{"go_info", "gauge", "Information about the Go environment."},
	{"go_memstats_alloc_bytes", "gauge", "Number of bytes allocated in heap and currently in use. Equals to /memory/classes/heap/objects:bytes."},
	{"go_memstats_alloc_bytes_total", "counter", "Total number of bytes allocated in heap until now, even if released already. Equals to /gc/heap/allocs:bytes."},
	{"go_memstats_sys_bytes", "gauge", "Number of bytes obtained from system. Equals to /memory/classes/total:byte."},
	{"go_memstats_mallocs_total", "counter", "Total number of heap objects allocated, both live and gc-ed. Semantically a counter version for go_memstats_heap_objects gauge. Equals to /gc/heap/allocs:objects + /gc/heap/tiny/allocs:objects."},
	{"go_memstats_frees_total", "counter", "Total number of heap objects frees. Equals to /gc/heap/frees:objects + /gc/heap/tiny/allocs:objects."},
	{"go_memstats_heap_alloc_bytes", "gauge", "Number of heap bytes allocated and currently in use, same as go_memstats_alloc_bytes. Equals to /memory/classes/heap/objects:bytes."},
	{"go_memstats_heap_sys_bytes", "gauge", "Number of heap bytes obtained from system. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes + /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes."},
	{"go_memstats_heap_idle_bytes", "gauge", "Number of heap bytes waiting to be used. Equals to /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes."},
	{"go_memstats_heap_inuse_bytes", "gauge", "Number of heap bytes that are in use. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes"},
	{"go_memstats_heap_released_bytes", "gauge", "Number of heap bytes released to OS. Equals to /memory/classes/heap/released:bytes."},
	{"go_memstats_heap_objects", "gauge", "Number of currently allocated objects. Equals to /gc/heap/objects:objects."},
	{"go_memstats_stack_inuse_bytes", "gauge", "Number of bytes obtained from system for stack allocator in non-CGO environments. Equals to /memory/classes/heap/stacks:bytes."},
	{"go_memstats_stack_sys_bytes", "gauge", "Number of bytes obtained from system for stack allocator. Equals to /memory/classes/heap/stacks:bytes + /memory/classes/os-stacks:bytes."},
	{"go_memstats_mspan_inuse_bytes", "gauge", "Number of bytes in use by mspan structures. Equals to /memory/classes/metadata/mspan/inuse:bytes."},
	{"go_memstats_mspan_sys_bytes", "gauge", "Number of bytes used for mspan structures obtained from system. Equals to /memory/classes/metadata/mspan/inuse:bytes + /memory/classes/metadata/mspan/free:bytes."},
	{"go_memstats_mcache_inuse_bytes", "gauge", "Number of bytes in use by mcache structures. Equals to /memory/classes/metadata/mcache/inuse:bytes."},
	{"go_memstats_mcache_sys_bytes", "gauge", "Number of bytes used for mcache structures obtained from system. Equals to /memory/classes/metadata/mcache/inuse:bytes + /memory/classes/metadata/mcache/free:bytes."},
	{"go_memstats_buck_hash_sys_bytes", "gauge", "Number of bytes used by the profiling bucket hash table. Equals to /memory/classes/profiling/buckets:bytes."},
	{"go_memstats_gc_sys_bytes", "gauge", "Number of bytes used for garbage collection system metadata. Equals to /memory/classes/metadata/other:bytes."},
	{"go_memstats_other_sys_bytes", "gauge", "Number of bytes used for other system allocations. Equals to /memory/classes/other:bytes."},
	{"go_memstats_next_gc_bytes", "gauge", "Number of heap bytes when next garbage collection will take place. Equals to /gc/heap/goal:bytes."},
}

// clientGolangMemStats computes the go_memstats_ values from the values
// of runtime metrics, as memStatsFromRM in the Prometheus Go client's
// go_collector_latest.go (v1.25.0) computes runtime.MemStats from them.
func clientGolangMemStats(rm func(name string) uint64) map[string]uint64 {
	tinyAllocs := rm("/gc/heap/tiny/allocs:objects")
	heapAlloc := rm("/memory/classes/heap/objects:bytes")
	heapInuse := heapAlloc + rm("/memory/classes/heap/unused:bytes")
	heapReleased := rm("/memory/classes/heap/released:bytes")
	heapIdle := heapReleased + rm("/memory/classes/heap/free:bytes")
	stackInuse := rm("/memory/classes/heap/stacks:bytes")
	mspanInuse := rm("/memory/classes/metadata/mspan/inuse:bytes")
	mcacheInuse := rm("/memory/classes/metadata/mcache/inuse:bytes")
	return map[string]uint64{
		"go_memstats_alloc_bytes":         heapAlloc,
		"go_memstats_alloc_bytes_total":   rm("/gc/heap/allocs:bytes"),
		"go_memstats_sys_bytes":           rm("/memory/classes/total:bytes"),
		"go_memstats_mallocs_total":       rm("/gc/heap/allocs:objects") + tinyAllocs,
		"go_memstats_frees_total":         rm("/gc/heap/frees:objects") + tinyAllocs,
		"go_memstats_heap_alloc_bytes":    heapAlloc,
		"go_memstats_heap_sys_bytes":      heapInuse + heapIdle,
		"go_memstats_heap_idle_bytes":     heapIdle,
		"go_memstats_heap_inuse_bytes":    heapInuse,
		"go_memstats_heap_released_bytes": heapReleased,
		"go_memstats_heap_objects":        rm("/gc/heap/objects:objects"),
		"go_memstats_stack_inuse_bytes":   stackInuse,
		"go_memstats_stack_sys_bytes":     stackInuse + rm("/memory/classes/os-stacks:bytes"),
		"go_memstats_mspan_inuse_bytes":   mspanInuse,
		"go_memstats_mspan_sys_bytes":     mspanInuse + rm("/memory/classes/metadata/mspan/free:bytes"),
		"go_memstats_mcache_inuse_bytes":  mcacheInuse,
		"go_memstats_mcache_sys_bytes":    mcacheInuse + rm("/memory/classes/metadata/mcache/free:bytes"),
		"go_memstats_buck_hash_sys_bytes": rm("/memory/classes/profiling/buckets:bytes"),
		"go_memstats_gc_sys_bytes":        rm("/memory/classes/metadata/other:bytes"),
		"go_memstats_other_sys_bytes":     rm("/memory/classes/other:bytes"),
		"go_memstats_next_gc_bytes":       rm("/gc/heap/goal:bytes"),
	}
}

// goLeftOut are the Prometheus Go client's metrics the Go runtime
// collector leaves out.
var goLeftOut = map[string]bool{
	"go_memstats_alloc_bytes": true,
	"go_gc_duration_seconds":  true,
}

// TestGoMemStats checks that the go_memstats_ metrics add up the runtime
// metrics of a read as the Prometheus Go client computes them, and are
// consistent with each other.
func TestGoMemStats(t *testing.T) {
	var p plan
	ms, samples := newGoMemStats(&p, nil)
	r := notch.NewRegistry()
	if _, err := link.AddCollector(r.Scope(), "memstats", nil, func(register link.Registrar) (func(), error) {
		return nil, p.register(register)
	}); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	rtmetrics.Read(samples)
	for i := range ms {
		ms[i].update(samples)
	}
	want := clientGolangMemStats(func(name string) uint64 {
		if i := sampleIndex(samples, name); i >= 0 && samples[i].Value.Kind() == rtmetrics.KindUint64 {
			return samples[i].Value.Uint64()
		}
		return 0
	})
	s := scrapeSamples(t, r)
	got := make(map[string]float64)
	for name, w := range want {
		if goLeftOut[name] {
			continue
		}
		got[name] = s.value(t, name)
		if got[name] != float64(w) {
			t.Errorf("%s = %v, want %d", name, got[name], w)
		}
	}

	// The runtime's own invariants, between the metrics whose runtime
	// metrics the running release has all of; the client's sums follow
	// from the equalities above.
	rm := runtimeMetrics()
	sourced := func(names ...string) bool {
		for _, def := range goMemStatDefs {
			if !slices.Contains(names, def.name) {
				continue
			}
			for _, src := range def.sources {
				if _, ok := rm[src]; !ok {
					t.Logf("%s: the runtime has no %s", def.name, src)
					return false
				}
			}
		}
		return true
	}
	for _, pair := range [][2]string{
		{"go_memstats_mallocs_total", "go_memstats_frees_total"},
		{"go_memstats_alloc_bytes_total", "go_memstats_heap_alloc_bytes"},
	} {
		if sourced(pair[:]...) && got[pair[0]] < got[pair[1]] {
			t.Errorf("%s %v < %s %v", pair[0], got[pair[0]], pair[1], got[pair[1]])
		}
	}
	parts := []string{"heap_sys", "stack_sys", "mspan_sys", "mcache_sys", "buck_hash_sys", "gc_sys", "other_sys"}
	for i, p := range parts {
		parts[i] = "go_memstats_" + p + "_bytes"
	}
	if sourced(append(parts, "go_memstats_sys_bytes")...) {
		var sys float64
		for _, name := range parts {
			sys += got[name]
		}
		if got["go_memstats_sys_bytes"] < sys || sys == 0 {
			t.Errorf("sys %v < %v, the sum of its parts", got["go_memstats_sys_bytes"], sys)
		}
	}
	for _, name := range []string{"go_memstats_heap_objects", "go_memstats_mallocs_total", "go_memstats_next_gc_bytes"} {
		if sourced(name) && got[name] == 0 {
			t.Errorf("%s = 0", name)
		}
	}
}

// TestGoCollectorLastGC checks go_memstats_last_gc_time_seconds: 0 before
// any garbage collection, and the time of the last one after.
func TestGoCollectorLastGC(t *testing.T) {
	seconds := func(tm time.Time) float64 { return float64(tm.UnixNano()) / 1e9 }
	r := notch.NewRegistry()
	if err := RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	var st debug.GCStats
	debug.ReadGCStats(&st)
	last := scrapeSamples(t, r).value(t, "go_memstats_last_gc_time_seconds")
	// A collection may end between the read and the scrape.
	if cycles := st.NumGC; cycles == 0 && last != 0 && last < seconds(before) {
		t.Errorf("last GC at %v before any", last)
	} else if cycles > 0 && (last < seconds(processStart())-60 || last > seconds(time.Now())) {
		t.Errorf("last GC at %v after %v cycles, process started at %v", last, cycles, seconds(processStart()))
	}

	for range 2 {
		start := time.Now()
		runtime.GC()
		last := scrapeSamples(t, r).value(t, "go_memstats_last_gc_time_seconds")
		if end := time.Now(); last < seconds(start)-0.001 || last > seconds(end)+0.001 {
			t.Errorf("last GC at %.6f, want between %.6f and %.6f", last, seconds(start), seconds(end))
		}
	}
}
