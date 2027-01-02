// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package collectors registers metrics about the Go runtime, the process,
// its cgroup, the binary's build, database/sql connection pools and the
// registry itself in a notch.Scope:
//
//	reg := notch.NewRegistry()
//	if err := collectors.RegisterGo(reg.Scope()); err != nil {
//		return err
//	}
//	removeDB, err := collectors.RegisterDB(reg.Scope().Tagged(notch.Labels{"db_name": "main"}), db)
//	if err != nil {
//		return err
//	}
//	defer removeDB()
//
// A collector reads its source when it's registered and at the start of
// every scrape (the build information only when it's registered), and
// doesn't run in the background. Scrapes leave its metrics out until it
// has read its source once. It registers its metrics all at once: if one
// of them conflicts with a metric already registered, none of them is, and
// the error wraps notch.ErrConflict. Registering a collector again in
// the same scope does nothing, except that registering another *sql.DB or
// a different RegisterGoRuntimeMetrics name set in a scope that already
// has one is an ErrConflict. RegisterDB returns a function
// that removes its collector and series, for a pool closed before the
// program ends. A nil scope, or a nil *sql.DB for RegisterDB, is an error
// wrapping notch.ErrInvalid. On a scope from notch.NewDiscard, the
// Register functions, given valid arguments, return nil without reading or
// registering anything.
//
// Process and cgroup metrics are collected on Linux. Elsewhere
// RegisterProcess and RegisterCgroup return an error wrapping
// errors.ErrUnsupported, as RegisterCgroup also does on Linux without a
// cgroup v2 hierarchy; RegisterDefaults skips unsupported collectors
// automatically.
//
// The counters and histograms of the Go runtime and process collectors
// count from before they're registered, so their start time, which their
// _created samples and the otlp package send, is when the process started:
// on Linux, the time process_start_time_seconds reports
// (their _created samples have exactly its value), and elsewhere, where it
// isn't reported, when this package was initialized, shortly after. The
// cgroup counters have no start time, so no _created samples, created
// timestamps or OpenMetrics 2.0 and OTLP start times: a cgroup may be
// older than the process, when it ran other processes before, but its
// creation time isn't known, and claiming a later start would make a rate
// spike from the whole total. The database/sql counters have no start
// time either, since when the pool was opened isn't known.
//
// The metrics whose names end with _seconds or _bytes, before _total for
// counters, have that unit (see notch.WithUnit), which the otlp package
// sends.
//
// The Go runtime, process, build information and database/sql metrics
// have the names the Prometheus Go client gives them. RegisterGo registers
// the client's default Go metrics but go_memstats_alloc_bytes and the
// go_gc_duration_seconds summary (see RegisterGo), so dashboards built for
// those defaults work but for the panels that use these two.
// RegisterGoRuntimeMetrics adds the other runtime metrics (all of them, or
// only the named ones), with the names the client's MetricsAll option gives
// them. Their help texts are the
// runtime's descriptions, to which the client adds the runtime metric's
// name. The byte histograms, go_gc_heap_allocs_by_size_bytes and
// go_gc_heap_frees_by_size_bytes, have the client's buckets, with the same
// le labels, but the time histograms, such as go_sched_latencies_seconds,
// don't: the client keeps 7 or so of the runtime's bucket edges, about ten
// times apart from 64ns, and counts everything above about 0.1s in +Inf,
// where RegisterGoRuntimeMetrics keeps 30, each at least twice the one
// before, from 64ns to about 34s. Over OTLP, Prometheus' default
// translation strategy, UnderscoreEscapingWithSuffixes, drops the total
// words inside a counter's name, so five of those runtime counters arrive
// renamed:
//
//	go_cpu_classes_gc_total_cpu_seconds_total       go_cpu_classes_gc_cpu_seconds_total
//	go_cpu_classes_scavenge_total_cpu_seconds_total go_cpu_classes_scavenge_cpu_seconds_total
//	go_cpu_classes_total_cpu_seconds_total          go_cpu_classes_cpu_seconds_total
//	go_gc_cycles_total_gc_cycles_total              go_gc_cycles_gc_cycles_total
//	go_sync_mutex_wait_total_seconds_total          go_sync_mutex_wait_seconds_total
//
// A later Go release may add runtime counters whose path has a total
// element, which arrive renamed too. Prometheus' other strategies
// (NoUTF8EscapingWithSuffixes, UnderscoreEscapingWithoutSuffixes and
// NoTranslation) keep them, and the other names stay as they are with
// every strategy.
package collectors
