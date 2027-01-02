// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package collectors

import (
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// Help texts of the process metrics, the same as the Prometheus clients.
const (
	helpProcessCPU      = "Total user and system CPU time spent in seconds."
	helpProcessOpenFds  = "Number of open file descriptors."
	helpProcessMaxFds   = "Maximum number of open file descriptors."
	helpProcessVirtual  = "Virtual memory size in bytes."
	helpProcessVirtMax  = "Maximum amount of virtual memory available in bytes."
	helpProcessResident = "Resident memory size in bytes."
	helpProcessStart    = "Start time of the process since unix epoch in seconds."
)

// processFields is a set of the values a processReader reads.
type processFields uint8

const (
	processCPU     processFields = 1 << iota // process_cpu_seconds_total
	processMemory                            // the virtual and resident memory sizes
	processOpenFds                           // process_open_fds
	processMaxFds                            // process_max_fds
	processVirtMax                           // process_virtual_memory_max_bytes
	processAll     = 1<<iota - 1
)

// processSample holds the values of a read.
type processSample struct {
	cpu               float64 // seconds
	virtual, resident float64 // bytes
	openFds, maxFds   float64
	virtMax           float64 // bytes
}

// processCollector mirrors the values its processReader, which each
// system implements, reads. A value isn't registered if it can't be read
// when the collector is.
type processCollector struct {
	r       processReader
	has     processFields
	initial processSample
	primed  bool

	cpu                      *notch.FloatCounter
	virtual, resident        *notch.Gauge
	openFds, maxFds, virtMax *notch.Gauge
	readErrors               *notch.CounterVec
}

func registerProcess(register link.Registrar) (update func(), err error) {
	c := &processCollector{r: newProcessReader()}
	c.has = c.r.read(&c.initial, processAll)
	c.primed = true
	// The counters start when the process did.
	start, fromSystem := processStartTime()
	p := plan{start: start}
	var startGauge *notch.Gauge
	if fromSystem {
		p.gauge(&startGauge, "process_start_time_seconds", helpProcessStart)
	}
	if c.has&processCPU != 0 {
		p.floatCounter(&c.cpu, "process_cpu_seconds_total", helpProcessCPU)
	}
	if c.has&processMemory != 0 {
		p.gauge(&c.virtual, "process_virtual_memory_bytes", helpProcessVirtual)
		p.gauge(&c.resident, "process_resident_memory_bytes", helpProcessResident)
	}
	if c.has&processOpenFds != 0 {
		p.gauge(&c.openFds, "process_open_fds", helpProcessOpenFds)
	}
	if c.has&processMaxFds != 0 {
		p.gauge(&c.maxFds, "process_max_fds", helpProcessMaxFds)
	}
	if c.has&processVirtMax != 0 {
		p.gauge(&c.virtMax, "process_virtual_memory_max_bytes", helpProcessVirtMax)
	}
	if len(p.metrics) == 0 {
		return nil, fmt.Errorf("notch: process collector on %s: no process metrics readable: %w", runtime.GOOS, errors.ErrUnsupported)
	}
	p.readErrors(&c.readErrors)
	if err := p.register(register); err != nil {
		return nil, err
	}
	if startGauge != nil {
		startGauge.Set(startSeconds(start))
	}
	return c.update, nil
}

func (c *processCollector) update() {
	var s processSample
	var got processFields
	if c.primed {
		c.primed = false
		s = c.initial
		got = c.has
	} else {
		got = c.r.read(&s, c.has) & c.has
	}
	if c.has&processCPU != 0 && got&processCPU == 0 {
		c.readErrors.With("process", "cpu").Inc()
	}
	if c.has&processMemory != 0 && got&processMemory == 0 {
		c.readErrors.With("process", "memory").Inc()
	}
	if c.has&processOpenFds != 0 && got&processOpenFds == 0 {
		c.readErrors.With("process", "fds").Inc()
	}
	if c.has&(processMaxFds|processVirtMax) != 0 && got&(processMaxFds|processVirtMax) != c.has&(processMaxFds|processVirtMax) {
		c.readErrors.With("process", "rlimits").Inc()
	}
	if got&processCPU != 0 {
		link.SetFloatCounter(c.cpu, s.cpu)
	}
	if got&processMemory != 0 {
		c.virtual.Set(s.virtual)
		c.resident.Set(s.resident)
	}
	if got&processOpenFds != 0 {
		c.openFds.Set(s.openFds)
	}
	if got&processMaxFds != 0 {
		c.maxFds.Set(s.maxFds)
	}
	if got&processVirtMax != 0 {
		c.virtMax.Set(s.virtMax)
	}
}

// startSeconds returns t, a process start in whole microseconds, as the
// float64 nearest to it in seconds, which a parser also reads from the
// counters' _created samples. Unix microseconds are exact in a float64
// until 2255, so the division rounds once.
func startSeconds(t time.Time) float64 {
	return float64(t.UnixMicro()) / 1e6
}
