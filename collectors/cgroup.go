// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// RegisterCgroup registers metrics about the cgroup v2 the process is in,
// on Linux, from the files of its cgroup directory:
//
//   - cpu.stat: cgroup_cpu_usage_seconds_total, cgroup_cpu_periods_total,
//     cgroup_cpu_throttled_periods_total and
//     cgroup_cpu_throttled_seconds_total;
//   - cpu.max: cgroup_cpu_limit_cores, the CPU quota divided by its period;
//   - memory.max and memory.current: cgroup_memory_limit_bytes and
//     cgroup_memory_usage_bytes, which includes the page cache;
//   - memory.current and memory.stat: cgroup_memory_working_set_bytes, the
//     usage without inactive_file, the page cache that can be reclaimed
//     first (what the Kubernetes kubelet calls the working set and evicts
//     pods on);
//   - memory.events: cgroup_memory_oom_kills_total, the processes of the
//     cgroup and its descendants killed by the OOM killer;
//   - cpu.pressure, memory.pressure and io.pressure, the pressure stall
//     information: cgroup_pressure_<cpu|memory|io>_waiting_seconds_total,
//     the time some tasks were stalled on the resource, and
//     cgroup_pressure_<cpu|memory|io>_stalled_seconds_total, the time all
//     non-idle tasks were.
//
// A cgroup's limits apply to its descendants too, so the limits are the
// lowest of the cgroup's and its ancestors' (up to the root of the cgroup2
// mount), as the Go runtime finds the CPU limit it sets GOMAXPROCS from:
// a cgroup without limits of its own, such as a service in a limited
// systemd slice, or the cgroup a container's init moves its processes
// into, reports those of its ancestors. Limits of +Inf mean unlimited.
// Only the metrics whose files exist and parse when the collector is
// registered are registered: the root cgroup has no limits, and the
// throttling and pressure files depend on the enabled controllers and the
// kernel. A value that can't be read during a scrape keeps its previous
// value. Each scrape opens the files again.
//
// The counters have no start time, like those of RegisterDB: the
// cgroup's totals may predate the process, and when the cgroup was
// created isn't known. So they have no _created samples or created
// timestamps in scrapes, and no start time in OpenMetrics 2.0 or OTLP.
//
// The cgroup is the one the process is in when the collector is
// registered, found from /proc/self/cgroup and /proc/self/mountinfo. cgroup
// v1 isn't supported: without a cgroup v2 hierarchy, with a cgroup path
// outside the cgroup namespace (containing ".."), or on another system
// than Linux, it returns an error wrapping errors.ErrUnsupported.
// Registering the collector again in the same scope does nothing.
func RegisterCgroup(s *notch.Scope) error {
	_, err := link.AddCollector(s, "cgroup", nil, registerCgroup)
	return err
}

// cgroupCollector mirrors the files of a cgroup v2 directory. A nil metric
// wasn't registered.
type cgroupCollector struct {
	buf []byte

	cpuStat, memoryCurrent, memoryStat, memoryEvents string
	// cpuMax and memoryMax are the limit files of the cgroup and of its
	// ancestors that have them.
	cpuMax, memoryMax []string

	cpuUsage, cpuThrottled          *notch.FloatCounter
	cpuPeriods, cpuThrottledPeriods *notch.Counter
	cpuLimit, memoryLimit           *notch.Gauge
	memoryUsage, memoryWorkingSet   *notch.Gauge
	oomKills                        *notch.Counter
	pressure                        []cgroupPressure
	readErrors                      *notch.CounterVec

	primed  bool
	initial cgroupInitial
}

type cgroupInitial struct {
	cpuStatOK        bool
	cpuUsage         uint64
	hasCPUUsage      bool
	cpuPeriods       uint64
	hasCPUPeriods    bool
	cpuThrottledPrds uint64
	hasCPUThrotPrds  bool
	cpuThrottled     uint64
	hasCPUThrottled  bool
	cpuLimit         float64
	hasCPULimit      bool
	cpuLimitErr      bool
	memoryLimit      float64
	hasMemoryLimit   bool
	memoryLimitErr   bool
	memoryUsage      uint64
	hasMemoryUsage   bool
	memoryWorkingSet uint64
	hasWorkingSet    bool
	oomKills         uint64
	hasOOMKills      bool
	pressureValues   [3]pressure
	pressureReadOK   [3]bool
}

// cgroupPressure mirrors a pressure stall information file.
type cgroupPressure struct {
	name             string
	file             string
	waiting, stalled *notch.FloatCounter
}

type limitState uint8

const (
	limitMissing limitState = iota
	limitOK
	limitErr
)

func (c *cgroupCollector) probeLimit(file string, parse func([]byte) (float64, bool)) (float64, limitState) {
	b, err := c.readErr(file)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return 0, limitMissing
		}
		return 0, limitErr
	}
	v, ok := parse(b)
	if !ok {
		return 0, limitErr
	}
	return v, limitOK
}

// registerCgroupDir registers the metrics of the cgroup directory dir, and
// the limits of its ancestors up to root, the directory of the cgroup2
// mount it's under, with register, and returns the function that updates
// them.
func registerCgroupDir(register link.Registrar, dir, root string) (update func(), err error) {
	c := &cgroupCollector{
		cpuStat:       filepath.Join(dir, "cpu.stat"),
		memoryCurrent: filepath.Join(dir, "memory.current"),
		memoryStat:    filepath.Join(dir, "memory.stat"),
		memoryEvents:  filepath.Join(dir, "memory.events"),
		primed:        true,
	}
	for _, r := range [...]string{"cpu", "memory", "io"} {
		c.pressure = append(c.pressure, cgroupPressure{name: r, file: filepath.Join(dir, r+".pressure")})
	}
	cpuMin, cpuOK, cpuErr := math.Inf(1), false, false
	memMin, memOK, memErr := math.Inf(1), false, false
	for _, d := range cgroupDirs(dir, root) {
		cpuMax, memoryMax := filepath.Join(d, "cpu.max"), filepath.Join(d, "memory.max")
		switch v, st := c.probeLimit(cpuMax, parseCPUMax); st {
		case limitOK:
			c.cpuMax = append(c.cpuMax, cpuMax)
			cpuMin = min(cpuMin, v)
			cpuOK = true
		case limitErr:
			cpuErr = true
		}
		switch v, st := c.probeLimit(memoryMax, parseLimit); st {
		case limitOK:
			c.memoryMax = append(c.memoryMax, memoryMax)
			memMin = min(memMin, v)
			memOK = true
		case limitErr:
			memErr = true
		}
	}
	// If any existing ancestor limit file was unreadable or unparseable, do not
	// silently ignore it and report a misleadingly high/unlimited value.
	if cpuErr {
		c.cpuMax = nil
		c.initial.cpuLimitErr = true
	} else if cpuOK {
		c.initial.cpuLimit = cpuMin
		c.initial.hasCPULimit = true
	}
	if memErr {
		c.memoryMax = nil
		c.initial.memoryLimitErr = true
	} else if memOK {
		c.initial.memoryLimit = memMin
		c.initial.hasMemoryLimit = true
	}

	p := plan{noStart: true}
	if b, ok := c.read(c.cpuStat); ok {
		c.initial.cpuStatOK = true
		if v, ok := keyedValue(b, "usage_usec"); ok {
			c.initial.cpuUsage, c.initial.hasCPUUsage = v, true
			p.floatCounter(&c.cpuUsage, "cgroup_cpu_usage_seconds_total", "Total CPU time consumed by the cgroup's tasks, in seconds.")
		}
		if v, ok := keyedValue(b, "nr_periods"); ok {
			c.initial.cpuPeriods, c.initial.hasCPUPeriods = v, true
			p.counter(&c.cpuPeriods, "cgroup_cpu_periods_total", "Number of enforcement periods of the cgroup's CPU limit that have elapsed.")
		}
		if v, ok := keyedValue(b, "nr_throttled"); ok {
			c.initial.cpuThrottledPrds, c.initial.hasCPUThrotPrds = v, true
			p.counter(&c.cpuThrottledPeriods, "cgroup_cpu_throttled_periods_total", "Number of enforcement periods in which the cgroup's tasks were throttled.")
		}
		if v, ok := keyedValue(b, "throttled_usec"); ok {
			c.initial.cpuThrottled, c.initial.hasCPUThrottled = v, true
			p.floatCounter(&c.cpuThrottled, "cgroup_cpu_throttled_seconds_total", "Total time the cgroup's tasks were throttled, in seconds.")
		}
	}
	if len(c.cpuMax) > 0 {
		p.gauge(&c.cpuLimit, "cgroup_cpu_limit_cores", "CPU limit of the cgroup in cores, +Inf if unlimited.")
	}
	if len(c.memoryMax) > 0 {
		p.gauge(&c.memoryLimit, "cgroup_memory_limit_bytes", "Memory limit of the cgroup in bytes, +Inf if unlimited.")
	}
	if b, ok := c.read(c.memoryCurrent); ok {
		if usage, ok := parseUint(bytes.TrimSpace(b)); ok {
			c.initial.memoryUsage, c.initial.hasMemoryUsage = usage, true
			p.gauge(&c.memoryUsage, "cgroup_memory_usage_bytes", "Memory used by the cgroup's tasks in bytes, including the page cache.")
			if b, ok := c.read(c.memoryStat); ok {
				if inactive, ok := keyedValue(b, "inactive_file"); ok {
					c.initial.memoryWorkingSet = usage - min(inactive, usage)
					c.initial.hasWorkingSet = true
					p.gauge(&c.memoryWorkingSet, "cgroup_memory_working_set_bytes", "Memory used by the cgroup's tasks in bytes, without the inactive page cache.")
				}
			}
		}
	}
	if b, ok := c.read(c.memoryEvents); ok {
		if v, ok := keyedValue(b, "oom_kill"); ok {
			c.initial.oomKills, c.initial.hasOOMKills = v, true
			p.counter(&c.oomKills, "cgroup_memory_oom_kills_total", "Number of processes in the cgroup killed by the OOM killer.")
		}
	}
	for i, r := range [...]struct{ name, desc string }{{"cpu", "CPU"}, {"memory", "memory"}, {"io", "I/O"}} {
		cp := &c.pressure[i]
		b, ok := c.read(cp.file)
		if !ok {
			continue
		}
		psi := parsePressure(b)
		c.initial.pressureValues[i] = psi
		c.initial.pressureReadOK[i] = true
		if psi.hasSome {
			p.floatCounter(&cp.waiting, "cgroup_pressure_"+r.name+"_waiting_seconds_total",
				"Total time in which some of the cgroup's tasks were stalled on "+r.desc+", in seconds.")
		}
		if psi.hasFull {
			p.floatCounter(&cp.stalled, "cgroup_pressure_"+r.name+"_stalled_seconds_total",
				"Total time in which all of the cgroup's non-idle tasks were stalled on "+r.desc+" at once, in seconds.")
		}
	}
	if len(p.metrics) == 0 {
		return nil, fmt.Errorf("notch: cgroup collector: no cgroup v2 file readable in %s: %w", dir, errors.ErrUnsupported)
	}
	p.readErrors(&c.readErrors)
	if err := p.register(register); err != nil {
		return nil, err
	}
	return c.update, nil
}

// read reads the file at path into the collector's buffer.
func (c *cgroupCollector) read(path string) ([]byte, bool) {
	b, err := c.readErr(path)
	return b, err == nil
}

func (c *cgroupCollector) readErr(path string) ([]byte, error) {
	var err error
	c.buf, err = readFile(path, c.buf)
	return c.buf, err
}

// readLimit returns the lowest of the limits that parse reads from files,
// and false if files is empty or any file can't be read or parsed.
func (c *cgroupCollector) readLimit(files []string, parse func([]byte) (float64, bool)) (limit float64, ok bool) {
	if len(files) == 0 {
		return 0, false
	}
	limit = math.Inf(1)
	for _, f := range files {
		b, read := c.read(f)
		if !read {
			return 0, false
		}
		v, parsed := parse(b)
		if !parsed {
			return 0, false
		}
		limit = min(limit, v)
	}
	return limit, true
}

func (c *cgroupCollector) update() {
	if c.primed {
		c.primed = false
		c.applyInitial()
		return
	}
	if c.cpuUsage != nil || c.cpuPeriods != nil || c.cpuThrottledPeriods != nil || c.cpuThrottled != nil {
		if b, ok := c.read(c.cpuStat); ok {
			ok1 := setMicroseconds(c.cpuUsage, b, "usage_usec")
			ok2 := setCount(c.cpuPeriods, b, "nr_periods")
			ok3 := setCount(c.cpuThrottledPeriods, b, "nr_throttled")
			ok4 := setMicroseconds(c.cpuThrottled, b, "throttled_usec")
			if !ok1 || !ok2 || !ok3 || !ok4 {
				c.readErrors.With("cgroup", "cpu_stat").Inc()
			}
		} else {
			c.readErrors.With("cgroup", "cpu_stat").Inc()
		}
	}
	if c.cpuLimit != nil {
		if v, ok := c.readLimit(c.cpuMax, parseCPUMax); ok {
			c.cpuLimit.Set(v)
		} else {
			c.readErrors.With("cgroup", "cpu_max").Inc()
		}
	}
	if c.memoryLimit != nil {
		if v, ok := c.readLimit(c.memoryMax, parseLimit); ok {
			c.memoryLimit.Set(v)
		} else {
			c.readErrors.With("cgroup", "memory_max").Inc()
		}
	}
	if c.memoryUsage != nil {
		if b, ok := c.read(c.memoryCurrent); ok {
			if usage, ok := parseUint(bytes.TrimSpace(b)); ok {
				c.memoryUsage.Set(float64(usage))
				if c.memoryWorkingSet != nil {
					if b, ok := c.read(c.memoryStat); ok {
						if inactive, ok := keyedValue(b, "inactive_file"); ok {
							c.memoryWorkingSet.Set(float64(usage - min(inactive, usage)))
						} else {
							c.readErrors.With("cgroup", "memory_stat").Inc()
						}
					} else {
						c.readErrors.With("cgroup", "memory_stat").Inc()
					}
				}
			} else {
				c.readErrors.With("cgroup", "memory_current").Inc()
			}
		} else {
			c.readErrors.With("cgroup", "memory_current").Inc()
		}
	}
	if c.oomKills != nil {
		if b, ok := c.read(c.memoryEvents); ok {
			if !setCount(c.oomKills, b, "oom_kill") {
				c.readErrors.With("cgroup", "memory_events").Inc()
			}
		} else {
			c.readErrors.With("cgroup", "memory_events").Inc()
		}
	}
	for i := range c.pressure {
		cp := &c.pressure[i]
		if cp.waiting == nil && cp.stalled == nil {
			continue
		}
		b, ok := c.read(cp.file)
		if !ok {
			c.readErrors.With("cgroup", "pressure_"+cp.name).Inc()
			continue
		}
		psi := parsePressure(b)
		bad := false
		if cp.waiting != nil {
			if psi.hasSome {
				link.SetFloatCounter(cp.waiting, float64(psi.some)/1e6)
			} else {
				bad = true
			}
		}
		if cp.stalled != nil {
			if psi.hasFull {
				link.SetFloatCounter(cp.stalled, float64(psi.full)/1e6)
			} else {
				bad = true
			}
		}
		if bad {
			c.readErrors.With("cgroup", "pressure_"+cp.name).Inc()
		}
	}
}

func (c *cgroupCollector) applyInitial() {
	init := c.initial
	if init.cpuLimitErr {
		c.readErrors.With("cgroup", "cpu_max").Inc()
	}
	if init.memoryLimitErr {
		c.readErrors.With("cgroup", "memory_max").Inc()
	}
	if init.cpuStatOK {
		if c.cpuUsage != nil && init.hasCPUUsage {
			link.SetFloatCounter(c.cpuUsage, float64(init.cpuUsage)/1e6)
		}
		if c.cpuPeriods != nil && init.hasCPUPeriods {
			link.SetCounter(c.cpuPeriods, init.cpuPeriods)
		}
		if c.cpuThrottledPeriods != nil && init.hasCPUThrotPrds {
			link.SetCounter(c.cpuThrottledPeriods, init.cpuThrottledPrds)
		}
		if c.cpuThrottled != nil && init.hasCPUThrottled {
			link.SetFloatCounter(c.cpuThrottled, float64(init.cpuThrottled)/1e6)
		}
	}
	if c.cpuLimit != nil && init.hasCPULimit {
		c.cpuLimit.Set(init.cpuLimit)
	}
	if c.memoryLimit != nil && init.hasMemoryLimit {
		c.memoryLimit.Set(init.memoryLimit)
	}
	if c.memoryUsage != nil && init.hasMemoryUsage {
		c.memoryUsage.Set(float64(init.memoryUsage))
	}
	if c.memoryWorkingSet != nil && init.hasWorkingSet {
		c.memoryWorkingSet.Set(float64(init.memoryWorkingSet))
	}
	if c.oomKills != nil && init.hasOOMKills {
		link.SetCounter(c.oomKills, init.oomKills)
	}
	for i := range c.pressure {
		cp := &c.pressure[i]
		if !init.pressureReadOK[i] {
			continue
		}
		psi := init.pressureValues[i]
		if cp.waiting != nil && psi.hasSome {
			link.SetFloatCounter(cp.waiting, float64(psi.some)/1e6)
		}
		if cp.stalled != nil && psi.hasFull {
			link.SetFloatCounter(cp.stalled, float64(psi.full)/1e6)
		}
	}
	c.pressure = slices.DeleteFunc(c.pressure, func(cp cgroupPressure) bool {
		return cp.waiting == nil && cp.stalled == nil
	})
}

func setMicroseconds(c *notch.FloatCounter, data []byte, key string) bool {
	if c == nil {
		return true
	}
	if v, ok := keyedValue(data, key); ok {
		link.SetFloatCounter(c, float64(v)/1e6)
		return true
	}
	return false
}

func setCount(c *notch.Counter, data []byte, key string) bool {
	if c == nil {
		return true
	}
	if v, ok := keyedValue(data, key); ok {
		link.SetCounter(c, v)
		return true
	}
	return false
}

// parseCPUMax parses cpu.max, "<quota> <period>" in microseconds or
// "max <period>", into cores.
func parseCPUMax(data []byte) (float64, bool) {
	quota, period, _ := bytes.Cut(bytes.TrimSpace(data), []byte{' '})
	if string(quota) == "max" {
		return math.Inf(1), true
	}
	q, ok := parseUint(quota)
	if !ok {
		return 0, false
	}
	p, ok := parseUint(bytes.TrimSpace(period))
	if !ok || p == 0 {
		return 0, false
	}
	return float64(q) / float64(p), true
}

// parseLimit parses a limit file such as memory.max: a number, or "max".
func parseLimit(data []byte) (float64, bool) {
	data = bytes.TrimSpace(data)
	if string(data) == "max" {
		return math.Inf(1), true
	}
	v, ok := parseUint(data)
	return float64(v), ok
}

// pressure holds the totals of a pressure stall information file, in
// microseconds.
type pressure struct {
	some, full       uint64
	hasSome, hasFull bool
}

// parsePressure parses a pressure stall information file:
//
//	some avg10=0.00 avg60=0.00 avg300=0.00 total=1234
//	full avg10=0.00 avg60=0.00 avg300=0.00 total=567
//
// The full line is missing from cpu.pressure before Linux 5.13.
func parsePressure(data []byte) pressure {
	var p pressure
	for line := range bytes.Lines(data) {
		kind, rest, _ := bytes.Cut(line, []byte{' '})
		var total uint64
		found := false
		for f := range bytes.FieldsSeq(rest) {
			if v, ok := bytes.CutPrefix(f, []byte("total=")); ok {
				total, found = parseUint(v)
			}
		}
		if !found {
			continue
		}
		switch string(kind) {
		case "some":
			p.some, p.hasSome = total, true
		case "full":
			p.full, p.hasFull = total, true
		}
	}
	return p
}

// resolveCgroupDir returns the directory of the cgroup v2 described by
// /proc/self/cgroup, under the most specific matching cgroup2 mount of
// /proc/self/mountinfo, or under /sys/fs/cgroup if mountinfo lists none, and
// the directory of that mount.
func resolveCgroupDir(cgroup, mountinfo []byte) (dir, root string, err error) {
	return resolveCgroupDirWithCheck(cgroup, mountinfo, nil)
}

type cgroupCandidate struct {
	dir     string
	root    string
	rootLen int
}

func resolveCgroupDirWithCheck(cgroup, mountinfo []byte, readable func(string) bool) (dir, root string, err error) {
	p, ok := cgroupV2Path(cgroup)
	if !ok {
		return "", "", fmt.Errorf("notch: cgroup collector: no cgroup v2 hierarchy: %w", errors.ErrUnsupported)
	}
	// A process in a cgroup outside its cgroup namespace sees a path
	// starting with "..", which joining would resolve outside the mount.
	for elem := range strings.SplitSeq(p, "/") {
		if elem == ".." {
			return "", "", fmt.Errorf("notch: cgroup collector: cgroup %s is outside the cgroup namespace: %w", p, errors.ErrUnsupported)
		}
	}
	mounts := cgroup2Mounts(mountinfo)
	if len(mounts) == 0 {
		return path.Join("/sys/fs/cgroup", p), "/sys/fs/cgroup", nil
	}
	var cands []cgroupCandidate
	for _, mnt := range mounts {
		if rel, ok := cutCgroupRoot(p, mnt.root); ok {
			cands = append(cands, cgroupCandidate{
				dir:     path.Join(mnt.point, rel),
				root:    path.Clean(mnt.point),
				rootLen: len(mnt.root),
			})
		}
	}
	if len(cands) == 0 {
		return "", "", fmt.Errorf("notch: cgroup collector: cgroup %s isn't under a cgroup2 mount: %w", p, errors.ErrUnsupported)
	}
	// Rank most specific (longest) mount root first, preserving mountinfo order on ties.
	slices.SortStableFunc(cands, func(a, b cgroupCandidate) int {
		if a.rootLen > b.rootLen {
			return -1
		}
		if a.rootLen < b.rootLen {
			return 1
		}
		return 0
	})
	if readable != nil {
		for _, cand := range cands {
			if readable(cand.dir) {
				return cand.dir, cand.root, nil
			}
		}
	}
	return cands[0].dir, cands[0].root, nil
}

// cgroupDirs returns dir and the directories of its ancestors up to root,
// which contains it.
func cgroupDirs(dir, root string) []string {
	dirs := []string{dir}
	rel, err := filepath.Rel(root, dir)
	if err != nil || !filepath.IsLocal(rel) {
		return dirs
	}
	for rel != "." {
		rel = filepath.Dir(rel)
		dirs = append(dirs, filepath.Join(root, rel))
	}
	return dirs
}

// cgroupV2Path returns the path of the "0::<path>" line of
// /proc/self/cgroup, the process's cgroup in the v2 hierarchy.
func cgroupV2Path(data []byte) (string, bool) {
	for line := range bytes.Lines(data) {
		if p, ok := bytes.CutPrefix(bytes.TrimRight(line, "\n"), []byte("0::")); ok && len(p) > 0 && p[0] == '/' {
			return string(p), true
		}
	}
	return "", false
}

// cgroupMount is a cgroup2 mount: the cgroup at root is mounted at point.
type cgroupMount struct {
	root, point string
}

// cgroup2Mounts returns the cgroup2 mounts listed in /proc/self/mountinfo,
// whose lines are:
//
//	36 25 0:30 / /sys/fs/cgroup rw,nosuid shared:9 - cgroup2 cgroup2 rw
//
// The root and mount point are the fourth and fifth fields, and the file
// system type follows the "-" after a variable number of optional fields.
func cgroup2Mounts(data []byte) []cgroupMount {
	var mounts []cgroupMount
	for line := range bytes.Lines(data) {
		fields := bytes.Fields(line)
		for i := 6; i+1 < len(fields); i++ {
			if string(fields[i]) != "-" {
				continue
			}
			if string(fields[i+1]) == "cgroup2" {
				mounts = append(mounts, cgroupMount{
					root:  unescapeMountField(fields[3]),
					point: unescapeMountField(fields[4]),
				})
			}
			break
		}
	}
	return mounts
}

// unescapeMountField decodes the \ooo octal escapes mountinfo uses for
// spaces, tabs, newlines and backslashes.
func unescapeMountField(b []byte) string {
	if bytes.IndexByte(b, '\\') < 0 {
		return string(b)
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); i++ {
		if b[i] == '\\' && i+3 < len(b) && isOctal(b[i+1]) && isOctal(b[i+2]) && isOctal(b[i+3]) {
			out = append(out, (b[i+1]-'0')<<6|(b[i+2]-'0')<<3|(b[i+3]-'0'))
			i += 3
			continue
		}
		out = append(out, b[i])
	}
	return string(out)
}

func isOctal(c byte) bool {
	return c >= '0' && c <= '7'
}

// cutCgroupRoot returns p relative to the root of a mount, if the mount
// contains it.
func cutCgroupRoot(p, root string) (string, bool) {
	if root == "" || root[0] != '/' {
		return "", false
	}
	if root == "/" {
		return p, true
	}
	if p == root {
		return "/", true
	}
	if rel, ok := strings.CutPrefix(p, root); ok && len(rel) > 0 && rel[0] == '/' {
		return rel, true
	}
	return "", false
}
