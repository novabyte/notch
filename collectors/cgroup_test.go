// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

func TestParseCPUMax(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want float64
		ok   bool
	}{
		{"max 100000\n", math.Inf(1), true},
		{"max\n", math.Inf(1), true},
		{"50000 100000\n", 0.5, true},
		{"150000 100000\n", 1.5, true},
		{"200000 50000", 4, true},
		{"100000\n", 0, false},
		{"100000 0\n", 0, false},
		{"abc 100000\n", 0, false},
		{"", 0, false},
	} {
		got, ok := parseCPUMax([]byte(tt.in))
		if got != tt.want || ok != tt.ok {
			t.Errorf("parseCPUMax(%q) = %v, %v, want %v, %v", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestParseLimit(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want float64
		ok   bool
	}{
		{"max\n", math.Inf(1), true},
		{"1073741824\n", 1 << 30, true},
		{"0\n", 0, true},
		{"-1\n", 0, false},
		{"", 0, false},
	} {
		got, ok := parseLimit([]byte(tt.in))
		if got != tt.want || ok != tt.ok {
			t.Errorf("parseLimit(%q) = %v, %v, want %v, %v", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestParsePressure(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   string
		want pressure
	}{
		{
			"some and full",
			"some avg10=1.53 avg60=0.87 avg300=0.21 total=12345678\nfull avg10=0.50 avg60=0.12 avg300=0.03 total=2345678\n",
			pressure{some: 12345678, full: 2345678, hasSome: true, hasFull: true},
		},
		{
			"no full line",
			"some avg10=0.00 avg60=0.00 avg300=0.00 total=987\n",
			pressure{some: 987, hasSome: true},
		},
		{
			"no total",
			"some avg10=0.00 avg60=0.00 avg300=0.00\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=5\n",
			pressure{full: 5, hasFull: true},
		},
		{"bad total", "some avg10=0.00 total=x\n", pressure{}},
		{"empty", "", pressure{}},
	} {
		if got := parsePressure([]byte(tt.in)); got != tt.want {
			t.Errorf("%s: got %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

func TestResolveCgroupDir(t *testing.T) {
	const (
		host = "22 28 0:21 / /sys rw,nosuid,nodev,noexec,relatime shared:7 - sysfs sysfs rw\n" +
			"26 22 0:23 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:9 - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot\n" +
			"28 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw\n"
		container = "612 534 0:52 / / rw,relatime master:301 - overlay overlay rw,lowerdir=/var/lib/docker/overlay2/l/X\n" +
			"618 612 0:57 / /sys ro,nosuid,nodev,noexec,relatime - sysfs sysfs ro\n" +
			"619 618 0:30 /docker/0123abcd /sys/fs/cgroup ro,nosuid,nodev,noexec,relatime - cgroup2 cgroup rw,nsdelegate\n"
		hybrid = "30 25 0:26 / /sys/fs/cgroup ro,nosuid,nodev,noexec shared:9 - tmpfs tmpfs ro,mode=755\n" +
			"31 30 0:27 / /sys/fs/cgroup/unified rw,nosuid,nodev,noexec,relatime shared:10 - cgroup2 cgroup2 rw\n" +
			"32 30 0:28 / /sys/fs/cgroup/cpu,cpuacct rw,nosuid,nodev,noexec,relatime shared:11 - cgroup cgroup rw,cpu,cpuacct\n"
		escaped = "40 22 0:40 / /mnt/my\\040cgroups rw,relatime shared:20 master:3 propagate_from:5 - cgroup2 none rw\n"
	)
	const sys = "/sys/fs/cgroup"
	for _, tt := range []struct {
		name              string
		cgroup, mountinfo string
		dir, root         string // unsupported if empty
	}{
		{"host", "0::/system.slice/app.service\n", host, sys + "/system.slice/app.service", sys},
		{"root cgroup or cgroup namespace", "0::/\n", host, sys, sys},
		{"container without cgroup namespace", "0::/docker/0123abcd\n", container, sys, sys},
		{"container child cgroup", "0::/docker/0123abcd/worker\n", container, sys + "/worker", sys},
		{"other container", "0::/docker/0123abcdef\n", container, "", ""},
		{
			"hybrid",
			"12:cpu,cpuacct:/user.slice\n11:memory:/user.slice\n1:name=systemd:/user.slice/session-1.scope\n0::/user.slice/session-1.scope\n",
			hybrid, sys + "/unified/user.slice/session-1.scope", sys + "/unified",
		},
		{"escaped mount point", "0::/a\n", escaped, "/mnt/my cgroups/a", "/mnt/my cgroups"},
		{"no mountinfo", "0::/user.slice\n", "", sys + "/user.slice", sys},
		{"cgroup v1 only", "12:cpu,cpuacct:/user.slice\n11:memory:/user.slice\n", hybrid, "", ""},
		{"empty path", "0::\n", host, "", ""},
		{"empty", "", host, "", ""},
		{"outside the namespace", "0::/../other\n", host, "", ""},
		{"dot dot inside", "0::/a/../../b\n", host, "", ""},
		{"dot dot in a name", "0::/a..b/c\n", host, sys + "/a..b/c", sys},
	} {
		dir, root, err := resolveCgroupDir([]byte(tt.cgroup), []byte(tt.mountinfo))
		switch {
		case tt.dir == "":
			if !errors.Is(err, errors.ErrUnsupported) {
				t.Errorf("%s: got %q, %q, %v, want ErrUnsupported", tt.name, dir, root, err)
			}
		case err != nil || dir != tt.dir || root != tt.root:
			t.Errorf("%s: got %q, %q, %v, want %q, %q", tt.name, dir, root, err, tt.dir, tt.root)
		}
	}
}

func TestCgroupDirs(t *testing.T) {
	for _, tt := range []struct {
		dir, root string
		want      []string
	}{
		{"/sys/fs/cgroup/a/b", "/sys/fs/cgroup", []string{"/sys/fs/cgroup/a/b", "/sys/fs/cgroup/a", "/sys/fs/cgroup"}},
		{"/sys/fs/cgroup", "/sys/fs/cgroup", []string{"/sys/fs/cgroup"}},
		{"/a", "/", []string{"/a", "/"}},
		{"/sys/fs/cgroupx/a", "/sys/fs/cgroup", []string{"/sys/fs/cgroupx/a"}},
	} {
		want := make([]string, len(tt.want))
		for i, d := range tt.want {
			want[i] = filepath.FromSlash(d)
		}
		if got := cgroupDirs(filepath.FromSlash(tt.dir), filepath.FromSlash(tt.root)); !slices.Equal(got, want) {
			t.Errorf("cgroupDirs(%q, %q) = %q, want %q", tt.dir, tt.root, got, want)
		}
	}
}

func TestUnescapeMountField(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ in, want string }{
		{`/plain`, "/plain"},
		{`/a\040b`, "/a b"},
		{`/tab\011nl\012bs\134`, "/tab\tnl\nbs\\"},
		{`/short\04`, `/short\04`},
		{`/not\089`, `/not\089`},
	} {
		if got := unescapeMountField([]byte(tc.in)); got != tc.want {
			t.Errorf("unescapeMountField(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// collectorWriteFiles writes files, by name, in dir.
func collectorWriteFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// registerCgroupAt registers the cgroup collector in s, like
// RegisterCgroup, for the cgroup directory dir.
func registerCgroupAt(s *notch.Scope, dir string) error {
	_, err := link.AddCollector(s, "cgroup", nil, func(register link.Registrar) (func(), error) {
		return registerCgroupDir(register, dir, dir)
	})
	return err
}

// cgroupFixture returns a cgroup directory with the 9 files the cgroup
// collector reads, from which it registers all of its metrics.
func cgroupFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":        "usage_usec 2500000\nnr_periods 120\nnr_throttled 7\nthrottled_usec 350000\n",
		"cpu.max":         "150000 100000\n",
		"memory.max":      "max\n",
		"memory.current":  "104857600\n",
		"memory.stat":     "anon 52428800\ninactive_file 31457280\n",
		"memory.events":   "oom 0\noom_kill 1\n",
		"cpu.pressure":    "some avg10=0.00 avg60=0.00 avg300=0.00 total=1500000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
		"memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=250000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=125000\n",
		"io.pressure":     "some avg10=0.00 avg60=0.00 avg300=0.00 total=50000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=25000\n",
	})
	return dir
}

func TestCgroupCollector(t *testing.T) {
	dir := t.TempDir()
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":        "usage_usec 2500000\nuser_usec 2000000\nsystem_usec 500000\nnr_periods 120\nnr_throttled 7\nthrottled_usec 350000\nnr_bursts 0\nburst_usec 0\n",
		"cpu.max":         "150000 100000\n",
		"memory.max":      "max\n",
		"memory.current":  "104857600\n",
		"memory.stat":     "anon 52428800\nfile 41943040\nactive_file 10485760\ninactive_file 31457280\n",
		"memory.events":   "low 0\nhigh 0\nmax 4\noom 2\noom_kill 1\noom_group_kill 0\n",
		"cpu.pressure":    "some avg10=0.00 avg60=0.00 avg300=0.00 total=1500000\n",
		"memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=250000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=125000\n",
	})
	r := notch.NewRegistry()
	if err := registerCgroupAt(r.Scope(), dir); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().Gauge("cgroup_memory_usage_bytes", "Memory used by the cgroup's tasks in bytes, including the page cache.", notch.WithUnit("bytes")); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("application gauge colliding with cgroup collector: %v, want ErrConflict", err)
	}
	out := scrape(r)
	vals := scrapeSamples(t, r)
	for _, tc := range []struct {
		name string
		want float64
	}{
		{"cgroup_cpu_usage_seconds_total", 2.5},
		{"cgroup_cpu_periods_total", 120},
		{"cgroup_cpu_throttled_periods_total", 7},
		{"cgroup_cpu_throttled_seconds_total", 0.35},
		{"cgroup_cpu_limit_cores", 1.5},
		{"cgroup_memory_limit_bytes", math.Inf(1)},
		{"cgroup_memory_usage_bytes", 104857600},
		{"cgroup_memory_working_set_bytes", 73400320},
		{"cgroup_memory_oom_kills_total", 1},
		{"cgroup_pressure_cpu_waiting_seconds_total", 1.5},
		{"cgroup_pressure_memory_waiting_seconds_total", 0.25},
		{"cgroup_pressure_memory_stalled_seconds_total", 0.125},
	} {
		if got := vals.value(t, tc.name); got != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, got, tc.want)
		}
	}
	for _, want := range []string{
		"# TYPE cgroup_cpu_usage_seconds_total counter\n",
		"# TYPE cgroup_cpu_periods_total counter\n",
		"# TYPE cgroup_cpu_limit_cores gauge\n",
		"# TYPE cgroup_memory_usage_bytes gauge\n",
		"# TYPE cgroup_memory_working_set_bytes gauge\n",
		"# TYPE cgroup_memory_oom_kills_total counter\n",
		"# TYPE cgroup_pressure_memory_stalled_seconds_total counter\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q", want)
		}
	}
	// Missing files and lines register nothing.
	for _, unwanted := range []string{"cgroup_pressure_io_", "cgroup_pressure_cpu_stalled"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("output has %q", unwanted)
		}
	}
	checkCgroupNoStart(t, r)

	// Values follow the files; unreadable ones keep their last value. The
	// files are rewritten in place, as cgroupfs changes them.
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":      "usage_usec 3000000\nnr_periods 130\nnr_throttled 8\nthrottled_usec 400000\n",
		"cpu.max":       "max 100000\n",
		"memory.max":    "536870912\n",
		"memory.stat":   "anon 52428800\ninactive_file 209715200\n",
		"memory.events": "oom_kill 3\n",
	})
	if err := os.Remove(filepath.Join(dir, "memory.pressure")); err != nil {
		t.Fatal(err)
	}
	vals = scrapeSamples(t, r)
	for _, tc := range []struct {
		name string
		want float64
	}{
		{"cgroup_cpu_usage_seconds_total", 3},
		{"cgroup_cpu_periods_total", 130},
		{"cgroup_cpu_throttled_periods_total", 8},
		{"cgroup_cpu_throttled_seconds_total", 0.4},
		{"cgroup_cpu_limit_cores", math.Inf(1)},
		{"cgroup_memory_limit_bytes", 536870912},
		{"cgroup_memory_usage_bytes", 104857600},
		{"cgroup_memory_working_set_bytes", 0}, // inactive_file above usage
		{"cgroup_memory_oom_kills_total", 3},
		{"cgroup_pressure_memory_waiting_seconds_total", 0.25},
	} {
		if got := vals.value(t, tc.name); got != tc.want {
			t.Errorf("after an update, %s = %v, want %v", tc.name, got, tc.want)
		}
	}
	collectorWriteFiles(t, dir, map[string]string{"memory.current": "garbage\n"})
	vals = scrapeSamples(t, r)
	if got := vals.value(t, "cgroup_memory_usage_bytes"); got != 104857600 {
		t.Errorf("after garbage, cgroup_memory_usage_bytes = %v, want the last value", got)
	}
	if got := vals.value(t, `notch_collector_read_errors_total{collector="cgroup",source="memory_current"}`); got != 1 {
		t.Errorf("memory_current read errors = %v, want 1", got)
	}
	if got := vals.value(t, `notch_collector_read_errors_total{collector="cgroup",source="pressure_memory"}`); got < 1 {
		t.Errorf("pressure_memory read errors = %v, want >= 1", got)
	}
}

// checkCgroupNoStart checks that the cgroup's counters have no start time
// in OpenMetrics 1.0 with _created samples and in OpenMetrics 2.0, as
// Registry.Handler serves them.
func checkCgroupNoStart(t *testing.T, r *notch.Registry) {
	t.Helper()
	h := r.Handler(notch.WithCreatedSamples(), notch.WithFormats(notch.FormatText, notch.FormatOpenMetrics, notch.FormatProtobuf, notch.FormatOpenMetrics2))
	for _, version := range []string{"1.0.0", "2.0.0"} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set("Accept", "application/openmetrics-text; version="+version)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		body := rec.Body.String()
		if !strings.Contains(body, "\ncgroup_cpu_usage_seconds_total ") {
			t.Fatalf("OpenMetrics %s: no cgroup_cpu_usage_seconds_total:\n%s", version, body)
		}
		for line := range strings.Lines(body) {
			if strings.HasPrefix(line, "cgroup_") && (strings.Contains(line, "_created") || strings.Contains(line, " st@")) {
				t.Errorf("OpenMetrics %s: %q, want no start", version, line)
			}
		}
	}
}

// TestCgroupCollectorAncestors checks that the limits are the lowest of the
// cgroup's and its ancestors' up to the mount, such as those of a systemd
// slice above a service without limits of its own, and that a cgroup
// without a limit file has its ancestors'.
func TestCgroupCollectorAncestors(t *testing.T) {
	// The root cgroup, the mount, has no limit files.
	root := t.TempDir()
	slice := filepath.Join(root, "app.slice")
	leaf := filepath.Join(slice, "app.service")
	if err := os.MkdirAll(leaf, 0o755); err != nil {
		t.Fatal(err)
	}
	collectorWriteFiles(t, slice, map[string]string{"cpu.max": "200000 100000\n", "memory.max": "1073741824\n"})
	collectorWriteFiles(t, leaf, map[string]string{"cpu.max": "max 100000\n", "memory.current": "104857600\n"})
	r := notch.NewRegistry()
	if _, err := link.AddCollector(r.Scope(), "cgroup", nil, func(register link.Registrar) (func(), error) {
		return registerCgroupDir(register, leaf, root)
	}); err != nil {
		t.Fatal(err)
	}
	check := func(cores, bytes float64) {
		t.Helper()
		vals := scrapeSamples(t, r)
		if got := vals.value(t, "cgroup_cpu_limit_cores"); got != cores {
			t.Errorf("cgroup_cpu_limit_cores = %v, want %v", got, cores)
		}
		if got := vals.value(t, "cgroup_memory_limit_bytes"); got != bytes {
			t.Errorf("cgroup_memory_limit_bytes = %v, want %v", got, bytes)
		}
	}
	check(2, 1<<30)
	// A lower limit of the cgroup's own wins, and a parent without one
	// leaves it.
	collectorWriteFiles(t, leaf, map[string]string{"cpu.max": "50000 100000\n"})
	collectorWriteFiles(t, slice, map[string]string{"memory.max": "max\n"})
	check(0.5, math.Inf(1))
	// Restoring the slice's limit and losing access to it must keep the
	// previous limit rather than falling back to the leaf's unlimited value.
	collectorWriteFiles(t, leaf, map[string]string{"cpu.max": "max 100000\n"})
	check(2, math.Inf(1))
	if err := os.Remove(filepath.Join(slice, "cpu.max")); err != nil {
		t.Fatal(err)
	}
	check(2, math.Inf(1))
}

func TestCgroupMountSpecificityAndEmptyRoot(t *testing.T) {
	mountinfo := "26 22 0:23 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n" +
		"27 22 0:24 /docker/abc /mnt/specific rw - cgroup2 cgroup2 rw\n" +
		"28 22 0:25  /mnt/bad rw - cgroup2 cgroup2 rw\n"
	dir, root, err := resolveCgroupDir([]byte("0::/docker/abc/sub\n"), []byte(mountinfo))
	if err != nil {
		t.Fatal(err)
	}
	if dir != "/mnt/specific/sub" || root != "/mnt/specific" {
		t.Errorf("got (%q, %q), want (/mnt/specific/sub, /mnt/specific)", dir, root)
	}
	if _, ok := cutCgroupRoot("/a", ""); ok {
		t.Error("cutCgroupRoot accepted empty root")
	}
	if _, ok := cutCgroupRoot("/a", "relative"); ok {
		t.Error("cutCgroupRoot accepted relative root")
	}
}

func TestCgroupUnreadableAncestorLimitAndProbeRetention(t *testing.T) {
	root := t.TempDir()
	slice := filepath.Join(root, "app.slice")
	leaf := filepath.Join(slice, "app.service")
	if err := os.MkdirAll(leaf, 0o755); err != nil {
		t.Fatal(err)
	}
	// Corrupt ancestor memory.max must NOT be silently dropped to report leaf's "max" (+Inf).
	collectorWriteFiles(t, slice, map[string]string{"memory.max": "corrupt\n"})
	collectorWriteFiles(t, leaf, map[string]string{"memory.max": "max\n", "memory.current": "4096\n"})
	r := notch.NewRegistry()
	if _, err := link.AddCollector(r.Scope(), "cgroup", nil, func(register link.Registrar) (func(), error) {
		return registerCgroupDir(register, leaf, root)
	}); err != nil {
		t.Fatal(err)
	}
	// Remove memory.current before the first scrape; probe retention must have populated 4096 during registration.
	if err := os.Remove(filepath.Join(leaf, "memory.current")); err != nil {
		t.Fatal(err)
	}
	vals := scrapeSamples(t, r)
	if _, ok := vals["cgroup_memory_limit_bytes"]; ok {
		t.Error("cgroup_memory_limit_bytes registered despite corrupt ancestor limit")
	}
	if got := vals.value(t, `notch_collector_read_errors_total{collector="cgroup",source="memory_max"}`); got != 1 {
		t.Errorf("memory_max read errors = %v, want 1", got)
	}
	if got := vals.value(t, "cgroup_memory_usage_bytes"); got != 4096 {
		t.Errorf("cgroup_memory_usage_bytes = %v, want 4096 retained from initial probe", got)
	}
}

func TestCgroupCollectorEmptyDir(t *testing.T) {
	r := notch.NewRegistry()
	if err := registerCgroupAt(r.Scope(), t.TempDir()); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("got %v, want ErrUnsupported", err)
	}
	if out := scrape(r); len(out) != 0 {
		t.Errorf("registered metrics:\n%s", out)
	}
}

func TestRegisterCgroup(t *testing.T) {
	r := notch.NewRegistry()
	err := RegisterCgroup(r.Scope())
	if runtime.GOOS != "linux" {
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("got %v, want ErrUnsupported", err)
		}
		if out := scrape(r); len(out) != 0 {
			t.Errorf("registered metrics:\n%s", out)
		}
		return
	}
	if err != nil {
		t.Skipf("no cgroup v2 here: %v", err)
	}
	out := scrape(r)
	if !strings.Contains(out, "cgroup_cpu_usage_seconds_total ") {
		t.Errorf("no CPU usage:\n%s", out)
	}
	t.Logf("\n%s", out)
}

func TestCgroupParseErrorsAndReadLimit(t *testing.T) {
	dir := t.TempDir()
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":      "usage_usec 1000\nnr_periods 10\nnr_throttled 1\nthrottled_usec 50\n",
		"memory.events": "oom_kill 2\n",
		"cpu.pressure":  "some avg10=0.00 avg60=0.00 avg300=0.00 total=100\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=50\n",
	})
	r := notch.NewRegistry()
	if err := registerCgroupAt(r.Scope(), dir); err != nil {
		t.Fatal(err)
	}
	_ = scrapeSamples(t, r)
	// Corrupt files on subsequent scrape: parse failures must increment read errors.
	collectorWriteFiles(t, dir, map[string]string{
		"cpu.stat":      "usage_usec bad\n",
		"memory.events": "other 1\n",
		"cpu.pressure":  "garbage\n",
	})
	vals := scrapeSamples(t, r)
	for _, src := range []string{"cpu_stat", "memory_events", "pressure_cpu"} {
		k := `notch_collector_read_errors_total{collector="cgroup",source="` + src + `"}`
		if got := vals.value(t, k); got != 1 {
			t.Errorf("%s = %v, want 1", k, got)
		}
	}
	// Oversized file must fail readFileLimit without unbounded allocation.
	big := filepath.Join(dir, "big")
	if err := os.WriteFile(big, make([]byte, 2048), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readFileLimit(big, nil, 1024); !errors.Is(err, errFileTooLarge) {
		t.Errorf("readFileLimit = %v, want errFileTooLarge", err)
	}
}
