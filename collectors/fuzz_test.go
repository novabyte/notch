// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func FuzzParseUint(f *testing.F) {
	for _, s := range []string{"", "0", "42", "007", "18446744073709551615", "18446744073709551616", "-1", "+1", "1_000", " 1", "1 ", "١"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		got, ok := parseUint(b)
		want, err := strconv.ParseUint(string(b), 10, 64)
		if err != nil {
			want = 0 // parseUint returns 0 when it fails
		}
		if ok != (err == nil) || got != want {
			t.Fatalf("parseUint(%q) = %d, %v, want %d, %v (strconv: %v)", b, got, ok, want, err == nil, err)
		}
	})
}

func FuzzParseProcStat(f *testing.F) {
	f.Add([]byte("1 (systemd) S 0 1 1 0 -1 4194560 49352 2402617 105 1131 172 420 9474 3474 20 0 1 0 10 173228032 3249 18446744073709551615 1 1 0 0\n"))
	f.Add([]byte("4242 (my (odd) ) app)) R 1 4242 4242 34816 4242 4194304 812 0 0 0 1234 567 0 0 20 0 9 0 88123 1092616192 5120 0\n"))
	f.Add([]byte("1 (x) S 0 1 1 0 -1 4194560 49352 2402617 105 1131 abc 420 9474 3474 20 0 1 0 10 173228032 3249\n"))
	f.Add([]byte("1 x S 0"))
	f.Fuzz(func(t *testing.T, data []byte) {
		got, ok := parseProcStat(data)
		// The fields after the command, which ends at the last closing
		// parenthesis, start with field 3.
		var want procStat
		wantOK := false
		if i := bytes.LastIndexByte(data, ')'); i >= 0 {
			fields := strings.Fields(string(data[i+1:]))
			wantOK = len(fields) >= 24-2
			for _, fv := range []struct {
				n int
				p *uint64
			}{{14, &want.utime}, {15, &want.stime}, {22, &want.starttime}, {23, &want.vsize}, {24, &want.rss}} {
				if !wantOK {
					break
				}
				v, err := strconv.ParseUint(fields[fv.n-3], 10, 64)
				*fv.p, wantOK = v, err == nil
			}
		}
		if !wantOK {
			want = procStat{}
		}
		if got != want || ok != wantOK {
			t.Fatalf("parseProcStat(%q) = %+v, %v, want %+v, %v", data, got, ok, want, wantOK)
		}
	})
}

// FuzzCgroupFiles checks the parsers of the cgroup files: on any input,
// parseCPUMax, parseLimit, keyedValue and parsePressure against references
// built on strings and strconv, and the files as the kernel writes them,
// with the numbers a and b, against those numbers.
func FuzzCgroupFiles(f *testing.F) {
	for _, s := range []string{
		"usage_usec 2500000\nnr_periods 120\nnr_throttled 7\nthrottled_usec 350000\n",
		"150000 100000\n", "150000  100000\n", "max 100000\n", "max\n", "104857600\n", "1 0\n", " 42\t\n", "+1\n",
		"some avg10=0.00 avg60=0.00 avg300=0.00 total=1500000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
		"oom 0\noom_kill 3\noom_group_kill 1\n", "inactive_file 31457280\n", "oom_kill x\noom_kill 1\n",
	} {
		f.Add([]byte(s), uint64(150000), uint64(100000))
	}
	f.Add([]byte(nil), uint64(math.MaxUint64), uint64(0))
	f.Fuzz(func(t *testing.T, data []byte, a, b uint64) {
		if v, ok := parseCPUMax(fmt.Appendf(nil, "%d %d\n", a, b)); ok != (b > 0) || ok && v != float64(a)/float64(b) {
			t.Fatalf("parseCPUMax of %d %d = %v, %v", a, b, v, ok)
		}
		if v, ok := parseCPUMax(fmt.Appendf(nil, "max %d\n", b)); !ok || !math.IsInf(v, 1) {
			t.Fatalf("parseCPUMax of max %d = %v, %v", b, v, ok)
		}
		if v, ok := parseLimit(fmt.Appendf(nil, "%d\n", a)); !ok || v != float64(a) {
			t.Fatalf("parseLimit of %d = %v, %v", a, v, ok)
		}
		psi := fmt.Appendf(nil, "some avg10=1.50 avg60=0.75 avg300=0.25 total=%d\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=%d\n", a, b)
		if p := parsePressure(psi); p != (pressure{some: a, full: b, hasSome: true, hasFull: true}) {
			t.Fatalf("parsePressure(%q) = %+v", psi, p)
		}
		stat := fmt.Appendf(nil, "usage_usec %d\nuser_usec %d\nnr_periods %d\n", a, b, b)
		if v, ok := keyedValue(stat, "usage_usec"); !ok || v != a {
			t.Fatalf("keyedValue(%q, usage_usec) = %d, %v", stat, v, ok)
		}

		s := strings.TrimSpace(string(data))
		wantLimit, wantOK := math.Inf(1), s == "max"
		if !wantOK {
			n, err := strconv.ParseUint(s, 10, 64)
			wantLimit, wantOK = float64(n), err == nil
		}
		if v, ok := parseLimit(data); ok != wantOK || ok && v != wantLimit {
			t.Fatalf("parseLimit(%q) = %v, %v, want %v, %v", data, v, ok, wantLimit, wantOK)
		}
		for _, key := range []string{"usage_usec", "oom_kill", "inactive_file"} {
			var want uint64
			wantOK := false
			for line := range strings.SplitAfterSeq(string(data), "\n") {
				if v, found := strings.CutPrefix(line, key+" "); found {
					n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
					want, wantOK = n, err == nil
					break
				}
			}
			if v, ok := keyedValue(data, key); ok != wantOK || ok && v != want {
				t.Fatalf("keyedValue(%q, %q) = %d, %v, want %d, %v", data, key, v, ok, want, wantOK)
			}
		}
		v, ok := parseCPUMax(data)
		if want, wantOK := refCPUMax(string(data)); ok != wantOK || ok && v != want {
			t.Fatalf("parseCPUMax(%q) = %v, %v, want %v, %v", data, v, ok, want, wantOK)
		}
		if p, want := parsePressure(data), refPressure(string(data)); p != want {
			t.Fatalf("parsePressure(%q) = %+v, want %+v", data, p, want)
		}
	})
}

// refCPUMax is parseCPUMax built on strings and strconv.
func refCPUMax(data string) (float64, bool) {
	fields := strings.SplitN(strings.TrimSpace(data), " ", 2)
	if fields[0] == "max" {
		return math.Inf(1), true
	}
	if len(fields) != 2 {
		return 0, false
	}
	quota, errQuota := strconv.ParseUint(fields[0], 10, 64)
	period, errPeriod := strconv.ParseUint(strings.TrimSpace(fields[1]), 10, 64)
	if errQuota != nil || errPeriod != nil || period == 0 {
		return 0, false
	}
	return float64(quota) / float64(period), true
}

// refPressure is parsePressure built on strings and strconv.
func refPressure(data string) pressure {
	var p pressure
	for line := range strings.SplitAfterSeq(data, "\n") {
		kind, rest, _ := strings.Cut(line, " ")
		total, found := "", false
		for f := range strings.FieldsSeq(rest) {
			if v, ok := strings.CutPrefix(f, "total="); ok {
				total, found = v, true
			}
		}
		n, err := strconv.ParseUint(total, 10, 64)
		if !found || err != nil {
			continue
		}
		switch kind {
		case "some":
			p.some, p.hasSome = n, true
		case "full":
			p.full, p.hasFull = n, true
		}
	}
	return p
}

// escapeMountField escapes s as the kernel writes mountinfo fields.
func escapeMountField(s string) string {
	var b strings.Builder
	for i := range len(s) {
		switch c := s[i]; c {
		case ' ', '\t', '\n', '\\':
			fmt.Fprintf(&b, "\\%03o", c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

func FuzzUnescapeMountField(f *testing.F) {
	for _, s := range []string{"", "/sys/fs/cgroup", "/mnt/my cgroups", `a\b`, "\t\n", `\040`, `\9`, `\04`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if got := unescapeMountField([]byte(escapeMountField(s))); got != s {
			t.Fatalf("unescapeMountField(%q) = %q, want %q", escapeMountField(s), got, s)
		}
		if got := unescapeMountField([]byte(s)); len(got) > len(s) {
			t.Fatalf("unescapeMountField(%q) = %q, longer", s, got)
		}
	})
}

func FuzzResolveCgroupDir(f *testing.F) {
	const mountinfo = "26 22 0:23 / /sys/fs/cgroup rw,nosuid shared:9 - cgroup2 cgroup2 rw\n" +
		"619 618 0:30 /docker/0123abcd /sys/fs/cgroup ro,nosuid - cgroup2 cgroup rw\n" +
		"40 22 0:40 / /mnt/my\\040cgroups rw,relatime shared:20 master:3 - cgroup2 none rw\n"
	for _, c := range []string{"0::/system.slice/app.service\n", "0::/\n", "0::/docker/0123abcd/worker\n", "0::/../other\n", "0::/a/../../b\n", "12:cpu:/x\n0::/a..b\n"} {
		f.Add([]byte(c), []byte(mountinfo))
		f.Add([]byte(c), []byte(nil))
	}
	f.Fuzz(func(t *testing.T, cgroup, mountinfo []byte) {
		dir, root, err := resolveCgroupDir(cgroup, mountinfo)
		if err != nil {
			if !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("error %v doesn't wrap ErrUnsupported", err)
			}
			return
		}
		// The root is one of the cgroup2 mounts, or /sys/fs/cgroup without
		// any, and the directory is under it. Mount points are absolute in
		// a real mountinfo; relative ones aren't checked.
		points := []string{"/sys/fs/cgroup"}
		if mounts := cgroup2Mounts(mountinfo); len(mounts) > 0 {
			points = points[:0]
			for _, m := range mounts {
				points = append(points, path.Clean(m.point))
			}
		}
		if !slices.Contains(points, root) {
			t.Fatalf("resolveCgroupDir(%q, %q) = %q, %q, not one of the mounts %q", cgroup, mountinfo, dir, root, points)
		}
		if !strings.HasPrefix(root, "/") {
			return
		}
		if dir != root && !strings.HasPrefix(dir, strings.TrimSuffix(root, "/")+"/") {
			t.Fatalf("resolveCgroupDir(%q, %q) = %q, outside the mount %q", cgroup, mountinfo, dir, root)
		}
		// The ancestors whose limits apply go from dir up to root.
		if filepath.Separator != '/' {
			return
		}
		dirs := cgroupDirs(dir, root)
		for i, d := range dirs {
			if i == 0 && d != dir || i > 0 && d != path.Dir(dirs[i-1]) || i == len(dirs)-1 && d != root {
				t.Fatalf("cgroupDirs(%q, %q) = %q", dir, root, dirs)
			}
		}
	})
}

// FuzzCountFdDirents checks countFdDirents on any bytes against a reference
// that walks the records by their offsets, and on the records of names, cut
// anywhere, against the names before the cut, as strconv parses them.
func FuzzCountFdDirents(f *testing.F) {
	f.Add(collectorDirents(testDirentReclen, testDirentName, "0", "3"), ".,..,0,1,2,7,12", 7, 100)
	f.Add(make([]byte, 64), "0,00,18446744073709551615,18446744073709551616,1\x002,-1,+1", -1, 1000)
	// A record no longer than the offset of its name ends the list, before
	// the record that follows it.
	short := make([]byte, testDirentName)
	binary.NativeEndian.PutUint16(short[testDirentReclen:], testDirentName)
	short = slices.Concat(collectorDirents(testDirentReclen, testDirentName, "4"), short, collectorDirents(testDirentReclen, testDirentName, "5"))
	f.Add(short, "", 4, 0)
	f.Fuzz(func(t *testing.T, buf []byte, names string, self, cut int) {
		n, sawSelf := countFdDirents(buf, testDirentReclen, testDirentName, self)
		if want, wantSelf := refFdDirents(buf, self); n != want || sawSelf != wantSelf {
			t.Fatalf("countFdDirents(%q, self %d) = %d, %v, want %d, %v", buf, self, n, sawSelf, want, wantSelf)
		}

		if len(names) > 4096 {
			return // a record's length must fit in 16 bits
		}
		list := strings.Split(names, ",")
		recs := collectorDirents(testDirentReclen, testDirentName, list...)
		cut = min(max(cut, 0), len(recs))
		want, wantSelf := 0, false
		end := 0
		for _, name := range list {
			if end += (testDirentName + len(name) + 1 + 7) &^ 7; end > cut {
				break
			}
			name, _, _ = strings.Cut(name, "\x00")
			if fd, err := strconv.ParseUint(name, 10, 64); err == nil {
				if fd == uint64(self) {
					wantSelf = true
				} else {
					want++
				}
			}
		}
		if n, sawSelf = countFdDirents(recs[:cut], testDirentReclen, testDirentName, self); n != want || sawSelf != wantSelf {
			t.Fatalf("countFdDirents of %q cut at %d of %d bytes, self %d = %d, %v, want %d, %v", list, cut, len(recs), self, n, sawSelf, want, wantSelf)
		}
	})
}

// refFdDirents is countFdDirents for the records of tests, built on
// offsets, strings and strconv: it stops at a record no longer than the
// offset of its name or longer than the bytes left.
func refFdDirents(buf []byte, self int) (n int, sawSelf bool) {
	for off := 0; off+testDirentReclen+2 <= len(buf); {
		size := int(binary.NativeEndian.Uint16(buf[off+testDirentReclen:]))
		if size <= testDirentName || off+size > len(buf) {
			break
		}
		name, _, _ := strings.Cut(string(buf[off+testDirentName:off+size]), "\x00")
		if fd, err := strconv.ParseUint(name, 10, 64); err == nil {
			if fd == uint64(self) {
				sawSelf = true
			} else {
				n++
			}
		}
		off += size
	}
	return n, sawSelf
}
