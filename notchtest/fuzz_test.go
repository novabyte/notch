// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest

import (
	"math"
	"strings"
	"testing"

	"github.com/novabyte/notch"
)

// FuzzSamples checks that Samples reads back the label value and value a
// gauge was set with, and that the output compares equal to itself.
func FuzzSamples(f *testing.F) {
	for _, v := range []string{"", "a", `"`, `\`, "\n", `\n`, `\"`, `a="b",c="d"`, "}", "{", " ", " 1", "\r", "花火", "\xff"} {
		f.Add(v, 1.5)
	}
	for _, x := range []float64{0, -1, 1e300, 5e-324, math.Inf(1), math.Inf(-1), math.NaN(), 18446744073709551615} {
		f.Add("x", x)
	}
	f.Fuzz(func(t *testing.T, v string, x float64) {
		reg := notch.NewRegistry(notch.WithMaxLabelValueLength(0))
		notch.Must(reg.Scope().GaugeVec("g", "G.", []string{"v"})).With(v).Set(x)
		samples, err := Samples(reg)
		if err != nil {
			t.Fatal(err)
		}
		want := strings.ToValidUTF8(v, "\uFFFD")
		if len(samples) != 1 || samples[0].Labels["v"] != want || !sameValue(samples[0].Value, x) {
			t.Fatalf("Samples = %v, want g{v=%q} %v", samples, want, x)
		}
		out := reg.AppendText(nil)
		if err := Compare(reg, string(out)); err != nil {
			t.Fatal(err)
		}
	})
}

// FuzzEscape checks that Samples and Value find a family of a registry with
// UTF-8 names, and its series, by the names they were registered with.
func FuzzEscape(f *testing.F) {
	for _, name := range []string{"a", "a.b", "9a", "a:b", "a_b", "花火", "a-b c", "\xff", "http.server.duration"} {
		f.Add(name, name)
		f.Add(name, "l")
		f.Add("m", name)
	}
	f.Fuzz(func(t *testing.T, name, label string) {
		reg := notch.NewRegistry(notch.WithUTF8Names())
		g, err := reg.Scope().GaugeVec(name, "G.", []string{label})
		if err != nil {
			return
		}
		g.With("v").Set(1)
		if _, err := Samples(reg, name); err != nil {
			t.Fatal(err)
		}
		if v, err := Value(reg, name, notch.Labels{label: "v"}); err != nil || v != 1 {
			t.Fatalf("Value(%q, {%q: v}) = %v, %v, want 1", name, label, v, err)
		}
	})
}

func sameValue(a, b float64) bool {
	return a == b || math.IsNaN(a) && math.IsNaN(b)
}

// FuzzParseSample checks that parseSample and normalizeSampleLine handle
// arbitrary malformed lines without panicking, and that valid parsed samples
// round-trip through Sample.String().
func FuzzParseSample(f *testing.F) {
	for _, s := range []string{
		"",
		"a 1",
		`a{b="c",d="e"} 1.5`,
		`a{b="1",b="2"} 1`,
		`a{b="\\\"\n"} +Inf`,
		`a{b="c`,
		`a{="x"} 1`,
		"a NaN",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, line string) {
		_, _ = normalizeSampleLine(line)
		s, err := parseSample(line)
		if err != nil {
			return
		}
		roundTrip, err := parseSample(s.String())
		if err != nil {
			t.Fatalf("parseSample(%q) succeeded (%+v) but reparsing %q failed: %v", line, s, s.String(), err)
		}
		if roundTrip.Name != s.Name || !sameValue(roundTrip.Value, s.Value) || len(roundTrip.Labels) != len(s.Labels) {
			t.Fatalf("round-trip mismatch: %+v vs %+v", s, roundTrip)
		}
	})
}
