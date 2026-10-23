// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"errors"
	"fmt"
	"math"
	"mime"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func FuzzLabelValue(f *testing.F) {
	for _, v := range []string{"", "ok", `a"b\c` + "\nd", "x\xffy", "\uFFFD", `\n`, "é", "\x00", "\xed\xa0\x80"} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, v string) {
		r := NewRegistry()
		cv := Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
		c := cv.With(v)
		c.Inc()
		want := strings.ToValidUTF8(v, "\uFFFD")
		if cv.With(want) != c {
			t.Fatalf("With(%q) and With(%q) are different series", v, want)
		}
		Must(r.Scope().Tagged(Labels{"t": v}).Gauge("g", "")).Set(1)
		out := scrape(r)
		if !utf8.ValidString(out) {
			t.Fatalf("output isn't valid UTF-8: %q", out)
		}
		lines := strings.Split(out, "\n")
		if len(lines) != 5 {
			t.Fatalf("%d lines, want 4:\n%s", len(lines)-1, out)
		}
		for _, sample := range []struct{ line, prefix string }{{lines[1], `c_total{k="`}, {lines[3], `g{t="`}} {
			escaped, ok := strings.CutPrefix(sample.line, sample.prefix)
			escaped, ok2 := strings.CutSuffix(escaped, `"} 1`)
			if !ok || !ok2 {
				t.Fatalf("sample line %q", sample.line)
			}
			if got, ok := unescape(escaped, true); !ok || got != want {
				t.Fatalf("%q unescapes to %q (escaped right: %v), want %q", sample.line, got, ok, want)
			}
		}
		om := scrapeOpenMetrics(r, true)
		if err := checkOpenMetrics(om); err != nil {
			t.Fatalf("OpenMetrics: %v in %q", err, om)
		}
		om2 := scrapeOpenMetrics2(r)
		if err := checkOpenMetrics2(om2); err != nil {
			t.Fatalf("OpenMetrics 2.0: %v in %q", err, om2)
		}
	})
}

func FuzzHelp(f *testing.F) {
	for _, h := range []string{"", "Requests handled.", `a\b` + "\nc", `"quoted"`, "x\xff", `\n`} {
		f.Add(h)
	}
	f.Fuzz(func(t *testing.T, help string) {
		// A counter's help in OpenMetrics 2.0 is written on scrape with its
		// name, from its OpenMetrics 1.0 metadata.
		r2 := NewRegistry()
		fakeClock(r2)
		Must(r2.Scope().Counter("c_seconds_total", help, WithUnit("seconds"))).Inc()
		om2 := scrapeOpenMetrics2(r2)
		if err := checkOpenMetrics2(om2); err != nil {
			t.Fatalf("OpenMetrics 2.0: %v in %q", err, om2)
		}
		meta := "# TYPE c_seconds_total counter\n# UNIT c_seconds_total seconds\n"
		if help != "" {
			meta += "# HELP c_seconds_total " + string(appendLabelValue(nil, strings.ToValidUTF8(help, "\uFFFD"))) + "\n"
		}
		if want := meta + "c_seconds_total 1 st@" + string(r2.appendCreated(nil, 0)) + "\n# EOF\n"; om2 != want {
			t.Fatalf("OpenMetrics 2.0: %q, want %q", om2, want)
		}

		r := NewRegistry()
		Must(r.Scope().Gauge("g", help)).Set(1)
		om := scrapeOpenMetrics(r, false)
		if om2 := scrapeOpenMetrics2(r); om2 != om {
			t.Fatalf("a gauge in OpenMetrics 2.0: %q, in OpenMetrics 1.0 %q", om2, om)
		}
		if err := checkOpenMetrics(om); err != nil {
			t.Fatalf("OpenMetrics: %v in %q", err, om)
		}
		if help != "" {
			escaped, rest, ok := strings.Cut(strings.TrimPrefix(om, "# TYPE g gauge\n# HELP g "), "\n")
			if !ok || rest != "g 1.0\n# EOF\n" {
				t.Fatalf("OpenMetrics: %q", om)
			}
			if got, ok := unescape(escaped, true); !ok || got != strings.ToValidUTF8(help, "\uFFFD") {
				t.Fatalf("OpenMetrics help %q unescapes to %q (escaped right: %v)", escaped, got, ok)
			}
		}
		out := scrape(r)
		if !utf8.ValidString(out) {
			t.Fatalf("output isn't valid UTF-8: %q", out)
		}
		if help == "" {
			if out != "# TYPE g gauge\ng 1\n" {
				t.Fatalf("output without help: %q", out)
			}
			return
		}
		escaped, rest, ok := strings.Cut(strings.TrimPrefix(out, "# HELP g "), "\n")
		if !ok || !strings.HasPrefix(out, "# HELP g ") || rest != "# TYPE g gauge\ng 1\n" {
			t.Fatalf("output: %q", out)
		}
		if got, ok := unescape(escaped, false); !ok || got != strings.ToValidUTF8(help, "\uFFFD") {
			t.Fatalf("help %q unescapes to %q (escaped right: %v)", escaped, got, ok)
		}
	})
}

func FuzzNames(f *testing.F) {
	for _, n := range []string{"", "a", "a_b:c", "0a", "__x", "_x", "a-b", "é", "a\x00"} {
		f.Add(n)
	}
	metricName := regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	labelName := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
	f.Fuzz(func(t *testing.T, name string) {
		valid := metricName.MatchString(name)
		if validMetricName(name) != valid {
			t.Fatalf("validMetricName(%q) = %v", name, !valid)
		}
		if got, want := validLabelName(name), labelName.MatchString(name) && !strings.HasPrefix(name, "__"); got != want {
			t.Fatalf("validLabelName(%q) = %v", name, got)
		}
		r := NewRegistry()
		g, err := r.Scope().Gauge(name, "")
		if (err == nil) != valid || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Fatalf("Gauge(%q): %v", name, err)
		}
		rl := NewRegistry()
		gv, err := rl.Scope().GaugeVec("g", "", []string{name})
		if (err == nil) != validLabelName(name) || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Fatalf("GaugeVec with label name %q: %v", name, err)
		}
		// OpenMetrics 2.0 writes the names as they are, counters' too.
		if valid {
			g.Set(1)
			rc := NewRegistry()
			if c, err := rc.Scope().Counter(name+"_total", ""); err == nil {
				c.Inc()
				om2 := scrapeOpenMetrics2(rc)
				if err := checkOpenMetrics2(om2); err != nil {
					t.Fatalf("OpenMetrics 2.0: %v in %q", err, om2)
				}
				if !strings.Contains(om2, "\n"+name+"_total 1 st@") {
					t.Fatalf("OpenMetrics 2.0: no sample %s_total 1 in %q", name, om2)
				}
			}
		}
		if validLabelName(name) {
			gv.With("v").Set(1)
		}
		for _, reg := range []*Registry{r, rl} {
			om2 := scrapeOpenMetrics2(reg)
			if err := checkOpenMetrics2(om2); err != nil {
				t.Fatalf("OpenMetrics 2.0: %v in %q", err, om2)
			}
		}
	})
}

// panics calls fn and reports whether it panicked.
func panics[T any](fn func() T) (v T, panicked bool) {
	defer func() {
		if recover() != nil {
			panicked = true
		}
	}()
	return fn(), false
}

// checkRounded checks that bounds are raw rounded to at most 15
// significant digits, with the bounds at the indexes in exact unchanged,
// and that they increase whenever raw does.
func checkRounded(t *testing.T, name string, bounds, raw []float64, exact ...int) {
	t.Helper()
	if len(bounds) != len(raw) {
		t.Fatalf("%s: %d bounds, want %d", name, len(bounds), len(raw))
	}
	same := func(a, b float64) bool { return a == b || (a != a && b != b) }
	for _, i := range exact {
		if !same(bounds[i], raw[i]) {
			t.Fatalf("%s: bound %d is %v, want %v exactly", name, i, bounds[i], raw[i])
		}
	}
	increasing := true
	for i, b := range raw {
		if !same(bounds[i], b) && !(math.Abs(bounds[i]-b) <= 1e-14*math.Abs(b)) {
			t.Fatalf("%s: bound %d is %v, too far from %v", name, i, bounds[i], b)
		}
		if math.IsNaN(b) || math.IsInf(b, 0) || (i > 0 && !(b > raw[i-1])) {
			increasing = false
		}
	}
	if !increasing {
		return
	}
	for i := 1; i < len(bounds); i++ {
		if !(bounds[i] > bounds[i-1]) {
			t.Fatalf("%s = %v: bound %d doesn't increase, though %v does", name, bounds, i, raw)
		}
	}
	r := NewRegistry()
	h, err := r.Scope().Histogram("h", "", bounds, WithNativeBuckets(0, 0), WithExemplars())
	if err != nil {
		t.Fatalf("%s = %v: %v", name, bounds, err)
	}
	// OpenMetrics 2.0 writes the bounds in canonical form, increasing, with
	// the exemplar of each bucket in their order.
	for i, b := range bounds {
		h.ObserveWithExemplar(b, testTrace(byte(i+1), true))
	}
	h.Observe(math.NaN())
	om2 := scrapeOpenMetrics2(r)
	if err := checkOpenMetrics2(om2); err != nil {
		t.Fatalf("%s = %v: OpenMetrics 2.0: %v in %q", name, bounds, err, om2)
	}
}

func FuzzBuckets(f *testing.F) {
	f.Add(0.1, 0.1, uint8(10))
	f.Add(0.001, 10.0, uint8(5))
	f.Add(1.000000000000004, 2e-15, uint8(4))
	f.Add(1.0, 1.00000000000001, uint8(4))
	f.Add(1.0/3, 1e-15, uint8(3))
	f.Add(-5.0, 0.5, uint8(30))
	f.Fuzz(func(t *testing.T, a, b float64, n uint8) {
		count := int(n)
		raw := make([]float64, count)

		bounds, panicked := panics(func() []float64 { return LinearBuckets(a, b, count) })
		if valid := count >= 1 && b > 0; panicked == valid {
			t.Fatalf("LinearBuckets(%v, %v, %d): panicked %v", a, b, count, panicked)
		} else if valid {
			for i := range raw {
				raw[i] = a + float64(i)*b
			}
			checkRounded(t, "LinearBuckets", bounds, raw, 0)
		}

		bounds, panicked = panics(func() []float64 { return ExponentialBuckets(a, b, count) })
		if valid := count >= 1 && a > 0 && b > 1; panicked == valid {
			t.Fatalf("ExponentialBuckets(%v, %v, %d): panicked %v", a, b, count, panicked)
		} else if valid {
			for i := range raw {
				raw[i] = a * math.Pow(b, float64(i))
			}
			checkRounded(t, "ExponentialBuckets", bounds, raw, 0)
		}

		bounds, panicked = panics(func() []float64 { return ExponentialBucketsRange(a, b, count) })
		if valid := count >= 2 && a > 0 && b > a; panicked == valid {
			t.Fatalf("ExponentialBucketsRange(%v, %v, %d): panicked %v", a, b, count, panicked)
		} else if valid {
			for i := range raw {
				raw[i] = a * math.Pow(b/a, float64(i)/float64(count-1))
			}
			raw[0], raw[count-1] = a, b
			checkRounded(t, "ExponentialBucketsRange", bounds, raw, 0, count-1)
		}
	})
}

func FuzzBucket(f *testing.F) {
	f.Add(0.3, 0.0, []byte{0, 1, 2})
	f.Add(math.NaN(), 1.0, []byte{5})
	f.Add(math.Inf(1), -3.0, make([]byte, 40))
	f.Add(17.5, 0.0, make([]byte, 300))
	f.Fuzz(func(t *testing.T, v, start float64, steps []byte) {
		bounds := make([]float64, len(steps))
		x := start
		for i, s := range steps {
			x += float64(s)
			bounds[i] = x
		}
		if n := len(bounds); n > 0 && math.IsNaN(bounds[n-1]) {
			return
		}
		if got, want := bucket(bounds, v), sort.SearchFloat64s(bounds, v); got != want {
			t.Fatalf("bucket(%v) over %d bounds from %v = %d, want %d", v, len(bounds), start, got, want)
		}
	})
}

// FuzzNativeKey checks the native bucket of values against the bounds
// Prometheus computes for it and math.Log2 (see checkNativeKey), and that
// an observation lands in it, in the zero bucket or, for NaN, in none.
func FuzzNativeKey(f *testing.F) {
	for s := minSchema; s <= maxSchema; s++ {
		for _, key := range []int32{-3, 0, 1, 7, 100} {
			b := nativeBound(key, int32(s))
			f.Add(b, int8(s-minSchema))
			f.Add(math.Nextafter(b, math.Inf(1)), int8(s-minSchema))
			f.Add(-math.Nextafter(b, 0), int8(s-minSchema))
		}
	}
	for _, v := range []float64{
		0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(), 1, -1, 0.5, 3,
		math.SmallestNonzeroFloat64, 0x1p-1022, math.Nextafter(0x1p-1022, 0), math.MaxFloat64, -math.MaxFloat64,
		nativeZeroThreshold, -nativeZeroThreshold, math.Nextafter(nativeZeroThreshold, 1), math.Nextafter(nativeZeroThreshold, 0),
	} {
		f.Add(v, int8(3-minSchema))
		f.Add(v, int8(0))
		f.Add(v, int8(maxSchema-minSchema))
	}
	f.Fuzz(func(t *testing.T, v float64, schema int8) {
		s := int32(schema) % (maxSchema - minSchema + 1)
		if s < 0 {
			s += maxSchema - minSchema + 1
		}
		s += minSchema
		a := math.Abs(v)
		if a > 0 {
			if err := checkNativeKey(a, s, nativeKey(a, s)); err != nil {
				t.Fatal(err)
			}
		}
		r := NewRegistry()
		h := Must(r.Scope().Histogram("h", "", nil, WithNativeBuckets(schemaFactor(int(s)), 0)))
		h.Observe(v)
		ls := nativeOf(h)
		var zero uint64
		var pos, neg string
		key := fmt.Sprintf("[{%d 1}]", nativeKey(a, s))
		switch {
		case v != v:
		case a <= nativeZeroThreshold:
			zero = 1
		case v > 0:
			pos = key
		default:
			neg = key
		}
		if p, n := fmt.Sprint(ls.Positive), fmt.Sprint(ls.Negative); ls.Schema != s || ls.Count != 1 || ls.ZeroCount != zero ||
			(pos != "" && p != pos) || (pos == "" && len(ls.Positive) > 0) || (neg != "" && n != neg) || (neg == "" && len(ls.Negative) > 0) {
			t.Fatalf("%v at schema %d: schema %d, count %d, zero %d, buckets %v and %v", v, s, ls.Schema, ls.Count, ls.ZeroCount, ls.Negative, ls.Positive)
		}
	})
}

func FuzzAccept(f *testing.F) {
	for _, s := range []string{
		"", acceptPrometheus2, acceptPrometheus2Proto, acceptPrometheus255, acceptPrometheus255Proto, acceptPrometheus30, acceptPrometheus3, acceptPrometheus3Proto,
		"*/*", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", "application/openmetrics-text;q=0",
		`text/plain;x="a,b\"c";q=0.5`, "application/openmetrics-text;q=1.0001", ",,;", `"`, `a/b;x="`, "a/b;c",
		"*/x", "text/plain;q=0.5;q=0.6", "TEXT/*;Q=0.25", "a/b;x=1;x=2", "a/b;x*=utf-8''y", " a/b ;\tx=1 ; q=1. ",
		"text/plain;version=1.0.0;escaping=allow-utf-8", "application/openmetrics-text;escaping=values;q=0.5,*/*;escaping=dots",
		`text/plain;escaping="dots"`, "text/plain;escaping=bogus", "*/*;escaping=allow-utf-8",
		acceptPrometheusOM2, acceptPrometheusOM2Underscores, acceptPrometheusOM2Only, acceptPrometheusOM2RC,
		"application/openmetrics-text;version=2.0.0", "application/openmetrics-text;version=2.0.0-rc;escaping=bogus",
		"application/openmetrics-text;version=2.0.0;q=0.5,application/openmetrics-text;version=1.0.0;q=0.5",
		"application/openmetrics-text;version=2.0.1,application/*;version=2.0.0", `application/openmetrics-text;version="2.0.0";escaping=dots`,
		"gzip;q=abc", "br;q=1.0, GZIP;q=0.8, *;q=0.1", `br;x="a, gzip`,
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, accept string) {
		got := negotiate([]string{accept})
		if got >= numFormats {
			t.Fatalf("negotiate(%q) = %d", accept, got)
		}
		// With UTF-8 names, the scheme and media type come from the
		// parameters of an entry of the header.
		f, params := negotiateParams([]string{accept}, false, false)
		esc, ct := negotiateNames(f, params)
		if f != got || !strings.Contains(accept, params) || esc >= numEscapings ||
			(ct != utf8ContentTypes[f][0][esc] && ct != utf8ContentTypes[f][1][esc]) {
			t.Fatalf("negotiateParams(%q) = %v, %q, then %v, %q", accept, f, params, esc, ct)
		}
		// Without OpenMetrics, the choice is the same unless it was
		// OpenMetrics.
		f, params = negotiateParams([]string{accept}, true, false)
		if f == formatOpenMetrics || (got != formatOpenMetrics && f != got) || !strings.Contains(accept, params) {
			t.Fatalf("negotiateParams(%q) without OpenMetrics = %v, %q, with it %v", accept, f, params, got)
		}
		// With OpenMetrics 2.0, it's chosen only for an entry that names
		// its version, and the choice is the same otherwise, also without
		// OpenMetrics 1.0.
		om2Entry := false
		for rest := accept; rest != ""; {
			var elem string
			elem, rest = cutAt(rest, ',')
			if m, ok := parseMediaRange(elem); ok && m.q > 0 && formatOpenMetrics2.match(&m) > 0 {
				om2Entry = true
			}
		}
		f2, params2 := negotiateParams([]string{accept}, false, true)
		if v := mediaParam(params2, "version"); f2 == formatOpenMetrics2 && (!om2Entry || v != "2.0.0" && v != "2.0.0-rc") || f2 != formatOpenMetrics2 && f2 != got {
			t.Fatalf("negotiateParams(%q) with OpenMetrics 2.0 = %v, %q, without it %v", accept, f2, params2, got)
		}
		if esc, ct := negotiateNames(f2, params2); ct != utf8ContentTypes[f2][0][esc] && ct != utf8ContentTypes[f2][1][esc] {
			t.Fatalf("negotiateNames(%v, %q) = %v, %q", f2, params2, esc, ct)
		}
		f, params = negotiateParams([]string{accept}, true, true)
		if f == formatOpenMetrics || f2 == formatOpenMetrics2 && f != f2 || f != formatOpenMetrics2 && got != formatOpenMetrics && f != got || !strings.Contains(accept, params) {
			t.Fatalf("negotiateParams(%q) with OpenMetrics 2.0 only = %v, %q, with both %v, with 1.0 %v", accept, f, params, f2, got)
		}
		// The text format, named with the highest quality, wins ties.
		if got := negotiate([]string{"text/plain;version=0.0.4", accept}); got != formatText {
			t.Fatalf("negotiate(%q) after text/plain = %v", accept, got)
		}
		// Read as Accept-Encoding, it allows gzip only by name or "*".
		if acceptsGzip([]string{accept}) && !strings.Contains(strings.ToLower(accept), "gzip") && !strings.Contains(accept, "*") {
			t.Fatalf("acceptsGzip(%q) = true", accept)
		}
		for rest := accept; rest != ""; {
			var elem string
			elem, rest = cutAt(rest, ',')
			m, ok := parseMediaRange(elem)
			if !ok {
				continue
			}
			if m.q < 0 || m.q > 1000 || !isToken(m.typ) || !isToken(m.subtype) || m.param("q") != "" {
				t.Fatalf("parseMediaRange(%q) = %+v", elem, m)
			}
			// Written again, the range parses the same.
			s := m.typ + "/" + m.subtype
			if p := strings.TrimSuffix(m.params, ";"); p != "" {
				s += ";" + p
			}
			again, ok := parseMediaRange(s + fmt.Sprintf(";q=%d.%03d", m.q/1000, m.q%1000))
			if !ok || again.typ != m.typ || again.subtype != m.subtype || again.q != m.q ||
				strings.TrimSuffix(again.params, ";") != strings.TrimSuffix(m.params, ";") {
				t.Fatalf("parseMediaRange(%q) = %+v, but %+v written again", elem, m, again)
			}
			// When the mime package parses it too, it finds the same media
			// type and parameters, except where it decodes them.
			mt, params, err := mime.ParseMediaType(s)
			if err != nil {
				continue
			}
			if mt != strings.ToLower(m.typ+"/"+m.subtype) {
				t.Fatalf("parseMediaRange(%q) found %s/%s, mime %s", elem, m.typ, m.subtype, mt)
			}
			if strings.ContainsAny(m.params, `*\`) {
				continue
			}
			for name, v := range params {
				if got := m.param(name); got != v {
					t.Fatalf("parseMediaRange(%q) found %s=%q, mime %q", elem, name, got, v)
				}
			}
		}
	})
}

func FuzzUTF8Names(f *testing.F) {
	for _, n := range []string{
		"", "a", "a_b:c", "0a", "__x", "a.b", "http.server.request.duration", "花火", "é_x", ".x", "._name__", "a:b",
		"a\nb", "a\tb", "\x7f", "\u0085", "\xff", `a"b\c`, "label with 😱", "U__a_2e_b", "a_dot_b", "le", "\uFFFD", "\U0010a28a",
	} {
		f.Add(n)
	}
	f.Fuzz(func(t *testing.T, name string) {
		valid := name != "" && utf8.ValidString(name) && !strings.ContainsFunc(name, unicode.IsControl)
		if validUTF8Name(name) != valid {
			t.Fatalf("validUTF8Name(%q) = %v", name, !valid)
		}
		validLabel := refValidLabelName(name)
		// A registry for the name, and one for the label name.
		r, rl := NewRegistry(WithUTF8Names()), NewRegistry(WithUTF8Names())
		g, err := r.Scope().Gauge(name, "Help.")
		if (err == nil) != valid || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Fatalf("Gauge(%q): %v", name, err)
		}
		gv, err := rl.Scope().GaugeVec("g", "", []string{name})
		if (err == nil) != validLabel || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Fatalf("GaugeVec with label name %q: %v", name, err)
		}
		if !valid {
			return
		}

		for _, label := range []bool{false, true} {
			classic := classicName(name, label)
			for esc := range numEscapings {
				got := escapeName(name, esc, label)
				switch {
				case classic || esc == escapeNone:
					if got != name {
						t.Fatalf("escapeName(%q, %v, label %v) = %q", name, esc, label, got)
					}
					continue
				case got != refEscapeName(name, esc.String(), label):
					t.Fatalf("escapeName(%q, %v, label %v) = %q, client_golang %q", name, esc, label, got, refEscapeName(name, esc.String(), label))
				case !classicName(got, label):
					t.Fatalf("escapeName(%q, %v, label %v) = %q isn't classic", name, esc, label, got)
				}
				if esc == escapeValues {
					if back := refUnescapeValues(got); back != name {
						t.Fatalf("escapeName(%q, values, label %v) = %q unescapes to %q", name, label, got, back)
					}
				}
			}
		}

		// Every format writes the names as the scheme says, and
		// OpenMetrics output is valid.
		g.Set(1)
		if validLabel {
			gv.With(name).Set(2)
		}
		for esc := range numEscapings {
			for _, reg := range []*Registry{r, rl} {
				om := string(reg.appendOpenMetricsEscaped(nil, true, esc))
				if err := checkOpenMetrics(om); err != nil {
					t.Fatalf("OpenMetrics, %v: %v in %q", esc, err, om)
				}
				om2 := string(reg.appendOpenMetrics2(nil, esc))
				if err := checkOpenMetrics2(om2); err != nil {
					t.Fatalf("OpenMetrics 2.0, %v: %v in %q", esc, err, om2)
				}
			}
			if validLabel {
				want := "g{" + escapeName(name, esc, true) + `="` + string(appendLabelValue(nil, name)) + `"} 2` + "\n"
				if esc == escapeNone && !classicLabelName(name) {
					want = `g{"` + string(appendLabelValue(nil, name)) + `"="` + string(appendLabelValue(nil, name)) + `"} 2` + "\n"
				}
				if text := string(rl.appendTextEscaped(nil, esc)); !strings.HasSuffix(text, "\n"+want) {
					t.Fatalf("text format, %v: no line %q in %q", esc, want, text)
				}
			}
			text := string(r.appendTextEscaped(nil, esc))
			want := escapeName(name, esc, false) + " 1\n"
			if esc == escapeNone && !validMetricName(name) {
				want = `{"` + string(appendLabelValue(nil, name)) + `"} 1` + "\n"
			}
			if !strings.Contains(text, "\n"+want) {
				t.Fatalf("text format, %v: no line %q in %q", esc, want, text)
			}
			fams := decodeProto(t, r.appendProtoEscaped(nil, esc))
			if wantName := escapeName(name, esc, false); !slices.ContainsFunc(fams, func(f pbFamily) bool { return f.name == wantName }) {
				t.Fatalf("protobuf, %v: no family %q", esc, wantName)
			}
		}
	})
}

// refLabelEscapes returns the label name name as scrapers that asked for
// each escaping scheme see it, by refEscapeName: underscores, dots and
// values. Classic names are written as they are.
func refLabelEscapes(name string) []string {
	if classicLabelName(name) {
		return []string{name, name, name}
	}
	return []string{refEscapeName(name, "underscores", true), refEscapeName(name, "dots", true), refEscapeName(name, "values", true)}
}

// refValidLabelName reports whether name is a valid label name of a
// registry with UTF-8 names: a valid name that doesn't start with "__",
// and doesn't escape to one in any scheme either.
func refValidLabelName(name string) bool {
	if name == "" || !utf8.ValidString(name) || strings.ContainsFunc(name, unicode.IsControl) || strings.HasPrefix(name, "__") {
		return false
	}
	for _, e := range refLabelEscapes(name) {
		if strings.HasPrefix(e, "__") {
			return false
		}
	}
	return true
}

// FuzzUTF8LabelNames checks that a family of a registry with UTF-8 names
// takes three label names only if they're valid and distinct, and
// distinct once escaped in every scheme, and that its scrapes in every
// scheme then write three distinct label names, none of them reserved.
func FuzzUTF8LabelNames(f *testing.F) {
	for _, names := range [][3]string{
		{"a", "b", "c"},
		{"a.b", "a_b", "c"},
		{"a.b", "a_dot_b", "c"},
		{"a_dot_b", "c", "a.b"},
		{"a.b", "U__a_2e_b", "c"},
		{"a.b", "a/b", "c"},
		{"a.b", "a_dot_c", "U__a_2e_c"},
		{"_a.b", "c", "d"},
		{"花x", "x花", "c"},
		{"0a", "a", "b"},
		{".x", "_x", "x"},
		{"a:b", "a_b", "a__b"},
		{"http.method", "http.route", "http_route"},
		{"a", "a", "b"},
	} {
		f.Add(names[0], names[1], names[2])
	}
	f.Fuzz(func(t *testing.T, a, b, c string) {
		names := []string{a, b, c}
		want := true
		var escaped [3][]string
		for i, name := range names {
			want = want && refValidLabelName(name) && !slices.Contains(names[:i], name)
			escaped[i] = refLabelEscapes(name)
			for j := range i {
				for k := range escaped[i] {
					want = want && escaped[i][k] != escaped[j][k]
				}
			}
		}
		r := NewRegistry(WithUTF8Names())
		gv, err := r.Scope().GaugeVec("g", "", names)
		if (err == nil) != want || (err != nil && !errors.Is(err, ErrInvalid)) {
			t.Fatalf("GaugeVec with label names %q: %v, want valid %v", names, err, want)
		}
		if !want {
			return
		}
		gv.With("1", "2", "3").Set(1)
		for esc := range numEscapings {
			om := string(r.appendOpenMetricsEscaped(nil, false, esc))
			if err := checkOpenMetrics(om); err != nil {
				t.Fatalf("OpenMetrics, %v: %v in %q", esc, err, om)
			}
			om2 := string(r.appendOpenMetrics2(nil, esc))
			if err := checkOpenMetrics2(om2); err != nil {
				t.Fatalf("OpenMetrics 2.0, %v: %v in %q", esc, err, om2)
			}
			fams := decodeProto(t, r.appendProtoEscaped(nil, esc))
			labels := fams[0].metrics[0].labels
			var got []string
			for i, l := range labels {
				name := l[:strings.LastIndexByte(l, '=')]
				wantName := names[i]
				if esc != escapeNone {
					wantName = escaped[i][esc]
				}
				if name != wantName || strings.HasPrefix(name, "__") || slices.Contains(got, name) {
					t.Fatalf("protobuf, %v: label names %q, then %q, want %q", esc, got, name, wantName)
				}
				got = append(got, name)
			}
			if len(got) != len(names) {
				t.Fatalf("protobuf, %v: label pairs %q", esc, labels)
			}
		}
	})
}
