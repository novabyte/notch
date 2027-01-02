// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"bytes"
	"cmp"
	"errors"
	"io"
	"maps"
	"math"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"

	"github.com/novabyte/notch"
)

// TestOpenMetrics2Parser decodes the OpenMetrics 2.0 that the handlers serve
// with prometheus/common's decoder, whose parser checks each line against
// the specification's ABNF, and compares the families it decodes with what
// the app recorded: values, histograms, start times, exemplars and metadata,
// of the main registry with the collectors, of the registry with UTF-8 names
// in each escaping scheme, and of the edge registries. It needs no servers,
// so it runs without NOTCH_E2E.
func TestOpenMetrics2Parser(t *testing.T) {
	a, edge := newApp(t), newEdgeApp()
	for range 3 * len(requests) {
		a.tick()
		a.step(t)
	}
	if err := a.waitServed(10 * time.Second); err != nil {
		t.Error(err)
	}

	type target struct {
		reg     string
		r       *notch.Registry
		version string
		scheme  string // the escaping parameter, "" for none
	}
	cases := []target{
		{"main", a.main, "2.0.0", "allow-utf-8"},
		{"main", a.main, "2.0.0-rc", "allow-utf-8"},
		{"edge", edge.main, "2.0.0", "allow-utf-8"},
	}
	for _, s := range []string{"allow-utf-8", "underscores", "dots", "values", ""} {
		cases = append(cases, target{"utf8", a.utf8, "2.0.0", s}, target{"edge-utf8", edge.utf8, "2.0.0", s})
	}
	for _, c := range cases {
		t.Run(c.reg+"/"+c.version+"/"+cmp.Or(c.scheme, "none"), func(t *testing.T) {
			t.Parallel()
			accept := "application/openmetrics-text;version=" + c.version
			if c.scheme != "" {
				accept += ";escaping=" + c.scheme
			}
			fams, body := decodeOpenMetrics2(t, c.r, accept, c.version)
			if fams == nil {
				return
			}
			// OpenMetrics 2.0 quotes UTF-8 names unless asked for a scheme.
			scheme := cmp.Or(c.scheme, "allow-utf-8")
			switch c.reg {
			case "main":
				checkParsedValues(t, &a.exp, "main", fams, scheme)
				checkParsedHistograms(t, &a.exp, "main", fams, scheme)
				checkParsedExemplars(t, &a.exp, fams)
				checkParsedStarts(t, &a.exp, fams)
				checkParsedCollectors(t, fams)
				checkParsedMetadata(t, fams, map[string][3]string{
					"e2e_work_seconds_total":  {"COUNTER", "Seconds of work done.", "seconds"},
					"e2e_escapes_total":       {"COUNTER", escHelp, ""},
					"e2e_func_ticks_total":    {"COUNTER", "Ticks, read from a func.", ""},
					"e2e_classic_seconds":     {"HISTOGRAM", "Classic histogram with negative and zero bounds.", "seconds"},
					"e2e_temperature_celsius": {"GAUGE", "Current temperature.", "celsius"},
					"e2e_func_level_ratio":    {"GAUGE", "A ratio, read from a func.", "ratio"},
				})
				ex := parsedMetric(fams, "e2e_exemplar_requests_total", nil).GetCounter().GetExemplar()
				if trace, _, _ := strings.Cut(exemplarID(ex), "/"); trace != a.exp.lastTrace {
					t.Errorf("exemplar of e2e_exemplar_requests_total %v, want trace %s", ex, a.exp.lastTrace)
				}
			case "utf8":
				checkParsedValues(t, &a.exp, "utf8", fams, scheme)
				checkParsedHistograms(t, &a.exp, "utf8", fams, scheme)
				want := map[string]bool{}
				for _, n := range []string{"app.jobs.processed_total", "app:colon.requests_total", "app.température", "classic_up", "http.server.active_requests", "http.server.request.duration"} {
					want[escape(n, scheme, false)] = true
				}
				if got, w := slices.Sorted(maps.Keys(fams)), slices.Sorted(maps.Keys(want)); !slices.Equal(got, w) {
					t.Errorf("families %q, want %q", got, w)
				}
				checkParsedMetadata(t, fams, map[string][3]string{
					escape("app.jobs.processed_total", scheme, false):     {"COUNTER", "Jobs processed.", ""},
					escape("http.server.request.duration", scheme, false): {"HISTOGRAM", "Duration of HTTP server requests.", ""},
				})
			case "edge":
				checkParsedEdge(t, fams, body)
			case "edge-utf8":
				name := escape("edge.colon", scheme, false)
				m := parsedMetric(fams, name, escapeLabels(labels("k8s:pod", "p1", "a.b", "x"), scheme))
				if len(fams) != 1 || m.GetGauge().GetValue() != 1 {
					t.Errorf("families %v, want the gauge %s 1", slices.Sorted(maps.Keys(fams)), name)
				}
			}
		})
	}
}

// decodeOpenMetrics2 scrapes r's handler with WithOpenMetrics2 and the
// Accept header accept, checks that it answers in OpenMetrics of the
// version, and decodes the answer with the decoder of the media type it
// names, which validates names as its escaping parameter says. It returns
// the families by name, or nil if decoding failed, and the answer.
func decodeOpenMetrics2(t *testing.T, r *notch.Registry, accept, version string) (map[string]*dto.MetricFamily, []byte) {
	t.Helper()
	req := httptest.NewRequest("GET", "/metrics", nil)
	req.Header.Set("Accept", accept)
	w := httptest.NewRecorder()
	r.Handler(notch.WithFormats(notch.FormatText, notch.FormatOpenMetrics, notch.FormatProtobuf, notch.FormatOpenMetrics2)).ServeHTTP(w, req)
	ct, body := w.Header().Get("Content-Type"), w.Body.Bytes()
	f := expfmt.Format(ct)
	if f.FormatType() != expfmt.TypeOpenMetrics || f.Version() != version {
		t.Fatalf("Content-Type %q for Accept %q, want OpenMetrics %s", ct, accept, version)
	}
	start := time.Now()
	fams := map[string]*dto.MetricFamily{}
	dec := expfmt.NewDecoder(bytes.NewReader(body), f)
	for {
		mf := &dto.MetricFamily{}
		err := dec.Decode(mf)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			line := ""
			var pe expfmt.ParseError
			if lines := strings.Split(string(body), "\n"); errors.As(err, &pe) && pe.Line > 0 && pe.Line <= len(lines) {
				line = lines[pe.Line-1]
			}
			t.Errorf("decoding %s: %v\nline: %q", ct, err, line)
			return nil, body
		}
		if fams[mf.GetName()] != nil {
			t.Errorf("family %s decoded twice", mf.GetName())
		}
		fams[mf.GetName()] = mf
	}
	t.Logf("%d families, %d bytes decoded in %v", len(fams), len(body), time.Since(start).Round(time.Millisecond))
	return fams, body
}

func labelPairs(ps []*dto.LabelPair) map[string]string {
	l := map[string]string{}
	for _, p := range ps {
		l[p.GetName()] = p.GetValue()
	}
	return l
}

// parsedMetric returns the metric of the family name with the labels l,
// or nil.
func parsedMetric(fams map[string]*dto.MetricFamily, name string, l map[string]string) *dto.Metric {
	key := labelKey(l)
	for _, m := range fams[name].GetMetric() {
		if labelKey(labelPairs(m.GetLabel())) == key {
			return m
		}
	}
	return nil
}

func exemplarID(x *dto.Exemplar) string {
	l := labelPairs(x.GetLabel())
	return l["trace_id"] + "/" + l["span_id"]
}

func seconds(t interface{ AsTime() time.Time }) float64 {
	return float64(t.AsTime().UnixNano()) / 1e9
}

// checkParsedValues compares the counters and gauges of a registry, and the
// counts of its histograms that the app counts as samples, with what the app
// recorded.
func checkParsedValues(t *testing.T, x *expected, reg string, fams map[string]*dto.MetricFamily, scheme string) {
	t.Helper()
	for _, s := range x.samples {
		if s.reg != reg {
			continue
		}
		name, l := escape(s.name, scheme, false), escapeLabels(s.labels, scheme)
		base, count := strings.CutSuffix(name, "_count")
		count = count && fams[base].GetType() == dto.MetricType_HISTOGRAM
		if !count {
			base = name
		}
		m := parsedMetric(fams, base, l)
		var got float64
		switch {
		case m == nil:
			t.Errorf("%s{%s} missing", name, labelKey(l))
			continue
		case count:
			got = float64(m.GetHistogram().GetSampleCount())
		case m.Counter != nil:
			got = m.GetCounter().GetValue()
		case m.Gauge != nil:
			got = m.GetGauge().GetValue()
		default:
			t.Errorf("%s: type %v", name, fams[name].GetType())
			continue
		}
		if !same(got, s.value) {
			t.Errorf("%s{%s} = %v, want %v", name, labelKey(l), got, s.value)
		}
	}
}

// checkParsedHistograms compares the histograms of a registry with what the
// app recorded: their counts and sums, their classic buckets (none for
// native buckets only) and the counts of their native buckets by sign.
func checkParsedHistograms(t *testing.T, x *expected, reg string, fams map[string]*dto.MetricFamily, scheme string) {
	t.Helper()
	for _, h := range x.hists {
		if h.reg != reg {
			continue
		}
		name, l := escape(h.name, scheme, false), escapeLabels(h.labels, scheme)
		m := parsedMetric(fams, name, l)
		if fams[name].GetType() != dto.MetricType_HISTOGRAM || m == nil {
			t.Errorf("%s{%s}: no histogram in %v", name, labelKey(l), fams[name])
			continue
		}
		ph := m.GetHistogram()
		if ph.GetSampleCount() != h.count || !same(ph.GetSampleSum(), h.sum) {
			t.Errorf("%s{%s}: count %d sum %v, want %d %v", name, labelKey(l), ph.GetSampleCount(), ph.GetSampleSum(), h.count, h.sum)
		}
		got := map[float64]uint64{}
		for _, b := range ph.GetBucket() {
			got[b.GetUpperBound()] = b.GetCumulativeCount()
		}
		want := map[float64]uint64{}
		if h.bounds != nil {
			for i, b := range append(slices.Clone(h.bounds), math.Inf(1)) {
				want[b] = h.cumulative[i]
			}
		}
		if !maps.Equal(got, want) {
			t.Errorf("%s{%s}: classic buckets %v, want %v", name, labelKey(l), got, want)
		}
		zero, pos, neg := ph.GetZeroCount(), deltaTotal(ph.GetPositiveDelta()), deltaTotal(ph.GetNegativeDelta())
		if h.native != (ph.Schema != nil) || h.native && (zero != h.zero || pos != h.pos || neg != h.neg || ph.GetZeroThreshold() <= 0) {
			t.Errorf("%s{%s}: schema %v zero %d positive %d negative %d, want native buckets %v with %d %d %d", name, labelKey(l), ph.Schema, zero, pos, neg, h.native, h.zero, h.pos, h.neg)
		}
		if h.exemplars && len(ph.GetExemplars()) == 0 {
			t.Errorf("%s{%s}: no exemplars", name, labelKey(l))
		}
	}
}

// deltaTotal returns the sum of the counts of native buckets in their
// delta encoding.
func deltaTotal(deltas []int64) uint64 {
	var c, total int64
	for _, d := range deltas {
		c += d
		total += c
	}
	return uint64(total)
}

// checkParsedExemplars checks every exemplar of the main registry against
// what the app recorded, and their order: a histogram with classic buckets
// has those of its buckets, at most one each in their order, and one with
// native buckets only all of its own, sorted by value.
func checkParsedExemplars(t *testing.T, x *expected, fams map[string]*dto.MetricFamily) {
	t.Helper()
	for name, f := range fams {
		for _, m := range f.GetMetric() {
			exs := m.GetHistogram().GetExemplars()
			if c := m.GetCounter().GetExemplar(); c != nil {
				exs = []*dto.Exemplar{c}
			}
			bounds := m.GetHistogram().GetBucket()
			last := -1
			for i, ex := range exs {
				id, v := exemplarID(ex), ex.GetValue()
				want := x.exemplars[id]
				switch {
				case want == nil:
					t.Errorf("%s: exemplar %s wasn't recorded", name, id)
					continue
				case want.metric != name:
					t.Errorf("exemplar %s of %s on %s", id, want.metric, name)
				case !want.http && v != want.value:
					t.Errorf("exemplar %s on %s: value %v, want %v", id, name, v, want.value)
				case math.Abs(seconds(ex.GetTimestamp())-float64(want.at.UnixNano())/1e9) > 1:
					t.Errorf("exemplar %s on %s at %v, recorded at %v", id, name, ex.GetTimestamp().AsTime(), want.at)
				}
				if len(bounds) == 0 {
					if i > 0 && v < exs[i-1].GetValue() {
						t.Errorf("%s: exemplar %v after %v", name, v, exs[i-1].GetValue())
					}
					continue
				}
				b := slices.IndexFunc(bounds, func(b *dto.Bucket) bool { return v <= b.GetUpperBound() })
				if b <= last {
					t.Errorf("%s: exemplar %v in bucket %d after one in bucket %d", name, v, b, last)
				}
				last = b
			}
		}
	}
}

// checkParsedStarts checks the start times of the main registry's counters
// and histograms: when the app created those it noted, none for counter
// funcs and the cgroup's counters, and within the last hour for the
// others.
func checkParsedStarts(t *testing.T, x *expected, fams map[string]*dto.MetricFamily) {
	t.Helper()
	for name, at := range x.created {
		m := parsedMetric(fams, name, nil)
		st := m.GetCounter().GetCreatedTimestamp()
		if m.GetHistogram() != nil {
			st = m.GetHistogram().GetCreatedTimestamp()
		}
		if want := float64(at.UnixNano()) / 1e9; st == nil || math.Abs(seconds(st)-want) > 0.002 {
			t.Errorf("%s: start %v, want %.3f", name, st, want)
		}
	}
	if st := parsedMetric(fams, "e2e_func_ticks_total", nil).GetCounter().GetCreatedTimestamp(); st != nil {
		t.Errorf("e2e_func_ticks_total: start %v, want none for a counter func", st.AsTime())
	}
	for name, f := range fams {
		if !strings.HasPrefix(name, "cgroup_") || f.GetType() != dto.MetricType_COUNTER {
			continue
		}
		for _, m := range f.GetMetric() {
			if st := m.GetCounter().GetCreatedTimestamp(); st != nil {
				t.Errorf("%s: start %v, want none for a cgroup counter", name, st.AsTime())
			}
		}
	}
	for name, f := range fams {
		for _, m := range f.GetMetric() {
			st := m.GetCounter().GetCreatedTimestamp()
			if m.GetHistogram() != nil {
				st = m.GetHistogram().GetCreatedTimestamp()
			}
			if since := time.Since(st.AsTime()); st != nil && (since < 0 || since > time.Hour) {
				t.Errorf("%s: start %v", name, st.AsTime())
			}
		}
	}
}

// checkParsedCollectors checks some families of the collectors, and on
// Linux, macOS and Windows that the counters of the Go runtime and process
// collectors start when the process did (checkParsedStarts checks that the
// cgroup's have no start).
func checkParsedCollectors(t *testing.T, fams map[string]*dto.MetricFamily) {
	t.Helper()
	for _, tc := range []struct {
		name string
		typ  dto.MetricType
	}{
		{"go_goroutines", dto.MetricType_GAUGE},
		{"go_gc_gogc_percent", dto.MetricType_GAUGE},
		{"go_gc_cycles_total_gc_cycles_total", dto.MetricType_COUNTER},
		{"go_memstats_alloc_bytes_total", dto.MetricType_COUNTER},
		{"go_sched_latencies_seconds", dto.MetricType_HISTOGRAM},
		{"go_build_info", dto.MetricType_GAUGE},
		{"notch_scrapes_total", dto.MetricType_COUNTER},
		{"http_server_request_duration_seconds", dto.MetricType_HISTOGRAM},
	} {
		if f := fams[tc.name]; f.GetType() != tc.typ || len(f.GetMetric()) == 0 {
			t.Errorf("%s: %v, want a %v", tc.name, f, tc.typ)
		}
	}
	switch runtime.GOOS {
	case "linux", "windows":
	default:
		return
	}
	if f := fams["process_cpu_seconds_total"]; f.GetType() != dto.MetricType_COUNTER || len(f.GetMetric()) == 0 {
		t.Errorf("process_cpu_seconds_total: %v, want a COUNTER", f)
	}
	counters := []string{"process_cpu_seconds_total", "go_gc_cycles_total_gc_cycles_total", "go_memstats_alloc_bytes_total", "go_sync_mutex_wait_total_seconds_total"}
	start := parsedMetric(fams, "process_start_time_seconds", nil).GetGauge().GetValue()
	if start == 0 {
		t.Error("no process_start_time_seconds")
	}
	for _, c := range counters {
		st := parsedMetric(fams, c, nil).GetCounter().GetCreatedTimestamp()
		if st == nil || math.Abs(seconds(st)-start) > 1e-6 {
			t.Errorf("%s: start %v, want process_start_time_seconds %v", c, st, start)
		}
	}
}

// checkParsedMetadata checks the type, help and unit of families.
func checkParsedMetadata(t *testing.T, fams map[string]*dto.MetricFamily, want map[string][3]string) {
	t.Helper()
	for name, w := range want {
		f := fams[name]
		if got := [3]string{f.GetType().String(), f.GetHelp(), f.GetUnit()}; got != w {
			t.Errorf("metadata of %s: %q, want %q", name, got, w)
		}
	}
}

// checkParsedEdge compares the edge registry, decoded from body, with what
// the edge app recorded.
func checkParsedEdge(t *testing.T, fams map[string]*dto.MetricFamily, body []byte) {
	t.Helper()
	for v, want := range map[string]float64{"nan": math.NaN(), "inf": math.Inf(1), "-inf": math.Inf(-1), "tiny": 5e-324, "big": math.MaxFloat64} {
		if got := parsedMetric(fams, "edge_special", labels("v", v)).GetGauge().GetValue(); !same(got, want) {
			t.Errorf("edge_special{v=%q} = %v, want %v", v, got, want)
		}
	}
	const trace = "00000000000000000000000000000001"
	big := parsedMetric(fams, "edge_big_total", nil).GetCounter()
	if ex := big.GetExemplar(); big.GetValue() != 1<<53+1 || ex.GetValue() != 1<<53+1 || exemplarID(ex) != trace+"/" {
		t.Errorf("edge_big_total: %v, want 2^53+1 with an exemplar of 2^53+1 and the trace ID %s", big, trace)
	}
	// The decoder's float64s can't tell 2^53+1 from 2^53, but the text can.
	var line string
	for l := range strings.Lines(string(body)) {
		if strings.HasPrefix(l, "edge_big_total ") {
			line = l
		}
	}
	if !strings.HasPrefix(line, "edge_big_total 9007199254740993 ") || !strings.Contains(line, `# {trace_id="`+trace+`"} 9007199254740993 `) {
		t.Errorf("edge_big_total line %q, want the value 9007199254740993 and an exemplar of it", line)
	}
	checkParsedMetadata(t, fams, map[string][3]string{
		"edge_bad_help":  {"GAUGE", "Help with invalid UTF-8: \uFFFD end.", ""},
		"edge_big_total": {"COUNTER", "A counter past 2^53.", ""},
	})
	for _, h := range edgeHists {
		ph := parsedMetric(fams, h.name, nil).GetHistogram()
		if ph == nil || float64(ph.GetSampleCount()) != h.count || h.name != "edge_wide_native" && !same(ph.GetSampleSum(), h.sum) {
			t.Errorf("%s: %v, want count %v and sum %v", h.name, ph, h.count, h.sum)
			continue
		}
		var got, want []float64
		for _, b := range ph.GetBucket() {
			got = append(got, float64(b.GetCumulativeCount()))
		}
		if h.bounds != nil {
			want = h.cumulative
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: cumulative counts of classic buckets %v, want %v", h.name, got, want)
		}
		n := ph.GetZeroCount() + deltaTotal(ph.GetPositiveDelta()) + deltaTotal(ph.GetNegativeDelta())
		if h.native != (ph.Schema != nil) || h.native && (n > ph.GetSampleCount() || n < ph.GetSampleCount() && !math.IsNaN(ph.GetSampleSum())) {
			t.Errorf("%s: schema %v and %d in native buckets of %d", h.name, ph.Schema, n, ph.GetSampleCount())
		}
	}
}
