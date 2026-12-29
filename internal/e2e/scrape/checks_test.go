// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// same reports whether a and b are equal, or both NaN, or within 1e-9 of
// each other relative to b.
func same(a, b float64) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.IsNaN(a) && math.IsNaN(b)
	}
	return a == b || math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
}

// mediaFormat returns the format a media type or an Accept entry names:
// openmetrics (1.0), openmetrics2, text or protobuf.
func mediaFormat(contentType string) string {
	mt, _, _ := strings.Cut(contentType, ";")
	switch strings.ToLower(strings.TrimSpace(mt)) {
	case "application/openmetrics-text":
		if v := mediaParams(contentType)["version"]; v == "2.0.0" || v == "2.0.0-rc" {
			return "openmetrics2"
		}
		return "openmetrics"
	case "text/plain":
		return "text"
	case "application/vnd.google.protobuf":
		return "protobuf"
	}
	return ""
}

func mediaParams(s string) map[string]string {
	m := map[string]string{}
	parts := strings.Split(s, ";")
	for _, p := range parts[1:] {
		k, v, _ := strings.Cut(strings.TrimSpace(p), "=")
		m[strings.ToLower(k)] = strings.Trim(v, `"`)
	}
	return m
}

// acceptEntry returns the parameters of the entry of an Accept header that
// names format, with the highest quality, or nil if none does.
func acceptEntry(accept, format string) map[string]string {
	var best map[string]string
	bestQ := -1.0
	for entry := range strings.SplitSeq(accept, ",") {
		if mediaFormat(entry) != format {
			continue
		}
		params := mediaParams(entry)
		q := 1.0
		if v, ok := params["q"]; ok {
			q, _ = strconv.ParseFloat(v, 64)
		}
		if q > bestQ {
			best, bestQ = params, q
		}
	}
	return best
}

// escaping returns the scheme a UTF-8 registry escapes its names with for
// a scrape with the Accept header accept that negotiated format. Without a
// known scheme it's underscores, but OpenMetrics 2.0, which is UTF-8
// native, quotes them.
func escaping(accept, format string) string {
	switch s := acceptEntry(accept, format)["escaping"]; s {
	case "allow-utf-8", "dots", "values", "underscores":
		return s
	}
	if format == "openmetrics2" {
		return "allow-utf-8"
	}
	return "underscores"
}

// scheme returns the escaping scheme of a job's names.
func (e *env) scheme(j job) string {
	if !j.utf8() {
		return "allow-utf-8"
	}
	s := e.rec.get(j.name)
	return escaping(s.accept, j.format)
}

func legacyRune(r rune, i int, label bool) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9' && i > 0 || r == ':' && !label
}

// escape escapes a name as the Prometheus Go client's model.EscapeName
// does, for names that aren't classic.
func escape(name, scheme string, label bool) string {
	classic := name != ""
	for i, r := range name {
		classic = classic && legacyRune(r, i, label)
	}
	if scheme == "allow-utf-8" || classic {
		return name
	}
	var b strings.Builder
	if scheme == "values" {
		b.WriteString("U__")
	}
	for i, r := range name {
		switch {
		case r == '_' && scheme != "underscores":
			b.WriteString("__")
		case r == '.' && scheme == "dots":
			b.WriteString("_dot_")
		case legacyRune(r, i, label):
			b.WriteRune(r)
		case scheme == "values" && utf8.ValidRune(r):
			fmt.Fprintf(&b, "_%x_", r)
		case scheme == "dots":
			b.WriteString("__")
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

func escapeLabels(l map[string]string, scheme string) map[string]string {
	m := make(map[string]string, len(l))
	for k, v := range l {
		m[escape(k, scheme, true)] = v
	}
	return m
}

// le returns the le label value a server stores for the bound b.
func (e *env) le(j job, b float64) string {
	if math.IsInf(b, 1) {
		return "+Inf"
	}
	s := strconv.FormatFloat(b, 'g', -1, 64)
	if e.servers[j.server].major == 2 && j.format == "text" || strings.ContainsAny(s, ".eE") {
		return s
	}
	return s + ".0"
}

// limited reports whether the job hits a limitation of Prometheus 2: asked
// for protobuf without its native-histograms feature flag, it stores a
// histogram with native buckets as a float 0 named after the histogram, and
// drops its classic series.
func (e *env) limited(j job) bool {
	return e.servers[j.server].major == 2 && j.format == "protobuf" && !j.native
}

func (e *env) checkTargets(t *testing.T) {
	for _, s := range serverURLs {
		srv := e.servers[s.id]
		var data struct {
			ActiveTargets []struct {
				Labels    map[string]string `json:"labels"`
				ScrapeURL string            `json:"scrapeUrl"`
				Health    string            `json:"health"`
				LastError string            `json:"lastError"`
			} `json:"activeTargets"`
		}
		if err := srv.get("/api/v1/targets", nil, &data); err != nil {
			t.Errorf("%s: %v", s.id, err)
			continue
		}
		seen := map[string]bool{}
		for _, tg := range data.ActiveTargets {
			name := tg.Labels["job"]
			seen[name] = true
			if j, ok := e.rec.jobs[name]; !ok || j.server != s.id {
				t.Errorf("%s: job %s isn't in the jobs of scrape_test.go for this server", s.id, name)
			}
			if u, err := url.Parse(tg.ScrapeURL); err != nil || u.Path != "/"+name {
				t.Errorf("%s: %s scrapes %s, want the path /%s", s.id, name, tg.ScrapeURL, name)
			}
			if tg.Health != "up" || tg.LastError != "" {
				t.Errorf("%s: %s (%s) is %s: %s", s.id, name, tg.ScrapeURL, tg.Health, tg.LastError)
			}
		}
		for _, j := range jobs {
			if j.server == s.id && !seen[j.name] {
				t.Errorf("%s: no target for job %s, which scrape_test.go expects", s.id, j.name)
			}
		}
	}
}

func (e *env) checkNegotiation(t *testing.T) {
	for _, j := range jobs {
		s := e.rec.get(j.name)
		if s.count == 0 || s.status != 200 {
			t.Errorf("%s: %d scrapes, last status %d", j.name, s.count, s.status)
			continue
		}
		got := mediaFormat(s.contentType)
		if got != j.format {
			t.Errorf("%s: got %q for Accept %q, want %s", j.name, s.contentType, s.accept, j.format)
			continue
		}
		params := mediaParams(s.contentType)
		want := map[string]string{"openmetrics": "1.0.0", "text": "0.0.4"}[j.format]
		switch {
		case j.format == "text" && j.utf8() && acceptEntry(s.accept, "text")["version"] == "1.0.0":
			want = "1.0.0"
		case j.format == "openmetrics2":
			// The version the scraper asked for, 2.0.0 or 2.0.0-rc.
			want = acceptEntry(s.accept, j.format)["version"]
		}
		if j.format == "protobuf" {
			if params["proto"] != "io.prometheus.client.MetricFamily" || params["encoding"] != "delimited" {
				t.Errorf("%s: content type %q", j.name, s.contentType)
			}
		} else if params["version"] != want {
			t.Errorf("%s: content type %q, want version %s", j.name, s.contentType, want)
		}
		wantEsc := ""
		if j.utf8() {
			wantEsc = escaping(s.accept, j.format)
		}
		if params["escaping"] != wantEsc {
			t.Errorf("%s: content type %q for Accept %q, want escaping %q", j.name, s.contentType, s.accept, wantEsc)
		}
		if strings.Contains(s.acceptEncoding, "gzip") != (s.contentEncoding == "gzip") {
			t.Errorf("%s: Content-Encoding %q for Accept-Encoding %q", j.name, s.contentEncoding, s.acceptEncoding)
		}
	}
}

func (e *env) checkValues(t *testing.T, j job) {
	reg := j.registry()
	srv, scheme := e.servers[j.server], e.scheme(j)
	byName := map[string][]*expSample{}
	for _, s := range e.app.exp.samples {
		if s.reg == reg && !(j.nhcb && strings.HasSuffix(s.name, "_seconds_count")) {
			byName[s.name] = append(byName[s.name], s)
		}
	}
	for name, samples := range byName {
		stored := escape(name, scheme, false)
		got, err := srv.series(stored, j.name)
		if err != nil {
			t.Error(err)
			continue
		}
		for _, s := range samples {
			key := labelKey(escapeLabels(s.labels, scheme))
			r, ok := got[key]
			switch {
			case !ok:
				t.Errorf("%s{%s} missing, stored: %v", stored, key, slices.Sorted(maps.Keys(got)))
			case !same(r.value(), s.value):
				t.Errorf("%s{%s} = %v, want %v", stored, key, r.value(), s.value)
			}
		}
	}
}

func (e *env) checkHistograms(t *testing.T, j job) {
	reg := j.registry()
	srv, scheme := e.servers[j.server], e.scheme(j)
	for _, h := range e.app.exp.hists {
		if h.reg != reg {
			continue
		}
		name, l := escape(h.name, scheme, false), escapeLabels(h.labels, scheme)
		var matchers []string
		for _, k := range slices.Sorted(maps.Keys(l)) {
			matchers = append(matchers, strconv.Quote(k)+"="+strconv.Quote(l[k]))
		}
		sel := selector(name, j.name, matchers...)
		key := labelKey(l)
		switch {
		case h.native && e.limited(j):
			got, err := srv.series(name, j.name)
			if r, ok := got[key]; err != nil || !ok || r.value() != 0 {
				t.Errorf("%s{%s}: %v %v, want the float 0 Prometheus 2 stores for a histogram with native buckets over protobuf", name, key, got[key].Value, err)
			}
			e.wantNoClassic(t, srv, j, name, key)
		case j.nhcb:
			e.checkNHCB(t, srv, j, h, name, key)
		default:
			// With the classic buckets kept, a histogram with native buckets
			// only keeps its +Inf bucket, _sum and _count if it has exemplars,
			// since protobuf then writes its +Inf bucket. OpenMetrics 2.0
			// writes no classic buckets for it, so it keeps none.
			wantNative := h.native && j.native
			if !wantNative || j.classic && (h.bounds != nil || h.exemplars && j.format != "openmetrics2") {
				e.checkClassic(t, srv, j, h, name, key)
			} else {
				e.wantNoClassic(t, srv, j, name, key)
			}
			if wantNative {
				e.checkNative(t, srv, j, h, name, key, sel)
			}
		}
	}
}

func (e *env) wantNoClassic(t *testing.T, srv *server, j job, name, key string) {
	t.Helper()
	for _, suffix := range []string{"_bucket", "_count", "_sum"} {
		rs, err := srv.query(selector(name+suffix, j.name))
		if err != nil {
			t.Error(err)
		}
		for _, r := range rs {
			l := own(r.Metric)
			delete(l, "le")
			if labelKey(l) == key {
				t.Errorf("%s%s{%s} stored, want none", name, suffix, key)
			}
		}
	}
}

func (e *env) checkClassic(t *testing.T, srv *server, j job, h *expHist, name, key string) {
	t.Helper()
	bounds, cum := h.bounds, h.cumulative
	if bounds == nil {
		cum = []uint64{h.count}
	}
	rs, err := srv.query(selector(name+"_bucket", j.name))
	if err != nil {
		t.Error(err)
		return
	}
	got := map[string]float64{}
	for _, r := range rs {
		l := own(r.Metric)
		le := l["le"]
		delete(l, "le")
		if labelKey(l) == key {
			got[le] = r.value()
		}
	}
	want := map[string]float64{}
	for i, b := range append(slices.Clone(bounds), math.Inf(1)) {
		want[e.le(j, b)] = float64(cum[i])
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s_bucket{%s}: le to count %v, want %v", name, key, got, want)
	}
	for suffix, v := range map[string]float64{"_sum": h.sum, "_count": float64(h.count)} {
		series, err := srv.series(name+suffix, j.name)
		if r, ok := series[key]; err != nil || !ok || !same(r.value(), v) {
			t.Errorf("%s%s{%s} = %v (%v), want %v", name, suffix, key, series[key].Value, err, v)
		}
	}
}

func (e *env) checkNative(t *testing.T, srv *server, j job, h *expHist, name, key, sel string) {
	t.Helper()
	series, err := srv.series(name, j.name)
	if err != nil {
		t.Error(err)
		return
	}
	nh := series[key].native()
	if nh == nil {
		t.Errorf("%s{%s}: no native histogram stored", name, key)
		return
	}
	lo, hi, n := nh.buckets()
	var zero, pos, neg float64
	for i := range n {
		switch {
		case lo[i] <= 0 && hi[i] >= 0:
			zero += n[i]
		case lo[i] > 0:
			pos += n[i]
		default:
			neg += n[i]
		}
	}
	if parseFloat(nh.Count) != float64(h.count) || !same(parseFloat(nh.Sum), h.sum) || zero != float64(h.zero) || pos != float64(h.pos) || neg != float64(h.neg) {
		t.Errorf("%s{%s}: count %s sum %s zero %v positive %v negative %v, want %d %v %d %d %d", name, key, nh.Count, nh.Sum, zero, pos, neg, h.count, h.sum, h.zero, h.pos, h.neg)
	}
	for _, q := range []struct {
		fn   string
		want float64
	}{{"histogram_count", float64(h.count)}, {"histogram_sum", h.sum}} {
		rs, err := srv.query(q.fn + "(" + sel + ")")
		if err != nil || len(rs) != 1 || !same(rs[0].value(), q.want) {
			t.Errorf("%s(%s) = %v (%v), want %v", q.fn, sel, rs, err, q.want)
		}
	}
	rs, err := srv.query("histogram_quantile(0.5," + sel + ")")
	if err != nil || len(rs) != 1 {
		t.Errorf("histogram_quantile(0.5, %s): %v %v", sel, rs, err)
		return
	}
	m, v := h.median(), rs[0].value()
	for i := range n {
		if m >= lo[i] && m <= hi[i] && v >= lo[i] && v <= hi[i] {
			return
		}
	}
	t.Errorf("histogram_quantile(0.5, %s) = %v, not in the bucket of the median %v", sel, v, m)
}

func (e *env) checkNHCB(t *testing.T, srv *server, j job, h *expHist, name, key string) {
	t.Helper()
	series, err := srv.series(name, j.name)
	if err != nil {
		t.Error(err)
		return
	}
	nh := series[key].native()
	if nh == nil {
		t.Errorf("%s{%s}: no native histogram with custom buckets stored", name, key)
		return
	}
	if parseFloat(nh.Count) != float64(h.count) || !same(parseFloat(nh.Sum), h.sum) {
		t.Errorf("%s{%s}: count %s sum %s, want %d %v", name, key, nh.Count, nh.Sum, h.count, h.sum)
	}
	// The API leaves out empty buckets.
	_, hi, n := nh.buckets()
	bounds := append(slices.Clone(h.bounds), math.Inf(1))
	for i, b := range bounds {
		c := 0.0
		for k := range n {
			if hi[k] <= b {
				c += n[k]
			}
		}
		if c != float64(h.cumulative[i]) {
			t.Errorf("%s{%s}: %v at or below %v, want %d", name, key, c, b, h.cumulative[i])
		}
	}
	for _, u := range hi {
		if !slices.Contains(bounds, u) {
			t.Errorf("%s{%s}: a bucket up to %v, want only the bounds %v", name, key, u, bounds)
		}
	}
	e.wantNoClassic(t, srv, j, name, key)
}

func (e *env) checkExemplars(t *testing.T, j job) {
	srv := e.servers[j.server]
	data, err := srv.exemplars(`{__name__=~"e2e_.*|http_server_request_duration_seconds(_bucket)?",job="`+j.name+`"}`, e.start)
	if err != nil {
		t.Fatal(err)
	}
	count := map[string]int{}
	stored := map[string]bool{} // by series and exemplar ID
	var latest float64
	var latestTrace string
	for _, s := range data {
		metric := s.SeriesLabels["__name__"]
		key := metric
		if metric == "e2e_native_seconds_bucket" {
			key += `{le="` + s.SeriesLabels["le"] + `"}`
		}
		series := metric
		if le, ok := s.SeriesLabels["le"]; ok {
			series += `{le="` + le + `"}`
		}
		for _, x := range s.Exemplars {
			count[key]++
			id := x.Labels["trace_id"] + "/" + x.Labels["span_id"]
			stored[series+"|"+id] = true
			want := e.app.exp.exemplars[id]
			v := parseFloat(x.Value)
			switch {
			case want == nil:
				t.Errorf("%s: exemplar %v wasn't recorded", key, x.Labels)
				continue
			case !strings.HasPrefix(want.metric, strings.TrimSuffix(strings.TrimSuffix(metric, "_bucket"), "_total")):
				t.Errorf("exemplar %s of %s on %s", id, want.metric, metric)
			case !want.http && v != want.value:
				t.Errorf("exemplar %s on %s: value %v, want %v", id, key, v, want.value)
			case math.Abs(x.Timestamp-float64(want.at.UnixMilli())/1000) > 2:
				t.Errorf("exemplar %s on %s at %.3f, recorded at %v", id, key, x.Timestamp, want.at)
			}
			if le, ok := s.SeriesLabels["le"]; ok && !want.http && v > parseFloat(le) {
				t.Errorf("exemplar %s with %v on the bucket le=%q", id, v, le)
			}
			if metric == "e2e_exemplar_requests_total" && x.Timestamp > latest {
				latest, latestTrace = x.Timestamp, x.Labels["trace_id"]
			}
		}
	}
	if j.format == "text" {
		if len(count) > 0 {
			t.Errorf("exemplars from the text format: %v", count)
		}
		return
	}
	want := []string{"e2e_exemplar_requests_total", "e2e_exemplar_cost_dollars_total", "e2e_classic_seconds_bucket", "http_server_request_duration_seconds_bucket"}
	switch {
	case j.nhcb:
		want = []string{"e2e_exemplar_requests_total", "e2e_exemplar_cost_dollars_total", "e2e_classic_seconds", "http_server_request_duration_seconds", "e2e_both_seconds", "e2e_native_seconds"}
	case e.limited(j):
		want = append(want, "e2e_both_seconds", "e2e_native_seconds")
	case !j.native:
		want = append(want, "e2e_both_seconds_bucket", `e2e_native_seconds_bucket{le="+Inf"}`)
	case j.classic:
		want = append(want, "e2e_both_seconds", "e2e_native_seconds", "e2e_both_seconds_bucket")
		if j.format != "openmetrics2" {
			want = append(want, `e2e_native_seconds_bucket{le="+Inf"}`)
		}
	default:
		want = append(want, "e2e_both_seconds", "e2e_native_seconds")
	}
	for _, m := range want {
		if count[m] == 0 {
			t.Errorf("no exemplars on %s, got %v", m, count)
		}
	}
	if latestTrace != e.app.exp.lastTrace {
		t.Errorf("latest exemplar of e2e_exemplar_requests_total %q, want %q", latestTrace, e.app.exp.lastTrace)
	}
	if j.format == "openmetrics2" {
		e.checkLastExemplars(t, j, stored)
	}
}

// om2Exemplar matches an exemplar on an OpenMetrics 2.0 line, with its trace
// and span IDs and its value.
var om2Exemplar = regexp.MustCompile(` # \{trace_id="([0-9a-f]+)",span_id="([0-9a-f]+)"\} (\S+) `)

// checkLastExemplars checks that the server stored every exemplar of the
// histograms with exemplars in the job's last OpenMetrics 2.0 scrape, which
// writes those of a histogram's classic buckets, or all of its own for one
// with native buckets only, on the series each belongs to: the classic
// bucket it's in, and the histogram itself if it's stored as a native one.
func (e *env) checkLastExemplars(t *testing.T, j job, stored map[string]bool) {
	t.Helper()
	body := string(e.rec.get(j.name).text())
	for _, name := range []string{"e2e_classic_seconds", "e2e_both_seconds", "e2e_native_seconds"} {
		h := e.app.exp.hists["main|"+name+"|"]
		var line string
		for l := range strings.Lines(body) {
			if strings.HasPrefix(l, name+" ") {
				line = l
			}
		}
		ms := om2Exemplar.FindAllStringSubmatch(line, -1)
		if len(ms) == 0 || h.bounds == nil && len(ms) < 2 {
			t.Errorf("%d exemplars on %s in the last scrape: %q", len(ms), name, line)
		}
		native := j.nhcb || h.native && j.native
		classic := !j.nhcb && (!native || j.classic && h.bounds != nil)
		for _, m := range ms {
			id, v := m[1]+"/"+m[2], parseFloat(m[3])
			var series []string
			if native {
				series = append(series, name)
			}
			if classic {
				i, _ := slices.BinarySearch(h.bounds, v)
				bound := math.Inf(1)
				if i < len(h.bounds) {
					bound = h.bounds[i]
				}
				series = append(series, name+`_bucket{le="`+e.le(j, bound)+`"}`)
			}
			for _, s := range series {
				if !stored[s+"|"+id] {
					t.Errorf("exemplar %s with %v of the last scrape not stored on %s", id, v, s)
				}
			}
		}
	}
}

func (e *env) checkCreated(t *testing.T) {
	t.Run("series", e.checkCreatedSeries)
	t.Run("zero-ingestion", e.checkZeroIngestion)
	t.Run("start-timestamp", e.checkStartTimestamps)
	t.Run("collectors", e.checkCollectorStarts)
}

// createdAt returns when the app created a family, in Unix seconds.
func (e *env) createdAt(name string) float64 {
	return float64(e.app.exp.created[name].UnixNano()) / 1e9
}

func (e *env) checkCreatedSeries(t *testing.T) {
	for _, j := range []string{"v3-created", "v2-created"} {
		srv := e.servers[e.mustJob(t, j).server]
		for stored, fam := range map[string]string{"e2e_requests_created": "e2e_requests_total", "e2e_work_seconds_created": "e2e_work_seconds_total", "e2e_classic_seconds_created": "e2e_classic_seconds"} {
			rs, err := srv.query(selector(stored, j))
			if want := e.createdAt(fam); err != nil || len(rs) != 1 || math.Abs(rs[0].value()-want) > 0.002 {
				t.Errorf("%s{job=%q} = %v (%v), want %.3f", stored, j, rs, err, want)
			}
		}
	}
	for _, j := range []string{"v3-default", "v2-default", "ct-default", "ct-om-created", "ct-utf8-created", "st-om-created", "om2", "ct-om2", "st-om2"} {
		srv := e.servers[e.mustJob(t, j).server]
		rs, err := srv.query(`{__name__=~".+_created",job="` + j + `"}`)
		if err != nil || len(rs) > 0 {
			t.Errorf("%s: %d series named *_created (%v), want none", j, len(rs), err)
		}
	}
}

func (e *env) checkZeroIngestion(t *testing.T) {
	for j, zero := range map[string]bool{"ct-default": true, "ct-native": true, "ct-om-created": true, "ct-om": false, "ct-text": false, "ct-om2": true} {
		srv := e.servers[e.mustJob(t, j).server]
		for _, m := range []string{"e2e_requests_total", "e2e_work_seconds_total", "e2e_classic_seconds_count"} {
			rs, err := srv.query(selector(m, j) + "[" + e.window() + "]")
			if err != nil || len(rs) != 1 || len(rs[0].Values) < 2 {
				t.Errorf("%s{job=%q}: %v (%v), want a series with 2 samples or more", m, j, rs, err)
				continue
			}
			ts, v := rs[0].Values[0][0].(float64), parseFloat(rs[0].Values[0][1])
			c := e.createdAt(strings.TrimSuffix(m, "_count"))
			if got := v == 0 && math.Abs(ts-c) <= 0.002; got != zero {
				t.Errorf("%s{job=%q}: first sample %v at %.3f, created at %.3f, want a 0 there: %v", m, j, v, ts, c, zero)
			}
		}
	}
	const j = "ct-utf8-created"
	rs, err := e.servers[e.mustJob(t, j).server].query(selector("app.jobs.processed_total", j) + "[" + e.window() + "]")
	if err != nil || len(rs) != 2 {
		t.Errorf("app.jobs.processed_total: %v (%v), want 2 series", rs, err)
	}
	for _, r := range rs {
		if len(r.Values) < 2 || parseFloat(r.Values[0][1]) != 0 {
			t.Errorf("app.jobs.processed_total%v: first samples %v, want a 0", r.Metric, r.Values[:min(2, len(r.Values))])
		}
	}
}

func (e *env) checkStartTimestamps(t *testing.T) {
	for _, j := range []string{"st-proto", "st-om-created", "st-native", "st-text", "st-om2"} {
		srv := e.servers[e.mustJob(t, j).server]
		for _, m := range []string{"e2e_requests_total", "e2e_classic_seconds_count", "e2e_func_ticks_total"} {
			want := e.createdAt(strings.TrimSuffix(m, "_count"))
			if j == "st-text" || m == "e2e_func_ticks_total" {
				want = 0
			}
			rs, err := srv.query("start_timestamp(" + selector(m, j) + ")")
			if err != nil || len(rs) != 1 || math.Abs(rs[0].value()-want) > 0.002 {
				t.Errorf("start_timestamp(%s{job=%q}) = %v (%v), want %.3f", m, j, rs, err, want)
			}
		}
	}
	for _, j := range []string{"st-native", "st-om2"} {
		rs, err := e.servers[e.mustJob(t, j).server].query("start_timestamp(" + selector("e2e_native_seconds", j) + ")")
		if want := e.createdAt("e2e_native_seconds"); err != nil || len(rs) != 1 || math.Abs(rs[0].value()-want) > 0.002 {
			t.Errorf("start_timestamp(e2e_native_seconds{job=%q}) = %v (%v), want %.3f", j, rs, err, want)
		}
	}
}

func (e *env) checkCollectorStarts(t *testing.T) {
	switch runtime.GOOS {
	case "linux", "windows":
	default:
		t.Skip("the collectors' counters start at process_start_time_seconds only on Linux and Windows")
	}
	counters := []string{"process_cpu_seconds_total", "go_gc_cycles_total_gc_cycles_total", "go_memstats_alloc_bytes_total", "go_sync_mutex_wait_total_seconds_total"}
	srv := e.servers[e.mustJob(t, "v2-created").server]
	start, err := srv.series("process_start_time_seconds", "v2-created")
	if err != nil || len(start) != 1 {
		t.Fatalf("process_start_time_seconds: %v %v", start, err)
	}
	want := start[""].value()
	for _, c := range counters {
		name := strings.TrimSuffix(c, "_total") + "_created"
		got, err := srv.series(name, "v2-created")
		if err != nil || got[""].value() != want {
			t.Errorf("%s = %v (%v), want process_start_time_seconds %v", name, got[""].Value, err, want)
		}
	}
	// Prometheus keeps start times in whole milliseconds, truncated,
	// and the process start is in whole microseconds on macOS and
	// Windows.
	for _, j := range []string{"st-proto", "st-om-created", "st-om2"} {
		srv := e.servers[e.mustJob(t, j).server]
		for _, c := range counters {
			rs, err := srv.query("start_timestamp(" + selector(c, j) + ")")
			if err != nil || len(rs) != 1 || math.Abs(rs[0].value()-want) >= 0.001 {
				t.Errorf("start_timestamp(%s{job=%q}) = %v (%v), want %.6f to the millisecond", c, j, rs, err, want)
			}
		}
	}
	// The cgroup's counters have no start time, since its totals may
	// predate the process: no _created sample, and a start timestamp of 0,
	// as for a counter func.
	if e.app.cgroupErr == nil {
		const c = "cgroup_cpu_usage_seconds_total"
		if got, err := srv.series("cgroup_cpu_usage_created", "v2-created"); err != nil || len(got) != 0 {
			t.Errorf("cgroup_cpu_usage_created = %v (%v), want none", got, err)
		}
		for _, j := range []string{"st-proto", "st-om-created", "st-om2"} {
			rs, err := e.servers[e.mustJob(t, j).server].query("start_timestamp(" + selector(c, j) + ")")
			if err != nil || len(rs) != 1 || rs[0].value() != 0 {
				t.Errorf("start_timestamp(%s{job=%q}) = %v (%v), want 0", c, j, rs, err)
			}
		}
	}
}

// checkNames checks the names stored from a registry with UTF-8 names.
func (e *env) checkNames(t *testing.T, j job) {
	scheme := e.scheme(j)
	want := map[string]bool{}
	if j.registry() == "edge-utf8" {
		want[escape("edge.colon", scheme, false)] = true
	} else {
		for _, n := range []string{"app.jobs.processed_total", "app:colon.requests_total", "app.température", "classic_up", "http.server.active_requests"} {
			want[escape(n, scheme, false)] = true
		}
		h := escape("http.server.request.duration", scheme, false)
		if j.native || j.nhcb || e.limited(j) {
			want[h] = true
		}
		if !j.native && !j.nhcb && !e.limited(j) || j.classic {
			want[h+"_bucket"], want[h+"_count"], want[h+"_sum"] = true, true, true
		}
	}
	var names []string
	err := e.servers[j.server].get("/api/v1/label/__name__/values", url.Values{"match[]": {`{job="` + j.name + `"}`}}, &names)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, n := range names {
		if n != "up" && !strings.HasPrefix(n, "scrape_") {
			got[n] = true
		}
	}
	if !maps.Equal(got, want) {
		t.Errorf("names %v, want %v (escaping %s)", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)), scheme)
	}
}

func (e *env) checkMetadata(t *testing.T, j job) {
	srv := e.servers[j.server]
	type meta struct{ typ, help, unit string }
	units := j.format == "openmetrics" || j.format == "openmetrics2" || j.format == "protobuf" && srv.major >= 3
	unit := func(u string) string {
		if units {
			return u
		}
		return ""
	}
	var want map[string]meta
	switch j.registry() {
	case "main":
		want = map[string]meta{
			"e2e_work_seconds":        {"counter", "Seconds of work done.", unit("seconds")},
			"e2e_escapes":             {"counter", escHelp, ""},
			"e2e_classic_seconds":     {"histogram", "Classic histogram with negative and zero bounds.", unit("seconds")},
			"e2e_temperature_celsius": {"gauge", "Current temperature.", unit("celsius")},
			"e2e_func_level_ratio":    {"gauge", "A ratio, read from a func.", unit("ratio")},
		}
	case "edge":
		want = map[string]meta{"edge_bad_help": {"gauge", "Help with invalid UTF-8: \uFFFD end.", ""}}
	default:
		return
	}
	var data []struct {
		Metric string `json:"metric"`
		Type   string `json:"type"`
		Help   string `json:"help"`
		Unit   string `json:"unit"`
	}
	if err := srv.get("/api/v1/targets/metadata", url.Values{"match_target": {`{job="` + j.name + `"}`}}, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]meta{}
	for _, m := range data {
		got[m.Metric] = meta{m.Type, m.Help, m.Unit}
	}
	find := func(names ...string) (meta, bool) {
		for _, n := range names {
			if m, ok := got[n]; ok {
				return m, true
			}
		}
		return meta{}, false
	}
	for name, w := range want {
		names := []string{name, name + "_total"}
		if j.format == "openmetrics2" && w.typ == "counter" {
			// OpenMetrics 2.0 names a counter's family after its samples.
			names = names[1:]
			if _, ok := got[name]; ok {
				t.Errorf("metadata of %s stored under %s too", names[0], name)
			}
		}
		m, ok := find(names...)
		if !ok || m != w {
			t.Errorf("metadata of %s: %+v (found %v), want %+v", names[0], m, ok, w)
		}
	}
}

// checkHTTPMetrics checks the request counts of the HTTP histograms
// stored as native histograms with custom buckets, which checkValues
// doesn't see as _count samples, and the requests in flight.
func (e *env) checkHTTPMetrics(t *testing.T, j job) {
	srv := e.servers[j.server]
	for _, side := range []string{"server", "client"} {
		name := "http_" + side + "_request_duration_seconds"
		for _, s := range e.app.exp.samples {
			if !j.nhcb || s.name != name+"_count" {
				continue
			}
			key := labelKey(s.labels)
			q := "histogram_count(" + selector(name, j.name) + ")"
			rs, err := srv.query(q)
			if err != nil {
				t.Error(err)
				continue
			}
			found := false
			for _, r := range rs {
				if labelKey(own(r.Metric)) == key {
					found = true
					if r.value() != s.value {
						t.Errorf("%s{%s} = %v, want %v", q, key, r.value(), s.value)
					}
				}
			}
			if !found {
				t.Errorf("%s: no series {%s}", q, key)
			}
		}
		rs, err := srv.query(selector("http_"+side+"_active_requests", j.name))
		if err != nil || len(rs) != 1 || rs[0].value() != 0 {
			t.Errorf("http_%s_active_requests = %v (%v), want 0", side, rs, err)
		}
	}
}

func (e *env) checkCollectors(t *testing.T) {
	for _, name := range []string{"v3-default", "v3-native", "om2", "v2-default", "v2nh-default"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e.checkCollectorsJob(t, e.mustJob(t, name))
		})
	}
}

func (e *env) checkCollectorsJob(t *testing.T, j job) {
	srv, w := e.servers[j.server], "["+e.window()+"]"
	sel := `{job="` + j.name + `"}`
	check := func(q, want string, ok func(float64) bool) {
		rs, err := srv.query(q)
		if err != nil || len(rs) != 1 || !ok(rs[0].value()) {
			t.Errorf("%s = %v (%v), want %s", q, rs, err, want)
		}
	}
	positive := func(v float64) bool { return v > 0 }
	one := func(v float64) bool { return v == 1 }
	elapsed := time.Since(e.start).Seconds()
	for _, q := range []string{
		"go_goroutines", "go_threads", "go_memstats_heap_alloc_bytes", "go_memstats_sys_bytes", "go_memstats_heap_objects",
		"go_memstats_next_gc_bytes", "go_gc_heap_goal_bytes", "go_sched_gomaxprocs_threads", "go_gc_gogc_percent", "go_gc_gomemlimit_bytes",
	} {
		check(q+sel, "a positive value", positive)
	}
	check("rate(go_memstats_alloc_bytes_total"+sel+w+")", "a positive rate", positive)
	check("increase(go_gc_cycles_total_gc_cycles_total"+sel+w+")", "2 or more", func(v float64) bool { return v >= 2 })
	check("time() - go_memstats_last_gc_time_seconds"+sel, fmt.Sprintf("0 or more and less than the %.1f s since the test started", elapsed), func(v float64) bool { return v >= 0 && v < elapsed })
	check("go_memstats_sys_bytes"+sel+" - go_memstats_heap_alloc_bytes"+sel, "a positive value", positive)
	check("histogram_quantile(0.99, sum by (le) (rate(go_sched_latencies_seconds_bucket"+sel+w+")))", "0 or more", func(v float64) bool { return v >= 0 })
	check("go_info"+sel, "1", one)
	check("go_build_info"+sel, "1", one)
	check(`notch_series{family="e2e_capped_total",job="`+j.name+`"}`, "3", func(v float64) bool { return v == 3 })
	check("notch_scrapes_total"+sel, "a positive value", positive)
	check("rate(notch_scrape_duration_seconds_total"+sel+w+")", "a positive rate", positive)
	for _, absent := range []string{"go_gc_duration_seconds", "go_memstats_alloc_bytes"} {
		if rs, err := srv.query(absent + sel); err != nil || len(rs) > 0 {
			t.Errorf("%s: %v (%v), documented as left out", absent, rs, err)
		}
	}
	switch runtime.GOOS {
	case "linux", "windows":
	default:
		return
	}
	check("process_max_fds"+sel, "a positive value", positive)
	check("process_open_fds"+sel, "a positive value", positive)
	check("rate(process_cpu_seconds_total"+sel+w+")", "a positive rate", positive)
	if runtime.GOOS == "linux" {
		check("process_virtual_memory_max_bytes"+sel, "a positive value", positive)
	}
	check("process_resident_memory_bytes"+sel, "more than 1e6", func(v float64) bool { return v > 1e6 })
	check("process_virtual_memory_bytes"+sel, "a positive value", positive)
	check("process_start_time_seconds"+sel, fmt.Sprintf("in the hour up to %d", e.start.Unix()+1), func(v float64) bool {
		return v <= float64(e.start.Unix()+1) && v > float64(e.start.Add(-time.Hour).Unix())
	})
	if runtime.GOOS != "linux" {
		return
	}
	dir, cgroup2 := cgroupDir()
	switch {
	case !cgroup2:
		t.Log("no cgroup v2: cgroup metrics not checked")
		return
	case e.app.cgroupErr != nil:
		t.Fatalf("RegisterCgroup: %v", e.app.cgroupErr)
	}
	if _, err := os.Stat(filepath.Join(dir, "cpu.stat")); err == nil {
		check("rate(cgroup_cpu_usage_seconds_total"+sel+w+")", "a positive rate", positive)
	}
	for metric, file := range map[string]string{"cgroup_cpu_limit_cores": "cpu.max", "cgroup_memory_limit_bytes": "memory.max"} {
		want, ok := cgroupLimit(filepath.Join(dir, file))
		rs, err := srv.query(metric + sel)
		switch {
		case err != nil:
			t.Error(err)
		case !ok && len(rs) > 0:
			t.Errorf("%s = %v without %s", metric, rs[0].value(), file)
		case ok && (len(rs) != 1 || rs[0].value() != want):
			t.Errorf("%s = %v, %s gives %v", metric, rs, file, want)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "memory.current")); err == nil {
		check("cgroup_memory_usage_bytes"+sel, "a positive value", positive)
	}
}

// cgroupDir returns the cgroup v2 directory of the process, if it's in
// one.
func cgroupDir() (string, bool) {
	if _, err := os.Stat("/sys/fs/cgroup/cgroup.controllers"); err != nil {
		return "", false
	}
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", false
	}
	for line := range strings.Lines(string(b)) {
		if path, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok {
			return filepath.Join("/sys/fs/cgroup", path), true
		}
	}
	return "", false
}

// cgroupLimit returns the limit a cpu.max or memory.max file sets, in cores
// or bytes, +Inf for max.
func cgroupLimit(path string) (float64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return 0, false
	}
	if f[0] == "max" {
		return math.Inf(1), true
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return 0, false
	}
	if len(f) == 2 {
		period, err := strconv.ParseFloat(f[1], 64)
		if err != nil || period == 0 {
			return 0, false
		}
		v /= period
	}
	return v, true
}

// An edgeHist is a histogram of the edge app: its classic bounds and
// cumulative counts, with +Inf, count, sum and whether it has native
// buckets.
type edgeHist struct {
	name       string
	bounds     []float64
	cumulative []float64
	count, sum float64
	native     bool
}

var edgeHists = []edgeHist{
	{"edge_nan_classic", []float64{1, 2}, []float64{1, 1, 2}, 2, math.NaN(), false},
	{"edge_nan_native", nil, []float64{2}, 2, math.NaN(), true},
	{"edge_inf_native", nil, []float64{3}, 3, math.NaN(), true},
	{"edge_inf_both", []float64{1}, []float64{1, 2}, 2, math.Inf(1), true},
	// Its sum cancels 1e300 and depends on the stripes the observations
	// land in, so it isn't checked.
	{"edge_wide_native", nil, []float64{5}, 5, 0, true},
}

func (e *env) checkEdge(t *testing.T, j job) {
	srv := e.servers[j.server]
	if j.registry() == "edge-utf8" {
		scheme := e.scheme(j)
		series, err := srv.series(escape("edge.colon", scheme, false), j.name)
		key := labelKey(escapeLabels(labels("k8s:pod", "p1", "a.b", "x"), scheme))
		if r, ok := series[key]; err != nil || !ok || r.value() != 1 {
			t.Errorf("edge.colon (%s): %v (%v), want {%s} 1", scheme, slices.Sorted(maps.Keys(series)), err, key)
		}
		return
	}
	special := map[string]float64{"nan": math.NaN(), "inf": math.Inf(1), "-inf": math.Inf(-1), "tiny": 5e-324, "big": math.MaxFloat64}
	if series, err := srv.series("edge_special", j.name); err != nil {
		t.Error(err)
	} else {
		for v, want := range special {
			if r, ok := series[labelKey(labels("v", v))]; !ok || !same(r.value(), want) {
				t.Errorf("edge_special{v=%q} = %v, want %v", v, r.Value, want)
			}
		}
	}
	// Stored as a float64, 2^53+1 can't be told from 2^53.
	for name, want := range map[string]float64{"edge_big_total": 1<<53 + 1, "edge_bad_help": 1} {
		got, err := srv.series(name, j.name)
		if err != nil || got[""].value() != want {
			t.Errorf("%s = %v (%v), want %v", name, got[""].Value, err, want)
		}
	}
	if j.format != "text" {
		const trace = "00000000000000000000000000000001"
		data, err := srv.exemplars(selector("edge_big_total", j.name), e.start)
		if err != nil || len(data) != 1 || len(data[0].Exemplars) == 0 {
			t.Errorf("exemplars of edge_big_total: %v (%v), want one", data, err)
		} else if x := data[0].Exemplars[0]; !maps.Equal(x.Labels, map[string]string{"trace_id": trace}) || parseFloat(x.Value) != 1<<53+1 {
			t.Errorf("exemplar of edge_big_total: %v %s, want {trace_id=%q} 2^53+1", x.Labels, x.Value, trace)
		}
	}
	for _, h := range edgeHists {
		switch {
		case j.nhcb || h.native && j.native:
			got, err := srv.series(h.name, j.name)
			nh := got[""].native()
			if err != nil || nh == nil {
				t.Errorf("%s: %v (%v), want a native histogram with count %v and sum %v", h.name, got[""].Histogram, err, h.count, h.sum)
				continue
			}
			if parseFloat(nh.Count) != h.count || h.name != "edge_wide_native" && !same(parseFloat(nh.Sum), h.sum) {
				t.Errorf("%s: count %s sum %s, want %v and %v", h.name, nh.Count, nh.Sum, h.count, h.sum)
			}
			if !j.nhcb && h.name == "edge_wide_native" {
				lo, hi, n := nh.buckets()
				for i := range n {
					if lo[i] <= 0 && hi[i] >= 0 && n[i] != 2 {
						t.Errorf("edge_wide_native: %v in the zero bucket, want 2", n[i])
					}
				}
			}
		default:
			bucket, err := srv.series(h.name+"_bucket", j.name)
			if err != nil {
				t.Error(err)
			}
			want := map[string]float64{}
			for i, b := range append(slices.Clone(h.bounds), math.Inf(1)) {
				want[labelKey(labels("le", e.le(j, b)))] = h.cumulative[i]
			}
			got := map[string]float64{}
			for k, r := range bucket {
				got[k] = r.value()
			}
			if !maps.Equal(got, want) {
				t.Errorf("%s_bucket: %v, want %v", h.name, got, want)
			}
			count, err1 := srv.series(h.name+"_count", j.name)
			sum, err2 := srv.series(h.name+"_sum", j.name)
			if err := errors.Join(err1, err2); err != nil || count[""].value() != h.count || h.name != "edge_wide_native" && !same(sum[""].value(), h.sum) {
				t.Errorf("%s: count %v sum %v (%v), want %v and %v", h.name, count[""].Value, sum[""].Value, err, h.count, h.sum)
			}
		}
	}
}

// checkPromtool checks the results of promtool check metrics on the text
// format of the registries, which compose.yaml's promtool services post.
func (e *env) checkPromtool(t *testing.T) {
	want := map[string]string{
		"main": "exit 0\n",
		"edge": "exit 0\n",
		"utf8": "app:colon_requests_total metric names should not contain ':'\nexit 3\n",
	}
	deadline := time.Now().Add(30 * time.Second)
	for _, tool := range []string{"v3", "v2"} {
		for handler, w := range want {
			key := handler + "/" + tool
			var got string
			err := waitFor(time.Until(deadline), func() error {
				var ok bool
				if got, ok = e.rec.lintResult(key); !ok {
					return errors.New("no result yet")
				}
				return nil
			})
			if err != nil {
				t.Errorf("promtool %s on %s: %v", tool, handler, err)
			} else if got != w {
				t.Errorf("promtool %s check metrics on %s:\n%s\nwant:\n%s", tool, handler, got, w)
			}
		}
	}
}

// checkServerHealth checks the servers' counters of rejected samples and
// exemplars.
func (e *env) checkServerHealth(t *testing.T) {
	for _, s := range serverURLs {
		m, err := e.servers[s.id].selfMetrics()
		if err != nil {
			t.Errorf("%s: %v", s.id, err)
			continue
		}
		for _, name := range []string{
			"prometheus_target_scrapes_sample_out_of_order_total",
			"prometheus_target_scrapes_sample_duplicate_timestamp_total",
			"prometheus_target_scrapes_sample_out_of_bounds_total",
			"prometheus_target_scrapes_exemplar_out_of_order_total",
			"prometheus_target_scrapes_exceeded_sample_limit_total",
			"prometheus_tsdb_exemplar_out_of_order_exemplars_total",
		} {
			if v, ok := m[name]; !ok || v != 0 {
				t.Errorf("%s: %s = %v (found %v)", s.id, name, v, ok)
			}
		}
		if m["prometheus_config_last_reload_successful"] != 1 {
			t.Errorf("%s: the configuration didn't load", s.id)
		}
	}
}
