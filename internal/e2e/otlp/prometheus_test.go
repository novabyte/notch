// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch/otlp"
	"google.golang.org/protobuf/encoding/protowire"
)

// promName is name as Prometheus' default OTLP translation,
// UnderscoreEscapingWithSuffixes, stores it: it splits the name into words
// of ASCII letters, digits and colons, appends the word of the unit if
// it's missing (ratio only for gauges), and drops the total words of a
// counter's name before it appends total.
func promName(name, kind string, monotonic bool, ucum string) string {
	words := strings.FieldsFunc(name, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == ':')
	})
	word := ""
	for _, w := range unitWords {
		if w[0] == ucum {
			word = w[1]
		}
	}
	if word != "" && (word != "ratio" || kind == "gauge") && !slices.Contains(words, word) {
		words = append(words, word)
	}
	if kind == "sum" && monotonic {
		words = append(slices.DeleteFunc(words, func(w string) bool { return w == "total" }), "total")
	}
	return strings.Join(words, "_")
}

func promLabels(attrs map[string]string) map[string]string {
	m := map[string]string{}
	for k, v := range attrs {
		m[escapeName(k)] = v
	}
	return m
}

var promAnswers atomic.Int64

type promResult struct {
	Metric    map[string]string `json:"metric"`
	Value     []any             `json:"value"`
	Histogram []json.RawMessage `json:"histogram"`
}

type promHistogram struct {
	Count   string  `json:"count"`
	Sum     string  `json:"sum"`
	Buckets [][]any `json:"buckets"`
}

func (r promResult) float() float64 {
	if len(r.Value) != 2 {
		return math.NaN()
	}
	s, _ := r.Value[1].(string)
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return math.NaN()
	}
	return v
}

func (r promResult) histogram() (*promHistogram, error) {
	if len(r.Histogram) != 2 {
		return nil, fmt.Errorf("not a native histogram: %v", r.Value)
	}
	h := new(promHistogram)
	return h, json.Unmarshal(r.Histogram[1], h)
}

// promAPI gets a path of Prometheus' HTTP API and decodes its data into
// v.
func promAPI(t *testing.T, s *servers, path string, params url.Values, v any) error {
	t.Helper()
	u := s.prometheus + path + "?" + params.Encode()
	b, err := get(t.Context(), u)
	artifact(t, fmt.Sprintf("prometheus-%03d.json", promAnswers.Add(1)), append(fmt.Appendf(nil, "%s\n", u), b...))
	var res struct {
		Status string          `json:"status"`
		Error  string          `json:"error"`
		Data   json.RawMessage `json:"data"`
	}
	if jerr := json.Unmarshal(b, &res); jerr != nil {
		if err != nil {
			return err
		}
		return jerr
	}
	if res.Status != "success" {
		return fmt.Errorf("%s: %s", path, res.Error)
	}
	return json.Unmarshal(res.Data, v)
}

func promQuery(t *testing.T, s *servers, q string) ([]promResult, error) {
	t.Helper()
	var data struct {
		Result []promResult `json:"result"`
	}
	err := promAPI(t, s, "/api/v1/query", url.Values{"query": {q}}, &data)
	return data.Result, err
}

func waitSamples(t *testing.T, s *servers, run string, n int) {
	t.Helper()
	q := fmt.Sprintf(`count_over_time(e2e_requests_total{instance=%q}[1h])`, run)
	waitFor(t, "Prometheus to store the exports", 30*time.Second, func() (bool, string) {
		r, err := promQuery(t, s, q)
		if err != nil {
			return false, err.Error()
		}
		if len(r) != 1 {
			return false, fmt.Sprintf("%d series", len(r))
		}
		return r[0].float() == float64(n), fmt.Sprintf("%v samples", r[0].float())
	})
}

// promSample is a sample Prometheus should store for a series of the app:
// a value, or the observations of a native histogram.
type promSample struct {
	name   string
	labels map[string]string
	value  float64
	native []float64
	scale  int
}

func (p promSample) key() string { return p.name + "{" + labelsKey(p.labels) + "}" }

// promName returns the name of the family in Prometheus, without the
// suffixes of a classic histogram's series.
func (f *family) promName() string {
	switch f.kind {
	case counterKind, floatCounterKind, counterFuncKind:
		return promName(f.name, "sum", true, f.ucum)
	case histogramKind:
		return promName(f.name, "histogram", false, f.ucum)
	}
	return promName(f.name, "gauge", false, f.ucum)
}

// promSamples returns the samples of a series of the app over the window.
func (f *family) promSamples(s *series, w window) []promSample {
	labels := promLabels(s.attrs)
	name := f.promName()
	switch f.kind {
	case counterKind:
		return []promSample{{name: name, labels: labels, value: float64(s.counter(w))}}
	case floatCounterKind:
		return []promSample{{name: name, labels: labels, value: s.floatCounter(w)}}
	case counterFuncKind:
		return []promSample{{name: name, labels: labels, value: s.value(w.to) - s.value(w.from)}}
	case gaugeKind, gaugeFuncKind:
		return []promSample{{name: name, labels: labels, value: s.value(w.to)}}
	case intGaugeKind:
		// Prometheus stores float64s, so integers beyond 2^53 round.
		return []promSample{{name: name, labels: labels, value: float64(s.ivalue(w.to))}}
	}
	vs := s.observations(w)
	if f.native {
		return []promSample{{name: name, labels: labels, native: vs, scale: f.scale}}
	}
	out := []promSample{
		{name: name + "_count", labels: labels, value: float64(len(vs))},
	}
	if !hasNegative(vs) {
		out = append(out, promSample{name: name + "_sum", labels: labels, value: sumOf(vs)})
	}
	for i := 0; i <= len(f.bounds); i++ {
		le, bound := "+Inf", math.Inf(1)
		if i < len(f.bounds) {
			le, bound = strconv.FormatFloat(f.bounds[i], 'f', -1, 64), f.bounds[i]
		}
		n := 0
		for _, v := range vs {
			if v <= bound {
				n++
			}
		}
		l := maps.Clone(labels)
		l["le"] = le
		out = append(out, promSample{name: name + "_bucket", labels: l, value: float64(n)})
	}
	return out
}

// checkProm compares what Prometheus answered for a sample with what it
// should be.
func checkProm(t *testing.T, want promSample, got promResult) {
	t.Helper()
	if want.native == nil {
		if v := got.float(); !near(v, want.value) {
			t.Errorf("%s: %v, want %v", want.key(), v, want.value)
		}
		return
	}
	h, err := got.histogram()
	if err != nil {
		t.Errorf("%s: %v", want.key(), err)
		return
	}
	count, _ := strconv.ParseFloat(h.Count, 64)
	sum, _ := strconv.ParseFloat(h.Sum, 64)
	wantSum := sumOf(want.native)
	if hasNegative(want.native) {
		wantSum = 0
	}
	if count != float64(len(want.native)) || !near(sum, wantSum) {
		t.Errorf("%s: count %v and sum %v, want %d and %v", want.key(), count, sum, len(want.native), wantSum)
	}
	scales := []int{want.scale}
	if want.scale == anyScale {
		scales = []int{8, 7, 6, 5, 4, 3, 2, 1, 0, -1, -2, -3, -4}
	}
	for _, scale := range scales {
		if promBucketsMatch(h.Buckets, want.native, scale) {
			return
		}
	}
	t.Errorf("%s: buckets %v don't hold %v at the scale %d", want.key(), h.Buckets, want.native, want.scale)
}

// promBucketsMatch reports whether the buckets of a native histogram in an
// answer of Prometheus, [boundary rule, lower, upper, count], are those of
// the observations at the scale.
func promBucketsMatch(got [][]any, vs []float64, scale int) bool {
	zero, pos, neg := nativeBuckets(vs, scale)
	type bucket struct{ lower, upper, count float64 }
	var want []bucket
	bound := func(i int) float64 { return math.Exp2(float64(i) * math.Ldexp(1, -scale)) }
	if zero > 0 {
		want = append(want, bucket{-zeroThreshold, zeroThreshold, float64(zero)})
	}
	for i, n := range pos {
		want = append(want, bucket{bound(i), bound(i + 1), float64(n)})
	}
	for i, n := range neg {
		want = append(want, bucket{-bound(i + 1), -bound(i), float64(n)})
	}
	if len(got) != len(want) {
		return false
	}
	for _, g := range got {
		if len(g) != 4 {
			return false
		}
		var b [3]float64
		for i := range b {
			s, _ := g[i+1].(string)
			b[i], _ = strconv.ParseFloat(s, 64)
		}
		if !slices.ContainsFunc(want, func(w bucket) bool {
			return near(w.lower, b[0]) && near(w.upper, b[1]) && w.count == b[2]
		}) {
			return false
		}
	}
	return true
}

// sentMetrics returns the names, units, and kinds of the metrics an exporter
// sends, decoded from its protobuf encoding.
func sentMetrics(t *testing.T, exp *otlp.Exporter) []metric {
	t.Helper()
	var out []metric
	walkPB := func(b []byte, fn func(protowire.Number, protowire.Type, uint64, []byte)) {
		for len(b) > 0 {
			num, typ, n := protowire.ConsumeTag(b)
			if n < 0 {
				t.Fatalf("protowire tag: %v", protowire.ParseError(n))
			}
			b = b[n:]
			switch typ {
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b)
				if m < 0 {
					t.Fatalf("protowire varint: %v", protowire.ParseError(m))
				}
				fn(num, typ, v, nil)
				b = b[m:]
			case protowire.BytesType:
				data, m := protowire.ConsumeBytes(b)
				if m < 0 {
					t.Fatalf("protowire bytes: %v", protowire.ParseError(m))
				}
				fn(num, typ, 0, data)
				b = b[m:]
			default:
				m := protowire.ConsumeFieldValue(num, typ, b)
				if m < 0 {
					t.Fatalf("protowire field: %v", protowire.ParseError(m))
				}
				fn(num, typ, 0, nil)
				b = b[m:]
			}
		}
	}
	raw, err := exp.AppendRequest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	walkPB(raw, func(num protowire.Number, _ protowire.Type, _ uint64, rm []byte) {
		if num != 1 { // resource_metrics
			return
		}
		walkPB(rm, func(num protowire.Number, _ protowire.Type, _ uint64, sm []byte) {
			if num != 2 { // scope_metrics
				return
			}
			walkPB(sm, func(num protowire.Number, _ protowire.Type, _ uint64, mb []byte) {
				if num != 2 { // metrics
					return
				}
				var m metric
				walkPB(mb, func(num protowire.Number, _ protowire.Type, _ uint64, d []byte) {
					switch num {
					case 1:
						m.Name = string(d)
					case 2:
						m.Description = string(d)
					case 3:
						m.Unit = string(d)
					case 5:
						m.Gauge = &data{}
					case 7:
						md := &data{}
						walkPB(d, func(num protowire.Number, _ protowire.Type, v uint64, _ []byte) {
							if num == 3 { // is_monotonic
								md.IsMonotonic = v != 0
							}
						})
						m.Sum = md
					case 9:
						md := &data{}
						walkPB(d, func(num protowire.Number, _ protowire.Type, _ uint64, dp []byte) {
							if num != 1 { // data_points
								return
							}
							var p point
							walkPB(dp, func(num protowire.Number, _ protowire.Type, _ uint64, _ []byte) {
								if num == 5 { // sum
									p.HasSum = true
								}
							})
							md.DataPoints = append(md.DataPoints, p)
						})
						m.Histogram = md
					case 10:
						m.ExponentialHistogram = &data{}
					}
				})
				out = append(out, m)
			})
		})
	})
	return out
}

// TestPrometheus pushes to Prometheus' OTLP receiver and queries what it
// stored.
func TestPrometheus(t *testing.T) {
	s := setup(t)
	testPromCumulative(t, s)
}

func testPromCumulative(t *testing.T, s *servers) {
	t.Parallel()
	run := runID(t)
	a := newApp(t, appOptions{collectors: true, units: true})
	exp := newExporter(t, a, otlp.Config{Endpoint: s.prometheus + "/api/v1/otlp/v1/metrics", Resource: map[string]string{
		"service.name": "e2e-otlp", "service.namespace": "metrics-e2e", "service.instance.id": run, "deployment.environment": "e2e"}})
	// The series start a millisecond before the first sample, so their
	// start timestamps stand on their own.
	a.step(1)
	waitNextMillisecond(time.Now())
	a.export(t, exp, []int{1, 2, 3})
	om := a.openMetrics(t)
	sent := sentMetrics(t, exp)
	waitSamples(t, s, run, 3)

	t.Run("names", func(t *testing.T) { checkPromNames(t, s, run, sent) })
	t.Run("values", func(t *testing.T) { checkPromValues(t, s, run, a) })
	t.Run("exemplars", func(t *testing.T) { checkPromExemplars(t, s, run, a) })
	t.Run("start timestamps", func(t *testing.T) { checkPromStarts(t, s, run, a, sent, om) })
}

// checkPromNames checks the names of the run's series in Prometheus.
func checkPromNames(t *testing.T, s *servers, run string, sent []metric) {
	want := map[string]bool{"target_info": true}
	for _, m := range sent {
		d, kind := m.data()
		name := promName(m.Name, kind, d.IsMonotonic, m.Unit)
		if kind == "histogram" {
			want[name+"_bucket"], want[name+"_count"] = true, true
			for _, p := range d.DataPoints {
				if p.HasSum {
					want[name+"_sum"] = true
					break
				}
			}
		} else {
			want[name] = true
		}
	}
	var got []string
	if err := promAPI(t, s, "/api/v1/label/__name__/values", url.Values{"match[]": {fmt.Sprintf(`{instance=%q}`, run)}}, &got); err != nil {
		t.Fatal(err)
	}
	if w := slices.Sorted(maps.Keys(want)); !slices.Equal(got, w) {
		t.Errorf("names in Prometheus:\n%v\nwant:\n%v", got, w)
	}
}

// checkPromValues checks the samples of the run's series in Prometheus
// after the third tick.
func checkPromValues(t *testing.T, s *servers, run string, a *app) {
	res, err := promQuery(t, s, fmt.Sprintf(`{instance=%q,job="metrics-e2e/e2e-otlp"}`, run))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]promResult{}
	for _, r := range res {
		l := maps.Clone(r.Metric)
		name := l["__name__"]
		delete(l, "__name__")
		delete(l, "job")
		delete(l, "instance")
		got[name+"{"+labelsKey(l)+"}"] = r
	}
	n := 0
	for _, f := range a.fams {
		for _, ser := range f.series {
			for _, want := range f.promSamples(&ser, window{0, 3}) {
				r, ok := got[want.key()]
				if !ok {
					t.Errorf("no %s in Prometheus", want.key())
					continue
				}
				checkProm(t, want, r)
				n++
			}
		}
	}
	target := "target_info{" + labelsKey(map[string]string{"deployment_environment": "e2e", "e2e_run": run}) + "}"
	if r, ok := got[target]; !ok || r.float() != 1 {
		t.Errorf("%s = %v (found %v), want 1", target, r.float(), ok)
	}
	t.Logf("%d samples as they should be", n)
}

// checkPromExemplars checks the exemplars of the run in Prometheus.
func checkPromExemplars(t *testing.T, s *servers, run string, a *app) {
	var data []struct {
		SeriesLabels map[string]string `json:"seriesLabels"`
		Exemplars    []struct {
			Labels map[string]string `json:"labels"`
			Value  string            `json:"value"`
		} `json:"exemplars"`
	}
	now := time.Now()
	if err := promAPI(t, s, "/api/v1/query_exemplars", url.Values{"query": {fmt.Sprintf(`{instance=%q}`, run)},
		"start": {strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)}, "end": {strconv.FormatInt(now.Add(time.Minute).Unix(), 10)}}, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, d := range data {
		for _, e := range d.Exemplars {
			got[e.Labels["trace_id"]] = fmt.Sprintf("%s{le=%q} span_id=%q %s", d.SeriesLabels["__name__"], d.SeriesLabels["le"], e.Labels["span_id"], e.Value)
		}
	}
	n := 0
	for _, f := range a.fams {
		for _, ser := range f.series {
			for k := 1; k <= 3; k++ {
				for _, e := range f.wantExemplars(&ser, window{k - 1, k}) {
					name, le := f.promName(), ""
					if f.kind == histogramKind && !f.native {
						name += "_bucket"
						le = "+Inf"
						if i := classicBucket(f.bounds, e.value); i < len(f.bounds) {
							le = strconv.FormatFloat(f.bounds[i], 'f', -1, 64)
						}
					}
					want := fmt.Sprintf("%s{le=%q} span_id=%q %s", name, le, e.spanID, strconv.FormatFloat(e.value, 'f', -1, 64))
					if got[e.traceID] != want {
						t.Errorf("exemplar %s: %q, want %q", e.traceID, got[e.traceID], want)
					}
					n++
				}
			}
		}
	}
	t.Logf("%d exemplars as they should be", n)
}

// checkPromStarts checks that the start timestamps of the run's counters
// and histograms in Prometheus are in the millisecond of their _created
// samples in the OpenMetrics scrape om.
func checkPromStarts(t *testing.T, s *servers, run string, a *app, sent []metric, om []byte) {
	created := createdSamples(t, om)
	n := 0
	for _, m := range sent {
		d, kind := m.data()
		if f := a.family(m.Name); kind == "gauge" || (f != nil && f.kind == counterFuncKind) || noStartCollectorFamily(m.Name) {
			continue
		}
		name := promName(m.Name, kind, d.IsMonotonic, m.Unit)
		if kind == "histogram" {
			name += "_count"
		}
		q := fmt.Sprintf(`start_timestamp({__name__=%q,instance=%q})`, name, run)
		res, err := promQuery(t, s, q)
		if err != nil {
			t.Errorf("Prometheus %s: %s: %v", s.prometheusVersion, q, err)
			continue
		}
		if len(res) == 0 {
			t.Errorf("%s: no series, want those of %s", q, m.Name)
		}
		for _, r := range res {
			attrs := maps.Clone(r.Metric)
			delete(attrs, "job")
			delete(attrs, "instance")
			key := createdKey(m.Name, kind, attrs)
			want, ok := created[key]
			got := int64(math.Round(r.float() * 1000))
			if !ok || got != int64(want/1e6) {
				t.Errorf("%s: start timestamp %d ms, _created %d ns", key, got, want)
			}
			n++
		}
	}
	if n == 0 {
		t.Error("no start timestamps")
	}
	t.Logf("%d start timestamps in the millisecond of the _created samples", n)
}
