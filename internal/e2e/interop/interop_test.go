// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package interop

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

const workload = 4 * time.Second

// A job is a scrape job of one of the scrapers, which all store what they
// scrape in VictoriaMetrics. Its metrics_path is its name.
type job struct {
	name    string
	scraper string // the server of servers that scrapes it
	format  string // what it negotiates: text, openmetrics or protobuf
	native  bool   // it ingests native histograms
}

var jobs = []job{
	{name: "vm", scraper: "victoriametrics", format: "text"},
	{name: "alloy", scraper: "alloy", format: "openmetrics"},
	{name: "alloy-proto", scraper: "alloy", format: "protobuf", native: true},
	{name: "otel", scraper: "collector", format: "openmetrics"},
	{name: "otel-proto", scraper: "collector", format: "protobuf", native: true},
}

var contentTypes = map[string]string{
	"text":        "text/plain;",
	"openmetrics": "application/openmetrics-text;",
	"protobuf":    "application/vnd.google.protobuf;",
}

// servers are the servers of compose.yaml, the variables that override
// their URLs, the ports compose.yaml publishes them on, and the metric and
// label of their own metrics that name their versions. The Collector's
// URL is that of its own metrics.
var servers = []struct{ id, env, port, metric, label string }{
	{"victoriametrics", "NOTCH_E2E_INTEROP_VM", "19120", "vm_app_version", "short_version"},
	{"alloy", "NOTCH_E2E_INTEROP_ALLOY", "19121", "alloy_build_info", "version"},
	{"collector", "NOTCH_E2E_INTEROP_COLLECTOR", "19122", "target_info", "service_version"},
}

const scopeName = "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver"

var (
	escValues     = []string{`quote"d`, `back\slash`, "new\nline", "héllo wörld 世界 🎆", `all "three" \ ` + "\n" + ` end`}
	tenth, fifth  = 0.1, 0.2
	specialValues = map[string]float64{
		"negative": -273.15, "large": 1e300, "2^53": 1 << 53, "inexact": tenth + fifth,
		"inf": math.Inf(1), "-inf": math.Inf(-1), "nan": math.NaN(),
	}
	cycle         = []float64{-2, -1, -0.5, 0, 0.25, 0.5, 0.75, 1, 2, 3, 7}
	classicBounds = []float64{-1, 0, 0.5, 1, 2.5, 5}
)

func TestInterop(t *testing.T) {
	if os.Getenv("NOTCH_E2E") != "1" {
		t.Skip("set NOTCH_E2E=1 and start compose.yaml to run the end-to-end tests")
	}
	start := time.Now()
	host := cmp.Or(os.Getenv("NOTCH_E2E_INTEROP_HOST"), "localhost")
	srv := map[string]*server{}
	for _, s := range servers {
		srv[s.id] = newServer(t, s.id, cmp.Or(os.Getenv(s.env), "http://"+net.JoinHostPort(host, s.port)), s.metric, s.label)
	}
	vm := srv["victoriametrics"]
	a := newApp()
	if dir := os.Getenv("NOTCH_E2E_ARTIFACTS"); dir != "" {
		t.Cleanup(func() { a.writeArtifacts(t, filepath.Join(dir, "interop"), srv) })
	}

	ln, err := net.Listen("tcp", cmp.Or(os.Getenv("NOTCH_E2E_INTEROP_ADDR"), ":18090"))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewUnstartedServer(a)
	hs.Listener.Close()
	hs.Listener = ln
	hs.Start()
	t.Cleanup(hs.Close)

	for begin := time.Now(); time.Since(begin) < workload; time.Sleep(100 * time.Millisecond) {
		a.tick()
	}
	a.quiesced.Store(true)
	if err := waitFor(30*time.Second, a.scrapedTwice); err != nil {
		t.Fatal(err)
	}
	// Scrapes are serialized, and each counts itself for its job in
	// e2e_final_scrapes_total if it started after the workload, so 2 means
	// that the job's scraper stored two scrapes of the final values.
	stored := func() error {
		for _, j := range jobs {
			rs, err := vm.query(fmt.Sprintf(`e2e_final_scrapes_total{job=%q,for_job=%[1]q}`, j.name))
			if err != nil || len(rs) != 1 || rs[0].value < 2 {
				return fmt.Errorf("%s: %v scrapes after the workload stored (%v)", j.name, rs, err)
			}
		}
		return nil
	}
	if err := waitFor(30*time.Second, stored); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d ticks; VictoriaMetrics %s, Alloy %s, Collector %s; stored after %v", a.ticks,
		vm.version, srv["alloy"].version, srv["collector"].version, time.Since(start).Round(time.Millisecond))
	for _, j := range jobs {
		t.Run(j.name, func(t *testing.T) { a.check(t, j, srv) })
	}
}

// check compares the series VictoriaMetrics stored for the job with what
// the app recorded, as the job's scraper and VictoriaMetrics store it.
func (a *app) check(t *testing.T, j job, srv map[string]*server) {
	a.mu.Lock()
	ct := a.scrapes[j.name].contentType
	a.mu.Unlock()
	if !strings.HasPrefix(ct, contentTypes[j.format]) {
		t.Errorf("Content-Type %q, want %s", ct, j.format)
	}
	got, err := srv["victoriametrics"].series(j.name)
	if err != nil {
		t.Fatal(err)
	}
	want := a.expected(j, srv["victoriametrics"].version, srv["collector"].version)
	for _, k := range slices.Sorted(maps.Keys(want)) {
		switch g, ok := got[k]; {
		case !ok:
			t.Errorf("missing %s, want %v", k, want[k])
		case g != want[k]:
			t.Errorf("%s = %v, want %v", k, g, want[k])
		}
	}
	for _, k := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected %s = %v", k, got[k])
		}
	}
}

// expected returns the series the job's scraper should have stored in
// VictoriaMetrics of the version vm, by key, with what the servers are
// known to store differently from what notch serves, by design.
func (a *app) expected(j job, vm, collector string) map[string]float64 {
	x := map[string]float64{}
	var extra []string
	if j.scraper == "collector" && atLeast(collector, "0.147.0") {
		// The prometheus_remote_write exporter adds the instrumentation
		// scope, which is the receiver's.
		extra = []string{"otel_scope_name", scopeName, "otel_scope_version", collector}
	}
	put := func(v float64, name string, kv ...string) {
		// VictoriaMetrics drops NaN samples, keeping only staleness
		// markers.
		if !math.IsNaN(v) {
			x[key(name, slices.Concat(kv, extra)...)] = v
		}
	}
	for _, s := range a.samples {
		put(s.value, s.name, s.labels...)
	}
	// VictoriaMetrics stores values as decimals, which keep 12 or more
	// significant digits of a value that isn't an integer.
	put(0.3, "e2e_values", "v", "inexact")
	le := func(b float64) string { return strconv.FormatFloat(b, 'g', -1, 64) }
	if j.scraper == "alloy" {
		// Prometheus' scrape code, which Alloy runs, writes le as an
		// OpenMetrics float in OpenMetrics and protobuf scrapes, and since
		// Alloy 1.11 (Prometheus 3) in text format scrapes too.
		le = func(b float64) string {
			s := strconv.FormatFloat(b, 'g', -1, 64)
			if !strings.ContainsAny(s, ".e") {
				s += ".0"
			}
			return s
		}
	}
	for name, h := range a.hists {
		if h.bounds == nil && j.native {
			// VictoriaMetrics stores native histograms as histograms of
			// its own, with a vmrange label per bucket. Before 1.143, it
			// dropped them.
			if !atLeast(vm, "1.143.0") {
				continue
			}
			buckets := map[string]float64{}
			for _, v := range h.values {
				buckets[vmrange(v)]++
			}
			for r, n := range buckets {
				put(n, name+"_bucket", "vmrange", r)
			}
		} else {
			for i, b := range h.bounds {
				put(float64(h.cumulative[i]), name+"_bucket", "le", le(b))
			}
			put(float64(len(h.values)), name+"_bucket", "le", "+Inf")
		}
		put(h.sum, name+"_sum")
		put(float64(len(h.values)), name+"_count")
	}
	return x
}

// vmrange returns the vmrange label of the native bucket of v, at schema
// 3, which notch picks for WithNativeBuckets(0, 0), and with its zero
// threshold, 2^-128.
func vmrange(v float64) string {
	const zero = 0x1p-128
	if math.Abs(v) <= zero {
		return fmt.Sprintf("%.3e...%.3e", -zero, zero)
	}
	i := math.Ceil(math.Log2(math.Abs(v)) * 8)
	lo, hi := math.Exp2((i-1)/8), math.Exp2(i/8)
	if v < 0 {
		lo, hi = -hi, -lo
	}
	return fmt.Sprintf("%.3e...%.3e", lo, hi)
}

// atLeast reports whether the version v is least or later.
func atLeast(v, least string) bool {
	var a, b [3]int
	_, _ = fmt.Sscanf(v, "%d.%d.%d", &a[0], &a[1], &a[2])
	_, _ = fmt.Sscanf(least, "%d.%d.%d", &b[0], &b[1], &b[2])
	return slices.Compare(a[:], b[:]) >= 0
}

// key returns the key of a series: its name and its labels, sorted, with
// their values quoted.
func key(name string, kv ...string) string {
	var pairs []string
	for i := 0; i+1 < len(kv); i += 2 {
		pairs = append(pairs, kv[i]+"="+strconv.Quote(kv[i+1]))
	}
	if len(pairs) == 0 {
		return name
	}
	slices.Sort(pairs)
	return name + "{" + strings.Join(pairs, ",") + "}"
}

type sample struct {
	name   string
	labels []string
	value  float64
}

type hist struct {
	bounds     []float64 // nil for native buckets only
	cumulative []uint64  // per bound
	sum        float64
	values     []float64
}

// A scrape is what the app saw of a job's scrapes.
type scrape struct {
	accept, acceptEncoding       string
	contentType, contentEncoding string
	count, afterQuiesce          int
	body                         []byte
}

// The app updates the metrics of its registry, and records what it
// updated.
type app struct {
	handler         http.Handler
	requests        *notch.Counter
	escapes         *notch.CounterVec
	work            *notch.FloatCounter
	temp            *notch.Gauge
	values          *notch.GaugeVec
	queue           *notch.IntGauge
	classic, native *notch.Histogram
	tagged          *notch.Counter
	final           *notch.CounterVec
	quiesced        atomic.Bool

	ticks   int
	samples map[string]*sample
	hists   map[string]*hist

	mu      sync.Mutex
	scrapes map[string]*scrape // by job
}

type jobKey struct{}

func newApp() *app {
	reg := notch.NewRegistry()
	s := reg.Scope()
	a := &app{
		handler:  reg.Handler(),
		requests: notch.Must(s.Counter("e2e_requests_total", "Requests handled.")),
		escapes:  notch.Must(s.CounterVec("e2e_escapes_total", "Counts by tricky label values.", []string{"value"})),
		work:     notch.Must(s.FloatCounter("e2e_work_seconds_total", "Seconds of work done.", notch.WithUnit("seconds"))),
		temp:     notch.Must(s.Gauge("e2e_temperature_celsius", "Current temperature.", notch.WithUnit("celsius"))),
		values:   notch.Must(s.GaugeVec("e2e_values", "Values the formats and servers handle specially.", []string{"v"})),
		queue:    notch.Must(s.IntGauge("e2e_queue_length", "Items in the queue.")),
		classic:  notch.Must(s.Histogram("e2e_latency_seconds", "Classic histogram with negative and zero bounds.", classicBounds, notch.WithUnit("seconds"))),
		native:   notch.Must(s.Histogram("e2e_native_seconds", "Native-only histogram.", nil, notch.WithNativeBuckets(0, 0), notch.WithUnit("seconds"))),
		tagged:   notch.Must(s.Tagged(notch.Labels{"service": "api", "region": "eu-west-1"}).Counter("e2e_tagged_requests_total", "Requests by service.")),
		final:    notch.Must(s.CounterVec("e2e_final_scrapes_total", "Scrapes of each job that started after the workload.", []string{"for_job"})),
		samples:  map[string]*sample{},
		hists:    map[string]*hist{},
		scrapes:  map[string]*scrape{},
	}
	for _, j := range jobs {
		a.final.With(j.name)
		a.scrapes[j.name] = &scrape{}
	}
	reg.OnCollect(func(ctx context.Context) {
		if j, ok := ctx.Value(jobKey{}).(string); ok && a.quiesced.Load() {
			a.final.With(j).Inc()
		}
	})
	return a
}

// sample returns what the app recorded of a series.
func (a *app) sample(name string, kv ...string) *sample {
	k := key(name, kv...)
	if a.samples[k] == nil {
		a.samples[k] = &sample{name: name, labels: kv}
	}
	return a.samples[k]
}

func (a *app) observe(h *notch.Histogram, name string, bounds []float64, v float64) {
	h.Observe(v)
	x := a.hists[name]
	if x == nil {
		x = &hist{bounds: bounds, cumulative: make([]uint64, len(bounds))}
		a.hists[name] = x
	}
	for i, b := range bounds {
		if v <= b {
			x.cumulative[i]++
		}
	}
	x.sum += v
	x.values = append(x.values, v)
}

// tick updates every metric.
func (a *app) tick() {
	a.ticks++
	t := a.ticks
	n := uint64(t%5 + 1)
	a.requests.Add(n)
	a.sample("e2e_requests_total").value += float64(n)
	for i, v := range escValues {
		a.escapes.With(v).Add(uint64(i + 1))
		a.sample("e2e_escapes_total", "value", v).value += float64(i + 1)
	}
	a.work.Add(0.25)
	a.sample("e2e_work_seconds_total").value += 0.25
	temp := -3.5 + float64(t%10)*0.5
	a.temp.Set(temp)
	a.sample("e2e_temperature_celsius").value = temp
	for name, v := range specialValues {
		a.values.With(name).Set(v)
		a.sample("e2e_values", "v", name).value = v
	}
	d := int64(t%7) - 3
	a.queue.Add(d)
	a.sample("e2e_queue_length").value += float64(d)
	a.observe(a.classic, "e2e_latency_seconds", classicBounds, cycle[t%len(cycle)])
	a.observe(a.native, "e2e_native_seconds", nil, cycle[(t*3+1)%len(cycle)])
	a.tagged.Inc()
	a.sample("e2e_tagged_requests_total", "region", "eu-west-1", "service", "api").value++
}

// ServeHTTP serves the registry to the job the path names, and keeps what
// the job negotiated and its last scrape.
func (a *app) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	name := strings.TrimPrefix(req.URL.Path, "/")
	s, ok := a.scrapes[name]
	if !ok {
		http.NotFound(w, req)
		return
	}
	after := a.quiesced.Load()
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req.WithContext(context.WithValue(req.Context(), jobKey{}, name)))
	maps.Copy(w.Header(), rec.Header())
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
	a.mu.Lock()
	defer a.mu.Unlock()
	s.accept, s.acceptEncoding = req.Header.Get("Accept"), req.Header.Get("Accept-Encoding")
	s.contentType, s.contentEncoding = rec.Header().Get("Content-Type"), rec.Header().Get("Content-Encoding")
	s.body = rec.Body.Bytes()
	s.count++
	if after {
		s.afterQuiesce++
	}
}

func (a *app) scrapedTwice() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, j := range jobs {
		if n := a.scrapes[j.name].afterQuiesce; n < 2 {
			return fmt.Errorf("%s: %d scrapes after the workload, want 2", j.name, n)
		}
	}
	return nil
}

// writeArtifacts writes each job's last scrape and what it negotiated,
// the servers' versions and VictoriaMetrics' answers into dir.
func (a *app) writeArtifacts(t *testing.T, dir string, srv map[string]*server) {
	write := func(name string, b []byte) {
		err := os.MkdirAll(dir, 0o755)
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, name), b, 0o644)
		}
		if err != nil {
			t.Log(err)
		}
	}
	var neg, versions bytes.Buffer
	fmt.Fprintf(&neg, "job\tscrapes\tcontent-type\tcontent-encoding\taccept\taccept-encoding\n")
	a.mu.Lock()
	for _, j := range jobs {
		s := a.scrapes[j.name]
		fmt.Fprintf(&neg, "%s\t%d\t%s\t%s\t%s\t%s\n", j.name, s.count, s.contentType, s.contentEncoding, s.accept, s.acceptEncoding)
		body := s.body
		if s.contentEncoding == "gzip" {
			if zr, err := gzip.NewReader(bytes.NewReader(body)); err == nil {
				body, _ = io.ReadAll(zr)
			}
		}
		write("scrape-"+j.name+map[string]string{"openmetrics": ".om.txt", "text": ".txt", "protobuf": ".pb"}[j.format], body)
	}
	a.mu.Unlock()
	write("negotiation.tsv", neg.Bytes())
	for _, s := range servers {
		fmt.Fprintf(&versions, "%s %s\n", s.id, srv[s.id].version)
	}
	write("servers.txt", versions.Bytes())
	write("victoriametrics.log", srv["victoriametrics"].log.Bytes())
	t.Logf("artifacts in %s", dir)
}

// A server is a server of compose.yaml.
type server struct {
	url, version string
	log          bytes.Buffer // VictoriaMetrics' answers, for the artifacts
}

var client = &http.Client{Timeout: 10 * time.Second}

// newServer waits for the server to answer and reads its version from its
// own metrics.
func newServer(t *testing.T, id, u, metric, label string) *server {
	s := &server{url: strings.TrimSuffix(u, "/")}
	re := regexp.MustCompile(`(?m)^` + metric + `\{.*\b` + label + `="v?([^"]+)"`)
	err := waitFor(60*time.Second, func() error {
		resp, err := client.Get(s.url + "/metrics")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		m := re.FindSubmatch(b)
		if m == nil {
			return fmt.Errorf("no %s{%s} in %s/metrics (%s)", metric, label, s.url, resp.Status)
		}
		s.version = string(m[1])
		return nil
	})
	if err != nil {
		t.Fatalf("%s at %s: %v (start compose.yaml first)", id, s.url, err)
	}
	return s
}

type result struct {
	labels map[string]string
	value  float64
}

// query runs an instant query, whose answer leaves out NaN values, and
// returns its series.
func (s *server) query(q string) ([]result, error) {
	u := s.url + "/api/v1/query?" + url.Values{"query": {q}}.Encode()
	resp, err := client.Get(u)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	fmt.Fprintf(&s.log, "GET %s\n%s %s\n\n", u, resp.Status, body)
	if err != nil {
		return nil, err
	}
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &answer); err != nil || answer.Status != "success" {
		return nil, fmt.Errorf("%s: %s %.300s", q, resp.Status, body)
	}
	var rs []result
	for _, r := range answer.Data.Result {
		str, _ := r.Value[1].(string)
		v, err := strconv.ParseFloat(str, 64)
		if err != nil {
			return nil, fmt.Errorf("%s: value %v", q, r.Value)
		}
		rs = append(rs, result{r.Metric, v})
	}
	return rs, nil
}

// series returns the latest values of the job's e2e_ series by key,
// without the job and instance labels, and without
// e2e_final_scrapes_total, whose final value isn't known in advance.
func (s *server) series(job string) (map[string]float64, error) {
	rs, err := s.query(fmt.Sprintf(`{job=%q,__name__=~"e2e_.+",__name__!="e2e_final_scrapes_total"}`, job))
	if err != nil {
		return nil, err
	}
	got := map[string]float64{}
	for _, r := range rs {
		var kv []string
		for k, v := range r.labels {
			if k != "__name__" && k != "job" && k != "instance" {
				kv = append(kv, k, v)
			}
		}
		got[key(r.labels["__name__"], kv...)] = r.value
	}
	return got, nil
}

// waitFor calls cond until it returns nil or the timeout expires, and
// returns its last error.
func waitFor(timeout time.Duration, cond func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := cond()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(250 * time.Millisecond)
	}
}
