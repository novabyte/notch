// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"math"
	"net/http"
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
)

// started tells the runs of one test process from those of others that
// wrote to the same servers.
var started = strconv.FormatInt(time.Now().UnixNano(), 36)

func TestMain(m *testing.M) {
	// The exporters of the tests read the OpenTelemetry variables, so only
	// the tests that set them have any.
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "OTEL_") {
			os.Unsetenv(k)
		}
	}
	os.Exit(m.Run())
}

type servers struct {
	collector         string
	collectorAuth     string
	prometheus        string
	main, auth, jsonl *collectorFile
	in                string
	collectorVersion  string
	prometheusVersion string
}

var (
	setupOnce    sync.Once
	versionsOnce sync.Once
	setupErr     error
	srv          servers
)

// client bounds the requests to the servers, which the tests' contexts
// don't.
var client = &http.Client{Timeout: 15 * time.Second}

// setup skips t unless NOTCH_E2E=1, and returns the servers once they're
// ready.
func setup(t *testing.T) *servers {
	t.Helper()
	if os.Getenv("NOTCH_E2E") != "1" {
		t.Skip("set NOTCH_E2E=1 after starting compose.yaml to run the end-to-end tests")
	}
	setupOnce.Do(func() {
		srv.collector = strings.TrimSuffix(cmp.Or(os.Getenv("NOTCH_E2E_OTLP_COLLECTOR"), "http://localhost:14318"), "/")
		srv.collectorAuth = strings.TrimSuffix(cmp.Or(os.Getenv("NOTCH_E2E_OTLP_COLLECTOR_AUTH"), "http://localhost:14319"), "/")
		srv.prometheus = strings.TrimSuffix(cmp.Or(os.Getenv("NOTCH_E2E_OTLP_PROMETHEUS"), "http://localhost:19100"), "/")
		health := cmp.Or(os.Getenv("NOTCH_E2E_OTLP_COLLECTOR_HEALTH"), "http://localhost:14313/")
		telemetry := cmp.Or(os.Getenv("NOTCH_E2E_OTLP_COLLECTOR_TELEMETRY"), "http://localhost:14314/metrics")
		data := cmp.Or(os.Getenv("NOTCH_E2E_OTLP_DATA"), "testdata")
		srv.main = &collectorFile{path: filepath.Join(data, "main.json")}
		srv.auth = &collectorFile{path: filepath.Join(data, "auth.json")}
		srv.jsonl = &collectorFile{path: filepath.Join(data, "jsonl.json")}
		srv.in = filepath.Join(data, "in")
		if setupErr = os.MkdirAll(srv.in, 0o755); setupErr != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		for _, u := range []string{health, srv.prometheus + "/-/ready"} {
			if setupErr = waitReady(ctx, u); setupErr != nil {
				return
			}
		}
		srv.collectorVersion = "unknown"
		if b, err := get(ctx, telemetry); err == nil {
			if m := regexp.MustCompile(`service_version="([^"]+)"`).FindSubmatch(b); m != nil {
				srv.collectorVersion = string(m[1])
			}
		}
		srv.prometheusVersion = "unknown"
		var info struct {
			Data struct {
				Version string `json:"version"`
			} `json:"data"`
		}
		if b, err := get(ctx, srv.prometheus+"/api/v1/status/buildinfo"); err == nil && json.Unmarshal(b, &info) == nil {
			srv.prometheusVersion = info.Data.Version
		}
	})
	if setupErr != nil {
		t.Fatalf("servers not ready (did you start compose.yaml?): %v", setupErr)
	}
	versionsOnce.Do(func() {
		t.Logf("Collector %s, Prometheus %s", srv.collectorVersion, srv.prometheusVersion)
		writeArtifact(t, "versions.txt", fmt.Appendf(nil, "Collector %s\nPrometheus %s\n", srv.collectorVersion, srv.prometheusVersion))
	})
	return &srv
}

func waitReady(ctx context.Context, url string) error {
	var err error
	for {
		if _, err = get(ctx, url); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", url, err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func get(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		return b, fmt.Errorf("%s: %s: %s", url, res.Status, bytes.TrimSpace(b))
	}
	return b, nil
}

// waitFor calls cond until it reports true, or fails t after timeout with
// the last reason cond gave.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, why := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s: %s", timeout, what, why)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// artifact writes data to the directory NOTCH_E2E_ARTIFACTS names, if
// it's set, in a file named after t and name.
func artifact(t *testing.T, name string, data []byte) {
	t.Helper()
	writeArtifact(t, strings.NewReplacer("/", "-", " ", "_", ":", "_").Replace(t.Name())+"-"+name, data)
}

// writeArtifact writes data to the file of the directory
// NOTCH_E2E_ARTIFACTS names, if it's set.
func writeArtifact(t *testing.T, file string, data []byte) {
	t.Helper()
	dir := os.Getenv("NOTCH_E2E_ARTIFACTS")
	if dir == "" {
		return
	}
	dir = filepath.Join(dir, "otlp")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("artifacts: %v", err)
		return
	}
	if err := os.WriteFile(filepath.Join(dir, file), data, 0o644); err != nil {
		t.Logf("artifacts: %v", err)
	}
}

var (
	runIDs sync.Map
	runSeq atomic.Int64
)

// runID returns the value of the resource attribute e2e.run that tells the
// requests of t from the others.
func runID(t *testing.T) string {
	id, _ := runIDs.LoadOrStore(t, fmt.Sprintf("%s.%s.%d", strings.NewReplacer("/", ".", " ", "_").Replace(t.Name()), started, runSeq.Add(1)))
	return id.(string)
}

// warnings captures the records logged through the default logger of
// log/slog, where NewExporter warns of invalid variables.
type warnings struct {
	mu   sync.Mutex
	msgs []string
}

func captureWarnings(t *testing.T) *warnings {
	w := new(warnings)
	old := slog.Default()
	slog.SetDefault(slog.New(w))
	t.Cleanup(func() { slog.SetDefault(old) })
	return w
}

func (w *warnings) Enabled(context.Context, slog.Level) bool { return true }
func (w *warnings) WithAttrs([]slog.Attr) slog.Handler       { return w }
func (w *warnings) WithGroup(string) slog.Handler            { return w }

func (w *warnings) Handle(_ context.Context, r slog.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.msgs = append(w.msgs, r.Level.String()+" "+r.Message)
	return nil
}

func (w *warnings) take() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	m := w.msgs
	w.msgs = nil
	return m
}

// collectorFile reads what a file exporter of the Collector wrote, a JSON
// line per request it received, as the file grows.
type collectorFile struct {
	path string

	mu      sync.Mutex
	off     int64
	partial []byte
	reqs    []request
}

// request is a ResourceMetrics the Collector received.
type request struct {
	raw      json.RawMessage
	resource map[string]string
	resourceMetrics
}

func (f *collectorFile) read() error {
	file, err := os.Open(f.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	if fi, err := file.Stat(); err == nil && fi.Size() < f.off {
		// The Collector restarted and truncated it.
		f.off, f.partial, f.reqs = 0, nil, nil
	}
	if _, err := file.Seek(f.off, io.SeekStart); err != nil {
		return err
	}
	b, err := io.ReadAll(file)
	if err != nil {
		return err
	}
	f.off += int64(len(b))
	b = append(f.partial, b...)
	end := bytes.LastIndexByte(b, '\n') + 1
	f.partial = slices.Clone(b[end:])
	for line := range bytes.Lines(b[:end]) {
		var md struct {
			ResourceMetrics []json.RawMessage `json:"resourceMetrics"`
		}
		if err := json.Unmarshal(line, &md); err != nil {
			return fmt.Errorf("%s: %w", f.path, err)
		}
		for _, raw := range md.ResourceMetrics {
			r := request{raw: raw}
			if err := json.Unmarshal(raw, &r.resourceMetrics); err != nil {
				return fmt.Errorf("%s: %w", f.path, err)
			}
			r.resource = attributes(r.Resource.Attributes)
			f.reqs = append(f.reqs, r)
		}
	}
	return nil
}

// requests returns the requests of the run received so far.
func (f *collectorFile) requests(run string) ([]request, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.read(); err != nil {
		return nil, err
	}
	var out []request
	for _, r := range f.reqs {
		if r.resource["e2e.run"] == run {
			out = append(out, r)
		}
	}
	return out, nil
}

// wait waits for the n requests of the run, and returns them.
func (f *collectorFile) wait(t *testing.T, run string, n int) []request {
	t.Helper()
	reqs := f.waitAtLeast(t, run, n)
	if len(reqs) != n {
		t.Fatalf("%d requests of %s in %s, want %d", len(reqs), run, f.path, n)
	}
	return reqs
}

// waitAtLeast waits for n requests of the run, and returns those received.
func (f *collectorFile) waitAtLeast(t *testing.T, run string, n int) []request {
	t.Helper()
	var reqs []request
	waitFor(t, fmt.Sprintf("%d requests of %s in %s", n, run, f.path), 30*time.Second, func() (bool, string) {
		var err error
		if reqs, err = f.requests(run); err != nil {
			t.Fatal(err)
		}
		return len(reqs) >= n, fmt.Sprintf("%d received", len(reqs))
	})
	var b []byte
	for _, r := range reqs {
		b = append(append(b, r.raw...), '\n')
	}
	artifact(t, strings.TrimSuffix(filepath.Base(f.path), ".json")+"-received.jsonl", b)
	return reqs
}

// The OTLP JSON encoding, as the Collector's file exporter writes it.
type (
	resourceMetrics struct {
		Resource struct {
			Attributes []keyValue `json:"attributes"`
		} `json:"resource"`
		ScopeMetrics []struct {
			Scope struct {
				Name    string `json:"name"`
				Version string `json:"version"`
			} `json:"scope"`
			Metrics []metric `json:"metrics"`
		} `json:"scopeMetrics"`
	}
	keyValue struct {
		Key   string `json:"key"`
		Value struct {
			StringValue string `json:"stringValue"`
		} `json:"value"`
	}
	metric struct {
		Name                 string `json:"name"`
		Description          string `json:"description"`
		Unit                 string `json:"unit"`
		Gauge                *data  `json:"gauge"`
		Sum                  *data  `json:"sum"`
		Histogram            *data  `json:"histogram"`
		ExponentialHistogram *data  `json:"exponentialHistogram"`
		Summary              *data  `json:"summary"`
	}
	data struct {
		AggregationTemporality int     `json:"aggregationTemporality"`
		IsMonotonic            bool    `json:"isMonotonic"`
		DataPoints             []point `json:"dataPoints"`
	}
	point struct {
		Attributes        []keyValue `json:"attributes"`
		StartTimeUnixNano u64        `json:"startTimeUnixNano"`
		TimeUnixNano      u64        `json:"timeUnixNano"`
		AsInt             *i64       `json:"asInt"`
		AsDouble          *f64       `json:"asDouble"`
		Count             u64        `json:"count"`
		Sum               f64        `json:"sum"`
		BucketCounts      []u64      `json:"bucketCounts"`
		ExplicitBounds    []f64      `json:"explicitBounds"`
		Min               *f64       `json:"min"`
		Max               *f64       `json:"max"`
		Scale             int        `json:"scale"`
		ZeroCount         u64        `json:"zeroCount"`
		ZeroThreshold     f64        `json:"zeroThreshold"`
		Positive          *buckets   `json:"positive"`
		Negative          *buckets   `json:"negative"`
		Exemplars         []exemplar `json:"exemplars"`
	}
	buckets struct {
		Offset       int   `json:"offset"`
		BucketCounts []u64 `json:"bucketCounts"`
	}
	exemplar struct {
		TimeUnixNano       u64        `json:"timeUnixNano"`
		AsInt              *i64       `json:"asInt"`
		AsDouble           *f64       `json:"asDouble"`
		SpanID             string     `json:"spanId"`
		TraceID            string     `json:"traceId"`
		FilteredAttributes []keyValue `json:"filteredAttributes"`
	}
)

// metrics returns the metrics of the only scope of r.
func (r *resourceMetrics) metrics(t *testing.T) []metric {
	t.Helper()
	if len(r.ScopeMetrics) != 1 {
		t.Fatalf("%d scopes, want 1", len(r.ScopeMetrics))
	}
	return r.ScopeMetrics[0].Metrics
}

// data returns the data of m and its kind.
func (m *metric) data() (*data, string) {
	switch {
	case m.Sum != nil:
		return m.Sum, "sum"
	case m.Gauge != nil:
		return m.Gauge, "gauge"
	case m.Histogram != nil:
		return m.Histogram, "histogram"
	case m.ExponentialHistogram != nil:
		return m.ExponentialHistogram, "exponentialHistogram"
	case m.Summary != nil:
		return m.Summary, "summary"
	}
	return &data{}, "none"
}

// u64, i64 and f64 read the 64-bit integers of OTLP's JSON, strings or
// numbers, and its doubles, numbers or the strings NaN, Infinity and
// -Infinity.
type (
	u64 uint64
	i64 int64
	f64 float64
)

func (v u64) String() string { return strconv.FormatUint(uint64(v), 10) }
func (v i64) String() string { return strconv.FormatInt(int64(v), 10) }
func (v f64) String() string { return strconv.FormatFloat(float64(v), 'g', -1, 64) }

func (v *u64) UnmarshalJSON(b []byte) error {
	n, err := strconv.ParseUint(string(bytes.Trim(b, `"`)), 10, 64)
	*v = u64(n)
	return err
}

func (v *i64) UnmarshalJSON(b []byte) error {
	n, err := strconv.ParseInt(string(bytes.Trim(b, `"`)), 10, 64)
	*v = i64(n)
	return err
}

func (v *f64) UnmarshalJSON(b []byte) error {
	switch s := string(b); s {
	case `"NaN"`:
		*v = f64(math.NaN())
	case `"Infinity"`:
		*v = f64(math.Inf(1))
	case `"-Infinity"`:
		*v = f64(math.Inf(-1))
	default:
		x, err := strconv.ParseFloat(strings.Trim(s, `"`), 64)
		*v = f64(x)
		return err
	}
	return nil
}

func attributes(kvs []keyValue) map[string]string {
	m := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		m[kv.Key] = kv.Value.StringValue
	}
	return m
}

// headers splits the attributes of a point into those of its series and
// those the Collector's attributes/headers processor added.
func headers(kvs []keyValue) (attrs, hdr map[string]string) {
	attrs, hdr = map[string]string{}, map[string]string{}
	for _, kv := range kvs {
		if k, ok := strings.CutPrefix(kv.Key, "hdr."); ok {
			hdr[k] = kv.Value.StringValue
		} else {
			attrs[kv.Key] = kv.Value.StringValue
		}
	}
	return attrs, hdr
}

func labelsKey(m map[string]string) string {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(m)) {
		fmt.Fprintf(&b, "%s=%q,", k, m[k])
	}
	return b.String()
}

// waitNextMillisecond waits until the clock is past the millisecond of
// last, so that every export has its own timestamp in Prometheus.
func waitNextMillisecond(last time.Time) {
	for time.Now().UnixMilli() <= last.UnixMilli() {
		time.Sleep(100 * time.Microsecond)
	}
}
