// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A server is a Prometheus server of compose.yaml.
type server struct {
	id      string
	url     string
	version string
	major   int

	mu  sync.Mutex
	log bytes.Buffer // requests and answers, for the artifacts
}

var client = &http.Client{Timeout: 15 * time.Second}

// newServer waits for the server to answer and reads its version.
func newServer(t *testing.T, id, u string) *server {
	s := &server{id: id, url: strings.TrimSuffix(u, "/")}
	var info struct {
		Version string `json:"version"`
	}
	err := waitFor(60*time.Second, func() error { return s.get("/api/v1/status/buildinfo", nil, &info) })
	if err != nil {
		t.Fatalf("%s at %s: %v (start compose.yaml first)", id, s.url, err)
	}
	s.version = info.Version
	major, _, _ := strings.Cut(info.Version, ".")
	s.major, err = strconv.Atoi(major)
	if err != nil || s.major != 2 && s.major != 3 {
		t.Fatalf("%s at %s: version %q, want Prometheus 2 or 3", id, s.url, info.Version)
	}
	return s
}

// get calls an API endpoint and decodes the data of its answer into out.
func (s *server) get(path string, q url.Values, out any) error {
	u := s.url + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	resp, err := client.Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	s.mu.Lock()
	fmt.Fprintf(&s.log, "GET %s\n%s %s\n\n", u, resp.Status, body)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	var answer struct {
		Status string          `json:"status"`
		Data   json.RawMessage `json:"data"`
		Error  string          `json:"error"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return fmt.Errorf("%s: %s: %.200s", u, resp.Status, body)
	}
	if answer.Status != "success" {
		return fmt.Errorf("%s: %s", path, answer.Error)
	}
	return json.Unmarshal(answer.Data, out)
}

// A sample is a series of an instant vector or a range vector.
type sample struct {
	Metric    map[string]string `json:"metric"`
	Value     []any             `json:"value"`
	Values    [][]any           `json:"values"`
	Histogram []json.RawMessage `json:"histogram"`
}

func (s sample) value() float64 {
	if len(s.Value) != 2 {
		return math.NaN()
	}
	return parseFloat(s.Value[1])
}

func parseFloat(v any) float64 {
	str, _ := v.(string)
	f, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return math.NaN()
	}
	return f
}

// A native is a native histogram as the API returns it.
type native struct {
	Count   string  `json:"count"`
	Sum     string  `json:"sum"`
	Buckets [][]any `json:"buckets"`
}

func (s sample) native() *native {
	if len(s.Histogram) != 2 {
		return nil
	}
	var h native
	if json.Unmarshal(s.Histogram[1], &h) != nil {
		return nil
	}
	return &h
}

// buckets returns the lower and upper bounds and counts of the buckets.
func (h *native) buckets() (lo, hi, n []float64) {
	for _, b := range h.Buckets {
		if len(b) != 4 {
			continue
		}
		lo = append(lo, parseFloat(b[1]))
		hi = append(hi, parseFloat(b[2]))
		n = append(n, parseFloat(b[3]))
	}
	return lo, hi, n
}

func (s *server) query(q string) ([]sample, error) {
	var data struct {
		Result []sample `json:"result"`
	}
	err := s.get("/api/v1/query", url.Values{"query": {q}}, &data)
	return data.Result, err
}

// series returns the samples of the series named name of a job, by their
// labels other than __name__, job and instance.
func (s *server) series(name, job string) (map[string]sample, error) {
	rs, err := s.query(selector(name, job))
	if err != nil {
		return nil, err
	}
	m := make(map[string]sample, len(rs))
	for _, r := range rs {
		m[labelKey(own(r.Metric))] = r
	}
	return m, nil
}

func selector(name, job string, matchers ...string) string {
	s := "{__name__=" + strconv.Quote(name) + ",job=" + strconv.Quote(job)
	for _, m := range matchers {
		s += "," + m
	}
	return s + "}"
}

// own returns labels without __name__, job and instance.
func own(labels map[string]string) map[string]string {
	m := make(map[string]string, len(labels))
	for k, v := range labels {
		if k != "__name__" && k != "job" && k != "instance" {
			m[k] = v
		}
	}
	return m
}

// An exemplarSeries is an answer of /api/v1/query_exemplars.
type exemplarSeries struct {
	SeriesLabels map[string]string `json:"seriesLabels"`
	Exemplars    []struct {
		Labels    map[string]string `json:"labels"`
		Value     string            `json:"value"`
		Timestamp float64           `json:"timestamp"`
	} `json:"exemplars"`
}

func (s *server) exemplars(q string, start time.Time) ([]exemplarSeries, error) {
	var data []exemplarSeries
	err := s.get("/api/v1/query_exemplars", url.Values{
		"query": {q},
		"start": {strconv.FormatInt(start.Unix(), 10)},
		"end":   {strconv.FormatInt(time.Now().Unix()+1, 10)},
	}, &data)
	return data, err
}

// selfMetrics returns the samples of the server's own metrics without
// labels, NaN for those whose value doesn't parse.
func (s *server) selfMetrics() (map[string]float64, error) {
	resp, err := client.Get(s.url + "/metrics")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s/metrics: %s", s.url, resp.Status)
	}
	m := map[string]float64{}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		// The name, the value and maybe a timestamp.
		f := strings.Fields(sc.Text())
		if len(f) < 2 || strings.HasPrefix(f[0], "#") || strings.Contains(f[0], "{") {
			continue
		}
		v, err := strconv.ParseFloat(f[1], 64)
		if err != nil {
			v = math.NaN()
		}
		m[f[0]] = v
	}
	return m, sc.Err()
}
