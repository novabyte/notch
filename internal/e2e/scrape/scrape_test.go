// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const workload = 10 * time.Second

// A job is a scrape job of one of the servers. Its metrics_path is its name.
type job struct {
	name    string
	server  string
	handler string
	format  string // what the job negotiates: openmetrics, openmetrics2, text or protobuf
	native  bool   // the server ingests native histograms
	classic bool   // and keeps the classic buckets of histograms that have both
	nhcb    bool   // the server converts classic histograms to native ones
}

var jobs = []job{
	{name: "v3-default", server: "v3", handler: "main", format: "openmetrics"},
	{name: "v3-proto", server: "v3", handler: "main", format: "protobuf"},
	{name: "v3-om1", server: "v3", handler: "main", format: "openmetrics"},
	{name: "v3-om001", server: "v3", handler: "main", format: "openmetrics"},
	{name: "v3-text1", server: "v3", handler: "main", format: "text"},
	{name: "v3-text004", server: "v3", handler: "main", format: "text"},
	{name: "v3-native", server: "v3", handler: "main", format: "protobuf", native: true},
	{name: "v3-native-classic", server: "v3", handler: "main", format: "protobuf", native: true, classic: true},
	{name: "v3-created", server: "v3", handler: "main-created", format: "openmetrics"},
	{name: "v3-noom", server: "v3", handler: "main-noom", format: "text"},
	{name: "v3-noom-native", server: "v3", handler: "main-noom", format: "protobuf", native: true},
	{name: "v3-nhcb", server: "v3", handler: "main", format: "openmetrics", nhcb: true},
	{name: "v3-utf8", server: "v3", handler: "utf8", format: "openmetrics"},
	{name: "v3-utf8-noom", server: "v3", handler: "utf8-noom", format: "text"},
	{name: "v3-utf8-native", server: "v3", handler: "utf8", format: "protobuf", native: true},
	{name: "v3-utf8-text004", server: "v3", handler: "utf8", format: "text"},
	{name: "v3-utf8-legacy", server: "v3", handler: "utf8", format: "openmetrics"},
	{name: "v3-utf8-dots", server: "v3", handler: "utf8", format: "openmetrics"},
	{name: "v3-utf8-values", server: "v3", handler: "utf8", format: "openmetrics"},
	{name: "v3-utf8-nhcb", server: "v3", handler: "utf8", format: "openmetrics", nhcb: true},
	{name: "v3-edge", server: "v3", handler: "edge", format: "openmetrics"},
	{name: "v3-edge-text", server: "v3", handler: "edge", format: "text"},
	{name: "v3-edge-proto", server: "v3", handler: "edge", format: "protobuf"},
	{name: "v3-edge-native", server: "v3", handler: "edge", format: "protobuf", native: true},
	{name: "v3-edge-nhcb", server: "v3", handler: "edge", format: "openmetrics", nhcb: true},
	{name: "v3-edge-utf8", server: "v3", handler: "edge-utf8", format: "openmetrics"},
	{name: "v3-edge-utf8-native", server: "v3", handler: "edge-utf8", format: "protobuf", native: true},

	{name: "om2", server: "v3", handler: "main-om2", format: "openmetrics2"},
	{name: "om2-rc", server: "v3", handler: "main-om2", format: "openmetrics2"},
	{name: "om2-off", server: "v3", handler: "main", format: "openmetrics"},
	{name: "om2-native", server: "v3", handler: "main-om2", format: "openmetrics2", native: true},
	{name: "om2-native-classic", server: "v3", handler: "main-om2", format: "openmetrics2", native: true, classic: true},
	{name: "om2-nhcb", server: "v3", handler: "main-om2", format: "openmetrics2", nhcb: true},
	{name: "om2-utf8", server: "v3", handler: "utf8-om2", format: "openmetrics2"},
	{name: "om2-utf8-rc", server: "v3", handler: "utf8-om2", format: "openmetrics2"},
	{name: "om2-utf8-native", server: "v3", handler: "utf8-om2", format: "openmetrics2", native: true},
	{name: "om2-utf8-legacy", server: "v3", handler: "utf8-om2", format: "openmetrics2"},
	{name: "om2-utf8-dots", server: "v3", handler: "utf8-om2", format: "openmetrics2"},
	{name: "om2-utf8-values", server: "v3", handler: "utf8-om2", format: "openmetrics2"},
	{name: "om2-edge", server: "v3", handler: "edge-om2", format: "openmetrics2"},
	{name: "om2-edge-native", server: "v3", handler: "edge-om2", format: "openmetrics2", native: true},
	{name: "om2-edge-nhcb", server: "v3", handler: "edge-om2", format: "openmetrics2", nhcb: true},
	{name: "om2-edge-utf8", server: "v3", handler: "edge-utf8-om2", format: "openmetrics2"},

	{name: "ct-default", server: "v3-ct", handler: "main", format: "protobuf"},
	{name: "ct-native", server: "v3-ct", handler: "main", format: "protobuf", native: true},
	{name: "ct-om-created", server: "v3-ct", handler: "main-created", format: "openmetrics"},
	{name: "ct-om", server: "v3-ct", handler: "main", format: "openmetrics"},
	{name: "ct-text", server: "v3-ct", handler: "main", format: "text"},
	{name: "ct-utf8-created", server: "v3-ct", handler: "utf8-created", format: "openmetrics"},
	{name: "ct-om2", server: "v3-ct", handler: "main-om2", format: "openmetrics2"},

	{name: "st-proto", server: "v3-st", handler: "main", format: "protobuf"},
	{name: "st-native", server: "v3-st", handler: "main", format: "protobuf", native: true},
	{name: "st-om-created", server: "v3-st", handler: "main-created", format: "openmetrics"},
	{name: "st-text", server: "v3-st", handler: "main", format: "text"},
	{name: "st-om2", server: "v3-st", handler: "main-om2", format: "openmetrics2", native: true},

	{name: "v2-default", server: "v2", handler: "main", format: "openmetrics"},
	{name: "v2-proto", server: "v2", handler: "main", format: "protobuf"},
	{name: "v2-om1", server: "v2", handler: "main", format: "openmetrics"},
	{name: "v2-om001", server: "v2", handler: "main", format: "openmetrics"},
	{name: "v2-text004", server: "v2", handler: "main", format: "text"},
	{name: "v2-created", server: "v2", handler: "main-created", format: "openmetrics"},
	{name: "v2-noom", server: "v2", handler: "main-noom", format: "text"},
	{name: "v2-utf8", server: "v2", handler: "utf8", format: "openmetrics"},
	{name: "v2-utf8-noom", server: "v2", handler: "utf8-noom", format: "text"},
	{name: "v2-utf8-proto", server: "v2", handler: "utf8", format: "protobuf"},
	{name: "v2-edge", server: "v2", handler: "edge", format: "openmetrics"},
	{name: "v2-edge-noom", server: "v2", handler: "edge-noom", format: "text"},
	{name: "v2-edge-utf8", server: "v2", handler: "edge-utf8", format: "openmetrics"},

	{name: "v2nh-default", server: "v2-nh", handler: "main", format: "protobuf", native: true},
	{name: "v2nh-classic", server: "v2-nh", handler: "main", format: "protobuf", native: true, classic: true},
	{name: "v2nh-noom", server: "v2-nh", handler: "main-noom", format: "protobuf", native: true},
	{name: "v2nh-om1", server: "v2-nh", handler: "main", format: "openmetrics"},
	{name: "v2nh-utf8", server: "v2-nh", handler: "utf8", format: "protobuf", native: true},
	{name: "v2nh-edge", server: "v2-nh", handler: "edge", format: "protobuf", native: true},
	{name: "v2nh-edge-utf8", server: "v2-nh", handler: "edge-utf8", format: "protobuf", native: true},
}

// registry returns the registry the job scrapes: main, utf8 or edge, or
// edge-utf8.
func (j job) registry() string {
	if strings.HasPrefix(j.handler, "edge-utf8") {
		return "edge-utf8"
	}
	r, _, _ := strings.Cut(j.handler, "-")
	return r
}

func (j job) utf8() bool { return strings.HasSuffix(j.registry(), "utf8") }

// serverURLs are the servers of compose.yaml, the variables that override
// their URLs and the ports compose.yaml publishes them on.
var serverURLs = []struct{ id, env, port string }{
	{"v3", "NOTCH_E2E_SCRAPE_V3", "19090"},
	{"v3-ct", "NOTCH_E2E_SCRAPE_V3_CT", "19091"},
	{"v3-st", "NOTCH_E2E_SCRAPE_V3_ST", "19092"},
	{"v2", "NOTCH_E2E_SCRAPE_V2", "19093"},
	{"v2-nh", "NOTCH_E2E_SCRAPE_V2_NH", "19094"},
}

type env struct {
	start     time.Time
	servers   map[string]*server
	app       *app
	edge      *edgeApp
	rec       *recorder
	artifacts string
}

func TestScrape(t *testing.T) {
	if os.Getenv("NOTCH_E2E") != "1" {
		t.Skip("set NOTCH_E2E=1 and start compose.yaml to run the end-to-end tests")
	}
	e := &env{start: time.Now(), servers: map[string]*server{}}
	if dir := os.Getenv("NOTCH_E2E_ARTIFACTS"); dir != "" {
		e.artifacts = filepath.Join(dir, "scrape")
		if err := os.MkdirAll(e.artifacts, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	e.app = newApp(t)
	e.edge = newEdgeApp()
	e.rec = newRecorder(t, e)
	t.Cleanup(func() { e.writeArtifacts(t) })

	addr := cmp.Or(os.Getenv("NOTCH_E2E_SCRAPE_ADDR"), ":18080")
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: e.rec.mux(), ReadHeaderTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Logf("shutting down the recorder: %v", err)
		}
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Logf("serving the recorder: %v", err)
		}
	})

	host := cmp.Or(os.Getenv("NOTCH_E2E_SCRAPE_HOST"), "localhost")
	for _, s := range serverURLs {
		e.servers[s.id] = newServer(t, s.id, cmp.Or(os.Getenv(s.env), "http://"+net.JoinHostPort(host, s.port)))
	}

	for begin, gc := time.Now(), time.Now(); time.Since(begin) < workload; {
		e.app.tick()
		e.app.step(t)
		if time.Since(gc) > 2*time.Second {
			runtime.GC()
			gc = time.Now()
		}
		time.Sleep(40 * time.Millisecond)
	}
	if err := e.app.waitServed(10 * time.Second); err != nil {
		t.Error(err)
	}
	e.rec.quiesce(time.Now())
	if missing := e.rec.waitScrapes(2, 30*time.Second); len(missing) > 0 {
		t.Errorf("no complete scrape after the workload for %v", missing)
	}
	t.Logf("%d ticks and %d HTTP requests in %v, servers %s", e.app.ticks, e.app.steps, workload, e.versions())
	for _, side := range []string{"server", "client"} {
		name := "http_" + side + "_request_duration_seconds_count"
		n := 0
		for _, s := range e.app.exp.samples {
			if s.name == name {
				n++
			}
		}
		if n < 5 {
			t.Errorf("%s: only %d label sets recorded, want at least 5", name, n)
		}
	}

	t.Run("targets", e.checkTargets)
	t.Run("negotiation", e.checkNegotiation)
	t.Run("values", e.perJob(registries("main", "utf8"), e.checkValues))
	t.Run("histograms", e.perJob(registries("main", "utf8"), e.checkHistograms))
	t.Run("exemplars", e.perJob(registries("main"), e.checkExemplars))
	t.Run("created", e.checkCreated)
	t.Run("names", e.perJob(job.utf8, e.checkNames))
	t.Run("metadata", e.perJob(registries("main", "edge"), e.checkMetadata))
	t.Run("httpmetrics", e.perJob(registries("main"), e.checkHTTPMetrics))
	t.Run("collectors", e.checkCollectors)
	t.Run("edge", e.perJob(registries("edge", "edge-utf8"), e.checkEdge))
	t.Run("promtool", e.checkPromtool)
	t.Run("server", e.checkServerHealth)
}

// perJob runs check for the jobs keep reports in parallel subtests.
func (e *env) perJob(keep func(job) bool, check func(*testing.T, job)) func(*testing.T) {
	return func(t *testing.T) {
		for _, j := range jobs {
			if !keep(j) {
				continue
			}
			t.Run(j.name, func(t *testing.T) {
				t.Parallel()
				check(t, j)
			})
		}
	}
}

// registries returns a filter of the jobs that scrape one of the registries.
func registries(regs ...string) func(job) bool {
	return func(j job) bool { return slices.Contains(regs, j.registry()) }
}

// mustJob returns the job of the jobs table named name.
func (e *env) mustJob(t *testing.T, name string) job {
	t.Helper()
	j, ok := e.rec.jobs[name]
	if !ok {
		t.Fatalf("no job %s in the jobs of scrape_test.go", name)
	}
	return j
}

func (e *env) versions() string {
	var b strings.Builder
	for _, s := range serverURLs {
		if b.Len() > 0 {
			b.WriteString(", ")
		}
		b.WriteString(s.id + " " + e.servers[s.id].version)
	}
	return b.String()
}

// window is a PromQL range covering the test so far.
func (e *env) window() string {
	return (time.Since(e.start).Truncate(time.Second) + time.Second).String()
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
