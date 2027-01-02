// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// A scrape is what the recorder saw of a job's scrapes.
type scrape struct {
	accept, acceptEncoding       string
	contentType, contentEncoding string
	status                       int
	count                        int
	afterQuiesce                 int // scrapes that started after the workload
	body                         []byte
}

// The recorder serves the handlers of the jobs, each at its job's name, and
// keeps what each job negotiated.
type recorder struct {
	handlers map[string]http.Handler
	lintSrc  map[string]http.Handler
	jobs     map[string]job

	mu       sync.Mutex
	scrapes  map[string]*scrape
	quiesced time.Time
	lint     map[string]string // by handler and promtool version
}

func newRecorder(t *testing.T, e *env) *recorder {
	m, u := e.app.main, e.app.utf8
	noOM := notch.WithFormats(notch.FormatText, notch.FormatProtobuf)
	allFormats := notch.WithFormats(notch.FormatText, notch.FormatOpenMetrics, notch.FormatProtobuf, notch.FormatOpenMetrics2)
	r := &recorder{
		handlers: map[string]http.Handler{
			"main":          m.Handler(),
			"main-created":  m.Handler(notch.WithCreatedSamples()),
			"main-noom":     m.Handler(noOM),
			"main-om2":      m.Handler(allFormats),
			"utf8":          u.Handler(),
			"utf8-noom":     u.Handler(noOM),
			"utf8-created":  u.Handler(notch.WithCreatedSamples()),
			"utf8-om2":      u.Handler(allFormats),
			"edge":          e.edge.main.Handler(),
			"edge-noom":     e.edge.main.Handler(noOM),
			"edge-om2":      e.edge.main.Handler(allFormats),
			"edge-utf8":     e.edge.utf8.Handler(),
			"edge-utf8-om2": e.edge.utf8.Handler(allFormats),
		},
		lintSrc: map[string]http.Handler{
			"main": m.Handler(),
			"utf8": u.Handler(),
			"edge": e.edge.main.Handler(),
		},
		jobs:    map[string]job{},
		scrapes: map[string]*scrape{},
		lint:    map[string]string{},
	}
	for _, j := range jobs {
		if _, ok := r.handlers[j.handler]; !ok {
			t.Fatalf("job %s: no handler %s", j.name, j.handler)
		}
		r.jobs[j.name] = j
		r.scrapes[j.name] = &scrape{}
	}
	return r
}

type captureWriter struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

func (w *captureWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *captureWriter) Write(b []byte) (int, error) {
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

func (r *recorder) mux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{job}", func(w http.ResponseWriter, req *http.Request) {
		j, ok := r.jobs[req.PathValue("job")]
		if !ok {
			http.NotFound(w, req)
			return
		}
		started := time.Now()
		cw := &captureWriter{ResponseWriter: w, status: http.StatusOK}
		r.handlers[j.handler].ServeHTTP(cw, req)
		r.mu.Lock()
		defer r.mu.Unlock()
		s := r.scrapes[j.name]
		s.accept = req.Header.Get("Accept")
		s.acceptEncoding = req.Header.Get("Accept-Encoding")
		s.contentType = w.Header().Get("Content-Type")
		s.contentEncoding = w.Header().Get("Content-Encoding")
		s.status = cw.status
		s.body = cw.body.Bytes()
		s.count++
		if !r.quiesced.IsZero() && started.After(r.quiesced) {
			s.afterQuiesce++
		}
	})
	mux.HandleFunc("GET /lint/{handler}", func(w http.ResponseWriter, req *http.Request) {
		h, ok := r.lintSrc[req.PathValue("handler")]
		if !ok {
			http.NotFound(w, req)
			return
		}
		h.ServeHTTP(w, req)
	})
	mux.HandleFunc("POST /lint/{handler}/{tool}", func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.lint[req.PathValue("handler")+"/"+req.PathValue("tool")] = string(b)
		r.mu.Unlock()
	})
	return mux
}

func (r *recorder) quiesce(at time.Time) {
	r.mu.Lock()
	r.quiesced = at
	r.mu.Unlock()
}

// waitScrapes waits until every job had n scrapes start after the
// workload, and returns the jobs that didn't. A server starts a job's next
// scrape only once it stored the previous one, so with n = 2 every server
// stored a scrape made after the workload.
func (r *recorder) waitScrapes(n int, timeout time.Duration) []string {
	var missing []string
	_ = waitFor(timeout, func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		missing = missing[:0]
		for name, s := range r.scrapes {
			if s.afterQuiesce < n {
				missing = append(missing, name)
			}
		}
		slices.Sort(missing)
		if len(missing) > 0 {
			return fmt.Errorf("waiting for %v", missing)
		}
		return nil
	})
	return missing
}

func (r *recorder) get(job string) scrape {
	r.mu.Lock()
	defer r.mu.Unlock()
	return *r.scrapes[job]
}

// text returns the body of the scrape, decompressed.
func (s scrape) text() []byte {
	if s.contentEncoding == "gzip" {
		if zr, err := gzip.NewReader(bytes.NewReader(s.body)); err == nil {
			if b, err := io.ReadAll(zr); err == nil {
				return b
			}
		}
	}
	return s.body
}

func (r *recorder) lintResult(key string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.lint[key]
	return s, ok
}

// writeArtifacts writes the last scrape of every job, what it negotiated,
// the servers' API answers and promtool's results into the artifacts
// directory.
func (e *env) writeArtifacts(t *testing.T) {
	if e.artifacts == "" {
		return
	}
	write := func(name string, b []byte) {
		path := filepath.Join(e.artifacts, name)
		err := os.MkdirAll(filepath.Dir(path), 0o755)
		if err == nil {
			err = os.WriteFile(path, b, 0o644)
		}
		if err != nil {
			t.Log(err)
		}
	}
	var neg bytes.Buffer
	fmt.Fprintf(&neg, "job\tstatus\tscrapes\tcontent-type\tcontent-encoding\taccept\taccept-encoding\n")
	for _, j := range jobs {
		s := e.rec.get(j.name)
		fmt.Fprintf(&neg, "%s\t%d\t%d\t%s\t%s\t%s\t%s\n", j.name, s.status, s.count, s.contentType, s.contentEncoding, s.accept, s.acceptEncoding)
		body := s.text()
		ext := map[string]string{"openmetrics": ".om.txt", "openmetrics2": ".om2.txt", "text": ".txt", "protobuf": ".pb"}[mediaFormat(s.contentType)]
		write(filepath.Join("scrapes", j.name+ext), body)
	}
	write("negotiation.tsv", neg.Bytes())
	for id, s := range e.servers {
		s.mu.Lock()
		write("api-"+id+".log", s.log.Bytes())
		s.mu.Unlock()
	}
	var lint strings.Builder
	e.rec.mu.Lock()
	for k, v := range e.rec.lint {
		fmt.Fprintf(&lint, "== %s\n%s\n", k, v)
	}
	e.rec.mu.Unlock()
	write("promtool.txt", []byte(lint.String()))
	write("servers.txt", []byte(e.versions()+"\n"))
	t.Logf("artifacts in %s", e.artifacts)
}
