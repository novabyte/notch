// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
	"github.com/novabyte/notch/notchtest"
)

// samples returns the samples of a scrape of reg whose lines contain one
// of the substrings, in the order they're written, as notchtest writes
// them: with their labels sorted by name.
func samples(t *testing.T, reg *notch.Registry, substrings ...string) []string {
	t.Helper()
	list, err := notchtest.Samples(reg)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, s := range list {
		if line := s.String(); slices.ContainsFunc(substrings, func(sub string) bool { return strings.Contains(line, sub) }) {
			lines = append(lines, line)
		}
	}
	return lines
}

func equalLines(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func get(t *testing.T, c *http.Client, method, url string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// newTestServer starts a server for h, closed when the test ends, that
// doesn't log the superfluous WriteHeader calls the tests make.
func newTestServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func TestServer(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /users/{id}", func(w http.ResponseWriter, r *http.Request) {
		if s.active.Value() != 1 {
			t.Errorf("active requests = %d during a request", s.active.Value())
		}
		_, _ = w.Write([]byte("hi"))
	})
	mux.HandleFunc("POST /created", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.WriteHeader(http.StatusOK) // Superfluous, so not recorded.
	})
	mux.HandleFunc("/empty", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("/early", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("example.com/host", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	srv := newTestServer(t, s.Wrap(mux))

	c := srv.Client()
	get(t, c, "GET", srv.URL+"/users/1")
	get(t, c, "GET", srv.URL+"/users/2")
	get(t, c, "DELETE", srv.URL+"/users/1")
	get(t, c, "PURGE", srv.URL+"/users/1")
	get(t, c, "GET", srv.URL+"/nope")
	get(t, c, "POST", srv.URL+"/created")
	get(t, c, "HEAD", srv.URL+"/empty")
	get(t, c, "GET", srv.URL+"/early")
	req, err := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/host", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "example.com"
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_server_active_requests 0`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="DELETE",http_response_status_code="405",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route="/users/{id}"} 2`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="202",http_route="/host"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="204",http_route="/early"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="404",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="HEAD",http_response_status_code="200",http_route="/empty"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="POST",http_response_status_code="201",http_route="/created"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="_OTHER",http_response_status_code="405",http_route=""} 1`,
	})
}

// TestServerPanic checks that a request whose handler panicked is recorded
// with the status code it sent, or none, as net/http sends none then.
func TestServerPanic(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	for _, status := range []int{0, http.StatusAccepted} {
		h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if status != 0 {
				w.WriteHeader(status)
			}
			panic(http.ErrAbortHandler)
		}))
		func() {
			defer func() {
				if v := recover(); v != http.ErrAbortHandler {
					t.Errorf("recovered %v, want the handler's panic", v)
				}
			}()
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
		}()
	}
	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_server_active_requests 0`,
		`http_server_request_duration_seconds_count{error_type="panic",http_request_method="GET",http_response_status_code="",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="panic",http_request_method="GET",http_response_status_code="202",http_route=""} 1`,
	})
}

func TestServerHijack(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	// The server doesn't wait for the handlers of hijacked connections.
	var handlers sync.WaitGroup
	handlers.Add(2)
	h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			t.Error("the writer of an HTTP/1.1 server isn't a Flusher")
		}
		if r.URL.Path == "/upgrade" {
			w.WriteHeader(http.StatusSwitchingProtocols)
		}
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if r.URL.Path != "/upgrade" {
			_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi")
			_ = buf.Flush()
		}
	}))
	srv := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer handlers.Done()
		h.ServeHTTP(w, r)
	}))

	resp, err := srv.Client().Get(srv.URL + "/raw")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "hi" {
		t.Errorf("body %q, want hi", body)
	}
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.Write([]byte("GET /upgrade HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: test\r\n\r\n"))
	resp, err = http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("upgrade: %v, %v", resp, err)
	}
	_ = conn.Close()
	handlers.Wait()

	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_server_active_requests 0`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="101",http_route=""} 1`,
	})
}

// TestServerWriter checks the status codes of responses written through
// the optional interfaces of the writer a handler gets.
func TestServerWriter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler func(*testing.T, http.ResponseWriter)
		code    int
		body    string
	}{
		{"Flush", func(t *testing.T, w http.ResponseWriter) {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
			}
			w.WriteHeader(http.StatusTeapot) // Too late.
		}, http.StatusOK, ""},
		{"ReadFrom", func(t *testing.T, w http.ResponseWriter) {
			// A reader without WriteTo, so io.Copy uses ReadFrom.
			if _, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("abc")}); err != nil {
				t.Error(err)
			}
		}, http.StatusOK, "abc"},
		{"ReadFrom of nothing", func(t *testing.T, w http.ResponseWriter) {
			if _, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("")}); err != nil {
				t.Error(err)
			}
			w.WriteHeader(http.StatusNotFound) // Not too late.
		}, http.StatusNotFound, ""},
		{"WriteString", func(t *testing.T, w http.ResponseWriter) {
			_, _ = io.WriteString(w, "abc")
		}, http.StatusOK, "abc"},
		{"Write past Content-Length", func(t *testing.T, w http.ResponseWriter) {
			w.Header().Set("Content-Length", "0")
			// net/http sends the header before it fails.
			if _, err := w.Write([]byte("x")); !errors.Is(err, http.ErrContentLength) {
				t.Errorf("Write: %v", err)
			}
			w.WriteHeader(http.StatusServiceUnavailable) // Too late.
		}, http.StatusOK, ""},
		{"WriteString past Content-Length", func(t *testing.T, w http.ResponseWriter) {
			w.Header().Set("Content-Length", "0")
			if _, err := io.WriteString(w, "x"); !errors.Is(err, http.ErrContentLength) {
				t.Errorf("WriteString: %v", err)
			}
			w.WriteHeader(http.StatusServiceUnavailable) // Too late.
		}, http.StatusOK, ""},
		{"ReadFrom past Content-Length", func(t *testing.T, w http.ResponseWriter) {
			w.Header().Set("Content-Length", "0")
			if _, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("x")}); !errors.Is(err, http.ErrContentLength) {
				t.Errorf("ReadFrom: %v", err)
			}
			w.WriteHeader(http.StatusServiceUnavailable) // Too late: net/http committed 200.
		}, http.StatusOK, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := notch.NewRegistry()
			s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
			srv := newTestServer(t, s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(time.Minute)); err != nil {
					t.Errorf("SetWriteDeadline through Unwrap: %v", err)
				}
				tc.handler(t, w)
			})))
			resp, err := srv.Client().Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != tc.code || string(body) != tc.body {
				t.Errorf("got %d %q, want %d %q", resp.StatusCode, body, tc.code, tc.body)
			}
			equalLines(t, samples(t, reg, "_count"), []string{
				fmt.Sprintf(`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="%d",http_route=""} 1`, tc.code),
			})
		})
	}
}

// TestServerWriterInterfaces checks that the writer a handler gets has
// the Flusher and Hijacker of the original, or of those its Unwrap
// methods return, and no others (not the original's CloseNotifier), that
// its Unwrap returns the original, and that a failed Hijack leaves the
// response to be recorded as usual.
func TestServerWriterInterfaces(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	cases := []struct {
		name          string
		w             http.ResponseWriter
		flush, hijack bool
	}{
		{"plain", &plainWriter{}, false, false},
		{"ResponseRecorder", httptest.NewRecorder(), true, false},
		{"Hijacker and Flusher", &hijackFlushWriter{}, true, true},
		{"Hijacker", &hijackOnlyWriter{}, false, true},
		{"CloseNotifier", &closeNotifyWriter{}, false, false},
		{"Unwrap to plain", &unwrapWriter{&plainWriter{}}, false, false},
		{"Unwrap to ResponseRecorder", &unwrapWriter{httptest.NewRecorder()}, true, false},
		{"Unwrap twice to Hijacker", &unwrapWriter{&unwrapWriter{&hijackOnlyWriter{}}}, false, true},
		{"Unwrap to Hijacker and Flusher", &unwrapWriter{&hijackFlushWriter{}}, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handled := false
			h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handled = true
				_, flush := w.(http.Flusher)
				_, hijack := w.(http.Hijacker)
				_, closeNotify := w.(interface{ CloseNotify() <-chan bool })
				_, rf := w.(io.ReaderFrom)
				_, sw := w.(io.StringWriter)
				if flush != tc.flush || hijack != tc.hijack || closeNotify || !rf || !sw {
					t.Errorf("Flusher %v, Hijacker %v, CloseNotifier %v, ReaderFrom %v, StringWriter %v", flush, hijack, closeNotify, rf, sw)
				}
				if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); !ok || u.Unwrap() != tc.w {
					t.Error("Unwrap doesn't return the original writer")
				}
				if flush {
					w.(http.Flusher).Flush()
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Errorf("Flush: %v", err)
					}
				}
				if hijack {
					if _, _, err := w.(http.Hijacker).Hijack(); err == nil {
						t.Error("Hijack of a test writer succeeded")
					}
				}
			}))
			h.ServeHTTP(tc.w, httptest.NewRequest("GET", "/", nil))
			if !handled {
				t.Error("the handler wasn't called")
			}
		})
	}

	// A Flush through http.ResponseController takes the writer's
	// FlushError, without a Hijacker too.
	flushes := map[string]func(http.ResponseWriter) error{
		"Flush": func(w http.ResponseWriter) error {
			w.(http.Flusher).Flush()
			return nil
		},
		"ResponseController": func(w http.ResponseWriter) error {
			return http.NewResponseController(w).Flush()
		},
	}
	for name, flush := range flushes {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := flush(w); err != nil {
					t.Error(err)
				}
			}))
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
			if !rec.Flushed || rec.Code != http.StatusOK {
				t.Errorf("recorder flushed %v, code %d", rec.Flushed, rec.Code)
			}
		})
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		fmt.Sprintf(`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route=""} %d`, len(cases)+len(flushes)),
	})
}

// TestServerWriteFailed checks that writes and flushes after a hijack, and
// flushes and copies that failed before sending anything, set no status
// code.
func TestServerWriteFailed(t *testing.T) {
	for _, tc := range []struct {
		name    string
		w       http.ResponseWriter
		hijack  bool
		code    string
		errType string
	}{
		{"after a hijack", &allWriter{}, true, "", ""},
		{"unsupported flush and failed copy", &unsupportedFlushFailWriter{}, false, "503", "503"},
		{"post-commit flush error", &failWriter{}, false, "200", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := notch.NewRegistry()
			s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
			h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.hijack {
					if _, _, err := w.(http.Hijacker).Hijack(); err != nil {
						t.Fatal(err)
					}
					_, _ = w.Write([]byte("x"))
					_, _ = io.WriteString(w, "x")
				}
				_, _ = io.Copy(w, struct{ io.Reader }{strings.NewReader("x")})
				_ = http.NewResponseController(w).Flush()
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			h.ServeHTTP(tc.w, httptest.NewRequest("GET", "/", nil))
			equalLines(t, samples(t, reg, "_count"), []string{
				fmt.Sprintf(`http_server_request_duration_seconds_count{error_type=%q,http_request_method="GET",http_response_status_code=%q,http_route=""} 1`, tc.errType, tc.code),
			})
		})
	}
}

type plainWriter struct{ header http.Header }

func (w *plainWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *plainWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *plainWriter) WriteHeader(int)             {}

type hijackOnlyWriter struct{ plainWriter }

func (w *hijackOnlyWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return nil, nil, errors.New("not a connection")
}

type hijackFlushWriter struct{ hijackOnlyWriter }

func (w *hijackFlushWriter) Flush() {}

// closeNotifyWriter has the CloseNotify method of http.CloseNotifier.
type closeNotifyWriter struct{ plainWriter }

func (w *closeNotifyWriter) CloseNotify() <-chan bool { return nil }

// allWriter has every optional interface Wrap keeps, and records what it
// gets but a Header call. Its Hijack succeeds, without a connection.
type allWriter struct {
	plainWriter
	code              int
	written, hijacked bool
}

func (w *allWriter) Flush()                      { w.written = true }
func (w *allWriter) WriteHeader(code int)        { w.code = code }
func (w *allWriter) Write(b []byte) (int, error) { w.written = true; return len(b), nil }
func (w *allWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.hijacked = true
	return nil, nil, nil
}

var errFailed = errors.New("failed")

// failWriter's writes fail and FlushError fails after committing 200.
type failWriter struct{ allWriter }

func (w *failWriter) Write([]byte) (int, error) { return 0, errFailed }
func (w *failWriter) FlushError() error         { return errFailed }

// unsupportedFlushFailWriter's writes fail before sending anything and it
// doesn't support Flush.
type unsupportedFlushFailWriter struct{ plainWriter }

func (w *unsupportedFlushFailWriter) Write([]byte) (int, error) { return 0, errFailed }

// readerFromWriter counts the calls of its ReadFrom method.
type readerFromWriter struct {
	plainWriter
	calls int
}

func (w *readerFromWriter) ReadFrom(r io.Reader) (int64, error) {
	w.calls++
	return io.Copy(io.Discard, r)
}

// TestServerReadFrom checks that the writer a handler gets copies through
// the original's ReadFrom if it has one, exactly once, also for a reader
// with WriteTo, which io.CopyBuffer would use rather than ReadFrom. That a
// copy of nothing records no implicit 200 is TestServerWriter's "ReadFrom
// of nothing": here, a handler that returns without a status records 200
// anyway.
func TestServerReadFrom(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	for _, body := range []string{"abc", ""} {
		// io.Copy, and a direct call with a reader that has WriteTo,
		// which io.CopyBuffer would use rather than the original's
		// ReadFrom.
		for _, copyFn := range []func(w http.ResponseWriter) (int64, error){
			func(w http.ResponseWriter) (int64, error) {
				return io.Copy(w, struct{ io.Reader }{strings.NewReader(body)})
			},
			func(w http.ResponseWriter) (int64, error) { return w.(io.ReaderFrom).ReadFrom(strings.NewReader(body)) },
		} {
			orig := new(readerFromWriter)
			s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if n, err := copyFn(w); n != int64(len(body)) || err != nil {
					t.Errorf("copy: %d, %v", n, err)
				}
			})).ServeHTTP(orig, httptest.NewRequest("GET", "/", nil))
			if orig.calls != 1 {
				t.Errorf("ReadFrom of the original called %d times, want 1", orig.calls)
			}
		}
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route=""} 4`,
	})
}

// unwrapWriter is a middleware's writer, with no methods but those of
// http.ResponseWriter and Unwrap.
type unwrapWriter struct{ w http.ResponseWriter }

func (w *unwrapWriter) Header() http.Header         { return w.w.Header() }
func (w *unwrapWriter) Write(b []byte) (int, error) { return w.w.Write(b) }
func (w *unwrapWriter) WriteHeader(code int)        { w.w.WriteHeader(code) }
func (w *unwrapWriter) Unwrap() http.ResponseWriter { return w.w }

func TestClient(t *testing.T) {
	reg := notch.NewRegistry()
	c := notch.Must(NewClient(reg.Scope().Tagged(notch.Labels{"client": "test"}), ClientConfig{}))
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			select {
			case <-release:
			case <-r.Context().Done():
			}
		case "/missing":
			http.NotFound(w, r)
		default:
			_, _ = io.WriteString(w, "body")
		}
	}))
	defer srv.Close()
	defer close(release)

	// A nil round tripper is http.DefaultTransport.
	client := &http.Client{Transport: c.Wrap(nil)}
	for _, tc := range []struct{ method, path string }{{"GET", "/"}, {"POST", "/missing"}, {"PURGE", "/"}} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if tc.path == "/" && string(body) != "body" {
			t.Errorf("body %q, want body", body)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(20*time.Millisecond, cancel)
	if _, err = client.Do(req); err == nil {
		t.Error("a canceled request succeeded")
	}
	timeout := &http.Client{Transport: client.Transport, Timeout: 20 * time.Millisecond}
	if _, err = timeout.Get(srv.URL + "/slow"); err == nil {
		t.Error("a request past the client's timeout succeeded")
	}
	ctx, cancel = context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	req, err = http.NewRequestWithContext(ctx, "GET", srv.URL+"/slow", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Do(req); err == nil {
		t.Error("a request past its deadline succeeded")
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	if _, err = client.Get(closed.URL); err == nil {
		t.Error("a request to a closed server succeeded")
	}

	equalLines(t, samples(t, reg, "_count", "active"), []string{
		`http_client_active_requests{client="test"} 0`,
		`http_client_request_duration_seconds_count{client="test",error_type="_OTHER",http_request_method="GET",http_response_status_code=""} 1`,
		`http_client_request_duration_seconds_count{client="test",error_type="canceled",http_request_method="GET",http_response_status_code=""} 1`,
		`http_client_request_duration_seconds_count{client="test",error_type="timeout",http_request_method="GET",http_response_status_code=""} 2`,
		`http_client_request_duration_seconds_count{client="test",error_type="",http_request_method="GET",http_response_status_code="200"} 1`,
		`http_client_request_duration_seconds_count{client="test",error_type="404",http_request_method="POST",http_response_status_code="404"} 1`,
		`http_client_request_duration_seconds_count{client="test",error_type="",http_request_method="_OTHER",http_response_status_code="200"} 1`,
	})
}

// idleTransport counts the calls of its CloseIdleConnections method.
type idleTransport struct {
	staticTransport
	closed int
}

func (t *idleTransport) CloseIdleConnections() { t.closed++ }

func TestClientCloseIdleConnections(t *testing.T) {
	c := notch.Must(NewClient(notch.NewRegistry().Scope(), ClientConfig{}))
	next := new(idleTransport)
	(&http.Client{Transport: c.Wrap(next)}).CloseIdleConnections()
	if next.closed != 1 {
		t.Errorf("CloseIdleConnections called %d times, want 1", next.closed)
	}
	// A round tripper without the method is left alone.
	(&http.Client{Transport: c.Wrap(staticTransport{})}).CloseIdleConnections()
}

type timeoutError struct{}

func (timeoutError) Error() string { return "timed out" }
func (timeoutError) Timeout() bool { return true }

func TestMethod(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ in, want string }{
		{"", "GET"}, {"GET", "GET"}, {"HEAD", "HEAD"}, {"POST", "POST"}, {"PUT", "PUT"}, {"PATCH", "PATCH"},
		{"DELETE", "DELETE"}, {"CONNECT", "CONNECT"}, {"OPTIONS", "OPTIONS"}, {"TRACE", "TRACE"},
		{"get", "_OTHER"}, {"PURGE", "_OTHER"}, {"QUERY", "_OTHER"},
	} {
		if got := method(tc.in); got != tc.want {
			t.Errorf("method(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// pastDeadline is a context whose deadline passed, but which isn't done
// yet, as when http.Client.Timeout cancels a request a moment before its
// context's timer fires.
type pastDeadline struct{ context.Context }

func (pastDeadline) Deadline() (time.Time, bool) { return time.Now().Add(-time.Millisecond), true }

func TestErrorType(t *testing.T) {
	t.Parallel()
	bg := t.Context()
	expired, cancel := context.WithTimeout(bg, -time.Second)
	defer cancel()
	canceled, cancel := context.WithCancel(bg)
	cancel()
	later, cancel := context.WithTimeout(bg, time.Hour)
	defer cancel()
	// A transport's error that doesn't say why the request failed.
	canceledErr := errors.New("net/http: request canceled")
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want string
	}{
		{"Canceled", bg, context.Canceled, "canceled"},
		{"wrapped Canceled", bg, fmt.Errorf("get: %w", context.Canceled), "canceled"},
		{"joined Canceled", bg, errors.Join(errors.New("a"), context.Canceled), "canceled"},
		{"DeadlineExceeded", bg, context.DeadlineExceeded, "timeout"},
		{"os.ErrDeadlineExceeded", bg, os.ErrDeadlineExceeded, "timeout"},
		{"OpError of a timeout", bg, &net.OpError{Op: "dial", Err: timeoutError{}}, "timeout"},
		{"wrapped timeout", bg, fmt.Errorf("x: %w", timeoutError{}), "timeout"},
		{"joined timeout", bg, errors.Join(errors.New("a"), timeoutError{}), "timeout"},
		{"url.Error of a wrapped timeout", bg, &url.Error{Op: "Post", URL: "http://x", Err: fmt.Errorf("x: %w", timeoutError{})}, "timeout"},
		{"other", bg, errors.New("connection refused"), "_OTHER"},
		{"OpError of another error", bg, &net.OpError{Op: "dial", Err: errors.New("no")}, "_OTHER"},
		{"wrapped other", bg, fmt.Errorf("%w", io.ErrUnexpectedEOF), "_OTHER"},
		{"expired context", expired, canceledErr, "timeout"},
		{"context past its deadline", pastDeadline{bg}, canceledErr, "timeout"},
		{"canceled context", canceled, canceledErr, "canceled"},
		{"context with a later deadline", later, canceledErr, "_OTHER"},
		{"context without a deadline", bg, canceledErr, "_OTHER"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := errorType(tc.ctx, tc.err); got != tc.want {
				t.Errorf("errorType(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}

func TestRegistration(t *testing.T) {
	reg := notch.NewRegistry()
	a := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	b := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	if a.duration.With("GET", "200", "", "") != b.duration.With("GET", "200", "", "") || a.active != b.active {
		t.Error("registering a server twice gave other series")
	}
	clientBuckets := []float64{0.1, 1}
	notch.Must(NewClient(reg.Scope(), ClientConfig{Buckets: clientBuckets}))
	// Mutating caller's Buckets slice must not affect registered buckets.
	clientBuckets[0] = 999
	notch.Must(NewClient(reg.Scope(), ClientConfig{Buckets: []float64{0.1, 1}}))
	if _, err := NewClient(reg.Scope(), ClientConfig{}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a client with other buckets: %v, want ErrConflict", err)
	}
	if _, err := NewServer(reg.Scope().Tagged(notch.Labels{"handler": "x"}), ServerConfig{}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a server with other constant labels: %v, want ErrConflict", err)
	}
	if _, err := NewServer(nil, ServerConfig{}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("nil scope: %v, want ErrInvalid", err)
	}
	other := notch.NewRegistry()
	if _, err := NewServer(other.Scope(), ServerConfig{Buckets: []float64{2, 1}}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("decreasing buckets: %v, want ErrInvalid", err)
	}
	notch.Must(other.Scope().Gauge("http_server_active_requests", ""))
	if _, err := NewServer(other.Scope(), ServerConfig{}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a gauge with the same name: %v, want ErrConflict", err)
	}
	// A failed registration registers neither metric.
	if _, err := other.Scope().Gauge("http_server_request_duration_seconds", ""); err != nil {
		t.Errorf("the histogram's name after a failed registration: %v", err)
	}

	// The effective series cap is part of the histogram's identity.
	unlimited := notch.NewRegistry(notch.WithDefaultMaxSeries(0)).Scope()
	notch.Must(NewServer(unlimited, ServerConfig{}))
	notch.Must(NewServer(unlimited, ServerConfig{HistogramOptions: []notch.Option{notch.WithMaxSeries(0)}}))
	if _, err := NewServer(unlimited, ServerConfig{HistogramOptions: []notch.Option{notch.WithMaxSeries(1)}}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a server with a cap: %v, want ErrConflict", err)
	}

	// Route isn't part of the metrics' identity.
	bounds := []float64{0.1, 1}
	for _, tc := range []struct {
		name  string
		scope *notch.Scope
	}{
		{"a registry", notch.NewRegistry().Scope()},
		{"NewDiscard", notch.NewDiscard()},
	} {
		routed := notch.Must(NewServer(tc.scope, ServerConfig{Buckets: bounds, Route: contextRoute}))
		plain := notch.Must(NewServer(tc.scope, ServerConfig{Buckets: bounds}))
		if plain.duration.With("GET", "200", "/a", "") != routed.duration.With("GET", "200", "/a", "") || plain.active != routed.active {
			t.Errorf("%s: a server with Route got other series", tc.name)
		}
		if _, err := NewServer(tc.scope, ServerConfig{Buckets: bounds, Route: func(*http.Request) string { return "/x" }}); err != nil {
			t.Errorf("%s: a server with another route function: %v", tc.name, err)
		}
	}

	// Descriptors expose scope and prefixed metric names.
	subScope := notch.NewRegistry().Scope().Sub("api")
	subSrv := notch.Must(NewServer(subScope, ServerConfig{}))
	if subSrv.Scope() != subScope || subSrv.DurationMetric() != "api_http_server_request_duration_seconds" || subSrv.ActiveMetric() != "api_http_server_active_requests" {
		t.Errorf("descriptors = (%v, %q, %q)", subSrv.Scope(), subSrv.DurationMetric(), subSrv.ActiveMetric())
	}
	subCli := notch.Must(NewClient(subScope, ClientConfig{}))
	if subCli.Scope() != subScope || subCli.DurationMetric() != "api_http_client_request_duration_seconds" || subCli.ActiveMetric() != "api_http_client_active_requests" {
		t.Errorf("client descriptors = (%v, %q, %q)", subCli.Scope(), subCli.DurationMetric(), subCli.ActiveMetric())
	}
}

type sleepTransport struct {
	delay time.Duration
	resp  *http.Response
}

func (t sleepTransport) RoundTrip(*http.Request) (*http.Response, error) {
	time.Sleep(t.delay)
	return t.resp, nil
}

// TestLatency checks the latency a Server and a Client record: the time
// between the clock readings before and after the request.
func TestLatency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
		s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(300 * time.Millisecond)
		})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
		c := notch.Must(NewClient(reg.Scope(), ClientConfig{}))
		_, _ = c.Wrap(sleepTransport{300 * time.Millisecond, &http.Response{StatusCode: http.StatusOK}}).RoundTrip(httptest.NewRequest("GET", "/", nil))
		equalLines(t, samples(t, reg, `le="0.25"`, `le="0.5"`, "_sum"), []string{
			`http_client_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",le="0.25"} 0`,
			`http_client_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",le="0.5"} 1`,
			`http_client_request_duration_seconds_sum{error_type="",http_request_method="GET",http_response_status_code="200"} 0.3`,
			`http_server_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",http_route="",le="0.25"} 0`,
			`http_server_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",http_route="",le="0.5"} 1`,
			`http_server_request_duration_seconds_sum{error_type="",http_request_method="GET",http_response_status_code="200",http_route=""} 0.3`,
		})

		// Exact match with notch.DurationBuckets at 1128ms, where
		// time.Duration.Seconds rounds 1 ULP higher.
		reg2 := notch.NewRegistry()
		bounds := notch.DurationBuckets(1128 * time.Millisecond)
		s2 := notch.Must(NewServer(reg2.Scope(), ServerConfig{Buckets: bounds}))
		s2.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(1128 * time.Millisecond)
		})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
		c2 := notch.Must(NewClient(reg2.Scope(), ClientConfig{Buckets: bounds}))
		_, _ = c2.Wrap(sleepTransport{1128 * time.Millisecond, &http.Response{StatusCode: http.StatusOK}}).RoundTrip(httptest.NewRequest("GET", "/", nil))
		equalLines(t, samples(t, reg2, `le="1.128"`), []string{
			`http_client_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",le="1.128"} 1`,
			`http_server_request_duration_seconds_bucket{error_type="",http_request_method="GET",http_response_status_code="200",http_route="",le="1.128"} 1`,
		})
	})
}

func TestHistogramMaxSeries(t *testing.T) {
	reg := notch.NewRegistry(notch.WithDefaultMaxSeries(1))
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	c := notch.Must(NewClient(reg.Scope(), ClientConfig{HistogramOptions: []notch.Option{notch.WithMaxSeries(0)}}))
	for _, method := range []string{"GET", "POST", "PUT"} {
		s.duration.With(method, "200", "", "").Observe(1)
		c.duration.With(method, "200", "").Observe(1)
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_client_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="POST",http_response_status_code="200"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="PUT",http_response_status_code="200"} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="__overflow__",http_request_method="__overflow__",http_response_status_code="__overflow__",http_route="__overflow__"} 2`,
	})
}

// TestHistogramOptions checks that HistogramOptions reaches the
// latency histograms, that httpmetrics owns the seconds unit, and that
// options are part of their identity.
func TestHistogramOptions(t *testing.T) {
	reg := notch.NewRegistry()
	opts := []notch.Option{notch.WithNativeBuckets(), nil}
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{HistogramOptions: opts}))
	opts[0] = nil // Reusing the caller's slice must not change the registered options.
	s.duration.With("GET", "200", "", "").Observe(1)
	c := notch.Must(NewClient(reg.Scope(), ClientConfig{
		HistogramOptions: []notch.Option{notch.WithNativeBuckets(), notch.WithoutStripes()},
	}))
	c.duration.With("GET", "200", "").Observe(1)
	var v nativeVisitor
	link.Collect(context.Background(), reg, &v, new(link.Family), new(link.Series))
	if got, want := strings.Join(v.native, " "), "http_client_request_duration_seconds http_server_request_duration_seconds"; got != want {
		t.Errorf("histograms with native buckets: %s, want %s", got, want)
	}
	if _, err := NewServer(reg.Scope(), ServerConfig{HistogramOptions: []notch.Option{notch.WithNativeBuckets()}}); err != nil {
		t.Errorf("a server with the same options: %v", err)
	}
	if _, err := NewServer(reg.Scope(), ServerConfig{}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a server without native buckets: %v, want ErrConflict", err)
	}
	if _, err := NewClient(notch.NewRegistry().Scope(), ClientConfig{
		HistogramOptions: []notch.Option{notch.WithNativeBucketFactor(0.5)},
	}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("an invalid factor: %v, want ErrInvalid", err)
	}
}

// nativeVisitor records the names of the families with native buckets.
type nativeVisitor struct{ native []string }

func (v *nativeVisitor) Family(f *link.Family) {
	if f.Native {
		v.native = append(v.native, f.Name)
	}
}
func (v *nativeVisitor) Series(*link.Series) {}

// TestUnits checks that the latency histograms have the unit seconds,
// which OTLP sends, and the gauges of requests in flight none.
func TestUnits(t *testing.T) {
	reg := notch.NewRegistry()
	// Passing WithUnit in HistogramOptions cannot override the package-owned "seconds" unit.
	server := notch.Must(NewServer(reg.Scope(), ServerConfig{
		HistogramOptions: []notch.Option{notch.WithUnit("bytes")},
	}))
	server.active.Inc()
	server.duration.With("GET", "200", "", "").Observe(1)
	client := notch.Must(NewClient(reg.Scope(), ClientConfig{
		HistogramOptions: []notch.Option{notch.WithUnit("bytes")},
	}))
	client.active.Inc()
	client.duration.With("GET", "200", "").Observe(1)
	var v unitVisitor
	link.Collect(context.Background(), reg, &v, new(link.Family), new(link.Series))
	got := strings.Join(v.units, " ")
	want := "http_client_active_requests= http_client_request_duration_seconds=seconds http_server_active_requests= http_server_request_duration_seconds=seconds"
	if got != want {
		t.Errorf("got units %s, want %s", got, want)
	}
}

// unitVisitor records the name and unit of each family.
type unitVisitor struct{ units []string }

func (v *unitVisitor) Family(f *link.Family) { v.units = append(v.units, f.Name+"="+f.Unit) }
func (v *unitVisitor) Series(*link.Series)   {}

type staticTransport struct{ resp *http.Response }

func (t staticTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return t.resp, nil
}

// TestServerAllocations checks that recording a server request allocates
// only the writer its handler gets.
func TestServerAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	routed := notch.Must(NewServer(reg.Scope(), ServerConfig{Route: contextRoute}))
	procd := notch.Must(NewServer(reg.Scope(), ServerConfig{Procedures: []string{"/acme.v1.Svc/Call"}}))
	filtered := notch.Must(NewServer(reg.Scope(), ServerConfig{Filter: func(*http.Request) bool { return true }}))
	captured := notch.Must(NewServer(reg.Scope(), ServerConfig{CapturePattern: true}))
	// Exemplars are part of the histogram's identity: they need another
	// registry.
	exReg := notch.NewRegistry()
	exemplared := notch.Must(NewServer(exReg.Scope(), ServerConfig{Exemplars: testTrace}))
	discarded := notch.Must(NewServer(notch.NewDiscard(), ServerConfig{}))
	body := []byte("hello")
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	})
	req := httptest.NewRequest("GET", "/users/1", nil)
	req.Pattern = "GET /users/{id}"
	// A copy through ReadFrom from a reader without WriteTo, which takes a
	// buffer from the pool, since the writers aren't an io.ReaderFrom.
	src := bytes.NewReader(nil)
	readerOnly := &struct{ io.Reader }{src}
	copier := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		src.Reset(body)
		_, _ = io.Copy(w, readerOnly)
	})
	rreq := withRouteContext(httptest.NewRequest("GET", "/items/1", nil), &routeContext{route: "/items/{id}"})
	treq := httptest.NewRequest("GET", "/users/1", nil)
	treq.Header.Set(traceKey, "a")
	preq := httptest.NewRequest("POST", "/acme.v1.Svc/Call", nil)
	for _, tc := range []struct {
		name string
		h    http.Handler
		req  *http.Request
		want float64
	}{
		{"pattern", s.Wrap(handler), req, 1},
		{"ReadFrom", s.Wrap(copier), req, 1},
		{"WithRoute", routed.Wrap(handler), rreq, 1},
		{"Procedures", procd.Wrap(handler), preq, 1},
		{"Filter", filtered.Wrap(handler), req, 1},
		{"CapturePattern", captured.Wrap(handler), req, 4},
		{"WithExemplars", exemplared.Wrap(handler), treq, 1},
		{"NewDiscard", discarded.Wrap(handler), req, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, w := range []http.ResponseWriter{&plainWriter{}, &hijackFlushWriter{}, &unwrapWriter{&hijackFlushWriter{}}} {
				tc.h.ServeHTTP(w, tc.req)
				if n := testing.AllocsPerRun(1000, func() { tc.h.ServeHTTP(w, tc.req) }); n != tc.want {
					t.Errorf("%T: %v allocations per request, want %v", w, n, tc.want)
				}
			}
		})
	}
	for _, route := range []string{"/users/{id}", "/items/{id}"} {
		if got := samples(t, reg, `_count{error_type="",http_request_method="GET",http_response_status_code="200",http_route="`+route+`"}`); len(got) != 1 {
			t.Errorf("route %s wasn't recorded", route)
		}
	}
	if len(exemplars(exReg)) == 0 {
		t.Error("WithExemplars recorded no exemplar")
	}
}

func TestClientAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	c := notch.Must(NewClient(notch.NewRegistry().Scope(), ClientConfig{}))
	// Exemplars are part of the histogram's identity: they need another
	// registry.
	exReg := notch.NewRegistry()
	exemplared := notch.Must(NewClient(exReg.Scope(), ClientConfig{Exemplars: testTrace}))
	discarded := notch.Must(NewClient(notch.NewDiscard(), ClientConfig{}))
	ok := staticTransport{&http.Response{StatusCode: http.StatusOK}}
	req := httptest.NewRequest("POST", "/", nil)
	treq := httptest.NewRequest("GET", "/users/1", nil)
	treq.Header.Set(traceKey, "a")
	for _, tc := range []struct {
		name string
		rt   http.RoundTripper
		req  *http.Request
	}{
		{"200", c.Wrap(ok), req},
		{"503", c.Wrap(staticTransport{&http.Response{StatusCode: http.StatusServiceUnavailable}}), req},
		{"WithExemplars", exemplared.Wrap(ok), treq},
		{"NewDiscard", discarded.Wrap(ok), req},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _ = tc.rt.RoundTrip(tc.req)
			if n := testing.AllocsPerRun(1000, func() { _, _ = tc.rt.RoundTrip(tc.req) }); n != 0 {
				t.Errorf("%v allocations per request, want 0", n)
			}
		})
	}
	if len(exemplars(exReg)) == 0 {
		t.Error("WithExemplars recorded no exemplar")
	}
}

func TestClientErrorStatus(t *testing.T) {
	reg := notch.NewRegistry()
	c := notch.Must(NewClient(reg.Scope(), ClientConfig{}))
	req := httptest.NewRequest("GET", "/", nil)
	for _, status := range []int{0, 99, 100, 200, 302, 399, 400, 404, 503, 999, 1000} {
		_, _ = c.Wrap(staticTransport{&http.Response{StatusCode: status}}).RoundTrip(req)
	}
	equalLines(t, samples(t, reg, "_count"), []string{
		`http_client_request_duration_seconds_count{error_type="000",http_request_method="GET",http_response_status_code="000"} 1`,
		`http_client_request_duration_seconds_count{error_type="099",http_request_method="GET",http_response_status_code="099"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="100"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="200"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="302"} 1`,
		`http_client_request_duration_seconds_count{error_type="",http_request_method="GET",http_response_status_code="399"} 1`,
		`http_client_request_duration_seconds_count{error_type="400",http_request_method="GET",http_response_status_code="400"} 1`,
		`http_client_request_duration_seconds_count{error_type="404",http_request_method="GET",http_response_status_code="404"} 1`,
		`http_client_request_duration_seconds_count{error_type="503",http_request_method="GET",http_response_status_code="503"} 1`,
		`http_client_request_duration_seconds_count{error_type="999",http_request_method="GET",http_response_status_code="999"} 1`,
		`http_client_request_duration_seconds_count{error_type="_OTHER",http_request_method="GET",http_response_status_code="_OTHER"} 1`,
	})
}

func BenchmarkServer(b *testing.B) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest("GET", "/users/1", nil)
	req.Pattern = "GET /users/{id}"
	b.Run("ServeHTTP", func(b *testing.B) {
		w := &hijackFlushWriter{}
		b.ReportAllocs()
		for b.Loop() {
			h.ServeHTTP(w, req)
		}
	})
	b.Run("ServeHTTPParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			w := &hijackFlushWriter{}
			for pb.Next() {
				h.ServeHTTP(w, req)
			}
		})
	})
	b.Run("ServeHTTPWithRoute", func(b *testing.B) {
		s := notch.Must(NewServer(reg.Scope(), ServerConfig{Route: contextRoute}))
		h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		req := withRouteContext(httptest.NewRequest("GET", "/users/1", nil), &routeContext{route: "/users/{id}"})
		w := &hijackFlushWriter{}
		b.ReportAllocs()
		for b.Loop() {
			h.ServeHTTP(w, req)
		}
	})
}

// TestServerMethodCapturedPreHandler checks that mutating r.Method inside a
// handler does not alter the recorded incoming request method, and checks
// server error_type for 5xx and canceled requests.
func TestServerMethodCapturedPreHandler(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	h := s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Method = http.MethodDelete
		switch r.URL.Path {
		case "/500":
			w.WriteHeader(http.StatusInternalServerError)
		case "/cancel":
			// Context already canceled before headers.
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/ok", nil))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/500", nil))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "PUT", "/cancel", nil))

	equalLines(t, samples(t, reg, "_count"), []string{
		`http_server_request_duration_seconds_count{error_type="500",http_request_method="GET",http_response_status_code="500",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="",http_request_method="POST",http_response_status_code="200",http_route=""} 1`,
		`http_server_request_duration_seconds_count{error_type="canceled",http_request_method="PUT",http_response_status_code="",http_route=""} 1`,
	})
}

// TestServerReadFromWriterTo checks that ReadFrom uses r.WriteTo directly when
// the underlying ResponseWriter isn't an io.ReaderFrom.
func TestServerReadFromWriterTo(t *testing.T) {
	reg := notch.NewRegistry()
	s := notch.Must(NewServer(reg.Scope(), ServerConfig{}))
	wtCalls := 0
	src := &writerToReader{
		data: []byte("hello"),
		onWriteTo: func() {
			wtCalls++
		},
	}
	w := &plainWriter{}
	s.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := w.(io.ReaderFrom).ReadFrom(src)
		if n != 5 || err != nil {
			t.Errorf("ReadFrom: n=%d err=%v", n, err)
		}
	})).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if wtCalls != 1 {
		t.Errorf("WriteTo called %d times, want 1", wtCalls)
	}
}

type writerToReader struct {
	data      []byte
	onWriteTo func()
}

func (r *writerToReader) Read(p []byte) (int, error) { return 0, io.EOF }
func (r *writerToReader) WriteTo(w io.Writer) (int64, error) {
	r.onWriteTo()
	n, err := w.Write(r.data)
	return int64(n), err
}

func BenchmarkClient(b *testing.B) {
	reg := notch.NewRegistry()
	c := notch.Must(NewClient(reg.Scope(), ClientConfig{}))
	rt := c.Wrap(staticTransport{&http.Response{StatusCode: http.StatusOK}})
	req := httptest.NewRequest("GET", "/", nil)
	b.Run("RoundTrip", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = rt.RoundTrip(req)
		}
	})
	b.Run("RoundTripParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_, _ = rt.RoundTrip(req)
			}
		})
	})
}
