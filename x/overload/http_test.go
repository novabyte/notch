// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// TestWrapProtocols checks shed responses on the wire. In particular gRPC
// errors are trailers-only: status in the initial headers, no body or
// subsequent trailers. Use a frozen clock so the bucket stays empty.
func TestWrapProtocols(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run("HTTP"+strconv.Itoa(major), func(t *testing.T) {
			r := newRig(t, ThrottleConfig{MaxLimit: 1})
			srv := httptest.NewUnstartedServer(r.th.Wrap(http.NotFoundHandler()))
			srv.EnableHTTP2 = major == 2
			srv.StartTLS()
			defer srv.Close()
			srv.Client().Timeout = 5 * time.Second
			checkShedResponses(t, srv, major)
		})
	}
}

func checkShedResponses(t *testing.T, srv *httptest.Server, major int) {
	t.Helper()
	endStream := []byte{2, 0, 0, 0, 0}
	msg := `{"error":{"code":"unavailable","message":"overloaded"}}`
	binary.BigEndian.PutUint32(endStream[1:], uint32(len(msg)))
	endStream = append(endStream, msg...)
	for _, c := range []struct {
		name, method, target string
		header               http.Header
		status               int
		want                 http.Header
		body                 []byte
	}{
		{"gRPC", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/grpc+proto"}},
			200, http.Header{"Content-Type": {"application/grpc+proto"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"gRPC without a codec", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/grpc"}},
			200, http.Header{"Content-Type": {"application/grpc"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"gRPC with a parameter", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/grpc ; x=1"}},
			200, http.Header{"Content-Type": {"application/grpc ; x=1"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"gRPC-Web binary", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"Application/GRPC-Web+Proto"}},
			200, http.Header{"Content-Type": {"application/grpc-web+proto"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}}, nil},
		{"gRPC-Web", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/grpc-web-text"}},
			200, http.Header{"Content-Type": {"application/grpc-web-text"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}}, nil},
		{"Connect streaming", "POST", "/greet.v1.GreetService/GreetStream",
			http.Header{"Content-Type": {"application/connect+json"}},
			200, http.Header{"Content-Type": {"application/connect+json"}}, endStream},
		{"Connect unary", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/proto"}, "Connect-Protocol-Version": {"1"}},
			503, http.Header{"Content-Type": {"application/json"}, "Retry-After": {"*"}}, []byte(`{"code":"unavailable","message":"overloaded"}`)},
		{"Connect GET", "GET", "/greet.v1.GreetService/Greet?encoding=json&message=%7B%7D&connect=v1", nil,
			503, http.Header{"Content-Type": {"application/json"}, "Retry-After": {"*"}}, []byte(`{"code":"unavailable","message":"overloaded"}`)},
		{"GET without connect=v1", "GET", "/items?xconnect=v1&connect=v10&q=connect%3Dv1", nil,
			503, http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "Retry-After": {"*"}}, []byte("overloaded\n")},
		{"not gRPC-Web", "POST", "/upload",
			http.Header{"Content-Type": {"application/grpc-websocket"}},
			503, http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "Retry-After": {"*"}}, []byte("overloaded\n")},
		{"other", "POST", "/upload",
			http.Header{"Content-Type": {"application/json"}},
			503, http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "Retry-After": {"*"}}, []byte("overloaded\n")},
	} {
		req, err := http.NewRequestWithContext(t.Context(), c.method, srv.URL+c.target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if c.header != nil {
			req.Header = c.header
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.ProtoMajor != major || len(resp.Trailer) != 0 {
			t.Errorf("%s: %s, trailers %v, read error %v", c.name, resp.Proto, resp.Trailer, err)
		}
		if resp.StatusCode != c.status || !bytes.Equal(body, c.body) {
			t.Errorf("%s: status %d, body %q, want %d, %q", c.name, resp.StatusCode, body, c.status, c.body)
		}
		for k, v := range c.want {
			if got := resp.Header[k]; len(got) != 1 || got[0] == "" || got[0] != v[0] && v[0] != "*" {
				t.Errorf("%s: %s = %q, want %q", c.name, k, got, v)
			}
		}
		if ms := resp.Header.Get("Grpc-Retry-Pushback-Ms"); ms != "" {
			if n, err := strconv.Atoi(ms); err != nil || n < 250 || n >= 500 {
				t.Errorf("%s: Grpc-Retry-Pushback-Ms = %q, want 250 to 500", c.name, ms)
			}
		}
		if ra := resp.Header.Get("Retry-After"); ra != "" && ra != "1" && ra != "2" {
			t.Errorf("%s: Retry-After = %q, want 1 or 2", c.name, ra)
		}
		for _, k := range []string{"Grpc-Status", "Grpc-Message", "Retry-After", "Grpc-Retry-Pushback-Ms"} {
			if _, ok := c.want[k]; !ok && resp.Header[k] != nil {
				t.Errorf("%s: %s = %q, want none", c.name, k, resp.Header[k])
			}
		}
	}
}

// TestWrapHeaders checks the header values of the shed responses, which
// the responses share: middleware that adds to them after a shed changes
// neither the values another response added nor the request's
// Content-Type, which the gRPC, gRPC-Web and Connect streaming responses
// repeat, from values of their own for the codecs gRPC and ConnectRPC ship,
// matched without regard to case.
func TestWrapHeaders(t *testing.T) {
	r := newRig(t, ThrottleConfig{MaxLimit: 1})
	shed := r.th.Wrap(http.NotFoundHandler())
	// serve sheds req, then adds v to every header of the response, as
	// middleware may.
	serve := func(req *http.Request, v string) http.Header {
		w := &statusWriter{h: http.Header{}}
		shed.ServeHTTP(w, req)
		for k := range w.h {
			w.h.Add(k, v)
		}
		return w.h
	}
	for _, c := range []struct {
		name, method string
		header       http.Header
		want         string // the response's Content-Type
		own          bool   // a value of its own, not the request's
	}{
		{"plain", "GET", nil, "text/plain; charset=utf-8", true},
		{"Connect unary", "POST", http.Header{"Content-Type": {"application/proto"}, "Connect-Protocol-Version": {"1"}}, "application/json", true},
		{"gRPC", "POST", http.Header{"Content-Type": {"Application/GRPC+Proto"}}, "application/grpc+proto", true},
		{"gRPC, another codec", "POST", http.Header{"Content-Type": {"application/grpc+msgpack", "application/grpc"}}, "application/grpc+msgpack", false},
		{"gRPC-Web", "POST", http.Header{"Content-Type": {"application/GRPC-Web-Text"}}, "application/grpc-web-text", true},
		{"Connect streaming", "POST", http.Header{"Content-Type": {"application/connect+json"}}, "application/connect+json", true},
		{"Connect streaming, mixed case", "POST", http.Header{"Content-Type": {"Application/Connect+Proto"}}, "application/connect+proto", true},
	} {
		req := httptest.NewRequest(c.method, "/greet.v1.GreetService/Greet", nil)
		if c.header != nil {
			req.Header = c.header.Clone()
		}
		w := &statusWriter{h: http.Header{}}
		shed.ServeHTTP(w, req)
		ct, sent := w.h["Content-Type"], req.Header["Content-Type"]
		if len(ct) != 1 || ct[0] != c.want || c.own && sent != nil && &ct[0] == &sent[0] {
			t.Errorf("%s: Content-Type %q, want %q, a value of its own", c.name, ct, c.want)
		}
		a, b := serve(req, "a"), serve(req, "b")
		for k, v := range a {
			if len(v) != 2 || v[1] != "a" || len(b[k]) != 2 || b[k][1] != "b" {
				t.Errorf("%s: %s = %q, then %q, want each response's own addition", c.name, k, v, b[k])
			}
		}
		if !slices.Equal(req.Header["Content-Type"], c.header["Content-Type"]) {
			t.Errorf("%s: the request's Content-Type became %q, want %q", c.name, req.Header["Content-Type"], c.header["Content-Type"])
		}
	}
	// The retry hints a response picks at random have no room to add to
	// either.
	hints := r.th.hints.Load()
	for i := range hintVariants {
		if cap(hints.seconds[i]) != 1 || cap(hints.millis[i]) != 1 {
			t.Errorf("retry hints %d: capacities %d and %d, want 1", i, cap(hints.seconds[i]), cap(hints.millis[i]))
		}
	}
}

// TestRetryHints checks that the retry hints follow the fuse: one Interval,
// then while it's blown how long until it heals, each in variants spread
// up to twice that, in whole seconds from that rounded up for Retry-After,
// which the shed responses pick at random.
func TestRetryHints(t *testing.T) {
	r := newRig(t, ThrottleConfig{Fuse: FusePolicy{Melts: 1, Reset: 8 * time.Second}})
	check := func(name string, secs, millis []string) {
		t.Helper()
		hints := r.th.hints.Load()
		for i := range hintVariants {
			if hints.seconds[i][0] != secs[i] || hints.millis[i][0] != millis[i] {
				t.Fatalf("%s: variant %d: %v, %v, want %v, %v", name, i, hints.seconds[i], hints.millis[i], secs[i], millis[i])
			}
		}
	}
	check("ok", []string{"1", "1", "1", "1", "2", "2", "2", "2"}, []string{"250", "281", "312", "343", "375", "406", "437", "468"})
	if rep := r.run(t, 1000, 500, 0.2); !rep.Blown {
		t.Fatalf("%+v, want the fuse blown", rep)
	}
	check("blown", []string{"8", "9", "10", "11", "12", "13", "14", "15"}, []string{"8000", "9000", "10000", "11000", "12000", "13000", "14000", "15000"})
	r.run(t, 1000, -1, 0.01)
	check("blown a second", []string{"7", "8", "9", "10", "11", "11", "12", "13"}, []string{"7000", "7875", "8750", "9625", "10500", "11375", "12250", "13125"})
	// The responses pick each variant.
	h := r.th.Wrap(http.NotFoundHandler())
	seen, after := map[string]bool{}, map[string]bool{}
	for range 1000 {
		w := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/greet.v1.GreetService/Greet", nil)
		req.Header.Set("Content-Type", "application/grpc")
		h.ServeHTTP(w, req)
		seen[w.Header().Get("Grpc-Retry-Pushback-Ms")] = true
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
		after[w.Header().Get("Retry-After")] = true
	}
	if len(seen) != hintVariants || len(after) != 7 {
		t.Errorf("pushbacks %v, Retry-After %v, want the %d variants, and 7 values", seen, after, hintVariants)
	}
}

// TestWrapOptions checks that Wrap never sheds OPTIONS requests, such as
// CORS preflights, with Classify or without, and counts them as Critical.
func TestWrapOptions(t *testing.T) {
	for _, classify := range []func(*http.Request) Request{nil, func(*http.Request) Request { return Request{Priority: Low} }} {
		r := newRig(t, ThrottleConfig{MinLimit: 1e-9, MaxLimit: 1e-9, Classify: classify})
		h := r.th.Wrap(http.NotFoundHandler())
		for range 10 {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("OPTIONS", "/work", nil))
			if w.Code != http.StatusNotFound {
				t.Fatalf("OPTIONS answered %d, want the handler's 404", w.Code)
			}
		}
		if n := r.th.admitted[Critical].load(); n != 10 {
			t.Errorf("%d Critical requests admitted, want 10", n)
		}
	}
}

// TestDryRun checks that a throttle in a dry run admits every request and
// counts those it would have shed, while it steps as it would otherwise.
func TestDryRun(t *testing.T) {
	r := newRig(t, ThrottleConfig{DryRun: true})
	rep := r.run(t, 1000, 500, 0.2)
	if !rep.Hot || rep.Limit != 350 {
		t.Fatalf("overload step: %+v, want hot, limit 350", rep)
	}
	rep = r.run(t, 1000, -1, 0.05)
	if r.admitted != 1000 || rep.Shed < 640 || rep.Shed > 660 {
		t.Fatalf("limited step: %+v, %d admitted, want all of them, 650 per second would-be sheds", rep, r.admitted)
	}
	h := r.th.Wrap(http.NotFoundHandler())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("Wrap in a dry run answered %d, want the handler's 404", w.Code)
	}
	if v := value(t, r.reg, "overload_would_shed_total", notch.Labels{"priority": "normal", "reason": "limit"}); v < 640 {
		t.Errorf("overload_would_shed_total = %v, want about 650", v)
	}
	_ = r.reg.AppendText(nil)
}
