// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

// TestWrapProtocols checks shed responses on the wire. In particular gRPC
// errors are trailers-only: status in the initial headers, no body or
// subsequent trailers.
func TestWrapProtocols(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run("HTTP"+strconv.Itoa(major), func(t *testing.T) {
			r := newRig(t, ThrottleConfig{MinLimit: 1e-9, MaxLimit: 1e-9})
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
			200, http.Header{"Content-Type": {"application/grpc"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"gRPC-Web binary", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"Application/GRPC-Web+Proto"}},
			200, http.Header{"Content-Type": {"application/grpc-web+proto"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"gRPC-Web", "POST", "/greet.v1.GreetService/Greet",
			http.Header{"Content-Type": {"application/grpc-web-text"}},
			200, http.Header{"Content-Type": {"application/grpc-web-text"}, "Grpc-Status": {"14"}, "Grpc-Message": {"overloaded"}, "Grpc-Retry-Pushback-Ms": {"*"}}, nil},
		{"Connect streaming", "POST", "/greet.v1.GreetService/GreetStream",
			http.Header{"Content-Type": {"application/connect+json"}},
			200, http.Header{"Content-Type": {"application/connect+json"}, "Retry-After": {"*"}}, endStream},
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
		{"gRPC, unknown codec falls back", "POST", http.Header{"Content-Type": {"application/grpc+msgpack", "application/grpc"}}, "application/grpc", true},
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
}

// TestRetryHints checks that the retry hints follow the fuse: one Interval,
// then while it's blown how long until it heals, each in variants spread
// up to twice that, in whole seconds from that rounded up for Retry-After,
// which the shed responses pick at random.
func TestRetryHints(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{})
		check := func(name string, secs, millis []string) {
			t.Helper()
			hints := r.th.hints.Load()
			for i := range hintVariants {
				if hints.seconds[i] != secs[i] || hints.millis[i] != millis[i] {
					t.Fatalf("%s: variant %d: %v, %v, want %v, %v", name, i, hints.seconds[i], hints.millis[i], secs[i], millis[i])
				}
			}
		}
		check("ok", []string{"1", "1", "1", "1", "1", "1", "1", "1"}, []string{"250", "281", "312", "343", "375", "406", "437", "468"})
		var rep Report
		for range defaultFusePolicy.Melts {
			rep = r.run(t, 1000, 500, 0.2)
		}
		if !rep.Blown {
			t.Fatalf("%+v, want the fuse blown", rep)
		}
		check("blown", []string{"5", "6", "7", "7", "8", "9", "9", "10"}, []string{"5000", "5625", "6250", "6875", "7500", "8125", "8750", "9375"})
		r.run(t, 1000, -1, 0.01)
		check("blown a second", []string{"4", "5", "5", "6", "6", "7", "7", "8"}, []string{"4000", "4500", "5000", "5500", "6000", "6500", "7000", "7500"})
		// The responses pick each variant.
		h := r.th.Wrap(http.NotFoundHandler())
		seen, after := map[string]bool{}, map[string]bool{}
		for range 1000 {
			w := httptest.NewRecorder()
			req := httptest.NewRequest("POST", "/greet.v1.GreetService/Greet", nil)
			req.Header.Set("Content-Type", "application/grpc")
			h.ServeHTTP(w, req)
			if ms := w.Header().Get("Grpc-Retry-Pushback-Ms"); ms != "" {
				seen[ms] = true
			}
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
			if ra := w.Header().Get("Retry-After"); ra != "" {
				after[ra] = true
			}
		}
		if len(seen) != hintVariants || len(after) != 5 {
			t.Errorf("pushbacks %v, Retry-After %v, want %d and 5 variants", seen, after, hintVariants)
		}
	})
}

// TestWrapOptions checks that OPTIONS requests (including those carrying
// untrusted CORS preflight headers) default to Normal when Classify is nil
// and cannot bypass overload limits unless Classify explicitly marks them
// Critical.
func TestWrapOptions(t *testing.T) {
	r := newRig(t, ThrottleConfig{MinLimit: 1e-9, MaxLimit: 1e-9})
	h := r.th.Wrap(http.NotFoundHandler())
	// Exhaust the initial burst token first, then verify CORS preflight OPTIONS is shed.
	w0 := httptest.NewRecorder()
	h.ServeHTTP(w0, httptest.NewRequest("GET", "/work", nil))
	w := httptest.NewRecorder()
	req := httptest.NewRequest("OPTIONS", "/work", nil)
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("Access-Control-Request-Method", "POST")
	h.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("CORS preflight OPTIONS with nil Classify answered %d, want 503", w.Code)
	}
	if n := r.th.admitted[priorityIndex(Critical)].load(); n != 0 {
		t.Errorf("%d Critical requests admitted, want 0", n)
	}
	// Mutating shed header slice in place must not corrupt subsequent shed responses.
	if ct := w.Header()["Content-Type"]; len(ct) > 0 {
		ct[0] = "mutated/type"
	}
	if ra := w.Header()["Retry-After"]; len(ra) > 0 {
		ra[0] = "999999"
	}
	wNext := httptest.NewRecorder()
	h.ServeHTTP(wNext, httptest.NewRequest("GET", "/work", nil))
	if got := wNext.Header().Get("Content-Type"); got != plainTypeVal {
		t.Fatalf("subsequent shed Content-Type = %q, want %q", got, plainTypeVal)
	}
	if got := wNext.Header().Get("Retry-After"); got == "999999" {
		t.Fatalf("subsequent shed Retry-After corrupted to %q", got)
	}

	r2 := newRig(t, ThrottleConfig{
		MinLimit: 1e-9, MaxLimit: 1e-9,
		Classify: func(req *http.Request) Request {
			if req.Method == http.MethodOptions {
				return Request{Priority: Critical}
			}
			return Request{Priority: Low}
		},
	})
	h2 := r2.th.Wrap(http.NotFoundHandler())
	w2 := httptest.NewRecorder()
	h2.ServeHTTP(w2, req)
	if w2.Code != http.StatusNotFound {
		t.Fatalf("OPTIONS with explicit Critical Classify answered %d, want 404", w2.Code)
	}
}

// TestDryRun checks that a throttle in ModeDryRun admits every request and
// counts those it would have shed, while it steps as it would otherwise.
func TestDryRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{Mode: ModeDryRun})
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
	})
}

func TestWrapShareShed429AndResourceExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, ThrottleConfig{
			MaxLimit: 1000,
			Classify: func(req *http.Request) Request { return Request{Key: "heavy"} },
		})
		// Advance the clock so the global bucket has tokens, then cap the client's
		// fair share tightly so subsequent requests are shed with ReasonShare.
		time.Sleep(time.Second)
		r.th.clients.share.Store(math.Float64bits(1))
		r.th.clients.interval.Store(intervalOf(1))
		r.th.clients.tolerance.Store(int64(clientBurst))
		// Spend heavy's single initial token.
		if !r.th.Admit(Request{Key: "heavy"}).Admitted {
			t.Fatal("first request shed")
		}

		h := r.th.Wrap(http.NotFoundHandler())
		// Plain HTTP -> 429 Too Many Requests.
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/work", nil))
		if w.Code != http.StatusTooManyRequests || w.Body.String() != "rate limited\n" || w.Header().Get("Retry-After") == "" {
			t.Errorf("HTTP share shed: status=%d body=%q retry-after=%q", w.Code, w.Body.String(), w.Header().Get("Retry-After"))
		}
		// Connect unary -> 429 + resource_exhausted.
		w = httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/svc/Call", nil)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Connect-Protocol-Version", "1")
		h.ServeHTTP(w, req)
		if w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), `"resource_exhausted"`) {
			t.Errorf("Connect unary share shed: status=%d body=%q", w.Code, w.Body.String())
		}
		// Connect streaming -> 200 + end-of-stream resource_exhausted + Retry-After.
		w = httptest.NewRecorder()
		req = httptest.NewRequest("POST", "/svc/Stream", nil)
		req.Header.Set("Content-Type", "application/connect+proto")
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"resource_exhausted"`) || w.Header().Get("Retry-After") == "" {
			t.Errorf("Connect stream share shed: status=%d body=%q retry-after=%q", w.Code, w.Body.String(), w.Header().Get("Retry-After"))
		}
		// gRPC -> 200 + Grpc-Status 8 (RESOURCE_EXHAUSTED) + Grpc-Retry-Pushback-Ms.
		w = httptest.NewRecorder()
		req = httptest.NewRequest("POST", "/svc/Call", nil)
		req.Header.Set("Content-Type", "application/grpc+proto")
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK || w.Header().Get("Grpc-Status") != "8" || w.Header().Get("Grpc-Retry-Pushback-Ms") == "" {
			t.Errorf("gRPC share shed: status=%d headers=%v", w.Code, w.Header())
		}
	})
}

func TestWrapHTTP1UnreadBody(t *testing.T) {
	// Shedding on HTTP/1.1 with unread body sets Connection: close.
	r := newRig(t, ThrottleConfig{MinLimit: 1e-9, MaxLimit: 1e-9})
	h := r.th.Wrap(http.NotFoundHandler())
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/upload", strings.NewReader("unread-payload"))
	req.ProtoMajor = 1
	h.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Connection") != "close" {
		t.Errorf("HTTP/1 unread body shed: code=%d connection=%q", w.Code, w.Header().Get("Connection"))
	}
}

func TestWrapDirectGoodputExcludes5xxAndPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		th := notch.Must(NewThrottle(nil, ThrottleConfig{}))
		th.Step()
		h := th.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ok":
				w.WriteHeader(http.StatusOK)
			case "/err":
				w.WriteHeader(http.StatusInternalServerError)
			case "/panic":
				panic("boom")
			}
		}))
		for range 10 {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/ok", nil))
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/err", nil))
		}
		func() {
			defer func() { _ = recover() }()
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/panic", nil))
		}()
		if th.InFlight() != 0 {
			t.Fatalf("InFlight after requests and panic = %d, want 0", th.InFlight())
		}
		time.Sleep(time.Second)
		rep := th.Step()
		// 10 OK requests / 1s = 10 goodput (10x 500 + 1 panic excluded).
		if rep.Throughput != 10 {
			t.Errorf("direct goodput = %v, want 10", rep.Throughput)
		}
	})
}

func TestWrapClassifyPanicHEADUntrustedMediaAndGRPCErrorGoodput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 1. Classify panic degrades to a Normal anonymous request (never
		// bypassing MaxInFlight or rate limits) without crashing the request.
		th := notch.Must(NewThrottle(nil, ThrottleConfig{
			MaxLimit:    100,
			MaxInFlight: 1,
			Logger:      slog.New(slog.DiscardHandler),
			Classify:    func(*http.Request) Request { panic("classify-boom") },
		}))
		time.Sleep(time.Second)
		entered := make(chan struct{})
		release := make(chan struct{})
		h := th.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(entered)
			<-release
			w.WriteHeader(http.StatusOK)
		}))
		done := make(chan struct{})
		go func() {
			defer close(done)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
			if rec.Code != http.StatusOK {
				t.Errorf("first request after Classify panic got %d, want 200", rec.Code)
			}
		}()
		<-entered
		// A second concurrent request must still be rejected by MaxInFlight=1.
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, httptest.NewRequest("GET", "/", nil))
		if rec2.Code != http.StatusServiceUnavailable {
			t.Errorf("second concurrent request during Classify panic got %d, want 503 (MaxInFlight enforced)", rec2.Code)
		}
		close(release)
		<-done

		// 2. HEAD shed omits body; untrusted Content-Type falls back to canonical media;
		// nil r.URL and empty Connect-Protocol-Version slice do not panic or misclassify.
		r := newRig(t, ThrottleConfig{MaxLimit: 1})
		for range 5 {
			r.th.Allow()
		}
		shedH := r.th.Wrap(http.NotFoundHandler())
		rec := httptest.NewRecorder()
		shedH.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/", nil))
		if rec.Code != http.StatusServiceUnavailable || rec.Body.Len() != 0 {
			t.Errorf("HEAD shed: code=%d body=%q, want 503 empty body", rec.Code, rec.Body.String())
		}
		rec = httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/svc/M", nil)
		req.Header.Set("Content-Type", "application/grpc+"+strings.Repeat("x", 100))
		shedH.ServeHTTP(rec, req)
		if ct := rec.Header().Get("Content-Type"); ct != "application/grpc" {
			t.Errorf("unbounded grpc media reflected as %q, want application/grpc", ct)
		}
		rec = httptest.NewRecorder()
		nilURLReq := &http.Request{Method: http.MethodGet, Header: http.Header{"Connect-Protocol-Version": {}}}
		shedH.ServeHTTP(rec, nilURLReq)
		if rec.Header().Get("Content-Type") != "text/plain; charset=utf-8" {
			t.Errorf("empty Connect-Protocol-Version slice got Content-Type %q, want text/plain", rec.Header().Get("Content-Type"))
		}

		// 3. HTTP 200 with gRPC server error status (canonical Grpc-Status or
		// lowercase Trailer:grpc-status) is excluded from direct goodput.
		th2 := notch.Must(NewThrottle(nil, ThrottleConfig{}))
		th2.Step()
		gh := th2.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/fail":
				w.Header().Set("Grpc-Status", "13")
			case "/fail-trailer":
				w.Header().Set(http.TrailerPrefix+"grpc-status", "14")
			default:
				w.Header().Set("Grpc-Status", "0")
			}
			w.WriteHeader(http.StatusOK)
		}))
		for range 4 {
			gh.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/ok", nil))
			gh.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/fail", nil))
			gh.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/fail-trailer", nil))
		}
		time.Sleep(time.Second)
		if rep := th2.Step(); rep.Throughput != 4 {
			t.Errorf("gRPC goodput = %v, want 4 (excluding Grpc-Status=13 and Trailer:grpc-status=14)", rep.Throughput)
		}
	})
}

type fullTestWriter struct {
	statusWriter
	flushed   bool
	hijacked  bool
	readFromN int64
	wroteStr  string
	buf       bytes.Buffer
}

func (w *fullTestWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *fullTestWriter) WriteString(s string) (int, error) {
	w.wroteStr += s
	return w.buf.WriteString(s)
}
func (w *fullTestWriter) Flush() { w.flushed = true }
func (w *fullTestWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.hijacked = true
	return nil, nil, nil
}
func (w *fullTestWriter) ReadFrom(r io.Reader) (int64, error) {
	n, err := w.buf.ReadFrom(r)
	w.readFromN += n
	return n, err
}

func TestWrapWriterInterfaces(t *testing.T) {
	th := notch.Must(NewThrottle(nil, ThrottleConfig{}))

	// Plain statusWriter: must NOT implement Flusher or Hijacker, must support
	// Unwrap, WriteString, and ReadFrom fallback.
	sw := &statusWriter{h: http.Header{}}
	th.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, ok := w.(http.Flusher); ok {
			t.Error("plain writer unexpectedly implements http.Flusher")
		}
		if _, ok := w.(http.Hijacker); ok {
			t.Error("plain writer unexpectedly implements http.Hijacker")
		}
		if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); !ok || u.Unwrap() != sw {
			t.Errorf("Unwrap() did not return underlying writer")
		}
		if _, err := io.WriteString(w, "hi"); err != nil {
			t.Errorf("WriteString: %v", err)
		}
		if n, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("copy")}); err != nil || n != 4 {
			t.Errorf("ReadFrom fallback: n=%d err=%v, want 4, nil", n, err)
		}
	})).ServeHTTP(sw, httptest.NewRequest("GET", "/", nil))

	// Full writer: must preserve Flusher, Hijacker, ReaderFrom, StringWriter, Unwrap.
	fw := &fullTestWriter{statusWriter: statusWriter{h: http.Header{}}}
	th.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fl, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("full writer missing http.Flusher")
		}
		fl.Flush()
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("full writer missing http.Hijacker")
		}
		if _, _, err := hj.Hijack(); err != nil {
			t.Errorf("Hijack: %v", err)
		}
		if _, err := io.WriteString(w, "hello "); err != nil {
			t.Errorf("WriteString: %v", err)
		}
		if n, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("world")}); err != nil || n != 5 {
			t.Errorf("ReadFrom: n=%d err=%v, want 5, nil", n, err)
		}
		if u, ok := w.(interface{ Unwrap() http.ResponseWriter }); !ok || u.Unwrap() != fw {
			t.Errorf("Unwrap() did not return underlying fullTestWriter")
		}
	})).ServeHTTP(fw, httptest.NewRequest("GET", "/", nil))
	if !fw.flushed || !fw.hijacked || fw.wroteStr != "hello " || fw.readFromN != 5 || fw.buf.String() != "hello world" {
		t.Errorf("full writer state: flushed=%v hijacked=%v wroteStr=%q readFromN=%d buf=%q",
			fw.flushed, fw.hijacked, fw.wroteStr, fw.readFromN, fw.buf.String())
	}
}
