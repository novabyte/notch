// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
	"github.com/novabyte/notch/httpmetrics"
)

// What the app recorded, to compare with what the servers stored.
type expected struct {
	samples   map[string]*expSample
	hists     map[string]*expHist
	exemplars map[string]*expExemplar // by trace and span ID
	created   map[string]time.Time
	lastTrace string // of e2e_exemplar_requests_total's latest exemplar
}

type expSample struct {
	reg, name string
	labels    map[string]string
	value     float64
}

type expHist struct {
	reg, name      string
	labels         map[string]string
	bounds         []float64 // nil for native buckets only
	cumulative     []uint64  // per bound, then +Inf
	count          uint64
	sum            float64
	native         bool
	exemplars      bool
	zero, pos, neg uint64
	values         []float64
}

type expExemplar struct {
	metric string
	value  float64
	at     time.Time
	http   bool
}

func labelKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k, v := range labels {
		if v != "" {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(labels[k]))
	}
	return b.String()
}

func labels(kv ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

func (x *expected) add(reg, name string, l map[string]string, d float64) {
	k := reg + "|" + name + "|" + labelKey(l)
	s := x.samples[k]
	if s == nil {
		s = &expSample{reg: reg, name: name, labels: l}
		x.samples[k] = s
	}
	s.value += d
}

func (x *expected) set(reg, name string, l map[string]string, v float64) {
	x.add(reg, name, l, 0)
	x.samples[reg+"|"+name+"|"+labelKey(l)].value = v
}

func (x *expected) observe(reg, name string, l map[string]string, bounds []float64, native, exemplars bool, v float64) {
	k := reg + "|" + name + "|" + labelKey(l)
	h := x.hists[k]
	if h == nil {
		h = &expHist{reg: reg, name: name, labels: l, bounds: bounds, cumulative: make([]uint64, len(bounds)+1), native: native, exemplars: exemplars}
		x.hists[k] = h
	}
	for i, b := range bounds {
		if v <= b {
			h.cumulative[i]++
		}
	}
	h.cumulative[len(bounds)]++
	h.count++
	h.sum += v
	switch {
	case v == 0:
		h.zero++
	case v > 0:
		h.pos++
	default:
		h.neg++
	}
	h.values = append(h.values, v)
}

func (h *expHist) median() float64 {
	vs := slices.Sorted(slices.Values(h.values))
	return vs[len(vs)/2]
}

const escHelp = "Counts by tricky label values: backslash \\, newline \n, \"quotes\", ünïcödé ✓."

var (
	escValues = []string{
		`quote"d`,
		`back\slash`,
		"new\nline",
		"héllo wörld 世界 🎆",
		`all "three" \ ` + "\n" + ` end`,
		"tab\there",
		"bad\xffbyte",
	}
	cycle         = []float64{-2, -1, -0.5, 0, 0.25, 0.5, 0.75, 1, 2, 3, 7}
	classicBounds = []float64{-1, 0, 0.5, 1, 2.5, 5}
	bothBounds    = []float64{0.1, 1, 10}
	utf8Bounds    = []float64{0.1, 0.5, 1}
)

// The app records metrics in two registries, main and utf8 (with UTF-8
// names), and sends HTTP requests through httpmetrics.
type app struct {
	main, utf8 *notch.Registry
	exp        expected
	ticks      int
	steps      int
	cgroupErr  error

	api         *httptest.Server
	refused     string // the URL of a closed port
	client      *http.Client
	sent        int          // requests step sent the API server
	served      atomic.Int64 // requests the API server handled
	slowArrived chan struct{}

	requests, exCounter, taggedAPI, taggedWorker *notch.Counter
	work, exFloat                                *notch.FloatCounter
	temperature, level                           *notch.Gauge
	queue                                        *notch.IntGauge
	escapes, taggedOps, capped                   *notch.CounterVec
	escGauge                                     *notch.GaugeVec
	funcTicks                                    atomic.Int64
	classic, native, both                        *notch.Histogram
	nativeVec                                    *notch.HistogramVec

	uDuration *notch.HistogramVec
	uActive   *notch.IntGaugeVec
	uJobs     *notch.CounterVec
	uTemp     *notch.Gauge
	uClassic  *notch.Gauge
	uColon    *notch.Counter
}

func newApp(t *testing.T) *app {
	a := &app{
		main: notch.NewRegistry(),
		utf8: notch.NewRegistry(notch.WithUTF8Names()),
		exp: expected{
			samples:   map[string]*expSample{},
			hists:     map[string]*expHist{},
			exemplars: map[string]*expExemplar{},
			created:   map[string]time.Time{},
		},
		slowArrived: make(chan struct{}, 1),
	}
	r := a.main
	a.requests = notch.Must(r.Scope().Counter("e2e_requests_total", "Requests handled."))
	a.exp.created["e2e_requests_total"] = time.Now()
	a.work = notch.Must(r.Scope().FloatCounter("e2e_work_seconds_total", "Seconds of work done.", notch.WithUnit("seconds")))
	a.exp.created["e2e_work_seconds_total"] = time.Now()
	a.temperature = notch.Must(r.Scope().Gauge("e2e_temperature_celsius", "Current temperature.", notch.WithUnit("celsius")))
	a.queue = notch.Must(r.Scope().IntGauge("e2e_queue_length", "Items in the queue."))
	a.escapes = notch.Must(r.Scope().CounterVec("e2e_escapes_total", escHelp, []string{"value", "kind"}))
	a.escGauge = notch.Must(r.Scope().GaugeVec("e2e_escapes_value", escHelp, []string{"value"}))
	if _, err := r.Scope().CounterFunc("e2e_func_ticks_total", "Ticks, read from a func.", func(context.Context) float64 {
		return float64(a.funcTicks.Load())
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Scope().GaugeFunc("e2e_func_level_ratio", "A ratio, read from a func.", func(context.Context) float64 {
		return math.Mod(float64(a.funcTicks.Load()), 10) / 10
	}, notch.WithUnit("ratio")); err != nil {
		t.Fatal(err)
	}
	api := r.Scope().Tagged(notch.Labels{"service": "api", "region": "eu-west-1"})
	worker := r.Scope().Tagged(notch.Labels{"service": "worker", "region": "eu-west-1"})
	a.taggedAPI = notch.Must(api.Counter("e2e_tagged_requests_total", "Requests by service."))
	a.taggedWorker = notch.Must(worker.Counter("e2e_tagged_requests_total", "Requests by service."))
	a.taggedOps = notch.Must(api.CounterVec("e2e_tagged_ops_total", "Operations by service and op.", []string{"op"}))
	a.capped = notch.Must(r.Scope().CounterVec("e2e_capped_total", "Requests by user, capped at 3 series.", []string{"user"}, notch.WithMaxSeries(3)))
	for _, u := range []string{"u1", "u2", "u3"} {
		a.capped.With(u)
	}
	a.level = notch.Must(r.Scope().Sub("e2e_sub").Gauge("level", "A gauge in a Sub scope."))
	a.classic = notch.Must(r.Scope().Histogram("e2e_classic_seconds", "Classic histogram with negative and zero bounds.", classicBounds, notch.WithUnit("seconds"), notch.WithExemplars()))
	a.exp.created["e2e_classic_seconds"] = time.Now()
	a.native = notch.Must(r.Scope().Histogram("e2e_native_seconds", "Native-only histogram.", nil, notch.WithNativeBuckets(), notch.WithUnit("seconds"), notch.WithExemplars()))
	a.exp.created["e2e_native_seconds"] = time.Now()
	a.both = notch.Must(r.Scope().Histogram("e2e_both_seconds", "Histogram with classic and native buckets.", bothBounds, notch.WithNativeBucketFactor(2), notch.WithUnit("seconds"), notch.WithExemplars()))
	a.nativeVec = notch.Must(r.Scope().HistogramVec("e2e_native_vec_seconds", "Labeled native-only histogram.", []string{"op"}, nil, notch.WithNativeBucketFactor(1.1), notch.WithUnit("seconds")))
	a.exCounter = notch.Must(r.Scope().Counter("e2e_exemplar_requests_total", "Counter with exemplars.", notch.WithExemplars()))
	a.exFloat = notch.Must(r.Scope().FloatCounter("e2e_exemplar_cost_dollars_total", "Float counter with exemplars.", notch.WithExemplars(), notch.WithUnit("dollars")))

	if err := collectors.RegisterGo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterProcess(r.Scope()); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		t.Fatal(err)
	}
	// The cgroup's counters have no start time.
	a.cgroupErr = collectors.RegisterCgroup(r.Scope())
	if err := collectors.RegisterBuildInfo(r.Scope()); err != nil {
		t.Fatal(err)
	}
	if err := collectors.RegisterSelf(r.Scope()); err != nil {
		t.Fatal(err)
	}

	u := a.utf8
	a.uDuration = notch.Must(u.Scope().HistogramVec("http.server.request.duration", "Duration of HTTP server requests.", []string{"http.request.method", "http.response.status_code"}, utf8Bounds, notch.WithNativeBuckets()))
	a.uActive = notch.Must(u.Scope().IntGaugeVec("http.server.active_requests", "Requests in flight.", []string{"http.request.method"}))
	a.uJobs = notch.Must(u.Scope().CounterVec("app.jobs.processed_total", "Jobs processed.", []string{"job.kind"}))
	a.uTemp = notch.Must(u.Scope().Gauge("app.température", "Gauge with a non-ASCII name."))
	a.uClassic = notch.Must(u.Scope().Gauge("classic_up", "A classic name in a UTF-8 registry."))
	a.uColon = notch.Must(u.Scope().Counter("app:colon.requests_total", "Counter with a colon and a dot."))

	a.api = httptest.NewServer(a.instrument())
	t.Cleanup(a.api.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	a.refused = "http://" + ln.Addr().String()
	ln.Close()
	a.client = &http.Client{Transport: notch.Must(httpmetrics.NewClient(r.Scope(), httpmetrics.ClientConfig{})).Wrap(nil), Timeout: 15 * time.Second}
	return a
}

type requestIDKey struct{}

// requestID adds a request ID to the context of the request it passes on,
// a copy, as request ID, authentication and tracing middleware do.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, r.Header.Get("traceparent"))))
	})
}

func traceContext(n, metric int) (notch.TraceContext, string) {
	var c notch.TraceContext
	copy(c.TraceID[:8], []byte{0xe2, 0xe2, 0xe2, 0xe2, 0, 0, 0, byte(metric)})
	binary.BigEndian.PutUint64(c.TraceID[8:], uint64(n))
	binary.BigEndian.PutUint64(c.SpanID[:], uint64(metric)<<32|uint64(n))
	return c, hex.EncodeToString(c.TraceID[:]) + "/" + hex.EncodeToString(c.SpanID[:])
}

func (a *app) exemplar(metric string, v float64, id string) {
	a.exp.exemplars[id] = &expExemplar{metric: metric, value: v, at: time.Now()}
}

// tick updates every metric of both registries.
func (a *app) tick() {
	a.ticks++
	t := a.ticks
	x := &a.exp
	none := map[string]string{}

	n := uint64(t%5 + 1)
	a.requests.Add(n)
	x.add("main", "e2e_requests_total", none, float64(n))
	a.work.Add(0.25)
	x.add("main", "e2e_work_seconds_total", none, 0.25)
	temp := -3.5 + float64(t%10)*0.5
	a.temperature.Set(temp)
	x.set("main", "e2e_temperature_celsius", none, temp)
	d := int64(t%7) - 3
	a.queue.Add(d)
	x.add("main", "e2e_queue_length", none, float64(d))
	for i, v := range escValues {
		a.escapes.With(v, "esc").Add(uint64(i + 1))
		valid := strings.ToValidUTF8(v, "\uFFFD")
		x.add("main", "e2e_escapes_total", labels("value", valid, "kind", "esc"), float64(i+1))
		g := float64(t) + float64(i)/4
		a.escGauge.With(v).Set(g)
		x.set("main", "e2e_escapes_value", labels("value", valid), g)
	}
	ft := float64(a.funcTicks.Add(1))
	x.set("main", "e2e_func_ticks_total", none, ft)
	x.set("main", "e2e_func_level_ratio", none, math.Mod(ft, 10)/10)
	a.taggedAPI.Inc()
	x.add("main", "e2e_tagged_requests_total", labels("service", "api", "region", "eu-west-1"), 1)
	a.taggedWorker.Add(2)
	x.add("main", "e2e_tagged_requests_total", labels("service", "worker", "region", "eu-west-1"), 2)
	op := []string{"get", "put", "delete"}[t%3]
	a.taggedOps.With(op).Inc()
	x.add("main", "e2e_tagged_ops_total", labels("service", "api", "region", "eu-west-1", "op", op), 1)
	for i := 1; i <= 6; i++ {
		user := "u" + strconv.Itoa(i)
		a.capped.With(user).Inc()
		if i <= 3 {
			x.add("main", "e2e_capped_total", labels("user", user), 1)
		} else {
			x.add("main", "e2e_capped_total", labels("user", "__overflow__"), 1)
			x.add("main", "notch_overflow_lookups_total", labels("family", "e2e_capped_total"), 1)
		}
	}
	a.level.Set(float64(t % 4))
	x.set("main", "e2e_sub_level", none, float64(t%4))

	v := cycle[t%len(cycle)]
	tc, id := traceContext(t, 1)
	a.classic.ObserveWithExemplar(v, tc)
	x.observe("main", "e2e_classic_seconds", none, classicBounds, false, true, v)
	a.exemplar("e2e_classic_seconds", v, id)

	v = cycle[(t*3+1)%len(cycle)]
	tc, id = traceContext(t, 2)
	a.native.ObserveWithExemplar(v, tc)
	x.observe("main", "e2e_native_seconds", none, nil, true, true, v)
	a.exemplar("e2e_native_seconds", v, id)

	v = math.Abs(cycle[(t*7+2)%len(cycle)]) * 2
	tc, id = traceContext(t, 3)
	a.both.ObserveWithExemplar(v, tc)
	x.observe("main", "e2e_both_seconds", none, bothBounds, true, true, v)
	a.exemplar("e2e_both_seconds", v, id)

	for _, op := range []string{"read", "write"} {
		v := cycle[(t+len(op))%len(cycle)]
		a.nativeVec.With(op).Observe(v)
		x.observe("main", "e2e_native_vec_seconds", labels("op", op), nil, true, false, v)
	}

	n = uint64(t%3 + 1)
	tc, id = traceContext(t, 4)
	a.exCounter.AddWithExemplar(n, tc)
	x.add("main", "e2e_exemplar_requests_total", none, float64(n))
	a.exemplar("e2e_exemplar_requests_total", float64(n), id)
	x.lastTrace, _, _ = strings.Cut(id, "/")
	tc, id = traceContext(t, 5)
	a.exFloat.AddWithExemplar(0.5, tc)
	x.add("main", "e2e_exemplar_cost_dollars_total", none, 0.5)
	a.exemplar("e2e_exemplar_cost_dollars_total", 0.5, id)

	v = 0.125 * float64(t%8+1)
	a.uDuration.With("GET", "200").Observe(v)
	x.observe("utf8", "http.server.request.duration", labels("http.request.method", "GET", "http.response.status_code", "200"), utf8Bounds, true, false, v)
	if t%3 == 0 {
		a.uDuration.With("POST", "500").Observe(2)
		x.observe("utf8", "http.server.request.duration", labels("http.request.method", "POST", "http.response.status_code", "500"), utf8Bounds, true, false, 2)
	}
	a.uActive.With("GET").Set(int64(t % 5))
	x.set("utf8", "http.server.active_requests", labels("http.request.method", "GET"), float64(t%5))
	kind := []string{"email.send", "report.build"}[t%2]
	a.uJobs.With(kind).Inc()
	x.add("utf8", "app.jobs.processed_total", labels("job.kind", kind), 1)
	a.uTemp.Set(float64(t%30) - 5)
	x.set("utf8", "app.température", none, float64(t%30)-5)
	a.uClassic.Set(1)
	x.set("utf8", "classic_up", none, 1)
	a.uColon.Add(3)
	x.add("utf8", "app:colon.requests_total", none, 3)
}

// instrument returns the API server's handler: routes of a ServeMux behind
// httpmetrics, behind a wrapper that counts the requests it handled.
func (a *app) instrument() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "user %s\n", r.PathValue("id"))
	})
	mux.HandleFunc("POST /api/items", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("GET /api/fail", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	mux.HandleFunc("GET /api/slow", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	})
	server := notch.Must(httpmetrics.NewServer(a.main.Scope(), httpmetrics.ServerConfig{
		Exemplars: func(r *http.Request) notch.TraceContext {
			var c notch.TraceContext
			parts := strings.Split(r.Header.Get("traceparent"), "-")
			if len(parts) == 4 {
				_, _ = hex.Decode(c.TraceID[:], []byte(parts[1]))
				_, _ = hex.Decode(c.SpanID[:], []byte(parts[2]))
			}
			return c
		},
	}))
	h := requestID(server.Wrap(mux))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer a.served.Add(1)
		if r.URL.Path == "/api/slow" {
			select {
			case a.slowArrived <- struct{}{}:
			default:
			}
		}
		h.ServeHTTP(w, r)
	})
}

// A request the app sends, and what httpmetrics should record for it.
type request struct {
	method, path    string
	timeout         time.Duration
	trace           bool
	route           string // "-" for a request to a closed port
	serverCode      string
	serverErrorType string
	clientCode      string
	errorType       string
	methodLabel     string
}

var requests = []request{
	{method: "GET", path: "/api/users/42", route: "/api/users/{id}", serverCode: "200", clientCode: "200", trace: true},
	{method: "POST", path: "/api/items", route: "/api/items", serverCode: "201", clientCode: "201"},
	{method: "GET", path: "/api/fail", route: "/api/fail", serverCode: "500", serverErrorType: "500", clientCode: "500", errorType: "500", trace: true},
	{method: "GET", path: "/nope", serverCode: "404", clientCode: "404", errorType: "404"},
	{method: "PURGE", path: "/api/items", serverCode: "405", clientCode: "405", errorType: "405", methodLabel: "_OTHER"},
	{method: "HEAD", path: "/api/users/7", route: "/api/users/{id}", serverCode: "200", clientCode: "200"},
	{method: "GET", path: "/api/slow", timeout: 50 * time.Millisecond, route: "/api/slow", serverCode: "", serverErrorType: "canceled", errorType: "timeout"},
	{method: "GET", path: "/refused", route: "-", errorType: "_OTHER"},
	{method: "GET", path: "/api/users/9", route: "/api/users/{id}", serverCode: "200", clientCode: "200", trace: true},
}

// step sends the next request.
func (a *app) step(t *testing.T) {
	a.steps++
	n := a.steps
	req := requests[n%len(requests)]
	ctx := t.Context()
	if req.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.timeout)
		defer cancel()
	}
	u := a.api.URL + req.path
	if req.route == "-" {
		u = a.refused + req.path
	} else {
		a.sent++
	}
	r, err := http.NewRequestWithContext(ctx, req.method, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	if req.trace {
		var tc notch.TraceContext
		tc, id = traceContext(n, 9)
		r.Header.Set("traceparent", "00-"+hex.EncodeToString(tc.TraceID[:])+"-"+hex.EncodeToString(tc.SpanID[:])+"-01")
	}
	code := ""
	resp, err := a.client.Do(r)
	if err == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		code = strconv.Itoa(resp.StatusCode)
	}
	if code != req.clientCode {
		t.Errorf("%s %s: status %q (%v), want %q", req.method, req.path, code, err, req.clientCode)
	}
	method := cmp.Or(req.methodLabel, req.method)
	a.exp.add("main", "http_client_request_duration_seconds_count", labels("http_request_method", method, "http_response_status_code", code, "error_type", req.errorType), 1)
	if req.route == "-" {
		return
	}
	if req.timeout > 0 {
		select {
		case <-a.slowArrived:
		case <-time.After(5 * time.Second):
			t.Logf("the server didn't get %s %s before the client gave up", req.method, req.path)
			a.sent--
			return
		}
	}
	l := labels("http_request_method", method, "http_response_status_code", req.serverCode, "http_route", req.route, "error_type", req.serverErrorType)
	a.exp.add("main", "http_server_request_duration_seconds_count", l, 1)
	if req.trace {
		a.exp.exemplars[id] = &expExemplar{metric: "http_server_request_duration_seconds", at: time.Now(), http: true}
	}
}

// waitServed waits until the API server handled every request step sent
// it.
func (a *app) waitServed(timeout time.Duration) error {
	return waitFor(timeout, func() error {
		if n := a.served.Load(); n < int64(a.sent) {
			return fmt.Errorf("the API server handled %d of the %d requests sent to it", n, a.sent)
		}
		return nil
	})
}

// The edge app's registries hold values that the formats and Prometheus
// handle specially, recorded once.
type edgeApp struct {
	main, utf8 *notch.Registry
}

func newEdgeApp() *edgeApp {
	e := &edgeApp{main: notch.NewRegistry(), utf8: notch.NewRegistry(notch.WithUTF8Names())}
	r := e.main
	h := notch.Must(r.Scope().Histogram("edge_nan_classic", "Classic histogram with a NaN observation.", []float64{1, 2}))
	h.Observe(1)
	h.Observe(math.NaN())
	h = notch.Must(r.Scope().Histogram("edge_nan_native", "Native-only histogram with a NaN observation.", nil, notch.WithNativeBuckets()))
	h.Observe(1)
	h.Observe(math.NaN())
	h = notch.Must(r.Scope().Histogram("edge_inf_native", "Native-only histogram with infinite observations.", nil, notch.WithNativeBuckets()))
	h.Observe(1)
	h.Observe(math.Inf(1))
	h.Observe(math.Inf(-1))
	h = notch.Must(r.Scope().Histogram("edge_wide_native", "Native-only histogram with values far apart.", nil, notch.WithNativeBuckets()))
	for _, v := range []float64{1e-300, 1e300, 1, -1e300, 5e-324} {
		h.Observe(v)
	}
	h = notch.Must(r.Scope().Histogram("edge_inf_both", "Histogram with both kinds and infinite observations.", []float64{1}, notch.WithNativeBuckets()))
	h.Observe(0.5)
	h.Observe(math.Inf(1))
	g := notch.Must(r.Scope().GaugeVec("edge_special", "Special gauge values.", []string{"v"}))
	g.With("nan").Set(math.NaN())
	g.With("inf").Set(math.Inf(1))
	g.With("-inf").Set(math.Inf(-1))
	g.With("tiny").Set(5e-324)
	g.With("big").Set(math.MaxFloat64)
	c := notch.Must(r.Scope().Counter("edge_big_total", "A counter past 2^53.", notch.WithExemplars()))
	var tc notch.TraceContext
	tc.TraceID[15] = 1
	c.AddWithExemplar(1<<53+1, tc)
	notch.Must(r.Scope().Gauge("edge_bad_help", "Help with invalid UTF-8: \xff\xfe end.")).Set(1)
	notch.Must(e.utf8.Scope().GaugeVec("edge.colon", "UTF-8 registry with a colon in a label name.", []string{"k8s:pod", "a.b"})).With("p1", "x").Set(1)
	return e
}
