// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"compress/gzip"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

var gzipPool = sync.Pool{New: func() any {
	gz, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return gz
}}

// A HandlerOption configures the handler Registry.Handler returns.
type HandlerOption func(*handlerOptions)

type handlerOptions struct {
	created       bool
	noOpenMetrics bool
	openMetrics2  bool
	noCompression bool
	// maxInFlight is the limit of WithMaxRequestsInFlight, 0 for none.
	maxInFlight int64
}

// WithMaxRequestsInFlight limits the requests the handler scrapes the
// registry for at once, waiting ones included, to n. A registry runs one
// scrape at a time, so while a scrape is slow, or an OnCollect function
// blocks, the requests that arrive wait for it, each holding a connection
// and a goroutine until its client gives up. Past n, the handler answers
// 503 Service Unavailable at once, with a Retry-After header of 1 second,
// as the Prometheus Go client does with its MaxRequestsInFlight (without
// the header), and the scraper tries again at its next interval. HEAD
// requests, which don't scrape, aren't counted. n <= 0 means no limit, the
// default. The handlers of a registry count their requests apart.
func WithMaxRequestsInFlight(n int) HandlerOption {
	return func(o *handlerOptions) { o.maxInFlight = int64(max(n, 0)) }
}

// WithoutCompression makes the handler never compress its responses, for
// a scraper that reaches it over a fast network, or through a proxy that
// compresses them itself. By default, it compresses them with gzip when
// the request's Accept-Encoding header allows it.
func WithoutCompression() HandlerOption {
	return func(o *handlerOptions) { o.noCompression = true }
}

// WithCreatedSamples makes the handler write a _created sample after each
// counter and histogram series in OpenMetrics 1.0: when the series was
// created, in seconds since the epoch. Prometheus uses them, with its
// created timestamp ingestion on, to tell a counter's reset from its first
// values, and stores each as a series of its own otherwise, so they're off
// by default, as in the Prometheus Go client. Counter funcs never get one,
// since when their values started counting isn't known, and neither do
// the counters of collectors.RegisterCgroup and collectors.RegisterDB, for
// the same reason. The protobuf format carries created timestamps and
// OpenMetrics 2.0 start times without the option, with the same exceptions.
func WithCreatedSamples() HandlerOption {
	return func(o *handlerOptions) { o.created = true }
}

// WithoutOpenMetrics makes the handler never serve OpenMetrics 1.0: a
// scraper that prefers it, as Prometheus does, gets the text format, or the
// protobuf format if it asks for that. OpenMetrics writes the le label of a
// bucket with a whole-number bound as 1.0 where the text format writes 1,
// and Prometheus 2 stores them as written, so the option keeps the series
// that rules and dashboards with exact le matchers select while Prometheus
// 2 scrapes the text format. Without OpenMetrics, # UNIT lines and
// exemplars reach only scrapers of the protobuf format, and
// WithCreatedSamples does nothing. Scrapers that ask for OpenMetrics 2.0
// still get it with WithOpenMetrics2.
func WithoutOpenMetrics() HandlerOption {
	return func(o *handlerOptions) { o.noOpenMetrics = true }
}

// WithOpenMetrics2 makes the handler serve OpenMetrics 2.0.0, as its
// release candidate specifies it, to a scraper whose Accept header names
// version=2.0.0 or version=2.0.0-rc for application/openmetrics-text and
// prefers it; the response names the version it asked for. Entries without
// a version, and wildcards, still get OpenMetrics 1.0.0, as the
// specification requires. It's experimental: its output may change in any
// release, as the specification may.
//
// OpenMetrics 2.0 writes each series on one line: a counter's family has
// its samples' name, foo_total; a histogram's count, sum, native buckets
// and classic buckets are one value; counters (but not counter funcs) and
// histograms have their start time inline, after st@; and exemplars come
// last, a histogram with classic buckets those of its buckets in their
// order, and one with native buckets only all of its own, sorted by value.
// In a registry with UTF-8 names, names are quoted unless the scraper's
// escaping parameter names another scheme.
func WithOpenMetrics2() HandlerOption {
	return func(o *handlerOptions) { o.openMetrics2 = true }
}

// Handler returns an http.Handler that serves the registry's metrics to
// GET and HEAD requests: in OpenMetrics 1.0.0 or the Prometheus protobuf
// format (delimited io.prometheus.client.MetricFamily messages) when the
// request's Accept header prefers it, as Prometheus' does, and in the
// Prometheus text format otherwise (see WithoutOpenMetrics and
// WithOpenMetrics2), gzip-compressed when the request's Accept-Encoding
// allows it (see WithoutCompression). The protobuf format and OpenMetrics
// 2.0 carry native histograms (see WithNativeBuckets). Buffers and
// compressors are pooled across requests. The pool keeps buffers of up to
// 16 MiB; a registry whose last output plus an eighth is larger keeps a
// buffer of that size between scrapes, uncompressed even when responses
// are gzip-compressed, until every scraped format's output fits the pool
// again. A HEAD request
// gets the headers a GET would get, but without Content-Length, since it
// doesn't scrape: OnCollect functions and collectors don't run for it. A
// request whose context is done before its scrape starts, while it waits
// for the registry's other scrapes, gets 503 Service Unavailable without a
// scrape; one whose context is done after its scrape started gets the
// scrape.
func (r *Registry) Handler(opts ...HandlerOption) http.Handler {
	r.mustInit()
	h := &handler{r: r}
	for _, opt := range opts {
		if opt != nil {
			opt(&h.opts)
		}
	}
	return h
}

type handler struct {
	r    *Registry
	opts handlerOptions
	// inFlight counts the requests scraping or waiting to, with
	// WithMaxRequestsInFlight.
	inFlight atomic.Int64
}

func (h *handler) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}
	if limit := h.opts.maxInFlight; limit > 0 && req.Method == http.MethodGet {
		if h.inFlight.Add(1) > limit {
			h.inFlight.Add(-1)
			w.Header().Set("Retry-After", "1")
			http.Error(w, "notch: too many scrapes in flight", http.StatusServiceUnavailable)
			return
		}
		defer h.inFlight.Add(-1)
	}
	f, params := negotiateParams(req.Header.Values("Accept"), h.opts.noOpenMetrics, h.opts.openMetrics2)
	esc, ct := escapeUnderscores, f.contentType()
	if h.r.utf8 {
		esc, ct = negotiateNames(f, params)
	} else if f == formatOpenMetrics2 && openMetrics2RC(params) {
		ct = openMetrics2RCContentType
	}
	hdr := w.Header()
	hdr.Set("Content-Type", ct)
	gzipped := false
	if h.opts.noCompression {
		hdr.Add("Vary", "Accept")
	} else {
		hdr.Add("Vary", "Accept, Accept-Encoding")
		gzipped = acceptsGzip(req.Header.Values("Accept-Encoding"))
	}
	if gzipped {
		hdr.Set("Content-Encoding", "gzip")
	}
	if req.Method == http.MethodHead {
		return
	}
	ctx := req.Context()
	// The buffer is taken once the scrape starts, so the requests waiting
	// for theirs don't hold one.
	lb := lazyBuffer{r: h.r, fm: f}
	var b []byte
	var scraped bool
	if f == formatProto {
		b, scraped = h.r.appendProtoContext(ctx, nil, &lb, esc)
	} else {
		b, scraped = h.r.appendExposition(ctx, nil, &lb, f, esc, h.opts.created && f == formatOpenMetrics)
	}
	p := lb.p
	if !scraped {
		// The client went away while the request waited for the scrapes
		// before it. Without a response, net/http would send an empty 200,
		// and an empty body isn't valid gzip.
		hdr.Del("Content-Encoding")
		http.Error(w, "notch: request canceled before its scrape", http.StatusServiceUnavailable)
		return
	}
	if gzipped {
		gz := gzipPool.Get().(*gzip.Writer)
		gz.Reset(w)
		_, _ = gz.Write(b)
		_ = gz.Close()
		gz.Reset(io.Discard)
		gzipPool.Put(gz)
	} else {
		hdr.Set("Content-Length", strconv.Itoa(len(b)))
		_, _ = w.Write(b)
	}
	h.r.putScrapeBuffer(f, p, b)
}

// acceptsGzip reports whether Accept-Encoding header values allow gzip,
// by name or through "*", with a non-zero quality. An explicit gzip entry
// wins over "*", and an invalid quality counts as zero.
func acceptsGzip(values []string) bool {
	star := false
	for _, v := range values {
		for v != "" {
			var elem string
			elem, v = cutAt(v, ',')
			coding, params := cutAt(elem, ';')
			switch coding = trimOWS(coding); {
			case equalFold(coding, "gzip"):
				return codingQuality(params) > 0
			case coding == "*":
				star = codingQuality(params) > 0
			}
		}
	}
	return star
}

// codingQuality returns the quality of an Accept-Encoding entry with the
// parameters params, in thousandths as parseQuality returns it: 1000 if
// it has none, and 0 if it's invalid.
func codingQuality(params string) int {
	for params != "" {
		var p string
		p, params = cutAt(params, ';')
		n, v, _ := strings.Cut(p, "=")
		if n = trimOWS(n); n == "q" || n == "Q" {
			q, _ := parseQuality(trimOWS(v))
			return q
		}
	}
	return 1000
}

// openMetricsContentType is the media type of OpenMetrics 1.0.0.
const openMetricsContentType = "application/openmetrics-text; version=1.0.0; charset=utf-8"

// openMetrics2ContentType and openMetrics2RCContentType are the media
// types of OpenMetrics 2.0.0, by the version the scraper asked for.
const (
	openMetrics2ContentType   = "application/openmetrics-text; version=2.0.0; charset=utf-8"
	openMetrics2RCContentType = "application/openmetrics-text; version=2.0.0-rc; charset=utf-8"
)

// openMetrics2RC reports whether the parameters of the Accept entry that
// picked OpenMetrics 2.0 ask for the version of its release candidates.
func openMetrics2RC(params string) bool {
	return mediaParam(params, "version") == "2.0.0-rc"
}

// format is a format the handler serves. To add one, add a constant before
// numFormats, its media type to contentType, the media ranges it matches
// to match, and its encoder to ServeHTTP.
type format uint8

const (
	formatText         format = iota // the Prometheus text format 0.0.4
	formatOpenMetrics                // OpenMetrics 1.0.0
	formatProto                      // the Prometheus protobuf format
	formatOpenMetrics2               // OpenMetrics 2.0.0, with WithOpenMetrics2
	numFormats
)

func (f format) contentType() string {
	switch f {
	case formatOpenMetrics:
		return openMetricsContentType
	case formatProto:
		return protoContentType
	case formatOpenMetrics2:
		return openMetrics2ContentType
	}
	return TextContentType
}

// match returns how specifically the media range m names the format f: 4
// for its media type with its version or required parameters, 3 for its
// media type without them, 2 for its type with "*", 1 for "*/*", and 0
// if m doesn't match f.
func (f format) match(m *mediaRange) int {
	switch f {
	case formatText:
		switch {
		case m.is("text", "plain"):
			// Text 1.0.0 differs from 0.0.4 only by quoted UTF-8 names,
			// which classic names don't need; a registry with UTF-8 names
			// answers it as 1.0.0 (see negotiateNames).
			switch m.param("version") {
			case "0.0.4", "1.0.0":
				return 4
			case "":
				return 3
			}
		case m.is("text", "*"):
			return 2
		case m.is("*", "*"):
			return 1
		}
	case formatOpenMetrics:
		switch {
		case m.is("application", "openmetrics-text"):
			// 0.0.1 is the draft that became 1.0.0, with the same syntax.
			switch m.param("version") {
			case "1.0.0", "0.0.1":
				return 4
			case "":
				return 3
			}
		case m.is("application", "*"):
			return 2
		case m.is("*", "*"):
			return 1
		}
	case formatProto:
		// Only scrapers that name it get a binary format.
		if m.is("application", "vnd.google.protobuf") && m.param("proto") == "io.prometheus.client.MetricFamily" && m.param("encoding") == "delimited" {
			return 4
		}
	case formatOpenMetrics2:
		// Only scrapers that name its version get it: the specification
		// says to default to 1.0.0.
		if m.is("application", "openmetrics-text") {
			if v := m.param("version"); v == "2.0.0" || v == "2.0.0-rc" {
				return 4
			}
		}
	}
	return 0
}

// negotiateParams picks the format for the values of a request's Accept
// header, and returns the parameters of the media range that gave the
// format its quality (the first, if several did), such as its escaping
// scheme, or "" if none did. Each format takes the quality of the most
// specific media ranges that match it (the highest, if several do), so
// "application/openmetrics-text;q=0, */*" rules OpenMetrics out. The
// format with the highest quality wins, then the one named more
// specifically, then the earlier format, so "*/*" gets the text format.
// Without an acceptable format, or a header, it's the text format too: a
// scrape gets an answer rather than a 406. With noOpenMetrics,
// OpenMetrics 1.0.0 is never chosen, as if it wasn't served, and
// OpenMetrics 2.0.0 is chosen only with openMetrics2.
func negotiateParams(values []string, noOpenMetrics, openMetrics2 bool) (format, string) {
	// OpenMetrics 2.0 comes last, so without it the others take the work
	// they took before it.
	served := numFormats
	if !openMetrics2 {
		served = formatOpenMetrics2
	}
	var q, spec [numFormats]int
	var params [numFormats]string
	for _, v := range values {
		for v != "" {
			var elem string
			elem, v = cutAt(v, ',')
			m, ok := parseMediaRange(elem)
			if !ok {
				continue
			}
			for f := range served {
				switch s := f.match(&m); {
				case s == 0 || s < spec[f]:
				case s > spec[f]:
					spec[f], q[f], params[f] = s, m.q, m.params
				case m.q > q[f]:
					q[f], params[f] = m.q, m.params
				}
			}
		}
	}
	best := formatText
	for f := range served {
		if f == formatOpenMetrics && noOpenMetrics {
			continue
		}
		if q[f] > q[best] || (q[f] == q[best] && spec[f] > spec[best]) {
			best = f
		}
	}
	if q[best] == 0 {
		return formatText, ""
	}
	return best, params[best]
}

// mediaRange is an entry of an Accept header: a media type, possibly with
// "*" for the subtype or both, its parameters and its quality.
type mediaRange struct {
	typ, subtype string
	// params are the parameters before the quality, unparsed: see param.
	params string
	// q is the quality in thousandths, from 0 to 1000.
	q int
}

// is reports whether m's type and subtype are typ and subtype, ignoring
// case.
func (m *mediaRange) is(typ, subtype string) bool {
	return equalFold(m.typ, typ) && equalFold(m.subtype, subtype)
}

// equalFold is strings.EqualFold for tokens, which are ASCII.
func equalFold(a, b string) bool {
	return len(a) == len(b) && (a == b || strings.EqualFold(a, b))
}

// param returns the value of m's parameter name (see mediaParam).
func (m *mediaRange) param(name string) string {
	return mediaParam(m.params, name)
}

// mediaParam returns the value of the parameter name, compared without
// case, in params, the parameters of a media range, or "" if it isn't
// there. A quoted value loses its quotes but keeps its backslash escapes.
func mediaParam(params, name string) string {
	for params != "" {
		var p string
		p, params = cutAt(params, ';')
		n, v, _ := strings.Cut(trimOWS(p), "=")
		if equalFold(n, name) {
			return unquote(v)
		}
	}
	return ""
}

// parseMediaRange parses an entry of an Accept header, and reports whether
// it's valid. Extension parameters after the quality are ignored.
func parseMediaRange(s string) (m mediaRange, ok bool) {
	mt, rest := cutAt(s, ';')
	typ, subtype, ok := strings.Cut(trimOWS(mt), "/")
	if !ok || !isToken(typ) || !isToken(subtype) || (typ == "*" && subtype != "*") {
		return m, false
	}
	m = mediaRange{typ: typ, subtype: subtype, params: rest, q: 1000}
	for rest != "" {
		start := rest
		var p string
		p, rest = cutAt(rest, ';')
		n, v, ok := strings.Cut(trimOWS(p), "=")
		switch {
		case !ok || !isToken(n) || v == "":
			return m, false
		case n == "q" || n == "Q":
			if m.q, ok = parseQuality(v); !ok {
				return m, false
			}
			m.params = m.params[:len(m.params)-len(start)]
			return m, true
		case v[0] == '"':
			if len(unquote(v)) != len(v)-2 {
				return m, false
			}
		case !isToken(v):
			return m, false
		}
	}
	return m, true
}

// parseQuality parses a quality value, 0 to 1 with up to three decimals,
// into thousandths.
func parseQuality(s string) (int, bool) {
	if s == "" || (s[0] != '0' && s[0] != '1') {
		return 0, false
	}
	q := int(s[0]-'0') * 1000
	s = s[1:]
	if s == "" {
		return q, true
	}
	if s[0] != '.' || len(s) > 4 {
		return 0, false
	}
	for i, scale := 1, 100; i < len(s); i, scale = i+1, scale/10 {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		q += int(c-'0') * scale
	}
	if q > 1000 {
		return 0, false
	}
	return q, true
}

// cutAt returns the text before the first sep of s that isn't in a quoted
// string, and the text after it.
func cutAt(s string, sep byte) (before, after string) {
	// Most values have no quoted strings.
	n := strings.IndexByte(s, sep)
	if n < 0 {
		n = len(s)
	}
	if strings.IndexByte(s[:n], '"') < 0 {
		if n == len(s) {
			return s, ""
		}
		return s[:n], s[n+1:]
	}
	quoted := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			quoted = !quoted
		case '\\':
			if quoted {
				i++
			}
		case sep:
			if !quoted {
				return s[:i], s[i+1:]
			}
		}
	}
	return s, ""
}

// unquote returns s without the quotes of a quoted string, up to its
// closing quote, or s if it isn't quoted.
func unquote(s string) string {
	if s == "" || s[0] != '"' {
		return s
	}
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return s[1:i]
		}
	}
	return s[1:]
}

// trimOWS trims the spaces and tabs HTTP allows around elements.
func trimOWS(s string) string {
	for s != "" && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for s != "" && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

// tokenChars marks the characters of HTTP tokens.
var tokenChars = func() (t [256]bool) {
	for _, c := range "!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ" {
		t[c] = true
	}
	return t
}()

// isToken reports whether s is an HTTP token.
func isToken(s string) bool {
	for i := range len(s) {
		if !tokenChars[s[i]] {
			return false
		}
	}
	return s != ""
}
