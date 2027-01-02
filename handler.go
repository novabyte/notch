// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const defaultMaxRequestsInFlight = 4

var gzipPool = sync.Pool{New: func() any {
	gz, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return gz
}}

// A Format is an exposition format that Registry.Handler can serve.
type Format uint8

const (
	// FormatText is the Prometheus text format 0.0.4 (and 1.0.0 with UTF-8 names).
	FormatText Format = iota
	// FormatOpenMetrics is OpenMetrics 1.0.0.
	FormatOpenMetrics
	// FormatProtobuf is the Prometheus delimited protobuf format
	// (io.prometheus.client.MetricFamily), which carries native histograms.
	FormatProtobuf
	// FormatOpenMetrics2 is OpenMetrics 2.0.0 (experimental: its wire output
	// may change as the OpenMetrics 2.0 specification evolves).
	FormatOpenMetrics2
	numFormats
)

const defaultAllowedFormats uint8 = (1 << FormatText) | (1 << FormatOpenMetrics) | (1 << FormatProtobuf)

// String returns the name of f.
func (f Format) String() string {
	switch f {
	case FormatText:
		return "text"
	case FormatOpenMetrics:
		return "openmetrics"
	case FormatProtobuf:
		return "protobuf"
	case FormatOpenMetrics2:
		return "openmetrics2"
	}
	return "Format(" + strconv.Itoa(int(f)) + ")"
}

// A HandlerOption configures the handler Registry.Handler returns.
type HandlerOption func(*handlerOptions)

type handlerOptions struct {
	created       bool
	noCompression bool
	allowed       uint8
	fallback      Format
	// maxInFlight is the limit of WithMaxRequestsInFlight, 0 for none.
	maxInFlight int64
}

// WithMaxRequestsInFlight limits the requests the handler scrapes the
// registry for at once, waiting ones included, to n. The default when the
// option is omitted is 4. Pass 0 to disable the limit. A negative limit
// panics.
//
// A registry runs one scrape at a time, so while a scrape is slow, or an
// OnCollect function blocks, the requests that arrive wait for it, each
// holding a connection and a goroutine until its client gives up. Past n,
// the handler answers 503 Service Unavailable at once, with a Retry-After
// header of 1 second, increments the registry's rejected-scrapes counter,
// and the scraper tries again at its next interval. HEAD requests, which
// don't scrape, aren't counted. The handlers of a registry count their
// requests apart.
func WithMaxRequestsInFlight(n int) HandlerOption {
	if n < 0 {
		panic(fmt.Sprintf("notch: WithMaxRequestsInFlight needs a non-negative limit, got %d", n))
	}
	return func(o *handlerOptions) { o.maxInFlight = int64(n) }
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

// WithFormats sets the exposition formats the handler serves. By default,
// Registry.Handler serves FormatText, FormatOpenMetrics and FormatProtobuf.
// Include FormatOpenMetrics2 to opt in to experimental OpenMetrics 2.0.0
// support, or omit FormatOpenMetrics to serve text and protobuf only.
//
// When a request's Accept header is empty or accepts none of the enabled
// formats, the handler falls back to FormatText if enabled, or otherwise
// the first format in formats. Passing no formats or an unknown Format
// panics.
func WithFormats(formats ...Format) HandlerOption {
	if len(formats) == 0 {
		panic("notch: WithFormats needs at least one format")
	}
	var allowed uint8
	fallback := formats[0]
	for _, f := range formats {
		if f >= numFormats {
			panic(fmt.Sprintf("notch: WithFormats got unknown format %v", f))
		}
		allowed |= 1 << f
		if f == FormatText {
			fallback = FormatText
		}
	}
	return func(o *handlerOptions) {
		o.allowed = allowed
		o.fallback = fallback
	}
}

// Handler returns an http.Handler that serves the registry's metrics to
// GET and HEAD requests: in OpenMetrics 1.0.0 or the Prometheus protobuf
// format (delimited io.prometheus.client.MetricFamily messages) when the
// request's Accept header prefers it, as Prometheus' does, and in the
// Prometheus text format otherwise (see WithFormats), gzip-compressed when
// the request's Accept-Encoding allows it (see WithoutCompression). The
// protobuf format and OpenMetrics 2.0 carry native histograms (see
// WithNativeBuckets).
//
// At most 4 GET scrapes may be in flight per handler by default (see
// WithMaxRequestsInFlight). Buffers and compressors are pooled across
// requests. The pool keeps buffers of up to 16 MiB; a registry whose last
// output plus an eighth is larger keeps a buffer of that size between
// scrapes, uncompressed even when responses are gzip-compressed, until
// active formats shrink back into the pool. A HEAD request gets the
// headers a GET would get, but without Content-Length, since it doesn't
// scrape: OnCollect functions and collectors don't run for it. A request
// whose context is canceled before or during its scrape aborts
// cooperatively and gets 503 Service Unavailable without compressing or
// writing a partial payload.
func (r *Registry) Handler(opts ...HandlerOption) http.Handler {
	r.mustInit()
	h := &handler{
		r: r,
		opts: handlerOptions{
			allowed:     defaultAllowedFormats,
			fallback:    FormatText,
			maxInFlight: defaultMaxRequestsInFlight,
		},
	}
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
			h.r.scrapesRejected.Add(1)
			w.Header().Set("Retry-After", "1")
			http.Error(w, "notch: too many scrapes in flight", http.StatusServiceUnavailable)
			return
		}
		defer h.inFlight.Add(-1)
	}
	f, ver, esc := negotiateFormat(req.Header.Values("Accept"), h.opts.allowed, h.opts.fallback)
	var ct string
	if h.r.utf8 {
		ct = utf8ContentTypes[f][ver][esc]
	} else {
		esc = escapeUnderscores
		if f == FormatOpenMetrics2 && ver == 1 {
			ct = openMetrics2RCContentType
		} else {
			ct = f.contentType()
		}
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
	stop := func() bool { return ctx.Err() != nil }
	// The buffer is taken once the scrape starts, so the requests waiting
	// for theirs don't hold one.
	lb := lazyBuffer{r: h.r, fm: f}
	var b []byte
	var scraped bool
	if f == FormatProtobuf {
		b, scraped = h.r.appendProtoContext(ctx, stop, nil, &lb, esc)
	} else {
		b, scraped = h.r.appendExposition(ctx, stop, nil, &lb, f, esc, h.opts.created && f == FormatOpenMetrics)
	}
	p := lb.p
	if !scraped || ctx.Err() != nil {
		// The client went away before or during the scrape. Release any
		// taken buffer and return 503 rather than writing or compressing
		// a body for a canceled request.
		h.r.putScrapeBuffer(f, p, b)
		hdr.Del("Content-Encoding")
		http.Error(w, "notch: request canceled before its scrape completed", http.StatusServiceUnavailable)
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

// acceptsGzip reports whether Accept-Encoding header values allow gzip
// (including its RFC 9110 alias x-gzip), by name or through "*", with a
// non-zero quality. Explicit gzip/x-gzip entries override "*", taking the
// highest valid quality among them; an invalid quality counts as zero.
func acceptsGzip(values []string) bool {
	hasExplicit := false
	explicitQ := 0
	hasStar := false
	starQ := 0
	for _, v := range values {
		for v != "" {
			var elem string
			elem, v = cutAt(v, ',')
			coding, params := cutAt(elem, ';')
			switch coding = trimOWS(coding); {
			case equalFold(coding, "gzip") || equalFold(coding, "x-gzip"):
				hasExplicit = true
				explicitQ = max(explicitQ, codingQuality(params))
			case coding == "*":
				hasStar = true
				starQ = max(starQ, codingQuality(params))
			}
		}
	}
	if hasExplicit {
		return explicitQ > 0
	}
	return hasStar && starQ > 0
}

// codingQuality returns the quality of an Accept-Encoding entry with the
// parameters params, in thousandths as parseQuality returns it: 1000 if
// it has none, and 0 if it's invalid.
func codingQuality(params string) int {
	for params != "" {
		var p string
		p, params = cutAt(params, ';')
		n, v, ok := strings.Cut(trimOWS(p), "=")
		if !ok {
			if trimOWS(p) == "" {
				continue
			}
			return 0
		}
		if n == "q" || n == "Q" {
			q, _ := parseQuality(v)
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

func (f Format) contentType() string {
	switch f {
	case FormatOpenMetrics:
		return openMetricsContentType
	case FormatProtobuf:
		return protoContentType
	case FormatOpenMetrics2:
		return openMetrics2ContentType
	}
	return TextContentType
}

func (f Format) defaultEscaping() escaping {
	if f == FormatOpenMetrics2 {
		return escapeNone
	}
	return escapeUnderscores
}

type formatVariant struct {
	fm  Format
	ver uint8
}

// variants lists every concrete (format, version) representation the
// handler can serve, in tie-breaking order.
var variants = [...]formatVariant{
	{FormatText, 0},         // text/plain; version=0.0.4
	{FormatText, 1},         // text/plain; version=1.0.0
	{FormatOpenMetrics, 0},  // application/openmetrics-text; version=1.0.0
	{FormatProtobuf, 0},     // application/vnd.google.protobuf
	{FormatOpenMetrics2, 0}, // application/openmetrics-text; version=2.0.0
	{FormatOpenMetrics2, 1}, // application/openmetrics-text; version=2.0.0-rc
}

// match returns how specifically the media range m names v: 4 for its
// media type with its version or required parameters, 3 for its media
// type without them, 2 for its type with "*", 1 for "*/*", and 0 if m
// doesn't match v.
func (v formatVariant) match(m *mediaRange) int {
	switch v.fm {
	case FormatText:
		switch {
		case m.is("text", "plain"):
			ver := m.param("version")
			if v.ver == 0 {
				if ver == "0.0.4" {
					return 4
				}
				if ver == "" {
					return 3
				}
			} else {
				if ver == "1.0.0" {
					return 4
				}
				if ver == "" {
					return 3
				}
			}
		case m.is("text", "*"):
			return 2
		case m.is("*", "*"):
			return 1
		}
	case FormatOpenMetrics:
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
	case FormatProtobuf:
		// Only scrapers that name it get a binary format.
		if m.is("application", "vnd.google.protobuf") && m.param("proto") == "io.prometheus.client.MetricFamily" && m.param("encoding") == "delimited" {
			return 4
		}
	case FormatOpenMetrics2:
		// Only scrapers that name its version get it: the specification
		// says to default to 1.0.0.
		if m.is("application", "openmetrics-text") {
			ver := m.param("version")
			if (v.ver == 0 && ver == "2.0.0") || (v.ver == 1 && ver == "2.0.0-rc") {
				return 4
			}
		}
	}
	return 0
}

// negotiateFormat picks the best (format, version, escaping) representation
// allowed by allowed for the Accept header values. Each concrete
// (format, version, escaping) candidate takes the quality of the most
// specific media range that matches it (highest quality on equal
// specificity), so e.g. "escaping=allow-utf-8;q=0" only excludes
// allow-utf-8 and "version=1.0.0;q=0" only excludes version 1.0.0.
// Without an acceptable format, it returns fallback with version 0 and
// fallback's default escaping.
func negotiateFormat(values []string, allowed uint8, fallback Format) (Format, uint8, escaping) {
	var q, spec [len(variants)][numEscapings]int
	for _, v := range values {
		for v != "" {
			var elem string
			elem, v = cutAt(v, ',')
			m, ok := parseMediaRange(elem)
			if !ok {
				continue
			}
			ep, hasEsc := m.paramPresent("escaping")
			knownEsc, isKnown := parseKnownEscaping(ep)
			for i, fv := range variants {
				if allowed&(1<<fv.fm) == 0 {
					continue
				}
				base := fv.match(&m)
				if base == 0 {
					continue
				}
				if !hasEsc {
					s := base * 2
					for e := range numEscapings {
						if s > spec[i][e] || (s == spec[i][e] && m.q > q[i][e]) {
							spec[i][e], q[i][e] = s, m.q
						}
					}
					continue
				}
				if isKnown {
					s := base*2 + 1
					if s > spec[i][knownEsc] || (s == spec[i][knownEsc] && m.q > q[i][knownEsc]) {
						spec[i][knownEsc], q[i][knownEsc] = s, m.q
					}
				} else {
					def := fv.fm.defaultEscaping()
					s := base * 2
					if s > spec[i][def] || (s == spec[i][def] && m.q > q[i][def]) {
						spec[i][def], q[i][def] = s, m.q
					}
				}
			}
		}
	}
	bestV, bestE := -1, escapeUnderscores
	bestQ, bestSpec := 0, 0
	for i, fv := range variants {
		if allowed&(1<<fv.fm) == 0 {
			continue
		}
		def := fv.fm.defaultEscaping()
		// Visit the format's default escaping first so ties pick it.
		for step := range numEscapings {
			e := (def + escaping(step)) % numEscapings
			cq, cs := q[i][e], spec[i][e]
			if cq == 0 {
				continue
			}
			if bestV < 0 || cq > bestQ || (cq == bestQ && cs > bestSpec) {
				bestV, bestE, bestQ, bestSpec = i, e, cq, cs
			}
		}
	}
	if bestV < 0 {
		return fallback, 0, fallback.defaultEscaping()
	}
	return variants[bestV].fm, variants[bestV].ver, bestE
}

func parseKnownEscaping(s string) (escaping, bool) {
	switch s {
	case "underscores":
		return escapeUnderscores, true
	case "dots":
		return escapeDots, true
	case "values":
		return escapeValues, true
	case "allow-utf-8":
		return escapeNone, true
	}
	return escapeUnderscores, false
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
	v, _ := m.paramPresent(name)
	return v
}

func (m *mediaRange) paramPresent(name string) (string, bool) {
	return mediaParamPresent(m.params, name)
}

// mediaParamPresent returns the value of the parameter name, compared
// without case, in params, and reports whether it was present.
func mediaParamPresent(params, name string) (string, bool) {
	for params != "" {
		var p string
		p, params = cutAt(params, ';')
		n, v, ok := strings.Cut(trimOWS(p), "=")
		if ok && equalFold(n, name) {
			return unquote(v), true
		}
	}
	return "", false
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
			if !validQuotedString(v) {
				return m, false
			}
		case !isToken(v):
			return m, false
		}
	}
	return m, true
}

// validQuotedString reports whether s is a valid RFC 9110 quoted-string:
// enclosed in double quotes, with only valid qdtext or backslash-escaped
// quoted-pair bytes inside.
func validQuotedString(s string) bool {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return false
	}
	for i := 1; i < len(s)-1; i++ {
		c := s[i]
		if c == '\\' {
			i++
			if i >= len(s)-1 {
				return false
			}
			ec := s[i]
			if ec != '\t' && (ec < 0x20 || ec == 0x7f) {
				return false
			}
			continue
		}
		if c == '"' || (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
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

// unquote returns s without the surrounding quotes of a quoted string,
// unescaping backslash-escaped characters if present, or s if it isn't
// quoted.
func unquote(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	inner := s[1 : len(s)-1]
	if strings.IndexByte(inner, '\\') < 0 {
		return inner
	}
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
		}
		b.WriteByte(inner[i])
	}
	return b.String()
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
