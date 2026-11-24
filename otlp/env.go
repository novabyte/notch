// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/novabyte/notch"
)

const (
	// defaultEndpoint is an OpenTelemetry Collector on the same host, the
	// default of the OpenTelemetry SDKs.
	defaultEndpoint = "http://localhost:4318/v1/metrics"
	// defaultTimeout is the default of OTEL_EXPORTER_OTLP_TIMEOUT.
	defaultTimeout = 10 * time.Second
	// defaultInterval is the default of OTEL_METRIC_EXPORT_INTERVAL.
	defaultInterval = time.Minute
	// maxMillis is the most milliseconds a time.Duration holds.
	maxMillis = math.MaxInt64 / int64(time.Millisecond)
)

// settings is a Config combined with the environment and the defaults.
type settings struct {
	endpoint string
	header   http.Header
	resource map[string]string
	gzip     bool
	// json is set for the protocol http/json.
	json bool
	// timeout is 0 for no timeout.
	timeout     time.Duration
	interval    time.Duration
	temporality Temporality
	// tls is the TLS configuration of the environment's certificates, or
	// nil if it sets none, Config.Client is set, or Config.Endpoint without
	// Config.EnvCredentials.
	tls *tls.Config
}

// environment is where NewExporter reads the environment variables, and
// warns of the invalid ones: Config.Getenv or os.Getenv, and slog.Warn, or
// a test's.
type environment struct {
	getenv func(string) string
	warn   func(msg string, args ...any)
}

// resolve combines cfg with the environment variables of env, as the
// OpenTelemetry specification says: a field of cfg comes first, then the
// variable for metrics, then the one for every signal, then the default.
// Variables are trimmed: one that's empty or holds only whitespace counts
// as unset, and so does an invalid one, after a warning. An invalid field
// of cfg is an error. The environment's endpoint and protocol go together,
// so with cfg.Endpoint set, neither is read, and with the protocol grpc,
// which isn't supported, the endpoint isn't used either. The headers and
// certificates of the environment are for its endpoint, so with
// cfg.Endpoint set, they're read only if cfg.EnvCredentials is.
func resolve(cfg Config, env environment) (settings, error) {
	s := settings{endpoint: defaultEndpoint, timeout: defaultTimeout, interval: defaultInterval, temporality: Cumulative}

	// The fields of cfg are checked first, so an error comes without
	// warnings.
	var err error
	if cfg.Protocol != "" {
		if s.json, err = parseProtocol(cfg.Protocol); err != nil {
			return s, fmt.Errorf("%w: OTLP protocol %q", notch.ErrInvalid, cfg.Protocol)
		}
	}
	if cfg.Endpoint != "" {
		if s.endpoint, err = parseEndpoint(cfg.Endpoint, false); err != nil {
			return s, fmt.Errorf("%w: OTLP endpoint %s", notch.ErrInvalid, quoteURL(cfg.Endpoint))
		}
	}
	if cfg.Compression != "" {
		if s.gzip, err = parseCompression(cfg.Compression); err != nil {
			return s, fmt.Errorf("%w: OTLP compression %q", notch.ErrInvalid, cfg.Compression)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.Header)) {
		if !validHeaderName(name) {
			// A secret may follow an invalid character, as in
			// "Authorization: Bearer x", so the name is cut there.
			i := 0
			for i < len(name) && validHeaderName(name[i:i+1]) {
				i++
			}
			if i < len(name) {
				name = name[:i] + "..."
			}
			return s, fmt.Errorf("%w: OTLP header name %q", notch.ErrInvalid, name)
		}
		for _, v := range cfg.Header[name] {
			if !validHeaderValue(v) {
				return s, fmt.Errorf("%w: OTLP header %q with a control character in its value", notch.ErrInvalid, name)
			}
		}
	}
	if cfg.Timeout < 0 {
		return s, fmt.Errorf("%w: OTLP timeout %v", notch.ErrInvalid, cfg.Timeout)
	}
	if cfg.Interval < 0 {
		return s, fmt.Errorf("%w: OTLP interval %v", notch.ErrInvalid, cfg.Interval)
	}
	if cfg.MaxRequestSize < 0 {
		return s, fmt.Errorf("%w: OTLP maximum request size %d", notch.ErrInvalid, cfg.MaxRequestSize)
	}
	if cfg.Temporality > LowMemory {
		return s, fmt.Errorf("%w: OTLP temporality %v", notch.ErrInvalid, cfg.Temporality)
	}

	if cfg.Endpoint == "" {
		// cfg.Protocol hides the invalid protocol variables, but grpc still
		// rules out the environment's endpoint.
		penv := env
		if cfg.Protocol != "" {
			penv.warn = func(string, ...any) {}
		}
		p, pname := namedFromEnv(penv, strconv.Quote, parseEnvProtocol, "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "OTEL_EXPORTER_OTLP_PROTOCOL")
		if p == protoGRPC {
			pv := strconv.Quote(env.getenv(pname))
			if name, ep := lookupEnv(env, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT"); name != "" {
				env.warn(fmt.Sprintf("notch: ignoring %s=%s and its endpoint %s=%s, %v", pname, pv, name, quoteURL(ep), errProtocol))
			} else if cfg.Protocol == "" {
				env.warn(fmt.Sprintf("notch: ignoring %s=%s, %v", pname, pv, errProtocol))
			}
		} else {
			if cfg.Protocol == "" {
				s.json = p == protoJSON
			}
			if ep, ok := fromEnv(env, quoteURL, parseMetricsEndpoint, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"); ok {
				s.endpoint = ep
			} else if ep, ok := fromEnv(env, quoteURL, parseBaseEndpoint, "OTEL_EXPORTER_OTLP_ENDPOINT"); ok {
				s.endpoint = ep
			}
		}
	}
	credentials := cfg.Endpoint == "" || cfg.EnvCredentials

	// A malformed entry of the headers is skipped and the others kept, as
	// OpenTelemetry Go does. Its warning gives its position, not its value,
	// which may be a secret.
	s.header = make(http.Header)
	var hname, hv string
	if credentials {
		hname, hv = lookupEnv(env, "OTEL_EXPORTER_OTLP_METRICS_HEADERS", "OTEL_EXPORTER_OTLP_HEADERS")
	} else {
		warnIgnored(env, "Config.Endpoint is set without Config.EnvCredentials", "OTEL_EXPORTER_OTLP_METRICS_HEADERS", "OTEL_EXPORTER_OTLP_HEADERS")
	}
	if hname != "" {
		pairs, bad := parseList(hv, true)
		for _, e := range bad {
			env.warn(fmt.Sprintf("notch: ignoring entry %d of %s, which %s", e.entry, hname, e.reason))
		}
		for _, p := range pairs {
			s.header.Set(p[0], p[1])
		}
	}
	for k, vs := range cfg.Header {
		s.header.Del(k)
		for _, v := range vs {
			s.header.Add(k, v)
		}
	}

	if cfg.Compression == "" {
		s.gzip, _ = fromEnv(env, strconv.Quote, parseCompression, "OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "OTEL_EXPORTER_OTLP_COMPRESSION")
	}

	if cfg.Timeout > 0 {
		s.timeout = cfg.Timeout
	} else {
		if d, ok := fromEnv(env, strconv.Quote, parseMillis, "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "OTEL_EXPORTER_OTLP_TIMEOUT"); ok {
			s.timeout = d
		}
		if d, ok := fromEnv(env, strconv.Quote, parseMillis, "OTEL_METRIC_EXPORT_TIMEOUT"); ok && d > 0 && (s.timeout == 0 || d < s.timeout) {
			s.timeout = d
		}
	}
	if cfg.Interval > 0 {
		s.interval = cfg.Interval
	} else if d, ok := fromEnv(env, strconv.Quote, parseInterval, "OTEL_METRIC_EXPORT_INTERVAL"); ok {
		s.interval = d
	}

	if cfg.Temporality != 0 {
		s.temporality = cfg.Temporality
	} else if t, ok := fromEnv(env, strconv.Quote, parseTemporality, "OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE"); ok {
		s.temporality = t
	}

	s.resource = make(map[string]string)
	pairs, _ := fromEnv(env, strconv.Quote, parseAttributes, "OTEL_RESOURCE_ATTRIBUTES")
	for _, p := range pairs {
		s.resource[p[0]] = p[1]
	}
	if _, v := lookupEnv(env, "OTEL_SERVICE_NAME"); v != "" {
		s.resource["service.name"] = v
	}
	maps.Copy(s.resource, cfg.Resource)
	if s.resource["service.name"] == "" {
		s.resource["service.name"] = unknownService(os.Args)
	}

	// The certificates configure the client NewExporter makes, so they're
	// read only without cfg.Client.
	switch {
	case cfg.Client != nil:
		warnIgnored(env, "Config.Client is set", certVars...)
	case !credentials:
		warnIgnored(env, "Config.Endpoint is set without Config.EnvCredentials", certVars...)
	default:
		s.tls = tlsFromEnv(env)
	}
	return s, nil
}

// certVars are the variables of the certificates, those for metrics first.
var certVars = []string{
	"OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", "OTEL_EXPORTER_OTLP_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
	"OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY", "OTEL_EXPORTER_OTLP_CLIENT_KEY",
}

// warnIgnored warns once that the variables names that are set are
// ignored because of why, without their values, which may be secrets.
func warnIgnored(env environment, why string, names ...string) {
	var set []string
	for _, name := range names {
		if strings.TrimSpace(env.getenv(name)) != "" {
			set = append(set, name)
		}
	}
	if len(set) == 0 {
		return
	}
	list := set[0]
	if n := len(set); n > 1 {
		list = strings.Join(set[:n-1], ", ") + " and " + set[n-1]
	}
	env.warn(fmt.Sprintf("notch: ignoring %s, since %s", list, why))
}

// unknownService returns the service name of a program that sets none, as
// the OpenTelemetry SDKs do: unknown_service and the name of its
// executable, from its arguments args, if it has one.
func unknownService(args []string) string {
	if len(args) == 0 || args[0] == "" {
		return "unknown_service"
	}
	return "unknown_service:" + filepath.Base(args[0])
}

// tlsFromEnv returns the TLS configuration of the environment's trusted
// certificates and client certificate, or nil if it sets neither. A
// variable for metrics comes before the one for every signal, and an
// invalid one, a file that can't be read or parsed, is ignored with a
// warning. The client certificate needs its key, and the key its
// certificate.
func tlsFromEnv(env environment) *tls.Config {
	var c tls.Config
	set := false
	if pool, ok := fromEnv(env, strconv.Quote, readCertPool, "OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", "OTEL_EXPORTER_OTLP_CERTIFICATE"); ok {
		c.RootCAs = pool
		set = true
	}
	certName, certFile := lookupEnv(env, "OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE")
	keyName, keyFile := lookupEnv(env, "OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY", "OTEL_EXPORTER_OTLP_CLIENT_KEY")
	switch {
	case certName != "" && keyName != "":
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			env.warn(fmt.Sprintf("notch: ignoring %s=%q and %s=%q, %v", certName, certFile, keyName, keyFile, err))
			break
		}
		c.Certificates = []tls.Certificate{cert}
		set = true
	case certName != "":
		env.warn(fmt.Sprintf("notch: ignoring %s=%q, which needs a client key", certName, certFile))
	case keyName != "":
		env.warn(fmt.Sprintf("notch: ignoring %s=%q, which needs a client certificate", keyName, keyFile))
	}
	if !set {
		return nil
	}
	return &c
}

// readCertPool returns a pool of the PEM certificates in the file at path.
func readCertPool(path string) (*x509.CertPool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, errors.New("want a file of PEM certificates")
	}
	return pool, nil
}

// lookupEnv returns the first of the variables names that's set, and its
// value without the whitespace around it, or "" and "" if none is. A
// variable that's empty or holds only whitespace counts as unset.
func lookupEnv(env environment, names ...string) (name, value string) {
	for _, name := range names {
		if v := strings.TrimSpace(env.getenv(name)); v != "" {
			return name, v
		}
	}
	return "", ""
}

// fromEnv returns what parse makes of the first of the variables names
// that's set and valid, trimmed, and reports whether there's one. As the
// OpenTelemetry specification says, a variable that's empty, or here holds
// only whitespace, counts as unset, and so does an invalid one, after a
// warning that names it, shows its value as show quotes it, and says what
// parse wants.
func fromEnv[T any](env environment, show func(string) string, parse func(string) (T, error), names ...string) (T, bool) {
	x, name := namedFromEnv(env, show, parse, names...)
	return x, name != ""
}

// namedFromEnv is fromEnv, but returns the name of the variable, or "" if
// there's none.
func namedFromEnv[T any](env environment, show func(string) string, parse func(string) (T, error), names ...string) (T, string) {
	for _, name := range names {
		v := env.getenv(name)
		t := strings.TrimSpace(v)
		if t == "" {
			continue
		}
		x, err := parse(t)
		if err == nil {
			return x, name
		}
		env.warn(fmt.Sprintf("notch: ignoring %s=%s, %v", name, show(v), err))
	}
	var zero T
	return zero, ""
}

var errURL = errors.New("want an http or https URL")

// parseEndpoint parses an http or https URL. A base URL, from
// OTEL_EXPORTER_OTLP_ENDPOINT, gets v1/metrics appended to its path;
// another URL is used as is, with / for an empty path.
func parseEndpoint(s string, base bool) (string, error) {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", errURL
	}
	p := u.EscapedPath()
	if base {
		if !strings.HasSuffix(p, "/") {
			p += "/"
		}
		p += "v1/metrics"
	} else if p == "" {
		p = "/"
	}
	if u.Path, err = url.PathUnescape(p); err != nil {
		return "", errURL
	}
	u.RawPath = p
	return u.String(), nil
}

// parseMetricsEndpoint parses OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, and
// parseBaseEndpoint OTEL_EXPORTER_OTLP_ENDPOINT.
func parseMetricsEndpoint(s string) (string, error) { return parseEndpoint(s, false) }
func parseBaseEndpoint(s string) (string, error)    { return parseEndpoint(s, true) }

// quoteURL quotes v, a URL that may be invalid, for a message, without
// the password and query values it may hold (see redactURL).
func quoteURL(v string) string {
	return strconv.Quote(redactURL(v))
}

// redactURL returns v, a URL that may be invalid, trimmed and without its
// password and the values of its query, which may hold credentials too,
// such as an API key. If v parses as a URL whose userinfo ends at the last
// @ of v, the password is replaced by xxxxx, as url.URL.Redacted does.
// Otherwise, a password may have held a character that ends the userinfo
// of a URL, such as / or #, so everything before the last @ is replaced by
// xxxxx, but for a scheme and its ://. A value without @ has no userinfo.
// Then each value of the query is replaced by xxxxx, and so is a key
// without a value. A ? before the last @ may start a query with a value
// that goes on past the @, so what follows the @ up to the next & is then
// redacted whole, and the rest as a query.
func redactURL(v string) string {
	v = strings.TrimSpace(v)
	at := strings.LastIndexByte(v, '@')
	if at < 0 {
		return redactQuery(v)
	}
	if u, err := url.Parse(v); err == nil && u.User != nil {
		// The authority follows the first //, since a scheme has no /, and
		// ends at the first /, ? or # after it.
		rest := v[strings.Index(v, "//")+2:]
		if end := strings.IndexAny(rest, "/?#"); end < 0 || strings.LastIndexByte(rest, '@') < end {
			return redactQuery(u.Redacted())
		}
	}
	scheme := ""
	if i := strings.Index(v, "://"); i > 0 && i < at && validScheme(v[:i]) {
		scheme = v[:i+3]
	}
	if strings.IndexByte(v[:at], '?') >= 0 {
		return scheme + "xxxxx@" + redactValues(v[at+1:], true)
	}
	return scheme + "xxxxx@" + redactQuery(v[at+1:])
}

// redactQuery returns v, a URL that may be invalid, with its query, from
// the first ? to the first # after it, redacted by redactValues.
func redactQuery(v string) string {
	q := strings.IndexByte(v, '?')
	if q < 0 || strings.IndexByte(v[:q], '#') >= 0 {
		return v
	}
	return v[:q+1] + redactValues(v[q+1:], false)
}

// redactValues returns q, a query and what follows it, with xxxxx for
// each value up to the first # and for each key without a value. If cont
// is set, its first entry is the end of a value, redacted whole.
func redactValues(q string, cont bool) string {
	end := strings.IndexByte(q, '#')
	if end < 0 {
		end = len(q)
	}
	var b strings.Builder
	for i, kv := range strings.Split(q[:end], "&") {
		if i > 0 {
			b.WriteByte('&')
		}
		k, _, ok := strings.Cut(kv, "=")
		switch {
		case i == 0 && cont, !ok && kv != "":
			b.WriteString("xxxxx")
		case ok:
			b.WriteString(k)
			b.WriteString("=xxxxx")
		}
	}
	b.WriteString(q[end:])
	return b.String()
}

// validScheme reports whether s is a URL scheme: a letter, then letters,
// digits, +, - and dots.
func validScheme(s string) bool {
	for i := range len(s) {
		c := s[i]
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || (i > 0 && (('0' <= c && c <= '9') || c == '+' || c == '-' || c == '.')) {
			continue
		}
		return false
	}
	return s != ""
}

// A listError is an invalid entry of a list, by its position from 1, and
// what's wrong with it, such as "has no =".
type listError struct {
	entry  int
	reason string
}

func (e listError) Error() string {
	return "entry " + strconv.Itoa(e.entry) + " " + e.reason
}

// parseList parses a list of key=value pairs separated by commas, the
// format of OTEL_RESOURCE_ATTRIBUTES and, if header,
// OTEL_EXPORTER_OTLP_HEADERS. Keys and values are percent-encoded, but
// header names aren't, since they're tokens. A header's value can't hold
// control characters other than tabs. Whitespace around keys and values is
// trimmed before decoding, and empty entries are skipped. It returns the
// pairs of the valid entries, and the invalid ones by position rather than
// content, which may be a secret.
func parseList(s string, header bool) (pairs [][2]string, bad []listError) {
	for i, entry := range strings.Split(s, ",") {
		if strings.TrimSpace(entry) == "" {
			continue
		}
		k, v, reason := parseEntry(entry, header)
		if reason != "" {
			bad = append(bad, listError{entry: i + 1, reason: reason})
			continue
		}
		pairs = append(pairs, [2]string{k, v})
	}
	return pairs, bad
}

// parseEntry parses an entry of a list (see parseList), or returns what's
// wrong with it.
func parseEntry(entry string, header bool) (key, value, reason string) {
	k, v, ok := strings.Cut(entry, "=")
	if !ok {
		return "", "", "has no ="
	}
	k, v = strings.TrimSpace(k), strings.TrimSpace(v)
	var err error
	if !header {
		if k, err = url.PathUnescape(k); err != nil {
			return "", "", "has an invalid percent-encoded key"
		}
	}
	switch {
	case k == "":
		return "", "", "has an empty key"
	case header && !validHeaderName(k):
		return "", "", "has an invalid header name"
	}
	if v, err = url.PathUnescape(v); err != nil {
		return "", "", "has an invalid percent-encoded value"
	}
	if header && !validHeaderValue(v) {
		return "", "", "has a control character in its value"
	}
	return k, v, ""
}

// parseAttributes parses OTEL_RESOURCE_ATTRIBUTES. As the OpenTelemetry
// specification says, an invalid entry makes the whole value invalid.
func parseAttributes(s string) ([][2]string, error) {
	pairs, bad := parseList(s, false)
	if len(bad) > 0 {
		return nil, bad[0]
	}
	return pairs, nil
}

func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0 {
			continue
		}
		return false
	}
	return true
}

func validHeaderValue(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

var errProtocol = errors.New("want http/protobuf or http/json")

// parseProtocol parses http/protobuf or http/json, in any case, and
// reports whether it's http/json.
func parseProtocol(s string) (json bool, err error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "http/protobuf":
		return false, nil
	case "http/json":
		return true, nil
	}
	return false, errProtocol
}

// A protocol is a value of the protocol variables.
type protocol uint8

const (
	protoProtobuf protocol = iota
	protoJSON
	// protoGRPC is valid in the environment, but not supported.
	protoGRPC
)

// parseEnvProtocol parses a protocol variable: http/protobuf, http/json or
// grpc, in any case.
func parseEnvProtocol(s string) (protocol, error) {
	if strings.ToLower(strings.TrimSpace(s)) == "grpc" {
		return protoGRPC, nil
	}
	json, err := parseProtocol(s)
	if json {
		return protoJSON, nil
	}
	return protoProtobuf, err
}

// parseCompression parses gzip or none, in any case.
func parseCompression(s string) (gzip bool, err error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "gzip":
		return true, nil
	case "none":
		return false, nil
	}
	return false, errors.New("want gzip or none")
}

// parseTemporality parses cumulative, delta or lowmemory, in any case.
func parseTemporality(s string) (Temporality, error) {
	s = strings.TrimSpace(s)
	for _, t := range [...]Temporality{Cumulative, Delta, LowMemory} {
		if strings.EqualFold(s, t.String()) {
			return t, nil
		}
	}
	return 0, errors.New("want cumulative, delta or lowmemory")
}

// parseMillis parses a whole, non-negative number of milliseconds, up to
// maxMillis.
func parseMillis(s string) (time.Duration, error) {
	n, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, errors.New("want a whole number of milliseconds")
	}
	if err != nil || n > uint64(maxMillis) {
		return 0, fmt.Errorf("want at most %d milliseconds", maxMillis)
	}
	return time.Duration(n) * time.Millisecond, nil
}

// parseInterval parses a number of milliseconds greater than 0.
func parseInterval(s string) (time.Duration, error) {
	d, err := parseMillis(s)
	if err == nil && d == 0 {
		err = errors.New("want more than 0 milliseconds")
	}
	return d, err
}
