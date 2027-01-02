// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/novabyte/notch"
)

const (
	defaultEndpoint = "http://localhost:4318/v1/metrics"
	defaultTimeout  = 10 * time.Second
	defaultInterval = time.Minute
)

type settings struct {
	endpoint string
	header   http.Header
	resource map[string]string
	gzip     bool
	timeout  time.Duration
	interval time.Duration
}

func resolve(cfg Config) (settings, error) {
	s := settings{
		endpoint: defaultEndpoint,
		timeout:  defaultTimeout,
		interval: defaultInterval,
	}
	var err error
	if cfg.Endpoint != "" {
		if s.endpoint, err = parseEndpoint(cfg.Endpoint); err != nil {
			return s, fmt.Errorf("%w: OTLP endpoint %s", notch.ErrInvalid, quoteURL(cfg.Endpoint))
		}
	}
	switch cfg.Compression {
	case CompressionGzip:
		s.gzip = true
	case CompressionNone:
	default:
		return s, fmt.Errorf("%w: OTLP compression %v", notch.ErrInvalid, cfg.Compression)
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.Header)) {
		if !validHeaderName(name) {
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
				return s, fmt.Errorf("%w: OTLP header %q has an invalid value", notch.ErrInvalid, name)
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(cfg.Resource)) {
		if k == "" || !utf8.ValidString(k) {
			return s, fmt.Errorf("%w: OTLP resource key %q", notch.ErrInvalid, k)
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

	s.header = make(http.Header, len(cfg.Header)+3)
	for k, vs := range cfg.Header {
		for _, v := range vs {
			s.header.Add(k, v)
		}
	}
	if cfg.Timeout > 0 {
		s.timeout = cfg.Timeout
	}
	if cfg.Interval > 0 {
		s.interval = cfg.Interval
	}
	s.resource = make(map[string]string, len(cfg.Resource)+1)
	maps.Copy(s.resource, cfg.Resource)
	if s.resource["service.name"] == "" {
		s.resource["service.name"] = unknownService(os.Args)
	}
	return s, nil
}

func unknownService(args []string) string {
	if len(args) == 0 || args[0] == "" {
		return "unknown_service"
	}
	return "unknown_service:" + filepath.Base(args[0])
}

var errURL = errors.New("want an http or https URL")

func parseEndpoint(s string) (string, error) {
	if s == "" || strings.ContainsRune(s, '#') || strings.ContainsFunc(s, unicode.IsSpace) {
		return "", errURL
	}
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Opaque != "" || u.Fragment != "" || u.Host == "" || u.Hostname() == "" {
		return "", errURL
	}
	if port := u.Port(); port != "" {
		p, perr := strconv.ParseUint(port, 10, 16)
		if perr != nil || p == 0 {
			return "", errURL
		}
	}
	p := u.EscapedPath()
	if p == "" {
		p = "/"
	}
	if u.Path, err = url.PathUnescape(p); err != nil {
		return "", errURL
	}
	u.RawPath = p
	return u.String(), nil
}

func quoteURL(v string) string {
	return strconv.Quote(redactURL(v))
}

// redactURL returns v, a URL that may be invalid, trimmed and without its
// userinfo and query values, which may hold credentials such as an API key.
func redactURL(v string) string {
	v = strings.TrimSpace(v)
	at := strings.LastIndexByte(v, '@')
	if at < 0 {
		return redactQuery(v)
	}
	if u, err := url.Parse(v); err == nil && u.User != nil {
		rest := v[strings.Index(v, "//")+2:]
		if end := strings.IndexAny(rest, "/?#"); end < 0 || strings.LastIndexByte(rest, '@') < end {
			u2 := *u
			u2.User = url.User("xxxxx")
			return redactQuery(u2.String())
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

func redactQuery(v string) string {
	q := strings.IndexByte(v, '?')
	if q < 0 || strings.IndexByte(v[:q], '#') >= 0 {
		return v
	}
	return v[:q+1] + redactValues(v[q+1:], false)
}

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
		if c := s[i]; (c < 0x20 && c != '\t') || c >= 0x7f {
			return false
		}
	}
	return true
}
