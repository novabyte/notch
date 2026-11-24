// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/wire"
)

// encodeResponse returns an ExportMetricsServiceResponse with a partial
// success.
func encodeResponse(rejected uint64, msg string) []byte {
	b, ps := wire.OpenMessage(nil, 1)
	if rejected != 0 {
		b = wire.AppendVarint(b, 1, rejected)
	}
	if msg != "" {
		b = wire.AppendString(b, 2, msg)
	}
	return wire.CloseMessage(b, ps)
}

func FuzzParseResponse(f *testing.F) {
	f.Add([]byte{})
	f.Add(encodeResponse(0, ""))
	f.Add(encodeResponse(3, "bad points"))
	f.Add(encodeResponse(1<<63, strings.Repeat("x", 300)))
	f.Add(append(encodeResponse(1, "a"), encodeResponse(2, "")...))
	f.Add(append(wire.AppendString(nil, 9, "unknown"), encodeResponse(5, "b")...))
	f.Add([]byte{0x0a, 0x02, 0x08})
	f.Add([]byte{0x0a, 0x80})
	f.Fuzz(func(t *testing.T, b []byte) {
		rejected, msg, ok := parseResponse(b)
		if !ok {
			return
		}
		r2, m2, ok2 := parseResponse(encodeResponse(uint64(rejected), msg))
		if !ok2 || r2 != rejected || m2 != msg {
			t.Errorf("parsed %d %q, then %d %q %v from its encoding", rejected, msg, r2, m2, ok2)
		}
		_, _ = parseStatus(b)
	})
}

// FuzzEncodeStrings checks that label values and help are encoded as the
// valid UTF-8 strings.ToValidUTF8 makes of them, and that the encoding
// decodes, in protobuf and in JSON.
func FuzzEncodeStrings(f *testing.F) {
	f.Add("ok", "Help.")
	f.Add("", "")
	f.Add("a\xffb", "\xfe\xff")
	f.Add("ü ✓\n\"\\", "line\nbreak")
	f.Add("<a href=\"x\">&amp;</a>", "\u2028\u2029\x00\x1f\x7f")
	f.Add(strings.Repeat("x", 200), strings.Repeat("\xff", 130))
	f.Add("x\xffy\xffz", "\xe2\x82")
	f.Add("a\xff\xfeb", "x\xffy\xffz")
	f.Add("\xe2\x82", "a\xff\xfeb")
	f.Add("ok", "ü ✓")
	f.Fuzz(func(t *testing.T, value, help string) {
		r := notch.NewRegistry()
		notch.Must(r.Scope().GaugeVec("g", help, []string{"v"})).With(value).Set(1)
		e := newEncoder(nil, modulePath, "", time.Unix(0, 1))
		b, _ := e.encode(context.Background(), nil, r, time.Unix(0, 2), false)
		js, _ := e.encodeJSON(context.Background(), nil, r, time.Unix(0, 2), false)
		for _, got := range []request{decodeRequest(t, b), decodeJSONRequest(t, js)} {
			m := got.metrics[0]
			if want := strings.ToValidUTF8(help, "\uFFFD"); m.description != want {
				t.Errorf("help %q encoded as %q, want %q", help, m.description, want)
			}
			var attrs []string
			if value != "" {
				attrs = []string{"v=" + strings.ToValidUTF8(value, "\uFFFD")}
			}
			if p := m.points[0]; strings.Join(p.attrs, ",") != strings.Join(attrs, ",") {
				t.Errorf("value %q encoded as %q, want %q", value, p.attrs, attrs)
			}
		}
	})
}

// FuzzJSONString compares appendJSONString with encoding/json, without
// its HTML escaping, of the valid UTF-8 strings.ToValidUTF8 makes of s,
// byte for byte, and checks that encoding/json decodes it to that.
func FuzzJSONString(f *testing.F) {
	for _, s := range []string{
		"", "plain", "ü ✓ 花火", "quote \" and \\ backslash", "\x00\x01\b\f\n\r\t\x1f\x7f",
		"\xff", "a\xff\xfeb", "\xe2\x82", "x\xffy\xffz", "\xed\xa0\x80", "\xf4\x90\x80\x80", "\xc0\xaf",
		"\u2028\u2029", "a\u2028\xff\u2029b", "<script>&amp;</script>", "\uFFFD\xff", strings.Repeat("\xff", 130),
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got := appendJSONString([]byte("x"), s)[1:]
		valid := strings.ToValidUTF8(s, "\uFFFD")
		var want bytes.Buffer
		enc := json.NewEncoder(&want)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(valid); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, bytes.TrimSuffix(want.Bytes(), []byte("\n"))) {
			t.Errorf("appendJSONString(%q) = %s, want %s", s, got, want.Bytes())
		}
		var back string
		if err := json.Unmarshal(got, &back); err != nil || back != valid || !utf8.Valid(got) {
			t.Errorf("appendJSONString(%q) = %s, which decodes to %q, %v", s, got, back, err)
		}
	})
}

// FuzzParseJSONResponse checks that the partial success parseJSONResponse
// reads from a response is read again from its JSON encoding, with the
// rejected data points as a string and as a number, and that
// parseJSONStatus doesn't fail on any input.
func FuzzParseJSONResponse(f *testing.F) {
	for _, s := range []string{
		"", "{}", "null", "[]", `"x"`, "{", `{"partialSuccess":null}`, `{"partialSuccess":{}}`,
		`{"partialSuccess":{"rejectedDataPoints":"3","errorMessage":"bad points"}}`,
		`{"partialSuccess":{"rejectedDataPoints":4}}`, `{"partialSuccess":{"rejectedDataPoints":"-1"}}`,
		`{"partialSuccess":{"rejectedDataPoints":"9223372036854775808"}}`, `{"partialSuccess":{"rejectedDataPoints":1.5}}`,
		`{"partialSuccess":{"rejectedDataPoints":"1e2"}}`, `{"partialSuccess":{"errorMessage":"\ud800 \u2028 \u0000"}}`,
		`{"partialSuccess":{"errorMessage":"` + "\xff" + `"},"other":[1,{"a":null}]}`, `{"PARTIALSUCCESS":{"REJECTEDDATAPOINTS":"2"}}`,
		`{"partialSuccess":[]}`, `{"code":3,"message":"invalid","details":[]}`, `{"message":7}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = parseJSONStatus(b)
		rejected, msg, ok := parseJSONResponse(b)
		if !ok {
			return
		}
		if !utf8.ValidString(msg) {
			t.Errorf("parseJSONResponse(%q) = %q, not valid UTF-8", b, msg)
		}
		m, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range []string{fmt.Sprintf("%q", fmt.Sprint(rejected)), fmt.Sprint(rejected)} {
			again := fmt.Sprintf(`{"partialSuccess":{"rejectedDataPoints":%s,"errorMessage":%s}}`, n, m)
			r2, m2, ok2 := parseJSONResponse([]byte(again))
			if !ok2 || r2 != rejected || m2 != msg {
				t.Errorf("parsed %d %q, then %d %q %v from %s", rejected, msg, r2, m2, ok2, again)
			}
		}
	})
}

// escapeList percent-encodes s for parseList: every byte but letters,
// digits and a few marks.
func escapeList(s string) string {
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9') || strings.IndexByte("-._~", c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// resolveEnv resolves an environment with only the variable name, set to
// v, and checks that it doesn't fail, and that it warns with want, or
// doesn't warn if want is empty.
func resolveEnv(t *testing.T, name, v, want string) settings {
	t.Helper()
	var warnings []string
	s, err := resolve(Config{}, warnEnv(map[string]string{name: v}, &warnings))
	if err != nil {
		t.Fatalf("%s=%q: %v", name, v, err)
	}
	if got := strings.Join(warnings, "\n"); got != want {
		t.Errorf("%s=%q: warnings %q, want %q", name, v, warnings, want)
	}
	return s
}

// ignoring returns the warning of resolve for the variable name, set to v,
// if parsing it, trimmed, failed with err, or "" if it didn't or v is
// blank, which counts as unset. show quotes the value.
func ignoring(name, v string, err error, show func(string) string) string {
	if err == nil || strings.TrimSpace(v) == "" {
		return ""
	}
	return fmt.Sprintf("notch: ignoring %s=%s, %v", name, show(v), err)
}

// FuzzParseList checks the output of parseList for known inputs, that it
// returns a pair or an error for each entry that isn't blank, that the
// pairs are encoded again into a list it parses into the same pairs, and
// that header names are tokens and header values have no control
// characters but tabs. resolve sets the headers from the valid entries,
// with a warning for each invalid one that doesn't show its value, and the
// resource attributes from all of them, or ignores the variable with a
// warning if one is invalid.
func FuzzParseList(f *testing.F) {
	type input struct {
		s      string
		header bool
	}
	type output struct {
		pairs [][2]string
		bad   []listError
	}
	known := make(map[input]output)
	for _, c := range []struct {
		in  input
		out output
	}{
		{input{"", false}, output{}},
		{input{" , ,", true}, output{}},
		{input{"a=1,a=2", false}, output{[][2]string{{"a", "1"}, {"a", "2"}}, nil}},
		{input{"a==b", false}, output{[][2]string{{"a", "=b"}}, nil}},
		{input{"a=x+y", false}, output{[][2]string{{"a", "x+y"}}, nil}},
		{input{"k%3D=%E2%9C%93%20", false}, output{[][2]string{{"k=", "✓ "}}, nil}},
		{input{"k%3D=1", true}, output{[][2]string{{"k%3D", "1"}}, nil}},
		{input{"a=1;prop=x", true}, output{[][2]string{{"a", "1;prop=x"}}, nil}},
		{input{"a=%09b", true}, output{[][2]string{{"a", "\tb"}}, nil}},
		{input{"a=%FF", false}, output{[][2]string{{"a", "\xff"}}, nil}},
		{input{"a=%", false}, output{nil, []listError{{1, "has an invalid percent-encoded value"}}}},
		{input{"%=a", false}, output{nil, []listError{{1, "has an invalid percent-encoded key"}}}},
		{input{"a b=c", true}, output{nil, []listError{{1, "has an invalid header name"}}}},
		{input{"a=%00", true}, output{nil, []listError{{1, "has a control character in its value"}}}},
		{input{"a=%7F", true}, output{nil, []listError{{1, "has a control character in its value"}}}},
		{input{"a=1,b,,c=3,=4", true}, output{[][2]string{{"a", "1"}, {"c", "3"}}, []listError{{2, "has no ="}, {5, "has an empty key"}}}},
		{input{"service.name=a, deployment.environment = prod ,k%2C%3D=v%2C%3D%20x,empty=", false}, output{
			[][2]string{{"service.name", "a"}, {"deployment.environment", "prod"}, {"k,=", "v,= x"}, {"empty", ""}}, nil,
		}},
	} {
		known[c.in] = c.out
		f.Add(c.in.s, c.in.header)
	}
	f.Add("%E2%9C%93=%FF%00", false)
	f.Add("a=%0D%0A", true)
	f.Add("service.name=,a=1", false)
	f.Add("a=1,a=2,A=3", true)
	f.Add("a=1, =2", false)
	unknown := "unknown_service:" + filepath.Base(os.Args[0])
	f.Fuzz(func(t *testing.T, s string, header bool) {
		pairs, bad := parseList(s, header)
		if want, ok := known[input{s, header}]; ok && (!slices.Equal(pairs, want.pairs) || !slices.Equal(bad, want.bad)) {
			t.Errorf("parseList(%q, %v) = %q, %v, want %q, %v", s, header, pairs, bad, want.pairs, want.bad)
		}
		if header {
			name := "OTEL_EXPORTER_OTLP_HEADERS"
			want := make(http.Header)
			for _, p := range pairs {
				want.Set(p[0], p[1])
			}
			var warnings []string
			for _, e := range bad {
				warnings = append(warnings, fmt.Sprintf("notch: ignoring entry %d of %s, which %s", e.entry, name, e.reason))
			}
			if got := resolveEnv(t, name, s, strings.Join(warnings, "\n")).header; !reflect.DeepEqual(got, want) {
				t.Errorf("%s=%q: headers %q, want %q", name, s, got, want)
			}
		} else {
			name := "OTEL_RESOURCE_ATTRIBUTES"
			want := make(map[string]string)
			var err error
			if len(bad) > 0 {
				err = bad[0]
			} else {
				for _, p := range pairs {
					want[p[0]] = p[1]
				}
			}
			if want["service.name"] == "" {
				want["service.name"] = unknown
			}
			if got := resolveEnv(t, name, s, ignoring(name, s, err, strconv.Quote)).resource; !reflect.DeepEqual(got, want) {
				t.Errorf("%s=%q: resource %q, want %q", name, s, got, want)
			}
		}
		n := 0
		for entry := range strings.SplitSeq(s, ",") {
			if strings.TrimSpace(entry) != "" {
				n++
			}
		}
		if len(pairs)+len(bad) != n {
			t.Errorf("parseList(%q) = %d pairs and %d errors for %d entries", s, len(pairs), len(bad), n)
		}
		entries := make([]string, len(pairs))
		for i, p := range pairs {
			if p[0] == "" {
				t.Fatalf("parseList(%q) has an empty key", s)
			}
			if header && (!validHeaderName(p[0]) || !validHeaderValue(p[1])) {
				t.Fatalf("parseList(%q) has an invalid header %q", s, p)
			}
			k := p[0]
			if !header {
				k = escapeList(k)
			}
			entries[i] = k + "=" + escapeList(p[1])
		}
		again, bad := parseList(strings.Join(entries, ","), header)
		if len(bad) > 0 || !reflect.DeepEqual(again, pairs) {
			t.Errorf("parseList(%q) = %q, then %q, %v from its encoding", s, pairs, again, bad)
		}
	})
}

// FuzzParseEndpoint checks the endpoints parseEndpoint returns for known
// inputs, or that it fails for those marked "", and that the endpoints it
// returns are http or https URLs that it returns as they are, and that a
// base URL's path gets v1/metrics appended. resolve uses them, trimmed, or
// ignores the variable with a warning that shows it without its password
// and query values.
func FuzzParseEndpoint(f *testing.F) {
	type input struct {
		s    string
		base bool
	}
	known := make(map[input]string)
	for _, c := range []struct {
		in   input
		want string
	}{
		{input{"http://collector:4318/mycollector", true}, "http://collector:4318/mycollector/v1/metrics"},
		{input{"http://collector:4318/mycollector/", true}, "http://collector:4318/mycollector/v1/metrics"},
		{input{"http://collector:4318//", true}, "http://collector:4318//v1/metrics"},
		{input{"https://collector/a%2Fb?x=1", true}, "https://collector/a%2Fb/v1/metrics?x=1"},
		{input{"http://[::1]:4318", true}, "http://[::1]:4318/v1/metrics"},
		{input{"HTTP://Collector:4318", true}, "http://Collector:4318/v1/metrics"},
		{input{"http://collector:4318", false}, "http://collector:4318/"},
		{input{"https://user:pass@collector/otlp/v1/metrics", false}, "https://user:pass@collector/otlp/v1/metrics"},
		{input{"http://collector/a%2Fb", false}, "http://collector/a%2Fb"},
		{input{"", false}, ""},
		{input{"collector:4318", true}, ""},
		{input{"/v1/metrics", false}, ""},
		{input{"ftp://collector", false}, ""},
		{input{"http://", true}, ""},
		{input{"http://collector/%zz", false}, ""},
		{input{" http://collector", false}, ""},
	} {
		known[c.in] = c.want
		f.Add(c.in.s, c.in.base)
	}
	f.Add("https://user:pass@collector/a%2Fb?x=1#f", true)
	f.Add(" \t", true)
	f.Add(" http://collector:4318\n", false)
	f.Add("ftp://user:pass@collector", true)
	f.Add("http://user:pa/ss@collector:4318", false)
	f.Add("user:pass@collector:4318", true)
	f.Add("ftp://collector/v1/metrics?api_key=secret", false)
	f.Fuzz(func(t *testing.T, s string, base bool) {
		if want, ok := known[input{s, base}]; ok {
			if got, err := parseEndpoint(s, base); got != want || (err != nil) != (want == "") {
				t.Errorf("parseEndpoint(%q, %v) = %q, %v, want %q", s, base, got, err, want)
			}
		}
		name := "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"
		if base {
			name = "OTEL_EXPORTER_OTLP_ENDPOINT"
		}
		want, err := parseEndpoint(strings.TrimSpace(s), base)
		if err != nil {
			want = defaultEndpoint
		}
		if got := resolveEnv(t, name, s, ignoring(name, s, err, quoteURL)).endpoint; got != want {
			t.Errorf("%s=%q: endpoint %q, want %q", name, s, got, want)
		}
		ep, err := parseEndpoint(s, base)
		if err != nil {
			return
		}
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.EscapedPath() == "" {
			t.Fatalf("parseEndpoint(%q, %v) = %q, %v", s, base, ep, err)
		}
		if base && !strings.HasSuffix(u.EscapedPath(), "/v1/metrics") {
			t.Errorf("parseEndpoint(%q, true) = %q, without /v1/metrics", s, ep)
		}
		if again, err := parseEndpoint(ep, false); err != nil || again != ep {
			t.Errorf("parseEndpoint(%q, %v) = %q, then %q, %v", s, base, ep, again, err)
		}
	})
}

// FuzzRedactURL checks that redactURL, the warnings of resolve and the
// error of an invalid Config.Endpoint leave out a password or a query
// value, marked with s3cr3t, whatever surrounds it, also in values that
// don't parse as URLs, and that redactURL only trims values without @ and
// ?.
func FuzzRedactURL(f *testing.F) {
	for _, s := range [][3]string{
		{"http://user", "", "collector:4318"},
		{"ftp://user", "", "collector"},
		{"http://user", "/x", "collector"},
		{"http://user:12", "/x", "collector"},
		{"http://user", "#x", "collector"},
		{"http://user", "?x", "collector"},
		{"http://user", " x", "collector"},
		{"http://user", "@x", "collector"},
		{"http://user", "%40x%zz", "collector"},
		{"ftp://a:b@h/x", "", "collector"},
		{"ftp://user", "", "collector/a@b"},
		{"user", "", "collector:4318"},
		{"//user", "", "collector"},
		{"http:user", "", "collector"},
		{"http://us:er", "x", "collector"},
		{" ftp://user", "", "collector\n"},
		{"", "", ""},
	} {
		f.Add(s[0], s[1], s[2])
	}
	const marker = "s3cr3t"
	f.Fuzz(func(t *testing.T, before, password, after string) {
		// Values around the password could spell the marker, also once
		// percent-decoded or lowercased.
		if strings.Contains(strings.ToLower(before+after), marker) || strings.ContainsRune(before+after, '%') {
			return
		}
		values := []string{before + ":" + marker + password + "@" + after}
		// The marker is a value of the query unless a # before it starts a
		// fragment, or what follows it is another entry or a fragment.
		if !strings.Contains(before, "#") && !strings.ContainsAny(password+after, "&#") {
			values = append(values, before+"?k="+marker+password+after)
		}
		for _, v := range values {
			if got := redactURL(v); strings.Contains(got, marker) {
				t.Errorf("redactURL(%q) = %q", v, got)
			}
			var warnings []string
			if _, err := resolve(Config{}, warnEnv(map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": v}, &warnings)); err != nil {
				t.Fatal(err)
			}
			for _, w := range warnings {
				if strings.Contains(w, marker) {
					t.Errorf("OTEL_EXPORTER_OTLP_ENDPOINT=%q: warning %q", v, w)
				}
			}
			if _, err := resolve(Config{Endpoint: v}, noEnv); err != nil && strings.Contains(err.Error(), marker) {
				t.Errorf("Config.Endpoint %q: error %v", v, err)
			}
		}
		if w := before + password + after; !strings.ContainsAny(w, "@?") && redactURL(w) != strings.TrimSpace(w) {
			t.Errorf("redactURL(%q) = %q", w, redactURL(w))
		}
	})
}
