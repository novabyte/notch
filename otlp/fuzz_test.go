// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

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

// FuzzEncodeStrings checks that label values and help are encoded as valid
// UTF-8 and decode cleanly in protobuf.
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
		r := notch.NewRegistry(notch.WithMaxLabelValueLength(0))
		notch.Must(r.Scope().GaugeVec("g", help, []string{"v"})).With(value).Set(1)
		e := newEncoder(nil, modulePath, "", time.Unix(0, 1))
		b, _ := e.encode(context.Background(), nil, r, time.Unix(0, 2))
		got := decodeRequest(t, b)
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
	})
}

// FuzzParseEndpoint checks that endpoints parseEndpoint accepts are valid
// http or https URLs that round-trip unchanged.
func FuzzParseEndpoint(f *testing.F) {
	for _, s := range []string{
		"http://collector:4318",
		"https://user:pass@collector/otlp/v1/metrics",
		"http://collector/a%2Fb",
		"",
		"collector:4318",
		"/v1/metrics",
		"ftp://collector",
		"http://",
		"http://collector/%zz",
		" http://collector",
		"http://00? #",
		"http://[::1]:4318/v1/metrics",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		ep, err := parseEndpoint(s)
		if err != nil {
			return
		}
		u, err := url.Parse(ep)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.EscapedPath() == "" {
			t.Fatalf("parseEndpoint(%q) = %q, %v", s, ep, err)
		}
		if again, err := parseEndpoint(ep); err != nil || again != ep {
			t.Errorf("parseEndpoint(%q) = %q, then %q, %v", s, ep, again, err)
		}
	})
}

// FuzzRedactURL checks that redactURL and invalid Config.Endpoint errors
// omit passwords and query values marked with s3cr3t, and only trim values
// without @ or ?.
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
		if strings.Contains(strings.ToLower(before+after), marker) || strings.ContainsRune(before+after, '%') {
			return
		}
		values := []string{before + ":" + marker + password + "@" + after}
		if !strings.Contains(before, "#") && !strings.ContainsAny(password+after, "&#") {
			values = append(values, before+"?k="+marker+password+after)
		}
		for _, v := range values {
			if got := redactURL(v); strings.Contains(got, marker) {
				t.Errorf("redactURL(%q) = %q", v, got)
			}
			if _, err := resolve(Config{Endpoint: v}); err != nil && strings.Contains(err.Error(), marker) {
				t.Errorf("Config.Endpoint %q: error %v", v, err)
			}
		}
		if w := before + password + after; !strings.ContainsAny(w, "@?") && redactURL(w) != strings.TrimSpace(w) {
			t.Errorf("redactURL(%q) = %q", w, redactURL(w))
		}
	})
}
