// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package httpmetrics

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func FuzzPatternRoute(f *testing.F) {
	f.Add("GET", "")
	f.Add("GET", "/")
	f.Add("GET", "GET /users/{id}")
	f.Add("GET", "example.com/a/{b}")
	f.Add("CONNECT", "CONNECT /a/")
	f.Add("POST", "POST\t/a/{rest...}")

	f.Fuzz(func(t *testing.T, m, pattern string) {
		got := patternRoute(m, pattern)
		if m == http.MethodConnect && got != "" {
			t.Fatalf("CONNECT patternRoute(%q) = %q, want empty", pattern, got)
		}
		if len(got) > len(pattern) {
			t.Fatalf("patternRoute grew string: %q -> %q", pattern, got)
		}
	})
}

func FuzzErrorType(f *testing.F) {
	f.Add(uint8(0), uint8(0), "boom")
	f.Add(uint8(1), uint8(1), "canceled")
	f.Add(uint8(2), uint8(2), "timeout")

	f.Fuzz(func(t *testing.T, ctxKind, errKind uint8, msg string) {
		ctx := context.Background()
		var cancel context.CancelFunc
		switch ctxKind % 3 {
		case 1:
			ctx, cancel = context.WithCancel(ctx)
			cancel()
		case 2:
			ctx, cancel = context.WithTimeout(ctx, -1)
			defer cancel()
		}
		var err error
		switch errKind % 5 {
		case 1:
			err = context.Canceled
		case 2:
			err = context.DeadlineExceeded
		case 3:
			err = os.ErrDeadlineExceeded
		case 4:
			err = timeoutError{}
		default:
			err = errors.New(msg)
		}
		got := errorType(ctx, err)
		switch got {
		case "canceled", "timeout", other:
		default:
			t.Fatalf("unexpected errorType %q", got)
		}
	})
}

func FuzzResponseWriter(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5}, 200, "hello")
	f.Add([]byte{1, 0, 2, 4}, 100, "")
	f.Add([]byte{3, 0, 1}, 503, "body")

	f.Fuzz(func(t *testing.T, ops []byte, status int, payload string) {
		if status < 100 || status > 599 {
			status = http.StatusOK
		}
		rw := &responseWriter{w: httptest.NewRecorder()}
		w := rw.view()
		for _, op := range ops {
			switch op % 6 {
			case 0:
				w.WriteHeader(status)
			case 1:
				_, _ = w.Write([]byte(payload))
			case 2:
				_, _ = io.WriteString(w, payload)
			case 3:
				_, _ = io.Copy(w, struct{ io.Reader }{strings.NewReader(payload)})
			case 4:
				_ = http.NewResponseController(w).Flush()
			case 5:
				_, _ = w.(io.ReaderFrom).ReadFrom(strings.NewReader(payload))
			}
		}
		if rw.code != 0 && (rw.code >= 100 && rw.code <= 199 && rw.code != http.StatusSwitchingProtocols) {
			t.Fatalf("recorded non-101 1xx status %d", rw.code)
		}
	})
}
