// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package slogmetrics_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/slogtest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/race"
	"github.com/novabyte/notch/notchtest"
	"github.com/novabyte/notch/slogmetrics"
)

// samples returns the samples of a scrape of reg, in the order they're
// written.
func samples(t *testing.T, reg *notch.Registry) []string {
	t.Helper()
	list, err := notchtest.Samples(reg)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, s := range list {
		lines = append(lines, s.String())
	}
	return lines
}

// counted returns the samples of log_messages_total with the given counts
// of debug, info, warn and error records.
func counted(debug, info, warn, errs int) []string {
	return []string{
		fmt.Sprintf(`log_messages_total{level="debug"} %d`, debug),
		fmt.Sprintf(`log_messages_total{level="error"} %d`, errs),
		fmt.Sprintf(`log_messages_total{level="info"} %d`, info),
		fmt.Sprintf(`log_messages_total{level="warn"} %d`, warn),
	}
}

func equalLines(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// newText returns a text handler that writes to w from level min, without
// the time.
func newText(w io.Writer, min slog.Level) slog.Handler {
	return slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: min,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey && len(groups) == 0 {
				return slog.Attr{}
			}
			return a
		},
	})
}

// probe is a handler that records the context it was last called with,
// the last record it handled and how many it handled, and returns err from
// Handle.
type probe struct {
	min     slog.Level
	err     error
	ctx     context.Context
	last    slog.Record
	handled int
}

func (p *probe) Enabled(ctx context.Context, l slog.Level) bool {
	p.ctx = ctx
	return l >= p.min
}

func (p *probe) Handle(ctx context.Context, r slog.Record) error {
	p.ctx = ctx
	p.last = r
	p.handled++
	return p.err
}

func (p *probe) WithAttrs([]slog.Attr) slog.Handler { return p }
func (p *probe) WithGroup(string) slog.Handler      { return p }

// nop is a handler that handles every record and does nothing.
type nop struct{}

func (nop) Enabled(context.Context, slog.Level) bool  { return true }
func (nop) Handle(context.Context, slog.Record) error { return nil }
func (nop) WithAttrs([]slog.Attr) slog.Handler        { return nop{} }
func (nop) WithGroup(string) slog.Handler             { return nop{} }

func TestLevels(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		level slog.Level
		want  string
	}{
		{math.MinInt, "debug"},
		{slog.LevelInfo - 1, "debug"},
		{slog.LevelInfo + 2, "info"},
		{slog.LevelWarn, "warn"},
		{slog.LevelError - 1, "warn"},
		{math.MaxInt, "error"},
	} {
		reg := notch.NewRegistry()
		h := notch.Must(slogmetrics.NewHandler(reg.Scope(), nop{}))
		slog.New(h).Log(t.Context(), tc.level, "m")
		v, err := notchtest.Value(reg, "log_messages_total", notch.Labels{"level": tc.want})
		if err != nil || v != 1 {
			t.Errorf("level %d: log_messages_total{level=%q} = %v, %v, want 1", int(tc.level), tc.want, v, err)
		}
	}
}

type ctxKey struct{}

func TestEnabled(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	p := &probe{min: slog.LevelWarn}
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), p))
	ctx := context.WithValue(t.Context(), ctxKey{}, "v")
	for _, tc := range []struct {
		level slog.Level
		want  bool
	}{{slog.LevelInfo, false}, {slog.LevelWarn - 1, false}, {slog.LevelWarn, true}, {slog.LevelError, true}} {
		p.ctx = nil
		if got := h.Enabled(ctx, tc.level); got != tc.want {
			t.Errorf("Enabled(%v) = %v, want %v", tc.level, got, tc.want)
		}
		if p.ctx != ctx {
			t.Errorf("Enabled(%v) didn't pass its context on", tc.level)
		}
	}

	l := slog.New(h)
	l.DebugContext(ctx, "a")
	l.InfoContext(ctx, "b")
	l.WarnContext(ctx, "c")
	l.ErrorContext(ctx, "d")
	equalLines(t, samples(t, reg), counted(0, 0, 1, 1))
	if p.handled != 2 {
		t.Errorf("next handled %d records, want 2", p.handled)
	}
	if p.ctx != ctx {
		t.Error("Handle didn't pass its context on")
	}
}

func TestHandleError(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	errWrite := errors.New("write failed")
	p := &probe{err: errWrite}
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), p))
	r := slog.NewRecord(time.Now(), slog.LevelError, "lost", 0)
	r.AddAttrs(slog.String("k", "v"))
	if err := h.Handle(t.Context(), r); err != errWrite {
		t.Errorf("Handle returned %v, want next's error %v", err, errWrite)
	}
	equalLines(t, samples(t, reg), counted(0, 0, 0, 1))
	// The record is passed on as it is.
	if got := p.last; !got.Time.Equal(r.Time) || got.Level != r.Level || got.Message != r.Message || got.NumAttrs() != 1 {
		t.Errorf("next got the record %+v, want %+v", got, r)
	}
}

func TestUncappedByRegistryDefault(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry(notch.WithDefaultMaxSeries(1))
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), nop{}))
	l := slog.New(h)
	l.Debug("a")
	l.Info("b")
	l.Warn("c")
	l.Error("d")
	equalLines(t, samples(t, reg), counted(1, 1, 1, 1))
}

func TestWithAttrsWithGroup(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	var buf bytes.Buffer
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), newText(&buf, slog.LevelInfo)))
	if h.WithGroup("") != h {
		t.Error(`WithGroup("") didn't return the receiver`)
	}
	if h.WithAttrs(nil) != h || h.WithAttrs([]slog.Attr{}) != h {
		t.Error("WithAttrs(empty) didn't return the receiver")
	}
	a := h.WithAttrs([]slog.Attr{slog.String("k", "v")})
	g := a.WithGroup("g")
	gg := g.WithAttrs([]slog.Attr{slog.Int("m", 2)}).WithGroup("h")

	slog.New(h).Info("1")
	slog.New(a).Warn("2")
	slog.New(g).Info("3", "n", 1)
	slog.New(gg).Error("4", "n", 1)
	slog.New(h).With("w", 3).WithGroup("x").Info("5", "n", 1)
	slog.New(gg).Debug("not enabled")
	equalLines(t, samples(t, reg), counted(0, 3, 1, 1))
	want := `level=INFO msg=1
level=WARN msg=2 k=v
level=INFO msg=3 k=v g.n=1
level=ERROR msg=4 k=v g.m=2 g.h.n=1
level=INFO msg=5 w=3 x.n=1
`
	if buf.String() != want {
		t.Errorf("next wrote:\n%s\nwant:\n%s", buf.String(), want)
	}
}

func TestRegistration(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	a := notch.Must(slogmetrics.NewHandler(reg.Scope(), nop{}))
	b := notch.Must(slogmetrics.NewHandler(reg.Scope(), &probe{}))
	slog.New(a).Info("a")
	slog.New(b).Info("b")
	equalLines(t, samples(t, reg), counted(0, 2, 0, 0))
	if _, err := slogmetrics.NewHandler(reg.Scope().Tagged(notch.Labels{"logger": "audit"}), nop{}); !errors.Is(err, notch.ErrConflict) {
		t.Errorf("a handler with other constant labels: %v, want ErrConflict", err)
	}
	for _, s := range []*notch.Scope{nil, new(notch.Scope)} {
		if _, err := slogmetrics.NewHandler(s, nop{}); !errors.Is(err, notch.ErrInvalid) {
			t.Errorf("scope %v: %v, want ErrInvalid", s, err)
		}
	}
	if _, err := slogmetrics.NewHandler(reg.Scope(), nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("nil handler: %v, want ErrInvalid", err)
	}
}

// TestSlogtest checks the handler against slog.Handler's contract, wrapping
// a JSON handler, and that it counts each record once.
func TestSlogtest(t *testing.T) {
	var reg *notch.Registry
	var buf bytes.Buffer
	slogtest.Run(t, func(*testing.T) slog.Handler {
		reg = notch.NewRegistry()
		buf.Reset()
		return notch.Must(slogmetrics.NewHandler(reg.Scope(), slog.NewJSONHandler(&buf, nil)))
	}, func(t *testing.T) map[string]any {
		equalLines(t, samples(t, reg), counted(0, 1, 0, 0))
		var m map[string]any
		if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		return m
	})
}

func TestHandleAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	reg := notch.NewRegistry()
	ctx := t.Context()
	info := slog.NewRecord(time.Now(), slog.LevelInfo, "msg", 0)
	info.AddAttrs(slog.Int("n", 1))
	warn := slog.NewRecord(time.Now(), slog.LevelWarn+1, "msg", 0)
	warn.AddAttrs(slog.Int("n", 1))
	for _, tc := range []struct {
		name  string
		scope *notch.Scope
	}{{"a registry", reg.Scope()}, {"NewDiscard", notch.NewDiscard()}} {
		h := notch.Must(slogmetrics.NewHandler(tc.scope, nop{}))
		if n := testing.AllocsPerRun(1000, func() { _ = h.Handle(ctx, info) }); n != 0 {
			t.Errorf("%s: Handle: %v allocations per record, want 0", tc.name, n)
		}
		d := h.WithAttrs([]slog.Attr{slog.String("k", "v")}).WithGroup("g")
		if n := testing.AllocsPerRun(1000, func() { _ = d.Handle(ctx, warn) }); n != 0 {
			t.Errorf("%s: Handle of a derived handler: %v allocations per record, want 0", tc.name, n)
		}
		if tc.name == "a registry" {
			equalLines(t, samples(t, reg), counted(0, 1001, 1001, 0))
		}
	}
}

func TestWithCounterOptions(t *testing.T) {
	t.Parallel()
	reg := notch.NewRegistry()
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), nop{}, slogmetrics.WithCounterOptions(notch.WithoutStripes()), nil))
	slog.New(h).Error("boom")
	equalLines(t, samples(t, reg), counted(0, 0, 0, 1))
}

func BenchmarkHandle(b *testing.B) {
	reg := notch.NewRegistry()
	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), nop{}))
	ctx := context.Background()
	r := slog.NewRecord(time.Now(), slog.LevelInfo, "msg", 0)
	b.Run("Handle", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = h.Handle(ctx, r)
		}
	})
	b.Run("HandleParallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				_ = h.Handle(ctx, r)
			}
		})
	})
}
