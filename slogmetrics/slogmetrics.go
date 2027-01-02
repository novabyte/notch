// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package slogmetrics

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/novabyte/notch"
)

// levels holds the label values of slog's standard levels, in order.
var levels = [...]string{"debug", "info", "warn", "error"}

// An Option configures NewHandler.
type Option func(*config)

type config struct {
	counterOpts []notch.Option
}

// WithCounterOptions passes extra notch.Option values to log_messages_total
// (for example notch.WithoutStripes or notch.WithStripes). By default,
// log_messages_total uses notch.WithMaxSeries(0) and notch.WithAutoStripes().
func WithCounterOptions(opts ...notch.Option) Option {
	list := slices.Clone(opts)
	return func(c *config) {
		c.counterOpts = append(c.counterOpts, list...)
	}
}

// NewHandler registers log_messages_total in scope and returns a handler
// that counts each record it handles by level, then passes it to next and
// returns next's error. Its other methods call those of next, and the
// handlers WithAttrs and WithGroup return count into the same series.
// Errors wrap notch.ErrInvalid, for a nil scope or next, or
// notch.ErrConflict.
//
// WARNING: Do not pass the initial slog.Default().Handler() as next and then
// pass the wrapped handler to slog.SetDefault. Go's initial default handler
// delegates to package log's default logger, and wrapping it defeats
// slog.SetDefault's recursion guard, deadlocking on log.Logger's mutex.
// Always wrap an explicit handler such as slog.NewJSONHandler or
// slog.NewTextHandler instead.
func NewHandler(scope *notch.Scope, next slog.Handler, opts ...Option) (slog.Handler, error) {
	if next == nil {
		return nil, fmt.Errorf("%w: nil handler", notch.ErrInvalid)
	}
	var cfg config
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	copts := make([]notch.Option, 0, 2+len(cfg.counterOpts))
	copts = append(copts, notch.WithMaxSeries(0), notch.WithAutoStripes())
	copts = append(copts, cfg.counterOpts...)
	vec, err := scope.CounterVec("log_messages_total", "Number of log records, by level.", []string{"level"}, copts...)
	if err != nil {
		return nil, err
	}
	h := &handler{next: next}
	for i, l := range levels {
		h.counts[i] = vec.With(l)
	}
	return h, nil
}

type handler struct {
	counts [len(levels)]*notch.Counter
	next   slog.Handler
}

func (h *handler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	h.counts[level(r.Level)].Inc()
	return h.next.Handle(ctx, r)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	return &handler{counts: h.counts, next: h.next.WithAttrs(attrs)}
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &handler{counts: h.counts, next: h.next.WithGroup(name)}
}

// level returns the index in levels of the nearest standard level at or
// below l, or of debug for levels below it.
func level(l slog.Level) int {
	switch {
	case l >= slog.LevelError:
		return 3
	case l >= slog.LevelWarn:
		return 2
	case l >= slog.LevelInfo:
		return 1
	}
	return 0
}
