// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package slogmetrics counts the records a program logs with log/slog, by
// level, in a notch.Scope. Counting a record doesn't allocate, and the
// four counter series use notch.WithAutoStripes by default to avoid cache-line
// contention during log storms.
//
//	reg := notch.NewRegistry()
//	h := notch.Must(slogmetrics.NewHandler(reg.Scope(), slog.NewJSONHandler(os.Stderr, nil)))
//	slog.SetDefault(slog.New(h))
//
// WARNING: Do not wrap the initial slog.Default().Handler() and install the
// result with slog.SetDefault; doing so defeats the standard library's
// recursion guard between slog and log and deadlocks on log.Logger's mutex.
// Always wrap an explicit handler such as slog.NewJSONHandler or
// slog.NewTextHandler.
//
// The handler counts each record, then passes it to the handler it wraps.
// The counter has the name and label that Prometheus hooks for other Go
// loggers, such as logrus, give it:
//
//	log_messages_total{level}
//
// The level is debug, info, warn or error, slog's standard levels in lower
// case, and the four series exist from the start. Where logrus hooks write
// level="warning", the level here is "warn". A custom level counts as the
// nearest standard level at or below it: slog.LevelWarn+2 as warn, and
// levels below slog.LevelDebug as debug.
//
// A slog.Logger calls Handle only for the records the wrapped handler
// enables, so no others are counted (none at all with slog.DiscardHandler). A
// record is counted before it's passed on, so a program's errors are
// counted even while its logs can't be written. The handlers WithAttrs and
// WithGroup return count into the same series.
//
// Registration is idempotent, as in package notch: NewHandler with a scope
// of the same registry, prefix and constant labels counts into the same
// series. To count the records of several loggers apart, give each a
// Tagged scope with the same label names, such as a "logger" label.
package slogmetrics
