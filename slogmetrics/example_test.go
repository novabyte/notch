// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package slogmetrics_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/slogmetrics"
)

// printSamples prints the samples of a scrape, without the # lines.
func printSamples(reg *notch.Registry) {
	out := reg.AppendText(nil)
	for line := range strings.Lines(string(out)) {
		if !strings.HasPrefix(line, "#") {
			fmt.Print(line)
		}
	}
}

func ExampleNewHandler() {
	reg := notch.NewRegistry()
	text := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		// Leave the time out, so the output doesn't change.
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey && len(groups) == 0 {
				return slog.Attr{}
			}
			return a
		},
	})
	logger := slog.New(notch.Must(slogmetrics.NewHandler(reg.Scope(), text)))

	logger.Debug("cache miss") // Below the text handler's level: neither written nor counted.
	logger.Info("listening", "port", 8080)
	db := logger.With("component", "db") // Counts into the same series.
	db.Warn("slow query", "ms", 1200)
	db.Error("query failed", "err", "timeout")
	logger.Log(context.Background(), slog.LevelError+4, "out of memory") // Counts as error.

	printSamples(reg)
	// Output:
	// level=INFO msg=listening port=8080
	// level=WARN msg="slow query" component=db ms=1200
	// level=ERROR msg="query failed" component=db err=timeout
	// level=ERROR+4 msg="out of memory"
	// log_messages_total{level="debug"} 0
	// log_messages_total{level="error"} 2
	// log_messages_total{level="info"} 1
	// log_messages_total{level="warn"} 1
}

func ExampleNewHandler_tagged() {
	reg := notch.NewRegistry()
	// A Tagged scope per logger counts their records apart.
	newLogger := func(name string) *slog.Logger {
		scope := reg.Scope().Tagged(notch.Labels{"logger": name})
		return slog.New(notch.Must(slogmetrics.NewHandler(scope, slog.NewJSONHandler(io.Discard, nil))))
	}
	audit, app := newLogger("audit"), newLogger("app")

	audit.Info("login", "user", "ada")
	app.Warn("disk almost full")
	app.Error("disk full")

	printSamples(reg)
	// Output:
	// log_messages_total{logger="app",level="debug"} 0
	// log_messages_total{logger="app",level="error"} 1
	// log_messages_total{logger="app",level="info"} 0
	// log_messages_total{logger="app",level="warn"} 1
	// log_messages_total{logger="audit",level="debug"} 0
	// log_messages_total{logger="audit",level="error"} 0
	// log_messages_total{logger="audit",level="info"} 1
	// log_messages_total{logger="audit",level="warn"} 0
}
