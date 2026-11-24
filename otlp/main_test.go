// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// TestMain clears the OpenTelemetry variables of the process, so the
// examples, whose exporters read them, and NewExporter in tests don't
// depend on the environment they run in.
func TestMain(m *testing.M) {
	for _, kv := range os.Environ() {
		// Windows' variables are case-insensitive.
		if k, _, _ := strings.Cut(kv, "="); len(k) > 5 && strings.EqualFold(k[:5], "OTEL_") {
			if err := os.Unsetenv(k); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
	}
	m.Run()
}
