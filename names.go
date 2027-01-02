// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// validMetricName reports whether name matches [a-zA-Z_:][a-zA-Z0-9_:]*,
// the metric names of the Prometheus text format.
func validMetricName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_', c == ':':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// validLabelName reports whether name matches [a-zA-Z_][a-zA-Z0-9_]* and
// doesn't start with "__", which Prometheus reserves for internal use.
func validLabelName(name string) bool {
	return classicLabelName(name) && !strings.HasPrefix(name, "__")
}

// classicLabelName reports whether name matches [a-zA-Z_][a-zA-Z0-9_]*.
func classicLabelName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// checkUnit checks OpenMetrics' rules for the unit of the family name of
// kind k: the unit holds only the characters of a metric name, and the
// name ends with an underscore and the unit, before _total for counters.
// An empty unit is none.
func checkUnit(name, unit string, k kind) error {
	if unit == "" {
		return nil
	}
	for i := range len(unit) {
		switch c := unit[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == ':':
		default:
			return fmt.Errorf("%w: unit %q (%q)", ErrInvalid, unit, name)
		}
	}
	base, total := name, ""
	if k.isCounter() {
		base, total = strings.TrimSuffix(name, "_total"), "_total"
	}
	if !strings.HasSuffix(base, "_"+unit) {
		return fmt.Errorf("%w: metric name %q must end in _%s%s for the unit %q", ErrInvalid, name, unit, total, unit)
	}
	return nil
}

// checkLabelNames validates names and rejects duplicates and, for
// histograms, the reserved "le" label. With utf8 set, they're the names of
// a registry with UTF-8 names (see checkUTF8LabelNames).
func checkLabelNames(names []string, k kind, utf8 bool) error {
	if utf8 {
		return checkUTF8LabelNames(names, k)
	}
	for i, name := range names {
		if !validLabelName(name) {
			return fmt.Errorf("%w: label name %q", ErrInvalid, name)
		}
		if k == kindHistogram && name == "le" {
			return fmt.Errorf("%w: label name %q is reserved for histogram buckets", ErrInvalid, name)
		}
		if slices.Contains(names[:i], name) {
			return fmt.Errorf("%w: duplicate label name %q", ErrInvalid, name)
		}
	}
	return nil
}

// appendLabelValue appends v, which is valid UTF-8, escaped for a quoted
// label value: backslash, double quote and line feed are escaped.
func appendLabelValue(b []byte, v string) []byte {
	for i := range len(v) {
		switch c := v[i]; c {
		case '\\':
			b = append(b, `\\`...)
		case '"':
			b = append(b, `\"`...)
		case '\n':
			b = append(b, `\n`...)
		default:
			b = append(b, c)
		}
	}
	return b
}

// appendLabelPairs appends the label pairs of names and values, as written
// between braces and separated by commas. names are written as they are.
func appendLabelPairs(b []byte, names, values []string) []byte {
	for i, name := range names {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, name...)
		b = append(b, `="`...)
		b = appendLabelValue(b, values[i])
		b = append(b, '"')
	}
	return b
}

// appendHelp appends help, which must be valid UTF-8 (see
// family.validHelp), escaped for a HELP line in the text format: backslash
// and line feed are escaped. A trailing carriage return is omitted so CRLF
// line splitting cannot silently truncate it across formats.
func appendHelp(b []byte, help string) []byte {
	help = strings.TrimRight(help, "\r")
	for i := range len(help) {
		switch c := help[i]; c {
		case '\\':
			b = append(b, `\\`...)
		case '\n':
			b = append(b, `\n`...)
		default:
			b = append(b, c)
		}
	}
	return b
}

// appendFloat appends v in the text format's float syntax.
func appendFloat(b []byte, v float64) []byte {
	switch {
	case math.IsInf(v, 1):
		return append(b, "+Inf"...)
	case math.IsInf(v, -1):
		return append(b, "-Inf"...)
	case math.IsNaN(v):
		return append(b, "NaN"...)
	}
	return strconv.AppendFloat(b, v, 'g', -1, 64)
}
