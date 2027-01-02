// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"strconv"
	"strings"
)

// appendOpenMetricsHeader appends the metadata lines of f, with the names
// n and the family name name, in the order OpenMetrics recommends: # TYPE,
// then # UNIT and # HELP if it has a unit and help. In OpenMetrics 1.0
// (om2 == false), name is already the OpenMetrics family name (with one
// _total stripped for counters), and a name escaped with dots or values
// that no longer ends with its unit gets no # UNIT. In OpenMetrics 2.0
// (om2 == true), # UNIT is preserved whenever the family has a unit.
func (f *family) appendOpenMetricsHeader(b []byte, n *nameSet, name string, om2 bool) []byte {
	b = append(b, "# TYPE "...)
	b = n.appendName(b, name)
	b = append(b, ' ')
	b = append(b, f.kind.typeName()...)
	b = append(b, '\n')
	if f.unit != "" && (om2 || strings.HasSuffix(name, "_"+f.unit)) {
		b = append(b, "# UNIT "...)
		b = n.appendName(b, name)
		b = append(b, ' ')
		b = append(b, f.unit...)
		b = append(b, '\n')
	}
	if help := strings.TrimRight(f.validHelp, "\r"); help != "" {
		b = append(b, "# HELP "...)
		b = n.appendName(b, name)
		b = append(b, ' ')
		// Unlike the text format, OpenMetrics escapes quotes in help, as
		// in label values.
		b = appendLabelValue(b, help)
		b = append(b, '\n')
	}
	return b
}

// appendOpenMetricsFloat appends v in the canonical form of OpenMetrics:
// Go's shortest %g, with .0 appended to an integer, as in the Prometheus
// Go client. le labels must have it, and floats have it so they aren't
// read as integers.
func appendOpenMetricsFloat(b []byte, v float64) []byte {
	n := len(b)
	b = appendFloat(b, v)
	if integral(b[n:]) {
		b = append(b, ".0"...)
	}
	return b
}

// integral reports whether num, a number appendFloat wrote, has neither a
// point nor an exponent, and isn't Inf or NaN.
func integral[T string | []byte](num T) bool {
	for i := range len(num) {
		switch num[i] {
		case '.', 'e', 'I', 'N':
			return false
		}
	}
	return true
}

// appendCreated appends the wall clock time of created, an offset from the
// registry's immutable startUnixNano, in seconds since the epoch, with up
// to nine decimals.
func (r *Registry) appendCreated(b []byte, created int64) []byte {
	t := r.startUnixNano + created
	if t < 0 {
		b = append(b, '-')
		t = -t
	}
	start := len(b)
	if t < 1e9 {
		// 1e9+t is a 1, the 0 before the point, then the nine digits of t.
		b = strconv.AppendInt(b, 1e9+t, 10)
		b[start] = '0'
	} else {
		b = strconv.AppendInt(b, t, 10)
	}
	// The point goes before the last nine digits, and the decimals lose
	// their trailing zeros but one.
	b = append(b, 0)
	point := len(b) - 10
	copy(b[point+1:], b[point:])
	b[point] = '.'
	n := len(b)
	for n > point+2 && b[n-1] == '0' {
		n--
	}
	return b[:n]
}
