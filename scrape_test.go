// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import "context"

// appendOpenMetricsEscaped is appendExposition in OpenMetrics 1.0, with
// _created samples if created is set and the names that aren't classic
// in the escaping scheme esc.
func (r *Registry) appendOpenMetricsEscaped(b []byte, created bool, esc escaping) []byte {
	b, _ = r.appendExposition(context.Background(), b, nil, formatOpenMetrics, esc, created)
	return b
}

// appendOpenMetrics is appendOpenMetricsEscaped with the names that aren't
// classic escaped with underscores.
func (r *Registry) appendOpenMetrics(b []byte, created bool) []byte {
	return r.appendOpenMetricsEscaped(b, created, escapeUnderscores)
}

// appendOpenMetrics2 is appendExposition in OpenMetrics 2.0, with the
// names that aren't classic in the escaping scheme esc.
func (r *Registry) appendOpenMetrics2(b []byte, esc escaping) []byte {
	b, _ = r.appendExposition(context.Background(), b, nil, formatOpenMetrics2, esc, false)
	return b
}

// appendProtoEscaped is appendProtoContext without a deadline.
func (r *Registry) appendProtoEscaped(b []byte, esc escaping) []byte {
	b, _ = r.appendProtoContext(context.Background(), b, nil, esc)
	return b
}

// appendProto is appendProtoEscaped with the names that aren't classic
// escaped with underscores.
func (r *Registry) appendProto(b []byte) []byte {
	return r.appendProtoEscaped(b, escapeUnderscores)
}

// negotiate is negotiateParams for a handler with the default options,
// without the parameters.
func negotiate(values []string) format {
	f, _ := negotiateParams(values, false, false)
	return f
}
