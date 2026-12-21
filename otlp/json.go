// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/novabyte/notch/internal/link"
)

// jsonContentType is the media type of OTLP's JSON encoding.
const jsonContentType = "application/json"

// jsonEncoder writes the JSON encoding of OTLP, the proto3 JSON mapping
// with OTLP's changes, from the same scrape and state as the protobuf
// encoding: it's the encoder as the link.Visitor of encodeJSON, so the
// protobuf encoding's methods check nothing for it.
type jsonEncoder encoder

// appendJSONHead returns the start of a request in JSON, up to its
// metrics, for the resource and the scope.
func appendJSONHead(resource map[string]string, scope, version string) []byte {
	b := []byte(`{"resourceMetrics":[{"resource":{`)
	if len(resource) > 0 {
		b = append(b, `"attributes":[`...)
		for i, k := range slices.Sorted(maps.Keys(resource)) {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"key":`...)
			b = appendJSONString(b, k)
			b = append(b, `,"value":{"stringValue":`...)
			b = appendJSONString(b, resource[k])
			b = append(b, "}}"...)
		}
		b = append(b, ']')
	}
	b = append(b, `},"scopeMetrics":[{"scope":{"name":`...)
	b = appendJSONString(b, scope)
	if version != "" {
		b = append(b, `,"version":`...)
		b = appendJSONString(b, version)
	}
	return append(b, `},"metrics":[`...)
}

// encodeJSON is encode in the JSON encoding, on one line. It writes the
// attributes of series itself, so only with delta temporality does it
// find their states (see encoder.keep).
func (e *encoder) encodeJSON(ctx context.Context, b []byte, reg any, now time.Time, stage bool) ([]byte, int) {
	e.begin(b, reg, now, stage, e.deltas != nil)
	defer e.end()
	e.jsonNow = strconv.AppendUint(e.jsonNow[:0], e.now, 10)
	if e.limit == 0 || len(e.jsonHead) <= e.limit {
		e.b = append(e.b, e.jsonHead...)
	}
	e.collect(ctx, reg, (*jsonEncoder)(e), stage)
	if e.tooLarge {
		return b, 0
	}
	(*jsonEncoder)(e).closeMetric()
	e.b = append(e.b, "]}]}]}"...)
	return e.b, e.points
}

// Family starts the Metric of f. See link.Visitor.
func (j *jsonEncoder) Family(f *link.Family) {
	j.closeMetric()
	if j.limit > 0 && (len(j.jsonHead) > j.limit || (*encoder)(j).full(len(f.Name)+len(f.Help))) {
		j.tooLarge = true
		return
	}
	(*encoder)(j).startFamily(f)
	j.metric = 1
	j.b = appendComma(j.b)
	j.b = append(j.b, `{"name":`...)
	j.b = j.appendString(j.b, f.Name)
	if j.tooLarge {
		return
	}
	if f.Help != "" {
		j.b = append(j.b, `,"description":`...)
		j.b = j.appendString(j.b, f.Help)
		if j.tooLarge {
			return
		}
	}
	if f.Unit != "" {
		j.b = append(j.b, `,"unit":"`...)
		if u := ucumUnit(f.Unit); u != "" {
			j.b = append(j.b, u...)
		} else {
			j.b = append(j.b, '{')
			if (*encoder)(j).full(len(f.Unit)) {
				return
			}
			j.b = append(j.b, f.Unit...)
			j.b = append(j.b, '}')
		}
		j.b = append(j.b, '"')
	}
	j.jsonNames = j.jsonNames[:0]
	j.jsonEnds = j.jsonEnds[:0]
	// With a limit, encode names only for nonempty labels. Even a
	// name that's never sent could dwarf the request.
	if j.limit == 0 {
		for _, name := range f.LabelNames {
			j.jsonNames = append(j.jsonNames, `{"key":`...)
			j.jsonNames = appendJSONString(j.jsonNames, name)
			j.jsonNames = append(j.jsonNames, `,"value":{"stringValue":"`...)
			j.jsonEnds = append(j.jsonEnds, len(j.jsonNames))
		}
	}
	switch f.Kind {
	case link.Counter, link.FloatCounter:
		j.b = append(j.b, `,"sum":{"aggregationTemporality":`...)
		j.b = strconv.AppendUint(j.b, (*encoder)(j).temporality(), 10)
		j.b = append(j.b, `,"isMonotonic":true,"dataPoints":[`...)
	case link.Gauge, link.IntGauge:
		j.b = append(j.b, `,"gauge":{"dataPoints":[`...)
	case link.Histogram:
		j.bounds = j.bounds[:0]
		if !f.Native && len(f.Bounds) > 0 {
			j.bounds = append(j.bounds, `,"explicitBounds":[`...)
			for i, v := range f.Bounds {
				if j.limit > 0 && (*encoder)(j).full(len(j.bounds)+4*len(f.Bounds)) {
					return
				}
				if i > 0 {
					j.bounds = append(j.bounds, ',')
				}
				j.bounds = appendJSONFloat(j.bounds, v)
			}
			j.bounds = append(j.bounds, ']')
		}
		if f.Native {
			j.b = append(j.b, `,"exponentialHistogram":{"aggregationTemporality":`...)
		} else {
			j.b = append(j.b, `,"histogram":{"aggregationTemporality":`...)
		}
		j.b = strconv.AppendUint(j.b, (*encoder)(j).temporality(), 10)
		j.b = append(j.b, `,"dataPoints":[`...)
	}
}

func (j *jsonEncoder) closeMetric() {
	if j.metric == 0 {
		return
	}
	j.b = append(j.b, "]}}"...)
	j.metric = 0
}

// appendComma appends the comma before an element of an array, unless
// it's the first.
func appendComma(b []byte) []byte {
	if b[len(b)-1] != '[' {
		b = append(b, ',')
	}
	return b
}

// Series appends the data point of s to the open Metric. See
// link.Visitor.
func (j *jsonEncoder) Series(s *link.Series) {
	e := (*encoder)(j)
	if j.limit > 0 && e.attributesTooLarge(s) {
		return
	}
	_, start, at := e.startPoint(s)
	f := &j.family
	j.b = appendComma(j.b)
	j.b = append(j.b, '{')
	j.appendAttributes(s.LabelValues)
	if j.tooLarge {
		return
	}
	if !e.gauge() {
		j.b = append(j.b, `"startTimeUnixNano":"`...)
		j.b = strconv.AppendUint(j.b, start, 10)
		j.b = append(j.b, `",`...)
	}
	j.b = append(j.b, `"timeUnixNano":"`...)
	if at == j.now {
		j.b = append(j.b, j.jsonNow...)
	} else {
		j.b = strconv.AppendUint(j.b, at, 10)
	}
	j.b = append(j.b, '"')
	switch {
	case f.Kind == link.Histogram && f.Native:
		j.appendExponential(s)
	case f.Kind == link.Histogram:
		j.b = append(j.b, `,"count":"`...)
		j.b = strconv.AppendUint(j.b, s.Count, 10)
		j.b = append(j.b, `","sum":`...)
		j.b = appendJSONFloat(j.b, s.Sum)
		j.b = append(j.b, `,"bucketCounts":[`...)
		for i, n := range s.Counts {
			if j.limit > 0 && e.full(len(j.bounds)) {
				return
			}
			if i > 0 {
				j.b = append(j.b, ',')
			}
			j.b = append(j.b, '"')
			j.b = strconv.AppendUint(j.b, n, 10)
			j.b = append(j.b, '"')
		}
		j.b = append(j.b, ']')
		j.b = append(j.b, j.bounds...)
	default:
		if i, d, isInt := e.number(s); isInt {
			j.b = append(j.b, `,"asInt":"`...)
			j.b = strconv.AppendInt(j.b, i, 10)
			j.b = append(j.b, '"')
		} else {
			j.b = append(j.b, `,"asDouble":`...)
			j.b = appendJSONFloat(j.b, d)
		}
	}
	if len(s.Exemplars) > 0 {
		j.appendExemplars(s, at)
	}
	j.b = append(j.b, '}')
}

// appendAttributes appends the attributes of a series of the open Metric
// with the label values, and a comma, or nothing if every value is empty.
func (j *jsonEncoder) appendAttributes(values []string) {
	b, names, ends := j.b, j.jsonNames, j.jsonEnds
	n := 0
	for i, v := range values {
		if v == "" {
			continue
		}
		if n == 0 {
			b = append(b, `"attributes":[`...)
		} else {
			b = append(b, ',')
		}
		n++
		if j.limit > 0 {
			b = append(b, `{"key":`...)
			b = j.appendString(b, j.family.LabelNames[i])
			if j.tooLarge {
				return
			}
			b = append(b, `,"value":{"stringValue":"`...)
		} else {
			start := 0
			if i > 0 {
				start = ends[i-1]
			}
			b = append(b, names[start:ends[i]]...)
		}
		b = j.appendEscaped(b, v)
		if j.tooLarge {
			return
		}
		b = append(b, `"}}`...)
	}
	if n > 0 {
		b = append(b, "],"...)
	}
	j.b = b
}

// appendExponential appends the fields of an exponential histogram's
// point after its time.
func (j *jsonEncoder) appendExponential(s *link.Series) {
	j.b = append(j.b, `,"count":"`...)
	j.b = strconv.AppendUint(j.b, s.Count, 10)
	j.b = append(j.b, `","sum":`...)
	j.b = appendJSONFloat(j.b, s.Sum)
	j.b = append(j.b, `,"scale":`...)
	j.b = strconv.AppendInt(j.b, int64(s.Schema), 10)
	j.b = append(j.b, `,"zeroCount":"`...)
	j.b = strconv.AppendUint(j.b, s.ZeroCount, 10)
	j.b = append(j.b, '"')
	j.b = appendJSONBuckets(j.b, `,"positive":`, s.Positive)
	j.b = appendJSONBuckets(j.b, `,"negative":`, s.Negative)
	j.b = append(j.b, `,"zeroThreshold":`...)
	j.b = appendJSONFloat(j.b, s.ZeroThreshold)
}

// appendJSONBuckets is appendExponentialBuckets in JSON, with the field
// name and its colon in field.
func appendJSONBuckets(b []byte, field string, bs []link.Bucket) []byte {
	bs = trimBuckets(bs)
	if len(bs) == 0 {
		return b
	}
	b = append(b, field...)
	b = append(b, `{"offset":`...)
	b = strconv.AppendInt(b, int64(bs[0].Key)-1, 10)
	b = append(b, `,"bucketCounts":[`...)
	next := bs[0].Key
	for _, bk := range bs {
		for ; next < bk.Key; next++ {
			b = append(b, `"0",`...)
		}
		b = append(b, '"')
		b = strconv.AppendUint(b, bk.Count, 10)
		b = append(b, `",`...)
		next = bk.Key + 1
	}
	b[len(b)-1] = ']'
	return append(b, '}')
}

// appendExemplars appends the exemplars of s, a series of the open Metric,
// as the protobuf encoding's appendExemplars does for a point at at.
func (j *jsonEncoder) appendExemplars(s *link.Series, at uint64) {
	n := 0
	for i := range s.Exemplars {
		if j.limit > 0 && (*encoder)(j).full(0) {
			return
		}
		x := &s.Exemplars[i]
		t, ok := (*encoder)(j).exemplar(x, at)
		if !ok {
			continue
		}
		if n == 0 {
			j.b = append(j.b, `,"exemplars":[`...)
		} else {
			j.b = append(j.b, ',')
		}
		n++
		j.b = append(j.b, `{"timeUnixNano":"`...)
		j.b = strconv.AppendUint(j.b, t, 10)
		j.b = append(j.b, '"')
		if v, double := (*encoder)(j).exemplarDouble(x); double {
			j.b = append(j.b, `,"asDouble":`...)
			j.b = appendJSONFloat(j.b, v)
		} else {
			j.b = append(j.b, `,"asInt":"`...)
			j.b = strconv.AppendUint(j.b, x.Uint, 10)
			j.b = append(j.b, '"')
		}
		if x.SpanID != ([8]byte{}) {
			j.b = append(j.b, `,"spanId":"`...)
			j.b = hex.AppendEncode(j.b, x.SpanID[:])
			j.b = append(j.b, '"')
		}
		j.b = append(j.b, `,"traceId":"`...)
		j.b = hex.AppendEncode(j.b, x.TraceID[:])
		j.b = append(j.b, `"}`...)
	}
	if n > 0 {
		j.b = append(j.b, ']')
	}
}

// appendJSONFloat appends v as a JSON number, as encoding/json writes
// it, or as the string NaN, Infinity or -Infinity, as the proto3 JSON
// mapping writes those.
func appendJSONFloat(b []byte, v float64) []byte {
	switch {
	case math.IsNaN(v):
		return append(b, `"NaN"`...)
	case math.IsInf(v, 1):
		return append(b, `"Infinity"`...)
	case math.IsInf(v, -1):
		return append(b, `"-Infinity"`...)
	}
	format := byte('f')
	if abs := math.Abs(v); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	b = strconv.AppendFloat(b, v, format, -1, 64)
	// 1e-07 is written 1e-7.
	if n := len(b); format == 'e' && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
		b[n-2] = b[n-1]
		b = b[:n-1]
	}
	return b
}

// jsonSafe holds the ASCII characters a JSON string holds as they are:
// all but control characters, the quote and the backslash.
var jsonSafe = func() (safe [utf8.RuneSelf]bool) {
	for c := ' '; c < utf8.RuneSelf; c++ {
		safe[c] = c != '"' && c != '\\'
	}
	return safe
}()

func (j *jsonEncoder) appendString(b []byte, s string) []byte {
	b = append(b, '"')
	b = j.appendEscaped(b, s)
	return append(b, '"')
}

// appendEscaped bounds the expansion of a string (up to six bytes per
// input byte). Registry strings are valid UTF-8, so splitting at rune
// boundaries preserves both the encoding and the lower bound len(s).
func (j *jsonEncoder) appendEscaped(b []byte, s string) []byte {
	if j.limit > 0 {
		for {
			if len(s) > j.limit-len(b) {
				j.tooLarge = true
				return b
			}
			if len(s) <= 256 {
				break
			}
			n := 256
			for !utf8.RuneStart(s[n]) {
				n--
			}
			b = appendJSONEscaped(b, s[:n])
			s = s[n:]
		}
	}
	return appendJSONEscaped(b, s)
}

// appendJSONString appends s as a JSON string (see appendJSONEscaped).
func appendJSONString(b []byte, s string) []byte {
	b = append(b, '"')
	b = appendJSONEscaped(b, s)
	return append(b, '"')
}

// appendJSONEscaped appends s escaped for a JSON string, as encoding/json
// escapes it without its HTML escaping, but with each run of invalid UTF-8
// replaced by U+FFFD, as strings.ToValidUTF8 and the protobuf encoding of
// help do, where encoding/json writes \ufffd for each byte.
func appendJSONEscaped(b []byte, s string) []byte {
	const hexDigits = "0123456789abcdef"
	start := 0
	invalid := false
	for i := 0; i < len(s); {
		for i < len(s) && s[i] < utf8.RuneSelf && jsonSafe[s[i]] {
			i++
			invalid = false
		}
		if i == len(s) {
			break
		}
		if c := s[i]; c < utf8.RuneSelf {
			invalid = false
			i++
			b = append(b, s[start:i-1]...)
			switch c {
			case '"', '\\':
				b = append(b, '\\', c)
			case '\b':
				b = append(b, '\\', 'b')
			case '\f':
				b = append(b, '\\', 'f')
			case '\n':
				b = append(b, '\\', 'n')
			case '\r':
				b = append(b, '\\', 'r')
			case '\t':
				b = append(b, '\\', 't')
			default:
				b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			}
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			b = append(b, s[start:i]...)
			if !invalid {
				b = append(b, "\uFFFD"...)
			}
			invalid = true
		case r == '\u2028' || r == '\u2029':
			// Line and paragraph separators, which JavaScript doesn't
			// allow in strings, escaped as encoding/json escapes them.
			b = append(b, s[start:i]...)
			b = append(b, '\\', 'u', '2', '0', '2', hexDigits[r&0xf])
			invalid = false
		default:
			invalid = false
			i += size
			continue
		}
		i += size
		start = i
	}
	return append(b, s[start:]...)
}

// parseJSONResponse is parseResponse for an ExportMetricsServiceResponse
// in JSON, whose rejected data points may be a number or a string.
func parseJSONResponse(b []byte) (rejected int64, msg string, ok bool) {
	var res struct {
		PartialSuccess *struct {
			RejectedDataPoints jsonInt64 `json:"rejectedDataPoints"`
			ErrorMessage       string    `json:"errorMessage"`
		} `json:"partialSuccess"`
	}
	if json.Unmarshal(b, &res) != nil {
		return 0, "", false
	}
	if ps := res.PartialSuccess; ps != nil {
		return int64(ps.RejectedDataPoints), ps.ErrorMessage, true
	}
	return 0, "", true
}

// parseJSONStatus is parseStatus for a google.rpc.Status in JSON.
func parseJSONStatus(b []byte) (msg string, ok bool) {
	var st struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(b, &st) != nil {
		return "", false
	}
	return st.Message, true
}

// jsonInt64 is an int64 of the proto3 JSON mapping: a number or a string
// holding one.
type jsonInt64 int64

func (v *jsonInt64) UnmarshalJSON(b []byte) error {
	s := string(b)
	if s == "null" {
		return nil
	}
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	*v = jsonInt64(n)
	return err
}
