// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// A RegistryOption configures a Registry.
type RegistryOption func(*registryOptions)

type registryOptions struct {
	utf8 bool
}

// WithUTF8Names lets metric and label names hold any UTF-8 text, such as
// OpenTelemetry's http.server.request.duration, rather than only the
// classic [a-zA-Z_:][a-zA-Z0-9_:]* (no colons in label names). A name must
// still be valid UTF-8 without control characters, label names can't start
// with "__", and the other rules of classic names apply too.
//
// Registry.Handler writes the names that aren't classic quoted, as in
// {"http.server.request.duration_bucket",le="0.1"}, to scrapers that send
// escaping=allow-utf-8 in their Accept header, as Prometheus 3 does for
// OpenMetrics and the text format (not for the protobuf format). Other
// scrapers get them escaped with the scheme their escaping parameter
// names: underscores, the default, replaces each character a classic name
// can't have with an underscore; dots writes dots as _dot_ and underscores
// as __; and values writes the code points of such characters and prefixes
// the name with U__. Classic names are written as they are, and AppendText
// escapes the others with underscores. The otlp package sends the names as
// they are.
//
// Since scrapers see the escaped names, a name that escapes in any scheme
// to a name another family has or reserves is an ErrConflict, and label
// names of a family that escape in any scheme to the same name, such as
// a.b and a_dot_b, or to one that starts with "__", are an ErrInvalid.
// Dots escapes underscores, and first characters names can't start with,
// to __, so a label name that isn't classic must start with an ASCII
// letter or a dot.
func WithUTF8Names() RegistryOption {
	return func(o *registryOptions) { o.utf8 = true }
}

// escaping is how a scrape writes names that aren't classic: escaped with
// one of Prometheus' schemes, or quoted.
type escaping uint8

const (
	escapeUnderscores escaping = iota // the default
	escapeDots
	escapeValues
	escapeNone // allow-utf-8: quoted
	numEscapings
)

func (e escaping) String() string {
	switch e {
	case escapeDots:
		return "dots"
	case escapeValues:
		return "values"
	case escapeNone:
		return "allow-utf-8"
	}
	return "underscores"
}

// parseEscaping returns the scheme of an escaping parameter, and the
// default one if it's empty or unknown, as in the Prometheus Go client.
func parseEscaping(s string) escaping {
	switch s {
	case "dots":
		return escapeDots
	case "values":
		return escapeValues
	case "allow-utf-8":
		return escapeNone
	}
	return escapeUnderscores
}

// utf8ContentTypes are the media types a registry with UTF-8 names
// responds with, by format, version (for the text format 0.0.4 or 1.0.0,
// for OpenMetrics 2.0 2.0.0 or 2.0.0-rc) and escaping scheme.
var utf8ContentTypes = func() (t [numFormats][2][numEscapings]string) {
	for f := range numFormats {
		for v := range 2 {
			ct := f.contentType()
			if f == formatText && v == 1 {
				ct = strings.Replace(ct, "version=0.0.4", "version=1.0.0", 1)
			}
			if f == formatOpenMetrics2 && v == 1 {
				ct = openMetrics2RCContentType
			}
			for e := range numEscapings {
				t[f][v][e] = ct + "; escaping=" + e.String()
			}
		}
	}
	return t
}()

// negotiateNames returns the escaping scheme and the media type of the
// response in format f of a registry with UTF-8 names, for the parameters
// of the Accept entry that picked f. The text format's version is 1.0.0
// if the entry asked for it, and OpenMetrics 2.0's the version it asked
// for. OpenMetrics 2.0 is UTF-8 native, so an entry for it without a known
// scheme gets quoted names, as in the Prometheus Go client.
func negotiateNames(f format, params string) (escaping, string) {
	p := mediaParam(params, "escaping")
	esc := parseEscaping(p)
	v := 0
	switch f {
	case formatText:
		if mediaParam(params, "version") == "1.0.0" {
			v = 1
		}
	case formatOpenMetrics2:
		if esc == escapeUnderscores && p != "underscores" {
			esc = escapeNone
		}
		if openMetrics2RC(params) {
			v = 1
		}
	}
	return esc, utf8ContentTypes[f][v][esc]
}

// validUTF8Name reports whether name is a valid metric or label name of a
// registry with UTF-8 names: valid UTF-8, not empty, and without control
// characters.
func validUTF8Name(name string) bool {
	if name == "" || !utf8.ValidString(name) {
		return false
	}
	for _, r := range name {
		if r < 0x20 || (r >= 0x7f && r < 0xa0) {
			return false
		}
	}
	return true
}

// classicRune reports whether r, at byte offset i of a name, is a
// character of a classic metric name, or of a label name if label is set.
func classicRune(r rune, i int, label bool) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9' && i > 0 || r == ':' && !label
}

// classicName reports whether name is a classic metric name, or label
// name if label is set (the "__" prefix aside).
func classicName(name string, label bool) bool {
	if label {
		return classicLabelName(name)
	}
	return validMetricName(name)
}

// escapeName returns name as scrapers that asked for the scheme esc see
// it: as it is if it's a classic metric name, or label name if label is
// set, or if esc is escapeNone, and escaped otherwise. The schemes are
// those of the Prometheus Go client (model.EscapeName), except that a
// colon isn't a character of label names, so escaped label names are
// always valid ones.
func escapeName(name string, esc escaping, label bool) string {
	if esc == escapeNone || classicName(name, label) {
		return name
	}
	b := make([]byte, 0, len(name)+8)
	if esc == escapeValues {
		b = append(b, "U__"...)
	}
	for i, r := range name {
		switch {
		case r == '_' && esc != escapeUnderscores:
			b = append(b, "__"...)
		case classicRune(r, i, label):
			b = append(b, byte(r))
		case esc == escapeUnderscores:
			b = append(b, '_')
		case esc == escapeDots && r == '.':
			b = append(b, "_dot_"...)
		case esc == escapeDots:
			b = append(b, "__"...)
		default:
			b = append(b, '_')
			b = strconv.AppendInt(b, int64(r), 16)
			b = append(b, '_')
		}
	}
	return string(b)
}

// checkUTF8LabelNames checks the label names of a registry with UTF-8
// names as checkLabelNames does classic ones, and that in no escaping
// scheme two of them escape to the same name, or one to a name that starts
// with "__".
func checkUTF8LabelNames(names []string, k kind) error {
	for i, name := range names {
		if !validUTF8Name(name) || strings.HasPrefix(name, "__") {
			return fmt.Errorf("%w: label name %q", ErrInvalid, name)
		}
		if k == kindHistogram && name == "le" {
			return fmt.Errorf("%w: label name %q is reserved for histogram buckets", ErrInvalid, name)
		}
		if slices.Contains(names[:i], name) {
			return fmt.Errorf("%w: duplicate label name %q", ErrInvalid, name)
		}
		for esc := range escapeNone {
			escaped := escapeName(name, esc, true)
			if strings.HasPrefix(escaped, "__") {
				return fmt.Errorf("%w: label name %q escapes to %q with %v, which starts with __", ErrInvalid, name, escaped, esc)
			}
			for _, other := range names[:i] {
				if escapeName(other, esc, true) == escaped {
					return fmt.Errorf("%w: label names %q and %q both escape to %q with %v", ErrInvalid, other, name, escaped, esc)
				}
			}
		}
	}
	return nil
}

// nameSet holds a family's names in one escaping scheme.
type nameSet struct {
	// name is the metric name. If quoted is set, it's written between
	// quotes and escaped as label values are; otherwise it's classic or
	// escaped.
	name string
	// labelNames are the escaped label names, if any of them isn't
	// classic and the scheme escapes them; series' label pairs are
	// rendered with them on scrape rather than taken from their labels.
	labelNames []string
	// headers holds the metadata lines of the family with these names:
	// # HELP and # TYPE in the text format up to omStart, then # TYPE,
	// # UNIT and # HELP in OpenMetrics 1.0 from omStart to omEnd, and in
	// 2.0, where a counter's family has its name rather than the name
	// without _total, from om2Start to om2End.
	headers                          []byte
	omStart, omEnd, om2Start, om2End uint32
	quoted                           bool
}

// header returns the metadata lines of the names n in the format fm, one
// of the text formats.
func (n *nameSet) header(fm format) []byte {
	switch fm {
	case formatOpenMetrics:
		return n.headers[n.omStart:n.omEnd]
	case formatOpenMetrics2:
		return n.headers[n.om2Start:n.om2End]
	}
	return n.headers[:n.omStart]
}

// utf8Names holds the names of a family of a registry with UTF-8 names,
// one of whose names isn't classic.
type utf8Names struct {
	// keys are the label names in the label pairs of series: quoted if
	// they aren't classic.
	keys []string
	sets [numEscapings]nameSet
}

// names returns the names of f in the escaping scheme esc.
func (f *family) names(esc escaping) *nameSet {
	if f.utf8 != nil {
		return &f.utf8.sets[esc]
	}
	return &f.plain
}

// keys returns the label names in the label pairs of the series of f.
func (f *family) keys() []string {
	if f.utf8 != nil {
		return f.utf8.keys
	}
	return f.labelNames
}

// setNames sets the names of f in each escaping scheme. A family of a
// registry without UTF-8 names, or whose names are all classic, writes
// them as they are in every scheme.
func (f *family) setNames() {
	classic := !f.reg.utf8 || validMetricName(f.name)
	for _, n := range f.labelNames {
		classic = classic && classicLabelName(n)
	}
	if classic {
		f.setNameSet(&f.plain, f.name, false, nil)
		return
	}
	u := &utf8Names{keys: make([]string, len(f.labelNames))}
	for i, n := range f.labelNames {
		if classicLabelName(n) {
			u.keys[i] = n
		} else {
			u.keys[i] = `"` + string(appendLabelValue(nil, n)) + `"`
		}
	}
	for esc := range numEscapings {
		if esc == escapeNone {
			name := f.name
			if strings.ContainsAny(name, "\"\\") {
				name = string(appendLabelValue(nil, name))
			}
			f.setNameSet(&u.sets[esc], name, !validMetricName(f.name), nil)
			continue
		}
		var labelNames []string
		if !slices.Equal(u.keys, f.labelNames) {
			labelNames = make([]string, len(f.labelNames))
			for i, l := range f.labelNames {
				labelNames[i] = escapeName(l, esc, true)
			}
		}
		f.setNameSet(&u.sets[esc], escapeName(f.name, esc, false), false, labelNames)
	}
	f.utf8 = u
}

// setNameSet sets n to the names of f with the metric name name, quoted
// if quoted is set, and the label names labelNames.
func (f *family) setNameSet(n *nameSet, name string, quoted bool, labelNames []string) {
	*n = nameSet{name: name, quoted: quoted, labelNames: labelNames}
	var h []byte
	if f.help != "" {
		h = append(h, "# HELP "...)
		h = n.appendName(h, name)
		h = append(h, ' ')
		h = appendHelp(h, f.validHelp)
		h = append(h, '\n')
	}
	h = append(h, "# TYPE "...)
	h = n.appendName(h, name)
	h = append(h, ' ')
	h = append(h, f.kind.typeName()...)
	h = append(h, '\n')
	n.omStart = uint32(len(h))
	family := omFamily(name, f.kind)
	h = f.appendOpenMetricsHeader(h, n, family)
	n.omEnd = uint32(len(h))
	// OpenMetrics 2.0 writes 1.0's lines but for counters.
	n.om2Start, n.om2End = n.omStart, n.omEnd
	if family != name {
		h = f.appendOpenMetricsHeader(h, n, name)
		n.om2Start, n.om2End = n.omEnd, uint32(len(h))
	}
	n.headers = slices.Clip(h)
}

// omFamily returns the OpenMetrics family name of the metric name of kind
// k: without _total for counters.
func omFamily(name string, k kind) string {
	if k.isCounter() {
		return strings.TrimSuffix(name, "_total")
	}
	return name
}

// appendName appends name, between quotes if n is quoted.
func (n *nameSet) appendName(b []byte, name string) []byte {
	if !n.quoted {
		return append(b, name...)
	}
	b = append(b, '"')
	b = append(b, name...)
	return append(b, '"')
}

// appendRenamedLabels appends the label pairs labels, rendered with the
// label names keys, with the label names names instead.
func appendRenamedLabels(b []byte, labels string, keys, names []string) []byte {
	for i, key := range keys {
		if i > 0 {
			b = append(b, ',')
			labels = labels[1:]
		}
		labels = labels[len(key)+len(`="`):]
		end := closingQuote(labels)
		b = append(b, names[i]...)
		b = append(b, `="`...)
		b = append(b, labels[:end+1]...)
		labels = labels[end+1:]
	}
	return b
}

// closingQuote returns the index of the quote that ends the escaped label
// value at the start of s: the first one after an even number of
// backslashes.
func closingQuote(s string) int {
	for i := 0; ; i++ {
		i += strings.IndexByte(s[i:], '"')
		j := i
		for j > 0 && s[j-1] == '\\' {
			j--
		}
		if (i-j)%2 == 0 {
			return i
		}
	}
}
