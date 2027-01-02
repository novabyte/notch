// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	om2MinSchema  = -4
	om2MaxSchema  = 8
	om2MaxSpanGap = 2
)

var (
	omClassicMetricRe = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
	omClassicLabelRe  = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

func omClassicRune(r rune, i int, label bool) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9' && i > 0 || r == ':' && !label
}

func omClassicName(name string, label bool) bool {
	if label {
		return omClassicLabelRe.MatchString(name)
	}
	return omClassicMetricRe.MatchString(name)
}

func omValidUTF8Name(name string) bool {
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

func omCanonicalFloat(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	}
	s := strconv.FormatFloat(v, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

// unescape reverses the escaping of a label value (quote set) or a help
// text, and reports whether s was escaped as the text format requires.
func unescape(s string, quote bool) (string, bool) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\':
			if i++; i == len(s) {
				return "", false
			}
			switch s[i] {
			case '\\':
				b.WriteByte('\\')
			case 'n':
				b.WriteByte('\n')
			case '"':
				if !quote {
					return "", false
				}
				b.WriteByte('"')
			default:
				return "", false
			}
		case c == '\n', quote && c == '"':
			return "", false
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), true
}

// checkOpenMetrics checks out against the ABNF and the rules of the
// OpenMetrics 1.0.0 specification for the families this package writes:
// counters, gauges and histograms without timestamps, whose exemplars
// checkOMExemplar checks. It's stricter than the specification where this
// package's output should be: # TYPE comes first, numbers are canonical,
// and the only escapes are \\, \" and \n.
func checkOpenMetrics(out string) error {
	c := &omChecker{samples: make(map[string]string)}
	return checkOMLines(out, &c.omFamilies, c)
}

// omFamilies holds what the checkers of OpenMetrics 1.0 and 2.0 track of
// the families written, and checks their metadata and their samples'
// names and labels.
type omFamilies struct {
	om2      bool
	families map[string]bool // families written

	name, typ  string
	meta       string // the metadata line kinds of the family, in order
	hasSamples bool
	metrics    map[string]bool // label sets of the family's metrics
}

// omLineChecker checks the samples of OpenMetrics output, and the end of
// each family.
type omLineChecker interface {
	sample(line string) error
	endFamily() error
}

// checkOMLines checks that out is OpenMetrics output, valid UTF-8 with
// its lines ended by line feeds and # EOF last, and passes each of its
// lines to c, whose families fs tracks.
func checkOMLines(out string, fs *omFamilies, c omLineChecker) error {
	if !utf8.ValidString(out) {
		return errors.New("output isn't valid UTF-8")
	}
	body, ok := strings.CutSuffix(out, "# EOF\n")
	if !ok {
		return errors.New(`output doesn't end with "# EOF\n"`)
	}
	if body != "" && !strings.HasSuffix(body, "\n") {
		return errors.New("output doesn't end its lines with line feeds")
	}
	fs.families = make(map[string]bool)
	for line := range strings.Lines(body) {
		line = strings.TrimSuffix(line, "\n")
		var err error
		if strings.HasPrefix(line, "#") {
			err = fs.metadata(line, c)
		} else {
			err = c.sample(line)
		}
		if err != nil {
			return fmt.Errorf("line %q: %w", line, err)
		}
	}
	return c.endFamily()
}

// metadata checks a metadata line, which ends the family c checks if it
// starts another.
func (fs *omFamilies) metadata(line string, c omLineChecker) error {
	rest, ok := strings.CutPrefix(line, "# ")
	if !ok {
		return errors.New("comment that isn't metadata")
	}
	kind, rest, _ := strings.Cut(rest, " ")
	name, rest, ok := omName(rest, false)
	value, ok2 := strings.CutPrefix(rest, " ")
	if !ok || !ok2 {
		return errors.New("metadata without a valid name and value")
	}
	if name != fs.name {
		if err := c.endFamily(); err != nil {
			return err
		}
		if fs.families[name] {
			return fmt.Errorf("family %s written twice", name)
		}
		fs.families[name] = true
		fs.name, fs.typ, fs.meta, fs.hasSamples = name, "", "", false
		fs.metrics = make(map[string]bool)
	}
	if fs.hasSamples {
		return errors.New("metadata after samples")
	}
	if strings.Contains(fs.meta, kind) {
		return fmt.Errorf("second %s line", kind)
	}
	fs.meta += kind + ","
	switch kind {
	case "TYPE":
		if fs.meta != "TYPE," {
			return errors.New("TYPE after other metadata")
		}
		switch value {
		case "counter", "gauge", "histogram":
		default:
			return fmt.Errorf("type %q", value)
		}
		fs.typ = value
	case "UNIT":
		if fs.meta != "TYPE,UNIT," {
			return errors.New("UNIT not right after TYPE")
		}
		if value == "" || !omClassicMetricRe.MatchString("a"+value) {
			return fmt.Errorf("unit %q", value)
		}
		// In OpenMetrics 1.0, a family with # UNIT must end with _<unit>.
		// OpenMetrics 2.0 relaxes the suffix rule to SHOULD, preserving # UNIT
		// across UTF-8 escaping schemes.
		if !fs.om2 && !strings.HasSuffix(name, "_"+value) {
			return fmt.Errorf("family %s doesn't end with its unit %s", name, value)
		}
	case "HELP":
		if value == "" {
			return errors.New("empty help")
		}
		if _, ok := unescape(value, true); !ok {
			return errors.New("help isn't escaped")
		}
	default:
		return fmt.Errorf("metadata %q", kind)
	}
	return nil
}

// sampleName checks the start of a sample line of the family being
// written, and returns its metric name, its label pairs as written and the
// text after them.
func (fs *omFamilies) sampleName(line string) (name string, labels []string, rest string, err error) {
	if fs.typ == "" {
		return "", nil, "", errors.New("sample before a TYPE line")
	}
	fs.hasSamples = true
	if quoted, ok := strings.CutPrefix(line, "{"); ok {
		// A name that isn't classic, quoted in the braces.
		name, rest, ok = omName(quoted, false)
		switch {
		case !ok || !strings.HasPrefix(quoted, `"`):
			return "", nil, "", errors.New("sample without a quoted metric name")
		case strings.HasPrefix(rest, ","):
			labels, rest, err = omLabels(rest[1:])
		case strings.HasPrefix(rest, "}"):
			rest = rest[1:]
		default:
			err = fmt.Errorf("after the metric name: %q", rest)
		}
		return name, labels, rest, err
	}
	i := strings.IndexAny(line, "{ ")
	if i <= 0 {
		return "", nil, "", errors.New("sample without a name")
	}
	name, rest = line[:i], line[i:]
	if !omClassicMetricRe.MatchString(name) {
		return "", nil, "", fmt.Errorf("metric name %q", name)
	}
	if rest[0] == '{' {
		labels, rest, err = omLabels(rest[1:])
	}
	return name, labels, rest, err
}

func (fs *omFamilies) endFamily() error {
	if fs.name != "" && !fs.hasSamples {
		return fmt.Errorf("family %s without samples", fs.name)
	}
	return nil
}

// checkOMExemplar checks x, the exemplar of a sample of an OpenMetrics 1.0
// family of the type typ, with the name suffix suffix and, for a bucket,
// the bound le.
func checkOMExemplar(typ, suffix, le string, x *omExemplar) error {
	if (typ != "counter" || suffix != "_total") && (typ != "histogram" || suffix != "_bucket") {
		return fmt.Errorf("exemplar on a %s sample %s", typ, suffix)
	}
	length := 0
	for _, l := range x.labels {
		name, value, _ := strings.Cut(l, "=")
		value, _ = unescape(value[1:len(value)-1], true)
		length += utf8.RuneCountInString(name) + utf8.RuneCountInString(value)
	}
	if length > 128 {
		return fmt.Errorf("exemplar labels of %d characters", length)
	}
	if !omNumber(x.value) || (x.ts != "" && !omNumber(x.ts)) {
		return fmt.Errorf("exemplar value and timestamp %q %q", x.value, x.ts)
	}
	if suffix == "_bucket" {
		if b, _ := strconv.ParseFloat(le, 64); omFloat(x.value) > b {
			return fmt.Errorf("exemplar %s above its bucket's bound %s", x.value, le)
		}
	}
	return nil
}

type omChecker struct {
	omFamilies
	samples map[string]string // sample names, to their families

	// The metric being written: its label set and its samples' suffixes.
	labels   string
	suffixes []string
	les      []float64
	buckets  []uint64
	count    uint64
}

func (c *omChecker) sample(line string) error {
	name, labels, rest, err := c.sampleName(line)
	if err != nil {
		return err
	}
	if f, ok := c.samples[name]; ok && f != c.name {
		return fmt.Errorf("sample name %s of family %s was written for %s", name, c.name, f)
	} else if !ok {
		c.samples[name] = c.name
	}
	var exemplars []omExemplar
	if i := strings.Index(rest, " # "); i >= 0 {
		if exemplars, err = parseExemplars(rest[i:]); err != nil {
			return err
		}
		rest = rest[:i]
	}
	value, ok := strings.CutPrefix(rest, " ")
	if !ok || !omNumber(value) {
		return fmt.Errorf("value %q", rest)
	}
	suffix, ok := strings.CutPrefix(name, c.name)
	if !ok {
		return fmt.Errorf("sample %s outside family %s", name, c.name)
	}

	var le string
	if c.typ == "histogram" && suffix == "_bucket" {
		if len(labels) == 0 || !strings.HasPrefix(labels[len(labels)-1], `le="`) {
			return errors.New("bucket without a last le label")
		}
		le = strings.TrimSuffix(strings.TrimPrefix(labels[len(labels)-1], `le="`), `"`)
		labels = labels[:len(labels)-1]
	}
	for _, l := range labels {
		if strings.HasPrefix(l, "le=") && c.typ == "histogram" {
			return errors.New("le label on a histogram's metric")
		}
	}
	set := strings.Join(labels, ",")
	if !c.metrics[set] {
		if err := c.endMetric(); err != nil {
			return err
		}
		c.metrics[set] = true
		c.labels, c.suffixes, c.les, c.buckets = set, nil, nil, nil
	} else if set != c.labels {
		return fmt.Errorf("metric {%s} interleaved with another", set)
	}
	c.suffixes = append(c.suffixes, suffix)

	switch {
	case suffix == "_created" && c.typ != "gauge":
		if math.IsNaN(omFloat(value)) || math.IsInf(omFloat(value), 0) {
			return errors.New("created isn't a time")
		}
	case c.typ == "counter" && suffix == "_total":
		if v := omFloat(value); math.IsNaN(v) || v < 0 {
			return errors.New("counter total is NaN or negative")
		}
	case c.typ == "gauge" && suffix == "":
	case c.typ == "histogram" && suffix == "_bucket":
		b, err := strconv.ParseFloat(le, 64)
		if err != nil || math.IsNaN(b) {
			return fmt.Errorf("le %q", le)
		}
		if canonical := omCanonicalFloat(b); le != canonical {
			return fmt.Errorf("le %q isn't canonical (%s)", le, canonical)
		}
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return errors.New("bucket count isn't an integer")
		}
		if len(c.les) > 0 && (b <= c.les[len(c.les)-1] || n < c.buckets[len(c.buckets)-1]) {
			return errors.New("buckets aren't increasing and cumulative")
		}
		c.les, c.buckets = append(c.les, b), append(c.buckets, n)
	case c.typ == "histogram" && suffix == "_count":
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return errors.New("count isn't an integer")
		}
		c.count = n
	case c.typ == "histogram" && suffix == "_sum":
	default:
		return fmt.Errorf("sample %s in %s family %s", name, c.typ, c.name)
	}
	switch {
	case len(exemplars) > 1:
		return errors.New("more than one exemplar")
	case len(exemplars) == 1:
		return checkOMExemplar(c.typ, suffix, le, &exemplars[0])
	}
	return nil
}

// endMetric checks the samples of the metric being written.
func (c *omChecker) endMetric() error {
	if c.suffixes == nil {
		return nil
	}
	s := strings.Join(c.suffixes, " ")
	var want []string
	switch c.typ {
	case "counter":
		want = []string{"_total", "_total _created"}
	case "gauge":
		want = []string{""}
	case "histogram":
		buckets := strings.Repeat("_bucket ", len(c.les))
		want = []string{buckets + "_sum _count", buckets + "_sum _count _created"}
		if len(c.les) == 0 || !math.IsInf(c.les[len(c.les)-1], 1) {
			return fmt.Errorf("%s{%s} has no +Inf bucket", c.name, c.labels)
		}
		if c.count != c.buckets[len(c.buckets)-1] {
			return fmt.Errorf("%s{%s} counts %d, but its +Inf bucket %d", c.name, c.labels, c.count, c.buckets[len(c.buckets)-1])
		}
	}
	if !slices.Contains(want, s) {
		return fmt.Errorf("%s{%s} has samples %q", c.name, c.labels, s)
	}
	c.suffixes = nil
	return nil
}

func (c *omChecker) endFamily() error {
	if err := c.endMetric(); err != nil {
		return err
	}
	return c.omFamilies.endFamily()
}

// omLabels parses the label pairs after a {, and returns them as written
// and the text after the }.
func omLabels(s string) (labels []string, rest string, err error) {
	names := make(map[string]bool)
	for {
		name, after, ok := omName(s, true)
		after, ok2 := strings.CutPrefix(after, `="`)
		if !ok || !ok2 {
			return nil, "", fmt.Errorf("label name in %q", s)
		}
		if names[name] {
			return nil, "", fmt.Errorf("label %s twice", name)
		}
		names[name] = true
		end := -1
		for i := 0; i < len(after); i++ {
			if after[i] == '\\' {
				i++
			} else if after[i] == '"' {
				end = i
				break
			}
		}
		if end < 0 {
			return nil, "", errors.New("label value without an end")
		}
		if _, ok := unescape(after[:end], true); !ok {
			return nil, "", fmt.Errorf("label value %q isn't escaped", after[:end])
		}
		labels = append(labels, s[:len(s)-len(after)+end+1])
		s = after[end+1:]
		switch {
		case strings.HasPrefix(s, ","):
			s = s[1:]
		case strings.HasPrefix(s, "}"):
			return labels, s[1:], nil
		default:
			return nil, "", fmt.Errorf("after label %s: %q", name, s)
		}
	}
}

// omName parses the metric name, or label name if label is set, at the
// start of s, and returns it, unescaped, and the text after it. A name
// that isn't classic is quoted, and a classic one isn't.
func omName(s string, label bool) (name, rest string, ok bool) {
	if q, quoted := strings.CutPrefix(s, `"`); quoted {
		end := -1
		for i := 0; i < len(q); i++ {
			if q[i] == '\\' {
				i++
			} else if q[i] == '"' {
				end = i
				break
			}
		}
		if end < 0 {
			return "", "", false
		}
		name, ok = unescape(q[:end], true)
		if !ok || !omValidUTF8Name(name) || omClassicName(name, label) || label && strings.HasPrefix(name, "__") {
			return "", "", false
		}
		return name, q[end+1:], true
	}
	end := 0
	for end < len(s) && omClassicRune(rune(s[end]), end, label) {
		end++
	}
	name = s[:end]
	if label {
		return name, s[end:], omClassicLabelRe.MatchString(name) && !strings.HasPrefix(name, "__")
	}
	return name, s[end:], omClassicMetricRe.MatchString(name)
}

// omNumber reports whether s is a number of the ABNF, in this package's
// spelling: realnumber, +Inf, -Inf or NaN.
func omNumber(s string) bool {
	switch s {
	case "+Inf", "-Inf", "NaN":
		return true
	}
	t := strings.TrimLeft(s, "+-")
	if len(s)-len(t) > 1 {
		return false
	}
	mant, exp, hasExp := strings.Cut(t, "e")
	intPart, frac, _ := strings.Cut(mant, ".")
	digits := func(s string) bool {
		for i := range len(s) {
			if s[i] < '0' || s[i] > '9' {
				return false
			}
		}
		return true
	}
	if !digits(intPart) || !digits(frac) || (intPart == "" && frac == "") {
		return false
	}
	if hasExp {
		exp = strings.TrimLeft(exp, "+-")
		return exp != "" && digits(exp)
	}
	return true
}

func omFloat(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

// checkOpenMetrics2 checks out against the ABNF and the rules of the
// OpenMetrics 2.0 specification for the families this package writes:
// counters, gauges and histograms without sample timestamps. It's stricter
// than the specification where this package's output should be: metadata
// comes in the order TYPE, UNIT, HELP, names are quoted only where they
// aren't classic, numbers are canonical (integers without a point, floats
// with a point or an exponent), empty lists are left out, spans cover only
// gaps of up to maxSpanGap empty buckets, a histogram with classic buckets
// has at most one exemplar per bucket, in their order, and one with native
// buckets only has its exemplars sorted by value, and the only escapes are
// \\, \" and \n.
func checkOpenMetrics2(out string) error {
	c := &om2Checker{omFamilies: omFamilies{om2: true}}
	return checkOMLines(out, &c.omFamilies, c)
}

type om2Checker struct {
	omFamilies
}

func (c *om2Checker) sample(line string) error {
	name, labels, rest, err := c.sampleName(line)
	if err != nil {
		return err
	}
	if name != c.name {
		for _, suffix := range []string{"_total", "_created", "_bucket", "_count", "_sum"} {
			if name == c.name+suffix || name+suffix == c.name {
				return fmt.Errorf("OpenMetrics 1.0 sample %s in family %s", name, c.name)
			}
		}
		return fmt.Errorf("sample %s outside family %s", name, c.name)
	}
	set := strings.Join(labels, ",")
	if c.metrics[set] {
		return fmt.Errorf("metric {%s} written twice", set)
	}
	c.metrics[set] = true

	value, ok := strings.CutPrefix(rest, " ")
	if !ok {
		return fmt.Errorf("after the labels: %q", rest)
	}
	var tail string
	if c.typ == "histogram" {
		end := strings.IndexByte(value, '}')
		if !strings.HasPrefix(value, "{") || end < 0 {
			return errors.New("histogram without a composite value")
		}
		value, tail = value[1:end], value[end+1:]
	} else {
		end := strings.IndexByte(value, ' ')
		if end < 0 {
			end = len(value)
		}
		value, tail = value[:end], value[end:]
	}
	hasStart := false
	if t, ok := strings.CutPrefix(tail, " st@"); ok {
		end := strings.IndexByte(t, ' ')
		if end < 0 {
			end = len(t)
		}
		if !om2Timestamp(t[:end]) {
			return fmt.Errorf("start timestamp %q", t[:end])
		}
		hasStart, tail = true, t[end:]
	}
	xs, err := parseExemplars(tail)
	if err != nil {
		return err
	}
	var exemplars []float64
	for _, x := range xs {
		if !om2Number(x.value) || !om2Timestamp(x.ts) {
			return fmt.Errorf("exemplar value and timestamp %q %q", x.value, x.ts)
		}
		exemplars = append(exemplars, omFloat(x.value))
	}

	switch c.typ {
	case "counter":
		if v := omFloat(value); !om2Number(value) || math.IsNaN(v) || v < 0 {
			return fmt.Errorf("counter value %q", value)
		}
		if len(exemplars) > 1 {
			return errors.New("counter with more than one exemplar")
		}
	case "gauge":
		if !om2Number(value) {
			return fmt.Errorf("gauge value %q", value)
		}
		if hasStart || len(exemplars) > 0 {
			return errors.New("gauge with a start timestamp or exemplars")
		}
	case "histogram":
		for _, l := range labels {
			if strings.HasPrefix(l, "le=") {
				return errors.New("le label on a histogram")
			}
		}
		return om2Histogram(value, exemplars)
	}
	return nil
}

var om2HistogramFields = regexp.MustCompile(`^count,sum,(bucket|schema,zero_threshold,zero_count(,negative_spans,negative_buckets)?(,positive_spans,positive_buckets)?(,bucket)?)$`)

// om2Histogram checks the composite value of a histogram and the values
// of its exemplars.
func om2Histogram(value string, exemplars []float64) error {
	if strings.ContainsAny(value, " \t") {
		return errors.New("whitespace in the composite value")
	}
	fields := make(map[string]string)
	var names []string
	for s := value; s != ""; {
		name, rest, ok := strings.Cut(s, ":")
		if !ok {
			return fmt.Errorf("composite field %q", s)
		}
		var v string
		if strings.HasPrefix(rest, "[") {
			end := strings.IndexByte(rest, ']')
			if end < 0 {
				return fmt.Errorf("list without an end in %q", rest)
			}
			v, rest = rest[1:end], rest[end+1:]
			if v == "" {
				return fmt.Errorf("empty list %s", name)
			}
		} else {
			end := strings.IndexByte(rest, ',')
			if end < 0 {
				end = len(rest)
			}
			v, rest = rest[:end], rest[end:]
		}
		if _, ok := fields[name]; ok {
			return fmt.Errorf("composite field %s twice", name)
		}
		fields[name], names = v, append(names, name)
		if rest == "," || rest != "" && rest[0] != ',' {
			return fmt.Errorf("after composite field %s: %q", name, rest)
		}
		s = strings.TrimPrefix(rest, ",")
	}
	if !om2HistogramFields.MatchString(strings.Join(names, ",")) {
		return fmt.Errorf("composite fields %v", names)
	}
	count, ok := om2Uint(fields["count"])
	if !ok {
		return fmt.Errorf("count %q", fields["count"])
	}
	sum := fields["sum"]
	if !om2Float(sum) {
		return fmt.Errorf("sum %q", sum)
	}

	if _, native := fields["schema"]; native {
		schema, err := strconv.Atoi(fields["schema"])
		if err != nil || strconv.Itoa(schema) != fields["schema"] || schema < om2MinSchema || schema > om2MaxSchema {
			return fmt.Errorf("schema %q", fields["schema"])
		}
		if zt := fields["zero_threshold"]; !om2Float(zt) || omFloat(zt) < 0 || math.IsInf(omFloat(zt), 0) || math.IsNaN(omFloat(zt)) {
			return fmt.Errorf("zero threshold %q", zt)
		}
		total, ok := om2Uint(fields["zero_count"])
		if !ok {
			return fmt.Errorf("zero count %q", fields["zero_count"])
		}
		for _, sign := range []string{"negative", "positive"} {
			if spans, ok := fields[sign+"_spans"]; ok {
				n, err := om2Spans(spans, fields[sign+"_buckets"])
				if err != nil {
					return fmt.Errorf("%s buckets: %w", sign, err)
				}
				total += n
			}
		}
		if total > count || total < count && sum != "NaN" {
			return fmt.Errorf("native buckets count %d, but the count is %d and the sum %s", total, count, sum)
		}
	}

	bucketList, classic := fields["bucket"]
	var les []float64
	if classic {
		var prev uint64
		for i, entry := range strings.Split(bucketList, ",") {
			j := strings.LastIndexByte(entry, ':')
			if j < 0 {
				return fmt.Errorf("bucket %q", entry)
			}
			le, n := entry[:j], entry[j+1:]
			cum, ok := om2Uint(n)
			if !ok || cum < prev {
				return fmt.Errorf("bucket %q isn't cumulative", entry)
			}
			prev = cum
			b := omFloat(le)
			if le == "+Inf" {
				if i != strings.Count(bucketList, ",") {
					return errors.New("+Inf bucket before the last")
				}
				if cum != count {
					return fmt.Errorf("+Inf bucket %d, but the count is %d", cum, count)
				}
			} else if !om2Float(le) || math.IsInf(b, 0) || math.IsNaN(b) || len(les) > 0 && b <= les[len(les)-1] {
				return fmt.Errorf("bound %q isn't canonical, finite and increasing", le)
			}
			les = append(les, b)
		}
		if len(les) == 0 || !math.IsInf(les[len(les)-1], 1) {
			return errors.New("no +Inf bucket")
		}
	}

	// The exemplars of classic buckets are in their order, at most one
	// each, and those of native buckets only are sorted by value.
	last := -1
	for i, v := range exemplars {
		if !classic {
			if i > 0 && cmp.Compare(v, exemplars[i-1]) < 0 {
				return fmt.Errorf("exemplars %v aren't sorted", exemplars)
			}
			continue
		}
		bucket := len(les) - 1
		for j, le := range les {
			if v <= le {
				bucket = j
				break
			}
		}
		if bucket <= last {
			return fmt.Errorf("exemplars %v aren't one per bucket in order of %v", exemplars, les)
		}
		last = bucket
	}
	return nil
}

// om2Spans checks the native buckets spans and counts, and returns the
// sum of their counts.
func om2Spans(spans, counts string) (uint64, error) {
	var bs []uint64
	var total uint64
	for c := range strings.SplitSeq(counts, ",") {
		n, ok := om2Uint(c)
		if !ok {
			return 0, fmt.Errorf("bucket count %q", c)
		}
		bs, total = append(bs, n), total+n
	}
	covered := 0
	for i, span := range strings.Split(spans, ",") {
		o, l, _ := strings.Cut(span, ":")
		offset, err := strconv.Atoi(o)
		if err != nil || strconv.Itoa(offset) != o || i > 0 && offset <= om2MaxSpanGap {
			return 0, fmt.Errorf("span %q: offset %q", spans, o)
		}
		length, ok := om2Uint(l)
		if !ok || length == 0 || covered+int(length) > len(bs) {
			return 0, fmt.Errorf("span %q: length %q", spans, l)
		}
		in := bs[covered : covered+int(length)]
		if in[0] == 0 || in[len(in)-1] == 0 {
			return 0, fmt.Errorf("span %q starts or ends with an empty bucket in %q", spans, counts)
		}
		zeros := 0
		for _, n := range in {
			if zeros = zeros + 1; n != 0 {
				zeros = 0
			}
			if zeros > om2MaxSpanGap {
				return 0, fmt.Errorf("spans %q cover more than %d empty buckets in %q", spans, om2MaxSpanGap, counts)
			}
		}
		covered += int(length)
	}
	if covered != len(bs) {
		return 0, fmt.Errorf("span lengths %q add up to %d, but there are %d buckets", spans, covered, len(bs))
	}
	return total, nil
}

// om2Number reports whether s is a number in this package's spelling: an
// integer without a point, or a float in OpenMetrics' canonical form.
func om2Number(s string) bool {
	if _, ok := om2Uint(strings.TrimPrefix(s, "-")); ok && s != "-0" {
		return true
	}
	return om2Float(s)
}

// om2Uint parses s, a non-negative integer without a sign, a point or
// leading zeros.
func om2Uint(s string) (uint64, bool) {
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && strconv.FormatUint(n, 10) == s
}

// om2Float reports whether s is a float in OpenMetrics' canonical form,
// with a point or an exponent, or +Inf, -Inf or NaN.
func om2Float(s string) bool {
	v, err := strconv.ParseFloat(s, 64)
	return err == nil && omNumber(s) && omCanonicalFloat(v) == s
}

// om2Timestamp reports whether s is a finite timestamp without an
// exponent, as timestamps with nanoseconds should be written.
func om2Timestamp(s string) bool {
	v := omFloat(s)
	return omNumber(s) && !strings.ContainsAny(s, "eE") && !math.IsInf(v, 0) && !math.IsNaN(v)
}
