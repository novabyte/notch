// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// A Sample is a collected metric sample: name, labels and value.
type Sample struct {
	// Name is the sample's name, such as requests_total, or
	// latency_seconds_bucket for a bucket of the histogram
	// latency_seconds.
	Name string
	// Labels are the sample's labels: its scope's constant labels, its
	// variable labels and, for a histogram's bucket, le. They're nil for a
	// sample without labels.
	Labels notch.Labels
	// Value is the sample's value.
	Value float64
}

// String returns the sample in the syntax of the text format, with its
// labels sorted by name and its value formatted as a float64: a count
// AppendText writes as 1000000 is 1e+06 here.
func (s Sample) String() string {
	b := appendSeries(nil, s.Name, s.Labels)
	b = append(b, ' ')
	return string(strconv.AppendFloat(b, s.Value, 'g', -1, 64))
}

// A Family is a metric family collected from a registry, including its
// metadata, series, native histograms and exemplars.
type Family struct {
	Name       string
	Help       string
	Unit       string
	Kind       string // "counter", "gauge", or "histogram"
	LabelNames []string
	Bounds     []float64
	Native     bool
	NoStart    bool
	Series     []Series
}

// A Series is one labeled time series within a Family.
type Series struct {
	Labels    notch.Labels
	Created   time.Time
	Value     float64
	Count     uint64
	Sum       float64
	Counts    []uint64
	Native    *NativeHistogram
	Exemplars []Exemplar
}

// A NativeHistogram holds the exponential buckets of a series whose Family has
// Native set.
type NativeHistogram struct {
	Schema        int32
	ZeroThreshold float64
	ZeroCount     uint64
	Positive      []Bucket
	Negative      []Bucket
}

// A Bucket is one populated native histogram bucket.
type Bucket struct {
	Key   int32
	Count uint64
}

// An Exemplar is a trace exemplar recorded on a counter or histogram series.
type Exemplar struct {
	TraceID [16]byte
	SpanID  [8]byte
	Value   float64
	Time    time.Time
	Bucket  int
}

// Families scrapes reg and returns the collected families with their metadata,
// series, native histogram buckets and exemplars. If names are given, only
// those families are returned and an error is returned if any named family is
// absent (not registered or without series).
func Families(reg *notch.Registry, names ...string) ([]Family, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	epoch, _ := link.Clock(reg)
	var want map[string]bool
	if len(names) > 0 {
		want = make(map[string]bool, len(names))
		for _, n := range names {
			want[n] = false
		}
	}
	v := &familyCollector{epoch: epoch, want: want}
	link.Collect(context.Background(), reg, v, new(link.Family), new(link.Series))
	for _, n := range names {
		if !want[n] {
			return nil, fmt.Errorf("notchtest: no family %q in the output (not registered, or without series)", n)
		}
	}
	return v.families, nil
}

// Exemplars scrapes reg and returns all exemplars recorded on family across
// its series. It returns an error if reg is nil or family is not in the output.
func Exemplars(reg *notch.Registry, family string) ([]Exemplar, error) {
	fams, err := Families(reg, family)
	if err != nil {
		return nil, err
	}
	var out []Exemplar
	for _, s := range fams[0].Series {
		out = append(out, s.Exemplars...)
	}
	return out, nil
}

type familyCollector struct {
	epoch    time.Time
	want     map[string]bool
	keep     bool
	cur      *Family
	curKind  link.Kind
	families []Family
}

func kindString(k link.Kind) string {
	switch k {
	case link.Counter, link.FloatCounter:
		return "counter"
	case link.Histogram:
		return "histogram"
	default:
		return "gauge"
	}
}

func (c *familyCollector) Family(f *link.Family) {
	c.cur = nil
	c.curKind = f.Kind
	if c.want != nil {
		if _, ok := c.want[f.Name]; !ok {
			c.keep = false
			return
		}
	}
	c.keep = true
	c.families = append(c.families, Family{
		Name:       f.Name,
		Help:       f.Help,
		Unit:       f.Unit,
		Kind:       kindString(f.Kind),
		LabelNames: slices.Clone(f.LabelNames),
		Bounds:     slices.Clone(f.Bounds),
		Native:     f.Native,
		NoStart:    f.NoStart,
	})
	c.cur = &c.families[len(c.families)-1]
}

func (c *familyCollector) Series(s *link.Series) {
	if !c.keep || c.cur == nil {
		return
	}
	if c.want != nil {
		c.want[c.cur.Name] = true
	}
	ser := Series{
		Labels: buildLabels(c.cur.LabelNames, s.LabelValues),
	}
	if !c.cur.NoStart && (c.curKind == link.Counter || c.curKind == link.FloatCounter || c.curKind == link.Histogram) {
		ser.Created = c.epoch.Add(s.Created)
	}
	switch c.curKind {
	case link.Counter:
		ser.Value = float64(s.Uint)
	case link.IntGauge:
		ser.Value = float64(s.Int)
	case link.FloatCounter, link.Gauge:
		ser.Value = s.Float
	case link.Histogram:
		ser.Count = s.Count
		ser.Sum = s.Sum
		if len(s.Counts) > 0 {
			ser.Counts = slices.Clone(s.Counts)
		}
		if c.cur.Native {
			nh := &NativeHistogram{
				Schema:        s.Schema,
				ZeroThreshold: s.ZeroThreshold,
				ZeroCount:     s.ZeroCount,
			}
			if len(s.Positive) > 0 {
				nh.Positive = make([]Bucket, len(s.Positive))
				for i, b := range s.Positive {
					nh.Positive[i] = Bucket{Key: b.Key, Count: b.Count}
				}
			}
			if len(s.Negative) > 0 {
				nh.Negative = make([]Bucket, len(s.Negative))
				for i, b := range s.Negative {
					nh.Negative[i] = Bucket{Key: b.Key, Count: b.Count}
				}
			}
			ser.Native = nh
		}
	}
	if len(s.Exemplars) > 0 {
		ser.Exemplars = make([]Exemplar, len(s.Exemplars))
		for i, x := range s.Exemplars {
			val := x.Value
			if c.curKind == link.Counter {
				val = float64(x.Uint)
			}
			ser.Exemplars[i] = Exemplar{
				TraceID: x.TraceID,
				SpanID:  x.SpanID,
				Value:   val,
				Time:    c.epoch.Add(x.Time),
				Bucket:  x.Bucket,
			}
		}
	}
	c.cur.Series = append(c.cur.Series, ser)
}

func buildLabels(names, values []string) notch.Labels {
	if len(names) == 0 {
		return nil
	}
	m := make(notch.Labels, len(names))
	for i, n := range names {
		m[n] = values[i]
	}
	return m
}

// Samples scrapes reg and returns the samples of the families named, or of
// every family if none is, in scrape order: families sorted by name, and their
// series sorted by labels. Families and label names are returned exactly as
// registered (preserving UTF-8 names without underscore escaping). A family is
// named as registered, such as requests_total for a counter and
// latency_seconds for a histogram. It returns an error if a family named isn't
// in the output (not registered or without series).
func Samples(reg *notch.Registry, families ...string) ([]Sample, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	var want map[string]bool
	if len(families) > 0 {
		want = make(map[string]bool, len(families))
		for _, f := range families {
			want[f] = false
		}
	}
	v := &sampleCollector{want: want}
	link.Collect(context.Background(), reg, v, new(link.Family), new(link.Series))
	for _, f := range families {
		if !want[f] {
			return nil, fmt.Errorf("notchtest: no family %q in the output (not registered, or without series)", f)
		}
	}
	return v.samples, nil
}

type sampleCollector struct {
	want    map[string]bool
	keep    bool
	fam     link.Family
	samples []Sample
}

func (c *sampleCollector) Family(f *link.Family) {
	c.fam = *f
	if c.want != nil {
		_, c.keep = c.want[f.Name]
		return
	}
	c.keep = true
}

func (c *sampleCollector) Series(s *link.Series) {
	if !c.keep {
		return
	}
	if c.want != nil {
		c.want[c.fam.Name] = true
	}
	switch c.fam.Kind {
	case link.Counter:
		c.samples = append(c.samples, Sample{
			Name:   c.fam.Name,
			Labels: buildLabels(c.fam.LabelNames, s.LabelValues),
			Value:  float64(s.Uint),
		})
	case link.IntGauge:
		c.samples = append(c.samples, Sample{
			Name:   c.fam.Name,
			Labels: buildLabels(c.fam.LabelNames, s.LabelValues),
			Value:  float64(s.Int),
		})
	case link.FloatCounter, link.Gauge:
		c.samples = append(c.samples, Sample{
			Name:   c.fam.Name,
			Labels: buildLabels(c.fam.LabelNames, s.LabelValues),
			Value:  s.Float,
		})
	case link.Histogram:
		if len(s.Counts) > 0 {
			var cum uint64
			for i, b := range c.fam.Bounds {
				cum += s.Counts[i]
				lbls := make(notch.Labels, len(c.fam.LabelNames)+1)
				for j, n := range c.fam.LabelNames {
					lbls[n] = s.LabelValues[j]
				}
				lbls["le"] = strconv.FormatFloat(b, 'g', -1, 64)
				c.samples = append(c.samples, Sample{
					Name:   c.fam.Name + "_bucket",
					Labels: lbls,
					Value:  float64(cum),
				})
			}
			cum += s.Counts[len(c.fam.Bounds)]
			lbls := make(notch.Labels, len(c.fam.LabelNames)+1)
			for j, n := range c.fam.LabelNames {
				lbls[n] = s.LabelValues[j]
			}
			lbls["le"] = "+Inf"
			c.samples = append(c.samples, Sample{
				Name:   c.fam.Name + "_bucket",
				Labels: lbls,
				Value:  float64(cum),
			})
		}
		c.samples = append(c.samples,
			Sample{Name: c.fam.Name + "_sum", Labels: buildLabels(c.fam.LabelNames, s.LabelValues), Value: s.Sum},
			Sample{Name: c.fam.Name + "_count", Labels: buildLabels(c.fam.LabelNames, s.LabelValues), Value: float64(s.Count)},
		)
	}
}

// maxListed caps the samples an error of Value lists.
const maxListed = 10

// Value scrapes reg and returns the value of the sample with the given name
// and labels, which must be all of the sample's labels, constant ones
// included. Sample and label names match registered names directly (preserving
// UTF-8 names without escaping collisions). It returns an error if there's no
// such sample, such as for a series that was never created or was deleted, or
// for labels without a scope's constant ones; the error lists up to 10 samples
// that have the name.
func Value(reg *notch.Registry, name string, labels notch.Labels) (float64, error) {
	if reg == nil {
		return 0, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	v := &valueCollector{
		wantName:   name,
		wantLabels: labels,
	}
	link.Collect(context.Background(), reg, v, new(link.Family), new(link.Series))
	if v.found {
		return v.val, nil
	}
	b := fmt.Appendf(nil, "notchtest: no sample %s", appendSeries(nil, name, labels))
	if len(v.same) == 0 {
		if len(labels) > 0 {
			b = fmt.Appendf(b, ", and none named %s", name)
		}
		return 0, errors.New(string(b))
	}
	b = fmt.Appendf(b, "; samples named %s:", name)
	for _, s := range v.same {
		b = fmt.Appendf(b, "\n\t%s", s)
	}
	if v.extra > 0 {
		b = fmt.Appendf(b, "\n\t... and %d more", v.extra)
	}
	return 0, errors.New(string(b))
}

type valueCollector struct {
	wantName   string
	wantLabels notch.Labels
	fam        link.Family
	mode       uint8 // 0=skip, 1=scalar, 2=hist_bucket, 3=hist_sum, 4=hist_count
	found      bool
	val        float64
	same       []Sample
	extra      int
}

func (c *valueCollector) Family(f *link.Family) {
	c.fam = *f
	c.mode = 0
	if c.found {
		return
	}
	if f.Kind == link.Histogram {
		switch c.wantName {
		case f.Name + "_bucket":
			c.mode = 2
		case f.Name + "_sum":
			c.mode = 3
		case f.Name + "_count":
			c.mode = 4
		}
		return
	}
	if f.Name == c.wantName {
		c.mode = 1
	}
}

func (c *valueCollector) matchLabels(names, values []string, extraName, extraVal string) bool {
	wantLen := len(names)
	if extraName != "" {
		wantLen++
	}
	if len(c.wantLabels) != wantLen {
		return false
	}
	for i, n := range names {
		v, ok := c.wantLabels[n]
		if !ok || v != values[i] {
			return false
		}
	}
	if extraName != "" {
		v, ok := c.wantLabels[extraName]
		if !ok || v != extraVal {
			return false
		}
	}
	return true
}

func (c *valueCollector) recordMismatch(val float64, names, values []string, extraName, extraVal string) {
	if len(c.same) >= maxListed {
		c.extra++
		return
	}
	var lbls notch.Labels
	if len(names) > 0 || extraName != "" {
		lbls = make(notch.Labels, len(names)+1)
		for i, n := range names {
			lbls[n] = values[i]
		}
		if extraName != "" {
			lbls[extraName] = extraVal
		}
	}
	c.same = append(c.same, Sample{Name: c.wantName, Labels: lbls, Value: val})
}

func (c *valueCollector) Series(s *link.Series) {
	if c.mode == 0 || c.found {
		return
	}
	switch c.mode {
	case 1:
		var val float64
		switch c.fam.Kind {
		case link.Counter:
			val = float64(s.Uint)
		case link.IntGauge:
			val = float64(s.Int)
		default:
			val = s.Float
		}
		if c.matchLabels(c.fam.LabelNames, s.LabelValues, "", "") {
			c.found, c.val = true, val
			return
		}
		c.recordMismatch(val, c.fam.LabelNames, s.LabelValues, "", "")
	case 2:
		if len(s.Counts) == 0 {
			return
		}
		var cum uint64
		for i, b := range c.fam.Bounds {
			cum += s.Counts[i]
			le := strconv.FormatFloat(b, 'g', -1, 64)
			if c.matchLabels(c.fam.LabelNames, s.LabelValues, "le", le) {
				c.found, c.val = true, float64(cum)
				return
			}
			c.recordMismatch(float64(cum), c.fam.LabelNames, s.LabelValues, "le", le)
		}
		cum += s.Counts[len(c.fam.Bounds)]
		if c.matchLabels(c.fam.LabelNames, s.LabelValues, "le", "+Inf") {
			c.found, c.val = true, float64(cum)
			return
		}
		c.recordMismatch(float64(cum), c.fam.LabelNames, s.LabelValues, "le", "+Inf")
	case 3:
		if c.matchLabels(c.fam.LabelNames, s.LabelValues, "", "") {
			c.found, c.val = true, s.Sum
			return
		}
		c.recordMismatch(s.Sum, c.fam.LabelNames, s.LabelValues, "", "")
	case 4:
		if c.matchLabels(c.fam.LabelNames, s.LabelValues, "", "") {
			c.found, c.val = true, float64(s.Count)
			return
		}
		c.recordMismatch(float64(s.Count), c.fam.LabelNames, s.LabelValues, "", "")
	}
}

// Compare scrapes reg and compares the text format output of the families
// named, or of every family if none is, with want. Lines are compared
// without their leading and trailing white space, blank lines are ignored, and
// labels on sample lines are normalized to sorted order by label name so
// Sample.String output can be pasted directly into want. Compare returns nil
// if the lines are the same, in the same order, and otherwise an error that
// shows how they differ, with lines only in want marked - and lines only in
// the output marked +. Where the two differ in too many lines to line them up,
// it marks every line between those they start and end with in common. As
// Samples does, it returns an error if a family named isn't in the output.
func Compare(reg *notch.Registry, want string, families ...string) error {
	got, err := scrape(reg, families)
	if err != nil {
		return err
	}
	for i, line := range got {
		if norm, ok := normalizeSampleLine(line); ok {
			got[i] = norm
		}
	}
	var wantLines []string
	for line := range strings.Lines(want) {
		if line = strings.TrimSpace(line); line != "" {
			if norm, ok := normalizeSampleLine(line); ok {
				line = norm
			}
			wantLines = append(wantLines, line)
		}
	}
	if slices.Equal(got, wantLines) {
		return nil
	}
	return fmt.Errorf("notchtest: metrics differ (-want +got):\n%s", diff(wantLines, got))
}

// normalizeSampleLine canonicalizes the label order of a text-format sample
// line without changing the value token's formatting. Returns ("", false) for
// comment lines or malformed sample lines.
func normalizeSampleLine(line string) (string, bool) {
	if strings.HasPrefix(line, "#") {
		return line, true
	}
	i := strings.IndexAny(line, "{ ")
	if i <= 0 {
		return "", false
	}
	name, rest := line[:i], line[i:]
	if !strings.HasPrefix(rest, "{") {
		return line, true
	}
	rest = rest[1:]
	labels := notch.Labels{}
	for {
		if after, ok := strings.CutPrefix(rest, "}"); ok {
			rest = after
			break
		}
		k, valRest, ok := strings.Cut(rest, `="`)
		if !ok || k == "" || strings.ContainsAny(k, `,}" `) {
			return "", false
		}
		if _, dup := labels[k]; dup {
			return "", false
		}
		v, after, ok := unquote(valRest)
		if !ok {
			return "", false
		}
		labels[k] = v
		if r, ok := strings.CutPrefix(after, ","); ok {
			after = r
		} else if !strings.HasPrefix(after, "}") {
			return "", false
		}
		rest = after
	}
	if !strings.HasPrefix(rest, " ") {
		return "", false
	}
	b := appendSeries(nil, name, labels)
	b = append(b, rest...)
	return string(b), true
}

// scrape returns the lines, trimmed, of reg's text format output in the
// families named, or in every family if none is, and an error if a family
// named isn't in the output.
func scrape(reg *notch.Registry, families []string) ([]string, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	// found maps the names of the families as AppendText writes them to
	// whether the output has them.
	found := make(map[string]bool, len(families))
	for _, f := range families {
		found[link.EscapeUnderscores(f, false)] = false
	}
	out := reg.AppendText(nil)
	var lines []string
	keep := len(families) == 0
	for line := range strings.Lines(string(out)) {
		if name, ok := familyName(line); ok && len(families) > 0 {
			if _, keep = found[name]; keep {
				found[name] = true
			}
		}
		if line = strings.TrimSpace(line); keep && line != "" {
			lines = append(lines, line)
		}
	}
	for _, f := range families {
		if !found[link.EscapeUnderscores(f, false)] {
			return nil, fmt.Errorf("notchtest: no family %q in the output (not registered, or without series)", f)
		}
	}
	return lines, nil
}

// familyName returns the family name of a # HELP or # TYPE line.
func familyName(line string) (string, bool) {
	for _, prefix := range [...]string{"# HELP ", "# TYPE "} {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			name, _, _ := strings.Cut(strings.TrimRight(rest, "\n"), " ")
			return name, true
		}
	}
	return "", false
}

// parseSample parses a sample line of the text format, without
// timestamps, which AppendText doesn't write. Duplicate label names are
// rejected.
func parseSample(line string) (Sample, error) {
	var s Sample
	sample := line
	i := strings.IndexAny(line, "{ ")
	if i <= 0 {
		return s, syntaxError(sample)
	}
	s.Name, line = line[:i], line[i:]
	if rest, ok := strings.CutPrefix(line, "{"); ok {
		s.Labels = notch.Labels{}
		for {
			if rest, ok = strings.CutPrefix(rest, "}"); ok {
				break
			}
			name, value, ok := strings.Cut(rest, `="`)
			if !ok || name == "" || strings.ContainsAny(name, `,}" `) {
				return s, syntaxError(sample)
			}
			if _, dup := s.Labels[name]; dup {
				return s, syntaxError(sample)
			}
			v, after, ok := unquote(value)
			if !ok {
				return s, syntaxError(sample)
			}
			s.Labels[name] = v
			if r, ok := strings.CutPrefix(after, ","); ok {
				after = r
			} else if !strings.HasPrefix(after, "}") {
				return s, syntaxError(sample)
			}
			rest = after
		}
		line = rest
	}
	value, ok := strings.CutPrefix(line, " ")
	if !ok {
		return s, syntaxError(sample)
	}
	v, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return s, syntaxError(sample)
	}
	s.Value = v
	return s, nil
}

// unquote returns the label value at the start of s, up to its closing
// quote, unescaped, and the rest of s after the quote.
func unquote(s string) (value, rest string, ok bool) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"':
			return b.String(), s[i+1:], true
		case '\\':
			if i++; i == len(s) {
				return "", "", false
			}
			switch s[i] {
			case '\\':
				b.WriteByte('\\')
			case '"':
				b.WriteByte('"')
			case 'n':
				b.WriteByte('\n')
			default:
				return "", "", false
			}
		default:
			b.WriteByte(c)
		}
	}
	return "", "", false
}

func syntaxError(line string) error {
	return fmt.Errorf("notchtest: can't parse sample %q", line)
}

// appendSeries appends name and labels, sorted by name, as the text format
// writes them.
func appendSeries(b []byte, name string, labels notch.Labels) []byte {
	b = append(b, name...)
	if len(labels) == 0 {
		return b
	}
	b = append(b, '{')
	for i, k := range slices.Sorted(maps.Keys(labels)) {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, k...)
		b = append(b, `="`...)
		for i := range len(labels[k]) {
			switch c := labels[k][i]; c {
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
		b = append(b, '"')
	}
	return append(b, '}')
}

// maxDiffCells caps the table of a longest common subsequence that diff
// fills, in cells: 4 MiB.
const maxDiffCells = 1 << 20

// diff returns the lines of want and got, marked - if they're only in want,
// + if they're only in got, and indented if they're in both. Between their
// common prefix and suffix, it follows a longest common subsequence of the
// lines, or, where its table would have more than maxDiffCells cells,
// marks all of the lines want has there -, then those got has +.
func diff(want, got []string) string {
	pre := 0
	for pre < len(want) && pre < len(got) && want[pre] == got[pre] {
		pre++
	}
	suf := 0
	for suf < len(want)-pre && suf < len(got)-pre && want[len(want)-1-suf] == got[len(got)-1-suf] {
		suf++
	}
	var b strings.Builder
	writeLines(&b, "  ", want[:pre])
	w, g := want[pre:len(want)-suf], got[pre:len(got)-suf]
	if len(g)+1 <= maxDiffCells/(len(w)+1) {
		lcsDiff(&b, w, g)
	} else {
		writeLines(&b, "- ", w)
		writeLines(&b, "+ ", g)
	}
	writeLines(&b, "  ", want[len(want)-suf:])
	return b.String()
}

// writeLines writes each line to b after mark.
func writeLines(b *strings.Builder, mark string, lines []string) {
	for _, s := range lines {
		b.WriteString(mark)
		b.WriteString(s)
		b.WriteByte('\n')
	}
}

// lcsDiff writes the diff of want and got to b from a longest common
// subsequence, with lines only in want before those only in got where
// either order would do.
func lcsDiff(b *strings.Builder, want, got []string) {
	n, m := len(want), len(got)
	// lcs[i*(m+1)+j] is the length of a longest common subsequence of
	// want[i:] and got[j:].
	lcs := make([]int32, (n+1)*(m+1))
	at := func(i, j int) int32 { return lcs[i*(m+1)+j] }
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if want[i] == got[j] {
				lcs[i*(m+1)+j] = at(i+1, j+1) + 1
			} else {
				lcs[i*(m+1)+j] = max(at(i+1, j), at(i, j+1))
			}
		}
	}
	i, j := 0, 0
	for i < n && j < m {
		switch {
		case want[i] == got[j]:
			b.WriteString("  ")
			b.WriteString(want[i])
			b.WriteByte('\n')
			i++
			j++
		case at(i+1, j) >= at(i, j+1):
			b.WriteString("- ")
			b.WriteString(want[i])
			b.WriteByte('\n')
			i++
		default:
			b.WriteString("+ ")
			b.WriteString(got[j])
			b.WriteByte('\n')
			j++
		}
	}
	writeLines(b, "- ", want[i:])
	writeLines(b, "+ ", got[j:])
}
