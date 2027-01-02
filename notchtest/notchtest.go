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

// A NativeHistogram holds the exponential buckets of a histogram series
// recorded with notch.WithNativeBuckets.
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
	want := makeWant(names)
	v := &familyCollector{epoch: epoch, want: want}
	link.Collect(context.Background(), reg, v, new(link.Family), new(link.Series))
	if err := checkFound(names, want); err != nil {
		return nil, err
	}
	return v.families, nil
}

func makeWant(names []string) map[string]bool {
	if len(names) == 0 {
		return nil
	}
	want := make(map[string]bool, len(names))
	for _, n := range names {
		want[n] = false
	}
	return want
}

func checkFound(names []string, found map[string]bool) error {
	for _, n := range names {
		if !found[n] {
			return fmt.Errorf("notchtest: no family %q in the output (not registered, or without series)", n)
		}
	}
	return nil
}

type familyCollector struct {
	epoch      time.Time
	want       map[string]bool
	cur        *Family
	curKind    link.Kind
	curNative  bool
	curNoStart bool
	families   []Family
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
	if c.want != nil {
		if _, ok := c.want[f.Name]; !ok {
			return
		}
	}
	c.curKind = f.Kind
	c.curNative = f.Native
	c.curNoStart = f.NoStart || f.Func
	c.families = append(c.families, Family{
		Name:       f.Name,
		Help:       f.Help,
		Unit:       f.Unit,
		Kind:       kindString(f.Kind),
		LabelNames: slices.Clone(f.LabelNames),
		Bounds:     slices.Clone(f.Bounds),
	})
	c.cur = &c.families[len(c.families)-1]
}

func (c *familyCollector) Series(s *link.Series) {
	if c.cur == nil {
		return
	}
	if c.want != nil {
		c.want[c.cur.Name] = true
	}
	ser := Series{
		Labels: buildLabels(c.cur.LabelNames, s.LabelValues),
	}
	if !c.curNoStart && (c.curKind == link.Counter || c.curKind == link.FloatCounter || c.curKind == link.Histogram) {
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
		if c.curNative {
			ser.Native = &NativeHistogram{
				Schema:        s.Schema,
				ZeroThreshold: s.ZeroThreshold,
				ZeroCount:     s.ZeroCount,
				Positive:      copyBuckets(s.Positive),
				Negative:      copyBuckets(s.Negative),
			}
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

func copyBuckets(bs []link.Bucket) []Bucket {
	if len(bs) == 0 {
		return nil
	}
	out := make([]Bucket, len(bs))
	for i, b := range bs {
		out[i] = Bucket{Key: b.Key, Count: b.Count}
	}
	return out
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

func withLabel(base notch.Labels, k, v string) notch.Labels {
	m := make(notch.Labels, len(base)+1)
	maps.Copy(m, base)
	m[k] = v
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
	fams, err := Families(reg, families...)
	if err != nil {
		return nil, err
	}
	var out []Sample
	for _, f := range fams {
		for _, s := range f.Series {
			if f.Kind != "histogram" {
				out = append(out, Sample{Name: f.Name, Labels: s.Labels, Value: s.Value})
				continue
			}
			if len(s.Counts) > 0 {
				var cum uint64
				for i, b := range f.Bounds {
					cum += s.Counts[i]
					out = append(out, Sample{
						Name:   f.Name + "_bucket",
						Labels: withLabel(s.Labels, "le", strconv.FormatFloat(b, 'g', -1, 64)),
						Value:  float64(cum),
					})
				}
				cum += s.Counts[len(f.Bounds)]
				out = append(out, Sample{
					Name:   f.Name + "_bucket",
					Labels: withLabel(s.Labels, "le", "+Inf"),
					Value:  float64(cum),
				})
			}
			out = append(out,
				Sample{Name: f.Name + "_sum", Labels: maps.Clone(s.Labels), Value: s.Sum},
				Sample{Name: f.Name + "_count", Labels: maps.Clone(s.Labels), Value: float64(s.Count)},
			)
		}
	}
	return out, nil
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
	samples, err := Samples(reg)
	if err != nil {
		return 0, err
	}
	var same []Sample
	var extra int
	for _, s := range samples {
		if s.Name != name {
			continue
		}
		if maps.Equal(s.Labels, labels) {
			return s.Value, nil
		}
		if len(same) < maxListed {
			same = append(same, s)
		} else {
			extra++
		}
	}
	b := fmt.Appendf(nil, "notchtest: no sample %s", appendSeries(nil, name, labels))
	if len(same) == 0 {
		if len(labels) > 0 {
			b = fmt.Appendf(b, ", and none named %s", name)
		}
		return 0, errors.New(string(b))
	}
	b = fmt.Appendf(b, "; samples named %s:", name)
	for _, s := range same {
		b = fmt.Appendf(b, "\n\t%s", s)
	}
	if extra > 0 {
		b = fmt.Appendf(b, "\n\t... and %d more", extra)
	}
	return 0, errors.New(string(b))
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
// line without changing its value token. Comment lines and label-free samples
// are returned unchanged; malformed lines return ("", false).
func normalizeSampleLine(line string) (string, bool) {
	if strings.HasPrefix(line, "#") {
		return line, true
	}
	i := strings.IndexAny(line, "{ ")
	if i <= 0 {
		return "", false
	}
	if line[i] == ' ' {
		return line, true
	}
	var pairs []string
	rest := line[i+1:]
	for !strings.HasPrefix(rest, "}") {
		eq := strings.Index(rest, `="`)
		if eq <= 0 || strings.ContainsAny(rest[:eq], `,}" =`) {
			return "", false
		}
		j := eq + 2
		for ; j < len(rest) && rest[j] != '"'; j++ {
			if rest[j] == '\\' {
				if j++; j == len(rest) || (rest[j] != '\\' && rest[j] != '"' && rest[j] != 'n') {
					return "", false
				}
			}
		}
		if j == len(rest) {
			return "", false
		}
		pairs = append(pairs, rest[:j+1])
		rest = rest[j+1:]
		if after, ok := strings.CutPrefix(rest, ","); ok {
			rest = after
		} else if !strings.HasPrefix(rest, "}") {
			return "", false
		}
	}
	if rest = rest[1:]; !strings.HasPrefix(rest, " ") {
		return "", false
	}
	if len(pairs) == 0 {
		return line[:i] + rest, true
	}
	labelKey := func(p string) string { return p[:strings.IndexByte(p, '=')] }
	slices.SortFunc(pairs, func(a, b string) int { return strings.Compare(labelKey(a), labelKey(b)) })
	for k := 1; k < len(pairs); k++ {
		if labelKey(pairs[k]) == labelKey(pairs[k-1]) {
			return "", false
		}
	}
	return line[:i] + "{" + strings.Join(pairs, ",") + "}" + rest, true
}

// scrape returns the lines, trimmed, of reg's text format output in the
// families named, or in every family if none is, and an error if a family
// named isn't in the output. Selection matches exact registered family names
// so UTF-8 names that escape to the same classic name never collide.
func scrape(reg *notch.Registry, families []string) ([]string, error) {
	if reg == nil {
		return nil, fmt.Errorf("%w: nil registry", notch.ErrInvalid)
	}
	found := makeWant(families)
	out := link.AppendTextFamilies(reg, nil, found)
	if err := checkFound(families, found); err != nil {
		return nil, err
	}
	var lines []string
	for line := range strings.Lines(string(out)) {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return lines, nil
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
			writeLines(b, "  ", want[i:i+1])
			i++
			j++
		case at(i+1, j) >= at(i, j+1):
			writeLines(b, "- ", want[i:i+1])
			i++
		default:
			writeLines(b, "+ ", got[j:j+1])
			j++
		}
	}
	writeLines(b, "- ", want[i:])
	writeLines(b, "+ ", got[j:])
}
