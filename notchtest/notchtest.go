// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notchtest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/novabyte/notch"
)

// A Sample is a line of a registry's text format output: a sample's name,
// labels and value.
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

// Samples scrapes reg and returns the samples of the families named, or of
// every family if none is, in the order AppendText writes them: families
// sorted by name, and their series sorted by labels. A family is named as
// in its # TYPE line, such as requests_total for a counter and
// latency_seconds for a histogram. It returns an error if a family named
// isn't in the output, which is also the case for a family without series:
// AppendText doesn't write one.
func Samples(reg *notch.Registry, families ...string) ([]Sample, error) {
	lines, err := scrape(reg, families)
	if err != nil {
		return nil, err
	}
	var samples []Sample
	for _, line := range lines {
		if strings.HasPrefix(line, "#") {
			continue
		}
		s, err := parseSample(line)
		if err != nil {
			return nil, err
		}
		samples = append(samples, s)
	}
	return samples, nil
}

// maxListed caps the samples an error of Value lists.
const maxListed = 10

// Value scrapes reg and returns the value of the sample with the given name
// and labels, which must be all of the sample's labels, constant ones
// included. It returns an error if there's no such sample, such as for a
// series that was never created or was deleted, or for labels without a
// scope's constant ones; the error lists samples that have the name.
func Value(reg *notch.Registry, name string, labels notch.Labels) (float64, error) {
	samples, err := Samples(reg)
	if err != nil {
		return 0, err
	}
	written := escape(name, false)
	want := make(notch.Labels, len(labels))
	for k, v := range labels {
		want[escape(k, true)] = v
	}
	var same []Sample
	for _, s := range samples {
		if s.Name != written {
			continue
		}
		// Label names that escape alike match no sample.
		if len(want) == len(labels) && maps.Equal(s.Labels, want) {
			return s.Value, nil
		}
		same = append(same, s)
	}
	b := fmt.Appendf(nil, "notchtest: no sample %s", appendSeries(nil, name, labels))
	if len(same) == 0 {
		if len(labels) > 0 {
			b = fmt.Appendf(b, ", and none named %s", written)
		}
		return 0, errors.New(string(b))
	}
	b = fmt.Appendf(b, "; samples named %s:", written)
	for _, s := range same[:min(len(same), maxListed)] {
		b = fmt.Appendf(b, "\n\t%s", s)
	}
	if len(same) > maxListed {
		b = fmt.Appendf(b, "\n\t... and %d more", len(same)-maxListed)
	}
	return 0, errors.New(string(b))
}

// Compare scrapes reg and compares the text format output of the families
// named, or of every family if none is, with want. Lines are compared
// without their leading and trailing white space, and blank lines are
// ignored, so want can be an indented raw string literal. Compare returns
// nil if the lines are the same, in the same order, and otherwise an error
// that shows how they differ, with lines only in want marked - and lines
// only in the output marked +. Where the two differ in too many lines to
// line them up, it marks every line between those they start and end with
// in common. As Samples does, it returns an error if a family named isn't
// in the output.
func Compare(reg *notch.Registry, want string, families ...string) error {
	got, err := scrape(reg, families)
	if err != nil {
		return err
	}
	var wantLines []string
	for line := range strings.Lines(want) {
		if line = strings.TrimSpace(line); line != "" {
			wantLines = append(wantLines, line)
		}
	}
	if slices.Equal(got, wantLines) {
		return nil
	}
	return fmt.Errorf("notchtest: metrics differ (-want +got):\n%s", diff(wantLines, got))
}

// scrape returns the lines, trimmed, of reg's text format output in the
// families named, or in every family if none is, and an error if a family
// named isn't in the output.
func scrape(reg *notch.Registry, families []string) ([]string, error) {
	// found maps the names of the families as AppendText writes them to
	// whether the output has them.
	found := make(map[string]bool, len(families))
	for _, f := range families {
		found[escape(f, false)] = false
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
		if !found[escape(f, false)] {
			return nil, fmt.Errorf("notchtest: no family %q in the output (not registered, or without series)", f)
		}
	}
	return lines, nil
}

// escape returns name as AppendText writes it in a registry with UTF-8
// names: each character a classic metric name, or label name if label is
// set, can't have is replaced with an underscore. Classic names don't
// change.
func escape(name string, label bool) string {
	b := make([]byte, 0, len(name))
	for i, r := range name {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9' && i > 0 || r == ':' && !label {
			b = append(b, byte(r))
		} else {
			b = append(b, '_')
		}
	}
	return string(b)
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
// timestamps, which AppendText doesn't write.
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
	for i < n || j < m {
		switch {
		case i < n && j < m && want[i] == got[j]:
			writeLines(b, "  ", want[i:i+1])
			i++
			j++
		case j == m || (i < n && at(i+1, j) >= at(i, j+1)):
			writeLines(b, "- ", want[i:i+1])
			i++
		default:
			writeLines(b, "+ ", got[j:j+1])
			j++
		}
	}
}
