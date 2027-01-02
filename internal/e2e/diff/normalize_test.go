// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package diff

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

// render returns fams in a canonical form: a line per family, with its
// name, type and help, then a line per series, with its label set and
// values, families sorted by name and series by their lines. It leaves out
// timestamps, created timestamps, exemplars and how native buckets are
// split into spans, and compares floats exactly, with every NaN alike.
func render(fams []*dto.MetricFamily) string {
	fams = slices.SortedFunc(slices.Values(fams), func(a, b *dto.MetricFamily) int {
		return cmp.Compare(a.GetName(), b.GetName())
	})
	var b strings.Builder
	for _, mf := range fams {
		fmt.Fprintf(&b, "%s %s help=%q", mf.GetName(), mf.GetType(), mf.GetHelp())
		if mf.Unit != nil {
			fmt.Fprintf(&b, " unit=%q", mf.GetUnit())
		}
		b.WriteByte('\n')
		series := make([]string, 0, len(mf.GetMetric()))
		for _, m := range mf.GetMetric() {
			series = append(series, renderMetric(m))
		}
		// Exception seriesOrder.
		slices.Sort(series)
		for _, s := range series {
			b.WriteString("  ")
			b.WriteString(s)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func renderMetric(m *dto.Metric) string {
	var b strings.Builder
	// Exception labelOrder.
	labels := slices.SortedFunc(slices.Values(m.GetLabel()), func(x, y *dto.LabelPair) int {
		return cmp.Or(cmp.Compare(x.GetName(), y.GetName()), cmp.Compare(x.GetValue(), y.GetValue()))
	})
	b.WriteByte('{')
	for i, l := range labels {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s=%q", l.GetName(), l.GetValue())
	}
	b.WriteByte('}')
	if m.Counter != nil {
		b.WriteString(" counter=")
		b.WriteString(formatFloat(m.Counter.GetValue()))
	}
	if m.Gauge != nil {
		b.WriteString(" gauge=")
		b.WriteString(formatFloat(m.Gauge.GetValue()))
	}
	if m.Untyped != nil {
		b.WriteString(" untyped=")
		b.WriteString(formatFloat(m.Untyped.GetValue()))
	}
	if m.Summary != nil {
		b.WriteString(" summary")
	}
	if h := m.Histogram; h != nil {
		renderHistogram(&b, h)
	}
	return b.String()
}

func renderHistogram(b *strings.Builder, h *dto.Histogram) {
	b.WriteString(" histogram")
	if h.SampleCount != nil {
		fmt.Fprintf(b, " count=%d", h.GetSampleCount())
	}
	if h.SampleCountFloat != nil {
		fmt.Fprintf(b, " count_float=%s", formatFloat(h.GetSampleCountFloat()))
	}
	if h.SampleSum != nil {
		fmt.Fprintf(b, " sum=%s", formatFloat(h.GetSampleSum()))
	}
	buckets := h.GetBucket()
	// Exception infBucket.
	if n := len(buckets); n > 0 {
		last := buckets[n-1]
		if math.IsInf(last.GetUpperBound(), 1) && last.GetCumulativeCount() == h.GetSampleCount() &&
			last.GetCumulativeCountFloat() == h.GetSampleCountFloat() {
			buckets = buckets[:n-1]
		}
	}
	b.WriteString(" buckets=[")
	for i, bk := range buckets {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(b, "%s:%d", formatFloat(bk.GetUpperBound()), bk.GetCumulativeCount())
		if bk.CumulativeCountFloat != nil {
			fmt.Fprintf(b, "/%s", formatFloat(bk.GetCumulativeCountFloat()))
		}
	}
	b.WriteByte(']')
	if h.Schema == nil && h.ZeroThreshold == nil && h.ZeroCount == nil && h.ZeroCountFloat == nil &&
		len(h.PositiveSpan)+len(h.NegativeSpan)+len(h.PositiveDelta)+len(h.NegativeDelta) == 0 &&
		len(h.PositiveCount)+len(h.NegativeCount) == 0 {
		return
	}
	b.WriteString(" native")
	if h.Schema != nil {
		fmt.Fprintf(b, " schema=%d", h.GetSchema())
	}
	if h.ZeroThreshold != nil {
		fmt.Fprintf(b, " zero_threshold=%s", formatFloat(h.GetZeroThreshold()))
	}
	if h.ZeroCount != nil {
		fmt.Fprintf(b, " zero_count=%d", h.GetZeroCount())
	}
	if h.ZeroCountFloat != nil {
		fmt.Fprintf(b, " zero_count_float=%s", formatFloat(h.GetZeroCountFloat()))
	}
	fmt.Fprintf(b, " negative=%s positive=%s",
		expandBuckets(h.GetNegativeSpan(), h.GetNegativeDelta(), len(h.GetNegativeCount())),
		expandBuckets(h.GetPositiveSpan(), h.GetPositiveDelta(), len(h.GetPositiveCount())))
}

// expandBuckets returns the native buckets of spans and deltas as a list
// of their absolute indexes and counts, without the empty ones the spans
// cover, so how the buckets are split into spans doesn't matter.
func expandBuckets(spans []*dto.BucketSpan, deltas []int64, floats int) string {
	if floats > 0 {
		return fmt.Sprintf("<%d float counts>", floats)
	}
	total := 0
	for _, s := range spans {
		total += int(s.GetLength())
	}
	if total != len(deltas) {
		return fmt.Sprintf("<spans of %d buckets with %d deltas>", total, len(deltas))
	}
	var b strings.Builder
	b.WriteByte('[')
	var idx int32
	var count int64
	d := 0
	for _, s := range spans {
		idx += s.GetOffset()
		for range s.GetLength() {
			count += deltas[d]
			d++
			if count != 0 {
				if b.Len() > 1 {
					b.WriteByte(' ')
				}
				fmt.Fprintf(&b, "%d:%d", idx, count)
			}
			idx++
		}
	}
	b.WriteByte(']')
	return b.String()
}

// textView returns copies of fams without what the text format can't
// carry, as notch's text scrape is compared with them.
func textView(fams []*dto.MetricFamily) []*dto.MetricFamily {
	out := make([]*dto.MetricFamily, len(fams))
	for i, mf := range fams {
		mf = proto.Clone(mf).(*dto.MetricFamily)
		// Exceptions textHelpBlanks and textHelpTrailingCR.
		if h := mf.GetHelp(); h != strings.TrimRight(strings.TrimLeft(h, " \t"), "\r") {
			mf.Help = proto.String(strings.TrimRight(strings.TrimLeft(h, " \t"), "\r"))
		}
		for _, m := range mf.GetMetric() {
			if h := m.Histogram; h != nil {
				// Exception textNative.
				h.Schema, h.ZeroThreshold, h.ZeroCount, h.ZeroCountFloat = nil, nil, nil, nil
				h.NegativeSpan, h.NegativeDelta, h.NegativeCount = nil, nil, nil
				h.PositiveSpan, h.PositiveDelta, h.PositiveCount = nil, nil, nil
			}
		}
		out[i] = mf
	}
	return out
}

// om2View returns copies of fams adjusted for OpenMetrics 2.0 help trimming.
func om2View(fams []*dto.MetricFamily) []*dto.MetricFamily {
	out := make([]*dto.MetricFamily, len(fams))
	for i, mf := range fams {
		mf = proto.Clone(mf).(*dto.MetricFamily)
		// Exception textHelpTrailingCR.
		if h := mf.GetHelp(); h != strings.TrimRight(h, "\r") {
			mf.Help = proto.String(strings.TrimRight(h, "\r"))
		}
		out[i] = mf
	}
	return out
}

// lineDiff returns the lines only in want, marked -, and only in got,
// marked +, in order, with the lines both have between them unmarked.
func lineDiff(want, got string) string {
	a := strings.Split(strings.TrimSuffix(want, "\n"), "\n")
	b := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	// lcs[i][j] is the length of the longest common subsequence of a[i:]
	// and b[j:].
	lcs := make([][]int, len(a)+1)
	for i := range lcs {
		lcs[i] = make([]int, len(b)+1)
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := len(b) - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	var out strings.Builder
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case i < len(a) && j < len(b) && a[i] == b[j]:
			out.WriteString("  ")
			out.WriteString(a[i])
			out.WriteByte('\n')
			i++
			j++
		case j == len(b) || i < len(a) && lcs[i+1][j] >= lcs[i][j+1]:
			out.WriteString("- ")
			out.WriteString(a[i])
			out.WriteByte('\n')
			i++
		default:
			out.WriteString("+ ")
			out.WriteString(b[j])
			out.WriteByte('\n')
			j++
		}
	}
	return out.String()
}
