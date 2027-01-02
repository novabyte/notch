// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"io"
	"iter"
	"math"
	"slices"
	"strconv"
	"sync"
	"unsafe"
)

// TextContentType is the media type of the Prometheus text format that
// AppendText writes.
const TextContentType = "text/plain; version=0.0.4; charset=utf-8"

// maxPooledBuffer is the largest scrape buffer kept in the shared pool. A
// registry keeps one larger buffer of its own (see scrapeBuffer).
const maxPooledBuffer = 16 << 20

var bufferPool = sync.Pool{New: func() any { return new([]byte) }}

func getBuffer() *[]byte {
	return bufferPool.Get().(*[]byte)
}

func putBuffer(p *[]byte, b []byte) {
	if cap(b) > maxPooledBuffer {
		return
	}
	*p = b[:0]
	bufferPool.Put(p)
}

// maxBigOversizeRatio is the cap/size threshold above which a retained large
// buffer starts counting consecutive oversized scrapes before shrinking.
const (
	maxBigOversizeRatio = 4
	bigShrinkScrapes    = 4
	staleFormatScrapes  = 8
)

// scrapeBuffer returns a buffer for a scrape of r in the format fm: the
// registry's large buffer if the last output was too large for a pooled
// buffer (see grow) and no other scrape holds it, or a pooled one.
func (r *Registry) scrapeBuffer(fm Format) *[]byte {
	if pastPool(r.sizes[fm].Load()) {
		if p := r.big.Swap(nil); p != nil {
			return p
		}
	}
	return getBuffer()
}

// putScrapeBuffer puts back p, a buffer scrapeBuffer returned for the
// format fm, which now holds b: as the registry's large buffer if b is too
// large for the pool and the last output still needs it (and isn't vastly
// oversized for several consecutive scrapes), so the next large scrape
// doesn't allocate one, and in the pool otherwise.
func (r *Registry) putScrapeBuffer(fm Format, p *[]byte, b []byte) {
	switch {
	case p == nil:
		// A scrape that wrote nothing took no buffer.
		return
	case cap(b) > maxPooledBuffer && pastPool(r.sizes[fm].Load()):
		size := r.sizes[fm].Load()
		if size > 0 && int64(cap(b)) > size*maxBigOversizeRatio {
			if r.bigShrinkStreak.Add(1) >= bigShrinkScrapes {
				r.bigShrinkStreak.Store(0)
				return
			}
		} else {
			r.bigShrinkStreak.Store(0)
		}
		*p = b[:0]
		r.big.Store(p)
		return
	}
	putBuffer(p, b)
}

// pastPool reports whether a scrape after one with an output of n bytes
// grows its buffer past what the pool keeps.
func pastPool(n int64) bool {
	return n+n/8 > maxPooledBuffer
}

// recordScrapeSize updates the last output size for fm, ages out formats
// that haven't been scraped recently, and drops the retained large buffer
// once no active format exceeds what the shared pool keeps.
func (r *Registry) recordScrapeSize(fm Format, size int64) {
	seq := r.scrapeSeq.Add(1)
	r.sizes[fm].Store(size)
	r.sizeScrapes[fm].Store(seq)
	if !pastPool(size) {
		r.releaseBig(seq)
	}
}

// releaseBig drops the registry's retained large buffer once no recently
// scraped format's last output exceeds what the shared pool keeps.
func (r *Registry) releaseBig(seq uint64) {
	keep := false
	for f := range numFormats {
		sz := r.sizes[f].Load()
		if sz == 0 {
			continue
		}
		if last := r.sizeScrapes[f].Load(); last > 0 && seq-last >= staleFormatScrapes {
			r.sizes[f].Store(0)
			continue
		}
		if pastPool(sz) {
			keep = true
		}
	}
	if !keep && r.big.Load() != nil {
		r.bigShrinkStreak.Store(0)
		r.big.Store(nil)
	}
}

// AppendText runs the OnCollect functions, then appends every metric
// family with at least one series to b in the Prometheus text format
// (version 0.0.4), and returns the extended buffer. Families are sorted by
// name and series by labels. A Registry isn't an encoding.TextAppender, so
// packages that format values, such as log/slog and encoding/json, don't
// scrape it when they're given one.
//
// With a buffer large enough for the output, AppendText doesn't allocate,
// with these exceptions: an OnCollect function, a CounterFunc or a
// GaugeFunc may allocate; a family whose series were added or removed
// since the last scrape may grow the list of its series it keeps sorted
// between scrapes, and a scrape during a collector's registration the list
// of the series it shows; and a family with an idle timeout allocates the
// weak pointers to the series it drops. A buffer with less room than the
// last scrape's output is grown once, to a little more than that.
//
// Scrapes are serialized. Families with an idle timeout drop their idle
// series during the scrape. Each series is read once, but not at the same
// instant as the others (see Histogram).
//
// In a registry with WithUTF8Names, names that aren't classic are escaped
// with underscores, since the text format 0.0.4 can't hold them.
func (r *Registry) AppendText(b []byte) []byte {
	return r.appendTextEscaped(b, escapeUnderscores)
}

// appendTextEscaped is AppendText with the names that aren't classic
// written in the escaping scheme esc.
func (r *Registry) appendTextEscaped(b []byte, esc escaping) []byte {
	b, _ = r.appendExposition(context.Background(), nil, b, nil, FormatText, esc, false)
	return b
}

// WriteTo writes the output of AppendText to w, using a pooled buffer, or,
// for an output too large for the pool, a buffer the registry keeps for
// its next large scrape.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	lb := lazyBuffer{r: r, fm: FormatText}
	b, _ := r.appendExposition(context.Background(), nil, nil, &lb, FormatText, escapeUnderscores, false)
	n, err := w.Write(b)
	if err == nil && n < len(b) {
		err = io.ErrShortWrite
	}
	r.putScrapeBuffer(FormatText, lb.p, b)
	return int64(n), err
}

// lazyBuffer gets a buffer for a scrape in the format fm from scrapeBuffer
// once the scrape holds the registry's slot, so requests waiting for their
// turn don't hold buffers.
type lazyBuffer struct {
	r  *Registry
	fm Format
	p  *[]byte
}

// take returns b, or a buffer from scrapeBuffer the first time it's
// called on a non-nil lb.
func (lb *lazyBuffer) take(b []byte) []byte {
	if lb == nil || lb.p != nil {
		return b
	}
	lb.p = lb.r.scrapeBuffer(lb.fm)
	return (*lb.p)[:0]
}

// grow returns b with room for a little more than the last output of r in
// the format fm, if it has less, so a large scrape grows its buffer once
// rather than many times.
func (r *Registry) grow(b []byte, fm Format) []byte {
	if last := int(r.sizes[fm].Load()); cap(b)-len(b) < last {
		b = slices.Grow(b, last+last/8)
	}
	return b
}

// encodeScrape runs scrapeFamilies for format fm, managing lazy buffer
// acquisition, pre-growth, size tracking, big-buffer release, and clearing
// r.series.LabelValues on every exit path.
func (r *Registry) encodeScrape(ctx context.Context, stop func() bool, b []byte, lb *lazyBuffer, fm Format, encode func(b []byte, f *family, list []*series) []byte) ([]byte, bool) {
	start := -1
	ls := &r.series
	ok := r.scrapeFamilies(ctx, stop, nil, func(f *family, list []*series) {
		if start < 0 {
			b = r.grow(lb.take(b), fm)
			start = len(b)
		}
		b = encode(b, f, list)
		ls.LabelValues = nil
	})
	if !ok {
		return b, false
	}
	var size int64
	if start >= 0 {
		size = int64(len(b) - start)
	}
	r.recordScrapeSize(fm, size)
	return b, true
}

// appendExposition runs the OnCollect functions, then appends every metric
// family with at least one series to b in the format fm: the text format,
// OpenMetrics 1.0 with # EOF, and with _created samples if created is set,
// or OpenMetrics 2.0 with # EOF. Names that aren't classic, in a registry
// with UTF-8 names, are written in the escaping scheme esc. It's AppendText
// in any of these formats: families are sorted by name, series by labels,
// and with a buffer large enough it doesn't allocate, with the same
// exceptions. It reports whether it scraped: if ctx is done before the
// scrape starts or stop reports true during it, it returns b and false.
// With lb, it appends to the buffer lb takes instead, once the scrape starts.
func (r *Registry) appendExposition(ctx context.Context, stop func() bool, b []byte, lb *lazyBuffer, fm Format, esc escaping, created bool) ([]byte, bool) {
	b, ok := r.encodeScrape(ctx, stop, b, lb, fm, func(b []byte, f *family, list []*series) []byte {
		n := f.names(esc)
		w := newSeriesWriter(f, n, fm, created)
		b = append(b, n.header(fm)...)
		if n.labelNames == nil {
			for _, s := range list {
				b = w.appendSeries(b, s, s.labels)
			}
		} else {
			for _, s := range list {
				r.labelBuf = appendRenamedLabels(r.labelBuf[:0], s.labels, f.keys(), n.labelNames)
				r.maxLabelBuf = max(r.maxLabelBuf, len(r.labelBuf))
				// labelBuf doesn't change while the string is in use.
				labels := unsafe.String(unsafe.SliceData(r.labelBuf), len(r.labelBuf))
				b = w.appendSeries(b, s, labels)
			}
		}
		return b
	})
	if !ok {
		return b, false
	}
	if fm != FormatText {
		b = append(lb.take(b), "# EOF\n"...)
	}
	return b, true
}

// appendTextFamilies appends the Prometheus text exposition of r to dst
// for the families whose raw names are keys in found (or every family if
// found is nil), marking each emitted family as true in found.
func (r *Registry) appendTextFamilies(dst []byte, found map[string]bool) []byte {
	r.scrapeFamilies(context.Background(), nil, nil, func(f *family, list []*series) {
		if found != nil {
			if _, ok := found[f.name]; !ok {
				return
			}
			found[f.name] = true
		}
		n := f.names(escapeUnderscores)
		w := newSeriesWriter(f, n, FormatText, false)
		dst = append(dst, n.header(FormatText)...)
		if n.labelNames == nil {
			for _, s := range list {
				dst = w.appendSeries(dst, s, s.labels)
			}
		} else {
			for _, s := range list {
				r.labelBuf = appendRenamedLabels(r.labelBuf[:0], s.labels, f.keys(), n.labelNames)
				r.maxLabelBuf = max(r.maxLabelBuf, len(r.labelBuf))
				labels := unsafe.String(unsafe.SliceData(r.labelBuf), len(r.labelBuf))
				dst = w.appendSeries(dst, s, labels)
			}
		}
	})
	return dst
}

// seriesWriter writes the series of a family f in the format fm (see
// appendExposition), with the names n. Its flags are the family's, so
// series aren't checked for them one by one.
type seriesWriter struct {
	f  *family
	n  *nameSet
	fm Format
	// suffix is set if the family's samples, but for histograms', have
	// more after their value in OpenMetrics: a start time or an exemplar.
	suffix bool
	// created is set if the family's series have a _created sample, and
	// start if a counter's have their start time after their value in
	// OpenMetrics 2.0 (a histogram's goes after its composite value).
	created, start bool
}

// newSeriesWriter returns the seriesWriter of f, with the names n, in the
// format fm, with _created samples in OpenMetrics 1.0 if created is set:
// for the series with a start time (see family.hasStart).
func newSeriesWriter(f *family, n *nameSet, fm Format, created bool) seriesWriter {
	start := f.hasStart()
	om2Start := fm == FormatOpenMetrics2 && start && f.kind != kindHistogram
	return seriesWriter{
		f:       f,
		n:       n,
		fm:      fm,
		suffix:  fm != FormatText && f.kind != kindHistogram && (f.exemplars || om2Start),
		created: created && fm == FormatOpenMetrics && start,
		start:   om2Start,
	}
}

// appendSeries appends s with the rendered label pairs labels.
func (w *seriesWriter) appendSeries(b []byte, s *series, labels string) []byte {
	f, n := w.f, w.n
	if f.kind == kindHistogram && w.fm != FormatOpenMetrics2 {
		return w.appendHistogram(b, s, labels)
	}
	// Here and for buckets, appendSample is inlined, where
	// n.appendSample isn't.
	if n.quoted {
		b = appendQuotedSample(b, n.name, "", labels, "")
	} else {
		b = appendSample(b, n.name, "", labels, "")
	}
	switch f.kind {
	case kindCounter:
		b = strconv.AppendUint(b, s.counter().Value(), 10)
	case kindIntGauge:
		b = strconv.AppendInt(b, s.intGauge().Value(), 10)
	case kindHistogram:
		b = f.appendOpenMetrics2Histogram(b, s)
	default:
		b = appendNumber(b, f.floatValue(s), w.fm != FormatText)
	}
	if !w.suffix && !w.created {
		return append(b, '\n')
	}
	if w.suffix {
		b = w.appendSuffix(b, s)
	}
	b = append(b, '\n')
	if w.created {
		b = n.appendSample(b, n.omName, "_created", labels, "")
		b = f.reg.appendCreated(b, s.created)
		b = append(b, '\n')
	}
	return b
}

// appendSuffix appends what follows the value of s, a series of a counter
// family, in OpenMetrics: its start time in 2.0, and its exemplar.
func (w *seriesWriter) appendSuffix(b []byte, s *series) []byte {
	f := w.f
	if w.start {
		b = f.appendStart(b, s.created)
	}
	if f.exemplars {
		b = f.appendOpenMetricsExemplar(b, s, 0, w.fm == FormatOpenMetrics)
	}
	return b
}

// appendHistogram appends s, a series of a histogram, with the rendered
// label pairs labels, in the text format or OpenMetrics 1.0: its
// cumulative buckets, with their exemplars in OpenMetrics, then its sum
// and count, and its _created sample. The count is the +Inf bucket, so the
// two always agree even while observations are recorded concurrently.
func (w *seriesWriter) appendHistogram(b []byte, s *series, labels string) []byte {
	f, n := w.f, w.n
	om := w.fm == FormatOpenMetrics
	les := f.textLes()
	if om {
		les = f.omLes()
	}
	// The registry's series is only touched under the scrape's slot.
	ls := &f.reg.series
	ls.Counts = s.appendCounts(ls.Counts[:0])
	var total uint64
	for i, count := range cumulative(ls.Counts) {
		total = count
		le := les[i]
		if n.quoted {
			b = appendQuotedSample(b, n.name, "_bucket", labels, le)
		} else {
			// appendSample, knowing there's an le label.
			b = append(b, n.name...)
			b = append(b, "_bucket{"...)
			if labels != "" {
				b = append(b, labels...)
				b = append(b, ',')
			}
			b = append(b, le...)
			b = append(b, "} "...)
		}
		b = strconv.AppendUint(b, count, 10)
		if om && f.exemplars {
			b = f.appendOpenMetricsExemplar(b, s, i, true)
		}
		b = append(b, '\n')
	}
	b = n.appendSample(b, n.name, "_sum", labels, "")
	b = appendNumber(b, s.histSum(), om)
	b = append(b, '\n')
	b = n.appendSample(b, n.name, "_count", labels, "")
	b = strconv.AppendUint(b, total, 10)
	b = append(b, '\n')
	if w.created {
		b = n.appendSample(b, n.name, "_created", labels, "")
		b = f.reg.appendCreated(b, s.created)
		b = append(b, '\n')
	}
	return b
}

// cumulative returns the cumulative counts of the histogram buckets whose
// counts are counts: the index of each bucket, and the count of it and the
// buckets before it.
func cumulative(counts []uint64) iter.Seq2[int, uint64] {
	return func(yield func(int, uint64) bool) {
		var sum uint64
		for i, n := range counts {
			sum += n
			if !yield(i, sum) {
				return
			}
		}
	}
}

// floatValue returns the value of s, a series of f whose value is a
// float64.
func (f *family) floatValue(s *series) float64 {
	switch f.kind {
	case kindFloatCounter:
		return s.floatCounter().Value()
	case kindGauge:
		return s.gauge().Value()
	}
	return math.Float64frombits(s.bits.Load())
}

// appendNumber appends v in the text format's float syntax, or in
// OpenMetrics' canonical form if om is set.
func appendNumber(b []byte, v float64, om bool) []byte {
	if om {
		return appendOpenMetricsFloat(b, v)
	}
	return appendFloat(b, v)
}

// appendSample appends a sample's metric name, name and suffix, its label
// set, and the space before its value, with the name quoted in the braces
// if n is quoted. extra is a rendered label pair appended to labels.
func (n *nameSet) appendSample(b []byte, name, suffix, labels, extra string) []byte {
	if n.quoted {
		return appendQuotedSample(b, name, suffix, labels, extra)
	}
	return appendSample(b, name, suffix, labels, extra)
}

// appendSample appends a sample's unquoted metric name, name and suffix,
// its label set, and the space before its value. extra is a rendered
// label pair appended to labels.
func appendSample(b []byte, name, suffix, labels, extra string) []byte {
	b = append(b, name...)
	b = append(b, suffix...)
	if labels != "" || extra != "" {
		b = append(b, '{')
		b = append(b, labels...)
		if labels != "" && extra != "" {
			b = append(b, ',')
		}
		b = append(b, extra...)
		b = append(b, '}')
	}
	return append(b, ' ')
}

// appendQuotedSample is appendSample with the name quoted in the braces. It
// isn't inlined, so the writers of classic names stay small.
//
//go:noinline
func appendQuotedSample(b []byte, name, suffix, labels, extra string) []byte {
	b = append(b, `{"`...)
	b = append(b, name...)
	b = append(b, suffix...)
	b = append(b, '"')
	if labels != "" {
		b = append(b, ',')
		b = append(b, labels...)
	}
	if extra != "" {
		b = append(b, ',')
		b = append(b, extra...)
	}
	return append(b, "} "...)
}
