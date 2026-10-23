// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/novabyte/notch/internal/link"
)

// scrape returns what AppendText writes of r.
func scrape(r *Registry) string {
	b := r.AppendText(nil)
	return string(b)
}

// errOf returns the error of a constructor's results.
func errOf[T any](_ T, err error) error {
	return err
}

// collectUntil runs the garbage collector until done reports true, for up
// to 5 seconds, and reports whether it did.
func collectUntil(done func() bool) bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		runtime.GC()
		if done() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// headerWriter is an http.ResponseWriter that keeps only the header.
type headerWriter struct{ header http.Header }

func (w *headerWriter) Header() http.Header         { return w.header }
func (w *headerWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *headerWriter) WriteHeader(int)             {}

// mustPanic checks that fn panics, and returns the value it panicked with.
func mustPanic(t *testing.T, what string, fn func()) any {
	t.Helper()
	v := func() (v any) {
		defer func() { v = recover() }()
		fn()
		return nil
	}()
	if v == nil {
		t.Errorf("%s didn't panic", what)
	}
	return v
}

// textVisitor renders what link.Collect reads as the sample lines of the
// text format, so tests can compare it with AppendText, and records the
// creation time of each series by its sample name and labels.
type textVisitor struct {
	b       []byte
	fam     link.Family
	created map[string]time.Duration
}

func (v *textVisitor) Family(f *link.Family) {
	v.fam = *f
}

func (v *textVisitor) Series(s *link.Series) {
	f := &v.fam
	var b []byte
	for i, name := range f.LabelNames {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, name...)
		b = append(b, `="`...)
		b = appendLabelValue(b, s.LabelValues[i])
		b = append(b, '"')
	}
	labels := string(b)
	v.created[f.Name+"{"+labels+"}"] = s.Created
	switch f.Kind {
	case link.Counter:
		v.b = appendSample(v.b, f.Name, "", labels, "")
		v.b = strconv.AppendUint(v.b, s.Uint, 10)
	case link.FloatCounter, link.Gauge:
		v.b = appendSample(v.b, f.Name, "", labels, "")
		v.b = appendFloat(v.b, s.Float)
	case link.IntGauge:
		v.b = appendSample(v.b, f.Name, "", labels, "")
		v.b = strconv.AppendInt(v.b, s.Int, 10)
	case link.Histogram:
		var count uint64
		for i, n := range s.Counts {
			count += n
			le := `le="+Inf"`
			if i < len(f.Bounds) {
				le = `le="` + string(appendFloat(nil, f.Bounds[i])) + `"`
			}
			v.b = appendSample(v.b, f.Name, "_bucket", labels, le)
			v.b = strconv.AppendUint(v.b, count, 10)
			v.b = append(v.b, '\n')
		}
		v.b = appendSample(v.b, f.Name, "_sum", labels, "")
		v.b = appendFloat(v.b, s.Sum)
		v.b = append(v.b, '\n')
		v.b = appendSample(v.b, f.Name, "_count", labels, "")
		v.b = strconv.AppendUint(v.b, count, 10)
	}
	v.b = append(v.b, '\n')
}

// collectText reads r with link.Collect, rendered by a textVisitor.
func collectText(r *Registry) (string, map[string]time.Duration) {
	v := &textVisitor{created: make(map[string]time.Duration)}
	link.Collect(context.Background(), r, v, new(link.Family), new(link.Series))
	return string(v.b), v.created
}

// checkCollect checks that link.Collect reads the samples AppendText
// writes, and returns the creation times it read.
func checkCollect(t *testing.T, r *Registry) map[string]time.Duration {
	t.Helper()
	got, created := collectText(r)
	if want := samplesOnly(scrape(r)); got != want {
		t.Errorf("link.Collect read:\n%s\nAppendText wrote:\n%s", got, want)
	}
	return created
}

// samplesOnly drops the comment lines of a text format scrape.
func samplesOnly(out string) string {
	var b strings.Builder
	for line := range strings.Lines(out) {
		if !strings.HasPrefix(line, "#") {
			b.WriteString(line)
		}
	}
	return b.String()
}

// fakeClock replaces the registry's clock with one the test advances.
func fakeClock(r *Registry) *atomic.Int64 {
	var now atomic.Int64
	r.now = now.Load
	return &now
}

// detachedCount returns the number of detached series of f, and checks
// that the detached map has no hash without series.
func detachedCount(t *testing.T, f *family) int {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for h, ws := range f.detached {
		if len(ws) == 0 {
			t.Fatalf("hash %#x has no detached series", h)
		}
		n += len(ws)
	}
	return n
}

// soakSamples parses a scrape into its samples' values by series, the
// sample line up to its value.
func soakSamples(t *testing.T, out string) map[string]float64 {
	t.Helper()
	samples := make(map[string]float64)
	for line := range strings.Lines(out) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		v, err := strconv.ParseFloat(strings.TrimSpace(line[i+1:]), 64)
		if i < 0 || err != nil {
			t.Errorf("bad sample line %q", line)
			continue
		}
		if _, ok := samples[line[:i]]; ok {
			t.Errorf("series %s written twice in a scrape", line[:i])
		}
		samples[line[:i]] = v
	}
	return samples
}

// soakCheckFamily checks under the family's lock that the index, live and
// the detached map agree, that the map has no hash without series, and
// that no label values have two series.
func soakCheckFamily(t *testing.T, f *family) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	indexed, live := 0, int64(0)
	seen := make(map[string]bool)
	f.index.each(func(s *series) {
		indexed++
		if !s.is(flagOverflow) {
			live++
		}
		if s.is(flagDetached) {
			t.Errorf("%s{%s} is indexed and detached", f.name, s.labels)
		}
		if seen[s.labels] {
			t.Errorf("%s{%s} is indexed twice", f.name, s.labels)
		}
		seen[s.labels] = true
		if got := f.index.lookup(s.hash, nil, s.values); got != s {
			t.Errorf("lookup of indexed %s{%s} returned %p, not %p", f.name, s.labels, got, s)
		}
	})
	if indexed != f.index.n {
		t.Errorf("%s: %d indexed series, index.n %d", f.name, indexed, f.index.n)
	}
	if live != f.live.Load() {
		t.Errorf("%s: %d live series, live %d", f.name, live, f.live.Load())
	}
	for h, ws := range f.detached {
		if len(ws) == 0 {
			t.Errorf("%s: hash %#x has no detached series", f.name, h)
		}
		for _, w := range ws {
			s := w.Value()
			if s == nil {
				continue
			}
			if !s.is(flagDetached) {
				t.Errorf("%s{%s} is in the detached map without its flag", f.name, s.labels)
			}
			if seen[s.labels] {
				t.Errorf("%s{%s} is indexed and detached", f.name, s.labels)
			}
			seen[s.labels] = true
		}
	}
}

// checkList lists the series of f under its registry's scrape slot, as a
// scrape does, and checks that the list is sorted by labels and holds each
// series once, with flagListed, and, unless the family changed since the
// listing, every series of the index and no other. It reports whether
// the family hadn't changed.
func checkList(t *testing.T, f *family) bool {
	t.Helper()
	r := f.reg
	r.scrapeSlot <- struct{}{}
	defer func() { <-r.scrapeSlot }()
	list := f.list()
	listed := make(map[*series]bool, len(list))
	for i, s := range list {
		if i > 0 && compareLabels(list[i-1], s) > 0 {
			t.Errorf("%s: {%s} listed before {%s}", f.name, list[i-1].labels, s.labels)
		}
		if listed[s] {
			t.Errorf("%s{%s} listed twice", f.name, s.labels)
		}
		listed[s] = true
		if !s.is(flagListed) {
			t.Errorf("%s{%s} listed without flagListed", f.name, s.labels)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changes.Load() != nil {
		return false
	}
	indexed := 0
	f.index.each(func(s *series) {
		indexed++
		if !listed[s] {
			t.Errorf("%s{%s} indexed but not listed", f.name, s.labels)
		}
		if !s.is(flagLinked) {
			t.Errorf("%s{%s} indexed without flagLinked", f.name, s.labels)
		}
	})
	if indexed != len(list) {
		t.Errorf("%s: %d series listed, %d indexed", f.name, len(list), indexed)
	}
	return true
}

// seriesOf returns the series of the handle h.
func seriesOf[T Counter | FloatCounter | Gauge | IntGauge | Histogram](h *T) *series {
	return (*series)(unsafe.Pointer(h))
}

// vecSeries returns a function that returns the series of v for a label
// value.
func vecSeries[T Counter | FloatCounter | Gauge | IntGauge | Histogram](v *Vec[T]) func(string) *series {
	return func(value string) *series { return seriesOf(v.With(value)) }
}

// nativeOf reads the native buckets of h as a scrape does.
func nativeOf(h *Histogram) link.Series {
	var ls link.Series
	s := seriesOf(h)
	s.fam.fillSeries(&ls, s)
	return ls
}

// startedCount returns the observations of s, a histogram series with
// native buckets, that counted themselves started in its stripes: in a
// family with WithNativeReset, every observation since s was created.
func startedCount(s *series) uint64 {
	var n uint64
	for i := len(s.fam.bounds) + 2; i < len(s.cells); i += s.fam.histStride {
		n += s.cells[i+nativeStarted].Load() &^ (hotBit | closedBit)
	}
	return n
}

// classicCount returns the count of the classic buckets of s, a histogram
// series, without the native mutex that Histogram.Count takes.
func classicCount(s *series) uint64 {
	var n uint64
	for i := range len(s.fam.bounds) + 1 {
		n += s.bucketCount(i)
	}
	return n
}

// checkNativeDone checks that every observation that started in a stripe
// of s, a histogram series with native buckets that nothing observes
// anymore, counted itself done in its hot state, and that no reset left a
// stripe closed.
func checkNativeDone(t *testing.T, s *series) {
	t.Helper()
	for i := len(s.fam.bounds) + 2; i < len(s.cells); i += s.fam.histStride {
		w := s.cells[i : i+nativeWords]
		started := w[nativeStarted].Load()
		hot := started >> 63
		if done, cold := w[nativeDone+hot].Load(), w[nativeDone+1-hot].Load(); started&closedBit != 0 || done != started&^hotBit || cold != 0 {
			t.Errorf("%s{%s}: started word %#x, done %d in the hot state and %d in the cold one", s.fam.name, s.labels, started, done, cold)
		}
	}
}

// testTrace returns a trace context whose trace ID repeats the byte b, and
// whose span ID repeats b+0x10 if span is set.
func testTrace(b byte, span bool) TraceContext {
	var tc TraceContext
	for i := range tc.TraceID {
		tc.TraceID[i] = b
	}
	if span {
		for i := range tc.SpanID {
			tc.SpanID[i] = b + 0x10
		}
	}
	return tc
}

// exemplarFrom returns the trace context and value an exemplar writer of
// the soak test derives from x, so a reader can tell an exemplar one write
// wrote from a mix of two.
func exemplarFrom(x uint64) (TraceContext, uint64, float64) {
	var tc TraceContext
	binary.BigEndian.PutUint64(tc.TraceID[:8], x|1)
	binary.BigEndian.PutUint64(tc.TraceID[8:], ^x)
	binary.BigEndian.PutUint64(tc.SpanID[:], x*0x9e3779b97f4a7c15)
	return tc, x%1000 + 1, float64(x%4096) / 1024
}

// checkExemplar checks that x, an exemplar of a series of kind k, is one
// a writer of exemplarFrom wrote, at most at now on the registry's clock.
func checkExemplar(x *link.Exemplar, k kind, now time.Duration) error {
	tc, n, v := exemplarFrom(binary.BigEndian.Uint64(x.TraceID[8:]) ^ math.MaxUint64)
	switch {
	case tc.TraceID != x.TraceID || tc.SpanID != x.SpanID:
		return fmt.Errorf("exemplar with the trace %x and span %x", x.TraceID, x.SpanID)
	case k == kindCounter && x.Uint != n, k != kindCounter && x.Value != v:
		return fmt.Errorf("exemplar of trace %x with the value %d or %v", x.TraceID, x.Uint, x.Value)
	case x.Time < 0 || x.Time > now:
		return fmt.Errorf("exemplar of trace %x recorded at %v, after %v", x.TraceID, x.Time, now)
	}
	return nil
}

// parseProtoExemplar parses an exemplar rendered by decodeProtoExemplar.
func parseProtoExemplar(s string, r *Registry) (x link.Exemplar, err error) {
	ids, rest, _ := strings.Cut(s, "=")
	value, ts, _ := strings.Cut(rest, "@")
	trace, span, _ := strings.Cut(ids, ":")
	tb, err1 := hex.DecodeString(trace)
	sb, err2 := hex.DecodeString(span)
	v, err3 := strconv.ParseFloat(value, 64)
	var sec, ns int64
	_, err4 := fmt.Sscanf(ts, "%d.%d", &sec, &ns)
	if err := errors.Join(err1, err2, err3, err4); err != nil {
		return x, fmt.Errorf("exemplar %q: %w", s, err)
	}
	copy(x.TraceID[:], tb)
	copy(x.SpanID[:], sb)
	x.Value, x.Uint = v, uint64(v)
	x.Time = time.Duration(sec*1e9 + ns - r.startUnixNano)
	return x, nil
}

// collectExemplars calls fn for each exemplar link.Collect reads.
type collectExemplars struct {
	k  kind
	fn func(k kind, x *link.Exemplar)
}

func (c *collectExemplars) Family(f *link.Family) {
	c.k = kindFloatCounter
	switch f.Kind {
	case link.Counter:
		c.k = kindCounter
	case link.Histogram:
		c.k = kindHistogram
	}
}

func (c *collectExemplars) Series(s *link.Series) {
	for i := range s.Exemplars {
		c.fn(c.k, &s.Exemplars[i])
	}
}

// omExemplar is an exemplar of an OpenMetrics sample line: its label
// pairs as written, its value and its timestamp, if it has one.
type omExemplar struct {
	labels    []string
	value, ts string
}

// parseExemplars parses the exemplars at the end of a sample line, s, each
// ` # {labels} value timestamp`, where the timestamp is optional.
func parseExemplars(s string) ([]omExemplar, error) {
	var xs []omExemplar
	for s != "" {
		t, ok := strings.CutPrefix(s, " # {")
		if !ok {
			return nil, fmt.Errorf("after the value: %q", s)
		}
		var x omExemplar
		if r, ok := strings.CutPrefix(t, "}"); ok {
			t = r
		} else {
			var err error
			if x.labels, t, err = omLabels(t); err != nil {
				return nil, fmt.Errorf("exemplar: %w", err)
			}
		}
		if t, ok = strings.CutPrefix(t, " "); !ok {
			return nil, fmt.Errorf("exemplar without a value in %q", s)
		}
		end := strings.Index(t, " # {")
		if end < 0 {
			end = len(t)
		}
		x.value, x.ts, _ = strings.Cut(t[:end], " ")
		xs, s = append(xs, x), t[end:]
	}
	return xs, nil
}

// lineExemplars returns the exemplars of an OpenMetrics sample line of a
// series of r, as appendOpenMetricsExemplar writes them, with their trace
// and span IDs.
func lineExemplars(line string, r *Registry) ([]link.Exemplar, error) {
	i := strings.Index(line, " # {")
	if i < 0 {
		return nil, nil
	}
	xs, err := parseExemplars(strings.TrimSuffix(line[i:], "\n"))
	if err != nil {
		return nil, err
	}
	out := make([]link.Exemplar, len(xs))
	for j, x := range xs {
		var trace, span string
		if n, _ := fmt.Sscanf(strings.Join(x.labels, ","), `trace_id=%q,span_id=%q`, &trace, &span); n != 2 {
			return nil, fmt.Errorf("exemplar labels %q", x.labels)
		}
		tb, err1 := hex.DecodeString(trace)
		sb, err2 := hex.DecodeString(span)
		v, err3 := strconv.ParseFloat(x.value, 64)
		c, err4 := parseCreated(x.ts)
		if err := errors.Join(err1, err2, err3, err4); err != nil || len(tb) != 16 || len(sb) != 8 {
			return nil, fmt.Errorf("exemplar %v: %v", x, err)
		}
		e := &out[j]
		copy(e.TraceID[:], tb)
		copy(e.SpanID[:], sb)
		e.Value, e.Uint = v, uint64(v)
		e.Time = time.Duration(c - r.startUnixNano)
	}
	return out, nil
}
