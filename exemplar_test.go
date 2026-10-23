// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/wire"
)

// exemplarRegistry returns a registry with exemplars of every kind,
// recorded at known times of its clock, which starts at 1,700,000,000
// seconds since the epoch.
func exemplarRegistry() *Registry {
	r := NewRegistry()
	clock := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	requests := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"code"}, WithExemplars()))
	busy := Must(r.Scope().FloatCounter("busy_seconds_total", "", WithExemplars(), WithStripes(4)))
	latency := Must(r.Scope().Histogram("latency_seconds", "", []float64{0.1, 1}, WithExemplars()))
	native := Must(r.Scope().Histogram("native_seconds", "", nil, WithNativeBuckets(0, 0), WithExemplars()))
	both := Must(r.Scope().Histogram("both_seconds", "", []float64{1}, WithNativeBuckets(0, 0), WithExemplars(), WithStripes(1)))
	plain := Must(r.Scope().Counter("plain_total", ""))
	plainHist := Must(r.Scope().Histogram("plain_seconds", "", []float64{1}))

	clock.Store(1_500_000_000)
	requests.With("200").AddWithExemplar(2, testTrace(0x01, true))
	requests.With("500").Inc()
	busy.AddWithExemplar(0.25, testTrace(0x02, false))
	busy.AddWithExemplar(math.NaN(), testTrace(0x03, true))
	latency.ObserveWithExemplar(0.0625, testTrace(0x04, true))
	native.ObserveWithExemplar(0.001, testTrace(0x05, true))
	both.ObserveWithExemplar(0.5, testTrace(0x06, true))
	plain.AddWithExemplar(1, testTrace(0x07, true))
	plainHist.ObserveWithExemplar(1, testTrace(0x07, true))
	clock.Store(2_000_000_123)
	latency.ObserveWithExemplar(0.09375, testTrace(0x08, true))
	latency.Observe(0.5)
	latency.ObserveWithExemplar(3, testTrace(0x09, true))
	native.ObserveWithExemplar(2, testTrace(0x0a, true))
	both.ObserveWithExemplar(4, testTrace(0x0b, true))
	// Without a trace, the exemplar stays.
	requests.With("200").AddWithExemplar(1, TraceContext{})
	return r
}

func TestExemplarsOpenMetrics(t *testing.T) {
	r := exemplarRegistry()
	const (
		t1 = ` 1700000001.5`
		t2 = ` 1700000002.000000123`
	)
	want := `# TYPE both_seconds histogram
both_seconds_bucket{le="1.0"} 1 # {trace_id="06060606060606060606060606060606",span_id="1616161616161616"} 0.5` + t1 + `
both_seconds_bucket{le="+Inf"} 2 # {trace_id="0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b",span_id="1b1b1b1b1b1b1b1b"} 4.0` + t2 + `
both_seconds_sum 4.5
both_seconds_count 2
# TYPE busy_seconds counter
busy_seconds_total 0.25 # {trace_id="02020202020202020202020202020202"} 0.25` + t1 + `
# TYPE latency_seconds histogram
latency_seconds_bucket{le="0.1"} 2 # {trace_id="08080808080808080808080808080808",span_id="1818181818181818"} 0.09375` + t2 + `
latency_seconds_bucket{le="1.0"} 3
latency_seconds_bucket{le="+Inf"} 4 # {trace_id="09090909090909090909090909090909",span_id="1919191919191919"} 3.0` + t2 + `
latency_seconds_sum 3.65625
latency_seconds_count 4
# TYPE native_seconds histogram
native_seconds_bucket{le="+Inf"} 2 # {trace_id="0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a",span_id="1a1a1a1a1a1a1a1a"} 2.0` + t2 + `
native_seconds_sum 2.001
native_seconds_count 2
# TYPE plain_seconds histogram
plain_seconds_bucket{le="1.0"} 1
plain_seconds_bucket{le="+Inf"} 1
plain_seconds_sum 1.0
plain_seconds_count 1
# TYPE plain counter
plain_total 1
# TYPE requests counter
# HELP requests Requests.
requests_total{code="200"} 3 # {trace_id="01010101010101010101010101010101",span_id="1111111111111111"} 2` + t1 + `
requests_total{code="500"} 1
# EOF
`
	got := scrapeOpenMetrics(r, false)
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
	if err := checkOpenMetrics(got); err != nil {
		t.Error(err)
	}

	// With created samples, they follow the lines with exemplars.
	got = scrapeOpenMetrics(r, true)
	if err := checkOpenMetrics(got); err != nil {
		t.Error(err)
	}
	for _, s := range []string{
		`latency_seconds_count 4
latency_seconds_created 1700000000.0
`,
		`requests_total{code="200"} 3 # {trace_id="01010101010101010101010101010101",span_id="1111111111111111"} 2` + t1 + `
requests_created{code="200"} 1700000001.5
`,
		`busy_seconds_total 0.25 # {trace_id="02020202020202020202020202020202"} 0.25` + t1 + `
busy_seconds_created 1700000000.0
`,
	} {
		if !strings.Contains(got, s) {
			t.Errorf("OpenMetrics with created samples lacks:\n%s\ngot:\n%s", s, got)
		}
	}

	// The text format has no exemplars, and the same samples.
	if text := scrape(r); strings.Contains(text, "trace_id") {
		t.Errorf("exemplars in the text format:\n%s", text)
	} else if norm := normalizeOpenMetrics(got); norm != samplesOnly(text) {
		t.Errorf("OpenMetrics samples:\n%s\ndiffer from the text format's:\n%s", norm, samplesOnly(text))
	}
}

func TestExemplarsProto(t *testing.T) {
	r := exemplarRegistry()
	got := renderProto(scrapeProto(t, r))
	const (
		t1 = "@1700000001.500000000"
		t2 = "@1700000002.000000123"
	)
	want := `both_seconds type=4 ""
  {} histogram count=2 sum=4.5 buckets=[1:1#06060606060606060606060606060606:1616161616161616=0.5` + t1 + ` +Inf:2#0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b:1b1b1b1b1b1b1b1b=4` + t2 + `] schema=3 zt=2.938735877055719e-39 zero=0 pos=[-8:1 23:1][1 1] exemplars=[06060606060606060606060606060606:1616161616161616=0.5` + t1 + ` 0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b:1b1b1b1b1b1b1b1b=4` + t2 + `] created=1700000000.000000000
busy_seconds_total type=0 ""
  {} counter 0.25 exemplar=02020202020202020202020202020202:=0.25` + t1 + ` created=1700000000.000000000
latency_seconds type=4 ""
  {} histogram count=4 sum=3.65625 buckets=[0.1:2#08080808080808080808080808080808:1818181818181818=0.09375` + t2 + ` 1:3 +Inf:4#09090909090909090909090909090909:1919191919191919=3` + t2 + `] created=1700000000.000000000
native_seconds type=4 ""
  {} histogram count=2 sum=2.001 buckets=[+Inf:2#0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a:1a1a1a1a1a1a1a1a=2` + t2 + `] schema=3 zt=2.938735877055719e-39 zero=0 pos=[-79:1 86:1][1 1] exemplars=[0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a:1a1a1a1a1a1a1a1a=2` + t2 + ` 05050505050505050505050505050505:1515151515151515=0.001` + t1 + `] created=1700000000.000000000
plain_seconds type=4 ""
  {} histogram count=1 sum=1 buckets=[1:1] created=1700000000.000000000
plain_total type=0 ""
  {} counter 1 created=1700000000.000000000
requests_total type=0 "Requests."
  {code=200} counter 3 exemplar=01010101010101010101010101010101:1111111111111111=2` + t1 + ` created=1700000001.500000000
  {code=500} counter 1 created=1700000001.500000000
`
	if got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

// TestExemplarsProtoNativeOnly checks the +Inf bucket a histogram with
// native buckets only writes in protobuf to carry an exemplar, as the
// Prometheus Go client does: none before its first exemplar, then one with
// the count and the latest exemplar, the one OpenMetrics writes in its
// +Inf bucket. So a scraper that reads it as a classic histogram, as
// Prometheus does without native histograms, gets the samples of the text
// format and the exemplar of OpenMetrics.
func TestExemplarsProtoNativeOnly(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	r.startUnixNano = 1_700_000_000_000_000_000
	h := Must(r.Scope().Histogram("n_seconds", "", nil, WithNativeBuckets(0, 0), WithExemplars()))
	plain := Must(r.Scope().Histogram("plain_seconds", "", nil, WithNativeBuckets(0, 0)))
	for i, step := range []struct {
		v    float64
		tc   TraceContext
		at   time.Duration
		want string
	}{
		{1, TraceContext{}, 0, ""},
		{2, testTrace(0x01, true), time.Second, "01010101010101010101010101010101:1111111111111111=2@1700000001.000000000"},
		// 0.001 has the slot 3, after the slot of 2, 0.
		{0.001, testTrace(0x02, true), 2 * time.Second, "02020202020202020202020202020202:1212121212121212=0.001@1700000002.000000000"},
		// Of exemplars recorded at the same time, the first slot's.
		{3, testTrace(0x03, true), 2 * time.Second, "03030303030303030303030303030303:1313131313131313=3@1700000002.000000000"},
		{-0.5, testTrace(0x04, true), 3 * time.Second, "04040404040404040404040404040404:1414141414141414=-0.5@1700000003.000000000"},
	} {
		clock.Store(int64(step.at))
		h.ObserveWithExemplar(step.v, step.tc)
		plain.ObserveWithExemplar(step.v, step.tc)

		// What Prometheus reads from protobuf without native histograms:
		// the buckets, with the +Inf bucket the count implies if there's
		// none, the sum and the count.
		var classic strings.Builder
		got := ""
		for _, f := range scrapeProto(t, r) {
			hist := f.metrics[0].hist
			inf := false
			for j, bk := range hist.buckets {
				upper, n, _ := strings.Cut(bk, ":")
				fmt.Fprintf(&classic, "%s_bucket{le=%q} %s\n", f.name, upper, n)
				inf = upper == "+Inf"
				if f.name == "n_seconds" {
					got = hist.bucketExemplars[j]
				} else {
					t.Errorf("step %d: %s, without exemplars, has the buckets %v", i, f.name, hist.buckets)
				}
			}
			if !inf {
				fmt.Fprintf(&classic, "%s_bucket{le=\"+Inf\"} %d\n", f.name, hist.count)
			}
			fmt.Fprintf(&classic, "%s_sum %s\n%s_count %d\n", f.name, appendFloat(nil, hist.sum), f.name, hist.count)
		}
		if got != step.want {
			t.Errorf("step %d: +Inf bucket with the exemplar %q, want %q", i, got, step.want)
		}
		if want := samplesOnly(scrape(r)); classic.String() != want {
			t.Errorf("step %d: protobuf read as classic histograms:\n%s\ntext format:\n%s", i, classic.String(), want)
		}
		for line := range strings.Lines(scrapeOpenMetrics(r, false)) {
			if !strings.HasPrefix(line, `n_seconds_bucket{le="+Inf"}`) {
				continue
			}
			om, err := lineExemplars(line, r)
			if err != nil || len(om) != 0 != (got != "") || len(om) > 1 {
				t.Errorf("step %d: OpenMetrics %q (%v), protobuf %q", i, line, err, got)
			} else if len(om) == 1 {
				if pb, err := parseProtoExemplar(got, r); err != nil || pb != om[0] {
					t.Errorf("step %d: OpenMetrics %q (%v), protobuf %q", i, line, err, got)
				}
			}
		}
	}
}

func TestNativeExemplarSlot(t *testing.T) {
	for v, want := range map[float64]int{
		1: 0, 3.9: 0, -2: 0, 4: 1, 15.9: 1, 16: 2, 0.25: 7, 0.999: 7, 0.0625: 6,
		65536: 0, 1 << 20: 2, 0: 7, math.Inf(1): 7, math.NaN(): 7,
	} {
		if got := nativeExemplarSlot(v); got != want {
			t.Errorf("nativeExemplarSlot(%v) = %d, want %d", v, got, want)
		}
	}
}

// TestExemplarsIdleAndDelete checks that a series brought back after idle
// expiry keeps its exemplar, and that a deleted one takes its exemplar
// with it.
func TestExemplarsIdleAndDelete(t *testing.T) {
	r := NewRegistry()
	clock := fakeClock(r)
	v := Must(r.Scope().CounterVec("c_total", "", []string{"k"}, WithExemplars(), WithIdleTimeout(time.Second)))
	h := v.With("a")
	h.AddWithExemplar(1, testTrace(0x01, true))
	exemplars := func() string {
		var out []string
		for line := range strings.Lines(scrapeOpenMetrics(r, false)) {
			if _, ex, ok := strings.Cut(line, " # "); ok {
				out = append(out, ex[len(`{trace_id="`):][:2])
			}
		}
		return strings.Join(out, " ")
	}
	if got := exemplars(); got != "01" {
		t.Fatalf("exemplars %q", got)
	}
	for range 2 {
		clock.Add(int64(2 * time.Second))
		exemplars()
	}
	if !seriesOf(h).is(flagDetached) {
		t.Fatal("series didn't expire")
	}
	h.Inc()
	if got := exemplars(); got != "01" {
		t.Errorf("exemplars after the series came back: %q", got)
	}
	if !v.Delete("a") {
		t.Fatal("Delete returned false")
	}
	h.AddWithExemplar(1, testTrace(0x02, true))
	if got := exemplars(); got != "" {
		t.Errorf("exemplars after Delete: %q", got)
	}
	v.With("a").Inc()
	if got := exemplars(); got != "" {
		t.Errorf("exemplars of the new series: %q", got)
	}
	v.With("a").AddWithExemplar(1, testTrace(0x03, true))
	if got := exemplars(); got != "03" {
		t.Errorf("exemplars of the new series: %q", got)
	}
}

// decodeProtoExemplar decodes an Exemplar of the protobuf format, which
// must have the label trace_id, perhaps span_id, a value and a timestamp,
// and renders it as trace:span=value@timestamp.
func decodeProtoExemplar(b []byte) string {
	var labels []string
	var value, ts string
	pbFields(b, map[int]bool{pbExemplarLabel: true}, func(f pbField) {
		switch f.num {
		case pbExemplarLabel:
			pbWant(f, wire.Bytes, "Exemplar")
			var name, v string
			pbFields(f.data, nil, func(l pbField) {
				pbWant(l, wire.Bytes, "LabelPair")
				switch l.num {
				case pbLabelName:
					name = string(l.data)
				case pbLabelValue:
					v = string(l.data)
				default:
					pbFailf("LabelPair: unexpected field %d", l.num)
				}
			})
			labels = append(labels, name+"="+v)
		case pbExemplarValue:
			pbWant(f, wire.Fixed64, "Exemplar")
			value = fmt.Sprint(math.Float64frombits(f.v))
		case pbExemplarTimestamp:
			pbWant(f, wire.Bytes, "Exemplar")
			ts = decodeTimestamp(f.data)
		default:
			pbFailf("Exemplar: unexpected field %d", f.num)
		}
	})
	var trace, span string
	switch {
	case len(labels) == 1 && strings.HasPrefix(labels[0], "trace_id="):
		trace = labels[0][len("trace_id="):]
	case len(labels) == 2 && strings.HasPrefix(labels[0], "trace_id=") && strings.HasPrefix(labels[1], "span_id="):
		trace, span = labels[0][len("trace_id="):], labels[1][len("span_id="):]
	default:
		pbFailf("Exemplar with the labels %q", labels)
	}
	if _, err := hex.DecodeString(trace + span); err != nil || len(trace) != 32 || (span != "" && len(span) != 16) {
		pbFailf("Exemplar with the trace ID %q and span ID %q", trace, span)
	}
	if value == "" || ts == "" {
		pbFailf("Exemplar without its value or timestamp")
	}
	return trace + ":" + span + "=" + value + "@" + ts
}

func BenchmarkAddWithExemplar(b *testing.B) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", "", WithExemplars()))
	cs := Must(r.Scope().Counter("cs_total", "", WithExemplars(), WithStripes(0)))
	f := Must(r.Scope().FloatCounter("f_total", "", WithExemplars()))
	tc := testTrace(0x01, true)
	b.Run("Counter", func(b *testing.B) {
		for b.Loop() {
			c.AddWithExemplar(1, tc)
		}
	})
	b.Run("CounterParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.AddWithExemplar(1, tc)
			}
		})
	})
	b.Run("CounterParallelStriped", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				cs.AddWithExemplar(1, tc)
			}
		})
	})
	b.Run("FloatCounter", func(b *testing.B) {
		for b.Loop() {
			f.AddWithExemplar(0.5, tc)
		}
	})
}

func BenchmarkObserveWithExemplar(b *testing.B) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", DefaultBuckets(), WithExemplars()))
	hn := Must(r.Scope().Histogram("hn", "", nil, WithNativeBuckets(0, 0), WithExemplars()))
	values := latencies(1 << 16)
	for _, v := range values {
		hn.Observe(v)
	}
	tc := testTrace(0x01, true)
	for _, c := range []struct {
		name string
		h    *Histogram
	}{{"", h}, {"Native", hn}} {
		b.Run("Serial"+c.name, func(b *testing.B) {
			i := 0
			for b.Loop() {
				c.h.ObserveWithExemplar(values[i&(1<<16-1)], tc)
				i++
			}
		})
		b.Run("Parallel"+c.name, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					c.h.ObserveWithExemplar(values[i&(1<<16-1)], tc)
					i++
				}
			})
		})
	}
}

// TestExemplarBusySlot checks that a write that finds its slot being
// written by another gives up, leaving the slot to the other.
func TestExemplarBusySlot(t *testing.T) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", "", WithExemplars()))
	s := seriesOf(c)
	w := s.cells[len(s.cells):cap(s.cells)]
	w[exSeq].Store(1) // another write is in progress
	c.AddWithExemplar(1, TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}})
	if seq, hi := w[exSeq].Load(), w[exTraceHi].Load(); seq != 1 || hi != 0 {
		t.Errorf("a write took a busy slot: sequence %d, trace ID word %#x", seq, hi)
	}
	w[exSeq].Store(2)
	c.AddWithExemplar(1, TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}})
	if seq, hi := w[exSeq].Load(), w[exTraceHi].Load(); seq != 4 || hi == 0 {
		t.Errorf("a write of a free slot: sequence %d, trace ID word %#x, want 4 and the trace ID", seq, hi)
	}
}
