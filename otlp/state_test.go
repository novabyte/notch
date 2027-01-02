// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
)

// TestEncodeStates checks that an encoder that keeps the attributes of
// series encodes what a new encoder does while series come and go, also
// when a series of one family takes the place of another family's series
// with the same label values, and that it keeps a state for each series
// with labels it found, none for those without labels, and drops the
// state of a series once an encoding doesn't find it, such as one idle
// expiry dropped, with cumulative temporality.
func TestEncodeStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := notch.NewRegistry()
		a := notch.Must(r.Scope().CounterVec("a_total", "", []string{"k"}))
		b := notch.Must(r.Scope().CounterVec("b_total", "", []string{"j"}))
		g := notch.Must(r.Scope().Sub("x").Tagged(notch.Labels{"zone": "eu"}).GaugeVec("g", "", []string{"x", "y"}, notch.WithMaxSeries(2)))
		iv := notch.Must(r.Scope().CounterVec("idle_total", "", []string{"k"}, notch.WithIdleTimeout(time.Minute)))
		held := iv.With("held")
		held.Inc()
		notch.Must(r.Scope().Counter("plain_total", "")).Inc()
		e := newEncoder(nil, modulePath, "", time.Unix(0, 1))
		check := func(step string, states int) {
			t.Helper()
			got, _ := e.encode(context.Background(), nil, r, time.Unix(0, 2), false)
			want, _ := newEncoder(nil, modulePath, "", time.Unix(0, 1)).encode(context.Background(), nil, r, time.Unix(0, 2), false)
			if !bytes.Equal(got, want) {
				t.Errorf("%s: got\n%s\nwant\n%s", step, decodeRequest(t, got).render(), decodeRequest(t, want).render())
			}
			if n, m := len(e.states.series), len(e.states.order); n != states || m != states {
				t.Errorf("%s: %d states, %d in order, want %d", step, n, m, states)
			}
		}

		v := "v"
		a.With(v).Inc()
		b.With(v).Inc()
		g.With("", "1").Set(1)
		check("first", 4)
		check("again", 4)
		// b_total{j=v} is now where a_total{k=v} was, with the same values.
		a.Delete(v)
		check("deleted", 3)
		a.With("u").Inc()
		a.With(v).Inc()
		b.With("a").Inc()
		check("added", 6)
		g.With("a", "").Set(2)
		g.With("b", "b").Set(3)
		g.With("c", "c").Set(4)
		check("overflow", 8)
		time.Sleep(2 * time.Minute)
		check("idle", 7)
		held.Inc()
		check("idle series back", 8)
		a.Reset()
		g.Reset()
		check("reset", 3)
		runtime.KeepAlive(held)
	})
}

func TestEncodeStatesOrderShrink(t *testing.T) {
	r := notch.NewRegistry()
	v := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}, notch.WithMaxSeries(0)))
	for i := range 2048 {
		v.With(fmt.Sprint(i)).Inc()
	}
	e := newEncoder(nil, modulePath, "", time.Unix(0, 1))
	e.encode(context.Background(), nil, r, time.Unix(0, 2), false)
	if cap(e.states.order) < 2048 {
		t.Fatalf("order cap = %d, want >= 2048", cap(e.states.order))
	}
	v.Reset()
	v.With("one").Inc()
	e.encode(context.Background(), nil, r, time.Unix(0, 3), false)
	if got := cap(e.states.order); got > 64 {
		t.Errorf("order cap after shrink = %d, want <= 64", got)
	}
}

// BenchmarkStatesMemory reports the heap bytes an Exporter keeps per
// series it exports, for the 10,000 counters with 2 labels of
// BenchmarkSeriesMemory in package notch. The buffer of the encoding
// doesn't count.
func BenchmarkStatesMemory(b *testing.B) {
	const n = 10000
	procedures := make([]string, n)
	codes := make([]string, n)
	for i := range n {
		procedures[i] = fmt.Sprintf("/svc/Method%d", i/10)
		codes[i] = fmt.Sprint(200 + i%10)
	}
	r := notch.NewRegistry()
	v := notch.Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, notch.WithMaxSeries(0)))
	for i := range n {
		v.With(procedures[i], codes[i]).Inc()
	}
	buf := make([]byte, 0, 2<<20)
	var perSeries float64
	for b.Loop() {
		e := mustExporter(b, r, Config{})
		buf, _ = e.AppendRequest(b.Context(), buf[:0])
		before := heapAlloc()
		e.enc.states = newStates()
		after := heapAlloc()
		perSeries = (float64(before) - float64(after)) / n
		runtime.KeepAlive(e)
	}
	b.ReportMetric(perSeries, "B/series")
	runtime.KeepAlive(procedures)
	runtime.KeepAlive(codes)
}

// heapAlloc returns the bytes allocated on the heap after a full
// collection.
func heapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

func TestBufferAndStateMapShrinkAfterSpike(t *testing.T) {
	r := notch.NewRegistry(notch.WithDefaultMaxSeries(0))
	v := notch.Must(r.Scope().CounterVec("c_total", "", []string{"k"}))
	for i := range 20000 {
		v.With(fmt.Sprintf("series-with-long-name-%06d-%s", i, strings.Repeat("x", 60))).Inc()
	}
	rc := &receiver{ctype: protobufContentType}
	e := mustExporter(t, r, Config{Transport: memTransport{rc}, Compression: CompressionGzip})
	if err := e.Export(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cap(e.buf) <= maxRetainedBuffer {
		t.Fatalf("expected burst e.buf cap > %d, got %d", maxRetainedBuffer, cap(e.buf))
	}
	v.Reset()
	v.With("one").Inc()
	for range bufferShrinkExports {
		if err := e.Export(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cap(e.buf) > maxRetainedBuffer {
		t.Errorf("e.buf did not shrink after burst: cap = %d", cap(e.buf))
	}
	if e.zbuf.Cap() > maxRetainedBuffer {
		t.Errorf("e.zbuf did not shrink after burst: cap = %d", e.zbuf.Cap())
	}
	if len(e.enc.states.series) != 1 || e.enc.states.peakSeries != 1 {
		t.Errorf("states.series len=%d peak=%d, want 1, 1", len(e.enc.states.series), e.enc.states.peakSeries)
	}
}
