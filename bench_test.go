// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch/internal/link"
)

func BenchmarkCounter(b *testing.B) {
	r := NewRegistry()
	c := Must(r.Scope().Counter("c_total", ""))
	cs := Must(r.Scope().Counter("cs_total", "", WithStripes(0)))
	b.Run("Inc", func(b *testing.B) {
		for b.Loop() {
			c.Inc()
		}
	})
	b.Run("IncParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.Inc()
			}
		})
	})
	b.Run("IncParallelStriped", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				cs.Inc()
			}
		})
	})
}

func BenchmarkFloatCounter(b *testing.B) {
	r := NewRegistry()
	c := Must(r.Scope().FloatCounter("c_total", ""))
	cs := Must(r.Scope().FloatCounter("cs_total", "", WithStripes(0)))
	b.Run("Add", func(b *testing.B) {
		for b.Loop() {
			c.Add(0.5)
		}
	})
	b.Run("AddParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.Add(0.5)
			}
		})
	})
	b.Run("AddParallelStriped", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				cs.Add(0.5)
			}
		})
	})
}

func BenchmarkGauge(b *testing.B) {
	g := Must(NewRegistry().Scope().Gauge("g", ""))
	b.Run("Set", func(b *testing.B) {
		for b.Loop() {
			g.Set(1)
		}
	})
	b.Run("AddParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				g.Add(1)
			}
		})
	})
}

// latencies returns n request latencies in seconds, spread over the
// default buckets. With enough of them, the branch predictor can't learn
// their sequence, as it would with a few repeated ones.
func latencies(n int) []float64 {
	rng := rand.New(rand.NewPCG(1, 2))
	v := make([]float64, n)
	for i := range v {
		v[i] = math.Exp(rng.NormFloat64()*1.5) / 10
	}
	return v
}

// BenchmarkHistogram observes request latencies into histograms with the
// default buckets, then with native buckets only, striped (the default)
// and not, with both (Both, unstriped), and with WithNativeReset
// (NativeReset).
func BenchmarkHistogram(b *testing.B) {
	r := NewRegistry()
	h := Must(r.Scope().Histogram("h", "", DefaultBuckets()))
	hu := Must(r.Scope().Histogram("hu", "", DefaultBuckets(), WithStripes(1)))
	hn := Must(r.Scope().Histogram("hn", "", nil, WithNativeBuckets(0, 0)))
	hnu := Must(r.Scope().Histogram("hnu", "", nil, WithNativeBuckets(0, 0), WithStripes(1)))
	hb := Must(r.Scope().Histogram("hb", "", DefaultBuckets(), WithNativeBuckets(0, 0), WithStripes(1)))
	hnr := Must(r.Scope().Histogram("hnr", "", nil, WithNativeBuckets(0, 0), WithNativeReset(time.Hour)))
	hl := Must(r.Scope().HistogramVec("hl", "", []string{"route"}, DefaultBuckets())).With("/")
	values := latencies(1 << 16)
	for _, v := range values {
		hn.Observe(v)
		hnu.Observe(v)
		hb.Observe(v)
		hnr.Observe(v)
	}
	for _, tc := range []struct {
		name string
		h    *Histogram
	}{{"", h}, {"Unstriped", hu}, {"Native", hn}, {"NativeUnstriped", hnu}, {"Both", hb}, {"NativeReset", hnr}, {"Labeled", hl}} {
		b.Run("Observe"+tc.name, func(b *testing.B) {
			i := 0
			for b.Loop() {
				tc.h.Observe(values[i&(1<<16-1)])
				i++
			}
		})
		b.Run("ObserveParallel"+tc.name, func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					tc.h.Observe(values[i&(1<<16-1)])
					i++
				}
			})
		})
	}
	b.Run("ObserveSince", func(b *testing.B) {
		start := time.Now()
		for b.Loop() {
			h.ObserveSince(start)
		}
	})
}

func BenchmarkBucket(b *testing.B) {
	values := latencies(1 << 16)
	for _, bounds := range [][]float64{DefaultBuckets(), ExponentialBuckets(0.0001, 1.5, 30)} {
		b.Run(fmt.Sprint(len(bounds)), func(b *testing.B) {
			i, n := 0, 0
			for b.Loop() {
				n += bucket(bounds, values[i&(1<<16-1)])
				i++
			}
			sink = n
		})
	}
}

var sink int

func BenchmarkVecWith(b *testing.B) {
	r := NewRegistry()
	v := Must(r.Scope().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"procedure", "code"}))
	vi := Must(r.Scope().CounterVec("rpci_total", "", []string{"procedure", "code"}, WithIdleTimeout(time.Hour)))
	procedures := make([]string, 64)
	for i := range procedures {
		procedures[i] = fmt.Sprintf("/myapp.api.v1.ApiService/Method%d", i)
		v.With(procedures[i], "ok")
		vi.With(procedures[i], "ok")
	}
	b.Run("Hit", func(b *testing.B) {
		i := 0
		for b.Loop() {
			v.With(procedures[i&63], "ok").Inc()
			i++
		}
	})
	b.Run("HitParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				v.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
	})
	b.Run("HitParallelIdle", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				vi.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
	})

	const n = 10000
	vl := Must(r.Scope().CounterVec("large_total", "", []string{"procedure", "code"}, WithMaxSeries(n)))
	paths, codes, missing := make([]string, n), make([]string, n), make([]string, n)
	for i := range n {
		paths[i] = fmt.Sprintf("/svc/Method%d", i/10)
		codes[i] = fmt.Sprint(200 + i%10)
		missing[i] = fmt.Sprintf("/svc/Missing%d", i)
		vl.With(paths[i], codes[i])
	}
	order := rand.New(rand.NewPCG(1, 2)).Perm(n)
	b.Run("HitLarge", func(b *testing.B) {
		i := 0
		for b.Loop() {
			j := order[i%n]
			vl.With(paths[j], codes[j]).Inc()
			i++
		}
	})
	b.Run("OverflowLarge", func(b *testing.B) {
		i := 0
		for b.Loop() {
			j := order[i%n]
			vl.With(missing[j], codes[j]).Inc()
			i++
		}
	})

	vc := Must(r.Scope().CounterVec("churn_total", "", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range n {
		vc.With(fmt.Sprintf("/svc/Background%d", i), "200")
	}
	for _, p := range procedures {
		vc.With(p, "ok")
	}
	churn := make([]string, 1024)
	for i := range churn {
		churn[i] = fmt.Sprintf("/svc/Churn%d", i)
	}
	b.Run("HitParallelChurn", func(b *testing.B) {
		var stop atomic.Bool
		var churned atomic.Int64
		done := make(chan struct{})
		start := time.Now()
		go func() {
			defer close(done)
			for i := 0; !stop.Load(); i++ {
				k := churn[i%len(churn)]
				vc.With(k, "500").Inc()
				vc.Delete(k, "500")
				churned.Add(1)
			}
		}()
		b.RunParallel(func(pb *testing.PB) {
			i := rand.IntN(64)
			for pb.Next() {
				vc.With(procedures[i&63], "ok").Inc()
				i++
			}
		})
		stop.Store(true)
		<-done
		b.ReportMetric(float64(churned.Load())/time.Since(start).Seconds(), "churn/s")
	})

	vd := Must(NewDiscard().Tagged(Labels{"service": "api"}).CounterVec("rpc_total", "", []string{"procedure", "code"}))
	b.Run("Discard", func(b *testing.B) {
		i := 0
		for b.Loop() {
			vd.With(procedures[i&63], "ok").Inc()
			i++
		}
	})
}

func BenchmarkFullFamilyMiss(b *testing.B) {
	for _, timeout := range []time.Duration{0, time.Hour} {
		b.Run(timeout.String(), func(b *testing.B) {
			vec := Must(NewRegistry().Scope().CounterVec("requests_total", "", []string{"route"}, WithMaxSeries(1), WithIdleTimeout(timeout)))
			vec.With("active").Inc()
			vec.With("missing").Inc()
			b.ReportAllocs()
			for b.Loop() {
				vec.With("missing").Inc()
			}
		})
	}
}

func BenchmarkVecCreate(b *testing.B) {
	const n = 100_000
	methods := []string{"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS", "TRACE", "CONNECT", "QUERY"}
	values := make([][3]string, n)
	for i := range values {
		values[i] = [3]string{fmt.Sprintf("/api/v1/item/%d", i/100), methods[(i/10)%10], strconv.Itoa(200 + i%10)}
	}
	var v *CounterVec
	i := n
	b.ReportAllocs()
	for b.Loop() {
		if i == n {
			b.StopTimer()
			v = Must(NewRegistry().Scope().CounterVec("requests_total", "", []string{"path", "method", "code"}, WithMaxSeries(0)))
			i = 0
			b.StartTimer()
		}
		x := values[i]
		v.With(x[0], x[1], x[2]).Inc()
		i++
	}
}

func BenchmarkSweepHuge(b *testing.B) {
	r := NewRegistry()
	v := Must(r.Scope().CounterVec("huge_total", "", []string{"procedure", "code"}, WithMaxSeries(0), WithIdleTimeout(time.Hour)))
	for i := range 1_000_000 {
		v.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(200+i%10))
	}
	f := v.v.fam
	f.sweep(r.now())
	b.Run("Quiet", func(b *testing.B) {
		for b.Loop() {
			f.sweep(r.now())
		}
	})
	b.Run("Churn", func(b *testing.B) {
		churn := make([]string, 1024)
		for i := range churn {
			churn[i] = fmt.Sprintf("/svc/Churn%d", i)
		}
		var stop atomic.Bool
		var total, longest time.Duration
		creations := 0
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; !stop.Load(); i++ {
				k := churn[i%len(churn)]
				start := time.Now()
				v.With(k, "500").Inc()
				d := time.Since(start)
				total += d
				longest = max(longest, d)
				creations++
				v.Delete(k, "500")
			}
		}()
		for b.Loop() {
			f.sweep(r.now())
			b.StopTimer()
			time.Sleep(time.Millisecond)
			b.StartTimer()
		}
		stop.Store(true)
		<-done
		b.ReportMetric(float64(total.Nanoseconds())/float64(max(creations, 1)), "create-ns")
		b.ReportMetric(float64(longest.Nanoseconds()), "create-max-ns")
	})
}

// benchScrapeRegistry returns a registry with 200 counter series and 20
// histograms with the 11 default buckets (about 500 lines).
func benchScrapeRegistry() *Registry {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}))
	for i := range 200 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/4), fmt.Sprint(i%4)).Add(uint64(i))
	}
	hv := Must(r.Scope().HistogramVec("latency_seconds", "Latency.", []string{"procedure"}, DefaultBuckets()))
	for i := range 20 {
		hv.With(fmt.Sprintf("/svc/Method%d", i)).Observe(float64(i) / 10)
	}
	return r
}

func BenchmarkAppendText(b *testing.B) {
	r := benchScrapeRegistry()
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

func BenchmarkAppendTextSelf(b *testing.B) {
	r := benchScrapeRegistry()
	if _, err := link.AddCollector(r.Scope(), "self", nil, statsCollector(r)); err != nil {
		b.Fatal(err)
	}
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

func BenchmarkAppendOpenMetrics(b *testing.B) {
	benchOpenMetrics(b, benchScrapeRegistry())
}

func benchOpenMetrics(b *testing.B, r *Registry) {
	for _, created := range []bool{false, true} {
		name := "Plain"
		if created {
			name = "Created"
		}
		b.Run(name, func(b *testing.B) {
			buf := r.appendOpenMetrics(nil, created)
			b.SetBytes(int64(len(buf)))
			b.ReportAllocs()
			for b.Loop() {
				buf = r.appendOpenMetrics(buf[:0], created)
			}
		})
	}
}

func BenchmarkAppendTextLarge(b *testing.B) {
	r := benchLargeRegistry()
	buf := r.AppendText(nil)
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	for b.Loop() {
		buf = r.AppendText(buf[:0])
	}
}

func BenchmarkAppendOpenMetricsLarge(b *testing.B) {
	benchOpenMetrics(b, benchLargeRegistry())
}

func BenchmarkAppendTextChanged(b *testing.B) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range 100_000 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	buf := r.AppendText(nil)
	b.Run("Unchanged", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		for b.Loop() {
			buf = r.AppendText(buf[:0])
		}
	})
	b.Run("Changed", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if i%2 == 0 {
				cv.With("/svc/Changed", "0").Inc()
			} else {
				cv.Delete("/svc/Changed", "0")
			}
			i++
			buf = r.AppendText(buf[:0])
		}
	})
}

// benchLargeRegistry returns a registry with 10,000 counter series.
func benchLargeRegistry() *Registry {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("requests_total", "Requests.", []string{"procedure", "code"}, WithMaxSeries(0)))
	for i := range 10000 {
		cv.With(fmt.Sprintf("/svc/Method%d", i/10), fmt.Sprint(i%10)).Add(uint64(i))
	}
	return r
}

func BenchmarkHandler(b *testing.B) {
	r := benchScrapeRegistry()
	text := r.AppendText(nil)
	om := r.appendOpenMetrics(nil, false)
	proto := r.appendProto(nil)
	om2 := r.appendOpenMetrics2(nil, escapeUnderscores)
	h, h2 := r.Handler(), r.Handler(WithOpenMetrics2())
	for _, tc := range []struct {
		name, accept, encoding string
		size                   int
	}{
		{"Plain", "", "", len(text)},
		{"Gzip", "", "gzip", len(text)},
		{"OpenMetrics", acceptPrometheus3, "", len(om)},
		{"OpenMetricsGzip", acceptPrometheus3, "gzip", len(om)},
		{"Proto", acceptPrometheus2Proto, "", len(proto)},
		{"ProtoGzip", acceptPrometheus2Proto, "gzip", len(proto)},
		{"OpenMetrics2", acceptPrometheusOM2, "", len(om2)},
		{"OpenMetrics2Gzip", acceptPrometheusOM2, "gzip", len(om2)},
	} {
		h := h
		if strings.HasPrefix(tc.name, "OpenMetrics2") {
			h = h2
		}
		b.Run(tc.name, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			if tc.encoding != "" {
				req.Header.Set("Accept-Encoding", tc.encoding)
			}
			w := &headerWriter{header: make(http.Header)}
			b.SetBytes(int64(tc.size))
			b.ReportAllocs()
			for b.Loop() {
				clear(w.header)
				h.ServeHTTP(w, req)
			}
		})
	}
}

func BenchmarkHandlerHuge(b *testing.B) {
	r := NewRegistry()
	cv := Must(r.Scope().CounterVec("http_server_requests_total", "Requests.", []string{"procedure", "code", "instance"}, WithMaxSeries(0)))
	for i := range 400_000 {
		cv.With(fmt.Sprintf("/svc.v1.Service/Method%d", i/10), fmt.Sprint(200+i%10), "host-0123456789").Add(uint64(i))
	}
	h := r.Handler()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := &headerWriter{header: make(http.Header)}
	h.ServeHTTP(w, req)
	b.SetBytes(int64(len(r.AppendText(nil))))
	b.ReportAllocs()
	for b.Loop() {
		clear(w.header)
		h.ServeHTTP(w, req)
	}
}
