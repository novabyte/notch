// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/httpmetrics"
	"github.com/novabyte/notch/overload"
)

var (
	soakTime = flag.Duration("soak", 0, "how long TestSoak runs (default 1s, 250ms with -short)")
	soakSeed = flag.Uint64("soak.seed", 0, "seed of TestSoak's random inputs (default random)")
)

func soakDuration() time.Duration {
	if d := *soakTime; d != 0 {
		return d
	}
	if testing.Short() {
		return 250 * time.Millisecond
	}
	return time.Second
}

// TestSoak runs a real HTTP/Connect/gRPC server protected by Throttle.Wrap,
// httpmetrics.Server, and a bounded worker semaphore under concurrent fault
// waves (pool saturation, slow downstream stalls, server 500s, gRPC
// UNAVAILABLE, Classify panics, context cancellations, abusive fair-share
// keys, Low/Normal/Critical priorities, live SetMode toggles, and concurrent
// Prometheus scrapes), then verifies strict zero-leak, full-open recovery on
// calm traffic.
func TestSoak(t *testing.T) {
	dur := soakDuration()
	seed := *soakSeed
	if seed == 0 {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(time.Now().UnixNano()))
		seed = binary.LittleEndian.Uint64(b[:])
	}
	t.Logf("seed %d, duration %v", seed, dur)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("failed with seed %d: run with -soak.seed=%d for the same random inputs", seed, seed)
		}
	})

	reg := notch.NewRegistry()
	scope := reg.Scope()

	dbWait := notch.Must(scope.Histogram("db_wait_seconds", "Time requests waited for a DB slot.",
		notch.DurationBuckets(time.Millisecond, 2*time.Millisecond, 5*time.Millisecond, 10*time.Millisecond, 25*time.Millisecond, 50*time.Millisecond, 100*time.Millisecond),
		notch.WithUnit("seconds"),
	))
	dbInFlight := notch.Must(scope.IntGauge("db_requests", "Requests waiting for or holding a DB slot."))
	dbSem := make(chan struct{}, 8)
	var dbActive atomic.Int64
	acquireDB := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		dbInFlight.Add(1)
		start := time.Now()
		select {
		case dbSem <- struct{}{}:
			dbActive.Add(1)
			dbWait.ObserveDuration(time.Since(start))
			return nil
		case <-ctx.Done():
			dbInFlight.Add(-1)
			dbWait.ObserveDuration(time.Since(start))
			return ctx.Err()
		}
	}
	releaseDB := func() {
		<-dbSem
		dbActive.Add(-1)
		dbInFlight.Add(-1)
	}

	hm, err := httpmetrics.NewServer(scope, httpmetrics.ServerConfig{
		Route: func(r *http.Request) string { return r.URL.Path },
	})
	if err != nil {
		t.Fatal(err)
	}

	var chaos atomic.Bool
	var classifyPanics atomic.Int64
	var shedCount atomic.Int64
	var criticalAdmitted atomic.Int64
	var lowSeen atomic.Int64
	var modeFlips atomic.Int64
	var scrapeCount atomic.Int64

	th, err := overload.NewThrottle(scope, overload.ThrottleConfig{
		Heuristics:  overload.SaturationHeuristics(15*time.Millisecond, "db_wait_seconds", "db_requests"),
		Throughput:  overload.HTTPThroughput(),
		Interval:    50 * time.Millisecond,
		MinLimit:    2,
		MaxInFlight: 64,
		Logger:      slog.New(slog.DiscardHandler),
		Classify: func(r *http.Request) overload.Request {
			if r.Header.Get("X-Panic-Classify") == "1" {
				classifyPanics.Add(1)
				panic("injected classify panic")
			}
			var p overload.Priority
			switch r.Header.Get("X-Priority") {
			case "low":
				p = overload.Low
			case "critical":
				p = overload.Critical
			default:
				p = overload.Normal
			}
			return overload.Request{
				Key:      r.Header.Get("X-Client"),
				Priority: p,
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer th.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		if err := acquireDB(r.Context()); err != nil {
			http.Error(w, "canceled", http.StatusRequestTimeout)
			return
		}
		defer releaseDB()

		if chaos.Load() {
			switch r.Header.Get("X-Fault") {
			case "slow":
				timer := time.NewTimer(35 * time.Millisecond)
				select {
				case <-timer.C:
				case <-r.Context().Done():
					timer.Stop()
					http.Error(w, "canceled", http.StatusRequestTimeout)
					return
				}
			case "err500":
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			case "grpc-unavail":
				w.Header().Set("Content-Type", "application/grpc")
				w.Header().Set("Grpc-Status", "14")
				w.WriteHeader(http.StatusOK)
				return
			}
		}

		if r.Header.Get("X-Priority") == "critical" {
			criticalAdmitted.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("ok"))
		}
	})

	srv := httptest.NewServer(th.Wrap(hm.Wrap(mux)))
	defer srv.Close()

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 128,
			MaxConnsPerHost:     128,
		},
		Timeout: 2 * time.Second,
	}
	defer client.CloseIdleConnections()

	runCtx, stopRun := context.WithCancel(context.Background())
	var runWG sync.WaitGroup
	runWG.Add(1)
	go func() {
		defer runWG.Done()
		th.Run(runCtx)
	}()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Wave controller: drives chaos phases and live mode toggles, ensuring at
	// least one chaos phase runs immediately even in short soak runs.
	chaos.Store(true)
	wg.Add(1)
	go func() {
		defer wg.Done()
		rng := rand.New(rand.NewPCG(seed, 1))
		ticker := time.NewTicker(80 * time.Millisecond)
		defer ticker.Stop()
		ticks := 0
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				ticks++
				if ticks%3 == 0 {
					chaos.Store(false)
					th.SetMode(overload.ModeEnforce)
				} else {
					chaos.Store(true)
					switch rng.IntN(6) {
					case 0:
						th.SetMode(overload.ModeDryRun)
						modeFlips.Add(1)
					case 1:
						th.SetMode(overload.ModeOff)
						modeFlips.Add(1)
					default:
						th.SetMode(overload.ModeEnforce)
						modeFlips.Add(1)
					}
				}
			}
		}
	}()

	// Concurrent Prometheus scraper verifying valid output and bounded InFlight.
	metricsHandler := reg.Handler()
	wg.Add(1)
	go func() {
		defer wg.Done()
		var buf []byte
		omReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		omReq.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
		ticker := time.NewTicker(30 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				buf = reg.AppendText(buf[:0])
				rec := httptest.NewRecorder()
				metricsHandler.ServeHTTP(rec, omReq)
				scrapeCount.Add(1)
				if th.InFlight() < 0 {
					t.Errorf("negative InFlight observed during scrape: %d", th.InFlight())
				}
			}
		}
	}()

	// Concurrent HTTP/Connect/gRPC/HEAD workers driving overload and faults.
	const workers = 16
	for id := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(id+10)))
			keys := []string{"", "abuser", "abuser", "q0", "q1", "q2"}
			for {
				select {
				case <-stop:
					return
				default:
				}

				inChaos := chaos.Load()
				ctx := context.Background()
				var cancel context.CancelFunc
				if inChaos && rng.IntN(10) == 0 {
					ctx, cancel = context.WithTimeout(ctx, 10*time.Millisecond)
				}

				method := http.MethodPost
				var body io.Reader = bytes.NewReader([]byte(`{}`))
				proto := rng.IntN(4)
				if proto == 3 {
					method = http.MethodHead
					body = nil
				}

				req, err := http.NewRequestWithContext(ctx, method, srv.URL+"/work", body)
				if err != nil {
					if cancel != nil {
						cancel()
					}
					continue
				}

				switch proto {
				case 0:
					req.Header.Set("Content-Type", "application/json")
				case 1:
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Connect-Protocol-Version", "1")
				case 2:
					req.Header.Set("Content-Type", "application/grpc")
				}

				req.Header.Set("X-Client", keys[rng.IntN(len(keys))])
				switch rng.IntN(6) {
				case 0:
					req.Header.Set("X-Priority", "low")
					lowSeen.Add(1)
				case 1:
					req.Header.Set("X-Priority", "critical")
				default:
					req.Header.Set("X-Priority", "normal")
				}

				fault := ""
				if inChaos {
					switch rng.IntN(8) {
					case 0, 1, 2, 3:
						fault = "slow"
						req.Header.Set("X-Fault", fault)
					case 4:
						fault = "err500"
						req.Header.Set("X-Fault", fault)
					case 5:
						fault = "grpc-unavail"
						req.Header.Set("X-Fault", fault)
					case 6:
						req.Header.Set("X-Panic-Classify", "1")
					}
				}

				resp, err := client.Do(req)
				if cancel != nil {
					cancel()
				}
				if err != nil {
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				grpcStatus := resp.Header.Get("Grpc-Status")
				if resp.StatusCode == http.StatusServiceUnavailable ||
					resp.StatusCode == http.StatusTooManyRequests ||
					(fault != "grpc-unavail" && (grpcStatus == "8" || grpcStatus == "14")) {
					shedCount.Add(1)
				}
			}
		}(id)
	}

	time.Sleep(dur)
	close(stop)
	wg.Wait()

	// All client goroutines stopped: verify zero resource leaks immediately.
	if got := th.InFlight(); got != 0 {
		t.Fatalf("Throttle.InFlight leaked after soak: %d", got)
	}
	if got := dbActive.Load(); got != 0 {
		t.Fatalf("DB semaphore leaked after soak: %d", got)
	}

	// Mandatory post-soak calm recovery verification: force ModeEnforce, clear
	// chaos faults, flush any unread chaos-phase observations via Step(), and
	// assert the throttle fully reopens (+Inf, not blown, state="open") and
	// admits 100% of Normal and Low traffic across all keys and wire protocols.
	chaos.Store(false)
	th.SetMode(overload.ModeEnforce)
	th.Step()

	deadline := time.Now().Add(10 * time.Second)
	recovered := false
	for time.Now().Before(deadline) {
		if !th.Blown() && math.IsInf(th.Limit(), 1) {
			recovered = true
			break
		}
		// Send a light healthy probe so recovery steps observe healthy latency.
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/work", nil)
		req.Header.Set("X-Client", "probe")
		if resp, err := client.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("throttle wedged after soak: limit=%v blown=%v (want +Inf, false)", th.Limit(), th.Blown())
	}

	// Verify 100% admission on calm traffic across HTTP, Connect, gRPC, Normal,
	// Low, quiet, and formerly-abusive keys.
	for _, tc := range []struct {
		key, prio, ct, connect string
	}{
		{"q0", "normal", "application/json", ""},
		{"q0", "low", "application/json", ""},
		{"abuser", "normal", "application/json", ""},
		{"abuser", "low", "application/json", ""},
		{"q1", "normal", "application/json", "1"},
		{"q1", "low", "application/grpc", ""},
	} {
		for range 3 {
			req, err := http.NewRequest(http.MethodPost, srv.URL+"/work", bytes.NewReader([]byte(`{}`)))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", tc.ct)
			if tc.connect != "" {
				req.Header.Set("Connect-Protocol-Version", tc.connect)
			}
			req.Header.Set("X-Client", tc.key)
			req.Header.Set("X-Priority", tc.prio)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("post-recovery request failed (%+v): %v", tc, err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("post-recovery request shed (%+v): status=%d grpc=%q", tc, resp.StatusCode, resp.Header.Get("Grpc-Status"))
			}
		}
	}

	text := string(reg.AppendText(nil))
	if !strings.Contains(text, `overload_state{state="open"} 1`) {
		t.Fatalf("post-recovery scrape did not report overload_state{state=\"open\"} 1:\n%s", text)
	}

	stopRun()
	runWG.Wait()

	if got := th.InFlight(); got != 0 {
		t.Fatalf("Throttle.InFlight non-zero after shutdown: %d", got)
	}
	if got := dbActive.Load(); got != 0 {
		t.Fatalf("DB semaphore non-zero after shutdown: %d", got)
	}

	t.Logf("soak stats: shed=%d classify_panics=%d critical=%d low=%d mode_flips=%d scrapes=%d",
		shedCount.Load(), classifyPanics.Load(), criticalAdmitted.Load(), lowSeen.Load(), modeFlips.Load(), scrapeCount.Load())

	for _, p := range []struct {
		name string
		got  int64
	}{
		{"shed", shedCount.Load()},
		{"classify_panics", classifyPanics.Load()},
		{"critical", criticalAdmitted.Load()},
		{"low", lowSeen.Load()},
		{"mode_flips", modeFlips.Load()},
		{"scrapes", scrapeCount.Load()},
	} {
		if p.got == 0 {
			t.Errorf("soak path %q was never reached", p.name)
		}
	}
}
