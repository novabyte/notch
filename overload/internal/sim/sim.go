// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package sim simulates a server protected by an overload.Throttle in virtual
// time, on one goroutine, so that its tests check what the throttle does
// under overload, repeatably and faster than real time.
//
// The server is a pool of workers serving requests in arrival order, such
// as a pool of database connections, behind an HTTP handler that records
// what httpmetrics does: the latency of each request in
// http_server_request_duration_seconds and the requests in flight in
// http_server_active_requests. It also records the time each request waited
// for a worker in server_worker_wait_seconds, and the requests waiting for
// a worker or holding one in server_worker_requests. Requests arrive at
// random (a Poisson process) at the rate of each phase. Clients give up
// after a timeout: a request still queued then leaves the queue when it
// reaches a worker, without being served, and is recorded with the time it
// waited, as a handler that watches its context would; a request served
// after the timeout is wasted work. The throttle reads its heuristics from
// the registry the server records into, and steps at a fixed interval of
// virtual time.
//
// A phase can mix in an attacker's slow clients, which take a while to send
// the bodies of their requests and never give up. The handler reads a
// request's body before it waits for a worker, so they hold requests in
// flight, and make their latency long, without taking any of the workers.
//
// A phase can also spread its legitimate requests over clients, mark a
// share of them Low priority, and add an attacker's requests that cost what
// legitimate ones do: from one heavy client, or spread over a botnet's
// clients. With Config.Fair, the throttle sees each request's client.
package sim

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/overload"
)

// WaitHistogram is the histogram of the time requests waited for a worker,
// and WorkerGauge the gauge of the requests waiting for one or holding one.
const (
	WaitHistogram = "server_worker_wait_seconds"
	WorkerGauge   = "server_worker_requests"
)

// A Phase is a stretch of time with a constant offered load and service
// time.
type Phase struct {
	Name     string
	Duration time.Duration
	// Rate is the requests per second offered, slow clients included.
	Rate float64
	// Service is the mean time a worker takes to serve a request: half of it
	// fixed, the other half exponentially distributed.
	Service time.Duration
	// SlowShare is the share of the requests sent by an attacker's slow
	// clients, which take SlowFor to send their bodies.
	SlowShare float64
	SlowFor   time.Duration
	// Clients is the number of clients the legitimate requests come from,
	// each sending as many on average; 0 sends them without a client.
	Clients int
	// LowShare is the share of the legitimate requests at Low priority.
	LowShare float64
	// Heavy is the requests per second of an attacker's one heavy client,
	// on top of Rate.
	Heavy float64
	// BotRate is the requests per second of an attacker's botnet, spread
	// over Bots clients, on top of Rate.
	BotRate float64
	Bots    int
	// RetryProb is the probability a shed legitimate request is retried
	// once after RetryDelay (simulating closed-loop client retries).
	RetryProb  float64
	RetryDelay time.Duration
}

// Config describes a simulation.
type Config struct {
	Workers int
	Timeout time.Duration
	// SLO is the latency within which a served request counts as good.
	SLO    time.Duration
	Phases []Phase
	Seed   uint64
	// Buckets are the bounds of the latency and wait histograms; nil is
	// notch.DefaultBuckets.
	Buckets []float64
	// Native gives the latency and wait histograms native buckets only, in
	// place of Buckets.
	Native bool
	// Throttle protects the server; nil runs it unprotected. Run advances
	// time with time.Sleep, so call it inside testing/synctest.Test.
	Throttle *overload.ThrottleConfig
	// Fair passes the throttle each request's client.
	Fair bool
	// Trace, if set, is called with the report of each step of the
	// throttle.
	Trace func(t time.Duration, rep overload.Report)
}

// A Result is what happened to the legitimate Normal requests of a phase, in
// requests per second, and the latencies their clients saw for those served
// before they gave up. Low requests count only in LowOffered and LowServed,
// and the attacker's in Attack and AttackServed.
type Result struct {
	Phase    string
	Offered  float64
	Shed     float64
	Served   float64
	Good     float64
	TimedOut float64
	P50, P99 time.Duration
	// Settled is the p99 latency of the requests that arrived after the
	// phase's first two seconds, once the throttle had time to adapt.
	Settled time.Duration
	// Limit is the throttle's median limit over the phase's steps (+Inf
	// while unlimited), and Blown the share of them its fuse was blown.
	Limit float64
	Blown float64
	// Attack is the attacker's requests per second, and AttackServed those
	// served.
	Attack, AttackServed float64
	// LowOffered and LowServed are the Low requests per second offered and
	// served.
	LowOffered, LowServed float64
	// Blows is how many times the throttle's fuse blew during the phase.
	Blows int
}

type kind uint8

const (
	legit kind = iota
	low
	slow
	heavy
	bot
)

type request struct {
	arrival, ready time.Duration
	kind           kind
	req            overload.Request
	lease          overload.Lease
	retried        bool
}

// completions is a min-heap of the times busy workers finish, with their
// requests.
type completions []work

type work struct {
	done time.Duration
	req  request
}

func (c completions) Len() int           { return len(c) }
func (c completions) Less(i, j int) bool { return c[i].done < c[j].done }
func (c completions) Swap(i, j int)      { c[i], c[j] = c[j], c[i] }
func (c *completions) Push(x any)        { *c = append(*c, x.(work)) }
func (c *completions) Pop() any {
	old := *c
	w := old[len(old)-1]
	*c = old[:len(old)-1]
	return w
}

type phaseStats struct {
	offered, shed, served, good, timedOut int
	attack, attackServed                  int
	lowOffered, lowServed                 int
	latencies, settled                    []time.Duration
	limits                                []float64
	blown, blows                          int
}

// Run runs the simulation and returns the results of its phases.
func Run(cfg Config) ([]Result, error) {
	if cfg.Workers < 1 {
		return nil, fmt.Errorf("%w: sim Workers %d", notch.ErrInvalid, cfg.Workers)
	}
	if cfg.Timeout < 0 || cfg.SLO < 0 {
		return nil, fmt.Errorf("%w: sim negative duration", notch.ErrInvalid)
	}
	if len(cfg.Phases) == 0 {
		return nil, fmt.Errorf("%w: sim requires at least one phase", notch.ErrInvalid)
	}
	for i, p := range cfg.Phases {
		if p.Duration <= 0 ||
			!(p.Rate >= 0 && !math.IsInf(p.Rate, 0)) ||
			p.Service < 0 || !(p.Heavy >= 0 && !math.IsInf(p.Heavy, 0)) || p.SlowFor < 0 ||
			p.Clients < 0 || p.Bots < 0 ||
			!(p.BotRate >= 0 && !math.IsInf(p.BotRate, 0)) ||
			!(p.SlowShare >= 0 && p.SlowShare < 1) ||
			!(p.LowShare >= 0 && p.LowShare <= 1) ||
			!(p.RetryProb >= 0 && p.RetryProb <= 1) ||
			p.RetryDelay < 0 ||
			p.BotRate > 0 && p.Bots < 1 {
			return nil, fmt.Errorf("%w: sim invalid phase %d (%q)", notch.ErrInvalid, i, p.Name)
		}
	}
	reg := notch.NewRegistry()
	buckets := cfg.Buckets
	if buckets == nil {
		buckets = notch.DefaultBuckets()
	}
	opts := []notch.Option{notch.WithUnit("seconds")}
	if cfg.Native {
		buckets, opts = nil, append(opts, notch.WithNativeBuckets())
	}
	scope := reg.Scope()
	lat, err := scope.HistogramVec("http_server_request_duration_seconds", "Request latency.", []string{"error_type"}, buckets, opts...)
	if err != nil {
		return nil, err
	}
	active, err := scope.IntGauge("http_server_active_requests", "Requests in flight.")
	if err != nil {
		return nil, err
	}
	waited, err := scope.Histogram(WaitHistogram, "Time requests waited for a worker.", buckets, opts...)
	if err != nil {
		return nil, err
	}
	pooled, err := scope.IntGauge(WorkerGauge, "Requests waiting for a worker or holding one.")
	if err != nil {
		return nil, err
	}
	var t, clockAt time.Duration
	var throttle *overload.Throttle
	step := time.Duration(math.MaxInt64)
	if cfg.Throttle != nil {
		gc := *cfg.Throttle
		if throttle, err = overload.NewThrottle(reg.Scope(), gc); err != nil {
			return nil, err
		}
		defer throttle.Close()
		if gc.Interval == 0 {
			gc.Interval = 250 * time.Millisecond
		}
		step = gc.Interval
		throttle.Step()
	}
	syncClock := func() {
		if throttle != nil && t > clockAt {
			time.Sleep(t - clockAt)
			clockAt = t
		}
	}

	// Separate arrival and service RNG streams so different throttle
	// policies with the same Seed see identical offered traffic.
	arrivalRNG := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	serviceRNG := rand.New(rand.NewPCG(cfg.Seed^0xbf58476d1ce4e5b9, cfg.Seed^0x94d049bb133111eb))
	stats := make([]phaseStats, len(cfg.Phases))
	ends := make([]time.Duration, len(cfg.Phases))
	var end time.Duration
	for i, p := range cfg.Phases {
		end += p.Duration
		ends[i] = end
	}
	phaseAt := func(at time.Duration) int {
		i, _ := slices.BinarySearch(ends, at+1)
		return min(i, len(ends)-1)
	}
	service := func(p Phase) time.Duration {
		half := float64(p.Service) / 2
		return time.Duration(half + serviceRNG.ExpFloat64()*half)
	}
	clientKeys := func(prefix string, n int) []string {
		keys := make([]string, n)
		for i := range keys {
			keys[i] = prefix + strconv.Itoa(i)
		}
		return keys
	}
	legitKeys, botKeys := map[int][]string{}, map[int][]string{}
	for _, p := range cfg.Phases {
		if legitKeys[p.Clients] == nil {
			legitKeys[p.Clients] = clientKeys("client", p.Clients)
		}
		if botKeys[p.Bots] == nil {
			botKeys[p.Bots] = clientKeys("bot", p.Bots)
		}
	}
	nextArrival := func(from time.Duration) time.Duration {
		for {
			i := phaseAt(from)
			r := cfg.Phases[i].Rate + cfg.Phases[i].Heavy + cfg.Phases[i].BotRate
			if r <= 0 {
				if from >= end {
					return end
				}
				from = ends[i]
				continue
			}
			next := from + time.Duration(arrivalRNG.ExpFloat64()/r*float64(time.Second))
			// The process is memoryless: a draw that crosses into the next
			// phase starts again there, at its rate.
			if next > ends[i] && i < len(ends)-1 {
				from = ends[i]
				continue
			}
			return next
		}
	}

	var queue []request
	busy := &completions{}
	uploads := &completions{}
	retries := &completions{}
	arrival := nextArrival(0)
	nextStep := step
	wasBlown := false
	finish := func(w work) {
		active.Add(-1)
		pooled.Add(-1)
		d := w.done - w.req.arrival
		lat.With("").Observe(d.Seconds())
		if d > cfg.Timeout {
			w.req.lease.DoneError()
		} else {
			w.req.lease.Done()
		}
		// Attribute outcome to arrival phase so Served never exceeds Offered.
		arrPhase := phaseAt(w.req.arrival)
		ps := &stats[arrPhase]
		switch w.req.kind {
		case slow:
			ps.attackServed++
			return
		case heavy, bot:
			if d <= cfg.Timeout {
				ps.attackServed++
			}
			return
		case low:
			if d <= cfg.Timeout {
				ps.lowServed++
			}
			return
		}
		if d > cfg.Timeout {
			ps.timedOut++
			return
		}
		ps.served++
		ps.latencies = append(ps.latencies, d)
		if w.req.arrival >= ends[arrPhase]-cfg.Phases[arrPhase].Duration+2*time.Second {
			ps.settled = append(ps.settled, d)
		}
		if d <= cfg.SLO {
			ps.good++
		}
	}
	// startNext hands a free worker the next request clients still wait
	// for, dropping those they gave up on.
	startNext := func() {
		for len(queue) > 0 {
			r := queue[0]
			queue = queue[1:]
			waited.Observe((t - r.ready).Seconds())
			if r.kind != slow && t-r.arrival > cfg.Timeout {
				active.Add(-1)
				pooled.Add(-1)
				lat.With("timeout").Observe((t - r.arrival).Seconds())
				r.lease.DoneError()
				if r.kind == legit {
					stats[phaseAt(r.arrival)].timedOut++
				}
				continue
			}
			heap.Push(busy, work{done: t + service(cfg.Phases[phaseAt(t)]), req: r})
			return
		}
	}
	enqueue := func(r request) {
		pooled.Add(1)
		queue = append(queue, r)
		if busy.Len() < cfg.Workers {
			startNext()
		}
	}

	admitRequest := func(p Phase, ps *phaseStats, k kind, req overload.Request, retried bool) {
		var lease overload.Lease
		if throttle != nil {
			syncClock()
			var dec overload.Decision
			lease, dec = throttle.Acquire(req)
			if !dec.Admitted {
				if k == legit {
					ps.shed++
					if !retried && p.RetryProb > 0 && arrivalRNG.Float64() < p.RetryProb {
						delay := p.RetryDelay
						if delay == 0 {
							delay = dec.RetryAfter
						}
						if delay > 0 && t+delay < end {
							heap.Push(retries, work{done: t + delay, req: request{kind: k, req: req, retried: true}})
						}
					}
				}
				return
			}
		}
		active.Add(1)
		r := request{arrival: t, ready: t, kind: k, req: req, lease: lease, retried: retried}
		if k == slow {
			heap.Push(uploads, work{done: t + p.SlowFor, req: r})
			return
		}
		enqueue(r)
	}

	for {
		next := min(arrival, nextStep)
		if busy.Len() > 0 {
			next = min(next, (*busy)[0].done)
		}
		if uploads.Len() > 0 {
			next = min(next, (*uploads)[0].done)
		}
		if retries.Len() > 0 {
			next = min(next, (*retries)[0].done)
		}
		if next >= end {
			break
		}
		t = next
		switch {
		case busy.Len() > 0 && (*busy)[0].done == t:
			finish(heap.Pop(busy).(work))
			startNext()
		case uploads.Len() > 0 && (*uploads)[0].done == t:
			r := heap.Pop(uploads).(work).req
			r.ready = t
			enqueue(r)
		case retries.Len() > 0 && (*retries)[0].done == t:
			rw := heap.Pop(retries).(work)
			p := cfg.Phases[phaseAt(t)]
			ps := &stats[phaseAt(t)]
			ps.offered++
			admitRequest(p, ps, rw.req.kind, rw.req.req, true)
		case arrival == t:
			arrival = nextArrival(t)
			p := cfg.Phases[phaseAt(t)]
			ps := &stats[phaseAt(t)]
			k, req := legit, overload.Request{}
			if extra := p.Heavy + p.BotRate; extra > 0 {
				switch x := arrivalRNG.Float64() * (p.Rate + extra); {
				case x < p.Heavy:
					k, req.Key = heavy, "heavy"
				case x < extra:
					k, req.Key = bot, botKeys[p.Bots][arrivalRNG.IntN(p.Bots)]
				}
			}
			if k == legit {
				if p.SlowShare > 0 && arrivalRNG.Float64() < p.SlowShare {
					k = slow
				} else if p.LowShare > 0 && arrivalRNG.Float64() < p.LowShare {
					k, req.Priority = low, overload.Low
				}
				if p.Clients > 0 {
					req.Key = legitKeys[p.Clients][arrivalRNG.IntN(p.Clients)]
				}
			}
			switch k {
			case legit:
				ps.offered++
			case low:
				ps.lowOffered++
			default:
				ps.attack++
			}
			if !cfg.Fair {
				req.Key = ""
			}
			admitRequest(p, ps, k, req, false)
		default:
			syncClock()
			nextStep += step
			rep := throttle.Step()
			ps := &stats[phaseAt(t)]
			ps.limits = append(ps.limits, rep.Limit)
			if rep.Blown {
				ps.blown++
				if !wasBlown {
					ps.blows++
				}
			}
			wasBlown = rep.Blown
			if cfg.Trace != nil {
				cfg.Trace(t, rep)
			}
		}
	}

	results := make([]Result, len(cfg.Phases))
	for i, p := range cfg.Phases {
		ps := stats[i]
		secs := p.Duration.Seconds()
		r := Result{
			Phase:    p.Name,
			Offered:  float64(ps.offered) / secs,
			Shed:     float64(ps.shed) / secs,
			Served:   float64(ps.served) / secs,
			Good:     float64(ps.good) / secs,
			TimedOut: float64(ps.timedOut) / secs,
			Limit:    math.NaN(),
			Blown:    math.NaN(),

			Attack:       float64(ps.attack) / secs,
			AttackServed: float64(ps.attackServed) / secs,
			LowOffered:   float64(ps.lowOffered) / secs,
			LowServed:    float64(ps.lowServed) / secs,
			Blows:        ps.blows,
		}
		if len(ps.latencies) > 0 {
			slices.Sort(ps.latencies)
			r.P50 = ps.latencies[(len(ps.latencies)-1)/2]
			r.P99 = ps.latencies[(len(ps.latencies)-1)*99/100]
		}
		if len(ps.settled) > 0 {
			slices.Sort(ps.settled)
			r.Settled = ps.settled[(len(ps.settled)-1)*99/100]
		}
		if n := len(ps.limits); n > 0 {
			slices.Sort(ps.limits)
			r.Limit = ps.limits[(n-1)/2]
			r.Blown = float64(ps.blown) / float64(n)
		}
		results[i] = r
	}
	return results, nil
}

// Overload is the main scenario: a pool of 16 workers serving
// requests in 10ms on average (1600 per second), offered half its capacity,
// then twice, then four times when its service time doubles. Then its
// service time grows to 150ms, as if a dependency browned out: requests
// miss the SLO however few there are, so cutting the rate can't help. Then
// it's offered half its capacity again. Clients give up after a second, and
// the SLO is 100ms.
func Overload(seed uint64, th *overload.ThrottleConfig) Config {
	return Config{
		Workers: 16,
		Timeout: time.Second,
		SLO:     100 * time.Millisecond,
		Seed:    seed,
		Phases: []Phase{
			{Name: "normal", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
			{Name: "spike 2x", Duration: 20 * time.Second, Rate: 3200, Service: 10 * time.Millisecond},
			{Name: "slowdown 4x", Duration: 10 * time.Second, Rate: 3200, Service: 20 * time.Millisecond},
			{Name: "brownout", Duration: 20 * time.Second, Rate: 800, Service: 150 * time.Millisecond},
			{Name: "recovery", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
		},
		Throttle: th,
	}
}

// SlowService is Overload with the same capacity from 48 workers that take
// three times as long, a third of the SLO on average (30ms, 60ms in the
// slowdown, 450ms in the brownout): its latency sits near the SLO even
// unloaded, and its workers' requests spend a third of it in the pool.
func SlowService(seed uint64, th *overload.ThrottleConfig) Config {
	cfg := Overload(seed, th)
	cfg.Workers = 48
	for i := range cfg.Phases {
		cfg.Phases[i].Service *= 3
	}
	return cfg
}

// Transient is the server of SlowService offered half its capacity, then
// 1200 requests per second for 10 seconds while its service time doubles,
// half again what its workers then complete, then 1200 per second for a
// minute once its service time is restored, three quarters of its capacity:
// a transient slowdown, after which a throttle should let the traffic
// through again.
func Transient(seed uint64, th *overload.ThrottleConfig) Config {
	cfg := SlowService(seed, th)
	cfg.Phases = []Phase{
		{Name: "normal", Duration: 10 * time.Second, Rate: 800, Service: 30 * time.Millisecond},
		{Name: "slowdown", Duration: 10 * time.Second, Rate: 1200, Service: 60 * time.Millisecond},
		{Name: "restored", Duration: 60 * time.Second, Rate: 1200, Service: 30 * time.Millisecond},
	}
	return cfg
}

// SlowClients is the probe of slow clients: the server of Overload,
// offered 800 legitimate requests per second, half its capacity, while for
// 30 seconds an attacker's slow clients add share of the requests, each
// taking slowFor to send its body; then the legitimate ones alone until the
// slow ones are done and for 10 seconds more. Slow clients take none of the
// workers, so the server has capacity to spare throughout, and a throttle
// that sheds requests only harms the legitimate ones.
func SlowClients(seed uint64, th *overload.ThrottleConfig, share float64, slowFor time.Duration) Config {
	cfg := Overload(seed, th)
	cfg.Phases = []Phase{
		{Name: "before", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
		{Name: "attack", Duration: 30 * time.Second, Rate: 800 / (1 - share), Service: 10 * time.Millisecond, SlowShare: share, SlowFor: slowFor},
		{Name: "after", Duration: 10*time.Second + slowFor, Rate: 800, Service: 10 * time.Millisecond},
	}
	return cfg
}

// Idle is the server of Overload offered half its capacity, then twice it
// for 10 seconds, then nothing for 10 seconds, then half its capacity again:
// a throttle shouldn't blow its fuse while the server is idle.
func Idle(seed uint64, th *overload.ThrottleConfig) Config {
	cfg := Overload(seed, th)
	cfg.Phases = []Phase{
		{Name: "normal", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
		{Name: "spike 2x", Duration: 10 * time.Second, Rate: 3200, Service: 10 * time.Millisecond},
		{Name: "idle", Duration: 10 * time.Second, Service: 10 * time.Millisecond},
		{Name: "after", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond},
	}
	return cfg
}

// Flood is the server of Overload offered 800 legitimate requests per
// second from 100 clients, half its capacity, while for 30 seconds an
// attacker adds 4800 requests per second that cost what legitimate ones
// do, three times its capacity: from one heavy client, or spread over bots
// clients, each then sending about what a legitimate one does. With fair,
// the throttle sees each request's client.
func Flood(seed uint64, th *overload.ThrottleConfig, fair bool, bots int) Config {
	cfg := Overload(seed, th)
	cfg.Fair = fair
	attack := Phase{Name: "attack", Duration: 30 * time.Second, Rate: 800, Service: 10 * time.Millisecond, Clients: 100}
	if bots > 0 {
		attack.BotRate, attack.Bots = 4800, bots
	} else {
		attack.Heavy = 4800
	}
	cfg.Phases = []Phase{
		{Name: "before", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond, Clients: 100},
		attack,
		{Name: "after", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond, Clients: 100},
	}
	return cfg
}

// Priorities is the spike of Overload with half the requests at Low
// priority: 1600 Normal and 1600 Low requests per second for 20 seconds,
// between 10 seconds of half that.
func Priorities(seed uint64, th *overload.ThrottleConfig) Config {
	cfg := Overload(seed, th)
	cfg.Phases = []Phase{
		{Name: "normal", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond, LowShare: 0.5},
		{Name: "spike 2x", Duration: 20 * time.Second, Rate: 3200, Service: 10 * time.Millisecond, LowShare: 0.5},
		{Name: "after", Duration: 10 * time.Second, Rate: 800, Service: 10 * time.Millisecond, LowShare: 0.5},
	}
	return cfg
}

// Protection is the throttle configuration with a latency heuristic: the
// p99 latency of the server's requests against the SLO, cut from the
// throughput, both read from its metrics.
func Protection(slo time.Duration) *overload.ThrottleConfig {
	return &overload.ThrottleConfig{
		Heuristics: []overload.Heuristic{{
			Name:      "http_p99",
			Signal:    overload.Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15),
			Threshold: slo.Seconds(),
		}},
		Throughput: overload.HTTPThroughput(),
	}
}

// Saturation is the throttle configuration with SaturationHeuristics of the
// workers: the p99 of the time requests waited for a worker, and the time
// requests spend waiting for or holding a worker by Little's law, cut from
// the throughput.
func Saturation(slo time.Duration) *overload.ThrottleConfig {
	return &overload.ThrottleConfig{
		Heuristics: overload.SaturationHeuristics(slo, WaitHistogram, WorkerGauge),
		Throughput: overload.HTTPThroughput(),
	}
}
