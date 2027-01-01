// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// ThrottleConfig configures a Throttle. The zero value of a field picks its
// default.
type ThrottleConfig struct {
	// Heuristics are the signals of overload the throttle reads at every
	// step, from the registry of its scope or from functions (see
	// SaturationHeuristics and Func). A step where one of them is hot is an
	// overload step.
	Heuristics []Heuristic

	// Throughput is the rate at which the server completes requests, such
	// as HTTPThroughput. An overload step cuts the limit to a fraction of
	// the throughput, the server's capacity while it's overloaded, which
	// the throttle then remembers: steps that aren't hot regain half the
	// distance to it at once. Without it, or while it has no value, as
	// when it names a metric the registry doesn't have, the throttle cuts
	// from the rate of the requests it admits, which overestimates what an
	// overloaded server completes.
	Throughput Signal

	// Interval is the time between the steps of Run, at least 1ms. Default
	// 250ms.
	Interval time.Duration

	// MinLimit and MaxLimit bound the requests per second the throttle
	// admits. Defaults 1 and +Inf (unlimited).
	MinLimit, MaxLimit float64

	// InitialLimit is the limit before the first overload step. Default
	// MaxLimit, so that the throttle admits every request until the server
	// shows signs of overload. A lower one is only where the throttle
	// starts: steps that aren't hot raise the limit from there, and once
	// the server completes well under it, the throttle stops limiting
	// (MaxLimit), as it does after an overload.
	InitialLimit float64

	// Burst is how much traffic at the current limit may arrive at once, as
	// a duration: an idle throttle admits 1 + Limit × Burst requests at
	// once. Default 50ms.
	Burst time.Duration

	// Backoff is the smallest fraction of the throughput an overload step
	// cuts the limit to. A step cuts it to the throughput multiplied by the
	// ratio of its hottest heuristic's threshold to its value, between
	// Backoff and 0.95, unless the limit is lower already. A hot step that
	// follows a cut doesn't cut again if the heuristics clearly improved:
	// what queued before the cut is still completing. Default 0.7.
	Backoff float64

	// Increase is how fast the steps that don't cut the limit raise it
	// while the throttle limits, with sheds or without: those that aren't
	// hot, and the Slow ones (see Report.Slow), but not those that hold it
	// for a hot heuristic without a reading. Each regains half the distance
	// to the remembered capacity, or multiplies the limit by
	// 1 + Increase × (h-1)², at most 2, if that's more, where h is the
	// headroom of the heuristics that aren't Binary (the lowest ratio of a
	// threshold to its value), so the limit grows fast far from the
	// thresholds and slowly near them. A heuristic without a reading counts
	// with its last one. With only Binary heuristics, and on Slow steps,
	// the factor is 1 + Increase. Default 0.01.
	Increase float64

	// Fuse says when the throttle gives up cutting its limit. Every
	// overload step melts its fuse, as does every step where a heuristic
	// that was hot at its last reading, within the fuse's Window, has none,
	// but only while requests arrive: a step where nothing completed and
	// nothing was shed melts nothing. A blown fuse means the cuts didn't
	// bring the heuristics back under their thresholds, as when they're hot
	// for reasons the load doesn't change, such as a slow dependency: the
	// throttle then holds its limit at Backoff times what the server
	// completed over the fuse's window before the cuts lowered it (or
	// where it was, without a throughput), until the fuse heals, then
	// doubles the limit at every step that doesn't cut it, and doesn't cut
	// below the held limit until the overload is over. The defaults blow
	// it after a few seconds of overload the cuts didn't fix, but not on
	// the overload steps of a spike the throttle handles, or of its probing
	// around the capacity (see FusePolicy).
	Fuse FusePolicy

	// MaxClients is the number of clients (Request.Key) the throttle tracks
	// for fairness; the clients it has no room for share one fair share.
	// It forgets the clients without requests for 8 Intervals. Default
	// 10000.
	MaxClients int

	// Classify describes the request Wrap admits: the client it's from and
	// its priority. nil admits every request as Normal, from the anonymous
	// client. Wrap admits OPTIONS requests, such as CORS preflights, as
	// Critical, whatever Classify says.
	Classify func(*http.Request) Request

	// DryRun makes the throttle admit every request, while it steps and
	// decides as it would otherwise, and counts the requests it would have
	// shed in overload_would_shed_total rather than overload_shed_total, to
	// watch it on a server before it sheds anything. Since nothing is
	// shed, the server stays as overloaded as it is: the limits a dry run
	// reports are those the throttle would set from where the server is,
	// not those it would settle at.
	DryRun bool

	// Now returns the current time; nil is time.Now. Simulations set it to
	// drive the throttle, and its fuse, in virtual time.
	Now func() time.Time

	// Logger logs panic recoveries from Step. If nil, slog.Default() is used.
	Logger *slog.Logger
}

// ServerHeuristics returns heuristics of overload of a Go HTTP server
// instrumented with httpmetrics and collectors.RegisterGoRuntimeMetrics,
// whose metrics they read:
//
//   - http_p99: the 99th percentile of the latency of the requests completed
//     since its last value (http_server_request_duration_seconds), from at
//     least 15 requests, of which one slow request doesn't make it hot (see
//     Quantile), above target;
//   - sched_p99: the 99th percentile of the time goroutines waited to run
//     (go_sched_latencies_seconds, from RegisterGoRuntimeMetrics), above
//     target / 2: the CPUs are saturated. A CPU-bound server's requests
//     queue in the Go scheduler before their handlers start, where http_p99
//     doesn't see them.
//
// sched_p99 is never hot, and unresolved (see Reading.Unresolved), without
// RegisterGoRuntimeMetrics.
//
// Prefer SaturationHeuristics: http_p99 is hot whenever requests are slow,
// whatever the cause. The latency of a request includes reading its body
// and writing its response, so the 1% of requests whose clients send or
// read slowly make it hot, as do streams and a slow dependency, and the
// throttle then sheds the requests of every client though the server has
// capacity to spare. ServerHeuristics suits a server whose latency is its
// own work, as behind a proxy that buffers requests and responses, without
// streams, and with a target several times what its requests take.
func ServerHeuristics(target time.Duration) []Heuristic {
	return []Heuristic{
		{Name: "http_p99", Signal: Quantile("http_server_request_duration_seconds", 0.99).MinSamples(15), Threshold: target.Seconds()},
		schedHeuristic(target),
	}
}

// SaturationHeuristics returns heuristics of overload that measure how far
// a resource the server limits, such as its workers or its database
// connections, is saturated, rather than how long requests take, from two
// metrics the server records about the resource: wait, the histogram of the
// time requests waited for it, and inflight, the gauge of the requests
// waiting for it or holding it.
//
//   - wait_p99: WaitHeuristic(wait, target / 4);
//   - pool_inflight: the time requests spend waiting for or holding the
//     resource by Little's law, InFlight(inflight, wait + "_count", 20),
//     above target / 4;
//   - sched_p99, as in ServerHeuristics, which needs
//     collectors.RegisterGoRuntimeMetrics, but Binary: requests queue for
//     the CPUs, which a CPU-bound server may saturate before the resource.
//
// As long as the server reads a request before it waits for the resource,
// and releases the resource before it writes the response, slow clients
// change neither wait_p99 nor pool_inflight. While neither wait_p99 nor
// sched_p99 is hot, requests don't queue, so a hot pool_inflight only means
// slow requests, as when a dependency slows down: the throttle then doesn't
// cut its limit below the throughput (see Report.Slow).
//
// A server whose requests hold the resource for a good part of target / 4
// in normal operation, as when they take a third of the target or more,
// keeps pool_inflight near its threshold, and sheds much of the traffic
// that follows an overload: give it a target several times what its
// requests take.
func SaturationHeuristics(target time.Duration, wait, inflight string) []Heuristic {
	sched := schedHeuristic(target)
	sched.Binary = true
	return []Heuristic{
		WaitHeuristic(wait, target/4),
		{Name: "pool_inflight", Signal: InFlight(inflight, wait+"_count", 20), Threshold: target.Seconds() / 4},
		sched,
	}
}

// WaitHeuristic returns wait_p99: the 99th percentile of the time requests
// waited for a resource the server limits, such as a worker or a database
// connection, from at least 15 waits recorded in the histogram, above
// target. Requests wait only once the resource is saturated, so it's
// Binary, and a slow client doesn't make others wait as long as the server
// reads its request before it takes the resource and releases the resource
// before it writes the response.
//
// For the connections of a database/sql pool, collectors.RegisterDB
// records the time spent waiting but no histogram; the mean wait per
// request reads it:
//
//	overload.Heuristic{
//		Name:      "db_wait",
//		Signal:    overload.Ratio(overload.Rate("go_sql_wait_duration_seconds_total"), overload.HTTPThroughput()),
//		Threshold: 0.01,
//		Binary:    true,
//	}
func WaitHeuristic(histogram string, target time.Duration) Heuristic {
	return Heuristic{Name: "wait_p99", Signal: Quantile(histogram, 0.99).MinSamples(15), Threshold: target.Seconds(), Binary: true}
}

// ConcurrencyHeuristic returns inflight: the time requests spend in the
// server by Little's law (InFlight), from the requests in flight
// (http_server_active_requests) and the rate at which they complete
// (HTTPThroughput), scaled down while at most floor requests are in flight,
// above target. It rises as soon as requests pile up, a step or more before
// the latency of the requests that complete does.
//
// The requests in flight include those whose clients send or read slowly,
// so a client that holds about target times the throughput of requests open
// at once (50 at 1000 requests per second for 50ms) makes it hot. The
// timeouts of http.Server bound how long a client can hold one.
func ConcurrencyHeuristic(target time.Duration, floor int) Heuristic {
	return Heuristic{Name: "inflight", Signal: InFlight("http_server_active_requests", "http_server_request_duration_seconds_count", floor), Threshold: target.Seconds()}
}

func schedHeuristic(target time.Duration) Heuristic {
	return Heuristic{Name: "sched_p99", Signal: Quantile("go_sched_latencies_seconds", 0.99).MinSamples(100), Threshold: target.Seconds() / 2}
}

// HTTPThroughput is the rate of the requests an httpmetrics server
// completes, for ThrottleConfig.Throughput.
func HTTPThroughput() Signal {
	return Rate("http_server_request_duration_seconds_count")
}

// A Throttle protects a server from overload: it admits requests through a
// token bucket, kept in one atomic word by the generic cell rate algorithm
// (GCRA), whose rate it adapts at every step from heuristics it reads out of
// the server's notch metrics, or from functions. A step where a heuristic is
// hot cuts the rate below what the server actually completed, and melts the
// throttle's fuse (but see Report.Slow); the other steps raise it, until the
// server completes well under it and the throttle stops limiting (see
// ThrottleConfig.Increase). If overload persists despite the cuts, the fuse
// blows and the throttle holds its rate at a fraction of the server's
// capacity until the fuse heals. It fails open: once Run returns or a step
// panics it stops limiting at MaxLimit, and if nothing steps it for 8
// Intervals it admits every request.
//
// Allow and Admit are the only per-request work: the load of an atomic and
// the increment of a striped counter of the requests it admits while the
// rate is unlimited; otherwise a compare-and-swap on the bucket's word for
// the requests it admits (and on the client's, while the fair share is
// capped), and the increment of a striped counter of the requests it admits
// or sheds. They don't allocate, but for the first request of a client.
//
// A throttle records in its scope:
//
//   - overload_admitted_total{priority}: the requests it admitted, by
//     priority (critical, normal or low);
//   - overload_shed_total{priority,reason} (overload_would_shed_total in a
//     dry run): the requests it shed, by priority (normal or low) and
//     reason: limit, for its limit, share, for the client's fair share, or
//     priority, for a Low request while it sheds Normal ones;
//   - overload_limit: the requests per second it admits, +Inf while
//     unlimited;
//   - overload_capacity: the server's capacity it remembers, in requests
//     per second, 0 without one;
//   - overload_client_share: the fair share of a client, +Inf while
//     uncapped, and overload_clients, the clients it tracks;
//   - overload_heuristic_value{heuristic}, overload_heuristic_threshold and
//     overload_heuristic_unresolved{heuristic} (1 while its signal
//     names a metric the registry doesn't have, or one its type doesn't
//     fit), and overload_throughput_unresolved, the same for its
//     throughput;
//   - overload_step_duration_seconds: the time its steps took, and
//     overload_step_panics_total, the steps that panicked.
//
// Its counters and gauges are funcs of the values it keeps, so a scope
// holds one throttle until Close, which removes every series the throttle
// recorded: create the throttles of a registry in scopes with their own
// values of the same constant labels, such as
// scope.Tagged(notch.Labels{"throttle": name}).
type Throttle struct {
	cfg  ThrottleConfig
	now  func() time.Time
	obs  *observer
	tput *node
	lim  *bucket
	fuse fuse

	admitted [numPriorities]counter
	shed     [Critical][numReasons]counter

	// limitBits and capacityBits are the float64 bits of the limit and of
	// the remembered capacity, which Limit and the throttle's gauges read
	// without taking stepMu.
	limitBits      atomic.Uint64
	capacityBits   atomic.Uint64
	tputUnresolved atomic.Bool
	hints          atomic.Pointer[retryHints]

	// remove unregisters the throttle's funcs, and vecs hold its other
	// series, which Close deletes.
	remove    []func()
	vecs      []interface{ Reset() }
	closeOnce sync.Once
	values    []*notch.Gauge
	missing   []*notch.Gauge
	stepTime  *notch.Histogram

	binary     []bool
	staleAfter time.Duration
	clients    *clients
	// lastShed is when the throttle last shed a Normal request, in
	// nanoseconds since the bucket's base, and openAfter how long after its
	// last step Admit admits every request, in nanoseconds.
	lastShed  atomic.Int64
	openAfter int64
	panics    atomic.Uint64

	// stepMu serializes the steps, and guards the fields below. Nothing
	// else takes it, so Func signals and the funcs of the registry a step
	// reads may call every method of the throttle but Step.
	stepMu   sync.Mutex
	capacity float64
	ramp     bool
	verdicts []verdict
	easing   bool
	severity float64
	// rates and admits hold the throughput of the last steps and the rate
	// of the requests admitted during each, the latest at steps %
	// len(rates), and hold the limit a blown fuse held, under which the
	// cuts that follow don't go until the overload is over.
	rates    [64]float64
	admits   [64]float64
	scratch  [64]float64
	steps    int
	hold     float64
	peak     float64
	stepped  bool
	last     time.Time
	lastAdm  uint64
	shedSeen uint64
}

const numPriorities = 3

var priorityNames = [numPriorities]string{Normal: "normal", Low: "low", Critical: "critical"}

// The reasons a throttle sheds a request.
const (
	shedLimit = iota
	shedShare
	shedPriority
	numReasons
)

var reasonNames = [numReasons]string{shedLimit: "limit", shedShare: "share", shedPriority: "priority"}

// A verdict is the last reading of a heuristic, at.
type verdict struct {
	value      float64
	known, hot bool
	at         time.Time
}

// A Report describes a step of a throttle.
type Report struct {
	Time     time.Time
	Readings []Reading
	// Hot reports whether a heuristic was hot.
	Hot bool
	// Blown reports whether the throttle's fuse was blown after the step.
	Blown bool
	// Limit is the limit after the step, in requests per second, +Inf while
	// unlimited.
	Limit float64
	// Admitted and Shed are the requests per second admitted and shed since
	// the previous step (would have been shed, in a dry run), 0 at the
	// first step.
	Admitted, Shed float64
	// Throughput is the value of ThrottleConfig.Throughput, NaN without
	// one. ThroughputUnresolved reports that it names a metric the registry
	// doesn't have, as a misspelled name does, or one its type doesn't fit;
	// the throttle then cuts from Admitted.
	Throughput           float64
	ThroughputUnresolved bool
	// Slow reports a step where heuristics were hot but none of the Binary
	// ones: requests are slow, not queueing, so the step neither cut the
	// limit nor melted the fuse, and probed it up by Increase.
	Slow bool
	// Skipped reports a step less than half an Interval after the last
	// one that read the heuristics: it read none (Readings is empty) and
	// changed nothing, and reports the limit and share in force, and the
	// requests admitted and shed since that step.
	Skipped bool
	// Share is the fair share of a client until the next step, in requests
	// per second, +Inf while uncapped.
	Share float64
}

// NewThrottle returns a throttle that reads the registry signals of its
// heuristics from the registry of scope and records its metrics in scope.
// A nil scope reads and records nothing, so only signals of Func can make
// it limit. A scope holds one throttle until its Close: a second one is an
// error wrapping notch.ErrConflict. Call Run, or Step at regular
// intervals, to adapt the limit.
func NewThrottle(scope *notch.Scope, cfg ThrottleConfig) (*Throttle, error) {
	if cfg.Interval == 0 {
		cfg.Interval = 250 * time.Millisecond
	}
	if cfg.MinLimit == 0 {
		cfg.MinLimit = 1
	}
	if cfg.MaxLimit == 0 {
		cfg.MaxLimit = math.Inf(1)
	}
	if cfg.InitialLimit == 0 {
		cfg.InitialLimit = cfg.MaxLimit
	}
	if cfg.Burst == 0 {
		cfg.Burst = 50 * time.Millisecond
	}
	if cfg.Backoff == 0 {
		cfg.Backoff = 0.7
	}
	if cfg.Increase == 0 {
		cfg.Increase = 0.01
	}
	if cfg.MaxClients == 0 {
		cfg.MaxClients = 10000
	}
	switch {
	case cfg.Interval < time.Millisecond:
		return nil, fmt.Errorf("%w: overload Interval %v", notch.ErrInvalid, cfg.Interval)
	case !(cfg.MinLimit > 0 && cfg.MinLimit <= cfg.MaxLimit):
		return nil, fmt.Errorf("%w: overload MinLimit %v, MaxLimit %v", notch.ErrInvalid, cfg.MinLimit, cfg.MaxLimit)
	case !(cfg.InitialLimit >= cfg.MinLimit && cfg.InitialLimit <= cfg.MaxLimit):
		return nil, fmt.Errorf("%w: overload InitialLimit %v", notch.ErrInvalid, cfg.InitialLimit)
	case cfg.Burst < 0:
		return nil, fmt.Errorf("%w: overload Burst %v", notch.ErrInvalid, cfg.Burst)
	case !(cfg.Backoff > 0 && cfg.Backoff < 1):
		return nil, fmt.Errorf("%w: overload Backoff %v", notch.ErrInvalid, cfg.Backoff)
	case !(cfg.Increase > 0):
		return nil, fmt.Errorf("%w: overload Increase %v", notch.ErrInvalid, cfg.Increase)
	case cfg.MaxClients < 0:
		return nil, fmt.Errorf("%w: overload MaxClients %d", notch.ErrInvalid, cfg.MaxClients)
	}
	if err := cfg.Fuse.defaults(); err != nil {
		return nil, err
	}
	if scope == nil {
		scope = notch.NewDiscard()
	}
	th := &Throttle{cfg: cfg, now: cfg.Now, verdicts: make([]verdict, len(cfg.Heuristics)), clients: newClients(cfg.MaxClients, times(idleIntervals, cfg.Interval))}
	th.fuse.policy = cfg.Fuse
	th.staleAfter = times(cfg.Fuse.Window, cfg.Interval)
	th.openAfter = int64(times(openIntervals, cfg.Interval))
	if th.now == nil {
		th.now = time.Now
	}
	th.lim = newBucket(th.now())
	th.lastShed.Store(-int64(cfg.Interval))
	th.setLimit(th.now(), cfg.InitialLimit)
	th.hints.Store(newRetryHints(cfg.Interval))
	var err error
	reg := registryOf(scope)
	if reg == nil {
		return nil, fmt.Errorf("%w: zero scope", notch.ErrInvalid)
	}
	if th.obs, err = newObserver(reg, cfg.Heuristics...); err != nil {
		return nil, err
	}
	if cfg.Throughput.op != opNone {
		if th.tput, err = th.obs.compile(cfg.Throughput); err != nil {
			return nil, fmt.Errorf("throughput: %w", err)
		}
	}
	if err := th.register(scope); err != nil {
		th.Close()
		return nil, err
	}
	return th, nil
}

// register registers the throttle's metrics in scope, its funcs first,
// which conflict with another throttle's. Its gauges are funcs too, and
// its other series are in vecs, so that Close removes every series.
func (th *Throttle) register(scope *notch.Scope) error {
	remove, err := scope.CounterVecFunc("overload_admitted_total", "Requests the throttle admitted.", []string{"priority"}, func(_ context.Context, v *notch.Values) {
		for p := range th.admitted {
			v.Set(float64(th.admitted[p].load()), priorityNames[p])
		}
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	shedName, shedHelp := "overload_shed_total", "Requests the throttle shed."
	if th.cfg.DryRun {
		shedName, shedHelp = "overload_would_shed_total", "Requests the throttle would have shed, in a dry run."
	}
	remove, err = scope.CounterVecFunc(shedName, shedHelp, []string{"priority", "reason"}, func(_ context.Context, v *notch.Values) {
		for p := range th.shed {
			for r := range th.shed[p] {
				v.Set(float64(th.shed[p][r].load()), priorityNames[p], reasonNames[r])
			}
		}
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	remove, err = scope.CounterFunc("overload_step_panics_total", "Steps of the throttle that panicked, after which it stopped limiting.", func(context.Context) float64 {
		return float64(th.panics.Load())
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	for _, g := range []struct {
		name, help string
		fn         func(context.Context) float64
	}{
		{"overload_limit", "Requests per second the throttle admits, +Inf while it doesn't limit them.", func(context.Context) float64 { return th.Limit() }},
		{"overload_capacity", "The server's capacity the throttle remembers, in requests per second, 0 without one.", func(context.Context) float64 {
			return math.Float64frombits(th.capacityBits.Load())
		}},
		{"overload_client_share", "Requests per second the throttle admits from each client, +Inf while it doesn't cap them.", func(context.Context) float64 {
			return math.Float64frombits(th.clients.share.Load())
		}},
		{"overload_clients", "Clients the throttle tracks for fairness.", func(context.Context) float64 {
			return float64(th.clients.n.Load())
		}},
		{"overload_throughput_unresolved", "1 while the throttle's throughput signal names a metric the registry doesn't have, 0 otherwise.", func(context.Context) float64 {
			return b2f(th.tputUnresolved.Load())
		}},
	} {
		if remove, err = scope.GaugeFunc(g.name, g.help, g.fn); err != nil {
			return err
		}
		th.remove = append(th.remove, remove)
	}
	ms, err := link.Register(scope, []link.Spec{
		{
			Kind:    link.Histogram,
			Name:    "overload_step_duration_seconds",
			Help:    "Time the throttle's steps took.",
			Vec:     true,
			Bounds:  stepBuckets,
			Options: []any{notch.WithUnit("seconds"), notch.WithoutStripes()},
		},
		{
			Kind:       link.Gauge,
			Name:       "overload_heuristic_value",
			Help:       "The value of each heuristic of overload at the last step, NaN without one.",
			LabelNames: []string{"heuristic"},
			Options:    []any{notch.WithMaxSeries(0)},
		},
		{
			Kind:       link.Gauge,
			Name:       "overload_heuristic_threshold",
			Help:       "The value above which each heuristic of overload is hot.",
			LabelNames: []string{"heuristic"},
			Options:    []any{notch.WithMaxSeries(0)},
		},
		{
			Kind:       link.Gauge,
			Name:       "overload_heuristic_unresolved",
			Help:       "1 while the signal of each heuristic of overload names a metric the registry doesn't have, 0 otherwise.",
			LabelNames: []string{"heuristic"},
			Options:    []any{notch.WithMaxSeries(0)},
		},
	})
	if err != nil {
		return err
	}
	steps := ms[0].(*notch.HistogramVec)
	values := ms[1].(*notch.GaugeVec)
	thresholds := ms[2].(*notch.GaugeVec)
	unresolved := ms[3].(*notch.GaugeVec)
	th.vecs = append(th.vecs, steps, values, thresholds, unresolved)
	th.stepTime = steps.With()
	for _, h := range th.cfg.Heuristics {
		th.binary = append(th.binary, h.Binary)
		th.values = append(th.values, values.With(h.Name))
		th.values[len(th.values)-1].Set(math.NaN())
		th.missing = append(th.missing, unresolved.With(h.Name))
		th.missing[len(th.missing)-1].Set(0)
		thresholds.With(h.Name).Set(h.Threshold)
	}
	return nil
}

var stepBuckets = notch.ExponentialBuckets(1e-5, 4, 8)

// Allow reports whether to admit a Normal request of the anonymous client
// now.
func (th *Throttle) Allow() bool {
	return th.Admit(Request{})
}

// Admit reports whether to admit req now. A Priority other than Normal,
// Low and Critical counts as Normal. A throttle that hasn't stepped for 8
// Intervals, as when nothing calls Step any more, admits every request.
func (th *Throttle) Admit(req Request) bool {
	p := req.Priority
	if p > Critical {
		p = Normal
	}
	if p == Critical || th.lim.open.Load() {
		th.admitted[p].inc()
		return true
	}
	t := th.elapsed()
	if t-th.lim.stepped.Load() > th.openAfter {
		th.admitted[p].inc()
		return true
	}
	reason := shedLimit
	if p == Low && t-th.lastShed.Load() < int64(th.cfg.Interval) {
		reason = shedPriority
	} else if c, dt, ok := th.clients.allow(req.Key, t); !ok {
		reason = shedShare
	} else if th.lim.allow(t) {
		th.admitted[p].inc()
		return true
	} else {
		th.clients.refund(c, dt)
		if p == Normal && t-th.lastShed.Load() > int64(time.Millisecond) {
			th.lastShed.Store(t)
		}
	}
	th.shed[p][reason].inc()
	return th.cfg.DryRun
}

// elapsed returns the time since the bucket's base, in nanoseconds. On the
// default clock it reads only the monotonic clock, which costs less than the
// wall clock time.Now reads too.
func (th *Throttle) elapsed() int64 {
	if th.cfg.Now == nil {
		return int64(time.Since(th.lim.base))
	}
	return th.lim.since(th.now())
}

// Limit returns the requests per second the throttle admits, +Inf while it
// doesn't limit them. It doesn't wait for a step.
func (th *Throttle) Limit() float64 {
	return math.Float64frombits(th.limitBits.Load())
}

// Blown reports whether the throttle's fuse is blown: the throttle gave up
// cutting its limit, and holds it until the fuse heals.
func (th *Throttle) Blown() bool {
	return th.fuse.blown.Load()
}

// Run calls Step every ThrottleConfig.Interval until ctx is done. When it
// returns, the throttle stops limiting (MaxLimit), and forgets the
// overload, until a step limits again.
func (th *Throttle) Run(ctx context.Context) {
	defer func() {
		th.stepMu.Lock()
		defer th.stepMu.Unlock()
		th.open(th.now())
	}()
	t := time.NewTicker(th.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			th.Step()
		}
	}
}

// Close removes every series the throttle recorded from its scope: it
// unregisters its funcs and deletes the series of its families, which stay
// registered, without series, so that another throttle created there
// starts from none of this one's values. The throttle keeps working, and
// keeps its counts, but records nothing. Calling Close again does nothing.
func (th *Throttle) Close() {
	th.closeOnce.Do(func() {
		for _, remove := range th.remove {
			remove()
		}
		for _, v := range th.vecs {
			v.Reset()
		}
	})
}

// Step reads the heuristics and adapts the limit. The first step only reads
// them, since the rates need two, and a step less than half an Interval
// after the last one that read them only reports (see Report.Skipped).
// Steps are serialized; the Func signals and the funcs of the registry a
// step reads must not call Step. A step that panics, as when one of those
// does, doesn't panic: it logs the panic with log/slog, counts it in
// overload_step_panics_total, and stops the throttle's limiting, as when
// Run returns.
func (th *Throttle) Step() (r Report) {
	start := time.Now()
	th.stepMu.Lock()
	defer th.stepMu.Unlock()
	now := th.now()
	defer func() {
		if v := recover(); v != nil {
			r = th.recovered(now, v)
		}
		th.lim.stepped.Store(th.lim.since(th.now()))
	}()
	if th.stepped && now.Sub(th.last) < th.cfg.Interval/2 {
		return th.skipped(now)
	}
	readings := th.obs.Observe(now)
	r = Report{Time: now, Readings: slices.Clone(readings), Throughput: math.NaN(), Share: math.Inf(1)}
	adm, shed := th.counts()
	first := !th.stepped
	dt := now.Sub(th.last).Seconds()
	if !first {
		r.Admitted = float64(adm-th.lastAdm) / dt
		r.Shed = float64(shed-th.shedSeen) / dt
	}
	th.stepped, th.last, th.lastAdm, th.shedSeen = true, now, adm, shed

	// A heuristic without a reading, while the window of its signal grows,
	// keeps the verdict and value of its last one, for as long as the
	// fuse's window.
	severity, headroom, valid, stale, graded := 0.0, math.Inf(1), false, false, false
	hasBinary, binaryHot := false, false
	for i, rd := range readings {
		v := &th.verdicts[i]
		th.missing[i].Set(b2f(rd.Unresolved))
		if rd.Valid {
			valid = true
			th.values[i].Set(rd.Value)
			*v = verdict{value: rd.Value, known: true, hot: rd.Hot, at: now}
			if rd.Hot {
				r.Hot = true
				s := math.Inf(1)
				if rd.Threshold > 0 {
					s = rd.Value / rd.Threshold
				}
				severity = max(severity, s)
			}
		} else {
			th.values[i].Set(math.NaN())
			if v.known && now.Sub(v.at) > th.staleAfter {
				*v = verdict{}
			}
			stale = stale || v.hot
		}
		if th.binary[i] {
			hasBinary = true
			binaryHot = binaryHot || v.hot
		} else if v.known {
			graded = true
			headroom = min(headroom, headroomOf(rd.Threshold, v.value))
		}
	}
	// Without a throughput, the throttle cuts from the rate it admits.
	completed := r.Admitted
	if th.tput != nil {
		r.ThroughputUnresolved = !th.obs.resolved(th.tput)
		if v, ok := th.obs.eval(th.tput); ok {
			r.Throughput, completed = v, v
		}
	}
	th.tputUnresolved.Store(r.ThroughputUnresolved)
	// Binary heuristics, such as waits, tell whether requests queue: without
	// any hot, hot heuristics only mean slow requests, which a cut below the
	// throughput wouldn't speed up.
	queueing := !hasBinary || binaryHot
	r.Slow = r.Hot && !queueing
	cut := r.Hot && queueing
	// The fuse melts only while requests arrive, so that a server without
	// traffic doesn't blow its fuse, and hold its limit at the throughput
	// of no requests, on a heuristic that's hot for reasons of its own, or
	// on a reading from before it was idle.
	melt := (cut || queueing && stale) && (r.Shed > 0 || completed > 0)
	blew, healed := th.fuse.step(now, melt)
	old := th.Limit()
	th.steps++
	th.rates[th.steps%len(th.rates)] = completed
	th.admits[th.steps%len(th.admits)] = r.Admitted
	r.Blown = th.fuse.blown.Load()
	th.hint(now)
	// The heuristics lag: after a cut, the requests queued before it are
	// still completing. A hot step that clearly improves on the previous
	// one waits for them; one that improves a little, as a quantile does
	// between steps of the same observations, doesn't.
	easing := cut && th.easing && severity < easingRatio*th.severity

	limit := old
	switch {
	case first:
	case blew:
		// The cuts didn't help, as when the heuristics are hot for reasons
		// the load doesn't change: hold the limit at Backoff times what the
		// server completed before the cuts lowered its throughput with the
		// limit (see holdRate), rather than cut further. A fuse that blows
		// again keeps the limit it held while the server completed what it
		// admitted. Without a throughput in the window, there's nothing to
		// hold the limit at, and it stays where it was.
		th.ramp = false
		if m := th.holdRate(); m > 0 {
			th.hold = max(th.cfg.MinLimit, th.cfg.Backoff*m, min(th.hold, m))
			limit = th.hold
		}
	case r.Blown:
	case healed:
		// Start again from the limit the fuse held, doubling it at every
		// step that doesn't cut it, rather than from the overload's peak,
		// which would cut again at once if the cause remains, but regain
		// the peak after a cut. The readings start again too, from
		// requests that complete from now on.
		clear(th.verdicts)
		th.obs.forget()
		th.ramp = true
		th.capacity = max(th.capacity, th.peak)
	case easing || stale && queueing && !r.Hot:
	case cut:
		c := completed * min(0.95, max(th.cfg.Backoff, 1/severity))
		switch {
		case !(completed > 0):
		case th.hold > 0 && (c < th.hold || c >= limit):
			// Once the fuse blew, a cut below the limit it held wouldn't
			// help either, and one that wouldn't lower the limit says
			// nothing new: the limit stays, but stops doubling after a
			// heal, since the overload isn't over.
			limit, th.ramp = max(min(limit, c), th.hold), false
		default:
			// While the throttle sheds, the throughput is its own limit
			// as much as the server's capacity: it only pulls the
			// remembered capacity halfway down.
			if r.Shed > 0 && completed < th.capacity {
				th.capacity = (th.capacity + completed) / 2
			} else {
				th.capacity = completed
			}
			th.peak = max(th.peak, completed)
			limit, th.ramp = min(limit, c), false
		}
	case !math.IsInf(limit, 1):
		// Regain half the distance to the rate the server completed at
		// the last hot step at once, and probe beyond it faster the more
		// headroom the heuristics have. Binary ones don't say how far the
		// server is from overload, nor do the hot ones of a Slow step: with
		// only those, probe by Increase.
		up := 1 + th.cfg.Increase
		if graded && !r.Slow {
			h := max(headroom-1, 0)
			up = min(2, 1+th.cfg.Increase*h*h)
		}
		if th.ramp {
			limit *= 2
		} else {
			limit = max(limit*up, limit+(th.capacity-limit)/2)
		}
		// Once the server completes well under the limit without sheds,
		// and none of the Binary heuristics is hot (this step's are not),
		// the overload is over, and the throttle stops limiting. It
		// doesn't go back to an InitialLimit below MaxLimit: the server
		// just completed more than that without overload, and climbing
		// from InitialLimit again would shed its traffic in a cycle of
		// climbs and resets.
		if r.Shed == 0 && completed >= 0 && old >= 1.5*completed {
			limit, th.ramp, th.capacity, th.peak, th.hold = th.cfg.MaxLimit, false, 0, 0, 0
		}
	}
	if valid {
		th.easing = cut && !r.Blown && (th.easing || limit < old)
		th.severity = severity
	}
	// A limit that isn't a positive number, as one computed from a NaN,
	// would make the bucket admit every request: keep the last one.
	if !(limit > 0) {
		limit = old
	}
	limit = min(max(limit, th.cfg.MinLimit), th.cfg.MaxLimit)
	if limit != old {
		th.setLimit(now, limit)
	}
	th.capacityBits.Store(math.Float64bits(th.capacity))
	r.Limit = limit
	if !first {
		r.Share = th.clients.step(dt, limit, th.lim.since(now))
	}
	th.stepTime.Observe(time.Since(start).Seconds())
	return r
}

// The constants of the control loop: a throttle that hasn't stepped for
// openIntervals admits every request; a hot step eases (doesn't cut) only
// if its severity is below easingRatio times the previous step's; and a
// step whose throughput is below saturatedShare times the rate it admitted
// measures the server's capacity (see holdRate).
const (
	openIntervals  = 8
	easingRatio    = 0.8
	saturatedShare = 0.9
)

// counts returns the requests the throttle admitted and shed (in a dry run,
// would have shed) since it started.
func (th *Throttle) counts() (adm, shed uint64) {
	for p := range th.admitted {
		adm += th.admitted[p].load()
	}
	for p := range th.shed {
		for i := range th.shed[p] {
			shed += th.shed[p][i].load()
		}
	}
	return adm, shed
}

// skipped returns the report of a step at now too soon after the last one
// that read the heuristics: the throttle's state, and the requests admitted
// and shed since that step.
func (th *Throttle) skipped(now time.Time) Report {
	r := Report{
		Time: now, Skipped: true, Blown: th.fuse.blown.Load(), Limit: th.Limit(),
		Throughput: math.NaN(), Share: math.Float64frombits(th.clients.share.Load()),
	}
	if dt := now.Sub(th.last).Seconds(); dt > 0 {
		adm, shed := th.counts()
		r.Admitted = float64(adm-th.lastAdm) / dt
		r.Shed = float64(shed-th.shedSeen) / dt
	}
	return r
}

// recovered stops the throttle's limiting after its step at now panicked
// with v, as when a Func signal or a func of the registry panics: while its
// steps panic, the throttle can't adapt its limit, so it doesn't keep it.
func (th *Throttle) recovered(now time.Time, v any) Report {
	th.panics.Add(1)
	th.obs.forget()
	th.open(now)
	logger := th.cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error("overload: a throttle step panicked, and the throttle stopped limiting", "panic", v, "stack", string(debug.Stack()))
	return Report{Time: now, Limit: th.Limit(), Throughput: math.NaN(), Share: math.Inf(1)}
}

// open stops limiting, at MaxLimit, and forgets the overload: the remembered
// capacity, the held limit, the fuse's melts and the verdicts of the
// heuristics. It runs under stepMu.
func (th *Throttle) open(now time.Time) {
	th.ramp, th.easing, th.capacity, th.peak, th.hold = false, false, 0, 0, 0
	clear(th.verdicts)
	th.fuse.reset()
	th.hint(now)
	th.capacityBits.Store(0)
	th.clients.share.Store(math.Float64bits(math.Inf(1)))
	if th.Limit() != th.cfg.MaxLimit {
		th.setLimit(now, th.cfg.MaxLimit)
	}
}

// headroomOf returns how far a heuristic's value v is from its threshold
// t, as a ratio: t/v, +Inf if either isn't positive, or both are +Inf.
func headroomOf(t, v float64) float64 {
	if h := t / v; t > 0 && v > 0 && !math.IsNaN(h) {
		return h
	}
	return math.Inf(1)
}

// holdRate returns the throughput a blown fuse holds the limit at a
// fraction of, 0 without one: the higher of the upper quartile of the
// throughput of the fuse's window and the throughput of its latest step
// whose server completed clearly fewer requests than the throttle admitted.
// The quartile ignores the few steps of the window from before the cause,
// and the latest saturated step is the server's capacity before the cuts
// that followed lowered its throughput with the limit.
func (th *Throttle) holdRate() float64 {
	rates, saturated := th.scratch[:0], 0.0
	for i := range min(th.steps, th.cfg.Fuse.Window) {
		j := (th.steps - i) % len(th.rates)
		if v := th.rates[j]; v > 0 {
			rates = append(rates, v)
			if saturated == 0 && v < saturatedShare*th.admits[j] {
				saturated = v
			}
		}
	}
	if len(rates) == 0 {
		return 0
	}
	slices.Sort(rates)
	return max(rates[len(rates)*3/4], saturated)
}

// times returns n × d, at most math.MaxInt64 / 2 nanoseconds.
func times(n int, d time.Duration) time.Duration {
	if d > math.MaxInt64/2/time.Duration(n) {
		return math.MaxInt64 / 2
	}
	return time.Duration(n) * d
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// hint updates the retry hints of shed responses: one Interval, or how
// long until a blown fuse heals.
func (th *Throttle) hint(now time.Time) {
	after := max(th.cfg.Interval, th.fuse.healsIn(now))
	if old := th.hints.Load(); old.after.Milliseconds() != after.Milliseconds() {
		th.hints.Store(newRetryHints(after))
	}
}

// setLimit sets the limit, under stepMu, or before the throttle is shared.
func (th *Throttle) setLimit(now time.Time, limit float64) {
	th.limitBits.Store(math.Float64bits(limit))
	th.lim.set(now, limit, th.cfg.Burst)
}
