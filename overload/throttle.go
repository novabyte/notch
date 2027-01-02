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

// Reason explains why a Throttle shed a request.
type Reason uint8

const (
	// ReasonNone means the request was admitted.
	ReasonNone Reason = iota
	// ReasonLimit means the global adaptive rate limit was exceeded.
	ReasonLimit
	// ReasonShare means the client's fair share of the limit was exceeded.
	ReasonShare
	// ReasonPriority means a Low-priority request yielded while Normal
	// requests were being shed.
	ReasonPriority
	// ReasonInFlight means the hard MaxInFlight concurrency cap was reached.
	ReasonInFlight
)

// String returns the reason name used in metrics and logs.
func (r Reason) String() string {
	switch r {
	case ReasonNone:
		return ""
	case ReasonLimit:
		return "limit"
	case ReasonShare:
		return "share"
	case ReasonPriority:
		return "priority"
	case ReasonInFlight:
		return "inflight"
	default:
		return fmt.Sprintf("Reason(%d)", uint8(r))
	}
}

const numReasons = 4

var reasonNames = [numReasons]string{"limit", "share", "priority", "inflight"}

func reasonIndex(r Reason) int {
	return int(r - ReasonLimit)
}

// Decision is the result of Throttle.Admit or Throttle.Acquire.
type Decision struct {
	// Admitted reports whether the request may proceed. In ModeDryRun and
	// ModeOff, Admitted is always true even when Reason is non-zero.
	Admitted bool
	// Reason is why the request was (or in ModeDryRun, would have been)
	// shed, or ReasonNone when admitted normally.
	Reason Reason
	// RetryAfter is the suggested jittered retry delay when !Admitted.
	RetryAfter time.Duration
}

// Lease represents an acquired in-flight slot from Throttle.Acquire. Call
// Done when the request completes normally or DoneError when it fails with
// a server error or panic. Both methods are idempotent and safe to call on
// a zero Lease.
type Lease struct {
	th *Throttle
}

// Done releases the in-flight slot and records a successful completion for
// direct goodput tracking.
func (l *Lease) Done() {
	if l.th == nil {
		return
	}
	th := l.th
	l.th = nil
	th.release(true)
}

// DoneError releases the in-flight slot without counting the request toward
// goodput (for 5xx responses, server errors, or panics).
func (l *Lease) DoneError() {
	if l.th == nil {
		return
	}
	th := l.th
	l.th = nil
	th.release(false)
}

// Mode controls whether a Throttle enforces shedding, observes in dry-run
// mode, or is bypassed via the kill switch.
type Mode uint8

const (
	// ModeEnforce sheds requests when overloaded (the zero-value default).
	ModeEnforce Mode = iota
	// ModeDryRun adapts the limit and counts would-shed requests in
	// overload_would_shed_total while admitting every request.
	ModeDryRun
	// ModeOff disables shedding and keeps the throttle open without
	// counting would-shed requests.
	ModeOff
)

// String returns the mode name.
func (m Mode) String() string {
	switch m {
	case ModeEnforce:
		return "enforce"
	case ModeDryRun:
		return "dry_run"
	case ModeOff:
		return "off"
	default:
		return fmt.Sprintf("Mode(%d)", uint8(m))
	}
}

// StalePolicy controls how a Throttle behaves when Step has not completed
// for openIntervals * Interval (default 8 intervals).
type StalePolicy uint8

const (
	// StaleFailOpen admits every request once steps are stale (default).
	StaleFailOpen StalePolicy = iota
	// StaleHoldLast keeps enforcing the last computed limit while stale.
	StaleHoldLast
	// StaleFallbackLimit enforces ThrottleConfig.FallbackLimit while stale.
	StaleFallbackLimit
)

// String returns the stale policy name.
func (p StalePolicy) String() string {
	switch p {
	case StaleFailOpen:
		return "fail_open"
	case StaleHoldLast:
		return "hold_last"
	case StaleFallbackLimit:
		return "fallback_limit"
	default:
		return fmt.Sprintf("StalePolicy(%d)", uint8(p))
	}
}

// ThrottleConfig configures a Throttle. The zero value of a field picks its
// default.
type ThrottleConfig struct {
	// Heuristics are the signals of overload the throttle reads at every
	// step, from the registry of its scope or from functions (see
	// SaturationHeuristics, Pool.Heuristics and Func).
	Heuristics []Heuristic

	// Throughput is the rate at which the server completes requests, such
	// as HTTPThroughput. When omitted or unresolved, the throttle uses
	// direct non-5xx goodput from Acquire/Wrap if available, or falls back
	// to the rate of non-Critical admitted requests.
	Throughput Signal

	// Interval is the time between the steps of Run, at least 1ms. Default
	// 250ms.
	Interval time.Duration

	// MinLimit and MaxLimit bound the requests per second the throttle
	// admits. Defaults 1 and +Inf (unlimited).
	MinLimit, MaxLimit float64

	// InitialLimit is the limit before the first overload step. Default
	// MaxLimit.
	InitialLimit float64

	// MaxInFlight is a hard concurrency cap enforced by Acquire and Wrap
	// independently of the adaptive rate limit (Critical requests bypass
	// it). Zero means unlimited; negative values are invalid.
	MaxInFlight int

	// Burst is how much traffic at the current limit may arrive at once, as
	// a duration: an idle throttle admits 1 + Limit × Burst requests at
	// once. Default 50ms.
	Burst time.Duration

	// Backoff is the smallest fraction of the throughput an overload step
	// cuts the limit to, between 0 and 0.95. Default 0.7.
	Backoff float64

	// Increase is the minimum multiplicative growth per healthy recovery
	// step (and the quadratic coefficient for high headroom), finite and
	// positive. Default 0.01.
	Increase float64

	// Fuse says when the throttle gives up cutting its limit.
	Fuse FusePolicy

	// MaxClients is the number of clients (Request.Key) the throttle tracks
	// for fairness; excess clients hash across 64 overflow buckets.
	// Default 10000.
	MaxClients int

	// Mode sets the initial operating mode (ModeEnforce, ModeDryRun, or
	// ModeOff). Default ModeEnforce. Can be changed live with SetMode.
	Mode Mode

	// StalePolicy sets how the throttle behaves when steps stop arriving
	// for 8 Intervals. Default StaleFailOpen.
	StalePolicy StalePolicy

	// FallbackLimit is the rate limit enforced while stale when
	// StalePolicy is StaleFallbackLimit. Must be finite and positive when
	// StaleFallbackLimit is selected.
	FallbackLimit float64

	// Classify describes the request Wrap acquires: its client key and
	// priority. nil treats CORS preflight OPTIONS as Critical and all other
	// requests as Normal from the anonymous client.
	Classify func(*http.Request) Request

	// Reject, if non-nil, writes the HTTP response for requests shed by
	// Wrap instead of the built-in protocol-aware responder.
	Reject func(http.ResponseWriter, *http.Request, Decision)

	// OnStep, if non-nil, is called after each non-panicking Step with its
	// Report, outside the throttle's step lock.
	OnStep func(Report)

	// Now returns the current time; nil is time.Now.
	Now func() time.Time

	// Logger logs panic recoveries from Step (rate-limited). If nil,
	// slog.Default() is used.
	Logger *slog.Logger
}

// SaturationHeuristics returns heuristics of overload that measure how far
// a resource the server limits, such as its workers or its database
// connections, is saturated, rather than how long requests take, from two
// metrics the server records about the resource: wait, the histogram of the
// time requests waited for it, and inflight, the gauge of the requests
// waiting for it or holding it.
//
//   - wait_p99: WaitHeuristic(wait, target / 4) in group "pool";
//   - pool_inflight: InFlight(inflight, wait + "_count", 20) above
//     target / 4 in group "pool";
//   - sched_p99: Go scheduler wait p99 above target / 2, Binary, in group
//     "cpu" (requires collectors.RegisterGoRuntimeMetrics).
func SaturationHeuristics(target time.Duration, wait, inflight string) []Heuristic {
	return []Heuristic{
		WaitHeuristic(wait, target/4),
		{Name: "pool_inflight", Signal: InFlight(inflight, wait+"_count", 20), Threshold: target.Seconds() / 4, Group: "pool"},
		{Name: "sched_p99", Signal: Quantile("go_sched_latencies_seconds", 0.99).MinSamples(100), Threshold: target.Seconds() / 2, Binary: true, Group: "cpu"},
	}
}

// WaitHeuristic returns wait_p99: the 99th percentile of the time requests
// waited for a resource the server limits, such as a worker or a database
// connection, from at least 15 waits recorded in the histogram, above
// target, marked Binary in group "pool".
func WaitHeuristic(histogram string, target time.Duration) Heuristic {
	return Heuristic{Name: "wait_p99", Signal: Quantile(histogram, 0.99).MinSamples(15), Threshold: target.Seconds(), Binary: true, Group: "pool"}
}

// HTTPThroughput is the rate of successful requests an httpmetrics server
// completes (error_type=""), for ThrottleConfig.Throughput. Use .In(scope)
// if httpmetrics was registered on a prefixed or tagged scope, and
// .WhereNot(...) to exclude streaming routes if desired.
func HTTPThroughput() Signal {
	return Rate("http_server_request_duration_seconds_count").Where(notch.Labels{"error_type": ""})
}

// RPCThroughput is the rate of successful calls an rpcmetrics server
// completes (error_type=""), for ThrottleConfig.Throughput. Use .In(scope)
// if rpcmetrics was registered on a prefixed or tagged scope.
func RPCThroughput() Signal {
	return Rate("rpc_server_duration_seconds_count").Where(notch.Labels{"error_type": ""})
}

// A Throttle protects a server from overload using an adaptive sharded GCRA
// token bucket, an optional hard MaxInFlight concurrency cap, per-client
// fair shares, and request priorities.
type Throttle struct {
	cfg      ThrottleConfig
	now      func() time.Time
	obs      *observer
	tput     *node
	lim      *bucket
	fallback *bucket
	fuse     fuse

	mode atomic.Uint32

	admitted  [numPriorities]counter
	shed      [numPriorities][numReasons]counter
	wouldShed [numPriorities][numReasons]counter
	goodput   counter

	inFlight   atomic.Int64
	directUsed atomic.Bool

	limitBits      atomic.Uint64
	capacityBits   atomic.Uint64
	tputUnresolved atomic.Bool
	lastStepUnix   atomic.Int64
	hints          atomic.Pointer[retryHints]

	remove    []func()
	vecs      []interface{ Reset() }
	closeOnce sync.Once
	values    []*notch.Gauge
	missing   []*notch.Gauge
	stepTime  *notch.Histogram

	binary     []bool
	groups     []int
	numGroups  int
	staleAfter time.Duration
	clients    *clients
	openAfter  int64
	panics     atomic.Uint64

	_            [64]byte
	lastShed     atomic.Int64
	_            [120]byte
	lastPanicLog atomic.Int64

	stepMu       sync.Mutex
	capacity     float64
	ramp         bool
	verdicts     []verdict
	easing       bool
	severity     float64
	rates        [64]float64
	admits       [64]float64
	scratch      [64]float64
	steps        uint64
	healthySteps int
	ewmaRate     float64
	hold         float64
	peak         float64
	stepped      bool
	last         time.Time
	lastNonCrit  uint64
	lastGoodput  uint64
	shedSeen     uint64
	stepScratch  []groupEval
}

type groupEval struct {
	hot            bool
	staleHot       bool
	hasBinary      bool
	binaryKnown    bool
	binaryHot      bool
	infiniteSignal bool
}

// A verdict is the last reading of a heuristic, at.
type verdict struct {
	value      float64
	known, hot bool
	inf        bool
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
	// Admitted and Shed are the non-Critical requests per second admitted
	// and shed since the previous step (would have been shed in ModeDryRun),
	// 0 at the first step.
	Admitted, Shed float64
	// Throughput is the throughput rate used by the step (from
	// ThrottleConfig.Throughput or direct Acquire/Wrap goodput), NaN if
	// neither was available.
	Throughput           float64
	ThroughputUnresolved bool
	// Slow reports a step where heuristics were hot but a known Binary
	// heuristic in the same group was cool (requests are slow, not
	// queueing).
	Slow bool
	// Skipped reports a step less than half an Interval after the last
	// step, or a step skipped because the registry read timed out or the
	// throttle is in ModeOff.
	Skipped bool
	// Share is the fair share of a client until the next step, in requests
	// per second, +Inf while uncapped.
	Share float64
}

// NewThrottle returns a throttle that reads the registry signals of its
// heuristics from the registry of scope and records its metrics in scope.
// A nil scope reads and records nothing, so only Func signals and direct
// Acquire/Wrap metrics drive it.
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
	case !(cfg.MinLimit > 0 && !math.IsInf(cfg.MinLimit, 0) && cfg.MinLimit <= cfg.MaxLimit):
		return nil, fmt.Errorf("%w: overload MinLimit %v, MaxLimit %v", notch.ErrInvalid, cfg.MinLimit, cfg.MaxLimit)
	case !(cfg.InitialLimit >= cfg.MinLimit && cfg.InitialLimit <= cfg.MaxLimit):
		return nil, fmt.Errorf("%w: overload InitialLimit %v", notch.ErrInvalid, cfg.InitialLimit)
	case cfg.MaxInFlight < 0:
		return nil, fmt.Errorf("%w: overload MaxInFlight %d", notch.ErrInvalid, cfg.MaxInFlight)
	case cfg.Burst < 0:
		return nil, fmt.Errorf("%w: overload Burst %v", notch.ErrInvalid, cfg.Burst)
	case !(cfg.Backoff > 0 && cfg.Backoff <= maxCutRatio):
		return nil, fmt.Errorf("%w: overload Backoff %v", notch.ErrInvalid, cfg.Backoff)
	case !(cfg.Increase > 0 && !math.IsInf(cfg.Increase, 0)):
		return nil, fmt.Errorf("%w: overload Increase %v", notch.ErrInvalid, cfg.Increase)
	case cfg.MaxClients < 0:
		return nil, fmt.Errorf("%w: overload MaxClients %d", notch.ErrInvalid, cfg.MaxClients)
	case cfg.Mode > ModeOff:
		return nil, fmt.Errorf("%w: overload Mode %v", notch.ErrInvalid, cfg.Mode)
	case cfg.StalePolicy > StaleFallbackLimit:
		return nil, fmt.Errorf("%w: overload StalePolicy %v", notch.ErrInvalid, cfg.StalePolicy)
	case cfg.StalePolicy == StaleFallbackLimit && !(cfg.FallbackLimit > 0 && !math.IsInf(cfg.FallbackLimit, 0)):
		return nil, fmt.Errorf("%w: overload FallbackLimit %v", notch.ErrInvalid, cfg.FallbackLimit)
	}
	if err := cfg.Fuse.defaults(); err != nil {
		return nil, err
	}
	if scope == nil {
		scope = notch.NewDiscard()
	}
	th := &Throttle{
		cfg:      cfg,
		now:      cfg.Now,
		verdicts: make([]verdict, len(cfg.Heuristics)),
		clients:  newClients(cfg.MaxClients, times(idleIntervals, cfg.Interval)),
	}
	th.mode.Store(uint32(cfg.Mode))
	th.fuse.policy = cfg.Fuse
	th.staleAfter = times(cfg.Fuse.Window, cfg.Interval)
	th.openAfter = int64(times(openIntervals, cfg.Interval))
	if th.now == nil {
		th.now = time.Now
	}
	start := th.now()
	deterministic := cfg.Now != nil
	th.lim = newBucket(start, deterministic)
	if cfg.StalePolicy == StaleFallbackLimit {
		th.fallback = newBucket(start, deterministic)
		th.fallback.set(start, cfg.FallbackLimit, cfg.Burst)
	}
	th.lastShed.Store(-int64(cfg.Interval))
	if cfg.Mode == ModeOff {
		th.setLimit(start, cfg.MaxLimit)
	} else {
		th.setLimit(start, cfg.InitialLimit)
	}
	th.hints.Store(newRetryHints(cfg.Interval))

	// Assign each heuristic to its bottleneck evidence group.
	groupIDs := map[string]int{}
	th.groups = make([]int, len(cfg.Heuristics))
	for i, h := range cfg.Heuristics {
		id, ok := groupIDs[h.Group]
		if !ok {
			id = len(groupIDs)
			groupIDs[h.Group] = id
		}
		th.groups[i] = id
	}
	th.numGroups = len(groupIDs)
	th.stepScratch = make([]groupEval, th.numGroups)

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

// register registers the throttle's metrics in scope.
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
	remove, err = scope.CounterVecFunc("overload_shed_total", "Requests the throttle shed.", []string{"priority", "reason"}, func(_ context.Context, v *notch.Values) {
		for p := range th.shed {
			if p == priorityIndex(Critical) {
				continue
			}
			for r := range th.shed[p] {
				v.Set(float64(th.shed[p][r].load()), priorityNames[p], reasonNames[r])
			}
		}
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	remove, err = scope.CounterVecFunc("overload_would_shed_total", "Requests the throttle would have shed in dry-run mode.", []string{"priority", "reason"}, func(_ context.Context, v *notch.Values) {
		for p := range th.wouldShed {
			if p == priorityIndex(Critical) {
				continue
			}
			for r := range th.wouldShed[p] {
				v.Set(float64(th.wouldShed[p][r].load()), priorityNames[p], reasonNames[r])
			}
		}
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	for _, c := range []struct {
		name, help string
		fn         func(context.Context) float64
	}{
		{"overload_step_panics_total", "Steps of the throttle that panicked, after which it stopped limiting.", func(context.Context) float64 {
			return float64(th.panics.Load())
		}},
		{"overload_fuse_blows_total", "Times the throttle's fuse blew.", func(context.Context) float64 {
			return float64(th.fuse.blows.Load())
		}},
		{"overload_clients_overflow_total", "Requests routed to client fair-share overflow buckets because MaxClients was reached.", func(context.Context) float64 {
			return float64(th.clients.overflowHits.load())
		}},
	} {
		if remove, err = scope.CounterFunc(c.name, c.help, c.fn); err != nil {
			return err
		}
		th.remove = append(th.remove, remove)
	}
	remove, err = scope.GaugeVecFunc("overload_state", "Current operating state of the throttle (1 for the active state, 0 otherwise).", []string{"state"}, func(_ context.Context, v *notch.Values) {
		cur := th.stateName()
		for _, name := range stateNames {
			v.Set(b2f(name == cur), name)
		}
	})
	if err != nil {
		return err
	}
	th.remove = append(th.remove, remove)
	for _, g := range []struct {
		name, help string
		fn         func(context.Context) float64
	}{
		{"overload_limit", "Requests per second the throttle admits, 0 while unlimited.", func(context.Context) float64 {
			return finiteOrZero(th.Limit())
		}},
		{"overload_capacity", "The server's capacity the throttle remembers, in requests per second, 0 without one.", func(context.Context) float64 {
			return math.Float64frombits(th.capacityBits.Load())
		}},
		{"overload_client_share", "Requests per second the throttle admits from each client, 0 while uncapped.", func(context.Context) float64 {
			return finiteOrZero(math.Float64frombits(th.clients.share.Load()))
		}},
		{"overload_clients", "Clients the throttle tracks for fairness.", func(context.Context) float64 {
			return float64(th.clients.n.Load())
		}},
		{"overload_inflight", "Requests currently holding a Lease from Acquire or Wrap.", func(context.Context) float64 {
			return float64(th.inFlight.Load())
		}},
		{"overload_fuse_blown", "1 while the throttle's fuse is blown, 0 otherwise.", func(context.Context) float64 {
			return b2f(th.fuse.blown.Load())
		}},
		{"overload_last_step_timestamp_seconds", "Unix timestamp in seconds of the last completed throttle step, 0 before the first step.", func(context.Context) float64 {
			ns := th.lastStepUnix.Load()
			if ns == 0 {
				return 0
			}
			return float64(ns) / 1e9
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

var (
	stepBuckets = notch.ExponentialBuckets(1e-5, 4, 8)
	stateNames  = [...]string{"open", "limiting", "blown", "stale", "off"}
)

func (th *Throttle) stateName() string {
	if th.Mode() == ModeOff {
		return "off"
	}
	if th.elapsed()-th.lim.stepped.Load() > th.openAfter {
		return "stale"
	}
	if th.fuse.blown.Load() {
		return "blown"
	}
	if !th.lim.open.Load() {
		return "limiting"
	}
	return "open"
}

func finiteOrZero(v float64) float64 {
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 0
	}
	return v
}

// Mode returns the throttle's current operating mode.
func (th *Throttle) Mode() Mode {
	return Mode(th.mode.Load())
}

// SetMode changes the throttle's operating mode live. Switching to ModeOff
// immediately opens the throttle and forgets active overload state. An
// invalid Mode panics.
func (th *Throttle) SetMode(m Mode) {
	if m > ModeOff {
		panic(fmt.Sprintf("overload: invalid Mode %v", m))
	}
	prev := Mode(th.mode.Swap(uint32(m)))
	if m == ModeOff && prev != ModeOff {
		th.stepMu.Lock()
		th.open(th.safeNow())
		th.stepMu.Unlock()
	}
}

// Allow reports whether to admit a Normal request of the anonymous client
// now.
func (th *Throttle) Allow() bool {
	return th.Admit(Request{}).Admitted
}

// Admit evaluates rate, fair-share, and priority admission for req and
// returns a Decision without tracking in-flight concurrency. For hard
// MaxInFlight enforcement and direct goodput measurement, use Acquire.
func (th *Throttle) Admit(req Request) Decision {
	return th.decide(req, false)
}

// Acquire evaluates admission for req including MaxInFlight concurrency
// enforcement and returns a Lease and Decision. When dec.Admitted is true,
// the caller must call lease.Done() (or lease.DoneError() on server errors)
// when the request finishes.
func (th *Throttle) Acquire(req Request) (Lease, Decision) {
	dec := th.decide(req, true)
	if !dec.Admitted {
		return Lease{}, dec
	}
	th.directUsed.Store(true)
	return Lease{th: th}, dec
}

func (th *Throttle) release(good bool) {
	th.inFlight.Add(-1)
	if good {
		th.goodput.inc()
	}
}

func (th *Throttle) decide(req Request, trackInFlight bool) Decision {
	p := normalizePriority(req.Priority)
	pi := priorityIndex(p)
	mode := Mode(th.mode.Load())

	if p == Critical || mode == ModeOff {
		if trackInFlight {
			th.inFlight.Add(1)
		}
		th.admitted[pi].inc()
		return Decision{Admitted: true}
	}

	// Hard MaxInFlight concurrency backstop (checked before spending rate
	// or fair-share tokens).
	maxIF := int64(th.cfg.MaxInFlight)
	if trackInFlight && maxIF > 0 {
		if !th.tryTakeInFlight(maxIF) {
			if p == Normal {
				th.recordNormalShed(th.elapsed())
			}
			return th.shedDecision(pi, ReasonInFlight, mode, trackInFlight)
		}
	} else if trackInFlight {
		th.inFlight.Add(1)
	}

	if th.lim.open.Load() {
		if th.cfg.StalePolicy == StaleFallbackLimit {
			t := th.elapsed()
			if t-th.lim.stepped.Load() > th.openAfter {
				if th.fallback.allow(t) {
					th.admitted[pi].inc()
					return Decision{Admitted: true}
				}
				if p == Normal {
					th.recordNormalShed(t)
				}
				if trackInFlight && mode == ModeEnforce {
					th.inFlight.Add(-1)
				}
				return th.shedDecision(pi, ReasonLimit, mode, false)
			}
		}
		th.admitted[pi].inc()
		return Decision{Admitted: true}
	}

	t := th.elapsed()
	stale := t-th.lim.stepped.Load() > th.openAfter
	if stale {
		switch th.cfg.StalePolicy {
		case StaleFailOpen:
			th.admitted[pi].inc()
			return Decision{Admitted: true}
		case StaleFallbackLimit:
			if th.fallback.allow(t) {
				th.admitted[pi].inc()
				return Decision{Admitted: true}
			}
			if p == Normal {
				th.recordNormalShed(t)
			}
			if trackInFlight && mode == ModeEnforce {
				th.inFlight.Add(-1)
			}
			return th.shedDecision(pi, ReasonLimit, mode, false)
		case StaleHoldLast:
			// Fall through to enforce current limit.
		}
	}

	var reason Reason
	if p == Low {
		if d := subClamped(t, th.lastShed.Load()); d >= 0 && d < int64(th.cfg.Interval) {
			reason = ReasonPriority
		}
	}
	if reason == 0 {
		if c, dt, ok := th.clients.allow(req.Key, t); !ok {
			reason = ReasonShare
		} else if th.lim.allow(t) {
			th.admitted[pi].inc()
			return Decision{Admitted: true}
		} else {
			th.clients.refund(c, dt, t)
			reason = ReasonLimit
			if p == Normal {
				th.recordNormalShed(t)
			}
		}
	}

	if trackInFlight && mode == ModeEnforce {
		th.inFlight.Add(-1)
	}
	return th.shedDecision(pi, reason, mode, false)
}

func (th *Throttle) tryTakeInFlight(maxIF int64) bool {
	for {
		cur := th.inFlight.Load()
		if cur >= maxIF {
			return false
		}
		if th.inFlight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (th *Throttle) shedDecision(pi int, reason Reason, mode Mode, takeSlotOnDryRun bool) Decision {
	ri := reasonIndex(reason)
	if mode == ModeDryRun {
		th.wouldShed[pi][ri].inc()
		if takeSlotOnDryRun {
			th.inFlight.Add(1)
		}
		th.admitted[pi].inc()
		return Decision{Admitted: true, Reason: reason}
	}
	th.shed[pi][ri].inc()
	return Decision{Admitted: false, Reason: reason, RetryAfter: th.hints.Load().pick()}
}

// recordNormalShed advances lastShed monotonically on any Normal shed.
func (th *Throttle) recordNormalShed(t int64) {
	for {
		old := th.lastShed.Load()
		if t <= old {
			return
		}
		if t-old <= int64(time.Millisecond) {
			return
		}
		if th.lastShed.CompareAndSwap(old, t) {
			return
		}
	}
}

// elapsed returns the time since the bucket's base, in nanoseconds. On the
// default clock it reads only the monotonic clock, which costs less than the
// wall clock time.Now reads too.
func (th *Throttle) elapsed() int64 {
	if th.cfg.Now == nil {
		return int64(time.Since(th.lim.base))
	}
	return th.lim.since(th.safeNow())
}

// safeNow calls th.now() safely, falling back to the last stepped time on
// custom clocks (or time.Now on the system clock) if Now panics.
func (th *Throttle) safeNow() (t time.Time) {
	defer func() {
		if recover() != nil {
			if th.cfg.Now != nil {
				t = th.lim.base.Add(time.Duration(th.lim.stepped.Load()))
			} else {
				t = time.Now()
			}
		}
	}()
	return th.now()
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

// InFlight returns the number of requests currently holding a Lease from
// Acquire or Wrap.
func (th *Throttle) InFlight() int64 {
	return th.inFlight.Load()
}

// Run primes the baseline immediately and calls Step every
// ThrottleConfig.Interval until ctx is done. When Run returns, the throttle
// stops limiting (at MaxLimit) and forgets the overload history.
func (th *Throttle) Run(ctx context.Context) {
	defer func() {
		th.stepMu.Lock()
		defer th.stepMu.Unlock()
		th.open(th.safeNow())
	}()
	if ctx.Err() != nil {
		return
	}
	th.stepContext(ctx)
	t := time.NewTicker(th.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			th.stepContext(ctx)
		}
	}
}

// Close stops limiting immediately (switching to ModeOff and opening the
// bucket) and removes every series the throttle recorded from its scope.
// Calling Close again does nothing.
func (th *Throttle) Close() {
	th.closeOnce.Do(func() {
		th.mode.Store(uint32(ModeOff))
		th.stepMu.Lock()
		th.open(th.safeNow())
		th.stepMu.Unlock()
		for _, remove := range th.remove {
			remove()
		}
		for _, v := range th.vecs {
			v.Reset()
		}
	})
}

// Step reads the heuristics and adapts the limit. A step is bounded to
// ThrottleConfig.Interval for registry collection and recovers panics
// safely, failing open and logging at most once per 10 seconds.
func (th *Throttle) Step() Report {
	return th.stepContext(context.Background())
}

func (th *Throttle) stepContext(parent context.Context) (r Report) {
	var onStep func(Report)
	var panicVal any
	var panicStack []byte
	var shouldLog bool
	r, onStep, panicVal, panicStack, shouldLog = th.stepLocked(parent)
	if shouldLog {
		th.logPanic("overload: a throttle step panicked, and the throttle stopped limiting", panicVal, panicStack)
	}
	if panicVal == nil && onStep != nil {
		var onStepPanic any
		var onStepStack []byte
		var logOnStep bool
		func() {
			defer func() {
				if v := recover(); v != nil {
					onStepPanic = v
					th.stepMu.Lock()
					defer th.stepMu.Unlock()
					r, logOnStep, onStepStack = th.recoveredLocked(th.safeNow(), v)
				}
			}()
			onStep(r)
		}()
		if logOnStep {
			th.logPanic("overload: a throttle step panicked, and the throttle stopped limiting", onStepPanic, onStepStack)
		}
	}
	return r
}

func (th *Throttle) stepLocked(parent context.Context) (r Report, onStep func(Report), panicVal any, panicStack []byte, shouldLog bool) {
	start := time.Now()
	th.stepMu.Lock()
	defer th.stepMu.Unlock()
	var now time.Time
	completedStep := false
	defer func() {
		if v := recover(); v != nil {
			panicVal = v
			if now.IsZero() {
				now = th.safeNow()
			}
			r, shouldLog, panicStack = th.recoveredLocked(now, v)
			completedStep = true
		}
		if completedStep {
			th.lim.stepped.Store(th.lim.since(th.safeNow()))
		}
	}()

	now = th.now()
	if th.Mode() == ModeOff {
		th.open(now)
		th.lastStepUnix.Store(now.UnixNano())
		completedStep = true
		return th.skipped(now), th.cfg.OnStep, nil, nil, false
	}
	if th.stepped {
		if now.Before(th.last) {
			// A non-monotonic custom clock stepped backwards: re-anchor
			// timers and buckets so overload state cannot wedge waiting for
			// the clock to catch up to the prior future timestamp.
			th.fuse.clamp(now)
			clear(th.verdicts)
			th.last = now
			t := th.lim.since(now)
			th.lastShed.Store(subClamped(t, int64(th.cfg.Interval)+1))
			if !th.lim.open.Load() {
				th.setLimit(now, th.Limit())
			}
			if th.fallback != nil {
				th.fallback.set(now, th.cfg.FallbackLimit, th.cfg.Burst)
			}
			th.clients.step(th.cfg.Interval.Seconds(), th.Limit(), t)
			th.lim.stepped.Store(t)
		} else if now.Sub(th.last) < th.cfg.Interval/2 {
			return th.skipped(now), th.cfg.OnStep, nil, nil, false
		}
	}

	readCtx := parent
	var cancel context.CancelFunc
	if th.cfg.Now == nil {
		readCtx, cancel = context.WithTimeout(parent, th.cfg.Interval)
		defer cancel()
	}
	readings, ok := th.obs.ObserveContext(readCtx, now)
	if !ok {
		return th.skipped(now), th.cfg.OnStep, nil, nil, false
	}

	r = Report{Time: now, Readings: slices.Clone(readings), Throughput: math.NaN(), Share: math.Inf(1)}
	nonCritAdm, good, shed := th.counts()
	first := !th.stepped
	dt := now.Sub(th.last).Seconds()
	var directRate float64
	if !first && dt > 0 {
		r.Admitted = float64(nonCritAdm-th.lastNonCrit) / dt
		r.Shed = float64(shed-th.shedSeen) / dt
		directRate = float64(good-th.lastGoodput) / dt
	}
	th.stepped, th.last, th.lastNonCrit, th.lastGoodput, th.shedSeen = true, now, nonCritAdm, good, shed

	// Evaluate heuristics per bottleneck evidence group.
	groups := th.stepScratch
	clear(groups)
	severity, headroom, valid, graded := 0.0, math.Inf(1), false, false
	for i, rd := range readings {
		v := &th.verdicts[i]
		g := &groups[th.groups[i]]
		th.missing[i].Set(b2f(rd.Unresolved))
		if rd.Valid {
			valid = true
			th.values[i].Set(rd.Value)
			inf := math.IsInf(rd.Value, 1)
			*v = verdict{value: rd.Value, known: true, hot: rd.Hot, inf: inf, at: now}
			if rd.Hot {
				r.Hot = true
				g.hot = true
				if inf {
					g.infiniteSignal = true
				}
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
			if v.hot {
				g.staleHot = true
				if v.inf {
					g.infiniteSignal = true
				}
			}
		}
		if th.binary[i] {
			g.hasBinary = true
			if v.known {
				g.binaryKnown = true
				g.binaryHot = g.binaryHot || v.hot
			}
		} else if v.known {
			graded = true
			headroom = min(headroom, headroomOf(rd.Threshold, v.value))
		}
	}

	// Determine queueing per bottleneck group:
	// A group with Binary heuristics vetoes cutting ONLY if at least one
	// Binary heuristic in that group is known & cool, none is hot, and no
	// +Inf stall reading is active. An unknown/unresolved Binary sensor
	// never vetoes valid overload evidence.
	queueingHot := false
	queueingStale := false
	for i := range groups {
		g := &groups[i]
		gQueueing := !g.hasBinary || !g.binaryKnown || g.binaryHot || g.infiniteSignal
		if g.hot && gQueueing {
			queueingHot = true
		}
		if g.staleHot && gQueueing {
			queueingStale = true
		}
	}

	// Resolve throughput: explicit Signal -> direct Acquire/Wrap goodput ->
	// non-Critical admitted rate.
	completed := r.Admitted
	hasTput := false
	if th.tput != nil {
		r.ThroughputUnresolved = !th.obs.resolved(th.tput)
		if v, ok := th.obs.eval(th.tput); ok {
			r.Throughput, completed, hasTput = v, v, true
		}
	}
	if !hasTput && th.directUsed.Load() && !first {
		r.Throughput, completed, hasTput = directRate, directRate, true
	}
	th.tputUnresolved.Store(r.ThroughputUnresolved)

	// Smooth low-RPS completion counts lightly to prevent 250ms quantization
	// noise when very few completions occurred in the step, while keeping
	// instant tracking at normal/high RPS and during complete stalls.
	effectiveCompleted := completed
	if !first && completed > 0 {
		if th.ewmaRate == 0 {
			th.ewmaRate = completed
		} else {
			th.ewmaRate = 0.5*completed + 0.5*th.ewmaRate
		}
		if completed*dt < lowRPSCountThreshold && th.ewmaRate > completed {
			effectiveCompleted = th.ewmaRate
		}
	} else if !first && completed == 0 {
		th.ewmaRate = 0
	}

	r.Slow = r.Hot && !queueingHot
	cut := r.Hot && queueingHot

	// Distinguish idle (Admitted==0 && Shed==0 && completed==0) from active
	// stall (traffic arriving while completed==0).
	activeTraffic := r.Shed > 0 || completed > 0 || r.Admitted > 0
	melt := (cut || queueingStale && !r.Hot) && activeTraffic
	blew, healed := th.fuse.step(now, melt)

	old := th.Limit()
	th.steps++
	slot := th.steps % uint64(len(th.rates))
	th.rates[slot] = completed
	th.admits[slot] = r.Admitted
	r.Blown = th.fuse.blown.Load()
	th.hint(now)

	easing := cut && th.easing && severity < easingRatio*th.severity

	limit := old
	switch {
	case first:
	case blew:
		th.ramp = false
		th.healthySteps = 0
		if m := th.holdRate(); m > 0 {
			th.hold = max(th.cfg.MinLimit, th.cfg.Backoff*m, min(th.hold, m))
			limit = th.hold
		}
	case r.Blown:
		th.healthySteps = 0
	case healed:
		clear(th.verdicts)
		th.obs.forget()
		th.ramp = true
		th.healthySteps = 0
		th.capacity = max(th.capacity, th.peak)
	case easing || queueingStale && !r.Hot:
		th.healthySteps = 0
	case cut:
		th.healthySteps = 0
		cutRatio := min(maxCutRatio, max(th.cfg.Backoff, 1/severity))
		switch {
		case !(effectiveCompleted > 0):
			// Active stall: requests are arriving or shed with 0 completions.
			if r.Admitted > 0 || r.Shed > 0 {
				base := limit
				if math.IsInf(base, 1) {
					base = max(r.Admitted, th.capacity)
				}
				if base > 0 {
					c := base * th.cfg.Backoff
					if th.hold > 0 {
						c = max(c, th.hold)
					}
					limit, th.ramp = min(limit, c), false
				}
			}
		case th.hold > 0 && (effectiveCompleted*cutRatio < th.hold || effectiveCompleted*cutRatio >= limit):
			c := effectiveCompleted * cutRatio
			limit, th.ramp = max(min(limit, c), th.hold), false
		default:
			c := effectiveCompleted * cutRatio
			if r.Shed > 0 && effectiveCompleted < th.capacity {
				th.capacity = (th.capacity + effectiveCompleted) / 2
			} else {
				th.capacity = effectiveCompleted
			}
			th.peak = max(th.peak, effectiveCompleted)
			limit, th.ramp = min(limit, c), false
		}
	case !math.IsInf(limit, 1):
		// Floor recovery growth at 1 + Increase so near-threshold traffic
		// never stalls recovery, while high headroom probes quadratically
		// faster up to 2x.
		up := 1 + th.cfg.Increase
		if graded && !r.Slow {
			h := max(headroom-1, 0)
			up = min(2, max(1+th.cfg.Increase, 1+th.cfg.Increase*h*h))
		}
		if th.ramp {
			// Bounded post-heal ramp: recover briskly at 1.5x/step toward
			// remembered capacity without blindly doubling past it.
			const rampFactor = 1.5
			if th.capacity > 0 && limit < th.capacity {
				limit = max(limit*rampFactor, limit+(th.capacity-limit)/2)
				if limit >= th.capacity {
					th.ramp = false
				}
			} else {
				limit *= rampFactor
			}
		} else {
			limit = max(limit*up, limit+(th.capacity-limit)/2)
		}
		// Require consecutive healthy, non-shedding steps well below the
		// limit before opening back to MaxLimit, preventing a single 250ms
		// lull from wiping learned capacity.
		if r.Shed == 0 && completed >= 0 && old >= 1.5*completed {
			th.healthySteps++
			if th.healthySteps >= resetHealthySteps {
				limit, th.ramp, th.capacity, th.peak, th.hold, th.healthySteps = th.cfg.MaxLimit, false, 0, 0, 0, 0
			}
		} else {
			th.healthySteps = 0
		}
	default:
		th.healthySteps = 0
	}

	if valid {
		th.easing = cut && !r.Blown && (th.easing || limit < old)
		th.severity = severity
	}
	if !(limit > 0) {
		limit = old
	}
	limit = min(max(limit, th.cfg.MinLimit), th.cfg.MaxLimit)
	tNow := th.lim.since(now)
	if limit != old {
		th.setLimit(now, limit)
	} else {
		th.lim.clamp(tNow)
	}
	if th.fallback != nil {
		th.fallback.clamp(tNow)
	}
	if oldShed := th.lastShed.Load(); oldShed > tNow {
		th.lastShed.CompareAndSwap(oldShed, subClamped(tNow, int64(th.cfg.Interval)+1))
	}
	th.capacityBits.Store(math.Float64bits(th.capacity))
	th.lastStepUnix.Store(now.UnixNano())
	r.Limit = limit
	if !first && dt > 0 {
		r.Share = th.clients.step(dt, limit, tNow)
	}
	th.stepTime.Observe(time.Since(start).Seconds())
	completedStep = true
	return r, th.cfg.OnStep, nil, nil, false
}

const (
	openIntervals        = 8
	easingRatio          = 0.8
	saturatedShare       = 0.9
	maxCutRatio          = 0.95
	resetHealthySteps    = 4
	lowRPSCountThreshold = 5
	panicLogInterval     = 10 * time.Second
)

// counts returns non-Critical admitted, direct goodput, and total shed (or
// would-shed in ModeDryRun) counts since the throttle started.
func (th *Throttle) counts() (nonCritAdm, good, shed uint64) {
	nonCritAdm = th.admitted[priorityIndex(Low)].load() + th.admitted[priorityIndex(Normal)].load()
	good = th.goodput.load()
	if th.Mode() == ModeDryRun {
		for p := range th.wouldShed {
			for i := range th.wouldShed[p] {
				shed += th.wouldShed[p][i].load()
			}
		}
	} else {
		for p := range th.shed {
			for i := range th.shed[p] {
				shed += th.shed[p][i].load()
			}
		}
	}
	return nonCritAdm, good, shed
}

// skipped returns the report of a step that did not evaluate heuristics.
func (th *Throttle) skipped(now time.Time) Report {
	r := Report{
		Time: now, Skipped: true, Blown: th.fuse.blown.Load(), Limit: th.Limit(),
		Throughput: math.NaN(), Share: math.Float64frombits(th.clients.share.Load()),
	}
	if dt := now.Sub(th.last).Seconds(); dt > 0 {
		nonCritAdm, _, shed := th.counts()
		r.Admitted = float64(nonCritAdm-th.lastNonCrit) / dt
		r.Shed = float64(shed-th.shedSeen) / dt
	}
	return r
}

// recoveredLocked stops the throttle's limiting after a step panics,
// failing fully open regardless of MaxLimit, and returns whether the
// caller should log the panic after releasing stepMu.
func (th *Throttle) recoveredLocked(now time.Time, v any) (Report, bool, []byte) {
	th.panics.Add(1)
	th.open(now)
	th.lim.open.Store(true)
	th.limitBits.Store(math.Float64bits(math.Inf(1)))
	shouldLog := th.claimPanicLog(now.UnixNano())
	var stack []byte
	if shouldLog {
		stack = debug.Stack()
	}
	return Report{Time: now, Limit: th.Limit(), Throughput: math.NaN(), Share: math.Inf(1)}, shouldLog, stack
}

func (th *Throttle) claimPanicLog(nowNano int64) bool {
	last := th.lastPanicLog.Load()
	if last == 0 || nowNano-last >= int64(panicLogInterval) {
		return th.lastPanicLog.CompareAndSwap(last, nowNano)
	}
	return false
}

func (th *Throttle) logPanic(msg string, v any, stack []byte) {
	logger := th.cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Error(msg, "panic", v, "stack", string(stack))
}

// open stops limiting at MaxLimit and resets all overload history so a
// restarted or recovered throttle starts clean. It runs under stepMu.
func (th *Throttle) open(now time.Time) {
	th.ramp, th.easing, th.capacity, th.peak, th.hold = false, false, 0, 0, 0
	th.healthySteps, th.ewmaRate, th.steps = 0, 0, 0
	clear(th.rates[:])
	clear(th.admits[:])
	clear(th.verdicts)
	th.obs.forget()
	th.fuse.reset()
	th.hint(now)
	th.capacityBits.Store(0)
	th.clients.share.Store(math.Float64bits(math.Inf(1)))
	th.lastShed.Store(subClamped(th.lim.since(now), int64(th.cfg.Interval)+1))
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
// fraction of, 0 without one.
func (th *Throttle) holdRate() float64 {
	rates, saturated := th.scratch[:0], 0.0
	n := min(th.steps, uint64(th.cfg.Fuse.Window))
	for i := range n {
		j := (th.steps - i) % uint64(len(th.rates))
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
	after := min(max(th.cfg.Interval, th.fuse.healsIn(now)), maxRetryAfter)
	if old := th.hints.Load(); old.after.Milliseconds() != after.Milliseconds() {
		th.hints.Store(newRetryHints(after))
	}
}

// setLimit sets the limit, under stepMu, or before the throttle is shared.
func (th *Throttle) setLimit(now time.Time, limit float64) {
	th.limitBits.Store(math.Float64bits(limit))
	th.lim.set(now, limit, th.cfg.Burst)
}
