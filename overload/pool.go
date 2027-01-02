// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// A Pool is a bounded concurrency semaphore that records wait duration and
// active-request metrics in a notch.Scope for use with SaturationHeuristics.
// Acquire increments the active-request gauge while waiting and holding a
// slot and observes the time waited when a slot is granted or the context
// ends. Release frees the slot and decrements the gauge.
type Pool struct {
	scope    *notch.Scope
	name     string
	sem      chan struct{}
	wait     *notch.Histogram
	inflight *notch.IntGauge
	waiting  atomic.Int64
	active   atomic.Int64
}

// NewPool registers <name>_wait_seconds (histogram) and <name>_requests
// (int gauge) in scope and returns a Pool with capacity size. A nil scope
// discards metrics while still enforcing the semaphore bound.
func NewPool(scope *notch.Scope, name string, size int, opts ...notch.Option) (*Pool, error) {
	if name == "" {
		return nil, fmt.Errorf("%w: overload pool name empty", notch.ErrInvalid)
	}
	if size < 1 {
		return nil, fmt.Errorf("%w: overload pool size %d", notch.ErrInvalid, size)
	}
	if scope == nil {
		scope = notch.NewDiscard()
	}
	hopts := make([]any, 0, len(opts)+1)
	for _, opt := range opts {
		if opt != nil {
			hopts = append(hopts, opt)
		}
	}
	// Pool owns the "seconds" unit for <name>_wait_seconds.
	hopts = append(hopts, notch.WithUnit("seconds"))
	ms, err := link.Register(scope, []link.Spec{
		{Kind: link.Histogram, Name: name + "_wait_seconds", Help: "Time requests waited for a pool slot.", Bounds: notch.DefaultBuckets(), Options: hopts},
		{Kind: link.IntGauge, Name: name + "_requests", Help: "Requests waiting for or holding a pool slot."},
	})
	if err != nil {
		return nil, err
	}
	return &Pool{
		scope:    scope,
		name:     name,
		sem:      make(chan struct{}, size),
		wait:     ms[0].(*notch.Histogram),
		inflight: ms[1].(*notch.IntGauge),
	}, nil
}

// Acquire takes a slot from the pool, waiting until one is free or ctx is
// done. It records the wait duration in <name>_wait_seconds and tracks
// waiting and holding requests in <name>_requests.
func (p *Pool) Acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case p.sem <- struct{}{}:
		p.active.Add(1)
		p.inflight.Add(1)
		p.wait.Observe(0)
		return nil
	default:
	}
	start := time.Now()
	p.waiting.Add(1)
	p.inflight.Add(1)
	select {
	case p.sem <- struct{}{}:
		p.waiting.Add(-1)
		p.active.Add(1)
		p.wait.ObserveDuration(time.Since(start))
		return nil
	case <-ctx.Done():
		p.waiting.Add(-1)
		p.inflight.Add(-1)
		p.wait.ObserveDuration(time.Since(start))
		return ctx.Err()
	}
}

// TryAcquire takes a slot without blocking and reports whether it succeeded.
func (p *Pool) TryAcquire() bool {
	select {
	case p.sem <- struct{}{}:
		p.active.Add(1)
		p.inflight.Add(1)
		p.wait.Observe(0)
		return true
	default:
		return false
	}
}

// Release returns a slot taken with Acquire or TryAcquire.
func (p *Pool) Release() {
	select {
	case <-p.sem:
		p.active.Add(-1)
		p.inflight.Add(-1)
	default:
		panic("overload: Pool.Release without matching Acquire")
	}
}

// Cap returns the maximum number of concurrent slots.
func (p *Pool) Cap() int { return cap(p.sem) }

// Len returns the number of slots currently held.
func (p *Pool) Len() int { return int(p.active.Load()) }

// Waiting returns the number of goroutines currently waiting for a slot.
func (p *Pool) Waiting() int { return int(p.waiting.Load()) }

// Heuristics returns saturation heuristics configured for this pool's wait
// and active-request metrics, bound to the pool's scope, plus an
// instantaneous wait-queue depth signal so complete worker stalls are
// detected immediately before waits exit. All heuristic names are prefixed
// with the pool's name so multiple Pools can share one Throttle.
func (p *Pool) Heuristics(target time.Duration) []Heuristic {
	hs := SaturationHeuristics(target, p.name+"_wait_seconds", p.name+"_requests")
	hs[0].Name = p.name + "_wait_p99"
	hs[0].Group = p.name
	hs[0].Signal = hs[0].Signal.In(p.scope)
	hs[1].Name = p.name + "_inflight"
	hs[1].Group = p.name
	hs[1].Signal = hs[1].Signal.In(p.scope)
	hs[2].Name = p.name + "_sched_p99"
	hs = append(hs, Heuristic{
		Name:      p.name + "_queued",
		Signal:    Func(func() (float64, bool) { return float64(p.Waiting()), true }),
		Threshold: float64(max(1, p.Cap()/4)),
		Group:     p.name,
	})
	return hs
}
