// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch"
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
	hopts := append([]notch.Option{notch.WithUnit("seconds")}, opts...)
	wait, err := scope.Histogram(name+"_wait_seconds", "Time requests waited for a pool slot.", notch.DefaultBuckets(), hopts...)
	if err != nil {
		return nil, err
	}
	inflight, err := scope.IntGauge(name+"_requests", "Requests waiting for or holding a pool slot.")
	if err != nil {
		return nil, err
	}
	return &Pool{
		scope:    scope,
		name:     name,
		sem:      make(chan struct{}, size),
		wait:     wait,
		inflight: inflight,
	}, nil
}

// Acquire takes a slot from the pool, waiting until one is free or ctx is
// done. It records the wait duration in <name>_wait_seconds and tracks
// waiting and holding requests in <name>_requests.
func (p *Pool) Acquire(ctx context.Context) error {
	select {
	case p.sem <- struct{}{}:
		p.active.Add(1)
		p.inflight.Add(1)
		p.wait.Observe(0)
		return nil
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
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

// Heuristics returns SaturationHeuristics configured for this pool's wait
// and active-request metrics, bound to the pool's scope, plus an
// instantaneous wait-queue depth signal so complete worker stalls are
// detected immediately before waits exit.
func (p *Pool) Heuristics(target time.Duration) []Heuristic {
	hs := SaturationHeuristics(target, p.name+"_wait_seconds", p.name+"_requests")
	for i := range hs {
		if hs[i].Name != "sched_p99" {
			hs[i].Signal = hs[i].Signal.In(p.scope)
		}
	}
	hs = append(hs, Heuristic{
		Name:      p.name + "_queued",
		Signal:    Func(func() (float64, bool) { return float64(p.Waiting()), true }),
		Threshold: 0,
		Binary:    true,
		Group:     "pool",
	})
	return hs
}
