// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

func TestPoolAcquireReleaseAndHeuristics(t *testing.T) {
	if _, err := NewPool(nil, "", 4); !errors.Is(err, notch.ErrInvalid) {
		t.Fatalf("empty name: %v, want ErrInvalid", err)
	}
	if _, err := NewPool(nil, "db", 0); !errors.Is(err, notch.ErrInvalid) {
		t.Fatalf("zero size: %v, want ErrInvalid", err)
	}

	reg := notch.NewRegistry()
	scope := reg.Scope().Sub("api").Tagged(notch.Labels{"service": "orders"})
	pool, err := NewPool(scope, "worker", 2)
	if err != nil {
		t.Fatal(err)
	}
	if pool.Cap() != 2 || pool.Len() != 0 || pool.Waiting() != 0 {
		t.Fatalf("initial cap=%d len=%d waiting=%d", pool.Cap(), pool.Len(), pool.Waiting())
	}

	if !pool.TryAcquire() {
		t.Fatal("first TryAcquire failed")
	}
	if err := pool.Acquire(context.Background()); err != nil {
		t.Fatalf("second Acquire: %v", err)
	}
	if pool.TryAcquire() {
		t.Fatal("third TryAcquire succeeded on cap=2 pool")
	}
	if pool.Len() != 2 {
		t.Fatalf("len=%d, want 2", pool.Len())
	}

	// Canceled Acquire records wait and does not leak active/waiting counts.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := pool.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked Acquire: %v, want DeadlineExceeded", err)
	}
	if pool.Waiting() != 0 || pool.Len() != 2 {
		t.Fatalf("after timeout: len=%d waiting=%d, want 2, 0", pool.Len(), pool.Waiting())
	}

	// Verify heuristics bind to the prefixed/tagged scope and resolve cleanly.
	hs := pool.Heuristics(100 * time.Millisecond)
	if len(hs) != 4 {
		t.Fatalf("len(Heuristics) = %d, want 4", len(hs))
	}
	obs, err := newObserver(reg, hs...)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	obs.Observe(now)
	pool.Release()
	pool.Release()
	if pool.Len() != 0 {
		t.Fatalf("len after Release = %d, want 0", pool.Len())
	}
	for range 20 {
		if !pool.TryAcquire() {
			t.Fatal("TryAcquire failed on empty pool")
		}
		pool.Release()
	}
	rs := obs.Observe(now.Add(time.Second))
	if rs[0].Unresolved || rs[1].Unresolved {
		t.Errorf("pool heuristics unresolved in Sub/Tagged scope: %+v", rs)
	}
	if !rs[3].Valid || rs[3].Value != 0 {
		t.Errorf("queued heuristic = %+v, want 0", rs[3])
	}

	// Pre-canceled context fails Acquire even when a slot is free.
	canceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if err := pool.Acquire(canceled); !errors.Is(err, context.Canceled) {
		t.Errorf("Acquire(canceled) = %v, want context.Canceled", err)
	}
	if pool.Len() != 0 {
		t.Errorf("Acquire(canceled) leaked slot: len=%d", pool.Len())
	}

	// Multiple pools in one Throttle must not collide on heuristic names.
	pool2, err := NewPool(scope, "db", 8)
	if err != nil {
		t.Fatal(err)
	}
	hs2 := append(pool.Heuristics(100*time.Millisecond), pool2.Heuristics(200*time.Millisecond)...)
	if _, err := NewThrottle(reg.Scope(), ThrottleConfig{Heuristics: hs2}); err != nil {
		t.Fatalf("multi-pool NewThrottle: %v", err)
	}

	// Release on empty pool panics.
	defer func() {
		if recover() == nil {
			t.Error("extra Release did not panic")
		}
	}()
	pool.Release()
}
