// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"hash/maphash"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// A Priority orders requests for shedding.
type Priority uint8

const (
	// Normal requests are admitted at the throttle's limit.
	Normal Priority = iota
	// Low requests, such as batch jobs or prefetches, are shed for an
	// Interval after the throttle sheds a Normal request, so they take only
	// the capacity Normal ones leave.
	Low
	// Critical requests, such as health checks and scrapes of the server's
	// metrics, are always admitted and don't count against the limit, so
	// keep them few and cheap.
	Critical
)

// A Request describes a request for Admit.
type Request struct {
	// Key identifies the client the request is from, such as its address
	// or API key. While the throttle limits requests, a client that asks
	// for more than its fair share of the limit gets only that share, so
	// it can't crowd out the others (see ThrottleConfig.MaxClients). The
	// requests with an empty Key are one anonymous client's, so a flood
	// without keys can't crowd out the clients with keys either. The
	// throttle keeps a hash of each key, not the key.
	Key      string
	Priority Priority
}

// clientBurst is how far ahead of its fair share a client may get, the
// tolerance of its bucket, so that a client asking for less than its share
// isn't shed for the bursts of its random arrivals.
const clientBurst = 250 * time.Millisecond

// idleIntervals is how many Intervals without requests a client is kept
// for.
const idleIntervals = 8

// clients tracks the clients of a throttle's requests for fairness: how
// many requests each asked for since the previous step, and a GCRA bucket
// each (see bucket) that caps it at the fair share the step computed. The
// buckets share their interval and tolerance; each client keeps only its
// theoretical arrival time. Clients are keyed by the hash of their Key,
// and the anonymous client, of the requests without one, counts what it
// asks for in a counter of its own, since every request of a server
// without keys is its.
type clients struct {
	seed      maphash.Seed
	limit     int64
	idleFor   float64 // seconds
	n         atomic.Int64
	shards    [16]clientShard
	overflow  *client
	anon      client
	anonAsked counter
	share     atomic.Uint64
	interval  atomic.Int64
	tolerance atomic.Int64

	// demands is only used by step, under the throttle's mutex.
	demands []float64
}

type clientShard struct {
	mu sync.RWMutex
	m  map[uint64]*client
	_  [96]byte
}

type client struct {
	asked atomic.Uint64
	tat   atomic.Int64
	idle  float64 // seconds without requests
}

// newClients returns the clients of a throttle that tracks up to limit of
// them and forgets those idle for longer than idleFor.
func newClients(limit int, idleFor time.Duration) *clients {
	cs := &clients{seed: maphash.MakeSeed(), limit: int64(limit), idleFor: idleFor.Seconds(), overflow: &client{}}
	cs.share.Store(math.Float64bits(math.Inf(1)))
	cs.tolerance.Store(int64(clientBurst))
	for i := range cs.shards {
		cs.shards[i].m = map[uint64]*client{}
	}
	return cs
}

// allow counts a request of the client key at t, in nanoseconds since the
// throttle's base, and reports whether its fair share admits it, with the
// client whose token it took and the interval it added, if it took one
// (see refund). A client the table has no room for shares the overflow
// client's.
func (cs *clients) allow(key string, t int64) (*client, int64, bool) {
	var c *client
	if key == "" {
		c = &cs.anon
		cs.anonAsked.inc()
	} else {
		c = cs.get(key)
		c.asked.Add(1)
	}
	if math.IsInf(math.Float64frombits(cs.share.Load()), 1) {
		return nil, 0, true
	}
	interval := cs.interval.Load()
	if !admit(&c.tat, t, interval, cs.tolerance.Load()) {
		return nil, 0, false
	}
	return c, interval, true
}

// refund gives c back the token of duration dt that allow took, for a
// request the throttle then shed.
func (cs *clients) refund(c *client, dt int64) {
	if c != nil {
		c.tat.Add(-dt)
	}
}

func (cs *clients) get(key string) *client {
	h := maphash.String(cs.seed, key)
	sh := &cs.shards[h&uint64(len(cs.shards)-1)]
	sh.mu.RLock()
	c := sh.m[h]
	sh.mu.RUnlock()
	if c != nil {
		return c
	}
	if cs.n.Load() >= cs.limit {
		return cs.overflow
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if c = sh.m[h]; c != nil {
		return c
	}
	if cs.n.Add(1) > cs.limit {
		cs.n.Add(-1)
		return cs.overflow
	}
	c = &client{}
	sh.m[h] = c
	return c
}

// fairHeadroom is the share of the limit the clients' fair shares add up
// to, so that the throttle's bucket has room for their random arrivals
// when they ask for it all.
const fairHeadroom = 0.9

// step reads what the clients asked for over the dt seconds since the
// previous step, forgets those idle for longer than idleFor, and caps each
// at the fair share of fairHeadroom of limit until the next step, which it
// returns (+Inf if that covers what they all asked for). When the share
// becomes capped at t, in nanoseconds since the throttle's base, the
// clients start without the burst they saved while it wasn't.
func (cs *clients) step(dt, limit float64, t int64) float64 {
	d := cs.demands[:0]
	add := func(asked uint64) bool {
		if asked == 0 {
			return false
		}
		d = append(d, float64(asked)/dt)
		return true
	}
	read := func(c *client) {
		if add(c.asked.Swap(0)) {
			c.idle = 0
		} else {
			c.idle += dt
		}
	}
	for i := range cs.shards {
		sh := &cs.shards[i]
		sh.mu.Lock()
		for key, c := range sh.m {
			if read(c); c.idle > cs.idleFor {
				delete(sh.m, key)
				cs.n.Add(-1)
			}
		}
		sh.mu.Unlock()
	}
	read(cs.overflow)
	add(cs.anonAsked.swap())
	cs.demands = d
	share := fairShare(d, fairHeadroom*limit)
	if !math.IsInf(share, 1) {
		cs.interval.Store(intervalOf(share))
		if math.IsInf(math.Float64frombits(cs.share.Load()), 1) {
			cs.spend(t + cs.tolerance.Load())
		}
	}
	cs.share.Store(math.Float64bits(share))
	return share
}

// spend moves the theoretical arrival time of every client to at least
// tat.
func (cs *clients) spend(tat int64) {
	move := func(c *client) {
		for {
			old := c.tat.Load()
			if old >= tat || c.tat.CompareAndSwap(old, tat) {
				return
			}
		}
	}
	for i := range cs.shards {
		sh := &cs.shards[i]
		sh.mu.RLock()
		for _, c := range sh.m {
			move(c)
		}
		sh.mu.RUnlock()
	}
	move(cs.overflow)
	move(&cs.anon)
}

// fairShare returns the max-min fair share of limit among demands: the
// level at which the demands below it get all they ask for and the others
// split the rest equally. It's +Inf if limit covers all of them, or if
// there's only one, whom the throttle's own limit caps. It sorts demands.
func fairShare(demands []float64, limit float64) float64 {
	if math.IsInf(limit, 1) || len(demands) < 2 {
		return math.Inf(1)
	}
	total := 0.0
	for _, d := range demands {
		total += d
	}
	if total <= limit {
		return math.Inf(1)
	}
	slices.Sort(demands)
	left := limit
	for i, d := range demands {
		if share := left / float64(len(demands)-i); d >= share {
			return share
		}
		left -= d
	}
	return math.Inf(1)
}
