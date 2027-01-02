// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"database/sql"
	"fmt"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// RegisterDB registers metrics about the connection pool of db in s, read
// from db.Stats, with the names of client_golang's DBStatsCollector:
//
//   - go_sql_max_open_connections, the limit SetMaxOpenConns sets, 0 if
//     unlimited, as client_golang writes it;
//   - go_sql_open_connections, go_sql_in_use_connections and
//     go_sql_idle_connections, the connections open, and of those the ones
//     in use and idle;
//   - go_sql_wait_count_total and go_sql_wait_duration_seconds_total, the
//     connections waited for and the time spent waiting;
//   - go_sql_max_idle_closed_total, go_sql_max_idle_time_closed_total and
//     go_sql_max_lifetime_closed_total, the connections closed because of
//     SetMaxIdleConns, SetConnMaxIdleTime and SetConnMaxLifetime.
//
// Give each pool its own Tagged scope, such as
// s.Tagged(notch.Labels{"db_name": "main"}) (client_golang's label).
// Registering db again in the same scope does nothing and returns the
// remove function of the first registration, but registering another
// *sql.DB in a scope that already has one returns an error wrapping
// notch.ErrConflict, since both would write the same series.
//
// The stats are read when the collector is registered, then on each
// scrape. Passing a nil scope or nil db returns an error wrapping
// notch.ErrInvalid. The counters count from when db was opened, which isn't
// known, so like the cgroup's they have no start time: no _created samples,
// created timestamps or OpenMetrics 2.0 and OTLP start times. Note that
// sql.DBStats.WaitDuration is a cumulative int64 time.Duration that overflows
// after roughly 292 years of combined goroutine wait time (negative values are
// clamped to 0). Until remove is called, the registry keeps db reachable for
// as long as it's reachable itself, and keeps reading it after db.Close: a
// closed pool shows 0 open/in-use/idle connections while its counters keep
// their final totals, so call remove when retiring a pool (for example,
// before or right after db.Close). remove stops reading db, deletes its series
// and lets the registry forget it, after which db can be registered in the
// scope again, or another pool in its place. Calling remove again does
// nothing, and it doesn't wait for scrapes: one that started before it
// returned may still read db once. On error, remove is nil.
func RegisterDB(s *notch.Scope, db *sql.DB) (remove func(), err error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil *sql.DB", notch.ErrInvalid)
	}
	return link.AddCollector(s, "sql", db, func(register link.Registrar) (func(), error) {
		c, err := newDBCollector(register, db)
		if err != nil {
			return nil, err
		}
		return c.update, nil
	})
}

// dbCollector mirrors the stats of a *sql.DB.
type dbCollector struct {
	db *sql.DB

	maxOpen, open, inUse, idle                          *notch.Gauge
	waitCount                                           *notch.Counter
	waitDuration                                        *notch.FloatCounter
	maxIdleClosed, maxIdleTimeClosed, maxLifetimeClosed *notch.Counter
}

func newDBCollector(register link.Registrar, db *sql.DB) (*dbCollector, error) {
	c := &dbCollector{db: db}
	p := plan{noStart: true}
	p.gauge(&c.maxOpen, "go_sql_max_open_connections", "Maximum number of open connections to the database.")
	p.gauge(&c.open, "go_sql_open_connections", "The number of established connections both in use and idle.")
	p.gauge(&c.inUse, "go_sql_in_use_connections", "The number of connections currently in use.")
	p.gauge(&c.idle, "go_sql_idle_connections", "The number of idle connections.")
	p.counter(&c.waitCount, "go_sql_wait_count_total", "The total number of connections waited for.")
	p.floatCounter(&c.waitDuration, "go_sql_wait_duration_seconds_total", "The total time blocked waiting for a new connection.")
	p.counter(&c.maxIdleClosed, "go_sql_max_idle_closed_total", "The total number of connections closed due to SetMaxIdleConns.")
	p.counter(&c.maxIdleTimeClosed, "go_sql_max_idle_time_closed_total", "The total number of connections closed due to SetConnMaxIdleTime.")
	p.counter(&c.maxLifetimeClosed, "go_sql_max_lifetime_closed_total", "The total number of connections closed due to SetConnMaxLifetime.")
	if err := p.register(register); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *dbCollector) update() {
	c.set(c.db.Stats())
}

func (c *dbCollector) set(st sql.DBStats) {
	c.maxOpen.Set(float64(max(st.MaxOpenConnections, 0)))
	c.open.Set(float64(st.OpenConnections))
	c.inUse.Set(float64(st.InUse))
	c.idle.Set(float64(st.Idle))
	link.SetCounter(c.waitCount, uint64(max(st.WaitCount, 0)))
	link.SetFloatCounter(c.waitDuration, max(st.WaitDuration, 0).Seconds())
	link.SetCounter(c.maxIdleClosed, uint64(max(st.MaxIdleClosed, 0)))
	link.SetCounter(c.maxIdleTimeClosed, uint64(max(st.MaxIdleTimeClosed, 0)))
	link.SetCounter(c.maxLifetimeClosed, uint64(max(st.MaxLifetimeClosed, 0)))
}
