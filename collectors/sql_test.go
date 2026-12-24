// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
)

// testDriver opens connections that do nothing, for pools without a
// database.
type testDriver struct{}

func (testDriver) Open(string) (driver.Conn, error)             { return testConn{}, nil }
func (testDriver) Connect(context.Context) (driver.Conn, error) { return testConn{}, nil }
func (d testDriver) Driver() driver.Driver                      { return d }

type testConn struct{}

func (testConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (testConn) Close() error                        { return nil }
func (testConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

// registerDB is RegisterDB without its remove function.
func registerDB(s *notch.Scope, db *sql.DB) error {
	_, err := RegisterDB(s, db)
	return err
}

func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(testDriver{})
	t.Cleanup(func() { db.Close() })
	return db
}

// checkDBStats checks the samples of the database/sql collector with the
// labels in out against st.
func checkDBStats(t *testing.T, out samples, labels string, st sql.DBStats) {
	t.Helper()
	for _, s := range []struct {
		name string
		want float64
	}{
		{"go_sql_max_open_connections", float64(st.MaxOpenConnections)},
		{"go_sql_open_connections", float64(st.OpenConnections)},
		{"go_sql_in_use_connections", float64(st.InUse)},
		{"go_sql_idle_connections", float64(st.Idle)},
		{"go_sql_wait_count_total", float64(st.WaitCount)},
		{"go_sql_wait_duration_seconds_total", st.WaitDuration.Seconds()},
		{"go_sql_max_idle_closed_total", float64(st.MaxIdleClosed)},
		{"go_sql_max_idle_time_closed_total", float64(st.MaxIdleTimeClosed)},
		{"go_sql_max_lifetime_closed_total", float64(st.MaxLifetimeClosed)},
	} {
		if got := out.value(t, s.name+labels); got != s.want {
			t.Errorf("%s%s = %v, want %v", s.name, labels, got, s.want)
		}
	}
}

func TestDBCollectorStats(t *testing.T) {
	r := notch.NewRegistry()
	var c *dbCollector
	_, err := link.AddCollector(r.Scope(), "sql", nil, func(register link.Registrar) (func(), error) {
		var err error
		c, err = newDBCollector(register, newTestDB(t))
		return func() {}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	c.set(sql.DBStats{
		MaxOpenConnections: 10,
		OpenConnections:    3,
		InUse:              2,
		Idle:               1,
		WaitCount:          4,
		WaitDuration:       1500 * time.Millisecond,
		MaxIdleClosed:      5,
		MaxIdleTimeClosed:  6,
		MaxLifetimeClosed:  7,
	})
	want := `# HELP go_sql_idle_connections The number of idle connections.
# TYPE go_sql_idle_connections gauge
go_sql_idle_connections 1
# HELP go_sql_in_use_connections The number of connections currently in use.
# TYPE go_sql_in_use_connections gauge
go_sql_in_use_connections 2
# HELP go_sql_max_idle_closed_total The total number of connections closed due to SetMaxIdleConns.
# TYPE go_sql_max_idle_closed_total counter
go_sql_max_idle_closed_total 5
# HELP go_sql_max_idle_time_closed_total The total number of connections closed due to SetConnMaxIdleTime.
# TYPE go_sql_max_idle_time_closed_total counter
go_sql_max_idle_time_closed_total 6
# HELP go_sql_max_lifetime_closed_total The total number of connections closed due to SetConnMaxLifetime.
# TYPE go_sql_max_lifetime_closed_total counter
go_sql_max_lifetime_closed_total 7
# HELP go_sql_max_open_connections Maximum number of open connections to the database.
# TYPE go_sql_max_open_connections gauge
go_sql_max_open_connections 10
# HELP go_sql_open_connections The number of established connections both in use and idle.
# TYPE go_sql_open_connections gauge
go_sql_open_connections 3
# HELP go_sql_wait_count_total The total number of connections waited for.
# TYPE go_sql_wait_count_total counter
go_sql_wait_count_total 4
# HELP go_sql_wait_duration_seconds_total The total time blocked waiting for a new connection.
# TYPE go_sql_wait_duration_seconds_total counter
go_sql_wait_duration_seconds_total 1.5
`
	if got := scrape(r); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}

	c.set(sql.DBStats{MaxOpenConnections: 0, WaitCount: -1})
	out := scrape(r)
	if !strings.Contains(out, "\ngo_sql_max_open_connections 0\n") {
		t.Errorf("no limit isn't 0, as client_golang writes it:\n%s", out)
	}
	if !strings.Contains(out, "\ngo_sql_wait_count_total 0\n") {
		t.Errorf("a negative count isn't 0:\n%s", out)
	}

	c.set(sql.DBStats{MaxOpenConnections: -1})
	if out = scrape(r); !strings.Contains(out, "\ngo_sql_max_open_connections 0\n") {
		t.Errorf("a negative limit isn't 0:\n%s", out)
	}
}

func TestDBCollector(t *testing.T) {
	r := notch.NewRegistry()
	db := newTestDB(t)
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	if _, err := RegisterDB(r.Scope().Tagged(notch.Labels{"db_name": "main"}), db); err != nil {
		t.Fatal(err)
	}
	const labels = `{db_name="main"}`
	out := scrapeSamples(t, r)
	checkDBStats(t, out, labels, sql.DBStats{MaxOpenConnections: 2})

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkDBStats(t, scrapeSamples(t, r), labels, sql.DBStats{MaxOpenConnections: 2, OpenConnections: 2, InUse: 2})

	// The third connection waits for one of the two. The channel is
	// buffered so that the goroutine ends even if the test fails first.
	type conn struct {
		c   *sql.Conn
		err error
	}
	got := make(chan conn, 1)
	go func() {
		c, err := db.Conn(ctx)
		got <- conn{c, err}
	}()
	for deadline := time.Now().Add(10 * time.Second); db.Stats().WaitCount == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the third connection isn't waiting after 10s")
		}
	}
	time.Sleep(time.Millisecond)
	c1.Close()
	third := <-got
	if third.err != nil {
		t.Fatalf("third connection: %v", third.err)
	}
	c3 := third.c
	out = scrapeSamples(t, r)
	checkDBStats(t, out, labels, db.Stats())
	if v := out.value(t, "go_sql_wait_count_total"+labels); v != 1 {
		t.Errorf("go_sql_wait_count_total = %v, want 1", v)
	}
	if v := out.value(t, "go_sql_wait_duration_seconds_total"+labels); !(v > 0) {
		t.Errorf("go_sql_wait_duration_seconds_total = %v, want more than 0", v)
	}

	// One idle connection is kept, the other closed.
	c2.Close()
	c3.Close()
	out = scrapeSamples(t, r)
	checkDBStats(t, out, labels, db.Stats())
	if v := out.value(t, "go_sql_idle_connections"+labels); v != 1 {
		t.Errorf("go_sql_idle_connections = %v, want 1", v)
	}
	if v := out.value(t, "go_sql_max_idle_closed_total"+labels); v != 1 {
		t.Errorf("go_sql_max_idle_closed_total = %v, want 1", v)
	}

	// A closed pool has no connections, and keeps its totals.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	out = scrapeSamples(t, r)
	checkDBStats(t, out, labels, db.Stats())
	if v := out.value(t, "go_sql_open_connections"+labels); v != 0 {
		t.Errorf("go_sql_open_connections = %v after Close, want 0", v)
	}
	if v := out.value(t, "go_sql_wait_count_total"+labels); v != 1 {
		t.Errorf("go_sql_wait_count_total = %v after Close, want 1", v)
	}
}

func TestDBCollectorRegisterAgain(t *testing.T) {
	r := notch.NewRegistry()
	main, other := newTestDB(t), newTestDB(t)
	main.SetMaxOpenConns(1)
	other.SetMaxOpenConns(2)
	if _, err := RegisterDB(r.Scope().Tagged(notch.Labels{"db_name": "main"}), main); err != nil {
		t.Fatal(err)
	}
	want := scrape(r)

	_, err := RegisterDB(r.Scope().Tagged(notch.Labels{"db_name": "main"}), other)
	if !errors.Is(err, notch.ErrConflict) {
		t.Errorf("another DB in the same scope: got %v, want ErrConflict", err)
	}
	t.Log(err)
	if got := scrape(r); got != want {
		t.Errorf("after another DB in the same scope:\n%s", got)
	}

	if _, err := RegisterDB(r.Scope().Tagged(notch.Labels{"db_name": "other"}), other); err != nil {
		t.Errorf("another DB in another scope: %v", err)
	}
	if _, err := RegisterDB(r.Scope().Tagged(notch.Labels{"db_name": "copy"}), main); err != nil {
		t.Errorf("the same DB in another scope: %v", err)
	}
	out := scrape(r)
	vals := scrapeSamples(t, r)
	for _, s := range []struct {
		name string
		want float64
	}{
		{`go_sql_max_open_connections{db_name="main"}`, 1},
		{`go_sql_max_open_connections{db_name="copy"}`, 1},
		{`go_sql_max_open_connections{db_name="other"}`, 2},
	} {
		if got := vals.value(t, s.name); got != s.want {
			t.Errorf("%s = %v, want %v", s.name, got, s.want)
		}
	}
	if n := strings.Count(out, "# TYPE go_sql_open_connections gauge\n"); n != 1 {
		t.Errorf("%d go_sql_open_connections families, want 1", n)
	}

	if _, err := RegisterDB(r.Scope(), nil); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("nil DB: got %v, want ErrInvalid", err)
	}
}

func TestDBCollectorConcurrentRegistration(t *testing.T) {
	r := notch.NewRegistry()
	shared := newTestDB(t)
	dbs := []*sql.DB{shared, shared, shared, newTestDB(t), newTestDB(t), newTestDB(t)}
	errs := make([]error, len(dbs))
	var wg sync.WaitGroup
	for i, db := range dbs {
		wg.Go(func() { _, errs[i] = RegisterDB(r.Scope(), db) })
	}
	wg.Wait()
	owners := map[*sql.DB]bool{}
	for i, err := range errs {
		switch {
		case err == nil:
			owners[dbs[i]] = true
		case !errors.Is(err, notch.ErrConflict):
			t.Errorf("registration %d: %v", i, err)
		}
	}
	if len(owners) != 1 {
		t.Errorf("%d DBs registered in one scope, want 1", len(owners))
	}
	if owners[shared] {
		for i, err := range errs[:3] {
			if err != nil {
				t.Errorf("registration %d of the registered DB: %v", i, err)
			}
		}
	}
}

// registerClosedDB registers a pool in a registry, closes it and returns
// a channel closed once the pool is garbage collected.
func registerClosedDB(t *testing.T) <-chan struct{} {
	t.Helper()
	db := sql.OpenDB(testDriver{})
	freed := make(chan struct{})
	runtime.AddCleanup(db, func(ch chan struct{}) { close(ch) }, freed)
	r := notch.NewRegistry()
	if _, err := RegisterDB(r.Scope(), db); err != nil {
		t.Fatal(err)
	}
	scrape(r)
	db.Close()
	return freed
}

func TestDBCollectorReleasesDB(t *testing.T) {
	waitFreed(t, registerClosedDB(t), "the registry kept the pool reachable after it became unreachable itself")
}

// TestDBCollectorRemove checks that the remove function of RegisterDB
// deletes the pool's series, lets the registry, which stays reachable,
// forget the pool, and frees the scope for the same pool or another one.
func TestDBCollectorRemove(t *testing.T) {
	r := notch.NewRegistry()
	s := r.Scope().Tagged(notch.Labels{"db_name": "main"})
	notch.Must(r.Scope().Gauge("other", "")).Set(1)
	freed := registerRemovedDB(t, r, s)
	if got, want := scrape(r), "# TYPE other gauge\nother 1\n"; got != want {
		t.Errorf("after remove: got\n%s\nwant\n%s", got, want)
	}
	waitFreed(t, freed, "the registry kept a removed pool reachable")

	other := newTestDB(t)
	other.SetMaxOpenConns(3)
	remove, err := RegisterDB(s, other)
	if err != nil {
		t.Fatalf("another pool after remove: %v", err)
	}
	if got := scrapeSamples(t, r).value(t, `go_sql_max_open_connections{db_name="main"}`); got != 3 {
		t.Errorf("go_sql_max_open_connections of the new pool = %v, want 3", got)
	}
	remove()
	if got, want := scrape(r), "# TYPE other gauge\nother 1\n"; got != want {
		t.Errorf("after the second remove: got\n%s\nwant\n%s", got, want)
	}
}

// registerRemovedDB registers a pool in s, scrapes r, then calls the
// remove function twice, closes the pool and returns a channel closed once
// the pool is garbage collected.
func registerRemovedDB(t *testing.T, r *notch.Registry, s *notch.Scope) <-chan struct{} {
	t.Helper()
	db := sql.OpenDB(testDriver{})
	freed := make(chan struct{})
	runtime.AddCleanup(db, func(ch chan struct{}) { close(ch) }, freed)
	remove, err := RegisterDB(s, db)
	if err != nil {
		t.Fatal(err)
	}
	if out := scrape(r); !strings.Contains(out, `go_sql_open_connections{db_name="main"} 0`) {
		t.Fatalf("before remove:\n%s", out)
	}
	remove()
	remove()
	db.Close()
	return freed
}

// waitFreed collects garbage until freed is closed, and fails the test
// with msg if that takes more than about 5 seconds.
func waitFreed(t *testing.T, freed <-chan struct{}, msg string) {
	t.Helper()
	for range 500 {
		runtime.GC()
		select {
		case <-freed:
			return
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatal(msg)
}
