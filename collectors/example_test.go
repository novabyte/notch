// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package collectors_test

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/collectors"
)

func ExampleRegisterGo() {
	reg := notch.NewRegistry()
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		fmt.Println(err)
	}
	// Registering it again in the same scope does nothing.
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		fmt.Println(err)
	}

	out := reg.AppendText(nil)
	fmt.Println(bytes.Count(out, []byte("# TYPE go_goroutines gauge\n")))
	// Output: 1
}

// The runtime metrics RegisterGo leaves out, histograms included, are
// opt-in.
func ExampleRegisterGoRuntimeMetrics() {
	reg := notch.NewRegistry()
	if err := collectors.RegisterGo(reg.Scope()); err != nil {
		fmt.Println(err)
	}
	if err := collectors.RegisterGoRuntimeMetrics(reg.Scope()); err != nil {
		fmt.Println(err)
	}

	out := reg.AppendText(nil)
	fmt.Println(bytes.Count(out, []byte("# TYPE go_goroutines gauge\n")))
	fmt.Println(bytes.Count(out, []byte("# TYPE go_sched_latencies_seconds histogram\n")))
	// Output:
	// 1
	// 1
}

// Process and cgroup metrics aren't available everywhere, so a program
// that runs on several systems skips the collectors whose error wraps
// errors.ErrUnsupported, and fails on any other error.
func ExampleRegisterProcess() {
	reg := notch.NewRegistry()
	for _, register := range []func(*notch.Scope) error{
		func(s *notch.Scope) error { return collectors.RegisterGo(s) },
		collectors.RegisterProcess,
		collectors.RegisterCgroup,
	} {
		switch err := register(reg.Scope()); {
		case errors.Is(err, errors.ErrUnsupported):
			// Not on this system, such as cgroup metrics outside Linux.
		case err != nil:
			fmt.Println(err)
			return
		}
	}

	out := reg.AppendText(nil)
	fmt.Println(bytes.Count(out, []byte("# TYPE go_goroutines gauge\n")))
	// Output: 1
}

func ExampleRegisterBuildInfo() {
	reg := notch.NewRegistry()
	if err := collectors.RegisterBuildInfo(reg.Scope()); err != nil {
		fmt.Println(err)
	}

	out := reg.AppendText(nil)
	// The label values depend on how the binary was built.
	fmt.Print(regexp.MustCompile(`="[^"]*"`).ReplaceAllString(string(out), `="..."`))
	// Output:
	// # HELP go_build_info Build information about the main Go module.
	// # TYPE go_build_info gauge
	// go_build_info{checksum="...",path="...",version="..."} 1
}

// fakeDriver stands in for a database driver in the examples. Its
// connections do nothing.
type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return fakeConn{}, nil }

type fakeConn struct{}

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (fakeConn) Close() error                        { return nil }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

func init() {
	sql.Register("fake", fakeDriver{})
}

func ExampleRegisterDB() {
	db, err := sql.Open("fake", "main")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer db.Close()
	db.SetMaxOpenConns(10)
	// Open a connection, which stays in the pool, idle.
	if err = db.Ping(); err != nil {
		fmt.Println(err)
	}

	reg := notch.NewRegistry()
	remove, err := collectors.RegisterDB(reg.Scope().Tagged(notch.Labels{"db_name": "main"}), db)
	if err != nil {
		fmt.Println(err)
		return
	}

	out := reg.AppendText(nil)
	for line := range bytes.Lines(out) {
		if line[0] != '#' {
			fmt.Printf("%s", line)
		}
	}

	// Removing the collector deletes its series, and the registry forgets
	// the pool.
	remove()
	fmt.Printf("%q\n", reg.AppendText(nil))
	// Output:
	// go_sql_idle_connections{db_name="main"} 1
	// go_sql_in_use_connections{db_name="main"} 0
	// go_sql_max_idle_closed_total{db_name="main"} 0
	// go_sql_max_idle_time_closed_total{db_name="main"} 0
	// go_sql_max_lifetime_closed_total{db_name="main"} 0
	// go_sql_max_open_connections{db_name="main"} 10
	// go_sql_open_connections{db_name="main"} 1
	// go_sql_wait_count_total{db_name="main"} 0
	// go_sql_wait_duration_seconds_total{db_name="main"} 0
	// ""
}

func ExampleRegisterSelf() {
	reg := notch.NewRegistry()
	if err := collectors.RegisterSelf(reg.Scope()); err != nil {
		fmt.Println(err)
	}
	requests := notch.Must(reg.Scope().CounterVec("requests_total", "Requests, by path.", []string{"path"}, notch.WithMaxSeries(2)))
	for _, path := range []string{"/", "/a", "/b", "/c"} {
		requests.With(path).Inc()
	}

	out := reg.AppendText(nil)
	for line := range bytes.Lines(out) {
		if bytes.Contains(line, []byte(`{family="requests_total"}`)) {
			fmt.Printf("%s", line)
		}
	}
	// Output:
	// notch_overflow_lookups_total{family="requests_total"} 2
	// notch_series{family="requests_total"} 2
}
