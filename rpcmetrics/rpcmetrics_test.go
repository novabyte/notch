// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package rpcmetrics

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/novabyte/notch"
	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/race"
	"github.com/novabyte/notch/notchtest"
)

func samples(t *testing.T, reg *notch.Registry, substrings ...string) []string {
	t.Helper()
	list, err := notchtest.Samples(reg)
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, s := range list {
		if line := s.String(); slices.ContainsFunc(substrings, func(sub string) bool { return strings.Contains(line, sub) }) {
			lines = append(lines, line)
		}
	}
	return lines
}

func equalLines(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestServerAndClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := notch.NewRegistry()
		srv := notch.Must(NewServer(reg.Scope(), Config{
			System: SystemConnect,
		}))
		cli := notch.Must(NewClient(reg.Scope().Tagged(notch.Labels{"peer": "users"}), Config{
			System: SystemGRPC,
		}))

		c1 := srv.Start("/acme.users.v1.UserService/GetUser")
		if got := srv.active.Value(); got != 1 {
			t.Fatalf("server active = %d, want 1", got)
		}
		time.Sleep(100 * time.Millisecond)
		c1.End(t.Context(), CodeOK)
		// Idempotent End must not double-count or go negative.
		c1.End(t.Context(), codeUnavailable)

		c2 := srv.Start("acme.users.v1.UserService/GetUser")
		time.Sleep(100 * time.Millisecond)
		c2.End(t.Context(), "NOT_FOUND")

		c2err := srv.Start("acme.users.v1.UserService/GetUser")
		time.Sleep(100 * time.Millisecond)
		c2err.End(t.Context(), "UNAVAILABLE")

		c3 := srv.Start("/acme.users.v1.UserService/DeleteUser")
		time.Sleep(100 * time.Millisecond)
		c3.EndPanic(t.Context())
		c3.EndPanic(t.Context())

		// Malformed procedure name collapses to _OTHER.
		c4 := srv.Start("/not-a-procedure")
		time.Sleep(100 * time.Millisecond)
		c4.End(t.Context(), "")

		// Zero Call and nil *Call are no-ops.
		var zero Call
		zero.End(t.Context(), CodeOK)
		zero.EndPanic(t.Context())
		var nilCall *Call
		nilCall.End(t.Context(), CodeOK)
		nilCall.EndPanic(t.Context())

		cc := cli.Start("/acme.users.v1.UserService/GetUser")
		time.Sleep(100 * time.Millisecond)
		cc.End(t.Context(), "Unavailable")

		ccNotFound := cli.Start("/acme.users.v1.UserService/GetUser")
		time.Sleep(100 * time.Millisecond)
		ccNotFound.End(t.Context(), "NOT_FOUND")

		equalLines(t, samples(t, reg, "_count", "_sum", "active"), []string{
			`rpc_client_active_requests{peer="users"} 0`,
			`rpc_client_duration_seconds_sum{error_type="not_found",peer="users",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="not_found",rpc_system="grpc"} 0.1`,
			`rpc_client_duration_seconds_count{error_type="not_found",peer="users",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="not_found",rpc_system="grpc"} 1`,
			`rpc_client_duration_seconds_sum{error_type="unavailable",peer="users",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="unavailable",rpc_system="grpc"} 0.1`,
			`rpc_client_duration_seconds_count{error_type="unavailable",peer="users",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="unavailable",rpc_system="grpc"} 1`,
			`rpc_server_active_requests 0`,
			`rpc_server_duration_seconds_sum{error_type="",rpc_method="_OTHER",rpc_service="_OTHER",rpc_status_code="ok",rpc_system="connect_rpc"} 0.1`,
			`rpc_server_duration_seconds_count{error_type="",rpc_method="_OTHER",rpc_service="_OTHER",rpc_status_code="ok",rpc_system="connect_rpc"} 1`,
			`rpc_server_duration_seconds_sum{error_type="panic",rpc_method="DeleteUser",rpc_service="acme.users.v1.UserService",rpc_status_code="internal",rpc_system="connect_rpc"} 0.1`,
			`rpc_server_duration_seconds_count{error_type="panic",rpc_method="DeleteUser",rpc_service="acme.users.v1.UserService",rpc_status_code="internal",rpc_system="connect_rpc"} 1`,
			`rpc_server_duration_seconds_sum{error_type="",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="not_found",rpc_system="connect_rpc"} 0.1`,
			`rpc_server_duration_seconds_count{error_type="",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="not_found",rpc_system="connect_rpc"} 1`,
			`rpc_server_duration_seconds_sum{error_type="",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="ok",rpc_system="connect_rpc"} 0.1`,
			`rpc_server_duration_seconds_count{error_type="",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="ok",rpc_system="connect_rpc"} 1`,
			`rpc_server_duration_seconds_sum{error_type="unavailable",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="unavailable",rpc_system="connect_rpc"} 0.1`,
			`rpc_server_duration_seconds_count{error_type="unavailable",rpc_method="GetUser",rpc_service="acme.users.v1.UserService",rpc_status_code="unavailable",rpc_system="connect_rpc"} 1`,
		})
	})
}

func TestNormalizeCode(t *testing.T) {
	t.Parallel()
	cases := []struct {
		want   string
		inputs []string
	}{
		{CodeOK, []string{"", "ok", "OK", "Ok"}},
		{codeCanceled, []string{"canceled", "CANCELED", "Canceled", "CANCELLED", "Cancelled", "cancelled"}},
		{codeUnknown, []string{"unknown", "UNKNOWN", "Unknown"}},
		{codeInvalidArgument, []string{"invalid_argument", "INVALID_ARGUMENT", "InvalidArgument"}},
		{codeDeadlineExceeded, []string{"deadline_exceeded", "DEADLINE_EXCEEDED", "DeadlineExceeded"}},
		{codeNotFound, []string{"not_found", "NOT_FOUND", "NotFound"}},
		{codeAlreadyExists, []string{"already_exists", "ALREADY_EXISTS", "AlreadyExists"}},
		{codePermissionDenied, []string{"permission_denied", "PERMISSION_DENIED", "PermissionDenied"}},
		{codeResourceExhausted, []string{"resource_exhausted", "RESOURCE_EXHAUSTED", "ResourceExhausted"}},
		{codeFailedPrecondition, []string{"failed_precondition", "FAILED_PRECONDITION", "FailedPrecondition"}},
		{codeAborted, []string{"aborted", "ABORTED", "Aborted"}},
		{codeOutOfRange, []string{"out_of_range", "OUT_OF_RANGE", "OutOfRange"}},
		{codeUnimplemented, []string{"unimplemented", "UNIMPLEMENTED", "Unimplemented"}},
		{codeInternal, []string{"internal", "INTERNAL", "Internal"}},
		{codeUnavailable, []string{"unavailable", "UNAVAILABLE", "Unavailable"}},
		{codeDataLoss, []string{"data_loss", "DATA_LOSS", "DataLoss"}},
		{codeUnauthenticated, []string{"unauthenticated", "UNAUTHENTICATED", "Unauthenticated"}},
		{other, []string{"bogus", "Code(17)", "200"}},
	}
	for _, tc := range cases {
		for _, in := range tc.inputs {
			if got := normalizeCode(in); got != tc.want {
				t.Errorf("normalizeCode(%q) = %q, want %q", in, got, tc.want)
			}
		}
	}
}

func TestRegistration(t *testing.T) {
	reg := notch.NewRegistry()
	scope := reg.Scope().Sub("api")
	bounds := []float64{0.1, 1.0}
	srv := notch.Must(NewServer(scope, Config{
		System:           SystemGRPC,
		Buckets:          bounds,
		HistogramOptions: []notch.Option{notch.WithUnit("bytes")}, // package owns "seconds"
	}))
	bounds[0] = 999 // caller mutation must not affect registered buckets

	if srv.Scope() != scope {
		t.Error("Scope() did not return registered scope")
	}

	c := srv.Start("/pkg.Svc/Call")
	c.End(t.Context(), CodeOK)

	// Verify unit stayed "seconds" despite caller passing WithUnit("bytes").
	var units []string
	link.Collect(t.Context(), reg, &unitCollector{units: &units}, new(link.Family), new(link.Series))
	if !slices.Contains(units, "api_rpc_server_duration_seconds=seconds") {
		t.Errorf("units = %v, want api_rpc_server_duration_seconds=seconds", units)
	}

	// Idempotent re-registration with same identity succeeds.
	if _, err := NewServer(scope, Config{System: SystemGRPC, Buckets: []float64{0.1, 1.0}}); err != nil {
		t.Errorf("re-registering server: %v", err)
	}
	// Decreasing Buckets is invalid.
	if _, err := NewServer(notch.NewRegistry().Scope(), Config{Buckets: []float64{2, 1}}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("decreasing Buckets: got %v, want ErrInvalid", err)
	}
	// Nil scope is invalid.
	if _, err := NewClient(nil, Config{}); !errors.Is(err, notch.ErrInvalid) {
		t.Errorf("nil scope: got %v, want ErrInvalid", err)
	}
}

type unitCollector struct{ units *[]string }

func (u *unitCollector) Family(f *link.Family) { *u.units = append(*u.units, f.Name+"="+f.Unit) }
func (u *unitCollector) Series(*link.Series)   {}

func TestExemplars(t *testing.T) {
	type traceKey struct{}
	reg := notch.NewRegistry()
	srv := notch.Must(NewServer(reg.Scope(), Config{
		System: SystemConnect,
		Exemplars: func(ctx context.Context) notch.TraceContext {
			tc, _ := ctx.Value(traceKey{}).(notch.TraceContext)
			return tc
		},
	}))
	var tc notch.TraceContext
	tc.TraceID[0] = 0xab
	tc.SpanID[0] = 0xcd
	ctx := context.WithValue(t.Context(), traceKey{}, tc)
	call := srv.Start("/pkg.Svc/Do")
	call.End(ctx, CodeOK)

	var found []string
	link.Collect(t.Context(), reg, &exCollector{found: &found}, new(link.Family), new(link.Series))
	if len(found) != 1 || !strings.Contains(found[0], "ab/cd") {
		t.Errorf("exemplars = %v, want ab/cd", found)
	}
}

type exCollector struct{ found *[]string }

func (e *exCollector) Family(*link.Family) {}
func (e *exCollector) Series(s *link.Series) {
	for _, x := range s.Exemplars {
		*e.found = append(*e.found, fmt.Sprintf("%x/%x", x.TraceID[:1], x.SpanID[:1]))
	}
}

func TestAllocations(t *testing.T) {
	if race.Enabled {
		t.Skip("the race detector changes allocations")
	}
	reg := notch.NewRegistry()
	srv := notch.Must(NewServer(reg.Scope(), Config{
		System: SystemConnect,
	}))
	cli := notch.Must(NewClient(reg.Scope(), Config{
		System: SystemGRPC,
	}))
	ctx := t.Context()

	// Warm series.
	c := srv.Start("/acme.users.v1.UserService/GetUser")
	c.End(ctx, CodeOK)
	cc := cli.Start("/acme.users.v1.UserService/GetUser")
	cc.End(ctx, codeUnavailable)

	if n := testing.AllocsPerRun(1000, func() {
		call := srv.Start("/acme.users.v1.UserService/GetUser")
		call.End(ctx, CodeOK)
	}); n != 0 {
		t.Errorf("server Start+End: %v allocs/op, want 0", n)
	}
	if n := testing.AllocsPerRun(1000, func() {
		call := cli.Start("/acme.users.v1.UserService/GetUser")
		call.End(ctx, codeUnavailable)
	}); n != 0 {
		t.Errorf("client Start+End: %v allocs/op, want 0", n)
	}

	// EndPanic, Exemplars, and NewDiscard must also be 0 allocs/op.
	exReg := notch.NewRegistry()
	tc := notch.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}}
	exSrv := notch.Must(NewServer(exReg.Scope(), Config{
		System:    SystemConnect,
		Exemplars: func(context.Context) notch.TraceContext { return tc },
	}))
	exCall := exSrv.Start("/acme.users.v1.UserService/GetUser")
	exCall.End(ctx, CodeOK)
	exCall = exSrv.Start("/acme.users.v1.UserService/GetUser")
	exCall.EndPanic(ctx)
	if n := testing.AllocsPerRun(1000, func() {
		call := exSrv.Start("/acme.users.v1.UserService/GetUser")
		call.End(ctx, CodeOK)
	}); n != 0 {
		t.Errorf("server Start+End with Exemplars: %v allocs/op, want 0", n)
	}
	if n := testing.AllocsPerRun(1000, func() {
		call := exSrv.Start("/acme.users.v1.UserService/GetUser")
		call.EndPanic(ctx)
	}); n != 0 {
		t.Errorf("server Start+EndPanic: %v allocs/op, want 0", n)
	}
	discSrv := notch.Must(NewServer(notch.NewDiscard(), Config{System: SystemGRPC}))
	if n := testing.AllocsPerRun(1000, func() {
		call := discSrv.Start("/acme.users.v1.UserService/GetUser")
		call.End(ctx, CodeOK)
	}); n != 0 {
		t.Errorf("discard server Start+End: %v allocs/op, want 0", n)
	}
}

func TestServerOtherStatusIsServerFault(t *testing.T) {
	reg := notch.NewRegistry()
	srv := notch.Must(NewServer(reg.Scope(), Config{System: SystemConnect, Buckets: []float64{1}}))
	call := srv.Start("/pkg.Svc/Call")
	call.End(t.Context(), "custom_bogus_code")
	if got, err := notchtest.Value(reg, "rpc_server_duration_seconds_count", notch.Labels{
		"rpc_system":      SystemConnect,
		"rpc_service":     "pkg.Svc",
		"rpc_method":      "Call",
		"rpc_status_code": other,
		"error_type":      other,
	}); err != nil || got != 1 {
		t.Errorf("server _OTHER count with error_type=%q = (%v, %v), want (1, nil)", other, got, err)
	}
}
