// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/novabyte/notch/internal/link"
)

func TestUnitValidation(t *testing.T) {
	fn := func(context.Context) float64 { return 1 }
	for _, tc := range []struct {
		name string
		reg  func(r *Registry, unit string) error
		unit string
		ok   bool
	}{
		{"memory_bytes", gaugeOf("memory_bytes"), "bytes", true},
		{"memory_bytes", gaugeOf("memory_bytes"), "", true},
		{"memory", gaugeOf("memory"), "", true},
		{"memory", gaugeOf("memory"), "bytes", false},
		{"bytes", gaugeOf("bytes"), "bytes", false},
		{"membytes", gaugeOf("membytes"), "bytes", false},
		{"memory_bytes", gaugeOf("memory_bytes"), "Bytes", false},
		{"memory_bytes", gaugeOf("memory_bytes"), "ytes", false},
		{"queue_wait_cpu_seconds", gaugeOf("queue_wait_cpu_seconds"), "cpu_seconds", true},
		{"temperature_kelvin:avg", gaugeOf("temperature_kelvin:avg"), "kelvin:avg", true},
		{"rate_1", gaugeOf("rate_1"), "1", true},
		{"x_seconds_total gauge", gaugeOf("x_seconds_total"), "seconds", false},
		{"cpu_seconds", func(r *Registry, u string) error {
			return errOf(r.Scope().Counter("cpu_seconds_total", "", WithUnit(u)))
		}, "seconds", true},
		{"cpu_seconds_total unit total", func(r *Registry, u string) error {
			return errOf(r.Scope().Counter("cpu_seconds_total", "", WithUnit(u)))
		}, "total", false},
		{"cpu_total", func(r *Registry, u string) error {
			return errOf(r.Scope().CounterVec("cpu_total", "", []string{"mode"}, WithUnit(u)))
		}, "seconds", false},
		{"seconds_total", func(r *Registry, u string) error {
			return errOf(r.Scope().FloatCounter("seconds_total", "", WithUnit(u)))
		}, "seconds", false},
		{"busy_seconds_total", func(r *Registry, u string) error {
			return errOf(r.Scope().FloatCounterVec("busy_seconds_total", "", []string{"k"}, WithUnit(u)))
		}, "seconds", true},
		{"latency_seconds", func(r *Registry, u string) error {
			return errOf(r.Scope().HistogramVec("latency_seconds", "", []string{"k"}, []float64{}, WithUnit(u)))
		}, "seconds", true},
		{"latency", func(r *Registry, u string) error {
			return errOf(r.Scope().Histogram("latency", "", []float64{}, WithUnit(u)))
		}, "seconds", false},
		{"queue_items", func(r *Registry, u string) error {
			return errOf(r.Scope().IntGaugeVec("queue_items", "", []string{"q"}, WithUnit(u)))
		}, "items", true},
		{"uptime_seconds_total", func(r *Registry, u string) error {
			return errOf(r.Scope().CounterFunc("uptime_seconds_total", "", fn, WithUnit(u)))
		}, "seconds", true},
		{"uptime_total", func(r *Registry, u string) error {
			return errOf(r.Scope().CounterFunc("uptime_total", "", fn, WithUnit(u)))
		}, "seconds", false},
		{"bytes_read_total vec func", func(r *Registry, u string) error {
			return errOf(r.Scope().CounterVecFunc("bytes_read_total", "", []string{"disk"}, func(context.Context, *Values) {}, WithUnit(u)))
		}, "bytes", false},
		{"start_time_seconds", func(r *Registry, u string) error {
			return errOf(r.Scope().GaugeFunc("start_time_seconds", "", fn, WithUnit(u)))
		}, "seconds", true},
		{"up", func(r *Registry, u string) error {
			return errOf(r.Scope().GaugeFunc("up", "", fn, WithUnit(u)))
		}, "seconds", false},
		// The name checked is the full one, with the scope's prefix.
		{"disk_ + bytes", func(r *Registry, u string) error {
			return errOf(r.Scope().Sub("disk").Gauge("bytes", "", WithUnit(u)))
		}, "bytes", true},
		{"seconds_ + x", func(r *Registry, u string) error {
			return errOf(r.Scope().Sub("seconds").Gauge("x", "", WithUnit(u)))
		}, "seconds", false},
	} {
		t.Run(tc.name+" with "+strconv.Quote(tc.unit), func(t *testing.T) {
			err := tc.reg(NewRegistry(), tc.unit)
			switch {
			case tc.ok && err != nil:
				t.Errorf("got %v, want no error", err)
			case !tc.ok && !errors.Is(err, ErrInvalid):
				t.Errorf("got %v, want ErrInvalid", err)
			}
		})
	}

	_, err := NewRegistry().Scope().Counter("cpu_total", "", WithUnit("seconds"))
	if want := `notch: invalid: metric name "cpu_total" must end in _seconds_total for the unit "seconds"`; err == nil || err.Error() != want {
		t.Errorf("got error %v, want %s", err, want)
	}

	// A unit with a character other than a letter, a digit, '_' or ':' is
	// invalid even when the name ends with it.
	for _, tc := range []struct{ name, unit string }{
		{"x_s/", "s/"}, {"x_µs", "µs"}, {"x_ s", " s"}, {"x_s.x", "s.x"},
	} {
		err := checkUnit(tc.name, tc.unit, kindGauge)
		if want := fmt.Sprintf("notch: invalid: unit %q (%q)", tc.unit, tc.name); err == nil || err.Error() != want {
			t.Errorf("checkUnit(%q, %q) = %v, want %s", tc.name, tc.unit, err, want)
		}
	}
}

func gaugeOf(name string) func(r *Registry, unit string) error {
	return func(r *Registry, unit string) error {
		return errOf(r.Scope().Gauge(name, "", WithUnit(unit)))
	}
}

// TestUnitCollect checks that link.Collect reads the unit of each family,
// including the ones collectors register.
func TestUnitCollect(t *testing.T) {
	r := NewRegistry()
	Must(r.Scope().Histogram("latency_seconds", "", []float64{}, WithUnit("seconds"))).Observe(1)
	Must(r.Scope().Gauge("temperature", "")).Set(1)
	Must(r.Scope().IntGaugeVec("queue_items", "", []string{"q"}, WithUnit("items"))).With("a").Set(1)
	_, err := link.AddCollector(r.Scope(), "units", nil, func(register link.Registrar) (func(), error) {
		hs, err := register([]link.Metric{
			{Kind: link.FloatCounter, Name: "busy_seconds_total", Unit: "seconds"},
			{Kind: link.Gauge, Name: "heap_bytes", Unit: "bytes"},
		})
		if err != nil {
			return nil, err
		}
		return func() { hs[1].(*Gauge).Set(1) }, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = link.AddCollector(r.Scope(), "bad", nil, func(register link.Registrar) (func(), error) {
		_, regErr := register([]link.Metric{{Kind: link.Gauge, Name: "heap", Unit: "bytes"}})
		return func() {}, regErr
	})
	if !errors.Is(err, ErrInvalid) {
		t.Errorf("a collector's metric without its unit in the name: got %v", err)
	}

	var v unitVisitor
	link.Collect(context.Background(), r, &v, new(link.Family), new(link.Series))
	want := "busy_seconds_total=seconds heap_bytes=bytes latency_seconds=seconds queue_items=items temperature="
	if got := strings.Join(v.units, " "); got != want {
		t.Errorf("got units %s, want %s", got, want)
	}
}

type unitVisitor struct{ units []string }

func (v *unitVisitor) Family(f *link.Family) { v.units = append(v.units, f.Name+"="+f.Unit) }
func (v *unitVisitor) Series(*link.Series)   {}
