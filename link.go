// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"time"
	"weak"

	"github.com/novabyte/notch/internal/link"
)

func init() {
	link.AddCollector = func(scope any, name string, owner any, build func(link.Registrar) (func(), error)) (func(), error) {
		s, _ := scope.(*Scope)
		if !s.valid() {
			return nil, errNilScope
		}
		return s.addCollector(name, owner, build)
	}
	link.Register = func(scope any, specs []link.Spec) ([]any, error) {
		s, _ := scope.(*Scope)
		if !s.valid() {
			return nil, errNilScope
		}
		return s.registerAll(specs)
	}
	link.RegistryOf = func(scope any) any {
		if s, _ := scope.(*Scope); s.valid() {
			return s.reg
		}
		return nil
	}
	link.SetCounter = func(c any, v uint64) {
		c.(*Counter).set(v)
	}
	link.SetFloatCounter = func(c any, v float64) {
		c.(*FloatCounter).set(v)
	}
	link.LoadHistogram = func(h any, counts []uint64, sum float64) {
		h.(*Histogram).load(counts, sum)
	}
	link.CollectUntil = func(ctx context.Context, reg any, v link.Visitor, f *link.Family, s *link.Series, stop func() bool) {
		reg.(*Registry).collect(ctx, stop, nil, v, f, s)
	}
	link.CollectNamed = func(reg any, want func(string) bool, v link.Visitor, lf *link.Family, ls *link.Series) {
		reg.(*Registry).collect(context.Background(), nil, want, v, lf, ls)
	}
	link.Clock = func(reg any) (time.Time, time.Duration) {
		r := reg.(*Registry)
		return time.Unix(0, r.startUnixNano), time.Duration(r.now())
	}
	link.Weak = func(ref any) func() any {
		w := weak.Make(ref.(*series))
		return func() any {
			if s := w.Value(); s != nil {
				return s
			}
			return nil
		}
	}
	link.ReadStats = func(reg any, st *link.Stats) {
		reg.(*Registry).readStats(st)
	}
}

var errNilScope = fmt.Errorf("%w: nil or zero scope", ErrInvalid)
