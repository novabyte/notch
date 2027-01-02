// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"time"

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
	link.ExtendCollector = func(scope any, name string, build func(any, link.Registrar) (any, func(), error)) error {
		s, _ := scope.(*Scope)
		if !s.valid() {
			return errNilScope
		}
		return s.extendCollector(name, build)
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
	link.ScopeMeta = func(scope any) (string, []string, []string) {
		if s, _ := scope.(*Scope); s.valid() {
			return s.prefix, s.names, s.values
		}
		return "", nil, nil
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
	link.CollectNamed = func(ctx context.Context, reg any, want func(string) bool, v link.Visitor, lf *link.Family, ls *link.Series) {
		reg.(*Registry).collect(ctx, nil, want, v, lf, ls)
	}
	link.Clock = func(reg any) (time.Time, time.Duration) {
		r := reg.(*Registry)
		r.resyncWall()
		return time.Unix(0, r.wallBase()), time.Duration(r.now())
	}
	link.ReadStats = func(reg any, st *link.Stats) {
		reg.(*Registry).readStats(st)
	}
	link.AppendTextFamilies = func(reg any, dst []byte, found map[string]bool) []byte {
		return reg.(*Registry).appendTextFamilies(dst, found)
	}
}

var errNilScope = fmt.Errorf("%w: nil or zero scope", ErrInvalid)
