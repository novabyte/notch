// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/novabyte/notch"
)

// FuzzObserve checks that the observer reads what textObserver reads from
// AppendText, in the registries, signals and updates the input picks (see
// checkObserve and newWorld for how it's decoded).
func FuzzObserve(f *testing.F) {
	for _, seed := range [][]byte{
		// A tagged GaugeVec with quotes, backslashes and newlines in its
		// label values, read with Where on them.
		{
			0, 0, 2, 2, 1, 4, 2, // registry, family
			0, 1, 0, 0, 3, 1, 1, 1, 1, 1, 0, 1, 4, // Gauge with Where
			2,                                                    // steps
			2, 0, 0, 1, 1, 1, 2, 1, 7, 0, 0, 1, 3, 1, 4, 1, 8, 0, // step 1
			1, 0, 0, 1, 1, 1, 2, 1, 9, 0, // step 2
			0, 0, // step 3
		},
		// No families.
		{14, 0, 1, 0, 2, 1, 0, 0, 0, 0},
		// A HistogramVec with one bound, so two buckets, whose only series
		// is deleted, leaving the family empty, then created again.
		{
			0, 0, 4, 0, 1, 0, 4, // registry, family
			1, 1, 0, 0, 3, 2, 0, 0, 1, 0, 5, 1, 0, 0, 0, // Quantile, Rate of _bucket
			3,                                   // steps
			1, 0, 0, 1, 0, 1, 3, 4, 5, 7, 14, 0, // step 1
			1, 0, 0, 1, 0, 0, 0, // step 2: delete
			1, 0, 0, 1, 5, 1, 1, 2, 16, 0, // step 3
			0, 0, // step 4
		},
		// A histogram with native buckets only and a cap of 2 buckets,
		// which halves its resolution.
		{
			0, 0, 6, 0, 0, 0, 1, 1, // registry, family
			2, 1, 0, 0, 3, 0, 0, 1, 0, 3, 1, 0, 1, 0, 5, 0, 0, 0, 0, // Mean, Rate of _count, Gauge of _bucket
			2,                                               // steps
			2, 0, 0, 3, 2, 6, 9, 11, 0, 0, 2, 12, 13, 15, 0, // step 1
			1, 0, 0, 3, 3, 4, 10, 16, 0, // step 2
			0, 0, // step 3
		},
		// UTF-8 names: a CounterVec in two tagged scopes and a CounterFunc
		// whose constant label isn't valid UTF-8.
		{
			1, 1, 0, 3, 1, 2, 1, 7, 2, 0, 2, 0xff, 'x', // registry, families
			3, 1, 0, 1, 2, 1, 0, 1, 1, 1, 1, 0, 3, 1, 0, 0, 2, 0xff, 'x', 1, 0, 1, 0, 1, 0, 6, 1, 0, 7, 1, // signals
			1,                                                    // steps
			3, 0, 0, 1, 1, 1, 2, 1, 0, 1, 5, 0, 1, 1, 3, 1, 1, 0, // step 1
			2, 0, 0, 1, 1, 1, 0, 1, 0, 2, 3, 2, // step 2
		},
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		checkObserve(t, data)
	})
}

// TestObserveConsistency runs checkObserve on 50 random inputs, a smoke test
// of what FuzzObserve explores.
func TestObserveConsistency(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 50 {
		data := make([]byte, 100+r.IntN(1000))
		for j := range data {
			data[j] = byte(r.Uint32())
		}
		checkObserve(t, data)
	}
}

// checkObserve builds a world from data and checks that the readings of an
// observer and of a textObserver of the signals it picks agree at each of
// the steps it picks.
func checkObserve(t *testing.T, data []byte) {
	t.Helper()
	in := &fuzzInput{data}
	w := newWorld(t, in)
	var hs []Heuristic
	for i := range 1 + in.intn(8) {
		hs = append(hs, Heuristic{Name: fmt.Sprintf("h%d", i), Signal: w.signal(in), Threshold: 0.5})
	}
	o, err := newObserver(w.reg, hs...)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := newTextObserver(w.reg, hs...)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	prevDT := time.Second
	for step := range 1 + in.intn(8) {
		if prevDT > 0 {
			clear(w.deletedThisStep)
		}
		for range in.intn(32) {
			w.update(in)
		}
		dt := []time.Duration{time.Second, 0, 250 * time.Millisecond}[in.intn(3)]
		now = now.Add(dt)
		prevDT = dt
		got := o.Observe(now)
		want := ref.Observe(now)
		for i := range want {
			g, r := got[i], want[i]
			if g.Valid && r.Valid && math.Abs(g.Value-r.Value) <= 1e-12*max(1, math.Abs(r.Value)) {
				continue
			}
			same := g.Value == r.Value || math.IsNaN(g.Value) && math.IsNaN(r.Value)
			if g.Valid != r.Valid || g.Valid && (!same || g.Hot != r.Hot) {
				text := w.reg.AppendText(nil)
				t.Fatalf("input %q, step %d: %s = %+v, want %+v from\n%s", data, step, hs[i].Signal, g, r, text)
			}
		}
	}
}

// fuzzInput decodes the choices of a test from bytes, 0 once they run out.
type fuzzInput struct{ b []byte }

func (in *fuzzInput) next() byte {
	if len(in.b) == 0 {
		return 0
	}
	c := in.b[0]
	in.b = in.b[1:]
	return c
}

func (in *fuzzInput) intn(n int) int {
	return int(in.next()) % n
}

var labelPool = []string{"", `"`, `\`, "\n", "a\"b\\c\n}", "é"}

// labelValue returns a value of labelPool or, once in 8, one of up to 3
// bytes of the input, which may not be valid UTF-8.
func (in *fuzzInput) labelValue() string {
	if in.intn(8) != 0 {
		return labelPool[in.intn(len(labelPool))]
	}
	b := make([]byte, in.intn(4))
	for i := range b {
		b[i] = in.next()
	}
	return string(b)
}

var valuePool = []float64{0, 1e-300, 0.001, 0.01, 0.1, 0.25, 0.3, 1, 2.5, 7, 100, 1e6, -0.5, -3, math.Inf(1), math.Inf(-1), math.NaN()}

var boundPool = []float64{-1, 0, 0.005, 0.1, 0.25, 1, 2.5, 10}

const (
	kindCounter = iota
	kindFloatCounter
	kindGauge
	kindIntGauge
	kindHistogram
	kindNative      // native and classic buckets
	kindNativeOnly  // native buckets only
	kindCounterFunc // one func per scope
	kindGaugeFunc
	numKinds
)

// A testFamily is a family of a world. text and labels are its name and
// label names as AppendText writes them, constant label first if tagged.
type testFamily struct {
	kind   int
	text   string
	labels []string
	vars   int // variable labels
	bounds []float64
	scopes int
	// series returns the series of the scope i with the variable label
	// values, del deletes it (nil for families without variable labels),
	// and funcs holds the values of the funcs.
	series func(i int, values []string) any
	del    func(i int, values []string)
	funcs  []float64
}

func (f *testFamily) hist() bool {
	return f.kind == kindHistogram || f.kind == kindNative || f.kind == kindNativeOnly
}

func (f *testFamily) native() bool {
	return f.kind == kindNative || f.kind == kindNativeOnly
}

// A world is a registry the input builds, with its families.
type world struct {
	reg             *notch.Registry
	fams            []*testFamily
	deletedThisStep map[string]bool
}

func newWorld(t testing.TB, in *fuzzInput) *world {
	flags := in.next()
	utf8 := flags&1 != 0
	var opts []notch.RegistryOption
	if utf8 {
		opts = append(opts, notch.WithUTF8Names())
	}
	w := &world{reg: notch.NewRegistry(opts...), deletedThisStep: map[string]bool{}}
	n := 1 + in.intn(4)
	if flags&2 != 0 && flags&4 != 0 && flags&8 != 0 {
		n = 0
	}
	for i := range n {
		w.fams = append(w.fams, w.family(t, in, i, utf8))
	}
	return w
}

func (w *world) family(t testing.TB, in *fuzzInput, i int, utf8 bool) *testFamily {
	// Classic histograms, whose quantiles the text format has, twice as
	// often as each other kind.
	f := &testFamily{kind: in.intn(numKinds + 1)}
	if f.kind == numKinds {
		f.kind = kindHistogram
	}
	name, text := fmt.Sprintf("m%d", i), fmt.Sprintf("m%d", i)
	label, constant := "a.1", "c.d"
	if !utf8 {
		label, constant = "a_1", "c_d"
	}
	if utf8 {
		name = fmt.Sprintf("m.%d", i)
		text = fmt.Sprintf("m_%d", i)
	}
	if f.kind == kindCounter || f.kind == kindFloatCounter || f.kind == kindCounterFunc {
		name += "_total"
		text += "_total"
	}
	f.text = text
	tags := []string{}
	switch in.intn(4) {
	case 2:
		tags = []string{in.labelValue()}
	case 3:
		a, b := in.intn(len(labelPool)), in.intn(len(labelPool)-1)
		if b >= a {
			b++
		}
		tags = []string{labelPool[a], labelPool[b]}
	}
	scopes := []*notch.Scope{w.reg.Scope()}
	if len(tags) > 0 {
		scopes = scopes[:0]
		f.labels = append(f.labels, "c_d")
		for _, v := range tags {
			scopes = append(scopes, w.reg.Scope().Tagged(notch.Labels{constant: v}))
		}
	}
	f.scopes = len(scopes)
	var vars []string
	if f.kind != kindCounterFunc && f.kind != kindGaugeFunc {
		vars = []string{label, "b"}[:in.intn(3)]
	}
	f.vars = len(vars)
	for _, v := range vars {
		f.labels = append(f.labels, strings.ReplaceAll(v, ".", "_"))
	}
	var hopts []notch.Option
	switch f.kind {
	case kindHistogram, kindNative:
		mask := in.next()
		for j, b := range boundPool {
			if mask&(1<<j) != 0 {
				f.bounds = append(f.bounds, b)
			}
		}
		if len(f.bounds) == 0 {
			f.bounds = []float64{boundPool[in.intn(len(boundPool))]}
		}
	}
	if f.native() {
		hopts = append(hopts, notch.WithNativeBuckets())
		if factor := []float64{0, 2, 1.5, 65536}[in.intn(4)]; factor > 0 {
			hopts = append(hopts, notch.WithNativeBucketFactor(factor))
		}
		if maxB := []int{0, 2, 3, 8}[in.intn(4)]; maxB > 0 {
			hopts = append(hopts, notch.WithNativeMaxBuckets(maxB))
		}
	}
	vecs := make([]any, len(scopes))
	for j, s := range scopes {
		var err error
		switch {
		case f.kind == kindCounterFunc || f.kind == kindGaugeFunc:
			f.funcs = append(f.funcs, 0)
			fn := func(context.Context) float64 { return f.funcs[j] }
			if f.kind == kindCounterFunc {
				_, err = s.CounterFunc(name, "", fn)
			} else {
				_, err = s.GaugeFunc(name, "", fn)
			}
		case len(vars) == 0:
			switch f.kind {
			case kindCounter:
				vecs[j], err = s.Counter(name, "")
			case kindFloatCounter:
				vecs[j], err = s.FloatCounter(name, "")
			case kindGauge:
				vecs[j], err = s.Gauge(name, "")
			case kindIntGauge:
				vecs[j], err = s.IntGauge(name, "")
			default:
				vecs[j], err = s.Histogram(name, "", f.bounds, hopts...)
			}
		default:
			switch f.kind {
			case kindCounter:
				vecs[j], err = s.CounterVec(name, "", vars)
			case kindFloatCounter:
				vecs[j], err = s.FloatCounterVec(name, "", vars)
			case kindGauge:
				vecs[j], err = s.GaugeVec(name, "", vars)
			case kindIntGauge:
				vecs[j], err = s.IntGaugeVec(name, "", vars)
			default:
				vecs[j], err = s.HistogramVec(name, "", vars, f.bounds, hopts...)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	f.series = func(i int, values []string) any {
		switch v := vecs[i].(type) {
		case *notch.CounterVec:
			return v.With(values...)
		case *notch.FloatCounterVec:
			return v.With(values...)
		case *notch.GaugeVec:
			return v.With(values...)
		case *notch.IntGaugeVec:
			return v.With(values...)
		case *notch.HistogramVec:
			return v.With(values...)
		}
		return vecs[i]
	}
	if len(vars) > 0 {
		f.del = func(i int, values []string) {
			switch v := vecs[i].(type) {
			case *notch.CounterVec:
				v.Delete(values...)
			case *notch.FloatCounterVec:
				v.Delete(values...)
			case *notch.GaugeVec:
				v.Delete(values...)
			case *notch.IntGaugeVec:
				v.Delete(values...)
			case *notch.HistogramVec:
				v.Delete(values...)
			}
		}
	}
	return f
}

// update makes a change to the registry.
func (w *world) update(in *fuzzInput) {
	if len(w.fams) == 0 {
		return
	}
	f := w.fams[in.intn(len(w.fams))]
	i := in.intn(f.scopes)
	if f.funcs != nil {
		switch in.intn(3) {
		case 0:
			f.funcs[i] = valuePool[in.intn(len(valuePool))]
		default:
			f.funcs[i] += float64(in.intn(10))
		}
		return
	}
	values := make([]string, f.vars)
	for j := range values {
		values[j] = in.labelValue()
	}
	delKey := fmt.Sprintf("%s\x00%d\x00%q", f.text, i, values)
	if f.del != nil && in.intn(8) == 0 {
		f.del(i, values)
		w.deletedThisStep[delKey] = true
		return
	}
	// Avoid same-step delete+recreate of the same series, where observer
	// detects the Created reset via link.Series.Created while textObserver
	// cannot observe _created in AppendText.
	if w.deletedThisStep[delKey] {
		return
	}
	op := in.next()
	switch s := f.series(i, values).(type) {
	case *notch.Counter:
		s.Add([]uint64{1, 5, 1 << 60, 0}[op%4])
	case *notch.FloatCounter:
		s.Add([]float64{0.5, 1e-3, 3, 1e300}[op%4])
	case *notch.Gauge:
		if op%4 == 0 {
			s.Add(1)
		} else {
			s.Set(valuePool[int(op)%len(valuePool)])
		}
	case *notch.IntGauge:
		if op%4 == 0 {
			s.Add(1)
		} else {
			s.Set([]int64{-5, 0, 3, 1 << 62}[op%4])
		}
	case *notch.Histogram:
		for range 1 + op%4 {
			s.Observe(valuePool[in.intn(len(valuePool))])
		}
	}
}

// signal returns a signal of the world's families, as the input picks.
func (w *world) signal(in *fuzzInput) Signal {
	if len(w.fams) == 0 || in.intn(10) == 0 {
		return []Signal{Gauge("missing"), Rate("m0"), Quantile("m1_count", 0.5)}[in.intn(3)]
	}
	f := w.fams[in.intn(len(w.fams))]
	name := f.text
	if f.hist() {
		name += []string{"", "", "", "_count", "_sum", "_bucket"}[in.intn(6)]
	}
	var s Signal
	switch in.intn(8) {
	case 0:
		s = Gauge(name)
	case 1, 2:
		s = Rate(name)
	case 3, 4, 5:
		if name == f.text && f.hist() && !f.native() {
			s = Quantile(name, []float64{0, 0.25, 0.5, 0.9, 0.99, 1}[in.intn(6)])
		} else {
			s = Mean(name)
		}
	case 6:
		return Ratio(Rate(name), Gauge(name))
	case 7:
		return InFlight(name, name, in.intn(3))
	}
	if s.op == opMean || s.op == opQuantile {
		s = s.MinSamples([]int{0, 1, 3}[in.intn(3)])
	}
	where := notch.Labels{}
	for range []int{0, 0, 1, 2}[in.intn(4)] {
		label := "zz"
		if len(f.labels) > 0 && in.intn(8) != 0 {
			label = f.labels[in.intn(len(f.labels))]
		}
		where[label] = in.labelValue()
	}
	if len(where) > 0 {
		s = s.Where(where)
	}
	if len(f.labels) > 0 && in.intn(4) == 0 {
		s = s.WhereNot(notch.Labels{f.labels[in.intn(len(f.labels))]: in.labelValue()})
	}
	if strings.HasSuffix(name, "_bucket") && in.intn(2) == 0 {
		le := "+Inf"
		if i := in.intn(len(f.bounds) + 2); i < len(f.bounds) {
			le = strconv.FormatFloat(f.bounds[i], 'g', -1, 64)
		} else if i == len(f.bounds)+1 {
			le = "9"
		}
		s = s.Where(notch.Labels{"le": le})
	}
	return s
}

// FuzzStep exercises Throttle.Step invariants across random sequences of
// graded/binary readings, stalls, throughput changes, fuse melts/heals,
// mode toggles, and admissions.
func FuzzStep(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
	f.Add([]byte{0xff, 0x00, 0x80, 0x7f, 0x01, 0xfe, 0x02, 0xfd})
	f.Fuzz(func(t *testing.T, data []byte) {
		in := &fuzzInput{data}
		c := newClock()
		var waitVal, poolVal, schedVal, tputVal float64
		var waitOK, poolOK, schedOK, tputOK bool
		melts := 1 + in.intn(5)
		window := melts + in.intn(5)
		cfg := ThrottleConfig{
			Heuristics: []Heuristic{
				{Name: "wait", Signal: Func(func() (float64, bool) { return waitVal, waitOK }), Threshold: 0.05, Binary: true, Group: "pool"},
				{Name: "pool", Signal: Func(func() (float64, bool) { return poolVal, poolOK }), Threshold: 0.05, Group: "pool"},
				{Name: "sched", Signal: Func(func() (float64, bool) { return schedVal, schedOK }), Threshold: 0.1, Binary: true, Group: "cpu"},
			},
			Throughput: Func(func() (float64, bool) { return tputVal, tputOK }),
			MinLimit:   1,
			MaxLimit:   10000,
			Fuse:       FusePolicy{Melts: melts, Window: window, Reset: time.Second},
			Now:        c.Now,
		}
		th, err := NewThrottle(nil, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer th.Close()
		vals := []float64{0, 0.01, 0.04, 0.06, 0.2, 1.0, math.NaN(), math.Inf(1)}
		tputs := []float64{0, 1, 10, 100, 1000, math.NaN()}
		for range 1 + in.intn(40) {
			waitVal, waitOK = vals[in.intn(len(vals))], in.intn(4) != 0
			poolVal, poolOK = vals[in.intn(len(vals))], in.intn(4) != 0
			schedVal, schedOK = vals[in.intn(len(vals))], in.intn(4) != 0
			tputVal, tputOK = tputs[in.intn(len(tputs))], in.intn(4) != 0
			if in.intn(16) == 0 {
				th.SetMode(Mode(in.intn(3)))
			}
			for range in.intn(20) {
				req := Request{Key: []string{"", "a", "b"}[in.intn(3)], Priority: Priority(in.intn(3) - 1)}
				lease, dec := th.Acquire(req)
				if dec.Admitted {
					if in.intn(4) == 0 {
						lease.DoneError()
					} else {
						lease.Done()
					}
				}
			}
			c.Add(time.Duration(50+in.intn(500)) * time.Millisecond)
			rep := th.Step()
			if math.IsNaN(rep.Limit) || rep.Limit < cfg.MinLimit || rep.Limit > cfg.MaxLimit {
				t.Fatalf("invalid Limit %v (want [%v, %v])", rep.Limit, cfg.MinLimit, cfg.MaxLimit)
			}
			if th.InFlight() != 0 {
				t.Fatalf("InFlight leaked: %d", th.InFlight())
			}
		}
	})
}

type fuzzPanicHandler struct {
	slog.Handler
	shouldPanic *atomic.Bool
}

func (h fuzzPanicHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.shouldPanic.Load() {
		panic("injected logger panic")
	}
	return h.Handler.Handle(ctx, r)
}

// FuzzThrottleLiveness drives Throttle through arbitrary combinations of
// callback panics (Func, OnStep, Now, Logger), canceled steps and stale
// policies, fair-share/priority/MaxInFlight/SetMode churn, and clock/NaN/Inf
// anomalies, then asserts strict monotonic recovery back to full admission.
func FuzzThrottleLiveness(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add([]byte{0xff, 0x00, 0x80, 0x7f, 0x01, 0xfe, 0x02, 0xfd, 0x55, 0xaa})
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		checkThrottleLiveness(t, data)
	})
}

// TestThrottleLiveness runs checkThrottleLiveness on 100 deterministic random
// chaos scripts under normal go test (including -race).
func TestThrottleLiveness(t *testing.T) {
	r := rand.New(rand.NewPCG(42, 99))
	for range 100 {
		data := make([]byte, 64+r.IntN(256))
		for j := range data {
			data[j] = byte(r.Uint32())
		}
		checkThrottleLiveness(t, data)
	}
}

func checkThrottleLiveness(t *testing.T, data []byte) {
	t.Helper()
	in := &fuzzInput{data}
	c := newClock()

	var waitVal, poolVal, schedVal, tputVal float64
	var waitOK, poolOK, schedOK, tputOK bool
	var panicFunc, panicOnStep, panicNow, panicLogger atomic.Bool

	melts := 1 + in.intn(5)
	window := melts + in.intn(5)
	resetDur := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}[in.intn(3)]
	minLimit := []float64{0.5, 1, 5, 20}[in.intn(4)]
	maxLimit := math.Inf(1)
	if in.intn(2) == 0 {
		maxLimit = []float64{100, 500, 5000}[in.intn(3)]
	}
	stalePolicy := []StalePolicy{StaleFailOpen, StaleFallbackLimit, StaleHoldLast}[in.intn(3)]
	fallbackLimit := 0.0
	if stalePolicy == StaleFallbackLimit {
		fallbackLimit = 50
	}
	maxInFlight := []int{0, 4, 16}[in.intn(3)]

	discard := slog.NewTextHandler(io.Discard, nil)
	cfg := ThrottleConfig{
		Heuristics: []Heuristic{
			{
				Name: "wait",
				Signal: Func(func() (float64, bool) {
					if panicFunc.Load() {
						panic("injected signal panic")
					}
					return waitVal, waitOK
				}),
				Threshold: 0.05,
				Binary:    true,
				Group:     "pool",
			},
			{Name: "pool", Signal: Func(func() (float64, bool) { return poolVal, poolOK }), Threshold: 0.05, Group: "pool"},
			{Name: "sched", Signal: Func(func() (float64, bool) { return schedVal, schedOK }), Threshold: 0.1, Binary: true, Group: "cpu"},
		},
		Throughput:    Func(func() (float64, bool) { return tputVal, tputOK }),
		Interval:      250 * time.Millisecond,
		MinLimit:      minLimit,
		MaxLimit:      maxLimit,
		MaxInFlight:   maxInFlight,
		StalePolicy:   stalePolicy,
		FallbackLimit: fallbackLimit,
		Fuse:          FusePolicy{Melts: melts, Window: window, Reset: resetDur},
		Logger:        slog.New(fuzzPanicHandler{Handler: discard, shouldPanic: &panicLogger}),
		Now: func() time.Time {
			if panicNow.Load() {
				panic("injected clock panic")
			}
			return c.Now()
		},
		OnStep: func(Report) {
			if panicOnStep.Load() {
				panic("injected OnStep panic")
			}
		},
	}

	th, err := NewThrottle(nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer th.Close()

	vals := []float64{0, 0.01, 0.04, 0.06, 0.2, 1.0, -1.0, math.NaN(), math.Inf(1), math.Inf(-1)}
	tputs := []float64{0, 1, 10, 100, 1000, -5, math.NaN(), math.Inf(1)}
	keys := []string{"", "hot", "quiet", "k0", "k1", "k2", "k3"}
	dts := []time.Duration{
		0,
		50 * time.Millisecond,
		250 * time.Millisecond,
		500 * time.Millisecond,
		-time.Second,
		-10 * time.Second,
		2 * time.Hour,
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	var held []Lease
	releaseHeld := func() {
		for _, l := range held {
			l.Done()
		}
		held = held[:0]
	}

	// Phase 1: Fuzzer-driven chaos across all fault classes.
	for range 1 + in.intn(32) {
		waitVal, waitOK = vals[in.intn(len(vals))], in.intn(4) != 0
		poolVal, poolOK = vals[in.intn(len(vals))], in.intn(4) != 0
		schedVal, schedOK = vals[in.intn(len(vals))], in.intn(4) != 0
		tputVal, tputOK = tputs[in.intn(len(tputs))], in.intn(4) != 0

		if in.intn(10) == 0 {
			th.SetMode(Mode(in.intn(3)))
		}
		if in.intn(8) == 0 {
			releaseHeld()
		}

		for range in.intn(24) {
			req := Request{
				Key:      keys[in.intn(len(keys))],
				Priority: Priority(in.intn(3) - 1),
			}
			lease, dec := th.Acquire(req)
			if dec.Admitted {
				switch in.intn(5) {
				case 0:
					held = append(held, lease)
				case 1:
					lease.DoneError()
				default:
					lease.Done()
				}
			}
		}

		c.Add(dts[in.intn(len(dts))])

		action := in.intn(12)
		switch action {
		case 0:
			// Canceled context step must not wedge or advance stepped.
			th.stepContext(canceledCtx)
		case 1:
			// Signal panic (optionally combined with panicking logger).
			// Advance by Interval so stepLocked actually evaluates signals.
			c.Add(cfg.Interval)
			panicFunc.Store(true)
			panicLogger.Store(in.intn(2) == 0)
			func() {
				defer func() { _ = recover() }()
				th.Step()
			}()
			panicFunc.Store(false)
			panicLogger.Store(false)
			if th.Mode() != ModeOff {
				if th.Blown() {
					t.Fatalf("fuse remained blown after signal panic")
				}
				if !math.IsInf(th.Limit(), 1) {
					t.Fatalf("limit = %v after signal panic, want +Inf fail-open", th.Limit())
				}
				if !th.Allow() {
					t.Fatalf("Allow() = false immediately after signal panic")
				}
			}
		case 2:
			// OnStep panic must fail open without deadlocking stepMu.
			panicOnStep.Store(true)
			th.Step()
			panicOnStep.Store(false)
			if th.Mode() != ModeOff {
				if th.Blown() || !math.IsInf(th.Limit(), 1) || !th.Allow() {
					t.Fatalf("did not fail open after OnStep panic: limit=%v blown=%v", th.Limit(), th.Blown())
				}
			}
		case 3:
			// Clock panic must fail open cleanly.
			panicNow.Store(true)
			th.Step()
			panicNow.Store(false)
			if th.Mode() != ModeOff {
				if th.Blown() || !math.IsInf(th.Limit(), 1) || !th.Allow() {
					t.Fatalf("did not fail open after Now panic: limit=%v blown=%v", th.Limit(), th.Blown())
				}
			}
		case 4:
			// Advance past openAfter beyond the last completed step and verify
			// StalePolicy.
			steppedAt := th.lim.base.Add(time.Duration(th.lim.stepped.Load()))
			target := steppedAt.Add(time.Duration(openIntervals+2) * cfg.Interval)
			if d := target.Sub(c.Now()); d > 0 {
				c.Add(d)
			}
			if th.Mode() != ModeOff {
				if got := th.stateName(); got != "stale" {
					t.Fatalf("stateName = %q past openAfter, want stale", got)
				}
				if stalePolicy == StaleFailOpen {
					if !th.Admit(Request{Key: "quiet", Priority: Normal}).Admitted {
						t.Fatalf("StaleFailOpen rejected Normal request while stale")
					}
					if !th.Admit(Request{Key: "quiet", Priority: Low}).Admitted {
						t.Fatalf("StaleFailOpen rejected Low request while stale")
					}
				}
			}
		default:
			rep := th.Step()
			if math.IsNaN(rep.Limit) || rep.Limit < cfg.MinLimit || (!math.IsInf(rep.Limit, 1) && rep.Limit > cfg.MaxLimit) {
				t.Fatalf("invalid Limit %v (want [%v, %v] or +Inf)", rep.Limit, cfg.MinLimit, cfg.MaxLimit)
			}
		}
	}

	// Phase 2: Release in-flight leases, disarm faults, switch to ModeEnforce,
	// cool all signals, and assert strict monotonic recovery within a bounded
	// number of steps.
	releaseHeld()
	if got := th.InFlight(); got != 0 {
		t.Fatalf("InFlight leaked after releasing all leases: %d", got)
	}
	th.SetMode(ModeEnforce)
	waitVal, waitOK = 0.001, true
	poolVal, poolOK = 0.001, true
	schedVal, schedOK = 0.001, true
	tputVal, tputOK = 50, true

	maxSteps := int(resetDur/cfg.Interval) + 150
	recovered := false
	prevLimit := 0.0
	haveCoolUnblown := false

	for step := range maxSteps {
		c.Add(cfg.Interval)
		rep := th.Step()
		if rep.Skipped {
			t.Fatalf("cool recovery step %d unexpectedly skipped (limit=%v)", step, rep.Limit)
		}
		if math.IsNaN(rep.Limit) || rep.Limit < cfg.MinLimit {
			t.Fatalf("cool recovery step %d produced invalid limit %v", step, rep.Limit)
		}
		if !rep.Blown {
			if haveCoolUnblown && prevLimit < cfg.MaxLimit && rep.Limit < prevLimit {
				t.Fatalf("non-monotonic cool recovery at step %d: limit fell from %v to %v", step, prevLimit, rep.Limit)
			}
			prevLimit = rep.Limit
			haveCoolUnblown = true
		} else {
			haveCoolUnblown = false
		}
		if !rep.Blown && rep.Limit == cfg.MaxLimit {
			recovered = true
			break
		}
	}
	if !recovered {
		t.Fatalf("throttle wedged after chaos: did not recover to MaxLimit=%v in %d cool steps (limit=%v blown=%v state=%s)",
			cfg.MaxLimit, maxSteps, th.Limit(), th.Blown(), th.stateName())
	}

	// Step once more with zero traffic so any residual lastShed/fair-share state
	// is cleared, then verify 100% admission of Normal and Low across keys.
	c.Add(cfg.Interval)
	rep := th.Step()
	if rep.Blown || rep.Limit != cfg.MaxLimit {
		t.Fatalf("post-recovery step regressed: limit=%v blown=%v (want %v, false)", rep.Limit, rep.Blown, cfg.MaxLimit)
	}
	if math.IsInf(cfg.MaxLimit, 1) {
		if got := th.stateName(); got != "open" {
			t.Fatalf("post-recovery stateName = %q, want open", got)
		}
		for _, key := range []string{"", "hot", "quiet"} {
			for _, prio := range []Priority{Normal, Low} {
				if dec := th.Admit(Request{Key: key, Priority: prio}); !dec.Admitted {
					t.Fatalf("post-recovery open throttle shed key=%q prio=%v: %+v", key, prio, dec)
				}
			}
		}
	} else {
		if got := th.stateName(); got == "blown" || got == "stale" || got == "off" {
			t.Fatalf("post-recovery finite-MaxLimit stateName = %q", got)
		}
		for _, prio := range []Priority{Normal, Low} {
			if dec := th.Admit(Request{Key: "quiet", Priority: prio}); !dec.Admitted {
				t.Fatalf("post-recovery finite-MaxLimit throttle shed first quiet prio=%v request: %+v", prio, dec)
			}
		}
	}

	// Phase 3: Idle recovery after a hot burst.
	waitVal, waitOK = 0.5, true
	poolVal, poolOK = 0.5, true
	tputVal, tputOK = 5, true
	for range 4 {
		for range 8 {
			if l, d := th.Acquire(Request{Key: "hot", Priority: Normal}); d.Admitted {
				l.Done()
			}
		}
		c.Add(cfg.Interval)
		th.Step()
	}
	waitVal, waitOK = 0, false
	poolVal, poolOK = 0, false
	schedVal, schedOK = 0, false
	tputVal, tputOK = 0, false
	idleRecovered := false
	for range maxSteps {
		c.Add(cfg.Interval)
		rep := th.Step()
		if !rep.Blown && rep.Limit == cfg.MaxLimit {
			idleRecovered = true
			break
		}
	}
	if !idleRecovered {
		t.Fatalf("throttle wedged on idle: limit=%v blown=%v state=%s (want MaxLimit=%v)",
			th.Limit(), th.Blown(), th.stateName(), cfg.MaxLimit)
	}
	for _, prio := range []Priority{Normal, Low} {
		if dec := th.Admit(Request{Key: "quiet", Priority: prio}); !dec.Admitted {
			t.Fatalf("post-idle throttle shed first quiet prio=%v request: %+v", prio, dec)
		}
	}
}

// FuzzNativeQuantile exercises native histogram per-series delta quantiles
// across schema changes, deletions, negative/zero/NaN observations, and
// mixed series.
func FuzzNativeQuantile(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	f.Fuzz(func(t *testing.T, data []byte) {
		in := &fuzzInput{data}
		reg := notch.NewRegistry()
		h := notch.Must(reg.Scope().HistogramVec("lat", "", []string{"k"}, nil, notch.WithNativeMaxBuckets(2+in.intn(16))))
		q := []float64{0, 0.25, 0.5, 0.9, 0.99, 1}[in.intn(6)]
		o := notch.Must(newObserver(reg, Heuristic{Name: "q", Signal: Quantile("lat", q).MinSamples(in.intn(5)), Threshold: 1}))
		now := time.Unix(1_700_000_000, 0)
		keys := []string{"a", "b", "c"}
		for range 1 + in.intn(12) {
			for range in.intn(20) {
				k := keys[in.intn(len(keys))]
				if in.intn(10) == 0 {
					h.Delete(k)
					continue
				}
				v := valuePool[in.intn(len(valuePool))]
				h.With(k).Observe(v)
			}
			now = now.Add(time.Second)
			rs := o.Observe(now)
			if rs[0].Valid && (math.IsNaN(rs[0].Value) || math.IsInf(rs[0].Value, 0)) {
				t.Fatalf("non-finite valid native quantile: %+v", rs[0])
			}
		}
	})
}
