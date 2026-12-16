// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package diff

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// A source makes the generator's choices: a seeded PRNG for
// TestDifferential, the fuzzer's bytes for FuzzDifferential.
type source interface {
	// intn returns a choice in [0, n), for n > 0.
	intn(n int) int
	// bits returns 64 bits.
	bits() uint64
	// exhausted reports whether the source has run out of choices.
	exhausted() bool
}

type randSource struct{ r *rand.Rand }

func newRandSource(seed uint64) *randSource {
	return &randSource{rand.New(rand.NewPCG(seed, 0x6e6f746368))}
}

func (s *randSource) intn(n int) int  { return s.r.IntN(n) }
func (s *randSource) bits() uint64    { return s.r.Uint64() }
func (s *randSource) exhausted() bool { return false }

// byteSource reads its choices from b, and makes 0 once it's read it all.
type byteSource struct{ b []byte }

func (s *byteSource) next() uint64 {
	if len(s.b) == 0 {
		return 0
	}
	c := s.b[0]
	s.b = s.b[1:]
	return uint64(c)
}

func (s *byteSource) intn(n int) int {
	var v uint64
	for m := n - 1; m > 0; m >>= 8 {
		v = v<<8 | s.next()
	}
	return int(v % uint64(n))
}

func (s *byteSource) bits() uint64 {
	var v uint64
	for range 8 {
		v = v<<8 | s.next()
	}
	return v
}

func (s *byteSource) exhausted() bool { return len(s.b) == 0 }

const (
	maxFamilies = 8
	maxOps      = 240
	// nativeMax is the bucket cap of native histograms in both libraries,
	// far above what a program fills, so neither lowers the resolution.
	nativeMax = 1 << 20
)

type kind uint8

const (
	kindCounter kind = iota
	kindFloatCounter
	kindGauge
	kindIntGauge
	kindHistogram
	numKinds
)

var kindNames = [numKinds]string{"Counter", "FloatCounter", "Gauge", "IntGauge", "Histogram"}

// A domain is the set of values a histogram family observes. Striped
// families add their sums in no fixed order, so their values must add up
// exactly in any order.
type domain uint8

const (
	// eighths are multiples of 1/8 below 2^40 and the special values.
	eighths domain = iota
	// tiny are multiples of 2^-130 below 2^-120, around the zero threshold
	// of native histograms (2^-128), and the special values.
	tiny
	// wide is any float64, for unstriped families only, whose sums both
	// libraries add in the order of the observations.
	wide
)

var domainNames = [...]string{"eighths", "tiny", "wide"}

// A family is a metric family registered in both libraries, once for
// each set of constant label values, its instances.
type family struct {
	kind                 kind
	namespace, subsystem string
	name                 string // without namespace and subsystem
	help                 string
	constNames           []string   // sorted
	instances            [][]string // values of constNames, all different
	// splitTags has notch's scope set the constant labels in two Tagged
	// calls, the first with a value the second overrides.
	splitTags   bool
	labelNames  []string   // nil for a family without variable labels
	tuples      [][]string // variable label values the ops pick from
	bounds      []float64
	native      bool
	factor      float64 // client_golang's NativeHistogramBucketFactor
	notchFactor float64 // notch's, 0 for its default, 1.1
	domain      domain
	stripes     int // notch's WithStripes, or -1 for none
}

func (f *family) vec() bool { return f.labelNames != nil }

func (f *family) fullName() string {
	var parts []string
	for _, p := range []string{f.namespace, f.subsystem, f.name} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return strings.Join(parts, "_")
}

type opKind uint8

const (
	opInc opKind = iota
	opDec
	opAdd
	opSub
	opSet
	opObserve
	opDelete
	opReset
	opCheck
)

var opNames = [...]string{"Inc", "Dec", "Add", "Sub", "Set", "Observe", "Delete", "Reset", "check"}

type op struct {
	kind   opKind
	fam    int
	inst   int
	values []string // variable label values
	// cached updates the handle the last lookup of values returned, which
	// a Delete or Reset since may have left stale, rather than look it up.
	cached bool
	n      int64   // for Counter and IntGauge
	v      float64 // for FloatCounter, Gauge and Histogram
}

type program struct {
	fams []family
	ops  []op
}

func (p *program) String() string {
	var b strings.Builder
	for i := range p.fams {
		f := &p.fams[i]
		fmt.Fprintf(&b, "  f%d: %s %q help %q", i, kindNames[f.kind], f.fullName(), f.help)
		if f.namespace != "" || f.subsystem != "" {
			fmt.Fprintf(&b, " (namespace %q, subsystem %q)", f.namespace, f.subsystem)
		}
		if len(f.constNames) > 0 {
			fmt.Fprintf(&b, " const %q instances %q", f.constNames, f.instances)
			if f.splitTags {
				b.WriteString(" (split tags)")
			}
		}
		if f.vec() {
			fmt.Fprintf(&b, " labels %q", f.labelNames)
		}
		if f.kind == kindHistogram {
			fmt.Fprintf(&b, " bounds %v", f.bounds)
			if f.native {
				fmt.Fprintf(&b, " native factor %v (notch %v)", f.factor, f.notchFactor)
			}
			fmt.Fprintf(&b, " domain %s", domainNames[f.domain])
		}
		if f.stripes >= 0 {
			fmt.Fprintf(&b, " stripes %d", f.stripes)
		}
		b.WriteByte('\n')
	}
	for i, o := range p.ops {
		fmt.Fprintf(&b, "  %d: %s\n", i, o.String(p))
	}
	return b.String()
}

func (o op) String(p *program) string {
	if o.kind == opCheck {
		return "check"
	}
	f := &p.fams[o.fam]
	s := fmt.Sprintf("f%d[%d]", o.fam, o.inst)
	switch {
	case o.kind == opDelete || o.kind == opReset:
	case !f.vec():
	case o.cached:
		s += fmt.Sprintf(".cached(%s)", quoteAll(o.values))
	default:
		s += fmt.Sprintf(".With(%s)", quoteAll(o.values))
	}
	switch o.kind {
	case opDelete:
		return s + fmt.Sprintf(".Delete(%s)", quoteAll(o.values))
	case opReset, opInc, opDec:
		return s + "." + opNames[o.kind] + "()"
	}
	arg := strconv.FormatInt(o.n, 10)
	if f.kind != kindCounter && f.kind != kindIntGauge {
		arg = formatFloat(o.v)
	}
	return s + "." + opNames[o.kind] + "(" + arg + ")"
}

func quoteAll(ss []string) string {
	q := make([]string, len(ss))
	for i, s := range ss {
		q[i] = strconv.Quote(s)
	}
	return strings.Join(q, ", ")
}

// formatFloat formats v exactly, with every NaN as NaN.
func formatFloat(v float64) string {
	if math.IsNaN(v) {
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

type gen struct{ src source }

func (g *gen) intn(n int) int { return g.src.intn(n) }

func pick[T any](g *gen, xs []T) T { return xs[g.intn(len(xs))] }

func (g *gen) shuffle(xs []string) {
	for i := len(xs) - 1; i > 0; i-- {
		j := g.intn(i + 1)
		xs[i], xs[j] = xs[j], xs[i]
	}
}

// generate returns a program of up to maxFamilies families and maxOps
// operations, fewer if src runs out.
func generate(src source) *program {
	g := &gen{src}
	p := &program{}
	for i := range 1 + g.intn(maxFamilies) {
		p.fams = append(p.fams, g.family(i))
	}
	for n := g.intn(maxOps + 1); len(p.ops) < n && !src.exhausted(); {
		p.ops = append(p.ops, g.op(p))
	}
	return p
}

var (
	namespaces = []string{"", "ns", "app:x", "Z"}
	subsystems = []string{"", "sub", "http", "a_b"}
	bases      = []string{"m", "requests", "ns:op_", "X", "_u", "a1:b"}
	// Label names are classic. le and quantile are reserved in histograms
	// and summaries only.
	labelNames = []string{"a", "b", "code", "method", "x_y", "Z", "_k", "l9", "le", "quantile"}
	// Pieces of label values: escapes, multi-byte runes, separators.
	valuePieces = []string{
		"", "a", "b", "x", "0", "ok", `"`, `\`, "\n", `\n`, `\"`, `\\`, "é", "日本", "🙂",
		"\x00", "\t", "\r", " ", "\u2028", "\ufeff", "\ufffd", "{", "}", ",", "=", "#",
		"__overflow__", "+Inf", "NaN",
		strings.Repeat("x", 200), strings.Repeat(`\"`, 60), strings.Repeat("日本\n", 40),
	}
	helpPieces = []string{
		"Requests handled.", "x", " ", "\t", `\`, "\n", `\n`, `\\`, `"`, "é", "日本", "🙂",
		"#", "HELP", "TYPE", "\r", "\x00", "{", "}",
		strings.Repeat("help ", 100), strings.Repeat(`\n\`, 50),
	}
	oddBounds = []float64{
		0.1, -0.3, 1e-300, -1e300, 5e-324, -5e-324, math.MaxFloat64, -math.MaxFloat64,
		1e9, -2.5e-9, 0x1p-128, 0x1p-127, -0x1p-128, 1.0 / 3,
	}
	oddValues = []float64{
		0.1, -0.3, 1e300, -1e300, 5e-324, -5e-324, math.MaxFloat64, -math.MaxFloat64,
		2.2250738585072014e-308, 1.0 / 3, 123456789.123, -0x1p-1074, 0x1p1023, 0x1.fffffffffffffp1023,
	}
	nativeFactors = []float64{1.0001, 1.001, 1.01, 1.05, 1.1, 1.2, 1.5, 2, 3, 4, 10, 300, 1e10}
)

// text joins up to max pieces, and sometimes a random rune.
func (g *gen) text(pieces []string, max int) string {
	var b strings.Builder
	for range g.intn(max + 1) {
		if g.intn(8) == 0 {
			r := rune(g.intn(utf8.MaxRune + 1))
			if !utf8.ValidRune(r) {
				r = utf8.RuneError
			}
			b.WriteRune(r)
			continue
		}
		b.WriteString(pick(g, pieces))
	}
	return b.String()
}

func (g *gen) tuple(n int) []string {
	vs := make([]string, n)
	for i := range vs {
		vs[i] = g.text(valuePieces, 3)
	}
	return vs
}

func (g *gen) family(i int) family {
	f := family{kind: kind(g.intn(int(numKinds))), stripes: -1}
	if g.intn(4) == 0 {
		f.namespace = pick(g, namespaces)
		f.subsystem = pick(g, subsystems)
	}
	f.name = pick(g, bases) + strconv.Itoa(i)
	if f.kind == kindCounter || f.kind == kindFloatCounter {
		f.name += "_total"
	}
	f.help = g.text(helpPieces, 5)

	names := slices.Clone(labelNames)
	if f.kind == kindHistogram {
		names = slices.DeleteFunc(names, func(n string) bool { return n == "le" })
	}
	g.shuffle(names)
	nconst := g.intn(3)
	f.constNames = slices.Sorted(slices.Values(names[:nconst]))
	if g.intn(4) != 0 {
		f.labelNames = slices.Clone(names[nconst : nconst+1+g.intn(3)])
	}
	f.instances = [][]string{g.tuple(nconst)}
	if nconst > 0 {
		for range g.intn(3) {
			t := g.tuple(nconst)
			if !slices.ContainsFunc(f.instances, func(u []string) bool { return slices.Equal(t, u) }) {
				f.instances = append(f.instances, t)
			}
		}
	}
	f.splitTags = nconst > 0 && g.intn(4) == 0
	if f.vec() {
		n := 1 + g.intn(5)
		if g.intn(6) == 0 {
			// Enough series for the lists notch keeps sorted between scrapes
			// to take their binary searches.
			n = 20 + g.intn(80)
		}
		for range n {
			f.tuples = append(f.tuples, g.tuple(len(f.labelNames)))
		}
		if g.intn(8) == 0 {
			// Without WithMaxSeries, these are values like any other.
			f.tuples = append(f.tuples, slices.Repeat([]string{"__overflow__"}, len(f.labelNames)))
		}
	}

	switch f.kind {
	case kindCounter, kindFloatCounter:
		f.stripes = pick(g, []int{-1, -1, 0, 1, 4})
	case kindHistogram:
		g.histogram(&f)
	}
	return f
}

func (g *gen) histogram(f *family) {
	f.native = g.intn(2) == 0
	f.domain = domain(g.intn(3))
	f.stripes = pick(g, []int{-1, 0, 1, 2})
	if f.domain == wide {
		f.stripes = 1
	}
	if g.intn(5) == 0 {
		// Past 16 bounds, notch searches them in two steps, and past 34
		// client_golang does.
		start, width := float64(g.intn(129)-64)/8, float64(1+g.intn(16))/8
		for i := range 10 + g.intn(60) {
			f.bounds = append(f.bounds, start+float64(i)*width)
		}
	} else {
		for range g.intn(7) {
			f.bounds = append(f.bounds, g.bound())
		}
		slices.Sort(f.bounds)
		f.bounds = slices.Compact(f.bounds)
	}
	switch {
	case len(f.bounds) == 0 && !f.native:
		// client_golang gives a histogram without bounds its default
		// buckets, so one with no bucket but +Inf is written like this.
		f.bounds = []float64{math.Inf(1)}
	case g.intn(5) == 0:
		f.bounds = append(f.bounds, math.Inf(1))
	case len(f.bounds) == 0 && g.intn(2) == 0:
		// Native buckets only, with empty bounds rather than nil.
		f.bounds = []float64{}
	}
	if !f.native {
		return
	}
	switch g.intn(4) {
	case 0:
		f.factor, f.notchFactor = 1.1, 0
	case 1:
		// Between the factors of the schemas s and s-1, for s from -4 to
		// 8, away from both, so rounding can't pick the other.
		s := float64(g.intn(13) - 4)
		f.factor = math.Exp2(1.5 * math.Exp2(-s))
		f.notchFactor = f.factor
	default:
		f.factor = pick(g, nativeFactors)
		f.notchFactor = f.factor
	}
}

func (g *gen) bound() float64 {
	switch g.intn(8) {
	case 0:
		return pick(g, oddBounds)
	case 1:
		return math.Copysign(0, -1)
	case 2:
		return math.Ldexp(1, g.intn(61)-30)
	case 3:
		return float64(g.intn(201) - 100)
	}
	return float64(g.intn(129)-64) / 8
}

func (g *gen) op(p *program) op {
	if g.intn(32) == 0 {
		return op{kind: opCheck}
	}
	fi := g.intn(len(p.fams))
	f := &p.fams[fi]
	o := op{fam: fi, inst: g.intn(len(f.instances))}
	if f.vec() {
		o.values = pick(g, f.tuples)
		if g.intn(4) == 0 {
			o.values = g.tuple(len(f.labelNames))
		}
		switch r := g.intn(40); {
		case r == 0:
			o.kind, o.values = opReset, nil
			return o
		case r < 6:
			o.kind = opDelete
			return o
		}
		o.cached = g.intn(3) == 0
	}
	switch f.kind {
	case kindCounter:
		o.kind = opAdd
		if g.intn(4) == 0 {
			o.kind = opInc
		}
		o.n = g.count()
	case kindFloatCounter:
		o.kind, o.v = opAdd, g.increment()
	case kindGauge:
		o.kind = pick(g, []opKind{opSet, opSet, opAdd, opAdd, opSub, opInc, opDec})
		o.v = g.gaugeValue()
	case kindIntGauge:
		o.kind = pick(g, []opKind{opSet, opSet, opAdd, opAdd, opSub, opInc, opDec})
		o.n = g.intValue()
	case kindHistogram:
		o.kind, o.v = opObserve, g.observation(f)
	}
	if o.kind == opInc || o.kind == opDec {
		o.n, o.v = 0, 0
	}
	return o
}

// count returns a counter increment, at most 2^53, so client_golang's
// float64 holds it exactly. Both libraries add increments in a uint64,
// so the totals can be larger.
func (g *gen) count() int64 {
	switch g.intn(8) {
	case 0:
		return int64(g.intn(10))
	case 1, 2:
		return int64(g.intn(1_000_001))
	case 3:
		return int64(g.src.bits() >> 24)
	case 4:
		return int64(g.src.bits() >> 11)
	case 5:
		return 1<<53 - int64(g.intn(2))
	}
	return 1
}

// eighth returns a multiple of 1/8 below 2^20, or 2^40 if big.
func (g *gen) eighth(big bool) float64 {
	shift := 41
	if big {
		shift = 21
	}
	return float64(int64(g.src.bits()>>shift)) / 8
}

func (g *gen) sign(v float64) float64 {
	if g.intn(2) == 0 {
		return -v
	}
	return v
}

// increment returns a float counter increment: a multiple of 1/8, or
// sometimes +Inf, -0 or NaN, which notch ignores (see exceptions).
func (g *gen) increment() float64 {
	switch g.intn(50) {
	case 0:
		return math.NaN()
	case 1:
		return math.Inf(1)
	case 2:
		return math.Copysign(0, -1)
	case 3, 4, 5:
		return float64(g.intn(10))
	}
	return g.eighth(g.intn(8) == 0)
}

// gaugeValue returns a value to set, add or subtract. Both libraries apply
// a gauge's updates in order, so any value works.
func (g *gen) gaugeValue() float64 {
	switch g.intn(16) {
	case 0:
		return math.NaN()
	case 1:
		return math.Inf(1)
	case 2:
		return math.Inf(-1)
	case 3:
		return math.Copysign(0, -1)
	case 4:
		return 0
	case 5:
		return pick(g, oddValues)
	}
	return g.sign(g.eighth(g.intn(8) == 0))
}

// intValue returns an int gauge value, below 2^40 in magnitude.
func (g *gen) intValue() int64 {
	switch g.intn(3) {
	case 0:
		return int64(g.intn(21) - 10)
	case 1:
		return int64(g.intn(2_000_001) - 1_000_000)
	}
	return int64(g.src.bits()) >> 24
}

func (g *gen) observation(f *family) float64 {
	switch g.intn(24) {
	case 0:
		return math.NaN()
	case 1:
		return math.Inf(1)
	case 2:
		return math.Inf(-1)
	case 3:
		return math.Copysign(0, -1)
	case 4:
		return 0
	case 5, 6:
		// A bucket bound, exactly, where the domain allows it.
		if len(f.bounds) > 0 {
			b := pick(g, f.bounds)
			if f.domain == wide || f.domain == eighths && isEighth(b) {
				return b
			}
		}
	}
	switch f.domain {
	case tiny:
		switch g.intn(4) {
		case 0:
			return g.sign(0x1p-128)
		case 1:
			return g.sign(math.Ldexp(1, -130+g.intn(5)))
		}
		return math.Ldexp(float64(g.intn(2049)-1024), -130)
	case wide:
		switch g.intn(6) {
		case 0:
			return math.Float64frombits(g.src.bits())
		case 1:
			return g.sign(math.Float64frombits(g.src.bits() & (1<<52 - 1)))
		case 2:
			return pick(g, oddValues)
		case 3:
			return g.sign(math.Ldexp(1, g.intn(2099)-1074))
		}
	}
	if g.intn(4) == 0 {
		return g.sign(math.Ldexp(1, g.intn(43)-3))
	}
	return g.sign(g.eighth(g.intn(8) == 0))
}

// isEighth reports whether v is a multiple of 1/8 below 2^40.
func isEighth(v float64) bool {
	return math.Abs(v) < 0x1p40 && v*8 == math.Trunc(v*8)
}

// A tally counts the cases the programs reached, so TestDifferential can
// fail when the generator stops reaching one.
type tally map[string]int

func (t tally) add(name string) {
	if t != nil {
		t[name]++
	}
}

// count counts the cases of p's families and operations in tl.
func (p *program) count(tl tally) {
	if tl == nil {
		return
	}
	for i := range p.fams {
		f := &p.fams[i]
		tl.add(kindNames[f.kind])
		if f.vec() {
			tl.add(kindNames[f.kind] + "Vec")
		}
		if len(f.instances) > 1 {
			tl.add("instances with different constant labels")
		}
		if f.splitTags {
			tl.add("split tags")
		}
		if len(f.tuples) >= 20 {
			tl.add("family with many label values")
		}
		if f.namespace != "" || f.subsystem != "" {
			tl.add("namespace or subsystem")
		}
		if strings.TrimLeft(f.help, " \t") != f.help {
			tl.add("help with leading blanks")
		}
		if f.kind != kindHistogram {
			continue
		}
		switch {
		case f.native && len(f.bounds) == 0:
			tl.add("native histogram without classic buckets")
		case f.native:
			tl.add("native histogram with classic buckets")
		case len(f.bounds) == 1 && math.IsInf(f.bounds[0], 1):
			tl.add("histogram with only the +Inf bucket")
		}
		if f.native && f.notchFactor == 0 {
			tl.add("native histogram with notch's default factor")
		}
		for _, b := range f.bounds {
			switch {
			case math.IsInf(b, 1):
				tl.add("bounds ending in +Inf")
			case b == 0 && math.Signbit(b):
				tl.add("bound -0")
			case b == 0:
				tl.add("bound 0")
			case b < 0:
				tl.add("negative bound")
			}
		}
		tl.add("histogram domain " + domainNames[f.domain])
		if len(f.bounds) > 34 {
			tl.add("histogram with more than 34 bounds")
		}
	}
	for _, o := range p.ops {
		if o.kind == opCheck || o.kind == opDelete || o.kind == opReset {
			tl.add(opNames[o.kind])
			continue
		}
		f := &p.fams[o.fam]
		tl.add(kindNames[f.kind] + "." + opNames[o.kind])
		switch {
		case f.kind == kindCounter || f.kind == kindIntGauge || o.kind == opInc || o.kind == opDec:
		case math.IsNaN(o.v):
			tl.add(kindNames[f.kind] + " NaN")
		case math.IsInf(o.v, 0):
			tl.add(kindNames[f.kind] + " " + formatFloat(o.v))
		case o.v == 0 && math.Signbit(o.v):
			tl.add(kindNames[f.kind] + " -0")
		case f.kind == kindHistogram && f.native && o.v != 0 && math.Abs(o.v) <= 0x1p-128:
			tl.add("native observation in the zero bucket")
		}
		if o.cached {
			tl.add("cached handle")
		}
		if f.kind == kindCounter && o.n >= 1<<53-1 {
			tl.add("Counter increment of 2^53")
		}
	}
}
