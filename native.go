// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"cmp"
	"iter"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// Native histograms, as Prometheus defines them: the buckets of schema s
// have the bounds 2^(k*2^-s) for every integer key k, upper bound
// included, and a bucket of negative values the bounds of its absolute
// values. Values within the zero threshold of 0 go in the zero bucket.
const (
	minSchema = -4
	maxSchema = 8
	// nativeZeroThreshold is 2^-128, the default of the Prometheus Go
	// client: a bucket bound at every schema.
	nativeZeroThreshold = 0x1p-128
	// defaultNativeFactor and defaultNativeMax are the defaults of
	// WithNativeBuckets, which Prometheus suggests: schema 3 and 160
	// buckets.
	defaultNativeFactor = 1.1
	defaultNativeMax    = 160

	// chunkBits sets the buckets in a chunk, 64.
	chunkBits = 6
	chunkSize = 1 << chunkBits

	// A native histogram adds nativeWords words to each stripe of its
	// cells, after the sum: nativeStarted counts the observations that
	// started to add to a native bucket, and its top bit is the hot
	// state's index; nativeDone (two words, one per state) counts those
	// that finished; nativeZero counts the zero bucket and nativeNaN the
	// NaN observations.
	nativeStarted = 0
	nativeDone    = 1
	nativeZero    = 3
	nativeNaN     = 4
	nativeWords   = 5

	hotBit = 1 << 63
	// closedBit is set in the started words while a reset runs, in a
	// family with WithNativeReset, whose observations all count themselves
	// started and done (see observeReset).
	closedBit = 1 << 62
)

// nativeBounds are the bounds of the fraction of math.Frexp for each
// schema above 0, copied from the Prometheus Go client so keys match its
// own for every value: the bucket of a value with the fraction f and the
// exponent e has the key (e-1)*2^s plus the index of the first bound at
// least f.
var nativeBounds = [][]float64{
	// Schema "0":
	{0.5},
	// Schema 1:
	{0.5, 0.7071067811865475},
	// Schema 2:
	{0.5, 0.5946035575013605, 0.7071067811865475, 0.8408964152537144},
	// Schema 3:
	{
		0.5, 0.5452538663326288, 0.5946035575013605, 0.6484197773255048,
		0.7071067811865475, 0.7711054127039704, 0.8408964152537144, 0.9170040432046711,
	},
	// Schema 4:
	{
		0.5, 0.5221368912137069, 0.5452538663326288, 0.5693943173783458,
		0.5946035575013605, 0.620928906036742, 0.6484197773255048, 0.6771277734684463,
		0.7071067811865475, 0.7384130729697496, 0.7711054127039704, 0.805245165974627,
		0.8408964152537144, 0.8781260801866495, 0.9170040432046711, 0.9576032806985735,
	},
	// Schema 5:
	{
		0.5, 0.5109485743270583, 0.5221368912137069, 0.5335702003384117,
		0.5452538663326288, 0.5571933712979462, 0.5693943173783458, 0.5818624293887887,
		0.5946035575013605, 0.6076236799902344, 0.620928906036742, 0.6345254785958666,
		0.6484197773255048, 0.6626183215798706, 0.6771277734684463, 0.6919549409819159,
		0.7071067811865475, 0.7225904034885232, 0.7384130729697496, 0.7545822137967112,
		0.7711054127039704, 0.7879904225539431, 0.805245165974627, 0.8228777390769823,
		0.8408964152537144, 0.8593096490612387, 0.8781260801866495, 0.8973545375015533,
		0.9170040432046711, 0.9370838170551498, 0.9576032806985735, 0.9785720620876999,
	},
	// Schema 6:
	{
		0.5, 0.5054446430258502, 0.5109485743270583, 0.5165124395106142,
		0.5221368912137069, 0.5278225891802786, 0.5335702003384117, 0.5393803988785598,
		0.5452538663326288, 0.5511912916539204, 0.5571933712979462, 0.5632608093041209,
		0.5693943173783458, 0.5755946149764913, 0.5818624293887887, 0.5881984958251406,
		0.5946035575013605, 0.6010783657263515, 0.6076236799902344, 0.6142402680534349,
		0.620928906036742, 0.6276903785123455, 0.6345254785958666, 0.6414350080393891,
		0.6484197773255048, 0.6554806057623822, 0.6626183215798706, 0.6698337620266515,
		0.6771277734684463, 0.6845012114872953, 0.6919549409819159, 0.6994898362691555,
		0.7071067811865475, 0.7148066691959849, 0.7225904034885232, 0.7304588970903234,
		0.7384130729697496, 0.7464538641456323, 0.7545822137967112, 0.762799075372269,
		0.7711054127039704, 0.7795022001189185, 0.7879904225539431, 0.7965710756711334,
		0.805245165974627, 0.8140137109286738, 0.8228777390769823, 0.8318382901633681,
		0.8408964152537144, 0.8500531768592616, 0.8593096490612387, 0.8686669176368529,
		0.8781260801866495, 0.8876882462632604, 0.8973545375015533, 0.9071260877501991,
		0.9170040432046711, 0.9269895625416926, 0.9370838170551498, 0.9472879907934827,
		0.9576032806985735, 0.9680308967461471, 0.9785720620876999, 0.9892280131939752,
	},
	// Schema 7:
	{
		0.5, 0.5027149505564014, 0.5054446430258502, 0.5081891574554764,
		0.5109485743270583, 0.5137229745593818, 0.5165124395106142, 0.5193170509806894,
		0.5221368912137069, 0.5249720429003435, 0.5278225891802786, 0.5306886136446309,
		0.5335702003384117, 0.5364674337629877, 0.5393803988785598, 0.5423091811066545,
		0.5452538663326288, 0.5482145409081883, 0.5511912916539204, 0.5541842058618393,
		0.5571933712979462, 0.5602188762048033, 0.5632608093041209, 0.5663192597993595,
		0.5693943173783458, 0.572486072215902, 0.5755946149764913, 0.5787200368168754,
		0.5818624293887887, 0.585021884841625, 0.5881984958251406, 0.5913923554921704,
		0.5946035575013605, 0.5978321960199137, 0.6010783657263515, 0.6043421618132907,
		0.6076236799902344, 0.6109230164863786, 0.6142402680534349, 0.6175755319684665,
		0.620928906036742, 0.6243004885946023, 0.6276903785123455, 0.6310986751971253,
		0.6345254785958666, 0.637970889198196, 0.6414350080393891, 0.6449179367033329,
		0.6484197773255048, 0.6519406325959679, 0.6554806057623822, 0.659039800633032,
		0.6626183215798706, 0.6662162735415805, 0.6698337620266515, 0.6734708931164728,
		0.6771277734684463, 0.6808045103191123, 0.6845012114872953, 0.688217985377265,
		0.6919549409819159, 0.6957121878859629, 0.6994898362691555, 0.7032879969095076,
		0.7071067811865475, 0.7109463010845827, 0.7148066691959849, 0.718687998724491,
		0.7225904034885232, 0.7265139979245261, 0.7304588970903234, 0.7344252166684908,
		0.7384130729697496, 0.7424225829363761, 0.7464538641456323, 0.7505070348132126,
		0.7545822137967112, 0.7586795205991071, 0.762799075372269, 0.7669409989204777,
		0.7711054127039704, 0.7752924388424999, 0.7795022001189185, 0.7837348199827764,
		0.7879904225539431, 0.7922691326262467, 0.7965710756711334, 0.8008963778413465,
		0.805245165974627, 0.8096175675974316, 0.8140137109286738, 0.8184337248834821,
		0.8228777390769823, 0.8273458838280969, 0.8318382901633681, 0.8363550898207981,
		0.8408964152537144, 0.8454623996346523, 0.8500531768592616, 0.8546688815502312,
		0.8593096490612387, 0.8639756154809185, 0.8686669176368529, 0.8733836930995842,
		0.8781260801866495, 0.8828942179666361, 0.8876882462632604, 0.8925083056594671,
		0.8973545375015533, 0.9022270839033115, 0.9071260877501991, 0.9120516927035263,
		0.9170040432046711, 0.9219832844793128, 0.9269895625416926, 0.9320230241988943,
		0.9370838170551498, 0.9421720895161669, 0.9472879907934827, 0.9524316709088368,
		0.9576032806985735, 0.9628029718180622, 0.9680308967461471, 0.9732872087896164,
		0.9785720620876999, 0.9838856116165875, 0.9892280131939752, 0.9945994234836328,
	},
	// Schema 8:
	{
		0.5, 0.5013556375251013, 0.5027149505564014, 0.5040779490592088,
		0.5054446430258502, 0.5068150424757447, 0.5081891574554764, 0.509566998038869,
		0.5109485743270583, 0.5123338964485679, 0.5137229745593818, 0.5151158188430205,
		0.5165124395106142, 0.5179128468009786, 0.5193170509806894, 0.520725062344158,
		0.5221368912137069, 0.5235525479396449, 0.5249720429003435, 0.526395386502313,
		0.5278225891802786, 0.5292536613972564, 0.5306886136446309, 0.5321274564422321,
		0.5335702003384117, 0.5350168559101208, 0.5364674337629877, 0.5379219445313954,
		0.5393803988785598, 0.5408428074966075, 0.5423091811066545, 0.5437795304588847,
		0.5452538663326288, 0.5467321995364429, 0.5482145409081883, 0.549700901315111,
		0.5511912916539204, 0.5526857228508706, 0.5541842058618393, 0.5556867516724088,
		0.5571933712979462, 0.5587040757836845, 0.5602188762048033, 0.5617377836665098,
		0.5632608093041209, 0.564787964283144, 0.5663192597993595, 0.5678547070789026,
		0.5693943173783458, 0.5709381019847808, 0.572486072215902, 0.5740382394200894,
		0.5755946149764913, 0.5771552102951081, 0.5787200368168754, 0.5802891060137493,
		0.5818624293887887, 0.5834400184762408, 0.585021884841625, 0.5866080400818185,
		0.5881984958251406, 0.5897932637314379, 0.5913923554921704, 0.5929957828304968,
		0.5946035575013605, 0.5962156912915756, 0.5978321960199137, 0.5994530835371903,
		0.6010783657263515, 0.6027080545025619, 0.6043421618132907, 0.6059806996384005,
		0.6076236799902344, 0.6092711149137041, 0.6109230164863786, 0.6125793968185725,
		0.6142402680534349, 0.6159056423670379, 0.6175755319684665, 0.6192499490999082,
		0.620928906036742, 0.622612415087629, 0.6243004885946023, 0.6259931389331581,
		0.6276903785123455, 0.6293922197748583, 0.6310986751971253, 0.6328097572894031,
		0.6345254785958666, 0.6362458516947014, 0.637970889198196, 0.6397006037528346,
		0.6414350080393891, 0.6431741147730128, 0.6449179367033329, 0.6466664866145447,
		0.6484197773255048, 0.6501778216898253, 0.6519406325959679, 0.6537082229673385,
		0.6554806057623822, 0.6572577939746774, 0.659039800633032, 0.6608266388015788,
		0.6626183215798706, 0.6644148621029772, 0.6662162735415805, 0.6680225691020727,
		0.6698337620266515, 0.6716498655934177, 0.6734708931164728, 0.6752968579460171,
		0.6771277734684463, 0.6789636531064505, 0.6808045103191123, 0.6826503586020058,
		0.6845012114872953, 0.6863570825438342, 0.688217985377265, 0.690083933630119,
		0.6919549409819159, 0.6938310211492645, 0.6957121878859629, 0.6975984549830999,
		0.6994898362691555, 0.7013863456101023, 0.7032879969095076, 0.7051948041086352,
		0.7071067811865475, 0.7090239421602076, 0.7109463010845827, 0.7128738720527471,
		0.7148066691959849, 0.7167447066838943, 0.718687998724491, 0.7206365595643126,
		0.7225904034885232, 0.7245495448210174, 0.7265139979245261, 0.7284837772007218,
		0.7304588970903234, 0.7324393720732029, 0.7344252166684908, 0.7364164454346837,
		0.7384130729697496, 0.7404151139112358, 0.7424225829363761, 0.7444354947621984,
		0.7464538641456323, 0.7484777058836176, 0.7505070348132126, 0.7525418658117031,
		0.7545822137967112, 0.7566280937263048, 0.7586795205991071, 0.7607365094544071,
		0.762799075372269, 0.7648672334736434, 0.7669409989204777, 0.7690203869158282,
		0.7711054127039704, 0.7731960915705107, 0.7752924388424999, 0.7773944698885442,
		0.7795022001189185, 0.7816156449856788, 0.7837348199827764, 0.7858597406461707,
		0.7879904225539431, 0.7901268813264122, 0.7922691326262467, 0.7944171921585818,
		0.7965710756711334, 0.7987307989543135, 0.8008963778413465, 0.8030678282083853,
		0.805245165974627, 0.8074284071024302, 0.8096175675974316, 0.8118126635086642,
		0.8140137109286738, 0.8162207259936375, 0.8184337248834821, 0.820652723822003,
		0.8228777390769823, 0.8251087869603088, 0.8273458838280969, 0.8295890460808079,
		0.8318382901633681, 0.8340936325652911, 0.8363550898207981, 0.8386226785089391,
		0.8408964152537144, 0.8431763167241966, 0.8454623996346523, 0.8477546807446661,
		0.8500531768592616, 0.8523579048290255, 0.8546688815502312, 0.8569861239649629,
		0.8593096490612387, 0.8616394738731368, 0.8639756154809185, 0.8663180910111553,
		0.8686669176368529, 0.871022112577578, 0.8733836930995842, 0.8757516765159389,
		0.8781260801866495, 0.8805069215187917, 0.8828942179666361, 0.8852879870317771,
		0.8876882462632604, 0.890095013257712, 0.8925083056594671, 0.8949281411607002,
		0.8973545375015533, 0.8997875124702672, 0.9022270839033115, 0.9046732696855155,
		0.9071260877501991, 0.909585556079304, 0.9120516927035263, 0.9145245157024483,
		0.9170040432046711, 0.9194902933879467, 0.9219832844793128, 0.9244830347552253,
		0.9269895625416926, 0.92950288621441, 0.9320230241988943, 0.9345499949706191,
		0.9370838170551498, 0.93962450902828, 0.9421720895161669, 0.9447265771954693,
		0.9472879907934827, 0.9498563490882775, 0.9524316709088368, 0.9550139751351947,
		0.9576032806985735, 0.9601996065815236, 0.9628029718180622, 0.9654133954938133,
		0.9680308967461471, 0.9706554947643201, 0.9732872087896164, 0.9759260581154889,
		0.9785720620876999, 0.9812252401044634, 0.9838856116165875, 0.9865531961276168,
		0.9892280131939752, 0.9919100824251095, 0.9945994234836328, 0.9972960560854698,
	},
}

// pickSchema returns the schema of the largest bucket factor, 2^(2^-s), at
// most factor, from -4 to 8, as the Prometheus Go client does. factor must
// be above 1.
func pickSchema(factor float64) int8 {
	floor := math.Floor(math.Log2(math.Log2(factor)))
	switch {
	case floor <= -maxSchema:
		return maxSchema
	case floor >= -minSchema:
		return minSchema
	}
	return int8(-floor)
}

// nativeKey returns the key of the bucket of a, a positive value, at
// schema. +Inf has the key after the bucket of
// math.MaxFloat64, as in Prometheus.
func nativeKey(a float64, schema int32) int32 {
	inf := a > math.MaxFloat64
	if inf {
		a = math.MaxFloat64
	}
	frac, exp := math.Frexp(a)
	var key int
	if schema > 0 {
		bounds := nativeBounds[schema]
		key = bucket(bounds, frac) + (exp-1)*len(bounds)
	} else {
		key = exp
		if frac == 0.5 {
			key--
		}
		key = (key + 1<<-schema - 1) >> -schema
	}
	if inf {
		key++
	}
	return int32(key)
}

// A chunk holds the counts of 64 consecutive buckets.
type chunk [chunkSize]atomic.Uint64

type chunkSlot struct {
	idx int32 // the chunk's first key, shifted right by chunkBits
	c   *chunk
}

// chunkTable holds the chunks of one sign of a native state. It's never
// changed once published: adding a chunk publishes a new table.
type chunkTable struct {
	// slots is an open-addressing table, indexed by the chunk index, at
	// least twice as large as the chunks, so probes end at an empty slot.
	slots []chunkSlot
	// sorted holds the chunks sorted by index, for scrapes.
	sorted []chunkSlot
}

// find returns the chunk with the index idx, or nil.
func (t *chunkTable) find(idx int32) *chunk {
	mask := uint32(len(t.slots) - 1)
	for i := uint32(idx) & mask; ; i = (i + 1) & mask {
		switch sl := &t.slots[i]; {
		case sl.c == nil:
			return nil
		case sl.idx == idx:
			return sl.c
		}
	}
}

// with returns a table with the chunks of t, which may be nil, and c.
func (t *chunkTable) with(idx int32, c *chunk) *chunkTable {
	var sorted []chunkSlot
	if t != nil {
		sorted = t.sorted
	}
	i, _ := slices.BinarySearchFunc(sorted, idx, func(sl chunkSlot, idx int32) int {
		return cmp.Compare(sl.idx, idx)
	})
	nt := &chunkTable{sorted: make([]chunkSlot, 0, len(sorted)+1)}
	nt.sorted = append(nt.sorted, sorted[:i]...)
	nt.sorted = append(nt.sorted, chunkSlot{idx, c})
	nt.sorted = append(nt.sorted, sorted[i:]...)
	nt.fill()
	return nt
}

// fill fills the slots of t with its sorted chunks.
func (t *chunkTable) fill() {
	size := 4
	for size < 2*len(t.sorted) {
		size *= 2
	}
	t.slots = make([]chunkSlot, size)
	mask := uint32(size - 1)
	for _, sl := range t.sorted {
		i := uint32(sl.idx) & mask
		for t.slots[i].c != nil {
			i = (i + 1) & mask
		}
		t.slots[i] = sl
	}
}

// clear zeroes the chunks of t, which nothing adds to, and returns a table
// of those that counted something, or nil if none did: it drops the
// others, where observations likely won't land again. It returns t if
// every chunk counted something, so it allocates only if it drops one.
func (t *chunkTable) clear() *chunkTable {
	var kept []chunkSlot
	for i, sl := range t.sorted {
		used := false
		for j := range sl.c {
			if sl.c[j].Load() != 0 {
				sl.c[j].Store(0)
				used = true
			}
		}
		switch {
		case !used && kept == nil:
			kept = append(make([]chunkSlot, 0, len(t.sorted)-1), t.sorted[:i]...)
		case used && kept != nil:
			kept = append(kept, sl)
		}
	}
	switch {
	case kept == nil:
		return t
	case len(kept) == 0:
		return nil
	}
	nt := &chunkTable{sorted: kept}
	nt.fill()
	return nt
}

// nativeState holds the native buckets of a series at one schema. A
// series has two, the hot one observations add to, and a cold one, empty,
// that halving the resolution switches to.
type nativeState struct {
	schema atomic.Int32
	// n counts the buckets with observations, of both signs.
	n atomic.Int32
	// tables holds the positive buckets, then the negative ones.
	tables [2]atomic.Pointer[chunkTable]
}

// nativeBuckets holds the native buckets of a histogram series, with the
// fields every series with extra has: the extra field of the series points
// to its seriesExtra, which points to its extraMore, which points back to
// it.
// Its counts of observations, of the zero bucket and of NaN are in each
// stripe of the series' cells (see nativeWords).
type nativeBuckets struct {
	seriesExtra
	extraMore
	// mu serializes halving the resolution and scrapes, which read the
	// buckets, and guards which state is hot. In a family with
	// WithNativeReset, resets hold it too, and so does every reader of the
	// series' counts and of its created time, which a reset changes, so it
	// sees all of them from one period.
	mu sync.Mutex
	// allocMu serializes the creation of chunks. Halving the resolution
	// doesn't hold it while it waits for observations.
	allocMu sync.Mutex
	// states holds the hot state and the cold one (see series.hotState).
	states [2]nativeState
}

func newNativeBuckets(schema int8) *nativeBuckets {
	n := new(nativeBuckets)
	n.more = &n.extraMore
	n.nat = n
	n.states[0].schema.Store(int32(schema))
	return n
}

// nat returns the native buckets of a histogram series whose family has
// them.
func (s *series) nat() *nativeBuckets {
	return s.extra.more.nat
}

// hotState returns the index of the hot native state of s: the top bit of
// the started word of its first stripe, which halving the resolution and
// resets flip in every stripe under the native mutex. The caller holds the
// native mutex.
func (s *series) hotState() int {
	return int(s.cells[len(s.fam.bounds)+2+nativeStarted].Load() >> 63)
}

// add adds k to the bucket key, negative if neg is set, and reports
// whether the bucket was empty. It creates the bucket's chunk if needed.
func (st *nativeState) add(n *nativeBuckets, neg bool, key int32, k uint64) bool {
	t := &st.tables[0]
	if neg {
		t = &st.tables[1]
	}
	idx := key >> chunkBits
	var c *chunk
	if tb := t.Load(); tb != nil {
		c = tb.find(idx)
	}
	if c == nil {
		c = n.newChunk(t, idx)
	}
	if c[key&(chunkSize-1)].Add(k) != k {
		return false
	}
	st.n.Add(1)
	return true
}

// newChunk returns the chunk idx of the table t, creating it if needed.
func (n *nativeBuckets) newChunk(t *atomic.Pointer[chunkTable], idx int32) *chunk {
	n.allocMu.Lock()
	defer n.allocMu.Unlock()
	tb := t.Load()
	if tb != nil {
		if c := tb.find(idx); c != nil {
			return c
		}
	}
	c := new(chunk)
	t.Store(tb.with(idx, c))
	return c
}

// observeNative is Observe for a histogram with native buckets, c the
// cells of the stripe it picked, and returns the classic bucket of v. An
// observation is counted in its native bucket, or as zero or NaN, before
// its classic bucket, so a scrape that reads them in the opposite order
// sees in the native counts every observation it saw in the classic ones
// (see readNative). Other values are added to the sum last, and NaN first.
//
// An observation adds to the hot state: the started word's top bit says
// which. Halving the resolution flips it, then waits for the observations
// that started before to be done, so none of them is lost or counted
// twice.
func (s *series) observeNative(c []atomic.Uint64, v float64) int {
	f := s.fam
	nb := len(f.bounds)
	w := c[nb+2 : nb+2+nativeWords]
	if a := math.Abs(v); a > nativeZeroThreshold {
		n := s.nat()
		hot := w[nativeStarted].Add(1) >> 63
		st := &n.states[hot]
		newBucket := st.add(n, v < 0, nativeKey(a, st.schema.Load()), 1)
		w[nativeDone+hot].Add(1)
		// A scrape halves the resolution too, so a busy lock skips it.
		if newBucket && st.n.Load() > int32(f.nativeMax) && n.mu.TryLock() {
			s.reduce(true)
			n.mu.Unlock()
		}
	} else if math.IsNaN(v) {
		// NaN is in no native bucket, so it makes the sum NaN before it's
		// counted: a scrape that counts it sees the NaN sum, which
		// Prometheus requires of a count above the buckets' total.
		addFloat(&c[nb+1], v)
		w[nativeNaN].Add(1)
		c[nb].Add(1)
		s.touch()
		return nb
	} else {
		w[nativeZero].Add(1)
	}
	i := bucket(f.bounds, v)
	c[i].Add(1)
	addFloat(&c[nb+1], v)
	s.touch()
	return i
}

// observeReset is observeNative for a family with WithNativeReset, whose
// resets clear the classic buckets and the sum too. Observe calls one or
// the other, so families without resets don't check for them. Every
// observation counts itself started, and done once it counted its classic
// bucket and sum too, so a reset can wait for all of it. One that starts
// while a reset runs, which the closed bit of the started word says,
// counts itself done and nothing else: it's lost, as if it had been
// counted before the reset. One that resets s, which the reset clears with
// the others, is recorded again after it, under the native mutex, so the
// new period starts with it, as in the Prometheus Go client.
func (s *series) observeReset(c []atomic.Uint64, v float64) int {
	f := s.fam
	nb := len(f.bounds)
	w := c[nb+2 : nb+2+nativeWords]
	i := bucket(f.bounds, v)
	started := w[nativeStarted].Add(1)
	hot := started >> 63
	if started&closedBit != 0 {
		w[nativeDone+hot].Add(1)
		s.touch()
		return i
	}
	n := s.nat()
	st := &n.states[hot]
	newBucket := false
	if a := math.Abs(v); a > nativeZeroThreshold {
		newBucket = st.add(n, v < 0, nativeKey(a, st.schema.Load()), 1)
	} else if math.IsNaN(v) {
		// As in observeNative.
		addFloat(&c[nb+1], v)
		w[nativeNaN].Add(1)
		c[i].Add(1)
		w[nativeDone+hot].Add(1)
		s.touch()
		return i
	} else {
		w[nativeZero].Add(1)
	}
	c[i].Add(1)
	addFloat(&c[nb+1], v)
	w[nativeDone+hot].Add(1)
	if newBucket && st.n.Load() > int32(f.nativeMax) && n.mu.TryLock() {
		if s.reduce(true) {
			s.observeReset(c, v)
		}
		n.mu.Unlock()
	}
	s.touch()
	return i
}

// reduce halves the resolution of the native buckets of s, merging them in
// pairs, until they're no more than the family's max, or the schema is
// -4. In a family with WithNativeReset, s is due a reset instead once it
// started at least the family's reset duration ago: reduce resets it if
// reset is set, and reports whether it's due. The caller holds the native
// mutex.
//
// Observations don't wait. reduce gives the cold state the lower schema,
// then flips the hot index of each stripe, so observations that start
// after the flip go to the cold state, and waits for those that started
// before to be done. The old state is then quiet: its buckets are added to
// the new one at the new schema and dropped.
func (s *series) reduce(reset bool) bool {
	f := s.fam
	n := s.nat()
	off := len(f.bounds) + 2
	for {
		hot := s.hotState()
		old := &n.states[hot]
		schema := old.schema.Load()
		if old.n.Load() <= int32(f.nativeMax) {
			return false
		}
		if f.nativeReset > 0 {
			if now := f.reg.now(); now-s.created >= int64(f.nativeReset) {
				if reset {
					s.reset(now)
				}
				return true
			}
		}
		if schema <= minSchema {
			return false
		}
		next := 1 - hot
		st := &n.states[next]
		st.schema.Store(schema - 1)
		for i := off; i < len(s.cells); i += f.histStride {
			w := s.cells[i : i+nativeWords]
			started := w[nativeStarted].Add(hotBit) &^ hotBit
			for w[nativeDone+hot].Load() != started {
				runtime.Gosched()
			}
			// The cold state's done count is 0 until the next flip.
			w[nativeDone+next].Add(started)
			w[nativeDone+hot].Store(0)
		}
		for sign := range old.tables {
			if t := old.tables[sign].Load(); t != nil {
				for _, sl := range t.sorted {
					first := sl.idx << chunkBits
					for j := range sl.c {
						if k := sl.c[j].Load(); k != 0 {
							st.add(n, sign == 1, (first+int32(j)+1)>>1, k)
						}
					}
				}
			}
			old.tables[sign].Store(nil)
		}
		old.n.Store(0)
	}
}

// reset starts the counts of s, a series of a family with WithNativeReset,
// again from zero at the family's schema, with now as its created time.
// The caller holds the native mutex, as every reader of the counts and the
// created time does.
//
// Observations don't wait. As reduce does, reset flips the hot index of
// each stripe and waits for the observations that started before to be
// done, but it sets the closed bit of the started word with it, so those
// that start after are dropped, counting themselves done in the cold
// state, and the wait has a fixed end however busy the series is. Nothing
// counts then: it clears every count, gives the cold state the family's
// schema and the chunks of the old one that counted something, cleared,
// and clears the closed bits. An observation that started before is
// counted before the reset, one that started after the closed bit was
// cleared after it, and one in between in neither. The observation that
// took s past its cap, if one did, is recorded again after (see
// observeReset).
func (s *series) reset(now int64) {
	f := s.fam
	n := s.nat()
	nb := len(f.bounds)
	hot := s.hotState()
	next := 1 - hot
	for i := nb + 2; i < len(s.cells); i += f.histStride {
		w := s.cells[i : i+nativeWords]
		started := w[nativeStarted].Add(hotBit|closedBit) &^ (hotBit | closedBit)
		for w[nativeDone+hot].Load() != started {
			runtime.Gosched()
		}
		// The cold state's done count is 0 until the next flip.
		w[nativeDone+next].Add(started)
		w[nativeDone+hot].Store(0)
	}
	for i := 0; i < len(s.cells); i += f.histStride {
		c := s.cells[i : i+nb+2+nativeWords]
		for j := range nb + 2 {
			c[j].Store(0)
		}
		c[nb+2+nativeZero].Store(0)
		c[nb+2+nativeNaN].Store(0)
	}
	// The chunks of another schema cover other values.
	old, st := &n.states[hot], &n.states[next]
	same := old.schema.Load() == int32(f.nativeSchema)
	for sign := range old.tables {
		if t := old.tables[sign].Load(); t != nil && same {
			st.tables[sign].Store(t.clear())
		} else {
			st.tables[sign].Store(nil)
		}
		old.tables[sign].Store(nil)
	}
	st.schema.Store(int32(f.nativeSchema))
	st.n.Store(0)
	old.n.Store(0)
	s.created = now
	for i := nb + 2; i < len(s.cells); i += f.histStride {
		s.cells[i+nativeStarted].And(^uint64(closedBit))
	}
}

// lockReset locks the native mutex of s if its family has WithNativeReset,
// so the caller reads its counts and created time from one period, and
// returns the native buckets to unlock, or nil.
func (s *series) lockReset() *nativeBuckets {
	if s.fam.nativeReset == 0 {
		return nil
	}
	n := s.nat()
	n.mu.Lock()
	return n
}

// readNative reads the values of s, a histogram with native buckets, into
// ls, under the native mutex, so no reset comes between them: its created
// time, classic buckets, native buckets and sum. Observations go on while
// it reads, so Count is what it read of the native buckets: the NaN
// observations, the zero bucket and the buckets, so they always add up. It
// reads them in that order, after the classic buckets and before the sum
// (see observeNative).
//
// If an observation couldn't halve the resolution, readNative halves it
// before it reads, so what it reads stays within the cap. If s is due a
// reset (see WithNativeReset), it resets s after it reads instead, so the
// scrape exports what s counted before the reset.
func (s *series) readNative(ls *link.Series) {
	f := s.fam
	n := s.nat()
	off := len(f.bounds) + 2
	n.mu.Lock()
	defer n.mu.Unlock()
	resetDue := s.reduce(false)
	ls.Created = time.Duration(s.created)
	ls.Counts = s.appendCounts(ls.Counts[:0])
	var count, zero uint64
	for i := off; i < len(s.cells); i += f.histStride {
		count += s.cells[i+nativeNaN].Load()
	}
	for i := off; i < len(s.cells); i += f.histStride {
		zero += s.cells[i+nativeZero].Load()
	}
	st := &n.states[s.hotState()]
	ls.Schema = st.schema.Load()
	ls.ZeroThreshold = nativeZeroThreshold
	ls.ZeroCount = zero
	count += zero
	ls.Positive, count = appendBuckets(ls.Positive[:0], st.tables[0].Load(), count)
	ls.Negative, count = appendBuckets(ls.Negative[:0], st.tables[1].Load(), count)
	ls.Count = count
	ls.Sum = s.histSum()
	if resetDue {
		s.reset(f.reg.now())
	}
}

// appendBuckets appends the buckets of t with observations, and returns
// them and count plus their counts.
func appendBuckets(bs []link.Bucket, t *chunkTable, count uint64) ([]link.Bucket, uint64) {
	if t == nil {
		return bs, count
	}
	for _, sl := range t.sorted {
		first := sl.idx << chunkBits
		for j := range sl.c {
			if k := sl.c[j].Load(); k != 0 {
				bs = append(bs, link.Bucket{Key: first + int32(j), Count: k})
				count += k
			}
		}
	}
	return bs, count
}

// maxSpanGap is the most empty native buckets a span covers between two
// buckets with observations. As in the Prometheus Go client, a gap of one
// or two empty buckets is cheaper as buckets with a count of 0 than as
// another span.
const maxSpanGap = 2

// nativeSpans returns the spans of the native buckets bs, sorted by key, as
// Prometheus' formats write them: the offset of each span, the key of its
// first bucket for the first span and its distance from the end of the
// previous span for the others, and its length, which counts the empty
// buckets of the gaps of up to maxSpanGap it covers. spanCounts returns
// the counts the spans cover.
func nativeSpans(bs []link.Bucket) iter.Seq2[int32, uint32] {
	return func(yield func(int32, uint32) bool) {
		var next int32
		for i := 0; i < len(bs); {
			j := i + 1
			for j < len(bs) && bs[j].Key-bs[j-1].Key-1 <= maxSpanGap {
				j++
			}
			if !yield(bs[i].Key-next, uint32(bs[j-1].Key-bs[i].Key)+1) {
				return
			}
			next = bs[j-1].Key + 1
			i = j
		}
	}
}

// spanCounts returns the counts of the native buckets bs, sorted by key,
// with a count of 0 for each empty bucket their spans cover (see
// nativeSpans).
func spanCounts(bs []link.Bucket) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		for i, bk := range bs {
			if i > 0 {
				if gap := bk.Key - bs[i-1].Key - 1; gap <= maxSpanGap {
					for range gap {
						if !yield(0) {
							return
						}
					}
				}
			}
			if !yield(bk.Count) {
				return
			}
		}
	}
}
