// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package notch

import (
	"context"
	"fmt"
	"hash/maphash"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/novabyte/notch/internal/link"
)

// A Registry holds metric families and writes them in the Prometheus text
// format. Metrics are created on its root Scope, which Scope returns, and
// on the scopes derived from it; the Registry itself only serves and
// writes them. There's no default registry: create one and pass a scope of
// it to the code that records metrics. A Registry must come from
// NewRegistry: the zero Registry panics when it's used.
//
// A Registry is safe for concurrent use and must not be copied after
// creation; retain and pass the returned pointer.
type Registry struct {
	root *Scope

	seed maphash.Seed
	registryOptions
	// discard is set on the registries of NewDiscard, whose scrapes are
	// empty.
	discard bool
	// now returns monotonic nanoseconds, so a step of the wall clock
	// doesn't expire series. Tests replace it.
	now func() int64
	// startTime is the time.Time captured when the registry was created,
	// used for single-read wall/monotonic resync when realWall is true.
	startTime time.Time
	realWall  bool
	// wallNow, if non-nil, overrides wall-clock Unix nanoseconds in tests.
	wallNow func() int64
	// startUnixNano is the wall clock time when now was 0, in nanoseconds
	// since the epoch. wallOffset adjusts it if wallNow drifts from
	// startUnixNano+now.
	startUnixNano int64
	wallOffset    atomic.Int64
	// sweepChunk and sweepFloor replace the constants of the same names
	// for the registry's families unless they're 0. Tests lower them, so
	// sweeps release a family's lock and creations sweep more often.
	sweepChunk int
	sweepFloor int64

	mu       sync.Mutex
	families map[string]*family
	reserved map[string]string // names a family's samples may use, to the family's name
	sorted   []*family         // by name
	// hooks run at the start of scrapes: OnCollect functions (collect != nil),
	// collectors' updates and vec funcs. Removing one makes a new slice, so
	// a scrape keeps running the ones it read.
	hooks []*hook
	// vecSeries holds the one series of each family's Vecs, in a registry
	// of NewDiscard (see discardSeries).
	vecSeries map[*family]*series
	// vecFuncs holds the CounterVecFuncs and GaugeVecFuncs of each family.
	vecFuncs map[*family][]*vecFunc

	// addMu serializes the registrations and removals of collectors, and
	// guards collectors, by scope key (see Scope.key).
	addMu      sync.Mutex
	collectors map[string]*collector

	// collectSlot serializes OnCollect hooks across full scrapes before
	// scrapeSlot is acquired, so slow OnCollect hooks never block
	// link.CollectNamed. Lock order is always collectSlot then scrapeSlot.
	collectSlot chan struct{}
	// scrapeSlot serializes scrapes, which reuse fams, shown, series,
	// labelBuf and the families' sorted series lists: a scrape sends to it
	// before it starts, and receives once it's done.
	scrapeSlot chan struct{}
	fams       []*family
	shown      []*series
	scalarVals []float64
	namedFams  []*family
	namedShown []*series
	// series holds the values of a series for the protobuf format.
	series link.Series
	// labelBuf holds the label pairs of a series whose label names a
	// scrape escapes (see nameSet).
	labelBuf    []byte
	maxLabelBuf int
	// sizes are the sizes of the last output in each format, which the
	// next scrape's buffer is grown to once (see grow). sizeScrapes tracks
	// the scrape sequence number when each format was last scraped so stale
	// format sizes age out of big-buffer retention.
	sizes           [numFormats]atomic.Int64
	sizeScrapes     [numFormats]atomic.Uint64
	scrapeSeq       atomic.Uint64
	bigShrinkStreak atomic.Int32
	// big keeps a buffer too large for the shared buffer pool (see
	// maxPooledBuffer) for the registry's next large scrape.
	big atomic.Pointer[[]byte]

	// Once timeScrapes is set (see link.ReadStats), scrapes count
	// themselves and the nanoseconds they take.
	timeScrapes          atomic.Bool
	scrapes, scrapeNanos atomic.Uint64
	scrapesRejected      atomic.Uint64
	callbackPanics       atomic.Uint64
	invalidSamples       atomic.Uint64
}

// A RegistryOption configures a Registry.
type RegistryOption func(*registryOptions)

type registryOptions struct {
	utf8                bool
	defaultMaxSeries    int
	maxLabelValueLength int
	onOverflow          func(family string)
	onCallbackPanic     func(family string, recovered any)
}

func (opts *registryOptions) init(options []RegistryOption) {
	opts.defaultMaxSeries = 2000
	opts.maxLabelValueLength = 1024
	for _, opt := range options {
		if opt != nil {
			opt(opts)
		}
	}
}

// WithDefaultMaxSeries sets the default limit per Vec with variable labels.
// The default is 2,000. Zero disables the limit. A negative limit panics.
// WithMaxSeries overrides this option for one family. The limit does not
// apply to scalar metrics, callback families or the collectors package.
func WithDefaultMaxSeries(n int) RegistryOption {
	if n < 0 {
		panic(fmt.Sprintf("notch: WithDefaultMaxSeries needs a non-negative limit, got %d", n))
	}
	return func(opts *registryOptions) { opts.defaultMaxSeries = n }
}

// WithMaxLabelValueLength sets the maximum length in bytes of a variable
// label value on a Vec lookup miss. Values longer than n bytes route to the
// family's "__overflow__" series and count as overflow lookups. The default
// is 1,024 bytes. Zero disables the limit. A negative limit panics.
func WithMaxLabelValueLength(n int) RegistryOption {
	if n < 0 {
		panic(fmt.Sprintf("notch: WithMaxLabelValueLength needs a non-negative limit, got %d", n))
	}
	return func(opts *registryOptions) { opts.maxLabelValueLength = n }
}

// WithOnOverflow registers fn to be called once per metric family the first
// time a lookup overflows its series cap or max label-value length. fn must
// not scrape the registry and should return quickly.
func WithOnOverflow(fn func(family string)) RegistryOption {
	return func(opts *registryOptions) { opts.onOverflow = fn }
}

// WithOnCallbackPanic registers fn to be called when a panic is recovered
// from an OnCollect, CounterFunc, GaugeFunc, CounterVecFunc, GaugeVecFunc,
// WithOnOverflow, or overload Classify callback. For OnCollect and Classify
// callbacks, family is empty. fn must not scrape the registry and should
// return quickly.
func WithOnCallbackPanic(fn func(family string, recovered any)) RegistryOption {
	return func(opts *registryOptions) { opts.onCallbackPanic = fn }
}

// NewRegistry returns an empty Registry. By default, metric and label
// names are classic Prometheus names, each Vec with variable labels has a
// soft cap of 2,000 series, and variable label values are capped at 1,024
// bytes.
func NewRegistry(opts ...RegistryOption) *Registry {
	start := time.Now()
	r := &Registry{
		seed:          maphash.MakeSeed(),
		now:           func() int64 { return int64(time.Since(start)) },
		startTime:     start,
		realWall:      true,
		startUnixNano: start.UnixNano(),
		families:      make(map[string]*family),
		reserved:      make(map[string]string),
		collectors:    make(map[string]*collector),
		collectSlot:   make(chan struct{}, 1),
		scrapeSlot:    make(chan struct{}, 1),
	}
	r.init(opts)
	r.root = &Scope{reg: r}
	return r
}

const wallDriftThreshold = int64(50 * time.Millisecond)

func (r *Registry) wallBase() int64 {
	return r.startUnixNano + r.wallOffset.Load()
}

func (r *Registry) resyncWall() {
	var want int64
	switch {
	case r.wallNow != nil:
		want = r.wallNow() - r.now()
	case r.realWall:
		t := time.Now()
		want = t.UnixNano() - int64(t.Sub(r.startTime))
	default:
		return
	}
	if drift := want - r.wallBase(); drift > wallDriftThreshold || drift < -wallDriftThreshold {
		r.wallOffset.Store(want - r.startUnixNano)
	}
}

func (r *Registry) reportCallbackPanic(family string, rec any) {
	r.callbackPanics.Add(1)
	if fn := r.onCallbackPanic; fn != nil {
		defer func() { _ = recover() }()
		fn(family, rec)
	}
}

// Scope returns the root scope of r, which adds no name prefix and no
// constant labels.
func (r *Registry) Scope() *Scope {
	r.mustInit()
	return r.root
}

// mustInit panics if r is the zero Registry, which isn't usable: without
// it, a scrape would wait forever for its scrape slot.
func (r *Registry) mustInit() {
	if r.scrapeSlot == nil {
		panic("notch: a Registry must be created with NewRegistry")
	}
}

// onCollect registers fn to run at the start of every full scrape, before
// any metric is read (see Scope.OnCollect).
func (r *Registry) onCollect(fn func(context.Context)) (remove func()) {
	r.mustInit()
	if fn == nil || r.discard {
		return noRemove
	}
	h := &hook{collect: fn}
	r.mu.Lock()
	r.hooks = append(r.hooks, h)
	r.mu.Unlock()
	return func() { r.removeHook(h) }
}

// A hook runs at the start of scrapes: an OnCollect function, a collector
// update, or a vec func update.
type hook struct {
	collect   func(context.Context)
	update    func()
	updateCtx func(context.Context)
	// families are the names of the families the hook fills, so that
	// link.CollectNamed runs only the updates of the families it reads.
	families []string
}

// removeHook removes the hook h, if it's there, without changing the
// slice a scrape may be running.
func (r *Registry) removeHook(h *hook) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if i := slices.Index(r.hooks, h); i >= 0 {
		r.hooks = slices.Concat(r.hooks[:i], r.hooks[i+1:])
	}
}

// noRemove is the remove function of a function OnCollect dropped.
func noRemove() {}

// register returns the families for ds, creating the missing ones. If one
// of them conflicts with a registered family or another one of ds, it
// creates none.
func (r *Registry) register(ds []*desc) ([]*family, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var added map[string]*desc
	var pending map[string]string
	for _, d := range ds {
		prev := added[d.name]
		if f := r.families[d.name]; f != nil {
			prev = &f.desc
		}
		if prev != nil {
			diff := prev.diff(d)
			if diff != "" {
				return nil, fmt.Errorf("%w: %q is already registered with %s", ErrConflict, d.name, diff)
			}
			continue
		}
		names := d.reservedNames()
		for _, n := range names {
			owner, ok := r.reserved[n]
			if !ok {
				owner, ok = pending[n]
			}
			if ok {
				return nil, fmt.Errorf("%w: %q needs the name %q, reserved by %q", ErrConflict, d.name, n, owner)
			}
		}
		if added == nil {
			added = make(map[string]*desc)
			pending = make(map[string]string)
		}
		added[d.name] = d
		for _, n := range names {
			pending[n] = d.name
		}
	}

	fams := make([]*family, len(ds))
	for i, d := range ds {
		f := r.families[d.name]
		if f == nil {
			if r.families == nil {
				// A registry of NewDiscard makes its maps here.
				r.families = make(map[string]*family)
				r.reserved = make(map[string]string)
			}
			f = newFamily(r, d)
			r.families[d.name] = f
			// The families of NewDiscard's registries stay out of scrapes.
			if !r.discard {
				j, _ := slices.BinarySearchFunc(r.sorted, d.name, func(f *family, name string) int {
					return strings.Compare(f.name, name)
				})
				r.sorted = slices.Insert(r.sorted, j, f)
			}
		}
		fams[i] = f
	}
	maps.Copy(r.reserved, pending)
	return fams, nil
}

// diff describes how o differs from d, or returns "" if they're equal.
func (d *desc) diff(o *desc) string {
	switch {
	case d.kind != o.kind:
		return "type " + d.kind.String() + ", not " + o.kind.String()
	case d.help != o.help:
		return fmt.Sprintf("help %q, not %q", d.help, o.help)
	case !slices.Equal(d.labelNames, o.labelNames):
		diff := fmt.Sprintf("label names %q, not %q", d.labelNames, o.labelNames)
		if slices.Equal(slices.Sorted(slices.Values(d.labelNames)), slices.Sorted(slices.Values(o.labelNames))) {
			diff += labelOrder
		}
		return diff
	case d.consts != o.consts:
		return fmt.Sprintf("label names %q split into %d constant and %d variable, not %d and %d", d.labelNames, d.consts, len(d.labelNames)-d.consts, o.consts, len(o.labelNames)-o.consts) + labelOrder
	case !slices.Equal(d.bounds, o.bounds):
		return fmt.Sprintf("buckets %v, not %v", d.bounds, o.bounds)
	case d.unit != o.unit:
		return fmt.Sprintf("unit %q, not %q", d.unit, o.unit)
	case d.collector != o.collector:
		if d.collector {
			return "a collector, which application metrics can't share"
		}
		return "an application metric, which a collector can't share"
	case d.noStart != o.noStart:
		return "no-start " + onOff(d.noStart) + ", not " + onOff(o.noStart)
	}
	// Stripes aren't part of a family's identity: the first registration
	// sets them.
	do, oo := d.options, o.options
	do.stripes, oo.stripes = 0, 0
	if do != oo {
		return do.diff(&oo)
	}
	return ""
}

// labelOrder explains the conflicts of label names split or ordered
// another way.
const labelOrder = " (constant labels come first, sorted, then the variable ones, so the same names split or ordered another way conflict)"

// diff describes how the options o differ from d. desc.diff has compared
// their units already, and leaves stripes out.
func (d *options) diff(o *options) string {
	switch {
	case d.maxSeries != o.maxSeries:
		return fmt.Sprintf("max series %d, not %d", d.maxSeries, o.maxSeries)
	case d.idle != o.idle:
		return fmt.Sprintf("idle timeout %v, not %v", d.idle, o.idle)
	case d.exemplars != o.exemplars:
		return "exemplars " + onOff(d.exemplars) + ", not " + onOff(o.exemplars)
	case d.hasNative != o.hasNative:
		return "native buckets " + onOff(d.hasNative) + ", not " + onOff(o.hasNative)
	case d.nativeSchema != o.nativeSchema:
		return fmt.Sprintf("native bucket schema %d, not %d", d.nativeSchema, o.nativeSchema)
	case d.nativeMax != o.nativeMax:
		return fmt.Sprintf("native max buckets %d, not %d", d.nativeMax, o.nativeMax)
	}
	return "other options"
}

func onOff(on bool) string {
	if on {
		return "on"
	}
	return "off"
}
