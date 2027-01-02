// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package diff

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/novabyte/notch"
)

// protoAccept asks Registry.Handler for the Prometheus protobuf format.
const (
	protoAccept = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited"
	om1Accept   = "application/openmetrics-text;version=1.0.0"
	om2Accept   = "application/openmetrics-text;version=2.0.0"
)

// A failure is a difference between the libraries.
type failure struct {
	where string // the step it was found at
	what  string
	// The normalized outputs that differ, if it's a scrape's.
	wantName, gotName string
	want, got         string
}

// run applies p to a notch registry and to a client_golang registry, and
// compares their scrapes at each check and at the end. A panic in either
// library is a failure too. It counts the cases it reaches in tl, which
// may be nil.
func run(p *program, tl tally) (fl *failure) {
	where := "registration"
	defer func() {
		if r := recover(); r != nil {
			fl = &failure{where: where, what: fmt.Sprintf("panic: %v", r)}
		}
	}()
	p.count(tl)
	n, err := newNotchSide(p)
	if err != nil {
		return &failure{where: where, what: "notch: " + err.Error()}
	}
	c, err := newClientSide(p)
	if err != nil {
		return &failure{where: where, what: "client_golang: " + err.Error()}
	}
	// The label values with a handle in the sides' caches, and whether a
	// Delete or Reset left it stale.
	stale := map[string]bool{}
	for i := range p.ops {
		o := &p.ops[i]
		where = fmt.Sprintf("op %d, %s", i, o.String(p))
		if o.kind == opCheck {
			if fl := compare(p, n, c, tl, false); fl != nil {
				fl.where = where
				return fl
			}
			continue
		}
		nd := n.apply(p, o)
		cd := c.apply(p, o)
		if nd != cd {
			return &failure{where: where, what: fmt.Sprintf("Delete returned %v in notch, %v in client_golang", nd, cd)}
		}
		if !p.fams[o.fam].vec() {
			continue
		}
		key := cacheKey(o)
		switch {
		case o.kind == opDelete && nd:
			tl.add("Delete of a series")
			if _, ok := stale[key]; ok {
				stale[key] = true
			}
		case o.kind == opDelete:
			tl.add("Delete of no series")
		case o.kind == opReset:
			prefix := cacheKey(&op{fam: o.fam, inst: o.inst})
			for k := range stale {
				if strings.HasPrefix(k, prefix) {
					stale[k] = true
				}
			}
		default:
			// As the sides do, an update takes the cached handle, or looks
			// one up and caches it.
			if s, ok := stale[key]; ok && o.cached {
				if s {
					tl.add("update through a stale handle")
				}
			} else {
				stale[key] = false
			}
		}
	}
	where = "final check"
	if fl := compare(p, n, c, tl, false); fl != nil {
		fl.where = where
		return fl
	}
	return nil
}

// runWithOM2 is run plus OpenMetrics 2.0 decoding on the final check.
func runWithOM2(p *program) (fl *failure) {
	n, err := newNotchSide(p)
	if err != nil {
		return &failure{where: "registration", what: "notch: " + err.Error()}
	}
	c, err := newClientSide(p)
	if err != nil {
		return &failure{where: "registration", what: "client_golang: " + err.Error()}
	}
	for i := range p.ops {
		o := &p.ops[i]
		if o.kind == opCheck {
			continue
		}
		n.apply(p, o)
		c.apply(p, o)
	}
	return compare(p, n, c, nil, true)
}

// compare scrapes both registries and compares the normalized families:
// client_golang's with notch's in the protobuf format, then, without what
// the text format can't carry, with notch's in the text format, and on
// final checks with notch's OpenMetrics 2.0 format decoded via expfmt.
func compare(p *program, n *notchSide, c *clientSide, tl tally, checkOM2 bool) *failure {
	gathered, err := c.reg.Gather()
	if err != nil {
		return &failure{what: "client_golang: Gather: " + err.Error()}
	}
	if tl != nil {
		tl.add("check")
		names := map[string]bool{}
		for _, mf := range gathered {
			names[mf.GetName()] = true
		}
		for i := range p.fams {
			if !names[p.fams[i].fullName()] {
				tl.add("check of a family without series")
			}
		}
	}
	want := render(gathered)
	pb, err := n.scrapeProto()
	if err != nil {
		return &failure{what: "notch protobuf scrape: " + err.Error()}
	}
	if got := render(pb); got != want {
		return &failure{
			what:     "notch's protobuf scrape differs from client_golang's Gather",
			wantName: "client_golang Gather", gotName: "notch protobuf",
			want: want, got: got,
		}
	}
	text, err := n.scrapeText()
	if err != nil {
		return &failure{what: "notch text scrape: " + err.Error()}
	}
	want = render(textView(gathered))
	if got := render(text); got != want {
		return &failure{
			what:     "notch's text scrape differs from client_golang's Gather, without what the text format can't carry",
			wantName: "client_golang Gather, as text", gotName: "notch text",
			want: want, got: got,
		}
	}
	if checkOM2 {
		om2, err := n.scrapeOpenMetrics2()
		if err != nil {
			return &failure{what: "notch OpenMetrics 2.0 scrape: " + err.Error()}
		}
		want = render(om2View(gathered))
		if got := render(om2); got != want {
			return &failure{
				what:     "notch's OpenMetrics 2.0 scrape differs from client_golang's Gather",
				wantName: "client_golang Gather, as OM2", gotName: "notch OpenMetrics 2.0",
				want: want, got: got,
			}
		}
	}
	return nil
}

// cacheKey identifies the series of o's label values in its family's
// instance. Valid UTF-8 has no 0xff byte.
func cacheKey(o *op) string {
	return strconv.Itoa(o.fam) + "/" + strconv.Itoa(o.inst) + "\xff" + strings.Join(o.values, "\xff")
}

type notchSide struct {
	reg     *notch.Registry
	handler http.Handler
	metrics [][]any // by family and instance: a handle, or a Vec
	cache   map[string]any
}

func newNotchSide(p *program) (*notchSide, error) {
	reg := notch.NewRegistry(notch.WithDefaultMaxSeries(0))
	n := &notchSide{
		reg:     reg,
		handler: reg.Handler(notch.WithFormats(notch.FormatText, notch.FormatOpenMetrics, notch.FormatProtobuf, notch.FormatOpenMetrics2)),
		cache:   map[string]any{},
	}
	for fi := range p.fams {
		f := &p.fams[fi]
		var row []any
		for _, cv := range f.instances {
			s := reg.Scope().Sub(f.namespace).Sub(f.subsystem)
			if len(cv) > 0 {
				labels := notch.Labels{}
				for i, name := range f.constNames {
					labels[name] = cv[i]
				}
				if f.splitTags {
					first := f.constNames[0]
					labels[first] = "overridden"
					s = s.Tagged(labels)
					labels = notch.Labels{first: cv[0]}
				}
				s = s.Tagged(labels)
			}
			var opts []notch.Option
			switch {
			case f.stripes == 0:
				opts = append(opts, notch.WithAutoStripes())
			case f.stripes == 1:
				opts = append(opts, notch.WithoutStripes())
			case f.stripes >= 2:
				opts = append(opts, notch.WithStripes(f.stripes))
			}
			if f.native {
				opts = append(opts, notch.WithNativeMaxBuckets(nativeMax))
				if f.notchFactor > 0 {
					opts = append(opts, notch.WithNativeBucketFactor(f.notchFactor))
				}
			}
			m, err := newNotchMetric(s, f, opts)
			if err != nil {
				return nil, fmt.Errorf("registering %q: %w", f.fullName(), err)
			}
			row = append(row, m)
		}
		n.metrics = append(n.metrics, row)
	}
	return n, nil
}

func newNotchMetric(s *notch.Scope, f *family, opts []notch.Option) (any, error) {
	switch {
	case f.kind == kindCounter && f.vec():
		return s.CounterVec(f.name, f.help, f.labelNames, opts...)
	case f.kind == kindCounter:
		return s.Counter(f.name, f.help, opts...)
	case f.kind == kindFloatCounter && f.vec():
		return s.FloatCounterVec(f.name, f.help, f.labelNames, opts...)
	case f.kind == kindFloatCounter:
		return s.FloatCounter(f.name, f.help, opts...)
	case f.kind == kindGauge && f.vec():
		return s.GaugeVec(f.name, f.help, f.labelNames, opts...)
	case f.kind == kindGauge:
		return s.Gauge(f.name, f.help, opts...)
	case f.kind == kindIntGauge && f.vec():
		return s.IntGaugeVec(f.name, f.help, f.labelNames, opts...)
	case f.kind == kindIntGauge:
		return s.IntGauge(f.name, f.help, opts...)
	case f.vec():
		return s.HistogramVec(f.name, f.help, f.labelNames, f.bounds, opts...)
	}
	return s.Histogram(f.name, f.help, f.bounds, opts...)
}

// apply applies o, and returns what Delete returned.
func (n *notchSide) apply(p *program, o *op) bool {
	m := n.metrics[o.fam][o.inst]
	switch o.kind {
	case opDelete:
		switch v := m.(type) {
		case *notch.CounterVec:
			return v.Delete(o.values...)
		case *notch.FloatCounterVec:
			return v.Delete(o.values...)
		case *notch.GaugeVec:
			return v.Delete(o.values...)
		case *notch.IntGaugeVec:
			return v.Delete(o.values...)
		case *notch.HistogramVec:
			return v.Delete(o.values...)
		}
		panic("diff: Delete of a family without variable labels")
	case opReset:
		switch v := m.(type) {
		case *notch.CounterVec:
			v.Reset()
		case *notch.FloatCounterVec:
			v.Reset()
		case *notch.GaugeVec:
			v.Reset()
		case *notch.IntGaugeVec:
			v.Reset()
		case *notch.HistogramVec:
			v.Reset()
		default:
			panic("diff: Reset of a family without variable labels")
		}
		return false
	}
	if p.fams[o.fam].vec() {
		key := cacheKey(o)
		if h, ok := n.cache[key]; ok && o.cached {
			m = h
		} else {
			switch v := m.(type) {
			case *notch.CounterVec:
				m = v.With(o.values...)
			case *notch.FloatCounterVec:
				m = v.With(o.values...)
			case *notch.GaugeVec:
				m = v.With(o.values...)
			case *notch.IntGaugeVec:
				m = v.With(o.values...)
			case *notch.HistogramVec:
				m = v.With(o.values...)
			}
			n.cache[key] = m
		}
	}
	switch h := m.(type) {
	case *notch.Counter:
		if o.kind == opInc {
			h.Inc()
		} else {
			h.Add(uint64(o.n))
		}
	case *notch.FloatCounter:
		h.Add(o.v)
	case *notch.Gauge:
		switch o.kind {
		case opSet:
			h.Set(o.v)
		case opAdd:
			h.Add(o.v)
		case opSub:
			h.Sub(o.v)
		case opInc:
			h.Inc()
		case opDec:
			h.Dec()
		}
	case *notch.IntGauge:
		switch o.kind {
		case opSet:
			h.Set(o.n)
		case opAdd:
			h.Add(o.n)
		case opSub:
			h.Sub(o.n)
		case opInc:
			h.Inc()
		case opDec:
			h.Dec()
		}
	case *notch.Histogram:
		h.Observe(o.v)
	default:
		panic(fmt.Sprintf("diff: no handle for %s", o.String(p)))
	}
	return false
}

func (n *notchSide) scrapeText() ([]*dto.MetricFamily, error) {
	b := n.reg.AppendText(nil)
	parser := expfmt.NewTextParser(model.LegacyValidation)
	byName, err := parser.TextToMetricFamilies(bytes.NewReader(b))
	if err != nil {
		return nil, fmt.Errorf("%w in:\n%s", err, b)
	}
	fams := make([]*dto.MetricFamily, 0, len(byName))
	for _, mf := range byName {
		fams = append(fams, mf)
	}
	return fams, nil
}

func (n *notchSide) scrapeOpenMetrics1() ([]*dto.MetricFamily, error) {
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", om1Accept)
	rec := httptest.NewRecorder()
	n.handler.ServeHTTP(rec, req)
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %s", res.Status)
	}
	format := expfmt.ResponseFormat(res.Header)
	if format.FormatType() != expfmt.TypeOpenMetrics || format.Version() != "1.0.0" {
		return nil, fmt.Errorf("Content-Type %q", res.Header.Get("Content-Type"))
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	dec := expfmt.NewDecoder(bytes.NewReader(body), format)
	var fams []*dto.MetricFamily
	for {
		mf := &dto.MetricFamily{}
		if err := dec.Decode(mf); errors.Is(err, io.EOF) {
			return fams, nil
		} else if err != nil {
			return nil, fmt.Errorf("%w in:\n%s", err, body)
		}
		fams = append(fams, mf)
	}
}

func (n *notchSide) scrapeOpenMetrics2() ([]*dto.MetricFamily, error) {
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", om2Accept)
	rec := httptest.NewRecorder()
	n.handler.ServeHTTP(rec, req)
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %s", res.Status)
	}
	format := expfmt.ResponseFormat(res.Header)
	if format.FormatType() != expfmt.TypeOpenMetrics || format.Version() != "2.0.0" {
		return nil, fmt.Errorf("Content-Type %q", res.Header.Get("Content-Type"))
	}
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	dec := expfmt.NewDecoder(bytes.NewReader(body), format)
	var fams []*dto.MetricFamily
	for {
		mf := &dto.MetricFamily{}
		if err := dec.Decode(mf); errors.Is(err, io.EOF) {
			return fams, nil
		} else if err != nil {
			return nil, fmt.Errorf("%w in:\n%s", err, body)
		}
		fams = append(fams, mf)
	}
}

func (n *notchSide) scrapeProto() ([]*dto.MetricFamily, error) {
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", protoAccept)
	rec := httptest.NewRecorder()
	n.handler.ServeHTTP(rec, req)
	res := rec.Result()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %s", res.Status)
	}
	format := expfmt.ResponseFormat(res.Header)
	if format.FormatType() != expfmt.TypeProtoDelim {
		return nil, fmt.Errorf("Content-Type %q", res.Header.Get("Content-Type"))
	}
	dec := expfmt.NewDecoder(res.Body, format)
	var fams []*dto.MetricFamily
	for {
		mf := &dto.MetricFamily{}
		if err := dec.Decode(mf); errors.Is(err, io.EOF) {
			return fams, nil
		} else if err != nil {
			return nil, err
		}
		fams = append(fams, mf)
	}
}

type clientSide struct {
	reg     *prometheus.Registry
	metrics [][]any
	cache   map[string]any
}

func newClientSide(p *program) (*clientSide, error) {
	c := &clientSide{reg: prometheus.NewPedanticRegistry(), cache: map[string]any{}}
	for fi := range p.fams {
		f := &p.fams[fi]
		var row []any
		for _, cv := range f.instances {
			var labels prometheus.Labels
			if len(cv) > 0 {
				labels = prometheus.Labels{}
				for i, name := range f.constNames {
					labels[name] = cv[i]
				}
			}
			m := newClientMetric(f, labels)
			if err := c.reg.Register(m); err != nil {
				return nil, fmt.Errorf("registering %q: %w", f.fullName(), err)
			}
			row = append(row, m)
		}
		c.metrics = append(c.metrics, row)
	}
	return c, nil
}

func newClientMetric(f *family, labels prometheus.Labels) prometheus.Collector {
	switch f.kind {
	case kindCounter, kindFloatCounter:
		opts := prometheus.CounterOpts{Namespace: f.namespace, Subsystem: f.subsystem, Name: f.name, Help: f.help, ConstLabels: labels}
		if f.vec() {
			return prometheus.NewCounterVec(opts, f.labelNames)
		}
		return prometheus.NewCounter(opts)
	case kindGauge, kindIntGauge:
		opts := prometheus.GaugeOpts{Namespace: f.namespace, Subsystem: f.subsystem, Name: f.name, Help: f.help, ConstLabels: labels}
		if f.vec() {
			return prometheus.NewGaugeVec(opts, f.labelNames)
		}
		return prometheus.NewGauge(opts)
	}
	opts := prometheus.HistogramOpts{
		Namespace: f.namespace, Subsystem: f.subsystem, Name: f.name, Help: f.help, ConstLabels: labels,
		Buckets: f.bounds,
	}
	if f.native {
		opts.NativeHistogramBucketFactor = f.factor
		opts.NativeHistogramMaxBucketNumber = nativeMax
	}
	if f.vec() {
		return prometheus.NewHistogramVec(opts, f.labelNames)
	}
	return prometheus.NewHistogram(opts)
}

func (c *clientSide) apply(p *program, o *op) bool {
	f := &p.fams[o.fam]
	m := c.metrics[o.fam][o.inst]
	switch o.kind {
	case opDelete:
		switch v := m.(type) {
		case *prometheus.CounterVec:
			return v.DeleteLabelValues(o.values...)
		case *prometheus.GaugeVec:
			return v.DeleteLabelValues(o.values...)
		case *prometheus.HistogramVec:
			return v.DeleteLabelValues(o.values...)
		}
		panic("diff: Delete of a family without variable labels")
	case opReset:
		switch v := m.(type) {
		case *prometheus.CounterVec:
			v.Reset()
		case *prometheus.GaugeVec:
			v.Reset()
		case *prometheus.HistogramVec:
			v.Reset()
		default:
			panic("diff: Reset of a family without variable labels")
		}
		return false
	}
	if f.vec() {
		key := cacheKey(o)
		if h, ok := c.cache[key]; ok && o.cached {
			m = h
		} else {
			switch v := m.(type) {
			case *prometheus.CounterVec:
				m = v.WithLabelValues(o.values...)
			case *prometheus.GaugeVec:
				m = v.WithLabelValues(o.values...)
			case *prometheus.HistogramVec:
				m = v.WithLabelValues(o.values...)
			}
			c.cache[key] = m
		}
	}
	// A client_golang Gauge is a Counter too, so this goes by the kind.
	switch f.kind {
	case kindCounter:
		if o.kind == opInc {
			m.(prometheus.Counter).Inc()
		} else {
			m.(prometheus.Counter).Add(float64(o.n))
		}
	case kindFloatCounter:
		if math.IsNaN(o.v) || math.IsInf(o.v, 1) {
			// Exception floatCounterNonFinite: notch ignores NaN and +Inf increments.
			return false
		}
		m.(prometheus.Counter).Add(o.v)
	case kindGauge, kindIntGauge:
		g := m.(prometheus.Gauge)
		v := o.v
		if f.kind == kindIntGauge {
			v = float64(o.n)
		}
		switch o.kind {
		case opSet:
			g.Set(v)
		case opAdd:
			g.Add(v)
		case opSub:
			g.Sub(v)
		case opInc:
			g.Inc()
		case opDec:
			g.Dec()
		}
	case kindHistogram:
		m.(prometheus.Observer).Observe(o.v)
	}
	return false
}
