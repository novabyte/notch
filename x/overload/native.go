// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package overload

import (
	"math"
	"slices"

	"github.com/novabyte/notch/internal/link"
)

// addNative merges the native buckets of s into those of c, at the lower of
// their schemas.
func (o *registryReader) addNative(c *sample, s *link.Series) {
	if !c.native {
		c.native = true
		c.schema, c.zt, c.zero = s.Schema, s.ZeroThreshold, s.ZeroCount
		c.pos = append(c.pos, s.Positive...)
		c.neg = append(c.neg, s.Negative...)
		return
	}
	for c.schema > s.Schema {
		c.pos, c.neg = link.Downscale(c.pos), link.Downscale(c.neg)
		c.schema--
	}
	c.zt = max(c.zt, s.ZeroThreshold)
	c.zero += s.ZeroCount
	shift := s.Schema - c.schema
	c.pos, o.merged = mergeBuckets(o.merged[:0], c.pos, s.Positive, shift), c.pos
	c.neg, o.merged = mergeBuckets(o.merged[:0], c.neg, s.Negative, shift), c.neg
}

// nativeQuantile returns the quantile of n from the native buckets of cur,
// of the observations since the base of n. A base of a higher schema is
// merged down to cur's, which keeps its counts, and a cur of a higher schema
// is merged down to the base's to subtract it. If a count went down, which
// is a reset, the observations are all of cur's, at its schema.
func (o *observer) nativeQuantile(n *node, cur *sample) (float64, bool) {
	d := nativeBuckets{schema: cur.schema, zt: cur.zt, zero: float64(cur.zero), count: cur.count, sum: cur.sum, pos: cur.pos, neg: cur.neg}
	if b := &n.base; b.native {
		for b.schema > cur.schema {
			b.pos, b.neg = link.Downscale(b.pos), link.Downscale(b.neg)
			b.schema--
		}
		shift := cur.schema - b.schema
		o.pos = mergeBuckets(o.pos[:0], nil, cur.pos, shift)
		o.neg = mergeBuckets(o.neg[:0], nil, cur.neg, shift)
		if cur.count >= b.count && cur.zero >= b.zero && subtract(&o.pos, b.pos) && subtract(&o.neg, b.neg) {
			d = nativeBuckets{
				schema: b.schema, zt: cur.zt, zero: float64(cur.zero - b.zero),
				count: cur.count - b.count, sum: cur.sum - b.sum, pos: o.pos, neg: o.neg,
			}
		}
	}
	if d.count <= 0 || d.count < n.min {
		return 0, false
	}
	return d.quantile(n.q)
}

// nativeBuckets are the native buckets of count observations at schema:
// zero of them in the zero bucket, which spans ±zt, and the others in pos
// and neg, as in link.Series, but for NaN observations, which are in none.
type nativeBuckets struct {
	schema     int32
	zt, zero   float64
	count, sum float64
	pos, neg   []link.Bucket
}

// quantile returns the q-quantile of the observations of d as Prometheus'
// histogram_quantile does for native histograms since Prometheus 3.0. It
// finds the bucket of the rank q × count, counting from the highest bucket
// when q >= 0.5 unless the sum is NaN, then interpolates within it:
// exponentially, as if its observations were spread evenly over the
// buckets of a finer schema, or linearly in the zero bucket, whose bound
// toward a side without buckets is 0. A rank past the buckets, among NaN
// observations, has no value, where Prometheus returns NaN. A rank rankOf
// lowers to count - 1 counts from the lowest bucket, so that it lands at
// the top of the bucket of the largest observation but one, as for classic
// buckets, rather than at the bottom of the largest's.
func (d *nativeBuckets) quantile(q float64) (float64, bool) {
	total := len(d.neg) + 1 + len(d.pos)
	forward := q < 0.5 || math.IsNaN(d.sum)
	rank := q * d.count
	if r := rankOf(q, d.count); r < rank {
		forward, rank = true, r
	}
	if !forward {
		rank = (1 - q) * d.count
	}
	var seen, in float64
	at := -1
	for j := range total {
		i := j
		if !forward {
			i = total - 1 - j
		}
		c := d.bucket(i)
		if c == 0 {
			continue
		}
		seen += c
		at, in = i, c
		if seen >= rank {
			break
		}
	}
	if at < 0 {
		return 0, false
	}
	seen = min(seen, d.count)
	if seen < rank {
		return 0, false
	}
	if forward {
		rank -= seen - in
	} else {
		rank = seen - rank
	}
	f := rank / in
	nn := len(d.neg)
	w := math.Ldexp(1, -int(d.schema))
	switch {
	case at == nn:
		lo, hi := d.zeroBounds()
		return lo + (hi-lo)*f, true
	case at > nn:
		k := float64(d.pos[at-nn-1].Key)
		return math.Exp2((k - 1 + f) * w), true
	}
	k := float64(d.neg[nn-1-at].Key)
	return -math.Exp2((k - f) * w), true
}

// bucket returns the count of the bucket i in the order of their values:
// the negative buckets from the lowest value, the zero bucket, then the
// positive buckets.
func (d *nativeBuckets) bucket(i int) float64 {
	switch nn := len(d.neg); {
	case i < nn:
		return float64(d.neg[nn-1-i].Count)
	case i == nn:
		return d.zero
	}
	return float64(d.pos[i-len(d.neg)-1].Count)
}

func (d *nativeBuckets) zeroBounds() (float64, float64) {
	lo, hi := -d.zt, d.zt
	switch {
	case len(d.neg) == 0 && len(d.pos) > 0:
		lo = 0
	case len(d.pos) == 0 && len(d.neg) > 0:
		hi = 0
	}
	return lo, hi
}

// mergeBuckets appends the buckets a and b, sorted by key, to out, those of
// b merged down shift schemas first, and returns out. Each schema down maps
// the key k to ceil(k/2).
func mergeBuckets(out, a, b []link.Bucket, shift int32) []link.Bucket {
	i := 0
	for _, bk := range b {
		bk.Key = int32((int64(bk.Key) + 1<<shift - 1) >> shift)
		for i < len(a) && a[i].Key <= bk.Key {
			out = addBucket(out, a[i])
			i++
		}
		out = addBucket(out, bk)
	}
	for ; i < len(a); i++ {
		out = addBucket(out, a[i])
	}
	return out
}

func addBucket(bs []link.Bucket, b link.Bucket) []link.Bucket {
	if n := len(bs); n > 0 && bs[n-1].Key == b.Key {
		bs[n-1].Count += b.Count
		return bs
	}
	return append(bs, b)
}

// subtract subtracts the counts of base from those of the buckets *cur,
// both sorted by key, and drops the buckets left empty. It reports whether
// cur covered every count of base; if not, *cur is left partly subtracted.
func subtract(cur *[]link.Bucket, base []link.Bucket) bool {
	c := *cur
	i := 0
	for _, b := range base {
		for i < len(c) && c[i].Key < b.Key {
			i++
		}
		if b.Count == 0 {
			continue
		}
		if i == len(c) || c[i].Key != b.Key || c[i].Count < b.Count {
			return false
		}
		c[i].Count -= b.Count
	}
	*cur = slices.DeleteFunc(c, func(b link.Bucket) bool { return b.Count == 0 })
	return true
}
