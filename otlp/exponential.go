// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"encoding/binary"

	"github.com/novabyte/notch/internal/link"
	"github.com/novabyte/notch/internal/wire"
)

// minScale is the lowest schema of native histograms in Prometheus.
const minScale = -4

// maxExponentialSpan is the most buckets of one sign an exponential
// histogram's point covers, empty ones included: OTLP lists every bucket
// between the first and the last with observations, where Prometheus
// lists only those with observations.
const maxExponentialSpan = 1024

// maxFiniteKey returns the largest bucket key that a finite positive float64
// (math.MaxFloat64) maps to at schema. Prometheus places ±Inf in the bucket
// immediately above it, which OTLP exponential histograms cannot represent.
func maxFiniteKey(schema int32) int32 {
	if schema >= 0 {
		return int32(1024) << schema
	}
	return int32(1024) >> -schema
}

func stripInfBuckets(bs []link.Bucket, maxKey int32) []link.Bucket {
	for len(bs) > 0 && bs[len(bs)-1].Key > maxKey {
		bs = bs[:len(bs)-1]
	}
	return bs
}

func sumBuckets(bs []link.Bucket) uint64 {
	var total uint64
	for _, bk := range bs {
		total += bk.Count
	}
	return total
}

// fitExponential drops ±Inf sentinel buckets, halves the resolution of the
// native buckets of s until each sign's buckets span at most
// maxExponentialSpan (or the schema is -4), and aligns s.Count to the total
// of its finite positive, negative and zero buckets as OTLP requires.
func fitExponential(s *link.Series) {
	maxKey := maxFiniteKey(s.Schema)
	s.Positive = stripInfBuckets(s.Positive, maxKey)
	s.Negative = stripInfBuckets(s.Negative, maxKey)
	for s.Schema > minScale && (span(s.Positive) > maxExponentialSpan || span(s.Negative) > maxExponentialSpan) {
		s.Positive = link.Downscale(s.Positive)
		s.Negative = link.Downscale(s.Negative)
		s.Schema--
	}
	s.Count = s.ZeroCount + sumBuckets(s.Positive) + sumBuckets(s.Negative)
}

func span(bs []link.Bucket) int64 {
	if len(bs) == 0 {
		return 0
	}
	return int64(bs[len(bs)-1].Key) - int64(bs[0].Key) + 1
}

// trimBuckets returns the buckets bs, sorted by key, from the first with
// observations to the last, or none.
func trimBuckets(bs []link.Bucket) []link.Bucket {
	i, j := 0, len(bs)
	for i < j && bs[i].Count == 0 {
		i++
	}
	for j > i && bs[j-1].Count == 0 {
		j--
	}
	return bs[i:j]
}

// appendExponentialBuckets appends the buckets bs, sorted by key, as the
// Buckets field num: an offset and the count of every bucket from the
// first with observations to the last. OTLP's bucket i is Prometheus'
// bucket i+1, both up to base^(i+1). Without observations, it appends
// nothing.
func appendExponentialBuckets(b []byte, num int, bs []link.Bucket) []byte {
	bs = trimBuckets(bs)
	if len(bs) == 0 {
		return b
	}
	b, m := wire.OpenMessage2(b, num)
	b = wire.AppendSint(b, bucketsOffset, int64(bs[0].Key-1))
	b, c := wire.OpenMessage2(b, bucketsCounts)
	next := bs[0].Key
	for _, bk := range bs {
		for ; next < bk.Key; next++ {
			b = append(b, 0)
		}
		b = binary.AppendUvarint(b, bk.Count)
		next = bk.Key + 1
	}
	b = wire.CloseMessage2(b, c)
	return wire.CloseMessage2(b, m)
}
