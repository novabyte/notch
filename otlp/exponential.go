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

// fitExponential halves the resolution of the native buckets of s until
// each sign's buckets span at most maxExponentialSpan, or the schema is
// -4. The buckets of a series are capped by number, not span, so
// observations of 1e-300 and 1e300 would otherwise take half a million
// zeros between them.
func fitExponential(s *link.Series) {
	for s.Schema > minScale && (span(s.Positive) > maxExponentialSpan || span(s.Negative) > maxExponentialSpan) {
		s.Positive = link.Downscale(s.Positive)
		s.Negative = link.Downscale(s.Negative)
		s.Schema--
	}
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
