// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

// Package wire appends protobuf fields in the wire format, for the
// Prometheus protobuf format of package notch and for package otlp. It's
// internal, so its API can change at any time.
package wire

import (
	"encoding/binary"
	"math"
)

// Wire types, the low 3 bits of a field's tag. Groups aren't used.
const (
	// Varint is the type of int32, int64, uint32, uint64, sint32, sint64,
	// bool and enum fields.
	Varint = 0
	// Fixed64 is the type of fixed64, sfixed64 and double fields.
	Fixed64 = 1
	// Bytes is the type of length-delimited fields: strings, bytes,
	// messages and packed repeated fields.
	Bytes = 2
	// Fixed32 is the type of fixed32, sfixed32 and float fields.
	Fixed32 = 5
)

// AppendTag appends the tag of the field num of wire type typ, one byte
// for field numbers below 16.
func AppendTag(b []byte, num, typ int) []byte {
	if num < 16 {
		return append(b, byte(num<<3|typ))
	}
	return binary.AppendUvarint(b, uint64(num)<<3|uint64(typ))
}

// AppendVarint appends v as the varint field num.
func AppendVarint(b []byte, num int, v uint64) []byte {
	b = AppendTag(b, num, Varint)
	return binary.AppendUvarint(b, v)
}

// AppendSint appends v as the sint32 or sint64 field num: a varint of v
// zigzag-encoded, so small negative values take few bytes.
func AppendSint(b []byte, num int, v int64) []byte {
	return AppendVarint(b, num, uint64(v<<1)^uint64(v>>63))
}

// AppendFixed64 appends v as the fixed64 field num.
func AppendFixed64(b []byte, num int, v uint64) []byte {
	b = AppendTag(b, num, Fixed64)
	return binary.LittleEndian.AppendUint64(b, v)
}

// PutFixed64 writes v as the fixed64 field num, a number below 16, at the
// start of b, and returns its size.
func PutFixed64(b []byte, num int, v uint64) int {
	_ = b[8]
	b[0] = byte(num<<3 | Fixed64)
	binary.LittleEndian.PutUint64(b[1:], v)
	return 9
}

// AppendDouble appends v as the double field num.
func AppendDouble(b []byte, num int, v float64) []byte {
	return AppendFixed64(b, num, math.Float64bits(v))
}

// AppendString appends s as the string field num. s must be valid UTF-8:
// protobuf parsers reject string fields that aren't.
func AppendString(b []byte, num int, s string) []byte {
	b = AppendTag(b, num, Bytes)
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// OpenMessage appends the tag of the length-delimited field num and a
// one-byte length for CloseMessage to set, and returns the extended buffer
// and the offset where the field's content starts.
func OpenMessage(b []byte, num int) ([]byte, int) {
	b = AppendTag(b, num, Bytes)
	b = append(b, 0)
	return b, len(b)
}

// CloseMessage sets the length of the field opened by OpenMessage whose
// content starts at start. Content of 128 bytes or more needs a longer
// length, so it moves to make room.
func CloseMessage(b []byte, start int) []byte {
	n := len(b) - start
	if n < 0x80 {
		b[start-1] = byte(n)
		return b
	}
	var size [binary.MaxVarintLen64]byte
	k := binary.PutUvarint(size[:], uint64(n))
	b = append(b, size[:k-1]...)
	copy(b[start+k-1:], b[start:start+n])
	copy(b[start-1:], size[:k])
	return b
}

// OpenMessage2 is OpenMessage for messages that are usually from 128 bytes
// to 16 KiB: it leaves room for a 2-byte length, which CloseMessage2 sets.
func OpenMessage2(b []byte, num int) ([]byte, int) {
	b = AppendTag(b, num, Bytes)
	b = append(b, 0, 0)
	return b, len(b)
}

// CloseMessage2 sets the length of the field opened by OpenMessage2 whose
// content starts at start. Content of fewer than 128 bytes moves back a
// byte, and content of 16 KiB or more moves forward to make room.
func CloseMessage2(b []byte, start int) []byte {
	n := len(b) - start
	switch {
	case n < 0x80:
		b[start-2] = byte(n)
		copy(b[start-1:], b[start:])
		return b[:len(b)-1]
	case n < 1<<14:
		b[start-2] = byte(n) | 0x80
		b[start-1] = byte(n >> 7)
		return b
	}
	var size [binary.MaxVarintLen64]byte
	k := binary.PutUvarint(size[:], uint64(n))
	b = append(b, size[:k-2]...)
	copy(b[start+k-2:], b[start:start+n])
	copy(b[start-2:], size[:k])
	return b
}

// OpenLong is OpenMessage for messages that are usually 128 bytes or more:
// it leaves room for a 4-byte length, which CloseLong sets.
func OpenLong(b []byte, num int) ([]byte, int) {
	b = AppendTag(b, num, Bytes)
	b = append(b, 0, 0, 0, 0)
	return b, len(b)
}

// CloseLong sets the length of the content that starts at start in the 4
// bytes before it, which OpenLong leaves. Content of 128 bytes up to 256
// MiB keeps the 4 bytes, as a varint padded with continuation bytes, which
// protobuf parsers accept (Perfetto's protozero writes lengths that way
// too), so it doesn't move. Shorter content moves back to a 1-byte length,
// and longer content forward for a fifth byte.
func CloseLong(b []byte, start int) []byte {
	n := len(b) - start
	switch {
	case n < 0x80:
		b[start-4] = byte(n)
		copy(b[start-3:], b[start:])
		return b[:len(b)-3]
	case n < 1<<28:
		b[start-4] = byte(n) | 0x80
		b[start-3] = byte(n>>7) | 0x80
		b[start-2] = byte(n>>14) | 0x80
		b[start-1] = byte(n >> 21)
		return b
	}
	var size [binary.MaxVarintLen64]byte
	k := binary.PutUvarint(size[:], uint64(n))
	b = append(b, size[:k-4]...)
	copy(b[start+k-4:], b[start:start+n])
	copy(b[start-4:], size[:k])
	return b
}
