// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package otlp

import (
	"encoding/binary"
	"unicode/utf8"

	"github.com/novabyte/notch/internal/wire"
)

// maxFieldNumber is the largest protobuf field number.
const maxFieldNumber = 1<<29 - 1

// appendValidString appends s with each run of invalid UTF-8 replaced by
// U+FFFD, as strings.ToValidUTF8 does, without allocating.
func appendValidString(b []byte, num int, s string) []byte {
	if utf8.ValidString(s) {
		return wire.AppendString(b, num, s)
	}
	b, start := wire.OpenMessage(b, num)
	invalid := false
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && size == 1 {
			if !invalid {
				b = append(b, "\uFFFD"...)
			}
			invalid = true
		} else {
			b = append(b, s[:size]...)
			invalid = false
		}
		s = s[size:]
	}
	return wire.CloseMessage(b, start)
}

// field is a field of an encoded protobuf message.
type field struct {
	num int
	typ int
	// v is the value of a varint, fixed64 or fixed32 field.
	v uint64
	// data is the content of a length-delimited field.
	data []byte
}

// nextField parses the field at the start of b, and returns it and the
// rest of b. ok is false if b doesn't start with a valid field.
func nextField(b []byte) (f field, rest []byte, ok bool) {
	tag, n := binary.Uvarint(b)
	if n <= 0 || tag>>3 == 0 || tag>>3 > maxFieldNumber {
		return f, nil, false
	}
	b = b[n:]
	f.num, f.typ = int(tag>>3), int(tag&7)
	switch f.typ {
	case wire.Varint:
		f.v, n = binary.Uvarint(b)
		if n <= 0 {
			return f, nil, false
		}
	case wire.Fixed64:
		if len(b) < 8 {
			return f, nil, false
		}
		f.v, n = binary.LittleEndian.Uint64(b), 8
	case wire.Bytes:
		size, m := binary.Uvarint(b)
		if m <= 0 || size > uint64(len(b)-m) {
			return f, nil, false
		}
		n = m + int(size)
		f.data = b[m:n]
	case wire.Fixed32:
		if len(b) < 4 {
			return f, nil, false
		}
		f.v, n = uint64(binary.LittleEndian.Uint32(b)), 4
	default:
		return f, nil, false
	}
	return f, b[n:], true
}
