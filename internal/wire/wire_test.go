// Copyright 2026 Chris Molozian, and Notch Authors.
// SPDX-License-Identifier: Apache-2.0

package wire

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"

	"github.com/novabyte/notch/internal/race"
)

// header returns the tag and the length a length-delimited field num with
// n bytes of content starts with: the length in as few bytes as it takes,
// or, if long, in 4 bytes from 128 bytes to 256 MiB.
func header(num, n int, long bool) []byte {
	b := binary.AppendUvarint(nil, uint64(num)<<3|Bytes)
	if long && n >= 0x80 && n < 1<<28 {
		return append(b, byte(n)|0x80, byte(n>>7)|0x80, byte(n>>14)|0x80, byte(n>>21))
	}
	return binary.AppendUvarint(b, uint64(n))
}

// TestCloseMessage checks the lengths each pair of functions writes, and
// the moves they take.
func TestCloseMessage(t *testing.T) {
	for _, c := range []struct {
		name  string
		open  func([]byte, int) ([]byte, int)
		close func([]byte, int) []byte
		long  bool
	}{
		{"CloseMessage", OpenMessage, CloseMessage, false},
		{"CloseMessage2", OpenMessage2, CloseMessage2, false},
		{"CloseLong", OpenLong, CloseLong, true},
	} {
		for _, n := range []int{0, 1, 127, 128, 300, 16383, 16384, 1 << 21} {
			b := []byte{0xaa}
			b, start := c.open(b, 15)
			for i := range n {
				b = append(b, byte(i))
			}
			b = c.close(b, start)
			if b[0] != 0xaa {
				t.Fatalf("%s %d: the bytes before the field changed", c.name, n)
			}
			want := header(15, n, c.long)
			if !bytes.HasPrefix(b[1:], want) || len(b) != 1+len(want)+n {
				t.Fatalf("%s %d: %d bytes starting with %x, want %d starting with %x", c.name, n, len(b)-1, b[1:min(len(b), 1+len(want))], len(want)+n, want)
			}
			if size, k := binary.Uvarint(want[1:]); size != uint64(n) || k != len(want)-1 {
				t.Fatalf("%s %d: length %x decodes to %d", c.name, n, want[1:], size)
			}
			for i, x := range b[1+len(want):] {
				if x != byte(i) {
					t.Fatalf("%s %d: byte %d is %d", c.name, n, i, x)
				}
			}
		}
	}
}

// TestCloseLongHuge checks that content of 256 MiB moves for a 5-byte
// length. It runs only with NOTCH_HUGE_TESTS=1.
func TestCloseLongHuge(t *testing.T) {
	if testing.Short() || race.Enabled || os.Getenv("NOTCH_HUGE_TESTS") != "1" {
		t.Skip("takes 256 MiB; set NOTCH_HUGE_TESTS=1 to run it")
	}
	const n = 1 << 28
	b := make([]byte, 1, n+16)
	b, start := OpenLong(b, 15)
	b = b[:start+n]
	b[start], b[start+n-1] = 1, 2
	b = CloseLong(b, start)
	want := header(15, n, true)
	if !bytes.HasPrefix(b[1:], want) || len(want) != 6 {
		t.Fatalf("field starts with %x, want %x", b[1:7], want)
	}
	if got := b[1+len(want):]; len(got) != n || got[0] != 1 || got[n-1] != 2 {
		t.Errorf("got %d bytes of content, want %d from 1 to 2", len(got), n)
	}
}
