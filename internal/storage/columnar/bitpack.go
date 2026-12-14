package columnar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

// A packed array holds n values of width bits each, the first value in the
// lowest bits of the first byte. The bits after the last value, up to the
// end of the last byte, are zero.

// packedLen returns the bytes of n values of width bits each.
func packedLen(n int, width uint8) int { return (n*int(width) + 7) / 8 }

// appendPacked appends the low width bits of each of vs to b.
func appendPacked(b []byte, vs []uint64, width uint8) []byte {
	if width == 0 {
		return b
	}
	var acc uint64
	var have uint
	for _, v := range vs {
		if width < 64 {
			v &= 1<<width - 1
		}
		acc |= v << have
		if have+uint(width) >= 64 {
			b = appendUint64LE(b, acc)
			// The bits of v that did not fit in acc.
			if have == 0 {
				acc = 0
			} else {
				acc = v >> (64 - have)
			}
			have = have + uint(width) - 64
		} else {
			have += uint(width)
		}
	}
	for ; have > 0; have -= min(have, 8) {
		b = append(b, byte(acc))
		acc >>= 8
	}
	return b
}

func appendUint64LE(b []byte, v uint64) []byte {
	return append(b, byte(v), byte(v>>8), byte(v>>16), byte(v>>24), byte(v>>32), byte(v>>40), byte(v>>48), byte(v>>56))
}

// checkPacked checks that b holds exactly n values of width bits, with zero
// bits after the last value.
func checkPacked(b []byte, n int, width uint8) error {
	if width > 64 {
		return fmt.Errorf("a packed array has values of %d bits, more than 64", width)
	}
	if want := packedLen(n, width); len(b) != want {
		return fmt.Errorf("a packed array of %d values of %d bits has %d bytes, want %d", n, width, len(b), want)
	}
	if rem := n * int(width) % 8; rem != 0 && b[len(b)-1]>>rem != 0 {
		return errors.New("a packed array has bits that are not zero after its last value")
	}
	return nil
}

// unpacker reads the values of a packed array one after another. The caller
// checked the array with checkPacked first.
type unpacker struct {
	b     []byte
	width uint8
	pos   int
}

// next returns the next value.
func (u *unpacker) next() uint64 {
	if u.width == 0 {
		return 0
	}
	// A value that fits in the 8 bytes at its first byte reads in one step.
	byteAt, bit := u.pos>>3, u.pos&7
	if int(u.width)+bit <= 64 && byteAt+8 <= len(u.b) {
		v := binary.LittleEndian.Uint64(u.b[byteAt:]) >> bit
		if u.width < 64 {
			v &= 1<<u.width - 1
		}
		u.pos += int(u.width)
		return v
	}
	var v uint64
	got := 0
	for got < int(u.width) {
		byteAt, bit := u.pos>>3, u.pos&7
		take := min(8-bit, int(u.width)-got)
		v |= uint64(u.b[byteAt]>>bit&byte(1<<take-1)) << got
		got += take
		u.pos += take
	}
	return v
}

// widthOf returns the bits that the value v needs.
func widthOf(v uint64) uint8 { return uint8(bits.Len64(v)) }
