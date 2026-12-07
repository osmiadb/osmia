package columnar

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
)

// ALP is the encoding of the FLOAT64 values of a column chunk. It turns each
// value into an integer by a decimal scale, (v × 10^e × 10^-f) rounded, and
// keeps the integers that give the value back with the same bits, as
// Frame-of-Reference integers packed in the fewest bits. The values that do
// not come back with the same bits, such as NaN with any payload, ±Inf, -0,
// subnormal values, and values with more digits than the scale, are
// exceptions with their bits. So every bit pattern comes back the same.
//
// The encoder chooses (e, f) from evenly spaced samples of the values, by
// the smallest estimated size, and falls back to the raw bits when the
// encoding is not smaller. Each step is a function of the values alone, so
// the same values give the same bytes.
//
// The encoding is little endian:
//
//	mode      1 byte: alpRaw or alpScaled
//	alpRaw:   the 8 bytes of the bits of each value
//	alpScaled:
//	  e, f        1 byte each, f <= e <= alpMaxExp
//	  base        8 bytes: the lowest integer, as two's complement
//	  width       1 byte: the bits of each packed integer
//	  packed      the integer minus base of each value; base for an exception
//	  exceptions  the unsigned varint of their number, the gap before the
//	              position of each (the first position, then the positions
//	              minus 1 more than the position before), and the 8 bytes of
//	              the bits of each

const (
	alpRaw    = 0
	alpScaled = 1
	// alpMaxExp is the highest decimal exponent of the scale.
	alpMaxExp = 18
	// alpSamples is the most values that the choice of the scale reads.
	alpSamples = 32
	// alpLimit bounds the integers of the encoding: each is above -alpLimit
	// and below alpLimit, so that each integer is exact in a float64, and
	// each difference of two fits in alpWidthMax bits.
	alpLimit = 1 << 52
	// alpWidthMax is the most bits of a packed integer.
	alpWidthMax = 53
)

// pow10 holds 10^i, and ipow10 holds the float64 nearest to 10^-i. Both are
// constants of the format.
var (
	pow10  = [alpMaxExp + 1]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18}
	ipow10 = [alpMaxExp + 1]float64{1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18}
)

// alpEncode returns the integer of the value with the bits v at the scale
// (e, f), and whether the integer gives the value back with the same bits.
// Each product is rounded to a float64 on its own, so that the result is the
// same on every machine.
func alpEncode(v uint64, e, f uint8) (int64, bool) {
	x := math.Float64frombits(v)
	r := math.Round(float64(float64(x*pow10[e]) * ipow10[f]))
	if !(r > -alpLimit && r < alpLimit) {
		return 0, false
	}
	d := int64(r)
	return d, alpDecode(d, e, f) == v
}

// alpDecode returns the bits of the value of the integer d at the scale
// (e, f).
func alpDecode(d int64, e, f uint8) uint64 {
	return math.Float64bits(float64(float64(float64(d)*pow10[f]) * ipow10[e]))
}

// alpChoose returns the scale whose encoding of evenly spaced samples of vs
// is the smallest by an estimate: the packed bits and the exceptions. A tie
// goes to the lower e, and then to the lower f.
func alpChoose(vs []uint64) (e, f uint8) {
	k := min(len(vs), alpSamples)
	var best int
	first := true
	for ee := range uint8(alpMaxExp + 1) {
		for ff := range ee + 1 {
			lo, hi := int64(math.MaxInt64), int64(math.MinInt64)
			exceptions := 0
			for j := range k {
				d, ok := alpEncode(vs[j*len(vs)/k], ee, ff)
				if !ok {
					exceptions++
					continue
				}
				lo, hi = min(lo, d), max(hi, d)
			}
			width := 0
			if lo <= hi {
				width = bits.Len64(uint64(hi - lo))
			}
			size := k*width + exceptions*(64+16)
			if first || size < best {
				best, e, f, first = size, ee, ff, false
			}
		}
	}
	return e, f
}

// appendFloats appends the encoding of the bits of the FLOAT64 values vs to
// b.
func appendFloats(b []byte, vs []uint64) []byte {
	raw := 1 + 8*len(vs)
	if len(vs) > 0 {
		e, f := alpChoose(vs)
		digits := make([]int64, len(vs))
		var exceptions []int
		base, hi := int64(math.MaxInt64), int64(math.MinInt64)
		for i, v := range vs {
			d, ok := alpEncode(v, e, f)
			if !ok {
				exceptions = append(exceptions, i)
				continue
			}
			digits[i] = d
			base, hi = min(base, d), max(hi, d)
		}
		if base > hi {
			base, hi = 0, 0
		}
		packed := make([]uint64, len(vs))
		for i := range vs {
			packed[i] = uint64(digits[i] - base)
		}
		for _, i := range exceptions {
			packed[i] = 0
		}
		width := uint8(bits.Len64(uint64(hi - base)))
		out := []byte{alpScaled, e, f}
		out = binary.LittleEndian.AppendUint64(out, uint64(base))
		out = append(out, width)
		out = appendPacked(out, packed, width)
		out = binary.AppendUvarint(out, uint64(len(exceptions)))
		prev := -1
		for _, i := range exceptions {
			out = binary.AppendUvarint(out, uint64(i-prev-1))
			prev = i
		}
		for _, i := range exceptions {
			out = binary.LittleEndian.AppendUint64(out, vs[i])
		}
		if len(out) < raw {
			return append(b, out...)
		}
	}
	b = append(b, alpRaw)
	for _, v := range vs {
		b = binary.LittleEndian.AppendUint64(b, v)
	}
	return b
}

// readFloats reads the bits of n FLOAT64 values from b, which holds exactly
// their encoding, into out.
func readFloats(b []byte, n int, out []uint64) ([]uint64, error) {
	if n < 0 {
		return nil, fmt.Errorf("the FLOAT64 values have the count %d, which is negative", n)
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("the FLOAT64 values have no mode")
	}
	mode, b := b[0], b[1:]
	switch mode {
	case alpRaw:
		if len(b) != 8*n {
			return nil, fmt.Errorf("the raw FLOAT64 values of %d rows have %d bytes, and they have %d", n, len(b), 8*n)
		}
		if cap(out) < n {
			out = make([]uint64, 0, n)
		} else {
			out = out[:0]
		}
		for i := range n {
			out = append(out, binary.LittleEndian.Uint64(b[8*i:]))
		}
		return out, nil
	case alpScaled:
	default:
		return nil, fmt.Errorf("the FLOAT64 values have the mode %d, which is no mode", mode)
	}
	if len(b) < 11 {
		return nil, fmt.Errorf("the scaled FLOAT64 values have %d bytes, fewer than their header", len(b))
	}
	e, f := b[0], b[1]
	base := int64(binary.LittleEndian.Uint64(b[2:]))
	width := b[10]
	b = b[11:]
	if e > alpMaxExp || f > e {
		return nil, fmt.Errorf("the scaled FLOAT64 values have the exponents %d and %d, outside the scale", e, f)
	}
	if width > alpWidthMax {
		return nil, fmt.Errorf("the scaled FLOAT64 values have integers of %d bits, more than %d", width, alpWidthMax)
	}
	pl := packedLen(n, width)
	if len(b) < pl {
		return nil, fmt.Errorf("the scaled FLOAT64 values of %d rows have %d bytes for their integers, fewer than %d", n, len(b), pl)
	}
	rest := b[pl:]
	count, m := binary.Uvarint(rest)
	if m <= 0 || count > uint64(n) {
		return nil, fmt.Errorf("the scaled FLOAT64 values of %d rows have no valid number of exceptions", n)
	}
	rest = rest[m:]
	if uint64(len(rest)) < 9*count {
		return nil, fmt.Errorf("the %d exceptions of the scaled FLOAT64 values have %d bytes, fewer than %d", count, len(rest), 9*count)
	}
	packed, err := readPacked(b[:pl], n, width, nil)
	if err != nil {
		return nil, err
	}
	positions := make([]int, 0, count)
	prev := -1
	for range count {
		gap, m := binary.Uvarint(rest)
		if m <= 0 || gap >= uint64(n) || uint64(prev)+1+gap >= uint64(n) {
			return nil, fmt.Errorf("the scaled FLOAT64 values of %d rows have an exception outside the rows", n)
		}
		prev += 1 + int(gap)
		positions = append(positions, prev)
		rest = rest[m:]
	}
	if uint64(len(rest)) != 8*count {
		return nil, fmt.Errorf("the %d exceptions of the scaled FLOAT64 values have %d bytes, and they have %d", count, len(rest), 8*count)
	}
	if cap(out) < n {
		out = make([]uint64, 0, n)
	} else {
		out = out[:0]
	}
	for i := range n {
		out = append(out, alpDecode(base+int64(packed[i]), e, f))
	}
	for j, i := range positions {
		out[i] = binary.LittleEndian.Uint64(rest[8*j:])
	}
	return out, nil
}
