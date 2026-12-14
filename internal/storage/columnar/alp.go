package columnar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// ALP is the encoding of the FLOAT64 values of a column chunk. It turns each
// value into an integer by a decimal scale, (v × 10^e × 10^-f) rounded, and
// keeps the integers that give the value back with the same bits, as
// Frame-of-Reference integers packed in the fewest bits. The values that do
// not come back with the same bits, such as -0, subnormal values, and values
// with more digits than the scale, are exceptions: the encoding patches each
// of them with its position and its bits. So every bit pattern comes back
// the same.
//
// The encoder chooses (e, f) from evenly spaced samples of the values, by the
// smallest estimated size. When more than one value in alpExceptionShare is
// an exception, it writes the raw bits instead. Each step is a function of
// the values alone, so the same values give the same bytes, and the decoder
// accepts no other bytes for them.
//
// The encoding is little endian:
//
//	mode      1 byte: alpRaw or alpScaled
//	alpRaw:   the 8 bytes of the bits of each value
//	alpScaled:
//	  e, f        1 byte each, f <= e <= alpMaxExp
//	  base        8 bytes: the lowest integer, as two's complement
//	  width       1 byte: the bits of each packed integer
//	  packed      the integer minus base of each value, and 0 for an
//	              exception
//	  count       2 bytes: the number of exceptions
//	  exceptions  for each, in increasing order of position: the position in
//	              2 bytes and the bits in 8 bytes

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
	// alpExceptionShare is the share of exceptions above which the encoding
	// keeps the raw bits: more than one value in 8.
	alpExceptionShare = 8
	// alpScaledHeader is the bytes of a scaled encoding before its packed
	// integers.
	alpScaledHeader = 2 + 8 + 1
)

// pow10 holds 10^i, and ipow10 holds the float64 nearest to 10^-i. Both are
// constants of the format.
var (
	pow10  = [alpMaxExp + 1]float64{1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18}
	ipow10 = [alpMaxExp + 1]float64{1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18}
)

// alpEncode returns the integer of the value v at the scale (e, f), and
// whether the integer gives v back with the same bits. Each product is
// rounded to a float64 on its own, so that the result is the same on every
// machine.
func alpEncode(v float64, e, f uint8) (int64, bool) {
	r := math.Round(float64(float64(v*pow10[e]) * ipow10[f]))
	if !(r > -alpLimit && r < alpLimit) {
		return 0, false
	}
	d := int64(r)
	return d, math.Float64bits(alpDecode(d, e, f)) == math.Float64bits(v)
}

// alpDecode returns the value of the integer d at the scale (e, f).
func alpDecode(d int64, e, f uint8) float64 {
	return float64(float64(float64(d)*pow10[f]) * ipow10[e])
}

// alpChoose returns the scale whose encoding of evenly spaced samples of vs
// is the smallest by an estimate: the packed bits and the exceptions. A tie
// goes to the lower e, and then to the lower f.
func alpChoose(vs []float64) (e, f uint8) {
	var samples [alpSamples]float64
	k := min(len(vs), alpSamples)
	for j := range k {
		samples[j] = vs[alpSampleAt(j, len(vs))]
	}
	return alpChooseSamples(samples[:k])
}

// alpSampleAt returns the position of the sample j of n values.
func alpSampleAt(j, n int) int { return j * n / min(n, alpSamples) }

// alpChooseSamples returns the scale of alpChoose for its samples.
func alpChooseSamples(samples []float64) (e, f uint8) {
	best := -1
	for ee := range uint8(alpMaxExp + 1) {
		for ff := range ee + 1 {
			lo, hi := int64(math.MaxInt64), int64(math.MinInt64)
			exceptions := 0
			for _, v := range samples {
				d, ok := alpEncode(v, ee, ff)
				if !ok {
					exceptions++
					continue
				}
				lo, hi = min(lo, d), max(hi, d)
			}
			width := 0
			if lo <= hi {
				width = int(widthOf(uint64(hi - lo)))
			}
			if size := len(samples)*width + exceptions*(64+16); best < 0 || size < best {
				best, e, f = size, ee, ff
			}
		}
	}
	return e, f
}

// appendFloats appends the encoding of the FLOAT64 values vs to b.
func appendFloats(b []byte, vs []float64) []byte {
	e, f := alpChoose(vs)
	exceptions := 0
	base, hi := int64(math.MaxInt64), int64(math.MinInt64)
	for _, v := range vs {
		d, ok := alpEncode(v, e, f)
		if !ok {
			exceptions++
			continue
		}
		base, hi = min(base, d), max(hi, d)
	}
	if exceptions*alpExceptionShare > len(vs) {
		b = append(b, alpRaw)
		for _, v := range vs {
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
		}
		return b
	}
	if base > hi {
		base, hi = 0, 0
	}
	width := widthOf(uint64(hi - base))
	b = append(b, alpScaled, e, f)
	b = binary.LittleEndian.AppendUint64(b, uint64(base))
	b = append(b, width)
	packed := make([]uint64, len(vs))
	for i, v := range vs {
		if d, ok := alpEncode(v, e, f); ok {
			packed[i] = uint64(d - base)
		}
	}
	b = appendPacked(b, packed, width)
	b = binary.LittleEndian.AppendUint16(b, uint16(exceptions))
	for i, v := range vs {
		if _, ok := alpEncode(v, e, f); !ok {
			b = binary.LittleEndian.AppendUint16(b, uint16(i))
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
		}
	}
	return b
}

// decodeFloats reads n FLOAT64 values from b, which holds exactly their
// encoding, into the start of out, and returns out with room for rows
// values. It fails when b is not the encoding that appendFloats gives for
// the values. It checks all of b before it grows out, with memory that does
// not depend on n: a first pass checks each value and keeps only the samples
// of the choice of the scale, and a second pass fills out.
func decodeFloats(b []byte, n, rows int, out []float64) ([]float64, error) {
	if len(b) == 0 {
		return out, errors.New("the FLOAT64 values have no mode")
	}
	mode, b := b[0], b[1:]
	var samples [alpSamples]float64
	k := min(n, alpSamples)
	switch mode {
	case alpRaw:
		if len(b) != 8*n {
			return out, fmt.Errorf("the raw FLOAT64 values of %d rows have %d bytes, want %d", n, len(b), 8*n)
		}
		at := func(i int) float64 { return math.Float64frombits(binary.LittleEndian.Uint64(b[8*i:])) }
		for j := range k {
			samples[j] = at(alpSampleAt(j, n))
		}
		e, f := alpChooseSamples(samples[:k])
		exceptions := 0
		for i := range n {
			if _, ok := alpEncode(at(i), e, f); !ok {
				exceptions++
			}
		}
		if exceptions*alpExceptionShare <= n {
			return out, fmt.Errorf("the raw FLOAT64 values of %d rows have %d exceptions, which the scaled encoding holds", n, exceptions)
		}
		out = grow(out, rows)
		for i := range n {
			out[i] = at(i)
		}
		return out, nil
	case alpScaled:
	default:
		return out, fmt.Errorf("the FLOAT64 values have the mode %d, which is no mode", mode)
	}
	if len(b) < alpScaledHeader {
		return out, fmt.Errorf("the scaled FLOAT64 values have %d bytes, fewer than their header", len(b))
	}
	e, f := b[0], b[1]
	base := int64(binary.LittleEndian.Uint64(b[2:]))
	width := b[10]
	b = b[alpScaledHeader:]
	if e > alpMaxExp || f > e {
		return out, fmt.Errorf("the scaled FLOAT64 values have the exponents %d and %d, outside the scale", e, f)
	}
	if width > alpWidthMax {
		return out, fmt.Errorf("the scaled FLOAT64 values have integers of %d bits, more than %d", width, alpWidthMax)
	}
	pl := packedLen(n, width)
	if len(b) < pl+2 {
		return out, fmt.Errorf("the scaled FLOAT64 values of %d rows have %d bytes after their header, fewer than %d", n, len(b), pl+2)
	}
	packed, rest := b[:pl], b[pl:]
	if err := checkPacked(packed, n, width); err != nil {
		return out, err
	}
	count := int(binary.LittleEndian.Uint16(rest))
	rest = rest[2:]
	if count*alpExceptionShare > n {
		return out, fmt.Errorf("the scaled FLOAT64 values of %d rows have %d exceptions, more than one in %d", n, count, alpExceptionShare)
	}
	if len(rest) != 10*count {
		return out, fmt.Errorf("the %d exceptions of the scaled FLOAT64 values have %d bytes, want %d", count, len(rest), 10*count)
	}
	prev := -1
	for j := range count {
		pos := int(binary.LittleEndian.Uint16(rest[10*j:]))
		if pos <= prev || pos >= n {
			return out, fmt.Errorf("the exception %d of the scaled FLOAT64 values of %d rows has the position %d, after %d", j, n, pos, prev)
		}
		prev = pos
	}
	u := unpacker{b: packed, width: width}
	next, sample, lo, hi := 0, 0, uint64(math.MaxUint64), uint64(0)
	for i := range n {
		p := u.next()
		var v float64
		if next < count && int(binary.LittleEndian.Uint16(rest[10*next:])) == i {
			v = math.Float64frombits(binary.LittleEndian.Uint64(rest[10*next+2:]))
			next++
			if _, ok := alpEncode(v, e, f); ok || p != 0 {
				return out, fmt.Errorf("the scaled FLOAT64 value of the row %d is an exception that the scale holds", i)
			}
		} else {
			d := base + int64(p)
			if d <= -alpLimit || d >= alpLimit {
				return out, fmt.Errorf("the scaled FLOAT64 value of the row %d has the integer %d, outside the scale", i, d)
			}
			v = alpDecode(d, e, f)
			if got, ok := alpEncode(v, e, f); !ok || got != d {
				return out, fmt.Errorf("the scaled FLOAT64 value of the row %d has the integer %d, which the encoder does not give", i, d)
			}
			lo, hi = min(lo, p), max(hi, p)
		}
		if sample < k && i == alpSampleAt(sample, n) {
			samples[sample] = v
			sample++
		}
	}
	if lo > hi {
		lo, hi = 0, 0
		if base != 0 {
			return out, fmt.Errorf("the scaled FLOAT64 values of %d rows have only exceptions and the base %d, want 0", n, base)
		}
	}
	if lo != 0 || widthOf(hi) != width {
		return out, fmt.Errorf("the scaled FLOAT64 values of %d rows have the base %d and %d bits, which are not the lowest", n, base, width)
	}
	if ce, cf := alpChooseSamples(samples[:k]); ce != e || cf != f {
		return out, fmt.Errorf("the scaled FLOAT64 values of %d rows have the exponents %d and %d, and the encoder chooses %d and %d", n, e, f, ce, cf)
	}
	out = grow(out, rows)
	u = unpacker{b: packed, width: width}
	next = 0
	for i := range n {
		p := u.next()
		if next < count && int(binary.LittleEndian.Uint16(rest[10*next:])) == i {
			out[i] = math.Float64frombits(binary.LittleEndian.Uint64(rest[10*next+2:]))
			next++
			continue
		}
		out[i] = alpDecode(base+int64(p), e, f)
	}
	return out, nil
}

// grow returns s with the length n, and with its memory when it has room.
func grow[S ~[]E, E any](s S, n int) S {
	if cap(s) < n {
		return make(S, n)
	}
	s = s[:n]
	clear(s)
	return s
}
