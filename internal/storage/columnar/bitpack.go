package columnar

import "fmt"

// packedLen returns the bytes of n values of width bits each.
func packedLen(n int, width uint8) int { return (n*int(width) + 7) / 8 }

// appendPacked appends the low width bits of each of vs, the first value in
// the lowest bits of the first byte, to b.
func appendPacked(b []byte, vs []uint64, width uint8) []byte {
	if width == 0 {
		return b
	}
	start := len(b)
	b = append(b, make([]byte, packedLen(len(vs), width))...)
	out := b[start:]
	pos := 0
	for _, v := range vs {
		if width < 64 {
			v &= 1<<width - 1
		}
		for left := int(width); left > 0; {
			byteAt, bit := pos/8, pos%8
			take := min(8-bit, left)
			out[byteAt] |= byte(v<<bit) & byte((1<<(bit+take))-(1<<bit))
			v >>= take
			pos += take
			left -= take
		}
	}
	return b
}

// readPacked reads n values of width bits each from b, which has exactly
// their bytes, into out.
func readPacked(b []byte, n int, width uint8, out []uint64) ([]uint64, error) {
	if n < 0 {
		return nil, fmt.Errorf("a packed array has the count %d, which is negative", n)
	}
	if width > 64 {
		return nil, fmt.Errorf("a packed array has values of %d bits, more than 64", width)
	}
	if len(b) != packedLen(n, width) {
		return nil, fmt.Errorf("a packed array of %d values of %d bits has %d bytes, and it has %d", n, width, len(b), packedLen(n, width))
	}
	if n*int(width)%8 != 0 && b[len(b)-1]>>(n*int(width)%8) != 0 {
		return nil, fmt.Errorf("a packed array has bits that are not zero after its last value")
	}
	if cap(out) < n {
		out = make([]uint64, 0, n)
	} else {
		out = out[:0]
	}
	pos := 0
	for range n {
		var v uint64
		got := 0
		for got < int(width) {
			byteAt, bit := pos/8, pos%8
			take := min(8-bit, int(width)-got)
			v |= uint64(b[byteAt]>>bit&byte(1<<take-1)) << got
			got += take
			pos += take
		}
		out = append(out, v)
	}
	return out, nil
}
