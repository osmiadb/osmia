package columnar

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
)

// The raw bytes of a column chunk, before zstd, hold the values of the rows
// of one row group that are not NULL, in the order of the rows. The kind of
// the column chooses the encoding:
//
//   - INT64, TIMESTAMP, DATE, INTERVAL, UINT64, and the sequence numbers and
//     the LSNs of the rows: intFixed and the 8 bytes of each value, or
//     intDelta and the zigzag varint of the difference of each value from
//     the one before it, the first from 0, whichever is smaller, intFixed on
//     a tie.
//   - FLOAT64: ALP, as alp.go describes it.
//   - DECIMAL(p, s): the value times 10^s, as 16 bytes of two's complement,
//     big endian. UUID: its 16 bytes.
//   - BOOL: 1 bit for each value, packed.
//   - STRING, and the tenant IDs of the rows: strDict when fewer than half
//     of the values are distinct, with the number of the distinct values,
//     each distinct value in the order of its first row as an unsigned
//     varint of its length and its bytes, the bits of an index, and the
//     index of the value of each row, packed; strPlain otherwise.
//   - Each other kind: strPlain, with the canonical payloads.
//
// strPlain is the unsigned varint of the length of each value, and then the
// bytes of the values, one after another. A packed array is in the order of
// bitpack.go. The encoder gives each list of values one encoding, and the
// decoder accepts no other: it encodes what it read again, and compares.

const (
	intFixed = 0
	intDelta = 1

	strPlain = 0
	strDict  = 1
)

// appendInts appends the encoding of the integers vs to b.
func appendInts(b []byte, vs []uint64) []byte {
	var delta []byte
	var prev uint64
	for _, v := range vs {
		d := int64(v - prev)
		delta = binary.AppendUvarint(delta, uint64(d<<1)^uint64(d>>63))
		prev = v
	}
	if len(delta) < 8*len(vs) {
		return append(append(b, intDelta), delta...)
	}
	b = append(b, intFixed)
	for _, v := range vs {
		b = binary.LittleEndian.AppendUint64(b, v)
	}
	return b
}

// readInts reads n integers from b, which holds exactly their encoding.
func readInts(b []byte, n int, out []uint64) ([]uint64, error) {
	if n < 0 {
		return nil, fmt.Errorf("the integers have the count %d, which is negative", n)
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("the integers have no mode")
	}
	mode, b := b[0], b[1:]
	switch mode {
	case intFixed:
		if len(b) != 8*n {
			return nil, fmt.Errorf("the %d fixed integers have %d bytes, and they have %d", n, len(b), 8*n)
		}
		if cap(out) < n {
			out = make([]uint64, 0, n)
		} else {
			out = out[:0]
		}
		for i := range n {
			out = append(out, binary.LittleEndian.Uint64(b[8*i:]))
		}
	case intDelta:
		if len(b) < n {
			return nil, fmt.Errorf("the %d integers of differences end early", n)
		}
		if cap(out) < n {
			out = make([]uint64, 0, n)
		} else {
			out = out[:0]
		}
		var prev uint64
		for range n {
			z, m := binary.Uvarint(b)
			if m <= 0 {
				return nil, fmt.Errorf("the %d integers of differences end early", n)
			}
			b = b[m:]
			prev += uint64(int64(z>>1) ^ -int64(z&1))
			out = append(out, prev)
		}
		if len(b) != 0 {
			return nil, fmt.Errorf("the %d integers of differences have %d more bytes", n, len(b))
		}
	default:
		return nil, fmt.Errorf("the integers have the mode %d, which is no mode", mode)
	}
	return out, nil
}

// appendStrings appends the encoding of the strings vs to b. dict allows the
// dictionary.
func appendStrings(b []byte, vs [][]byte, dict bool) []byte {
	if dict && len(vs) > 0 {
		index := map[string]uint64{}
		var order [][]byte
		ids := make([]uint64, len(vs))
		for i, v := range vs {
			id, ok := index[string(v)]
			if !ok {
				id = uint64(len(order))
				index[string(v)] = id
				order = append(order, v)
			}
			ids[i] = id
		}
		if 2*len(order) < len(vs) {
			b = append(b, strDict)
			b = binary.AppendUvarint(b, uint64(len(order)))
			for _, v := range order {
				b = binary.AppendUvarint(b, uint64(len(v)))
				b = append(b, v...)
			}
			width := uint8(bits.Len64(uint64(len(order) - 1)))
			b = append(b, width)
			return appendPacked(b, ids, width)
		}
	}
	b = append(b, strPlain)
	for _, v := range vs {
		b = binary.AppendUvarint(b, uint64(len(v)))
	}
	for _, v := range vs {
		b = append(b, v...)
	}
	return b
}

// readStrings reads n strings from b, which holds exactly their encoding.
// The strings point into b.
func readStrings(b []byte, n int, out [][]byte) ([][]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("the strings have the count %d, which is negative", n)
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("the strings have no mode")
	}
	mode, b := b[0], b[1:]
	switch mode {
	case strPlain:
		if len(b) < n {
			return nil, fmt.Errorf("the lengths of %d strings end early", n)
		}
		lengths := make([]uint64, 0, n)
		var total uint64
		for range n {
			l, m := binary.Uvarint(b)
			if m <= 0 || l > uint64(len(b)) {
				return nil, fmt.Errorf("the lengths of %d strings end early", n)
			}
			b = b[m:]
			total += l
			if total > uint64(len(b)) {
				return nil, fmt.Errorf("the %d strings have %d bytes, fewer than %d", n, len(b), total)
			}
			lengths = append(lengths, l)
		}
		if total != uint64(len(b)) {
			return nil, fmt.Errorf("the %d strings have %d bytes, and their lengths sum to %d", n, len(b), total)
		}
		if cap(out) < n {
			out = make([][]byte, 0, n)
		} else {
			out = out[:0]
		}
		for _, l := range lengths {
			out = append(out, b[:l:l])
			b = b[l:]
		}
	case strDict:
		d, m := binary.Uvarint(b)
		if m <= 0 || d == 0 || d > uint64(n) {
			return nil, fmt.Errorf("the dictionary of %d strings has no valid size", n)
		}
		b = b[m:]
		if uint64(len(b)) < d+1 {
			return nil, fmt.Errorf("the dictionary of %d strings ends early", n)
		}
		dict := make([][]byte, 0, d)
		for range d {
			l, m := binary.Uvarint(b)
			if m <= 0 || l > uint64(len(b)-m) {
				return nil, fmt.Errorf("the dictionary of %d strings ends early", n)
			}
			dict = append(dict, b[m:m+int(l):m+int(l)])
			b = b[m+int(l):]
		}
		if len(b) == 0 {
			return nil, fmt.Errorf("the dictionary of %d strings has no width of its indexes", n)
		}
		width := b[0]
		ids, err := readPacked(b[1:], n, width, nil)
		if err != nil {
			return nil, err
		}
		if cap(out) < n {
			out = make([][]byte, 0, n)
		} else {
			out = out[:0]
		}
		for _, id := range ids {
			if id >= d {
				return nil, fmt.Errorf("a string has the index %d in a dictionary of %d strings", id, d)
			}
			out = append(out, dict[id])
		}
	default:
		return nil, fmt.Errorf("the strings have the mode %d, which is no mode", mode)
	}
	return out, nil
}

// appendBits appends the bits of vs, packed, to b.
func appendBits(b []byte, vs []bool) []byte {
	u := make([]uint64, len(vs))
	for i, v := range vs {
		if v {
			u[i] = 1
		}
	}
	return appendPacked(b, u, 1)
}

// readBits reads n bits from b, which holds exactly their bytes.
func readBits(b []byte, n int) ([]bool, error) {
	u, err := readPacked(b, n, 1, nil)
	if err != nil {
		return nil, err
	}
	out := make([]bool, n)
	for i, v := range u {
		out[i] = v == 1
	}
	return out, nil
}

// appendValues appends the raw encoding of the canonical payloads ps of the
// kind kind to b.
func appendValues(b []byte, kind uint8, ps [][]byte) []byte {
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval:
		vs := make([]uint64, len(ps))
		for i, p := range ps {
			v, _ := binary.Varint(p)
			vs[i] = uint64(v)
		}
		return appendInts(b, vs)
	case kindUint64:
		vs := make([]uint64, len(ps))
		for i, p := range ps {
			vs[i], _ = binary.Uvarint(p)
		}
		return appendInts(b, vs)
	case kindFloat64:
		vs := make([]uint64, len(ps))
		for i, p := range ps {
			vs[i] = binary.BigEndian.Uint64(p)
		}
		return appendFloats(b, vs)
	case kindDecimal:
		for _, p := range ps {
			v := decimal16(p)
			b = append(b, v[:]...)
		}
		return b
	case kindUUID:
		for _, p := range ps {
			b = append(b, p...)
		}
		return b
	case kindBool:
		vs := make([]bool, len(ps))
		for i, p := range ps {
			vs[i] = p[0] == 1
		}
		return appendBits(b, vs)
	case kindString:
		return appendStrings(b, ps, true)
	}
	return appendStrings(b, ps, false)
}

// readValues reads the canonical payloads of n values of the kind kind from
// raw, which holds exactly their encoding, and checks that raw is the one
// encoding of those payloads.
func readValues(kind uint8, raw []byte, n int) ([][]byte, error) {
	ps, err := decodeValues(kind, raw, n)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(appendValues(nil, kind, ps), raw) {
		return nil, fmt.Errorf("the %d values of the kind %d are not in the one encoding of their values", n, kind)
	}
	return ps, nil
}

// decodeValues reads the canonical payloads of n values of the kind kind
// from raw.
func decodeValues(kind uint8, raw []byte, n int) ([][]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("the values have the count %d, which is negative", n)
	}
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval:
		vs, err := readInts(raw, n, nil)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, 0, n*binary.MaxVarintLen64)
		return slicesOf(len(vs), func(i int) []byte {
			start := len(buf)
			buf = binary.AppendVarint(buf, int64(vs[i]))
			return buf[start:len(buf):len(buf)]
		}), nil
	case kindUint64:
		vs, err := readInts(raw, n, nil)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, 0, n*binary.MaxVarintLen64)
		return slicesOf(len(vs), func(i int) []byte {
			start := len(buf)
			buf = binary.AppendUvarint(buf, vs[i])
			return buf[start:len(buf):len(buf)]
		}), nil
	case kindFloat64:
		vs, err := readFloats(raw, n, nil)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, 0, 8*n)
		return slicesOf(len(vs), func(i int) []byte {
			start := len(buf)
			buf = binary.BigEndian.AppendUint64(buf, vs[i])
			return buf[start:len(buf):len(buf)]
		}), nil
	case kindDecimal:
		if len(raw) != 16*n {
			return nil, fmt.Errorf("the %d DECIMAL values have %d bytes, and they have %d", n, len(raw), 16*n)
		}
		return slicesOf(n, func(i int) []byte { return decimalPayload(raw[16*i : 16*i+16 : 16*i+16]) }), nil
	case kindUUID:
		if len(raw) != 16*n {
			return nil, fmt.Errorf("the %d UUID values have %d bytes, and they have %d", n, len(raw), 16*n)
		}
		return slicesOf(n, func(i int) []byte { return raw[16*i : 16*i+16 : 16*i+16] }), nil
	case kindBool:
		vs, err := readBits(raw, n)
		if err != nil {
			return nil, err
		}
		return slicesOf(n, func(i int) []byte {
			if vs[i] {
				return boolTrue
			}
			return boolFalse
		}), nil
	}
	return readStrings(raw, n, nil)
}

// The payloads of the BOOL values.
var (
	boolFalse = []byte{0}
	boolTrue  = []byte{1}
)

// slicesOf returns the n slices that at gives.
func slicesOf(n int, at func(i int) []byte) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = at(i)
	}
	return out
}
