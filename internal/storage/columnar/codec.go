package columnar

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"

	"github.com/klauspost/compress/zstd"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// codec is the encoding of the values of a column chunk: one for each Kind
// of a user column, and one for each system column.
type codec uint8

// The codecs. A user column has the codec of the number of its colpart.Kind.
const (
	codecBool    = codec(colpart.KindBool)
	codecInt64   = codec(colpart.KindInt64)
	codecUint64  = codec(colpart.KindUint64)
	codecFloat64 = codec(colpart.KindFloat64)
	codecDecimal = codec(colpart.KindDecimal)
	codecBytes16 = codec(colpart.KindBytes16)
	codecString  = codec(colpart.KindString)
	// codecRowID is the Row IDs of the rows: the difference of each from
	// the one before it as a zigzag integer, as Frame-of-Reference integers.
	codecRowID codec = 8
	// codecPK is the encoded primary keys of the rows: plain strings.
	codecPK codec = 9
	// codecKVBytes is the sizes of the rows in the working memory of a
	// statement (Row.KVBytes):
	// Frame-of-Reference integers of at most 32 bits.
	codecKVBytes codec = 10
)

// The raw bytes of a column chunk, before zstd, are:
//
//	flags      1 byte: chunkNulls when a row is NULL, and chunkOversized
//	           when a STRING value is longer than MaxStringBytes
//	nulls      with chunkNulls: 1 bit for each row, packed, set for a NULL
//	oversized  with chunkOversized: 1 bit for each row, packed, set for a
//	           STRING value that the chunk does not hold
//	values     the values of the other rows, in the order of the rows
//
// The codec of the chunk gives the encoding of the values:
//
//   - BOOL: 1 bit for each value, packed.
//   - INT64 (also TIMESTAMP, DATE, and INTERVAL) and UINT64:
//     Frame-of-Reference. The lowest value in 8 bytes, the bits of each
//     difference from it in 1 byte, and the differences, packed in those
//     bits.
//   - FLOAT64: ALP.
//   - DECIMAL: the scale in 1 byte, then the 16 bytes of each value, big
//     endian: Hi, then Lo.
//   - UUID: the 16 bytes of each value.
//   - STRING and the primary keys: strPlain or strDict.
//   - The Row IDs: the zigzag difference of each from the one before it, the
//     first from 0, as Frame-of-Reference integers.
//   - The sizes in the KV Store: Frame-of-Reference integers.
//
// Integers in the values are little endian. The system columns have no flag
// set. Each list of values has one encoding: the decoder fails on any other
// bytes, so that a damaged chunk does not pass as a good one.
const (
	chunkNulls     = 1 << 0
	chunkOversized = 1 << 1
)

// The modes of a list of strings. strPlain is the length of each value as
// the shortest unsigned varint, then the bytes of the values one after
// another. strDict, which only STRING columns use, and only when twice the
// number of the distinct values is below the number of the values, is the
// number of the distinct values as an unsigned varint, each distinct value
// in the order of its first row as the unsigned varint of its length and its
// bytes, the bits of an index in 1 byte, and the index of the value of each
// row, packed.
const (
	strPlain = 0
	strDict  = 1
)

// MaxStringBytes is the longest STRING value that a column chunk holds. A
// longer value is oversized: the chunk marks its row, and a reader reads the
// value from the KV Store.
const MaxStringBytes = 256

// maxKeyBytes is the longest encoded primary key, and the longest tenant
// part of a key.
const maxKeyBytes = 4096

// bitset is a set of the rows of a Row Group.
type bitset [colpart.RowGroupRows / 64]uint64

func (b *bitset) set(i int)      { b[i>>6] |= 1 << (i & 63) }
func (b *bitset) has(i int) bool { return b[i>>6]&(1<<(i&63)) != 0 }
func (b *bitset) disjoint(o *bitset) bool {
	for i := range b {
		if b[i]&o[i] != 0 {
			return false
		}
	}
	return true
}

// strRef is a value in the strData of a block.
type strRef struct{ off, len uint32 }

// block is a column chunk of a Row Group, decoded: one value for each row,
// with a zero value at a row that nulls or oversized holds. A reader does
// not change a block once it decoded it, so a cache can share it.
type block struct {
	codec codec
	rows  int
	// scale is the scale of a DECIMAL chunk.
	scale                     uint8
	nulls, oversized          bitset
	nullCount, oversizedCount int

	bools  []bool
	i64    []int64
	u64    []uint64
	rowIDs []ids.RowID
	f64    []float64
	dec    []colpart.Decimal128
	b16    [][16]byte
	strs   []strRef
	// strData holds the bytes of strs.
	strData []byte

	// dict, ends, and order are memory that a decode of strings uses.
	dict  []strRef
	ends  []uint32
	order []uint16
}

// str returns the string of the row i.
func (b *block) str(i int) []byte {
	r := b.strs[i]
	return b.strData[r.off : r.off+r.len : r.off+r.len]
}

// present reports whether the chunk holds the value of the row i.
func (b *block) present(i int) bool { return !b.nulls.has(i) && !b.oversized.has(i) }

// blockOverhead is the bytes that a block counts for in a cache, on top of
// its values.
const blockOverhead = 512 + 2*len(bitset{})*8

// memSize returns the bytes that b counts for in a cache.
func (b *block) memSize() int64 {
	n := int64(blockOverhead)
	n += int64(cap(b.bools)) + 8*int64(cap(b.i64)+cap(b.u64)+cap(b.rowIDs)+cap(b.f64))
	n += 16 * int64(cap(b.dec)+cap(b.b16))
	n += 8*int64(cap(b.strs)+cap(b.dict)) + int64(cap(b.strData)) + 4*int64(cap(b.ends)) + 2*int64(cap(b.order))
	return n
}

// appendBlock appends the raw bytes of the chunk b to dst.
func appendBlock(dst []byte, b *block) ([]byte, error) {
	var flags byte
	if b.nullCount > 0 {
		flags |= chunkNulls
	}
	if b.oversizedCount > 0 {
		flags |= chunkOversized
	}
	dst = append(dst, flags)
	if b.nullCount > 0 {
		dst = appendBits(dst, &b.nulls, b.rows)
	}
	if b.oversizedCount > 0 {
		dst = appendBits(dst, &b.oversized, b.rows)
	}
	switch b.codec {
	case codecBool:
		vs := make([]uint64, 0, b.rows)
		for i := range b.rows {
			if b.present(i) {
				vs = append(vs, boolBit(b.bools[i]))
			}
		}
		return appendPacked(dst, vs, 1), nil
	case codecInt64:
		vs := make([]uint64, 0, b.rows)
		for i := range b.rows {
			if b.present(i) {
				vs = append(vs, uint64(b.i64[i])^1<<63)
			}
		}
		return appendFoR(dst, vs), nil
	case codecUint64, codecKVBytes:
		vs := make([]uint64, 0, b.rows)
		for i := range b.rows {
			if b.present(i) {
				vs = append(vs, b.u64[i])
			}
		}
		return appendFoR(dst, vs), nil
	case codecRowID:
		vs := make([]uint64, b.rows)
		var prev ids.RowID
		for i, v := range b.rowIDs[:b.rows] {
			d := int64(v - prev)
			vs[i] = uint64(d<<1) ^ uint64(d>>63)
			prev = v
		}
		return appendFoR(dst, vs), nil
	case codecFloat64:
		vs := make([]float64, 0, b.rows)
		for i := range b.rows {
			if b.present(i) {
				vs = append(vs, b.f64[i])
			}
		}
		return appendFloats(dst, vs), nil
	case codecDecimal:
		dst = append(dst, b.scale)
		for i := range b.rows {
			if b.present(i) {
				dst = binary.BigEndian.AppendUint64(dst, uint64(b.dec[i].Hi))
				dst = binary.BigEndian.AppendUint64(dst, b.dec[i].Lo)
			}
		}
		return dst, nil
	case codecBytes16:
		for i := range b.rows {
			if b.present(i) {
				dst = append(dst, b.b16[i][:]...)
			}
		}
		return dst, nil
	case codecString, codecPK:
		vs := make([][]byte, 0, b.rows)
		for i := range b.rows {
			if b.present(i) {
				vs = append(vs, b.str(i))
			}
		}
		return appendStrings(dst, vs, b.codec == codecString), nil
	}
	return dst, fmt.Errorf("a column chunk has the codec %d, which is no codec", b.codec)
}

func boolBit(v bool) uint64 {
	if v {
		return 1
	}
	return 0
}

// appendBits appends the first rows bits of s, packed, to dst.
func appendBits(dst []byte, s *bitset, rows int) []byte {
	vs := make([]uint64, rows)
	for i := range rows {
		if s.has(i) {
			vs[i] = 1
		}
	}
	return appendPacked(dst, vs, 1)
}

// readBits reads the bits of rows rows from the start of b into s, and
// returns the rest of b and the number of the bits that are set.
func readBits(b []byte, rows int, s *bitset) ([]byte, int, error) {
	n := packedLen(rows, 1)
	if len(b) < n {
		return nil, 0, fmt.Errorf("a bitmap of %d rows has %d bytes, fewer than %d", rows, len(b), n)
	}
	if err := checkPacked(b[:n], rows, 1); err != nil {
		return nil, 0, err
	}
	*s = bitset{}
	count := 0
	for i := range rows {
		if b[i>>3]>>(i&7)&1 == 1 {
			s.set(i)
			count++
		}
	}
	return b[n:], count, nil
}

// decodeBlock decodes the raw bytes of a column chunk of rows rows and of
// the codec c into dst. It checks each length in raw before it grows a slice
// of dst, so that a few damaged bytes cannot make it allocate the memory of
// a Row Group. dst keeps its memory between calls.
func decodeBlock(raw []byte, c codec, rows int, dst *block) error {
	if rows <= 0 || rows > colpart.RowGroupRows {
		return fmt.Errorf("a column chunk has %d rows, outside 1 to %d", rows, colpart.RowGroupRows)
	}
	if len(raw) == 0 {
		return errors.New("a column chunk has no flags")
	}
	dst.codec, dst.rows, dst.scale = c, rows, 0
	dst.nulls, dst.oversized, dst.nullCount, dst.oversizedCount = bitset{}, bitset{}, 0, 0
	flags, b := raw[0], raw[1:]
	allowed := byte(chunkNulls)
	switch c {
	case codecString:
		allowed |= chunkOversized
	case codecRowID, codecPK, codecKVBytes:
		allowed = 0
	case codecBool, codecInt64, codecUint64, codecFloat64, codecDecimal, codecBytes16:
	}
	if flags&^allowed != 0 {
		return fmt.Errorf("a column chunk of the codec %d has the flags %#x", c, flags)
	}
	var err error
	if flags&chunkNulls != 0 {
		if b, dst.nullCount, err = readBits(b, rows, &dst.nulls); err != nil {
			return err
		}
		if dst.nullCount == 0 {
			return errors.New("a column chunk has a bitmap of NULL rows with no row")
		}
	}
	if flags&chunkOversized != 0 {
		if b, dst.oversizedCount, err = readBits(b, rows, &dst.oversized); err != nil {
			return err
		}
		if dst.oversizedCount == 0 {
			return errors.New("a column chunk has a bitmap of oversized rows with no row")
		}
		if !dst.nulls.disjoint(&dst.oversized) {
			return errors.New("a column chunk has a row that is both NULL and oversized")
		}
	}
	n := rows - dst.nullCount - dst.oversizedCount
	switch c {
	case codecBool:
		if err := checkPacked(b, n, 1); err != nil {
			return err
		}
		dst.bools = grow(dst.bools, rows)
		u := unpacker{b: b, width: 1}
		for i := range n {
			dst.bools[i] = u.next() == 1
		}
		expand(dst, dst.bools)
	case codecInt64:
		f, err := checkFoR(b, n, math.MaxUint64)
		if err != nil {
			return err
		}
		dst.i64 = grow(dst.i64, rows)
		for i := range n {
			dst.i64[i] = int64(f.next() ^ 1<<63)
		}
		expand(dst, dst.i64)
	case codecUint64, codecKVBytes:
		limit := uint64(math.MaxUint64)
		if c == codecKVBytes {
			limit = math.MaxUint32
		}
		f, err := checkFoR(b, n, limit)
		if err != nil {
			return err
		}
		dst.u64 = grow(dst.u64, rows)
		for i := range n {
			dst.u64[i] = f.next()
		}
		expand(dst, dst.u64)
	case codecRowID:
		f, err := checkFoR(b, n, math.MaxUint64)
		if err != nil {
			return err
		}
		dst.rowIDs = grow(dst.rowIDs, rows)
		var prev uint64
		for i := range n {
			z := f.next()
			prev += uint64(int64(z>>1) ^ -int64(z&1))
			dst.rowIDs[i] = ids.RowID(prev)
		}
	case codecFloat64:
		if dst.f64, err = decodeFloats(b, n, rows, dst.f64); err != nil {
			return err
		}
		expand(dst, dst.f64)
	case codecDecimal:
		if len(b) < 1 || len(b)-1 != 16*n {
			return fmt.Errorf("the %d DECIMAL values have %d bytes, want %d", n, len(b), 1+16*n)
		}
		dst.scale, b = b[0], b[1:]
		dst.dec = grow(dst.dec, rows)
		for i := range n {
			dst.dec[i] = colpart.Decimal128{Hi: int64(binary.BigEndian.Uint64(b[16*i:])), Lo: binary.BigEndian.Uint64(b[16*i+8:])}
		}
		expand(dst, dst.dec)
	case codecBytes16:
		if len(b) != 16*n {
			return fmt.Errorf("the %d UUID values have %d bytes, want %d", n, len(b), 16*n)
		}
		dst.b16 = grow(dst.b16, rows)
		for i := range n {
			copy(dst.b16[i][:], b[16*i:])
		}
		expand(dst, dst.b16)
	case codecString, codecPK:
		if err := decodeStrings(b, n, rows, c, dst); err != nil {
			return err
		}
		expand(dst, dst.strs)
	default:
		return fmt.Errorf("a column chunk has the codec %d, which is no codec", c)
	}
	return nil
}

// expand moves the values of the rows that dst holds, which are at the
// start of vs, to the index of their rows, and puts a zero value at the
// other rows. vs has room for each row.
func expand[E any](dst *block, vs []E) {
	if dst.nullCount == 0 && dst.oversizedCount == 0 {
		return
	}
	var zero E
	j := dst.rows - dst.nullCount - dst.oversizedCount - 1
	for i := dst.rows - 1; i >= 0; i-- {
		if dst.present(i) {
			vs[i] = vs[j]
			j--
		} else {
			vs[i] = zero
		}
	}
}

// appendFoR appends the Frame-of-Reference encoding of vs to dst.
func appendFoR(dst []byte, vs []uint64) []byte {
	var base, hi uint64
	if len(vs) > 0 {
		base, hi = slices.Min(vs), slices.Max(vs)
	}
	width := widthOf(hi - base)
	dst = binary.LittleEndian.AppendUint64(dst, base)
	dst = append(dst, width)
	packed := make([]uint64, len(vs))
	for i, v := range vs {
		packed[i] = v - base
	}
	return appendPacked(dst, packed, width)
}

// forInts reads Frame-of-Reference integers one after another.
type forInts struct {
	base uint64
	u    unpacker
}

func (f *forInts) next() uint64 { return f.base + f.u.next() }

// checkFoR checks that b holds exactly the encoding of n Frame-of-Reference
// integers, each at most limit, and returns their reader.
func checkFoR(b []byte, n int, limit uint64) (forInts, error) {
	if len(b) < 9 {
		return forInts{}, fmt.Errorf("the %d integers have %d bytes, fewer than their header", n, len(b))
	}
	base, width := binary.LittleEndian.Uint64(b), b[8]
	b = b[9:]
	if err := checkPacked(b, n, width); err != nil {
		return forInts{}, err
	}
	lo, hi := uint64(math.MaxUint64), uint64(0)
	u := unpacker{b: b, width: width}
	for range n {
		p := u.next()
		lo, hi = min(lo, p), max(hi, p)
	}
	if n == 0 {
		if base != 0 || width != 0 {
			return forInts{}, fmt.Errorf("no integer has the base %d and %d bits, want 0 and 0", base, width)
		}
	} else if lo != 0 || widthOf(hi) != width {
		return forInts{}, fmt.Errorf("the %d integers have the base %d and %d bits, which are not the lowest", n, base, width)
	}
	if n > 0 && (hi > limit || base > limit-hi) {
		return forInts{}, fmt.Errorf("the %d integers have a value above %d", n, limit)
	}
	return forInts{base: base, u: unpacker{b: b, width: width}}, nil
}

// appendStrings appends the encoding of the strings vs to dst. dict allows
// strDict.
func appendStrings(dst []byte, vs [][]byte, dict bool) []byte {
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
			dst = append(dst, strDict)
			dst = binary.AppendUvarint(dst, uint64(len(order)))
			for _, v := range order {
				dst = binary.AppendUvarint(dst, uint64(len(v)))
				dst = append(dst, v...)
			}
			width := widthOf(uint64(len(order) - 1))
			dst = append(dst, width)
			return appendPacked(dst, ids, width)
		}
	}
	dst = append(dst, strPlain)
	for _, v := range vs {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
	}
	for _, v := range vs {
		dst = append(dst, v...)
	}
	return dst
}

// readLength reads a length of at most limit, as the shortest unsigned
// varint, from the start of b.
func readLength(b []byte, limit uint64) (uint64, int, error) {
	v, m := binary.Uvarint(b)
	if m <= 0 || m != uvarintLen(v) {
		return 0, 0, errors.New("a length is not a shortest unsigned varint")
	}
	if v > limit {
		return 0, 0, fmt.Errorf("a string has %d bytes, more than %d", v, limit)
	}
	return v, m, nil
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// decodeStrings reads n strings of the codec c from b, which holds exactly
// their encoding, into dst.strs and dst.strData. The strings point into b.
func decodeStrings(b []byte, n, rows int, c codec, dst *block) error {
	limit := uint64(MaxStringBytes)
	if c == codecPK {
		limit = maxKeyBytes
	}
	if len(b) == 0 {
		return errors.New("the strings have no mode")
	}
	mode := b[0]
	dst.strData = b
	switch {
	case mode == strPlain:
		return decodePlain(b, n, rows, limit, c == codecString, dst)
	case mode == strDict && c == codecString:
		return decodeDict(b, n, rows, dst)
	}
	return fmt.Errorf("the strings of the codec %d have the mode %d", c, mode)
}

// decodePlain reads n strPlain strings from b, which starts with the mode.
// distinct says that the encoder would choose strDict when fewer than half of
// the strings are distinct. It checks the lengths, and the number of the
// distinct strings, before it grows a slice by rows: the check uses memory
// of a few bytes for each string, and each string has a byte of b.
func decodePlain(b []byte, n, rows int, limit uint64, distinct bool, dst *block) error {
	if len(b)-1 < n {
		return fmt.Errorf("the lengths of %d strings end early", n)
	}
	pos := 1
	var total uint64
	for range n {
		l, m, err := readLength(b[pos:], limit)
		if err != nil {
			return err
		}
		pos += m
		total += l
	}
	if total != uint64(len(b)-pos) {
		return fmt.Errorf("the %d strings have %d bytes, and their lengths sum to %d", n, len(b)-pos, total)
	}
	data := uint32(pos)
	if distinct && n > 0 {
		// ends holds the end of each string in b, so the string i is
		// b[ends[i-1]:ends[i]], with ends[-1] at data.
		dst.ends = grow(dst.ends, n)
		end, at := data, 1
		for i := range n {
			l, m, _ := readLength(b[at:], limit)
			at += m
			end += uint32(l)
			dst.ends[i] = end
		}
		ends := dst.ends
		str := func(i uint16) []byte {
			start := data
			if i > 0 {
				start = ends[i-1]
			}
			return b[start:ends[i]]
		}
		dst.order = grow(dst.order, n)
		for i := range dst.order {
			dst.order[i] = uint16(i)
		}
		if d := countDistinct(dst.order, str); 2*d < n {
			return fmt.Errorf("the %d strings have %d distinct values, which strDict holds", n, d)
		}
	}
	dst.strs = grow(dst.strs, rows)
	pos = 1
	for i := range n {
		l, m, _ := readLength(b[pos:], limit)
		pos += m
		dst.strs[i] = strRef{off: data, len: uint32(l)}
		data += uint32(l)
	}
	return nil
}

// decodeDict reads n strDict strings from b, which starts with the mode. It
// checks each part of b, and each index, before it grows a slice by n.
func decodeDict(b []byte, n, rows int, dst *block) error {
	pos := 1
	d, m := binary.Uvarint(b[pos:])
	if m <= 0 || m != uvarintLen(d) || d == 0 || 2*d >= uint64(n) {
		return fmt.Errorf("the dictionary of %d strings has no valid size", n)
	}
	pos += m
	entries := pos
	for range d {
		l, m, err := readLength(b[pos:], MaxStringBytes)
		if err != nil {
			return err
		}
		if l > uint64(len(b)-pos-m) {
			return fmt.Errorf("the dictionary of %d strings ends early", n)
		}
		pos += m + int(l)
	}
	if pos >= len(b) {
		return fmt.Errorf("the dictionary of %d strings has no width of its indexes", n)
	}
	width := b[pos]
	pos++
	if width != widthOf(d-1) {
		return fmt.Errorf("the dictionary of %d values has indexes of %d bits, want %d", d, width, widthOf(d-1))
	}
	packed := b[pos:]
	if err := checkPacked(packed, n, width); err != nil {
		return err
	}
	var next uint64
	u := unpacker{b: packed, width: width}
	for i := range n {
		id := u.next()
		if id > next || id >= d {
			return fmt.Errorf("the string of the row %d has the index %d, and the next new index is %d of %d", i, id, next, d)
		}
		if id == next {
			next++
		}
	}
	if next != d {
		return fmt.Errorf("the rows use %d of the %d values of the dictionary", next, d)
	}
	dst.dict = grow(dst.dict, int(d))
	pos = entries
	for i := range dst.dict {
		l, m, _ := readLength(b[pos:], MaxStringBytes)
		dst.dict[i] = strRef{off: uint32(pos + m), len: uint32(l)}
		pos += m + int(l)
	}
	dst.order = grow(dst.order, int(d))
	for i := range dst.order {
		dst.order[i] = uint16(i)
	}
	dict := dst.dict
	if countDistinct(dst.order, func(i uint16) []byte {
		r := dict[i]
		return b[r.off : r.off+r.len]
	}) != int(d) {
		return fmt.Errorf("the dictionary of %d strings has a value twice", n)
	}
	dst.strs = grow(dst.strs, rows)
	u = unpacker{b: packed, width: width}
	for i := range n {
		dst.strs[i] = dict[u.next()]
	}
	return nil
}

// countDistinct returns the number of distinct strings that at gives for the
// indexes of order. It sorts order.
func countDistinct(order []uint16, at func(uint16) []byte) int {
	slices.SortFunc(order, func(a, b uint16) int { return bytes.Compare(at(a), at(b)) })
	d := 0
	for i := range order {
		if i == 0 || !bytes.Equal(at(order[i-1]), at(order[i])) {
			d++
		}
	}
	return d
}

// chunkRawMax is the most raw bytes of a column chunk: a Row Group of the
// longest primary keys, with room for the flags, the bitmaps, and the mode.
const chunkRawMax = colpart.RowGroupRows*(maxKeyBytes+3) + 4096

// codecs keeps the zstd encoders and decoders between the calls, so that a
// call has one of its own. An encoder and a decoder each take a concurrency
// of 1, and the package uses only EncodeAll and DecodeAll, so they start no
// goroutine. The encoder has a fixed level and no checksum of its own: the
// CRC-32C of the chunk covers the frame. So the same raw bytes give the
// same frame.
//
// The codecs keep the idle encoders and decoders in lists of their own, not
// in a sync.Pool, so that they go with the Store that owns them. Each list
// holds at most codecsIdleMax items.
type codecs struct {
	mu       sync.Mutex
	encoders []*zstd.Encoder
	decoders []*zstd.Decoder
}

// codecsIdleMax is the most idle encoders, and the most idle decoders, that
// codecs keep.
const codecsIdleMax = 8

func (c *codecs) encoder() *zstd.Encoder {
	c.mu.Lock()
	if n := len(c.encoders); n > 0 {
		e := c.encoders[n-1]
		c.encoders[n-1] = nil
		c.encoders = c.encoders[:n-1]
		c.mu.Unlock()
		return e
	}
	c.mu.Unlock()
	e, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
		zstd.WithZeroFrames(true),
		zstd.WithLowerEncoderMem(true))
	if err != nil {
		// Invariant: all encoder options are valid package constants.
		panic(fmt.Sprintf("columnar: make a zstd encoder: %v", err))
	}
	return e
}

func (c *codecs) releaseEncoder(e *zstd.Encoder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.encoders) < codecsIdleMax {
		c.encoders = append(c.encoders, e)
	}
}

func (c *codecs) decoder() *zstd.Decoder {
	c.mu.Lock()
	if n := len(c.decoders); n > 0 {
		d := c.decoders[n-1]
		c.decoders[n-1] = nil
		c.decoders = c.decoders[:n-1]
		c.mu.Unlock()
		return d
	}
	c.mu.Unlock()
	d, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(chunkRawMax),
		zstd.WithDecoderMaxWindow(zstdWindowMax),
		zstd.WithDecoderLowmem(true))
	if err != nil {
		// Invariant: all decoder options are valid package constants.
		panic(fmt.Sprintf("columnar: make a zstd decoder: %v", err))
	}
	return d
}

func (c *codecs) releaseDecoder(d *zstd.Decoder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.decoders) < codecsIdleMax {
		c.decoders = append(c.decoders, d)
	}
}

// compress appends the zstd frame of raw to dst.
func (c *codecs) compress(dst, raw []byte) []byte {
	e := c.encoder()
	defer c.releaseEncoder(e)
	return e.EncodeAll(raw, dst)
}

// zstdBlockMax is the largest decompressed size of a zstd block.
const zstdBlockMax = 1 << 17

// zstdWindowMax is the largest window of a frame that decompress reads: the
// window of a frame header without the content size that holds a chunk of
// chunkRawMax bytes.
const zstdWindowMax = 1 << 26

// decompress returns the n raw bytes of the zstd frame src. It fails when
// the frame holds another number of bytes. It checks the frame header and
// the sizes of the blocks first. Then it grows the output by the bytes that
// the blocks give, and never by n, so that a few damaged bytes that name a
// large n, or blocks that give fewer bytes than their sizes allow, fail
// without the memory of n bytes. The decoder grows its output to the content
// size that a frame header names, so decompress gives it the blocks of src
// after a header with no content size.
func (c *codecs) decompress(src []byte, n int) ([]byte, error) {
	if n < 0 || n > chunkRawMax {
		return nil, fmt.Errorf("a column chunk has %d raw bytes, outside 0 to %d", n, chunkRawMax)
	}
	var h zstd.Header
	rem, err := h.DecodeAndStrip(src)
	if err != nil {
		return nil, fmt.Errorf("decompress a column chunk of %d bytes: %w", n, err)
	}
	if h.Skippable || h.DictionaryID != 0 || (h.HasFCS && h.FrameContentSize != uint64(n)) {
		return nil, fmt.Errorf("the zstd frame of a column chunk does not name %d raw bytes", n)
	}
	blocks := rem
	var minOut, maxOut uint64
	for {
		if len(rem) < 3 {
			return nil, fmt.Errorf("a column chunk of %d raw bytes ends before a block", n)
		}
		bh := uint32(rem[0]) | uint32(rem[1])<<8 | uint32(rem[2])<<16
		rem = rem[3:]
		last := bh&1 != 0
		bsize := int(bh >> 3)
		var need int
		var blockMin, blockMax uint64
		switch (bh >> 1) & 3 {
		case 0:
			need, blockMin, blockMax = bsize, uint64(bsize), uint64(bsize)
		case 1:
			need, blockMin, blockMax = 1, uint64(bsize), uint64(bsize)
		case 2:
			need, blockMax = bsize, zstdBlockMax
		default:
			return nil, fmt.Errorf("a column chunk of %d raw bytes has a zstd block of the reserved type", n)
		}
		if bsize > zstdBlockMax || need > len(rem) {
			return nil, fmt.Errorf("a column chunk of %d raw bytes ends in a zstd block", n)
		}
		rem = rem[need:]
		minOut += blockMin
		maxOut += blockMax
		if minOut > uint64(n) {
			return nil, fmt.Errorf("the zstd frame of a column chunk holds more than %d raw bytes", n)
		}
		if last {
			break
		}
	}
	trail := 0
	if h.HasCheckSum {
		trail = 4
	}
	if len(rem) != trail || maxOut < uint64(n) {
		return nil, fmt.Errorf("the zstd frame of a column chunk does not hold %d raw bytes", n)
	}
	frame := make([]byte, 0, 6+len(blocks))
	frame = append(appendSizelessHeader(frame, &h, src, n), blocks...)
	d := c.decoder()
	defer c.releaseDecoder(d)
	// The output starts with room for a few bytes of each byte of src, and
	// grows past that only by the bytes that the blocks give.
	out, err := d.DecodeAll(frame, make([]byte, 0, min(n, 4*len(src))))
	if err != nil {
		return nil, fmt.Errorf("decompress a column chunk of %d raw bytes: %w", n, err)
	}
	if len(out) != n {
		return nil, fmt.Errorf("a column chunk holds %d raw bytes, and its Row Group names %d", len(out), n)
	}
	return out, nil
}

// appendSizelessHeader appends to dst the header h of the zstd frame src of
// n raw bytes, without the content size and without a dictionary. It keeps
// the window and the checksum flag of src. The window of a single segment
// frame is its content size, so its header gets the smallest window of at
// least n bytes.
func appendSizelessHeader(dst []byte, h *zstd.Header, src []byte, n int) []byte {
	var fhd byte
	if h.HasCheckSum {
		fhd |= 1 << 2
	}
	window := src[5]
	if h.SingleSegment {
		// A window is 2^(10+e) bytes for the exponent e in its top 5 bits.
		window = byte(max(0, bits.Len(uint(max(n, 1)-1))-10)) << 3
	}
	return append(append(dst, src[:4]...), fhd, window)
}
