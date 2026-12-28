// Package rowvalue owns the binary framing of table_row values, out-of-line
// row_cell marks, row_cell key derivation, and the catalog-free counted size of
// stored KV entries.
//
// Invariants:
//   - Row ID prefixes start with RowIDTag (0x00) followed by a positive
//     shortest-form unsigned varint.
//   - Fields appear in strictly ascending column ID order with shortest-form
//     unsigned varints. A field header of 0 encodes NULL; 1..MarkHeaderBase-1
//     encodes an inline payload of header-1 bytes; MarkHeaderBase or greater
//     encodes an external cell mark of header-MarkHeaderBase bytes.
//   - An external cell mark encodes shortest-form encodedLength (> 0),
//     shortest-form memorySize (<= math.MaxInt64), a 32-byte SHA-256 digest, and
//     optionally a 64-byte prefix for STRING columns (only when
//     encodedLength >= MarkStringPrefixBytes).
//   - A row_cell key replaces the leading table_row tag (0x01) with row_cell
//     (0x2c) and appends the 4-byte big-endian non-zero uint32 column ID.
//   - CountedSize returns 0 for row_cell entries, the inline-equivalent entry
//     size for valid table_row entries (falling back to physical bytes when a
//     table_row value cannot be walked), and len(key)+len(value) for all other
//     keys.
package rowvalue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// RowIDTag introduces the optional internal row ID prefix on a table_row
	// value.
	RowIDTag byte = 0x00

	// MarkHeaderBase separates inline field headers from external cell mark
	// headers. A field with header >= MarkHeaderBase stores a mark of
	// header-MarkHeaderBase bytes.
	MarkHeaderBase uint64 = 1 << 26

	// MarkDigestBytes is the byte length of the SHA-256 digest inside a mark.
	MarkDigestBytes = 32

	// MarkStringPrefixBytes is the byte length of the leading STRING prefix
	// stored inside a mark for STRING columns so ZoneMaps need no cell read.
	MarkStringPrefixBytes = 64

	// CellColumnIDBytes is the fixed big-endian width of the column ID suffix
	// appended to a row_cell key.
	CellColumnIDBytes = 4
)

// Field is one framed column entry sliced from a table_row value.
type Field struct {
	ID      uint64
	Header  uint64
	Raw     []byte
	Payload []byte
}

// IsNull reports whether f encodes SQL NULL.
func (f Field) IsNull() bool { return f.Header == 0 }

// IsMark reports whether f encodes an out-of-line cell mark.
func (f Field) IsMark() bool { return f.Header >= MarkHeaderBase }

// Mark is the inline metadata stored inside a table_row field whose payload
// resides in a row_cell entry.
type Mark struct {
	EncodedLength uint64
	MemorySize    uint64
	SHA256        [MarkDigestBytes]byte
	StringPrefix  [MarkStringPrefixBytes]byte
	HasPrefix     bool
}

// Uvarint decodes a shortest-form unsigned varint from the start of b.
// It returns (0, 0) when b is empty, truncated, overflows uint64, or is not in
// shortest canonical form.
func Uvarint(b []byte) (v uint64, n int) {
	v, n = binary.Uvarint(b)
	if n <= 0 || n != UvarintLen(v) {
		return 0, 0
	}
	return v, n
}

// UvarintLen returns the byte length of v encoded as an unsigned varint.
func UvarintLen(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }

// Varint decodes a shortest-form signed zigzag varint occupying all of b.
func Varint(b []byte) (int64, error) {
	v, n := binary.Varint(b)
	if n <= 0 || n != len(b) || n != VarintLen(v) {
		return 0, fmt.Errorf("the %d bytes are not a varint in its shortest form", len(b))
	}
	return v, nil
}

// VarintLen returns the byte length of v encoded as a signed zigzag varint.
func VarintLen(v int64) int { return UvarintLen(uint64(v)<<1 ^ uint64(v>>63)) }

// DecodeRowIDPrefix parses an optional [0x00, uvarint(rowID)] prefix at the
// start of value. When absent, it returns (0, value, nil).
func DecodeRowIDPrefix(value []byte) (rowID uint64, rest []byte, err error) {
	if len(value) == 0 || value[0] != RowIDTag {
		return 0, value, nil
	}
	id, n := Uvarint(value[1:])
	if n == 0 || id == 0 {
		return 0, nil, errors.New("the row ID prefix after tag 0 is not a positive varint in its shortest form")
	}
	return id, value[1+n:], nil
}

// AppendRowIDPrefix returns a new slice containing [0x00, uvarint(rowID)]
// followed by value.
func AppendRowIDPrefix(value []byte, rowID uint64) []byte {
	prefixLen := 1 + UvarintLen(rowID)
	out := make([]byte, prefixLen+len(value))
	out[0] = RowIDTag
	binary.PutUvarint(out[1:], rowID)
	copy(out[prefixLen:], value)
	return out
}

// CutField parses the next field from rest (a suffix of value) enforcing a
// strictly increasing column ID after last.
func CutField(value, rest []byte, last uint64) (Field, []byte, error) {
	at := len(value) - len(rest)
	id, n := Uvarint(rest)
	switch {
	case n == 0:
		return Field{}, nil, fmt.Errorf("the column ID of the field at the position %d is not a varint in its shortest form", at)
	case id == 0:
		return Field{}, nil, fmt.Errorf("the field at the position %d has the column ID 0", at)
	case id <= last:
		return Field{}, nil, fmt.Errorf("the field at the position %d has the column ID %d after the column ID %d", at, id, last)
	}
	afterID := rest[n:]
	header, hn := Uvarint(afterID)
	if hn == 0 {
		return Field{}, nil, fmt.Errorf("the header of the field of the column ID %d is not a varint in its shortest form", id)
	}
	afterHdr := afterID[hn:]
	var payloadLen uint64
	switch {
	case header == 0:
		payloadLen = 0
	case header >= MarkHeaderBase:
		payloadLen = header - MarkHeaderBase
	default:
		payloadLen = header - 1
	}
	if payloadLen > uint64(len(afterHdr)) {
		return Field{}, nil, fmt.Errorf("the field of the column ID %d has %d bytes, and the value has %d bytes after its header", id, payloadLen, len(afterHdr))
	}
	payload := afterHdr[:payloadLen]
	next := afterHdr[payloadLen:]
	raw := rest[:n+hn+int(payloadLen)]
	return Field{ID: id, Header: header, Raw: raw, Payload: payload}, next, nil
}

// AppendMark appends the canonical binary representation of m to dst.
func AppendMark(dst []byte, m Mark) []byte {
	dst = binary.AppendUvarint(dst, m.EncodedLength)
	dst = binary.AppendUvarint(dst, m.MemorySize)
	dst = append(dst, m.SHA256[:]...)
	if m.HasPrefix {
		dst = append(dst, m.StringPrefix[:]...)
	}
	return dst
}

// DecodeMark decodes an external cell mark payload. It performs zero heap
// allocations.
func DecodeMark(b []byte) (Mark, error) {
	encLen, n1 := Uvarint(b)
	if n1 == 0 || encLen == 0 || encLen == math.MaxUint64 {
		return Mark{}, errors.New("the encoded length of the cell mark is not a positive varint in its shortest form")
	}
	memSize, n2 := Uvarint(b[n1:])
	if n2 == 0 || memSize > math.MaxInt64 {
		return Mark{}, errors.New("the memory size of the cell mark is not a valid varint in its shortest form")
	}
	rest := b[n1+n2:]
	m := Mark{EncodedLength: encLen, MemorySize: memSize}
	switch len(rest) {
	case MarkDigestBytes:
		copy(m.SHA256[:], rest)
	case MarkDigestBytes + MarkStringPrefixBytes:
		if encLen < MarkStringPrefixBytes {
			return Mark{}, fmt.Errorf("the cell mark carries a %d-byte string prefix for an encoded length of %d bytes", MarkStringPrefixBytes, encLen)
		}
		copy(m.SHA256[:], rest[:MarkDigestBytes])
		copy(m.StringPrefix[:], rest[MarkDigestBytes:])
		m.HasPrefix = true
	default:
		return Mark{}, fmt.Errorf("the cell mark trailer has %d bytes, want %d or %d", len(rest), MarkDigestBytes, MarkDigestBytes+MarkStringPrefixBytes)
	}
	return m, nil
}

// EncodeMarkField appends a full framed mark field (column ID, mark header,
// and mark body) to dst.
func EncodeMarkField(dst []byte, colID uint32, m Mark) []byte {
	bodyLen := UvarintLen(m.EncodedLength) + UvarintLen(m.MemorySize) + MarkDigestBytes
	if m.HasPrefix {
		bodyLen += MarkStringPrefixBytes
	}
	dst = binary.AppendUvarint(dst, uint64(colID))
	dst = binary.AppendUvarint(dst, MarkHeaderBase+uint64(bodyLen))
	return AppendMark(dst, m)
}

// FindMark returns the external cell mark for colID in value, or none when
// colID is absent, NULL, or stored inline. It stops as soon as fields reach
// colID.
func FindMark(value []byte, colID uint32) (opt.Val[Mark], error) {
	_, rest, err := DecodeRowIDPrefix(value)
	if err != nil {
		return opt.None[Mark](), err
	}
	var last uint64
	for len(rest) > 0 {
		f, after, err := CutField(value, rest, last)
		if err != nil {
			return opt.None[Mark](), err
		}
		last, rest = f.ID, after
		if f.ID < uint64(colID) {
			continue
		}
		if f.ID > uint64(colID) || !f.IsMark() {
			return opt.None[Mark](), nil
		}
		m, err := DecodeMark(f.Payload)
		if err != nil {
			return opt.None[Mark](), err
		}
		return opt.Some(m), nil
	}
	return opt.None[Mark](), nil
}

// WalkMarks invokes fn for every external cell mark in value in ascending
// column ID order.
func WalkMarks(value []byte, fn func(colID uint32, m Mark) error) error {
	_, rest, err := DecodeRowIDPrefix(value)
	if err != nil {
		return err
	}
	var last uint64
	for len(rest) > 0 {
		f, after, err := CutField(value, rest, last)
		if err != nil {
			return err
		}
		last, rest = f.ID, after
		if !f.IsMark() {
			continue
		}
		if f.ID > math.MaxUint32 {
			return fmt.Errorf("the cell mark has the column ID %d, above uint32", f.ID)
		}
		m, err := DecodeMark(f.Payload)
		if err != nil {
			return err
		}
		if err := fn(uint32(f.ID), m); err != nil {
			return err
		}
	}
	return nil
}

// CellKey builds the row_cell key for colID of the table row at rowKey.
func CellKey(rowKey []byte, colID uint32) ([]byte, error) {
	if len(rowKey) < 2 || rowKey[0] != keys.TableRow.Tag()[0] {
		return nil, fmt.Errorf("build row_cell key: invalid table_row key of %d bytes", len(rowKey))
	}
	if colID == 0 {
		return nil, errors.New("build row_cell key: column ID must be positive")
	}
	out := make([]byte, len(rowKey)+CellColumnIDBytes)
	out[0] = keys.RowCell.Tag()[0]
	copy(out[1:], rowKey[1:])
	binary.BigEndian.PutUint32(out[len(rowKey):], colID)
	return out, nil
}

// DecodeCellKey validates cellKey and returns the table_row key body (bytes
// after the leading tag) and the column ID without allocating.
func DecodeCellKey(cellKey []byte) (rowKeyTail []byte, colID uint32, err error) {
	if len(cellKey) < 2+CellColumnIDBytes || cellKey[0] != keys.RowCell.Tag()[0] {
		return nil, 0, fmt.Errorf("decode row_cell key: invalid key of %d bytes", len(cellKey))
	}
	tailEnd := len(cellKey) - CellColumnIDBytes
	colID = binary.BigEndian.Uint32(cellKey[tailEnd:])
	if colID == 0 {
		return nil, 0, errors.New("decode row_cell key: column ID is 0")
	}
	return cellKey[1:tailEnd], colID, nil
}

// WriteRowKeyFromCellKey writes the table_row key corresponding to cellKey into
// dst[:0] and returns the resulting slice and column ID.
func WriteRowKeyFromCellKey(dst, cellKey []byte) ([]byte, uint32, error) {
	tail, colID, err := DecodeCellKey(cellKey)
	if err != nil {
		return nil, 0, err
	}
	dst = append(dst[:0], keys.TableRow.Tag()[0])
	dst = append(dst, tail...)
	return dst, colID, nil
}

// CountedValueSize returns the inline-equivalent byte length of a table_row
// value. If value cannot be walked or overflows int64, it returns len(value).
func CountedValueSize(value []byte) int64 {
	_, rest, err := DecodeRowIDPrefix(value)
	if err != nil {
		return int64(len(value))
	}
	total := uint64(len(value) - len(rest))
	var last uint64
	for len(rest) > 0 {
		f, after, err := CutField(value, rest, last)
		if err != nil {
			return int64(len(value))
		}
		last, rest = f.ID, after
		var add uint64
		if f.IsMark() {
			m, err := DecodeMark(f.Payload)
			if err != nil {
				return int64(len(value))
			}
			hdr := uint64(UvarintLen(f.ID)) + uint64(UvarintLen(m.EncodedLength+1))
			if m.EncodedLength > math.MaxInt64-hdr {
				return int64(len(value))
			}
			add = hdr + m.EncodedLength
		} else {
			add = uint64(len(f.Raw))
		}
		if add > math.MaxInt64-total {
			return int64(len(value))
		}
		total += add
	}
	return int64(total)
}

// CountedSize returns the counted stored size of a KV entry without needing a
// catalog: for table_row keys it returns len(key) plus the inline-equivalent
// length of value (falling back to physical size if value cannot be walked);
// for row_cell keys it returns 0; for all other keys it returns
// len(key)+len(value).
func CountedSize(key, value []byte) int64 {
	kind, ok := keys.KindOf(key)
	if ok {
		if kind == keys.RowCell {
			return 0
		}
		if kind == keys.TableRow {
			valSize := CountedValueSize(value)
			if valSize > math.MaxInt64-int64(len(key)) {
				return int64(len(key) + len(value))
			}
			return int64(len(key)) + valSize
		}
	}
	return int64(len(key) + len(value))
}
