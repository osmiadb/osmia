package colpart

import (
	"encoding/binary"
	"math"
)

// The bounds of a ZoneMap encode a value of each Kind so that bytes.Compare
// orders two encoded values as SQL orders the values. A reader encodes the
// value of a literal with the same function to compare it with Min and Max.
//
//   - KindBool: one byte, 0 for false and 1 for true.
//   - KindInt64 (also TIMESTAMP, DATE, and INTERVAL): 8 bytes, big endian,
//     with the sign bit flipped.
//   - KindUint64: 8 bytes, big endian.
//   - KindFloat64: 8 bytes, big endian: the bits of a positive value with the
//     sign bit set, and the bits of a negative value all flipped. -0 encodes
//     as +0, because SQL finds them equal.
//   - KindDecimal: 16 bytes, big endian: Hi with the sign bit flipped, then
//     Lo. The scale is the Scale of the column, so a reader encodes a
//     literal at that scale.
//   - KindBytes16: the 16 bytes.
//   - KindString: the UTF-8 bytes. Min and Max hold at most
//     ZoneStringBoundBytes bytes: Min is a prefix of the least value, and Max
//     is a prefix of the greatest value with its last byte raised by one, so
//     that each value of the column is between Min and Max. A reader compares
//     the whole bytes of a literal with them.

// ZoneStringBoundBytes is the most bytes of the Min and the Max of a ZoneMap
// of a STRING column.
const ZoneStringBoundBytes = 64

// MaxStringBytes is the longest STRING value that a column chunk holds. A
// longer value is oversized: the chunk marks its row, and a reader reads the
// value from the KV Store.
const MaxStringBytes = 256

// BoolBound returns the encoding of v in a ZoneMap.
func BoolBound(v bool) []byte {
	if v {
		return []byte{1}
	}
	return []byte{0}
}

// Int64Bound returns the encoding of v in a ZoneMap.
func Int64Bound(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v)^1<<63)
}

// Uint64Bound returns the encoding of v in a ZoneMap.
func Uint64Bound(v uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, v)
}

// Float64Bound returns the encoding of v in a ZoneMap.
func Float64Bound(v float64) []byte {
	if v == 0 {
		v = 0
	}
	b := math.Float64bits(v)
	if b&(1<<63) != 0 {
		b = ^b
	} else {
		b |= 1 << 63
	}
	return binary.BigEndian.AppendUint64(nil, b)
}

// DecimalBound returns the encoding of v in a ZoneMap.
func DecimalBound(v Decimal128) []byte {
	b := binary.BigEndian.AppendUint64(nil, uint64(v.Hi)^1<<63)
	return binary.BigEndian.AppendUint64(b, v.Lo)
}

// Bytes16Bound returns the encoding of v in a ZoneMap.
func Bytes16Bound(v [16]byte) []byte {
	return append([]byte(nil), v[:]...)
}

// StringLowerBound returns the Min of a ZoneMap whose least value is v.
func StringLowerBound(v []byte) []byte {
	return append([]byte(nil), v[:min(len(v), ZoneStringBoundBytes)]...)
}

// StringPrefixUpperBound returns the Max of a ZoneMap for a value whose full
// bytes are strictly longer than the prefix p (of at most ZoneStringBoundBytes
// bytes). It raises the last non-0xFF byte of p by one so the bound is above
// every value starting with p. ok is false when every byte of p is 0xFF.
func StringPrefixUpperBound(p []byte) (bound []byte, ok bool) {
	p = p[:min(len(p), ZoneStringBoundBytes)]
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xFF {
			out := append([]byte(nil), p[:i+1]...)
			out[i]++
			return out, true
		}
	}
	return nil, false
}

// StringUpperBound returns the Max of a ZoneMap whose greatest value is v.
// It is v when v has at most ZoneStringBoundBytes bytes. ok is false when no
// bound of ZoneStringBoundBytes bytes is above v, which only happens when
// each byte of the prefix is 0xFF, and so never for UTF-8.
func StringUpperBound(v []byte) (bound []byte, ok bool) {
	if len(v) <= ZoneStringBoundBytes {
		return append([]byte(nil), v...), true
	}
	return StringPrefixUpperBound(v[:ZoneStringBoundBytes])
}
