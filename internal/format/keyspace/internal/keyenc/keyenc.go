// Package keyenc encodes the parts of the keys of the Table / State layer.
//
// Each encoding keeps the order of the values. For two values a and b of one
// kind, bytes.Compare of their encodings has the sign of the comparison of a
// and b. No encoding of a value begins the encoding of another value of the
// same kind. So the keys that begin with a tag and with the encodings of
// some parts are one range, and that range holds only the keys with those
// values in those parts.
//
// Each Decode function takes bytes that begin with the encoding of one part.
// It returns the value, and the bytes after the encoding. It refuses the
// bytes that the Append function of the kind does not write, so that the
// encoding of the value it returns is the bytes it read.
//
// The package also holds the parts that the codecs of every domain share:
// the tenant part of a key with Tenant and Scope, the ranges of the keys with
// Span, and the fields of the values, such as the times and the strings that
// FieldReader reads. It defines Tenant and Scope so that their encodings read
// fields that no other package can set: a Tenant always holds the bucket of
// its type and ID, and a key of a tenant always has that bucket.
//
// Only the package keyspace and the packages under it import this package,
// as Go makes it. The codecs of those packages take typed parts, such as a
// Tenant or an ID, and build the bytes of a key here. So no other code
// builds a key from raw bytes, and the encoding of each part is decided in
// one place.
package keyenc

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// maxOneByte is the highest unsigned integer that AppendUint writes as one
// byte. A first byte above it gives the number of bytes that follow: 1 for
// maxOneByte+1, up to 8 for ff.
const maxOneByte = 0xf7

// AppendUint appends the encoding of the unsigned integer v, such as an
// object ID, to dst. A value up to f7 is one byte. A larger value is a byte
// that gives the number n of its bytes, and then the n bytes in big-endian
// order. A larger value has a larger first byte, so the encoding keeps the
// order, and the first byte gives the length, so no encoding begins another.
func AppendUint(dst []byte, v uint64) []byte {
	if v <= maxOneByte {
		return append(dst, byte(v))
	}
	n := uintBytes(v)
	dst = append(dst, byte(maxOneByte+n))
	for i := n - 1; i >= 0; i-- {
		dst = append(dst, byte(v>>(8*i)))
	}
	return dst
}

// uintBytes returns the number of bytes that hold v in big-endian order,
// without the zero bytes at the start.
func uintBytes(v uint64) int { return (bits.Len64(v) + 7) / 8 }

// DecodeUint decodes an unsigned integer that AppendUint wrote at the start
// of src.
func DecodeUint(src []byte) (v uint64, rest []byte, err error) {
	if len(src) == 0 {
		return 0, nil, fmt.Errorf("decode an unsigned integer: the key ends before the integer")
	}
	first := src[0]
	if first <= maxOneByte {
		return uint64(first), src[1:], nil
	}
	n := int(first - maxOneByte)
	if len(src)-1 < n {
		return 0, nil, fmt.Errorf("decode an unsigned integer: the integer has %d bytes after its first byte, and its first byte gives %d", len(src)-1, n)
	}
	for _, b := range src[1 : 1+n] {
		v = v<<8 | uint64(b)
	}
	if v <= maxOneByte || uintBytes(v) != n {
		return 0, nil, fmt.Errorf("decode an unsigned integer: the integer has %d bytes, which is more than its value needs", n)
	}
	return v, src[1+n:], nil
}

// AppendID appends the encoding of the ID v as AppendUint does. An ID
// backed by a uint32 has the encoding of the same uint64.
func AppendID[T ~uint64 | ~uint32](dst []byte, v T) []byte {
	return AppendUint(dst, uint64(v))
}

// DecodeObjectID decodes an object ID that AppendID wrote at the start of
// src.
func DecodeObjectID(src []byte) (v ids.ObjectID, rest []byte, err error) {
	u, rest, err := DecodeUint(src)
	return ids.ObjectID(u), rest, err
}

// DecodeRowID decodes a row ID that AppendID wrote at the start of src.
func DecodeRowID(src []byte) (v ids.RowID, rest []byte, err error) {
	u, rest, err := DecodeUint(src)
	return ids.RowID(u), rest, err
}

// DecodeChunkID decodes a chunk ID that AppendID wrote at the start of src.
func DecodeChunkID(src []byte) (v ids.ChunkID, rest []byte, err error) {
	u, rest, err := DecodeUint(src)
	return ids.ChunkID(u), rest, err
}

// DecodeIndexID decodes an index ID that AppendID wrote at the start of
// src. It fails as decodeUint32 does.
func DecodeIndexID(src []byte) (v ids.IndexID, rest []byte, err error) {
	u, rest, err := decodeUint32(src)
	return ids.IndexID(u), rest, err
}

// DecodeConstraintID decodes a constraint ID that AppendID wrote at the
// start of src. It fails as decodeUint32 does.
func DecodeConstraintID(src []byte) (v ids.ConstraintID, rest []byte, err error) {
	u, rest, err := decodeUint32(src)
	return ids.ConstraintID(u), rest, err
}

// DecodeColumnID decodes a column ID that AppendID wrote at the start of
// src. It fails as decodeUint32 does.
func DecodeColumnID(src []byte) (v ids.ColumnID, rest []byte, err error) {
	u, rest, err := decodeUint32(src)
	return ids.ColumnID(u), rest, err
}

// decodeUint32 decodes the integer of an ID backed by a uint32 that
// AppendID wrote at the start of src. It fails when the integer is above the
// largest uint32, which AppendID does not write for such an ID.
func decodeUint32(src []byte) (v uint32, rest []byte, err error) {
	u, rest, err := DecodeUint(src)
	if err != nil {
		return 0, nil, err
	}
	if u > math.MaxUint32 {
		return 0, nil, fmt.Errorf("decode an ID: the integer %d is above %d", u, uint64(math.MaxUint32))
	}
	return uint32(u), rest, nil
}

// AppendInt64 appends the encoding of v to dst: 8 bytes in big-endian
// order, with the sign bit inverted, so that a negative value is before a
// positive one.
func AppendInt64(dst []byte, v int64) []byte {
	return binary.BigEndian.AppendUint64(dst, uint64(v)^(1<<63))
}

// DecodeInt64 decodes an integer that AppendInt64 wrote at the start of src.
func DecodeInt64(src []byte) (v int64, rest []byte, err error) {
	if len(src) < 8 {
		return 0, nil, fmt.Errorf("decode an INT64 value: the key has %d bytes for the value, want 8", len(src))
	}
	return int64(binary.BigEndian.Uint64(src) ^ (1 << 63)), src[8:], nil
}

// AppendInt64Of appends the encoding of v, a value backed by an int64 such
// as a time, as AppendInt64 does.
func AppendInt64Of[T ~int64](dst []byte, v T) []byte { return AppendInt64(dst, int64(v)) }

// DecodeEpochMicros decodes a time that AppendInt64Of wrote at the start
// of src.
func DecodeEpochMicros(src []byte) (v ids.EpochMicros, rest []byte, err error) {
	i, rest, err := DecodeInt64(src)
	return ids.EpochMicros(i), rest, err
}

// AppendBool appends the encoding of v to dst: the byte 00 for false, and 01
// for true.
func AppendBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, 1)
	}
	return append(dst, 0)
}

// DecodeBool decodes a truth value that AppendBool wrote at the start of
// src.
func DecodeBool(src []byte) (v bool, rest []byte, err error) {
	if len(src) == 0 {
		return false, nil, fmt.Errorf("decode a BOOL value: the key ends before the value")
	}
	switch src[0] {
	case 0:
		return false, src[1:], nil
	case 1:
		return true, src[1:], nil
	}
	return false, nil, fmt.Errorf("decode a BOOL value: the byte of the value is neither 00 nor 01")
}

// AppendFloat64 appends the encoding of v to dst: the 8 bytes of its IEEE
// 754 bits in big-endian order, with every bit inverted for a negative
// value, and with the sign bit inverted otherwise. So a negative value is
// before a positive one, and a larger magnitude is farther from 0. v is not
// NaN and not -0.0, which no value has: their encodings are not the
// encodings of a value.
func AppendFloat64(dst []byte, v float64) []byte {
	b := math.Float64bits(v)
	if b>>63 == 1 {
		b = ^b
	} else {
		b ^= 1 << 63
	}
	return binary.BigEndian.AppendUint64(dst, b)
}

// DecodeFloat64 decodes a number that AppendFloat64 wrote at the start of
// src. It refuses the encodings of NaN and of -0.0.
func DecodeFloat64(src []byte) (v float64, rest []byte, err error) {
	if len(src) < 8 {
		return 0, nil, fmt.Errorf("decode a FLOAT64 value: the key has %d bytes for the value, want 8", len(src))
	}
	b := binary.BigEndian.Uint64(src)
	if b>>63 == 1 {
		b ^= 1 << 63
	} else {
		b = ^b
	}
	v = math.Float64frombits(b)
	if math.IsNaN(v) || (v == 0 && math.Signbit(v)) {
		return 0, nil, fmt.Errorf("decode a FLOAT64 value: the bytes are the encoding of NaN or of -0.0, which no value has")
	}
	return v, src[8:], nil
}

// AppendInt128 appends the encoding of the signed 128-bit integer whose
// upper 64 bits, with the sign, are hi, and whose lower 64 bits are lo: 16
// bytes in big-endian order, with the sign bit inverted, so that a negative
// value is before a positive one.
func AppendInt128(dst []byte, hi int64, lo uint64) []byte {
	return binary.BigEndian.AppendUint64(AppendInt64(dst, hi), lo)
}

// DecodeInt128 decodes an integer that AppendInt128 wrote at the start of
// src.
func DecodeInt128(src []byte) (hi int64, lo uint64, rest []byte, err error) {
	if len(src) < 16 {
		return 0, 0, nil, fmt.Errorf("decode a 128-bit integer: the key has %d bytes for the value, want 16", len(src))
	}
	hi, _, _ = DecodeInt64(src)
	return hi, binary.BigEndian.Uint64(src[8:]), src[16:], nil
}

// AppendTenantTypeID appends v as 8 bytes in big-endian order.
func AppendTenantTypeID(dst []byte, v ids.TenantTypeID) []byte {
	return binary.BigEndian.AppendUint64(dst, uint64(v))
}

// DecodeTenantTypeID decodes an 8-byte big-endian tenant type ID that
// AppendTenantTypeID wrote at the start of src.
func DecodeTenantTypeID(src []byte) (v ids.TenantTypeID, rest []byte, err error) {
	if len(src) < 8 {
		return 0, nil, fmt.Errorf("decode a tenant type ID: the key has %d bytes for the value, want 8", len(src))
	}
	return ids.TenantTypeID(binary.BigEndian.Uint64(src)), src[8:], nil
}

// AppendUint16 appends v as 2 bytes in big-endian order.
func AppendUint16(dst []byte, v uint16) []byte {
	return binary.BigEndian.AppendUint16(dst, v)
}

// DecodeUint16 decodes a 2-byte big-endian uint16 that AppendUint16 wrote at
// the start of src.
func DecodeUint16(src []byte) (v uint16, rest []byte, err error) {
	if len(src) < 2 {
		return 0, nil, fmt.Errorf("decode a uint16 value: the key has %d bytes for the value, want 2", len(src))
	}
	return binary.BigEndian.Uint16(src), src[2:], nil
}

// AppendBytes16 appends the 16 bytes of b to dst, as they are, such as the
// bytes of a UUID. The order of the encodings is the order of the bytes.
func AppendBytes16(dst []byte, b [16]byte) []byte { return append(dst, b[:]...) }

// DecodeBytes16 decodes 16 bytes that AppendBytes16 wrote at the start of
// src.
func DecodeBytes16(src []byte) (b [16]byte, rest []byte, err error) {
	if len(src) < 16 {
		return b, nil, fmt.Errorf("decode 16 bytes: the key has %d bytes for the value, want 16", len(src))
	}
	return [16]byte(src[:16]), src[16:], nil
}

// The bytes of the encoding of a string. In the encoding, the byte 00 is
// followed by escapedZero when the string has a 00 there, and by stringEnd at
// the end of the string.
const (
	escapedZero = 0xff
	stringEnd   = 0x01
)

// AppendString appends the encoding of the bytes of s to dst: each byte of s
// as it is, with each 00 written as 00 ff, and then 00 01. The byte after a
// 00 is 01 only at the end, and 01 is before ff, so a string is before every
// longer string that begins with it. s can be any bytes, such as a STRING
// value or a name.
func AppendString(dst []byte, s string) []byte {
	for {
		i := strings.IndexByte(s, 0)
		if i < 0 {
			break
		}
		dst = append(append(dst, s[:i]...), 0, escapedZero)
		s = s[i+1:]
	}
	return append(append(dst, s...), 0, stringEnd)
}

// AppendShardID appends the encoding of the shard ID v as AppendString does.
func AppendShardID(dst []byte, v ids.ShardID) []byte {
	return AppendString(dst, string(v))
}

// DecodeShardID decodes a non-empty shard ID that AppendShardID wrote at the
// start of src.
func DecodeShardID(src []byte) (v ids.ShardID, rest []byte, err error) {
	s, rest, err := DecodeString(src)
	if err != nil {
		return "", nil, err
	}
	if s == "" {
		return "", nil, fmt.Errorf("decode a shard ID: the shard ID is empty")
	}
	return ids.ShardID(s), rest, nil
}

// DecodeString decodes a string that AppendString wrote at the start of src.
func DecodeString(src []byte) (s string, rest []byte, err error) {
	var buf []byte
	escaped := false
	for pos := 0; ; {
		i := bytes.IndexByte(src[pos:], 0)
		if i < 0 || pos+i+1 == len(src) {
			return "", nil, fmt.Errorf("decode a string: the key ends before the end of the string")
		}
		zero := pos + i
		switch src[zero+1] {
		case stringEnd:
			if !escaped {
				return string(src[:zero]), src[zero+2:], nil
			}
			return string(append(buf, src[pos:zero]...)), src[zero+2:], nil
		case escapedZero:
			buf = append(append(buf, src[pos:zero]...), 0)
			escaped = true
			pos = zero + 2
		default:
			return "", nil, fmt.Errorf("decode a string: the byte 00 at the position %d of the encoding is followed by a byte other than 01 and ff", zero)
		}
	}
}

// TenantEnd is the byte that ends the encoding of a tenant ID. A tenant ID
// cannot have it.
const TenantEnd = 0x00

// AppendTenantID appends the encoding of the tenant ID id to dst: the bytes
// of id, and then TenantEnd. TenantEnd is before every byte of a tenant ID,
// so a tenant ID is before every longer tenant ID that begins with it, and
// the range of a tenant ID holds no key of a longer one. An empty id gives
// TenantEnd alone. AppendTenantID fails when id has the byte TenantEnd.
func AppendTenantID(dst []byte, id string) ([]byte, error) {
	if i := strings.IndexByte(id, TenantEnd); i >= 0 {
		return nil, fmt.Errorf("encode a tenant ID: the tenant ID has the byte 00 at the position %d, and the byte 00 ends a tenant ID in a key", i)
	}
	return append(append(dst, id...), TenantEnd), nil
}

// DecodeTenantID decodes a tenant ID that AppendTenantID wrote at the start
// of src.
func DecodeTenantID(src []byte) (id string, rest []byte, err error) {
	i := bytes.IndexByte(src, TenantEnd)
	if i < 0 {
		return "", nil, fmt.Errorf("decode a tenant ID: the key ends before the end of the tenant ID")
	}
	return string(src[:i]), src[i+1:], nil
}

// PrefixEnd returns the first key after every key that begins with prefix:
// the upper bound of a scan or of a deletion of those keys. It returns nil
// when every byte of prefix is ff, because no key is after those keys then.
func PrefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := append([]byte{}, prefix[:i+1]...)
			end[i]++
			return end
		}
	}
	return nil
}
