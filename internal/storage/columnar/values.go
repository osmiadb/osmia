package columnar

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// The kinds of the types of the columns, as the TypeKind of the internal
// encoding of the catalog numbers them.
const (
	kindInt64     = uint8(internalv1.TypeKind_TYPE_KIND_INT64)
	kindString    = uint8(internalv1.TypeKind_TYPE_KIND_STRING)
	kindBool      = uint8(internalv1.TypeKind_TYPE_KIND_BOOL)
	kindUint64    = uint8(internalv1.TypeKind_TYPE_KIND_UINT64)
	kindFloat64   = uint8(internalv1.TypeKind_TYPE_KIND_FLOAT64)
	kindDecimal   = uint8(internalv1.TypeKind_TYPE_KIND_DECIMAL)
	kindBytes     = uint8(internalv1.TypeKind_TYPE_KIND_BYTES)
	kindUUID      = uint8(internalv1.TypeKind_TYPE_KIND_UUID)
	kindTimestamp = uint8(internalv1.TypeKind_TYPE_KIND_TIMESTAMP)
	kindDate      = uint8(internalv1.TypeKind_TYPE_KIND_DATE)
	kindInterval  = uint8(internalv1.TypeKind_TYPE_KIND_INTERVAL)
)

// Column is a column of an Append-Only table, as the Columnar Store stores
// it.
type Column struct {
	// ID is the ID of the column in its table. It is 1 or more.
	ID uint32
	// Kind is the kind of the type of the column: a TypeKind of the internal
	// encoding of the catalog, other than its zero value.
	Kind uint8
	// Scale is the scale of a DECIMAL(p, s) column, and 0 for the other
	// kinds.
	Scale uint8
	// Indexed says whether the table has INDEX on the column. A part keeps
	// an equality skip filter for each indexed column.
	Indexed bool
}

// Row is one row of the Columnar Store.
type Row struct {
	// Tenant is the tenant ID of the row, or empty in a table with no tenant
	// column.
	Tenant string
	// Time is the time index value of the row, in microseconds since the
	// Unix epoch.
	Time int64
	// Seq is the internal sequence number of the row, unique in its table
	// and tenant.
	Seq uint64
	// LSN is the LSN of the entry that appended the row.
	LSN uint64
	// Value is the canonical value of the row: a field for each column whose
	// value is not NULL, in increasing order of the column IDs. A field is
	// the unsigned varint of the column ID, the unsigned varint of 1 more
	// than the number of the bytes of the payload, and the payload, as the
	// value of a row of a table encodes it. A column without a field is
	// NULL.
	Value []byte
}

// size returns the bytes that r counts for in the memory of the MemParts
// and in the limits of a part and a row group: its value, its tenant ID,
// and its time, sequence number, and LSN.
func (r *Row) size() int64 { return int64(len(r.Value)+len(r.Tenant)) + 24 }

// field is one field of the value of a row.
type field struct {
	column  uint32
	payload []byte
}

// nextField reads the field at the start of b. It returns the field, the
// bytes after it, and whether the field is NULL.
func nextField(b []byte) (f field, rest []byte, null bool, err error) {
	id, n := binary.Uvarint(b)
	if n <= 0 || id == 0 || id > math.MaxUint32 || n != uvarintLen(id) {
		return field{}, nil, false, fmt.Errorf("the value of a row has a field with no valid column ID")
	}
	b = b[n:]
	h, m := binary.Uvarint(b)
	if m <= 0 || m != uvarintLen(h) {
		return field{}, nil, false, fmt.Errorf("the field of the column %d has no valid header", id)
	}
	b = b[m:]
	if h == 0 {
		return field{column: uint32(id)}, b, true, nil
	}
	if h-1 > uint64(len(b)) {
		return field{}, nil, false, fmt.Errorf("the field of the column %d has a payload of %d bytes, and the value has %d bytes after its header", id, h-1, len(b))
	}
	return field{column: uint32(id), payload: b[:h-1]}, b[h-1:], false, nil
}

// uvarintLen returns the length of the shortest unsigned varint of v.
func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// appendField appends the field of the column id with payload to b.
func appendField(b []byte, id uint32, payload []byte) []byte {
	b = binary.AppendUvarint(b, uint64(id))
	b = binary.AppendUvarint(b, uint64(len(payload))+1)
	return append(b, payload...)
}

// checkPayload reports why payload is not the canonical payload of a value
// of the kind kind: the one form that the encoding of the value of a row
// gives each value. The payload of a kind without a codec of its own is
// opaque, and any bytes are canonical.
func checkPayload(kind uint8, payload []byte) error {
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval:
		v, n := binary.Varint(payload)
		if n != len(payload) || n <= 0 || n != len(binary.AppendVarint(nil, v)) {
			return fmt.Errorf("a payload of %d bytes is not the shortest signed varint", len(payload))
		}
	case kindUint64:
		v, n := binary.Uvarint(payload)
		if n != len(payload) || n <= 0 || n != uvarintLen(v) {
			return fmt.Errorf("a payload of %d bytes is not the shortest unsigned varint", len(payload))
		}
	case kindFloat64:
		if len(payload) != 8 {
			return fmt.Errorf("a FLOAT64 payload has %d bytes, and it has 8", len(payload))
		}
	case kindUUID:
		if len(payload) != 16 {
			return fmt.Errorf("a UUID payload has %d bytes, and it has 16", len(payload))
		}
	case kindBool:
		if len(payload) != 1 || payload[0] > 1 {
			return fmt.Errorf("a BOOL payload is not the byte 00 or 01")
		}
	case kindDecimal:
		if len(payload) == 0 || len(payload) > 16 {
			return fmt.Errorf("a DECIMAL payload has %d bytes, and it has 1 to 16", len(payload))
		}
		if len(payload) > 1 && redundantSign(payload[0], payload[1]) {
			return fmt.Errorf("a DECIMAL payload of %d bytes has a first byte that only repeats the sign", len(payload))
		}
	}
	return nil
}

// redundantSign reports whether the byte a before the byte b of a two's
// complement integer only repeats the sign of b.
func redundantSign(a, b byte) bool {
	return (a == 0 && b < 0x80) || (a == 0xff && b >= 0x80)
}

// decimal16 returns the two's complement integer of a DECIMAL payload in 16
// bytes, big endian.
func decimal16(payload []byte) [16]byte {
	var out [16]byte
	if payload[0] >= 0x80 {
		for i := range out {
			out[i] = 0xff
		}
	}
	copy(out[16-len(payload):], payload)
	return out
}

// decimalPayload returns the canonical payload of the two's complement
// integer v of 16 bytes: its fewest big-endian bytes.
func decimalPayload(v []byte) []byte {
	i := 0
	for i < 15 && redundantSign(v[i], v[i+1]) {
		i++
	}
	return v[i:]
}

// ZoneKey returns the bytes of the value whose canonical payload is payload,
// in an encoding that keeps the order of the values of the kind kind, as
// bytes.Compare compares the encodings: the order of the SQL comparison of
// the values. It returns false for a kind without an order, and for a
// FLOAT64 NaN, which a zone map does not hold. A FLOAT64 -0 has the encoding
// of 0, as the comparison finds them equal. The value of a STRING or BYTES
// is its bytes.
func ZoneKey(kind uint8, payload []byte) ([]byte, bool) {
	if checkPayload(kind, payload) != nil {
		return nil, false
	}
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval:
		v, _ := binary.Varint(payload)
		return binary.BigEndian.AppendUint64(nil, uint64(v)^(1<<63)), true
	case kindUint64:
		v, _ := binary.Uvarint(payload)
		return binary.BigEndian.AppendUint64(nil, v), true
	case kindFloat64:
		f := math.Float64frombits(binary.BigEndian.Uint64(payload))
		if math.IsNaN(f) {
			return nil, false
		}
		if f == 0 {
			f = 0
		}
		bits := math.Float64bits(f)
		if bits>>63 == 1 {
			bits = ^bits
		} else {
			bits ^= 1 << 63
		}
		return binary.BigEndian.AppendUint64(nil, bits), true
	case kindDecimal:
		v := decimal16(payload)
		v[0] ^= 0x80
		return v[:], true
	case kindUUID, kindBool, kindString, kindBytes:
		return bytes.Clone(payload), true
	}
	return nil, false
}

// posZeroPayload is the canonical big-endian payload of FLOAT64 +0.0.
var posZeroPayload = []byte{0, 0, 0, 0, 0, 0, 0, 0}

// filterKey returns the key that a Binary Fuse Filter hashes for the payload p
// of a column of the kind kind. For FLOAT64, -0 and 0 compare equal, so -0
// maps to +0.
func filterKey(kind uint8, p []byte) []byte {
	if kind == kindFloat64 && len(p) == 8 && p[0] == 0x80 && binary.BigEndian.Uint64(p) == uint64(1)<<63 {
		return posZeroPayload
	}
	return p
}

// ordered reports whether the values of the kind kind have an order, so
// that a zone map holds their lowest and highest values.
func ordered(kind uint8) bool {
	switch kind {
	case kindInt64, kindTimestamp, kindDate, kindInterval, kindUint64, kindFloat64, kindDecimal, kindUUID, kindBool, kindString, kindBytes:
		return true
	}
	return false
}

// timeOf returns the microseconds of the canonical payload of a TIMESTAMP.
func timeOf(payload []byte) int64 {
	v, _ := binary.Varint(payload)
	return v
}

// timePayload returns the canonical payload of the TIMESTAMP micros.
func timePayload(micros int64) []byte { return binary.AppendVarint(nil, micros) }

// CanonicalRow checks the value of a row of an append, value, against the
// columns of the append, and returns its canonical value, as Row.Value
// describes it. The columns are in increasing order of their IDs. The value
// has the fields of the columns in the same order, and no other field. A
// field that is NULL, or no field, is NULL, which a column allows when
// nullable says so. Each payload is the canonical payload of the kind of its
// column. timeIndex is the ID of the column of TIME INDEX: its value is not
// NULL, and is micros.
func CanonicalRow(cols []Column, nullable func(i int) bool, timeIndex uint32, micros int64, value []byte) ([]byte, error) {
	out := make([]byte, 0, len(value))
	ci := 0
	sawTime := false
	rest := value
	for len(rest) > 0 {
		f, next, null, err := nextField(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		for ci < len(cols) && cols[ci].ID < f.column {
			if !nullable(ci) {
				return nil, fmt.Errorf("the value of a row has no value for the column %d, which does not allow NULL", cols[ci].ID)
			}
			ci++
		}
		if ci == len(cols) || cols[ci].ID != f.column {
			return nil, fmt.Errorf("the value of a row has a field of the column %d, which the append does not have or has before", f.column)
		}
		c := cols[ci]
		if null {
			if !nullable(ci) {
				return nil, fmt.Errorf("the value of a row has NULL in the column %d, which does not allow NULL", c.ID)
			}
			ci++
			continue
		}
		if err := checkPayload(c.Kind, f.payload); err != nil {
			return nil, fmt.Errorf("the value of the column %d of a row: %w", c.ID, err)
		}
		if c.ID == timeIndex {
			if c.Kind != kindTimestamp {
				return nil, fmt.Errorf("the column %d of TIME INDEX has the kind %d, which is not TIMESTAMP", c.ID, c.Kind)
			}
			if timeOf(f.payload) != micros {
				return nil, fmt.Errorf("the time index value of a row is not the time index value of the append for the row")
			}
			sawTime = true
		}
		out = appendField(out, c.ID, f.payload)
		ci++
	}
	for ; ci < len(cols); ci++ {
		if !nullable(ci) {
			return nil, fmt.Errorf("the value of a row has no value for the column %d, which does not allow NULL", cols[ci].ID)
		}
	}
	if !sawTime {
		return nil, fmt.Errorf("the value of a row has no time index value in the column %d", timeIndex)
	}
	return out, nil
}

// fieldsOf returns the payload of each column of cols in the canonical value
// of a row, nil for NULL. It fails when the value has a field of a column
// that cols does not have.
func fieldsOf(cols []Column, value []byte, out [][]byte) ([][]byte, error) {
	out = out[:0]
	ci := 0
	rest := value
	for len(rest) > 0 {
		f, next, null, err := nextField(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		for ci < len(cols) && cols[ci].ID < f.column {
			out = append(out, nil)
			ci++
		}
		if ci == len(cols) || cols[ci].ID != f.column || null {
			return nil, fmt.Errorf("the value of a row has a field of the column %d that is not in the columns of its part", f.column)
		}
		out = append(out, f.payload)
		ci++
	}
	for ; ci < len(cols); ci++ {
		out = append(out, nil)
	}
	return out, nil
}
