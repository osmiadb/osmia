package tablekey

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
)

// The list gives the values of a primary key as one part, because the
// columns of the table decide how many values the part has, and of which
// kinds. The functions of this file build and read that part from a list of
// Values, in the encoding that keeps the order of each kind.

// ValueKind is the kind of a Value: the encoding of the value in a key.
// A kind can hold the values of several types of SQL, such as Int64Kind
// for INT64, TIMESTAMP, DATE, and INTERVAL. The definition of the table
// says which type a value has.
type ValueKind uint8

// The kinds of the values in a key.
const (
	// Int64Kind is a signed 64-bit integer, in 8 bytes.
	Int64Kind ValueKind = iota + 1
	// StringKind is any bytes, ended by a mark that the bytes do not
	// begin.
	StringKind
	// BoolKind is a truth value, in 1 byte.
	BoolKind
	// Uint64Kind is an unsigned 64-bit integer, in 1 to 9 bytes.
	Uint64Kind
	// Float64Kind is an IEEE 754 double that is not NaN and not -0.0, in 8
	// bytes.
	Float64Kind
	// Int128Kind is a signed 128-bit integer, in 16 bytes.
	Int128Kind
	// Bytes16Kind is 16 bytes, as they are.
	Bytes16Kind
)

// Value is a value of a column in a key, such as a value of the primary key
// of a row. The zero Value has no kind, and a key cannot hold it.
type Value struct {
	kind ValueKind
	// i holds the integer, the bits of the float, the lower 64 bits of the
	// 128-bit integer, and the first 8 of the 16 bytes. j holds the upper
	// 64 bits of the 128-bit integer, and the last 8 of the 16 bytes.
	i, j uint64
	s    string
}

// Int64 returns the Value of the integer v.
func Int64(v int64) Value { return Value{kind: Int64Kind, i: uint64(v)} }

// String returns the Value of the string s. s can be any bytes.
func String(s string) Value { return Value{kind: StringKind, s: s} }

// Bool returns the Value of the truth value v.
func Bool(v bool) Value {
	if v {
		return Value{kind: BoolKind, i: 1}
	}
	return Value{kind: BoolKind}
}

// Uint64 returns the Value of the unsigned integer v.
func Uint64(v uint64) Value { return Value{kind: Uint64Kind, i: v} }

// Float64 returns the Value of the float v. v is not NaN and not -0.0.
func Float64(v float64) Value { return Value{kind: Float64Kind, i: math.Float64bits(v)} }

// Int128 returns the Value of the signed 128-bit integer whose upper 64
// bits, with the sign, are hi, and whose lower 64 bits are lo.
func Int128(hi int64, lo uint64) Value { return Value{kind: Int128Kind, i: lo, j: uint64(hi)} }

// Bytes16 returns the Value of the 16 bytes b.
func Bytes16(b [16]byte) Value {
	return Value{kind: Bytes16Kind, i: binary.BigEndian.Uint64(b[:8]), j: binary.BigEndian.Uint64(b[8:])}
}

// Kind returns the kind of v.
func (v Value) Kind() ValueKind { return v.kind }

// AsInt64 returns the integer of a Value of Int64Kind.
func (v Value) AsInt64() int64 { return int64(v.i) }

// AsString returns the string of a Value of StringKind.
func (v Value) AsString() string { return v.s }

// AsBool returns the truth value of a Value of BoolKind.
func (v Value) AsBool() bool { return v.i == 1 }

// AsUint64 returns the integer of a Value of Uint64Kind.
func (v Value) AsUint64() uint64 { return v.i }

// AsFloat64 returns the float of a Value of Float64Kind.
func (v Value) AsFloat64() float64 { return math.Float64frombits(v.i) }

// AsInt128 returns the upper and the lower 64 bits of a Value of
// Int128Kind.
func (v Value) AsInt128() (hi int64, lo uint64) { return int64(v.j), v.i }

// AsBytes16 returns the bytes of a Value of Bytes16Kind.
func (v Value) AsBytes16() [16]byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], v.i)
	binary.BigEndian.PutUint64(b[8:], v.j)
	return b
}

// appendValues appends the encoding of each value of values to key. It fails
// when a value has no kind.
func appendValues(key []byte, values []Value) ([]byte, error) {
	for i, v := range values {
		switch v.kind {
		case Int64Kind:
			key = keyenc.AppendInt64(key, int64(v.i))
		case StringKind:
			key = keyenc.AppendString(key, v.s)
		case BoolKind:
			key = keyenc.AppendBool(key, v.i == 1)
		case Uint64Kind:
			key = keyenc.AppendUint(key, v.i)
		case Float64Kind:
			key = keyenc.AppendFloat64(key, v.AsFloat64())
		case Int128Kind:
			key = keyenc.AppendInt128(key, int64(v.j), v.i)
		case Bytes16Kind:
			key = keyenc.AppendBytes16(key, v.AsBytes16())
		default:
			return nil, fmt.Errorf("the value %d has no kind", i+1)
		}
	}
	return key, nil
}

// decodeValue decodes a value of the kind kind at the start of src.
func decodeValue(src []byte, kind ValueKind) (v Value, rest []byte, err error) {
	switch kind {
	case Int64Kind:
		var n int64
		n, rest, err = keyenc.DecodeInt64(src)
		return Int64(n), rest, err
	case StringKind:
		var s string
		s, rest, err = keyenc.DecodeString(src)
		return String(s), rest, err
	case BoolKind:
		var b bool
		b, rest, err = keyenc.DecodeBool(src)
		return Bool(b), rest, err
	case Uint64Kind:
		var n uint64
		n, rest, err = keyenc.DecodeUint(src)
		return Uint64(n), rest, err
	case Float64Kind:
		var f float64
		f, rest, err = keyenc.DecodeFloat64(src)
		return Float64(f), rest, err
	case Int128Kind:
		var hi int64
		var lo uint64
		hi, lo, rest, err = keyenc.DecodeInt128(src)
		return Int128(hi, lo), rest, err
	case Bytes16Kind:
		var b [16]byte
		b, rest, err = keyenc.DecodeBytes16(src)
		return Bytes16(b), rest, err
	}
	return Value{}, nil, fmt.Errorf("the kind %d is no kind of a value", kind)
}

// TableRowKey returns the key of the row of the table tableID for tenant,
// whose primary key has the values pk, in the order of the columns of the
// primary key. It fails when a value has no kind, and when the tenant ID has
// the byte that ends a tenant ID in a key.
func TableRowKey(tableID ids.ObjectID, tenant keyspace.Tenant, pk []Value) ([]byte, error) {
	key, err := TableRowPrefix(tableID, tenant)
	if err != nil {
		return nil, err
	}
	if key, err = appendValues(key, pk); err != nil {
		return nil, fmt.Errorf("encode a key of the kind table_row: %w", err)
	}
	return key, nil
}

// TableRowValuesSpan returns the range of the keys of the rows of the table
// tableID for tenant whose primary key begins with the values pk, one for
// each of the first len(pk) columns of the primary key. With no value, it is
// the range of every row of the tenant. It fails as TableRowKey does.
func TableRowValuesSpan(tableID ids.ObjectID, tenant keyspace.Tenant, pk []Value) (keyspace.Span, error) {
	key, err := TableRowKey(tableID, tenant, pk)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyenc.PrefixSpan(key), nil
}

// DecodeTableRowKey reads a key of a row: the table ID, the tenant ID when
// tenantTypeID is not 0, and the values of the primary key, one for each kind of
// kinds. It fails when the key does not have these parts, or has bytes after
// them.
func DecodeTableRowKey(key []byte, tenantTypeID ids.TenantTypeID, kinds []ValueKind) (tableID ids.ObjectID, tenant keyspace.Tenant, pk []Value, err error) {
	tableID, tenant, rest, err := DecodeTableRowPrefix(key, tenantTypeID)
	if err != nil {
		return 0, keyspace.Tenant{}, nil, err
	}
	pk = make([]Value, len(kinds))
	for i, kind := range kinds {
		if pk[i], rest, err = decodeValue(rest, kind); err != nil {
			return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a table_row key: the value %d of the primary key: %w", i+1, err)
		}
	}
	if len(rest) != 0 {
		return 0, keyspace.Tenant{}, nil, fmt.Errorf("decode a table_row key: the key has %d bytes after the primary key", len(rest))
	}
	return tableID, tenant, pk, nil
}
