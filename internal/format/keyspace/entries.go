package keyspace

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// The list gives the values of the columns of an index or of a unique
// constraint as one part of an entry, and the values of the primary key of
// the row as the part after it, for the same reason as the values of a
// primary key. The functions of this file build and read the keys of the
// entries.
//
// The value of each column of an entry has a mark first: the byte 00 before
// a value, and the byte 01 alone for NULL, so NULL comes after every value.
// A column in descending order has each byte of its mark and of its value
// inverted, so its values come in the reverse order, with NULL first. No
// encoding of a value of a kind begins the encoding of another value of that
// kind, so the inverted encodings keep the reverse order, and the order of
// the values of the columns, one after the other, is the order of the
// entries. A column that does not allow NULL has the mark too, so that the
// entries of a column keep their bytes when the column comes to allow NULL.
//
// The values of the primary key come after the columns, as the key of the
// row has them. So the entries of one row are apart from the entries of
// every other row, also when the values of their columns are the same.

// The marks before the value of a column of an entry.
const (
	entryValueMark byte = 0x00
	entryNullMark  byte = 0x01
)

// EntryValue is the value of one column of an entry of an index or of a
// unique constraint: a Value or NULL, in the ascending or the descending
// order of the column.
type EntryValue struct {
	v    Value
	null bool
	desc bool
}

// EntryOf returns the EntryValue of v. desc is true for a column in
// descending order.
func EntryOf(v Value, desc bool) EntryValue { return EntryValue{v: v, desc: desc} }

// EntryNull returns the EntryValue of NULL. desc is true for a column in
// descending order.
func EntryNull(desc bool) EntryValue { return EntryValue{null: true, desc: desc} }

// IsNull reports whether e is NULL.
func (e EntryValue) IsNull() bool { return e.null }

// Value returns the value of e, which is not NULL.
func (e EntryValue) Value() Value { return e.v }

// Descending reports whether e is the value of a column in descending
// order.
func (e EntryValue) Descending() bool { return e.desc }

// EntryColumn says how an entry holds the values of one column: the kind of
// the values, and whether the column is in descending order.
type EntryColumn struct {
	Kind       ValueKind
	Descending bool
}

// appendEntryValues appends the encoding of each value of values to key. It
// fails when a value that is not NULL has no kind.
func appendEntryValues(key []byte, values []EntryValue) ([]byte, error) {
	for i, e := range values {
		start := len(key)
		if e.null {
			key = append(key, entryNullMark)
		} else {
			key = append(key, entryValueMark)
			var err error
			if key, err = appendValues(key, []Value{e.v}); err != nil {
				return nil, fmt.Errorf("the value of the column %d: %w", i+1, err)
			}
		}
		if e.desc {
			invert(key[start:])
		}
	}
	return key, nil
}

// invert inverts each bit of b.
func invert(b []byte) {
	for i := range b {
		b[i] = ^b[i]
	}
}

// decodeEntryValue decodes the value of the column col at the start of src.
func decodeEntryValue(src []byte, col EntryColumn) (e EntryValue, rest []byte, err error) {
	if len(src) == 0 {
		return EntryValue{}, nil, fmt.Errorf("the key ends before the value")
	}
	mark := src[0]
	if col.Descending {
		mark = ^mark
	}
	switch mark {
	case entryNullMark:
		return EntryNull(col.Descending), src[1:], nil
	case entryValueMark:
	default:
		return EntryValue{}, nil, fmt.Errorf("the value has the mark %02x, which is no mark of a value", mark)
	}
	body := src[1:]
	if col.Descending {
		body = append([]byte(nil), body...)
		invert(body)
	}
	v, after, err := decodeValue(body, col.Kind)
	if err != nil {
		return EntryValue{}, nil, err
	}
	return EntryOf(v, col.Descending), src[len(src)-len(after):], nil
}

// entryKey appends to prefix, the bytes at the start of the keys of the
// entries of one index or unique constraint and one tenant, the values of
// the columns and the values pk of the primary key. kind names the kind of
// the key in the errors.
func entryKey(prefix []byte, kind keys.Kind, values []EntryValue, pk []Value) ([]byte, error) {
	key, err := appendEntryValues(prefix, values)
	if err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: %w", kind.Name(), err)
	}
	if key, err = appendValues(key, pk); err != nil {
		return nil, fmt.Errorf("encode a key of the kind %s: the primary key: %w", kind.Name(), err)
	}
	return key, nil
}

// decodeEntry reads the rest of a key of an entry after its tenant ID: a
// value for each of columns, and the values of the primary key, one for
// each kind of pk. It fails when rest does not have these parts, or has
// bytes after them.
func decodeEntry(rest []byte, kind keys.Kind, columns []EntryColumn, pk []ValueKind) (values []EntryValue, pkValues []Value, err error) {
	values = make([]EntryValue, len(columns))
	for i, col := range columns {
		if values[i], rest, err = decodeEntryValue(rest, col); err != nil {
			return nil, nil, fmt.Errorf("decode a %s key: the value of the column %d: %w", kind.Name(), i+1, err)
		}
	}
	pkValues = make([]Value, len(pk))
	for i, k := range pk {
		if pkValues[i], rest, err = decodeValue(rest, k); err != nil {
			return nil, nil, fmt.Errorf("decode a %s key: the value %d of the primary key: %w", kind.Name(), i+1, err)
		}
	}
	if len(rest) != 0 {
		return nil, nil, fmt.Errorf("decode a %s key: the key has %d bytes after the primary key", kind.Name(), len(rest))
	}
	return values, pkValues, nil
}

// IndexEntryKey returns the key of the entry of the index indexID of the
// table tableID for tenant, with the values values of the columns of the
// index, in the order of its key, and the values pk of the primary key of
// the row. It fails when a value has no kind, and when the tenant ID has
// the byte that ends a tenant ID in a key.
func IndexEntryKey(tableID, indexID uint64, tenant Tenant, values []EntryValue, pk []Value) ([]byte, error) {
	prefix, err := IndexEntryPrefix(tableID, indexID, tenant)
	if err != nil {
		return nil, err
	}
	return entryKey(prefix, keys.IndexEntry, values, pk)
}

// IndexEntryValuesSpan returns the range of the keys of the entries of the
// index indexID of the table tableID for tenant whose first len(values)
// columns have the values values. With no value, it is the range of every
// entry of the tenant. It fails as IndexEntryKey does.
func IndexEntryValuesSpan(tableID, indexID uint64, tenant Tenant, values []EntryValue) (Span, error) {
	key, err := IndexEntryKey(tableID, indexID, tenant, values, nil)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// DecodeIndexEntryKey reads a key of an entry of an index: the table ID,
// the index ID, the tenant ID when tenantTypeID is not 0, a value for each of
// columns, and the values of the primary key, one for each kind of pk. It
// fails when the key does not have these parts, or has bytes after them.
func DecodeIndexEntryKey(key []byte, tenantTypeID uint64, columns []EntryColumn, pk []ValueKind) (tableID, indexID uint64, tenant Tenant, values []EntryValue, pkValues []Value, err error) {
	tableID, indexID, tenant, rest, err := DecodeIndexEntryPrefix(key, tenantTypeID)
	if err != nil {
		return 0, 0, Tenant{}, nil, nil, err
	}
	if values, pkValues, err = decodeEntry(rest, keys.IndexEntry, columns, pk); err != nil {
		return 0, 0, Tenant{}, nil, nil, err
	}
	return tableID, indexID, tenant, values, pkValues, nil
}

// UniqueEntryKey returns the key of the entry of the unique constraint
// constraintID of the table tableID for tenant, as IndexEntryKey does for
// an index.
func UniqueEntryKey(tableID, constraintID uint64, tenant Tenant, values []EntryValue, pk []Value) ([]byte, error) {
	prefix, err := UniqueEntryPrefix(tableID, constraintID, tenant)
	if err != nil {
		return nil, err
	}
	return entryKey(prefix, keys.UniqueEntry, values, pk)
}

// UniqueEntryValuesSpan returns the range of the keys of the entries of the
// unique constraint constraintID of the table tableID for tenant whose
// first len(values) columns have the values values, as IndexEntryValuesSpan
// does for an index.
func UniqueEntryValuesSpan(tableID, constraintID uint64, tenant Tenant, values []EntryValue) (Span, error) {
	key, err := UniqueEntryKey(tableID, constraintID, tenant, values, nil)
	if err != nil {
		return Span{}, err
	}
	return prefixSpan(key), nil
}

// DecodeUniqueEntryKey reads a key of an entry of a unique constraint, as
// DecodeIndexEntryKey does for an index.
func DecodeUniqueEntryKey(key []byte, tenantTypeID uint64, columns []EntryColumn, pk []ValueKind) (tableID, constraintID uint64, tenant Tenant, values []EntryValue, pkValues []Value, err error) {
	tableID, constraintID, tenant, rest, err := DecodeUniqueEntryPrefix(key, tenantTypeID)
	if err != nil {
		return 0, 0, Tenant{}, nil, nil, err
	}
	if values, pkValues, err = decodeEntry(rest, keys.UniqueEntry, columns, pk); err != nil {
		return 0, 0, Tenant{}, nil, nil, err
	}
	return tableID, constraintID, tenant, values, pkValues, nil
}
