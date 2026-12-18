package tablekey

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// A read of the entries of a unique constraint can take the entries whose
// first columns have some values, and whose next column has a value between
// two ends. The functions of this file give the keys of such a range. NULL is in no range between two ends, because a comparison with
// NULL is never TRUE, so the range holds only the values of the column with
// the mark of a value. A column in descending order holds its values in the
// reverse order, so the lower end of its values is the upper end of its keys.

// EntryBound is one end of a range of the values of a column of an entry.
// Inclusive is true when the value itself is in the range.
type EntryBound struct {
	Value     Value
	Inclusive bool
}

// UniqueEntryRangeSpan returns the range of the keys of the entries of the
// unique constraint constraintID of the table tableID for tenant whose first
// len(values) columns have the values values, and whose next column has a
// value that is not NULL, after each bound of lower, and before each bound
// of upper. desc is true when the next column is in descending order. With
// no bound, it is the range of every value of the next column but NULL. The
// range is empty, with End not after Start, when no value is in it. It fails
// when a value has no kind, and when the tenant ID has the byte that ends a
// tenant ID in a key.
func UniqueEntryRangeSpan(tableID ids.ObjectID, constraintID ids.ConstraintID, tenant keyspace.Tenant, values []EntryValue, desc bool, lower, upper []EntryBound) (keyspace.Span, error) {
	prefix, err := UniqueEntryPrefix(tableID, constraintID, tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	return entryRangeSpan(prefix, keys.UniqueEntry, values, desc, lower, upper)
}

// entryRangeSpan returns the range of the keys that begin with prefix, the
// start of the keys of the entries of one index or unique constraint and
// one tenant, then have the values values, and then a value of the next
// column that is not NULL and is in the bounds lower and upper. kind names
// the kind of the keys in the errors.
func entryRangeSpan(prefix []byte, kind keys.Kind, values []EntryValue, desc bool, lower, upper []EntryBound) (keyspace.Span, error) {
	at, err := entryKey(prefix, kind, values, nil)
	if err != nil {
		return keyspace.Span{}, err
	}
	// The keys of the values of the column that are not NULL begin with the
	// mark of a value.
	mark := entryValueMark
	if desc {
		mark = ^mark
	}
	s := keyenc.PrefixSpan(append(at[:len(at):len(at)], mark))
	// valueSpan returns the keys whose column has the value v.
	valueSpan := func(v Value) (keyspace.Span, error) {
		key, err := entryKey(at[:len(at):len(at)], kind, []EntryValue{EntryOf(v, desc)}, nil)
		if err != nil {
			return keyspace.Span{}, err
		}
		return keyenc.PrefixSpan(key), nil
	}
	// The keys of a lower end of the values come before the keys of the
	// values after it in an ascending column, and after them in a
	// descending one.
	for _, b := range lower {
		vs, err := valueSpan(b.Value)
		if err != nil {
			return keyspace.Span{}, err
		}
		if desc {
			s.End = minKey(s.End, pick(b.Inclusive, vs.End, vs.Start))
		} else {
			s.Start = maxKey(s.Start, pick(b.Inclusive, vs.Start, vs.End))
		}
	}
	for _, b := range upper {
		vs, err := valueSpan(b.Value)
		if err != nil {
			return keyspace.Span{}, err
		}
		if desc {
			s.Start = maxKey(s.Start, pick(b.Inclusive, vs.Start, vs.End))
		} else {
			s.End = minKey(s.End, pick(b.Inclusive, vs.End, vs.Start))
		}
	}
	return s, nil
}

// pick returns a when inclusive is true, and b otherwise.
func pick(inclusive bool, a, b []byte) []byte {
	if inclusive {
		return a
	}
	return b
}

// maxKey returns the later of the keys a and b.
func maxKey(a, b []byte) []byte {
	if bytes.Compare(a, b) >= 0 {
		return a
	}
	return b
}

// minKey returns the earlier of the keys a and b.
func minKey(a, b []byte) []byte {
	if bytes.Compare(a, b) <= 0 {
		return a
	}
	return b
}
