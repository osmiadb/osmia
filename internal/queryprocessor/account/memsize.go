package account

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Deterministic in-memory byte costs for statement working memory and
// computed-value bounds. These constants mirror Go's 64-bit struct and
// container sizes while remaining independent of GC state or runtime layout.
const (
	// ValueSlotBytes is the fixed in-memory size of one SQL value slot.
	ValueSlotBytes = 64

	// CollectedRowOverhead is the fixed per-row overhead of a collected
	// result row or reverse-pagination buffer entry.
	CollectedRowOverhead = 32

	// SortRowOverhead is the fixed per-row overhead of a held sort or top-K
	// heap entry (primary entry and merge scratch slot).
	SortRowOverhead = 128

	// HashEntryOverhead is the fixed per-entry hash table and bucket
	// overhead for DISTINCT, UNION, COUNT(DISTINCT), and IN (<query>) sets.
	HashEntryOverhead = 80

	// GroupOverhead is the fixed per-group struct and hash-index overhead
	// in GROUP BY, excluding keys and aggregates.
	GroupOverhead = 256

	// GroupAggregateOverhead is the fixed per-aggregate state overhead in
	// each GROUP BY group.
	GroupAggregateOverhead = 160

	// GroupDistinctOverhead is the extra fixed per-aggregate overhead when
	// an aggregate uses DISTINCT.
	GroupDistinctOverhead = 128

	// BitmapOrderEntryOverhead is the fixed per-row overhead of a candidate
	// held for bitmap ORDER BY or tie-breaking sort.
	BitmapOrderEntryOverhead = 64

	// BitmapOrderKeyOverhead is the fixed per-ORDER-BY-column slice header
	// overhead of a bitmap ORDER BY sort candidate.
	BitmapOrderKeyOverhead = 24

	// RowErrorOverhead is the fixed in-memory size of one RowError that a
	// statement holds for its result.
	RowErrorOverhead = 64

	// ReturnedRowIndexBytes is the in-memory size of the input position
	// that a statement holds for each row of its result.
	ReturnedRowIndexBytes = 4
)

// RowErrorMemorySize returns the working-memory size of the RowError re:
// RowErrorOverhead, plus the bytes of its reason, of its message, and of
// each key and value of its metadata.
func RowErrorMemorySize(re dberr.RowError) int {
	n := RowErrorOverhead + len(re.Reason.Reason()) + len(re.Message)
	for k, v := range re.Metadata {
		n += len(k) + len(v)
	}
	return n
}

// BytesMemorySize returns the deterministic in-memory size of a STRING, BYTES,
// or JSON value of n payload bytes.
func BytesMemorySize(n int) int { return ValueSlotBytes + n }

// ValueMemorySize returns the deterministic in-memory size of v: ValueSlotBytes
// plus byte-slice payload for STRING/BYTES/JSON, plus the recursive sizes of
// all elements, map entries, or struct fields (including NULL fields).
func ValueMemorySize(v types.Value) int {
	if size, ok := types.HoleMemorySize(v); ok {
		return size
	}
	n := ValueSlotBytes
	if v.IsNull() {
		return n
	}
	switch v.Kind() {
	case types.String:
		n += len(v.AsString())
	case types.Bytes:
		n += len(v.AsBytes())
	case types.JSON:
		n += len(v.AsJSON())
	case types.Array:
		for _, e := range v.Elems() {
			n += ValueMemorySize(e)
		}
		return n
	case types.Map:
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += ValueMemorySize(k) + ValueMemorySize(e)
		}
		return n
	case types.Struct:
		for _, f := range v.Fields() {
			n += ValueMemorySize(f)
		}
		return n
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.Nominal:
	}
	return n
}

// ValuesMemorySize returns the sum of ValueMemorySize over values.
func ValuesMemorySize(values []types.Value) int {
	n := 0
	for _, v := range values {
		n += ValueMemorySize(v)
	}
	return n
}

// RowMemorySize returns the working-memory body size of a held table row: the
// greater of its encoded KV byte size and the in-memory size of its column
// values.
func RowMemorySize(encodedBytes int, values []types.Value) int {
	return max(encodedBytes, ValuesMemorySize(values))
}

// CollectedRowSize returns the working-memory size of a row held in a
// collected statement result or reverse-pagination buffer.
func CollectedRowSize(values []types.Value) int {
	return CollectedRowOverhead + ValuesMemorySize(values)
}

// HashEntrySize returns the working-memory size of a unique row held in a
// hash set (DISTINCT, UNION, COUNT(DISTINCT)).
func HashEntrySize(values []types.Value) int {
	return HashEntryOverhead + ValuesMemorySize(values)
}

// GroupMemorySize returns the working-memory size of one GROUP BY group with
// keys, aggregates total aggregates, and distinctAggregates DISTINCT
// aggregates.
func GroupMemorySize(keys []types.Value, aggregates, distinctAggregates int) int {
	return GroupOverhead + ValuesMemorySize(keys) + aggregates*GroupAggregateOverhead + distinctAggregates*GroupDistinctOverhead
}

// FixedSize reports whether ValueMemorySize returns one size for each value
// of the type t that is not NULL: whether t is no STRING, BYTES, JSON,
// Array, Map, or Struct.
func FixedSize(t types.Type) bool {
	switch t.ValueType().Kind() {
	case types.String, types.Bytes, types.JSON, types.Array, types.Map, types.Struct:
		return false
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.Nominal:
	}
	return true
}

// EqualSize reports whether ValueMemorySize returns one size for two values
// of the type t that = finds equal: whether no part of t is JSON. Two JSON
// documents with equal content can have texts of different lengths.
func EqualSize(t types.Type) bool {
	t = t.ValueType()
	switch t.Kind() {
	case types.JSON:
		return false
	case types.Array:
		return EqualSize(t.Elem())
	case types.Map:
		return EqualSize(t.Key()) && EqualSize(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			if !EqualSize(f.Type) {
				return false
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.Nominal:
	}
	return true
}
