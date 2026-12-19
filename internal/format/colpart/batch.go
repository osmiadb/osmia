// Package colpart holds the types that the Columnar Store and the Query
// Processor share to write and read the columnar projection of a table: the
// columns and the rows that a build of .cpart files writes, the batch of
// rows that a scan of a .cpart file fills, and the read-only views of the
// .cpart files that a snapshot pins.
//
// A ColBatch holds at most MaxBatchRows rows of one Row Group. Each column
// of the batch is a Vec: one typed slice for the values, a bitset of the
// rows whose value is NULL, and a bitset of the STRING values that the
// projection does not hold because they are longer than its limit. The
// value of a row that one of the bitsets marks is not in the slice: the slice
// holds a zero value at its index. The Selection of the batch lists the rows
// that the filters of a scan kept, in increasing order.
//
// Reset gives each slice of a batch room for MaxBatchRows values, and keeps
// that memory for the next batch. Only the slice of the Kind of a Vec has
// memory. The bytes of an Arena grow up to MaxArenaBytes on their own, and
// Reset drops them when they grew past that. So a scan that reuses one batch
// holds a bounded amount of memory, and allocates nothing in the steady
// state.
package colpart

import "github.com/osmiadb/osmia/internal/format/ids"

const (
	// MaxBatchRows is the number of rows of a full batch.
	MaxBatchRows = 2048
	// RowGroupRows is the number of rows of a full Row Group of a .cpart
	// file.
	RowGroupRows = 8192
	// MaxArenaBytes is the capacity of an Arena that Reset keeps: a full
	// batch of STRING values of 256 bytes, the longest that the projection
	// holds.
	MaxArenaBytes = MaxBatchRows * 256
)

// Kind is the layout of the values of a Vec. Each SQL type that the
// projection holds has one layout: TIMESTAMP (microseconds), DATE (days), and
// INTERVAL (microseconds) use Int64, and UUID uses Bytes16.
type Kind uint8

// The kinds of a Vec. A Vec of KindInvalid has no values.
const (
	KindInvalid Kind = iota
	KindBool
	KindInt64
	KindUint64
	KindFloat64
	KindDecimal
	KindBytes16
	KindString
)

// Decimal128 is the coefficient of a DECIMAL value times its sign, as a
// 128-bit two's complement integer. The scale is the Scale of its Vec.
type Decimal128 struct {
	Hi int64
	Lo uint64
}

// Bitset is a set of the rows of a batch.
type Bitset [MaxBatchRows / 64]uint64

// Set adds the row i.
func (b *Bitset) Set(i int) { b[i>>6] |= 1 << (i & 63) }

// Test reports whether the set has the row i.
func (b *Bitset) Test(i int) bool { return b[i>>6]&(1<<(i&63)) != 0 }

// Arena holds a list of byte strings in one buffer.
type Arena struct {
	data []byte
	ends []uint32
}

// Append adds s at the end of the list.
func (a *Arena) Append(s []byte) {
	if need := len(a.data) + len(s); need > cap(a.data) {
		c := max(2*cap(a.data), need)
		if need <= MaxArenaBytes {
			c = min(c, MaxArenaBytes)
		}
		data := make([]byte, len(a.data), c)
		copy(data, a.data)
		a.data = data
	}
	a.data = append(a.data, s...)
	a.ends = append(a.ends, uint32(len(a.data)))
}

// Len returns the number of strings in the list.
func (a *Arena) Len() int { return len(a.ends) }

// At returns the string i. The caller does not change it, and does not keep
// it past the next Reset.
func (a *Arena) At(i int) []byte {
	start := uint32(0)
	if i > 0 {
		start = a.ends[i-1]
	}
	return a.data[start:a.ends[i]:a.ends[i]]
}

// Reset empties the list.
func (a *Arena) Reset() {
	if cap(a.data) > MaxArenaBytes {
		a.data = nil
	}
	a.data = a.data[:0]
	a.ends = batchSlice(a.ends, true)
}

// Vec is the values of one column of a batch.
type Vec struct {
	// ID is the column ID of the column.
	ID   ids.ColumnID
	Kind Kind
	// Scale is the scale of the values of a KindDecimal Vec.
	Scale uint8
	// Nulls is the rows whose value is NULL.
	Nulls Bitset
	// Oversized is the rows whose STRING value the projection does not
	// hold. A scan reads them from the KV Store.
	Oversized Bitset

	Bools    []bool
	Int64s   []int64
	Uint64s  []uint64
	Float64s []float64
	Decimals []Decimal128
	Bytes16  [][16]byte
	Strings  Arena
}

// Len returns the number of values in the slice of the Kind of v.
func (v *Vec) Len() int {
	switch v.Kind {
	case KindBool:
		return len(v.Bools)
	case KindInt64:
		return len(v.Int64s)
	case KindUint64:
		return len(v.Uint64s)
	case KindFloat64:
		return len(v.Float64s)
	case KindDecimal:
		return len(v.Decimals)
	case KindBytes16:
		return len(v.Bytes16)
	case KindString:
		return v.Strings.Len()
	case KindInvalid:
	}
	return 0
}

// Reset empties v and gives it the kind k.
func (v *Vec) Reset(k Kind) {
	v.Kind = k
	v.Scale = 0
	v.Nulls = Bitset{}
	v.Oversized = Bitset{}
	v.Bools = batchSlice(v.Bools, k == KindBool)
	v.Int64s = batchSlice(v.Int64s, k == KindInt64)
	v.Uint64s = batchSlice(v.Uint64s, k == KindUint64)
	v.Float64s = batchSlice(v.Float64s, k == KindFloat64)
	v.Decimals = batchSlice(v.Decimals, k == KindDecimal)
	v.Bytes16 = batchSlice(v.Bytes16, k == KindBytes16)
	if k == KindString {
		v.Strings.Reset()
	} else {
		v.Strings = Arena{}
	}
}

// Selection is the rows of a batch that a scan keeps, in increasing order.
type Selection []uint16

// Keep removes the rows for which keep returns false, and keeps the order of
// the others.
func (s *Selection) Keep(keep func(row uint16) bool) {
	out := (*s)[:0]
	for _, row := range *s {
		if keep(row) {
			out = append(out, row)
		}
	}
	*s = out
}

// ColBatch is a batch of at most MaxBatchRows rows of one Row Group.
type ColBatch struct {
	// Len is the number of rows of the batch.
	Len int
	// Sel is the rows of the batch that the scan keeps.
	Sel Selection
	// RowIDs is the Row ID of each row.
	RowIDs []ids.RowID
	// PKs is the encoded primary key of each row: the bytes of the key of
	// the row after its tenant part.
	PKs Arena
	// KVBytes is the size of each row in the working memory of a statement
	// that holds it: the larger of the bytes of its key and its value in the
	// KV Store and the sizes of all its values.
	KVBytes []uint32
	// Cols is the values of the columns that the scan reads, one Vec for
	// each column ID.
	Cols []*Vec
}

// Reset empties b and each of its columns, and keeps their memory. It keeps
// the kind of each column.
func (b *ColBatch) Reset() {
	b.Len = 0
	b.Sel = batchSlice(b.Sel, true)
	b.RowIDs = batchSlice(b.RowIDs, true)
	b.PKs.Reset()
	b.KVBytes = batchSlice(b.KVBytes, true)
	for _, v := range b.Cols {
		v.Reset(v.Kind)
	}
}

// Col returns the column id of b, emptied with the kind k. It adds the
// column when b does not have it.
func (b *ColBatch) Col(id ids.ColumnID, k Kind) *Vec {
	for _, v := range b.Cols {
		if v.ID == id {
			v.Reset(k)
			return v
		}
	}
	v := &Vec{ID: id}
	v.Reset(k)
	b.Cols = append(b.Cols, v)
	return v
}

// SelectAll sets Sel to every row of the batch.
func (b *ColBatch) SelectAll() {
	b.Sel = b.Sel[:0]
	for i := range b.Len {
		b.Sel = append(b.Sel, uint16(i))
	}
}

// batchSlice returns s emptied, with room for MaxBatchRows values when used
// is true, and nil when it is false.
func batchSlice[S ~[]E, E any](s S, used bool) S {
	if !used {
		return nil
	}
	if cap(s) != MaxBatchRows {
		return make(S, 0, MaxBatchRows)
	}
	return s[:0]
}
