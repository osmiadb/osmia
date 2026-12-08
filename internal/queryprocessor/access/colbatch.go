package access

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan of an Append-Only table gives its rows by column, in ColBatches:
// the rows of a batch of the Columnar Store, with a vector of the values of
// each column that the scan reads, and a selection of the rows that the
// batch still gives. A scan reads only the columns that its statement
// reads: the rows hold NULL in the other columns. A scan with a Select
// decodes the columns that Select reads first, and Select narrows the
// selection of each batch before the Columnar Store decodes the other
// columns of its rows: a row group of which Select keeps no row has none of
// its other columns read.
//
// The bytes of a row are the bytes of the fields of the columns that the
// scan reads, without the IDs of the columns: what the row holds of the
// table as the table stores it.

// ColBatchRows is the most rows of a ColBatch, and ColBatchBytes bounds the
// raw row bytes decoded into a single ColBatch (always at least one row).
const (
	ColBatchRows  = 2048
	ColBatchBytes = 1 << 20
)

// ColBatch holds rows of an Append-Only table by column.
type ColBatch struct {
	// Len is the number of the rows. Sel holds the indexes of the rows that
	// the batch gives, in increasing order.
	Len int
	Sel []uint16
	// Times and Seqs hold the time index value and the sequence number of
	// each row, and Bytes the bytes of each row.
	Times []int64
	Seqs  []uint64
	Bytes []int
	// Cols holds the vector of each column that the scan read, by the
	// position of the column in the table, and nil for another column.
	Cols []*Vector
}

// Vector holds the values of one column of a ColBatch, by row.
type Vector struct {
	// Kind is the kind of the type of the column.
	Kind types.Kind
	// Null says whether the value of each row is NULL.
	Null []bool
	// Ints holds the integer of each value that is not NULL of a column of
	// the kinds INT64, TIMESTAMP, DATE, and INTERVAL: the number, the
	// microseconds, or the days. It is nil for the other kinds.
	Ints []int64
	// Values holds each value.
	Values []types.Value
}

// selectAll returns the indexes of n rows.
func selectAll(n int) []uint16 {
	sel := make([]uint16, n)
	for i := range sel {
		sel[i] = uint16(i)
	}
	return sel
}

// Row returns the values of the row at the index i of b, one for each of
// the width first positions: the values of the columns of the table that b
// holds, and NULL for the others.
func (b *ColBatch) Row(i, width int) []types.Value {
	row := make([]types.Value, width)
	for pos := range row {
		if pos < len(b.Cols) && b.Cols[pos] != nil {
			row[pos] = b.Cols[pos].Values[i]
		} else {
			row[pos] = types.Null()
		}
	}
	return row
}

// intKinds holds the kinds whose values a Vector holds in Ints.
var intKinds = map[types.Kind]bool{types.Int64: true, types.Timestamp: true, types.Date: true, types.Interval: true}

// IntKind reports whether a Vector holds the values of the kind k in Ints.
func IntKind(k types.Kind) bool { return intKinds[k] }

// colDecoder decodes the canonical values of the rows of an Append-Only
// table into the vectors of some of its columns.
type colDecoder struct {
	def  *catalog.Table
	byID []columnAt
	// want holds the positions of the columns that the decoder decodes.
	want []bool
}

// newColDecoder returns the decoder of the columns at the positions cols of
// the Append-Only table def, or of every column for nil.
func newColDecoder(def *catalog.Table, cols []int) *colDecoder {
	d := &colDecoder{def: def, want: make([]bool, len(def.Columns))}
	for pos, c := range def.Columns {
		d.byID = append(d.byID, columnAt{id: c.ID, pos: pos})
		d.want[pos] = cols == nil
	}
	for _, pos := range cols {
		d.want[pos] = true
	}
	slices.SortFunc(d.byID, func(a, b columnAt) int { return cmp.Compare(a.id, b.id) })
	return d
}

// ids returns the IDs of the columns of d, or nil for every column.
func (d *colDecoder) ids(all bool) []uint32 {
	if all {
		return nil
	}
	out := []uint32{}
	for pos, w := range d.want {
		if w {
			out = append(out, uint32(d.def.Columns[pos].ID))
		}
	}
	return out
}

// MemorySize returns the working-memory footprint in bytes of b: its per-row
// metadata slices and every decoded column vector.
func (b *ColBatch) MemorySize() int {
	// Per-row metadata: Sel (2 B) + Times (8 B) + Seqs (8 B) + Bytes (8 B) = 26 B.
	n := b.Len * 26
	for _, v := range b.Cols {
		if v == nil {
			continue
		}
		n += len(v.Null)
		if v.Ints != nil {
			n += len(v.Ints) * 8
		}
		n += ValuesMemorySize(v.Values)
	}
	return n
}

// decode returns the ColBatch of the rows of b, with every row in its
// selection. A value can hold the fields of other columns too, which it
// skips. It fails when a field is not valid, and when a column that does
// not allow NULL has no field.
func (d *colDecoder) decode(b txn.ColumnarBatch) (*ColBatch, error) {
	return d.decodeAccounted(b, nil)
}

// decodeAccounted is decode, charging the decoded ColBatch's working memory
// to scope as vectors and values are populated when scope is not nil.
func (d *colDecoder) decodeAccounted(b txn.ColumnarBatch, scope *account.Statement) (*ColBatch, error) {
	t := d.def
	n := len(b.Times)
	if n > ColBatchRows {
		return nil, fmt.Errorf("a batch of the Append-Only table %d has %d rows, more than %d", t.ID, n, ColBatchRows)
	}
	if scope != nil && n > 0 {
		base := n * 26
		for pos, w := range d.want {
			if !w {
				continue
			}
			base += n * (1 + ValueSlotBytes)
			if intKinds[t.Columns[pos].Type.Kind()] {
				base += n * 8
			}
		}
		if err := scope.Hold(base); err != nil {
			return nil, err
		}
	}
	cb := &ColBatch{Len: n, Sel: selectAll(n), Times: b.Times, Seqs: b.Seqs, Bytes: make([]int, n), Cols: make([]*Vector, len(t.Columns))}
	for pos, w := range d.want {
		if !w {
			continue
		}
		c := t.Columns[pos]
		kind := c.Type.Kind()
		v := &Vector{Kind: kind, Null: make([]bool, n), Values: make([]types.Value, n)}
		if intKinds[kind] {
			v.Ints = make([]int64, n)
		}
		initNull, initVal := true, types.Null()
		var initInt int64
		if c.HasOriginDefault {
			orig, err := originDefault(c)
			if err != nil {
				return nil, fmt.Errorf("decode a row of the Append-Only table %d: the column %q origin default: %w", t.ID, c.Name, err)
			}
			if !orig.IsNull() {
				initNull, initVal = false, orig
				if v.Ints != nil {
					initInt = IntOf(orig)
				}
				if scope != nil && n > 0 {
					if extra := ValueMemorySize(orig) - ValueSlotBytes; extra > 0 {
						if err := scope.Hold(n * extra); err != nil {
							return nil, err
						}
					}
				}
			}
		}
		for i := range n {
			v.Null[i], v.Values[i] = initNull, initVal
			if v.Ints != nil && !initNull {
				v.Ints[i] = initInt
			}
		}
		cb.Cols[pos] = v
	}
	for i, value := range b.Values {
		if err := d.row(cb, i, value, scope); err != nil {
			return nil, err
		}
	}
	for pos, v := range cb.Cols {
		if v == nil || t.Columns[pos].Type.Nullable() {
			continue
		}
		if slices.Contains(v.Null, true) {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the row has no value of the column %q, which does not allow NULL", t.ID, t.Columns[pos].Name)
		}
	}
	return cb, nil
}

// row decodes the canonical value value of the row at i into cb, charging
// each non-NULL value's extra memory above ValueSlotBytes to scope when non-nil.
func (d *colDecoder) row(cb *ColBatch, i int, value []byte, scope *account.Statement) error {
	t := d.def
	next := 0
	var last uint64
	for rest := value; len(rest) > 0; {
		id, n := uvarint(rest)
		switch {
		case n == 0:
			return fmt.Errorf("decode a row of the Append-Only table %d: a column ID is not a varint in its shortest form", t.ID)
		case id <= last:
			return fmt.Errorf("decode a row of the Append-Only table %d: the column ID %d follows the column ID %d", t.ID, id, last)
		}
		last = id
		rest = rest[n:]
		header, h := uvarint(rest)
		if h == 0 || header == 0 || header-1 > uint64(len(rest)-h) {
			return fmt.Errorf("decode a row of the Append-Only table %d: the field of the column ID %d has no valid header", t.ID, id)
		}
		payload := rest[h : h+int(header-1)]
		rest = rest[h+int(header-1):]
		for next < len(d.byID) && uint64(d.byID[next].id) < id {
			next++
		}
		if next == len(d.byID) || uint64(d.byID[next].id) != id || !d.want[d.byID[next].pos] {
			continue
		}
		pos := d.byID[next].pos
		c := t.Columns[pos]
		v, err := decodeField(c, false, payload)
		if err != nil {
			return fmt.Errorf("decode a row of the Append-Only table %d: the column %q: %w", t.ID, c.Name, err)
		}
		vec := cb.Cols[pos]
		if scope != nil {
			oldExtra := 0
			if !vec.Null[i] {
				oldExtra = ValueMemorySize(vec.Values[i]) - ValueSlotBytes
			}
			newExtra := ValueMemorySize(v) - ValueSlotBytes
			if delta := newExtra - oldExtra; delta > 0 {
				if err := scope.Hold(delta); err != nil {
					return err
				}
			} else if delta < 0 {
				scope.ReleaseBytes(-delta)
			}
		}
		vec.Null[i], vec.Values[i] = false, v
		if vec.Ints != nil {
			vec.Ints[i] = IntOf(v)
		}
		cb.Bytes[i] += h + len(payload)
	}
	return nil
}

// IntOf returns the integer that a Vector holds in Ints for v, a value of
// a kind of IntKind that is not NULL.
func IntOf(v types.Value) int64 {
	//exhaustive:ignore
	switch v.Kind() {
	case types.Timestamp:
		return v.AsTimestamp().Micros()
	case types.Date:
		return int64(v.AsDate().Days())
	case types.Interval:
		return v.AsInterval().Micros()
	}
	return v.AsInt64()
}

// RecordTimeRead adds to the reads of tx the range of the conflicts of the
// rows of the Append-Only table t whose time index values are from lo up to
// hi, with the source src. In a table with a tenant column, the range is of
// the tenant of t, or of every tenant for the zero ID.
func RecordTimeRead(tx ReverseTxn, t Table, lo, hi int64, src txn.Source) error {
	if lo > hi {
		return nil
	}
	lower, upper, err := txn.ColumnarRange(t.Def, t.Tenant, lo, hi)
	if err != nil {
		return err
	}
	return tx.RecordReadRange(src, lower, upper)
}

// sliceColumnarBatch returns the sub-batch of rows [lo, hi) of b without
// copying underlying slice data.
func sliceColumnarBatch(b txn.ColumnarBatch, lo, hi int) txn.ColumnarBatch {
	var out txn.ColumnarBatch
	if b.Tenants != nil {
		out.Tenants = b.Tenants[lo:hi]
	}
	out.Times = b.Times[lo:hi]
	out.Seqs = b.Seqs[lo:hi]
	out.Values = b.Values[lo:hi]
	return out
}

// forEachBoundedSubBatch slices b into contiguous sub-batches each bounded by
// ColBatchRows and ColBatchBytes (always at least one row) and calls fn with
// the starting offset and sub-batch.
func forEachBoundedSubBatch(b txn.ColumnarBatch, fn func(lo int, sub txn.ColumnarBatch) error) error {
	for lo := 0; lo < len(b.Times); {
		hi := lo + 1
		rawBytes := len(b.Values[lo])
		for hi < len(b.Times) && hi-lo < ColBatchRows && rawBytes+len(b.Values[hi]) <= ColBatchBytes {
			rawBytes += len(b.Values[hi])
			hi++
		}
		if err := fn(lo, sliceColumnarBatch(b, lo, hi)); err != nil {
			return err
		}
		lo = hi
	}
	return nil
}

// ScanTimeBatches reads the rows of the Append-Only table t in the range s
// through tx, and calls fn with each ColBatch, in the order of
// txn.ColumnarRead. fn returns false to stop the scan. In a table with a
// tenant column, the statement reads the rows of the tenant of t, or of
// every tenant for the zero ID. ScanTimeBatches records no read: the
// caller records the range that it reads with RecordTimeRead.
func ScanTimeBatches(tx ColumnarTxn, t Table, s TimeScan, fn func(b *ColBatch) (bool, error)) error {
	return ScanTimeBatchesAccounted(tx, nil, t, s, fn)
}

// ScanTimeBatchesAccounted is ScanTimeBatches with working-memory accounting
// for each live decoded ColBatch in a child scope of acct when acct is not nil.
func ScanTimeBatchesAccounted(tx ColumnarTxn, acct *account.Statement, t Table, s TimeScan, fn func(b *ColBatch) (bool, error)) error {
	if s.Lo > s.Hi {
		return nil
	}
	def := t.Def
	cols := s.Columns
	if cols != nil && s.Select != nil {
		cols = slices.Concat(cols, s.Filter)
	}
	d := newColDecoder(def, cols)
	o := txn.ColumnarScan{TimeMin: s.Lo, TimeMax: s.Hi, Equal: s.Equal, Reverse: s.Reverse, After: s.After, AfterTime: s.AfterTime, AfterSeq: s.AfterSeq, Columns: d.ids(cols == nil)}
	if def.HasTenant() {
		o.Tenant = t.Tenant
	}
	if s.Select != nil {
		fd := newColDecoder(def, s.Filter)
		o.Filter = fd.ids(false)
		o.Select = func(b txn.ColumnarBatch) ([]int, error) {
			var out []int
			err := forEachBoundedSubBatch(b, func(lo int, sub txn.ColumnarBatch) error {
				var scope *account.Statement
				if acct != nil {
					scope = acct.Scope()
					defer scope.Release()
				}
				cb, err := fd.decodeAccounted(sub, scope)
				if err != nil {
					return err
				}
				if err := s.Select(cb); err != nil {
					return err
				}
				for _, i := range cb.Sel {
					out = append(out, lo+int(i))
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
			return out, nil
		}
	}
	err := tx.ScanColumnar(def, o, func(b txn.ColumnarBatch) error {
		return forEachBoundedSubBatch(b, func(_ int, sub txn.ColumnarBatch) error {
			var scope *account.Statement
			if acct != nil {
				scope = acct.Scope()
				defer scope.Release()
			}
			cb, err := d.decodeAccounted(sub, scope)
			if err != nil {
				return err
			}
			more, err := fn(cb)
			if err == nil && !more {
				return errTimeScanStop
			}
			return err
		})
	})
	if errors.Is(err, errTimeScanStop) {
		return nil
	}
	return err
}
