package codec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// rowMaxBytes is the limit of the size of a row, counted in the bytes of the
// encoded value of the row. A statement that writes a larger row fails with
// SIZE_LIMIT_EXCEEDED.
const rowMaxBytes = 32 << 20

// KeyMaxBytes is the limit of the size of the primary key of a row, counted
// in the bytes of the encoded key of the row: the tag of its kind, the ID of
// the table, and the values of the primary key. The key of each entry of an
// index or of a UNIQUE constraint of the row has the same limit. A
// statement that writes a row with a larger key fails with INVALID_VALUE.
const KeyMaxBytes = 4 << 10

// Table is a table as one statement reads and writes it, with the decoder
// of its rows when Prepare made it. Its methods encode and decode the rows of
// the table.
type Table struct {
	catalog.TableRef
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. In a table with a tenant
	// column, the statement reads and writes only the rows of Tenant, and
	// with the zero ID the rows of every tenant. A table without a tenant
	// column has no tenants, so the statement reads and writes each of its
	// rows.
	Tenant tenant.Key
	// decoder is the decoder of the rows of the table that Prepare made,
	// or nil.
	decoder *rowDecoder
	// prepared holds the write types that Prepare computed, or nothing when
	// it did not or could not compute them.
	prepared opt.Val[preparedWrite]
}

// preparedWrite is what Prepare computed for the writes of one definition. It
// holds only while the Table has that definition.
type preparedWrite struct {
	def *catalog.Table
	// types holds the effective write type of each column of def, or nothing
	// when no pending change alters a write type.
	types []types.Type
	// hasDeleteOnly is true when def has any StageDeleteOnly column.
	hasDeleteOnly bool
}

// EveryTenant reports whether the statement reads the rows of every tenant
// of t: t has a tenant column, and the request has no tenant, which a CROSS
// TENANT query is. The key of a row has the tenant ID before the primary
// key, so these rows are not in the order of the primary key, and a range
// of the primary key is no range of their keys.
func (t Table) EveryTenant() bool { return t.Def.HasTenant() && t.Tenant == tenant.Key{} }

// Row is a row of a table: its values, one for each column of the table in
// the order of its columns, and its key. A Row from Encode also has the
// value that the table stores. rowID is the internal monotonic row ID for
// tables with row IDs (0 when absent). lacksLate is true when a columnar
// scan left out the value of a late column of the row.
type Row struct {
	Values     []types.Value
	cursor     []types.Value
	key, value []byte
	rowID      ids.RowID
	lacksLate  bool
	// missing holds the sorted column IDs omitted from the decoded row
	// payload (distinct from explicit NULL fields).
	missing []catalog.ColumnID
	// kept marks column positions whose raw field bytes (or absence) were
	// copied verbatim from a KVRow by EncodeFrom.
	kept []bool
	// cells holds out-of-line column payloads produced by Encode or EncodeFrom
	// when cell splitting is enabled.
	cells []Cell
	// marks holds external cell marks in ascending column ID order, captured
	// during encode or Stored.Row.
	marks []ColumnMark
}

func newRow(values []types.Value, key []byte, rowID ids.RowID, lacksLate bool, cursor []types.Value) Row {
	return Row{
		Values:    values,
		key:       key,
		rowID:     rowID,
		lacksLate: lacksLate,
		cursor:    cursor,
	}
}

// NewProjectionRow builds a Row materialized from a .cpart columnar projection.
// It is distinct from KVRow so it cannot be passed as rowwrite.Change.Old.
func NewProjectionRow(values []types.Value, key []byte, rowID ids.RowID, lacksLate bool) Row {
	return newRow(values, key, rowID, lacksLate, nil)
}

// NewCoverRow builds a Row materialized from a covering index or unique entry.
// It is distinct from KVRow so it cannot be passed as rowwrite.Change.Old.
func NewCoverRow(values []types.Value, key []byte, rowID ids.RowID) Row {
	return newRow(values, key, rowID, false, nil)
}

// WithCursor returns a copy of r carrying cursor values.
func (r Row) WithCursor(cursor []types.Value) Row {
	r.cursor = cursor
	return r
}

// KeptFromOld reports whether EncodeFrom copied column pos verbatim (or kept
// it absent) from the old KVRow without re-encoding values[pos].
func (r Row) KeptFromOld(pos int) bool {
	return pos >= 0 && pos < len(r.kept) && r.kept[pos]
}

// Key returns the key of the row r, which no other row of its table has.
// The caller does not change it.
func (r Row) Key() []byte { return r.key }

// Value returns the encoded value of the row r from Encode. The caller does
// not change it.
func (r Row) Value() []byte { return r.value }

// RowID returns the internal row ID of r, or 0 when r belongs to a table
// without row IDs.
func (r Row) RowID() ids.RowID { return r.rowID }

// WithRowID returns a copy of r carrying rowID.
func (r Row) WithRowID(rowID ids.RowID) Row {
	r.rowID = rowID
	return r
}

// WithMissing returns a copy of r carrying sorted missing column IDs.
func (r Row) WithMissing(missing []catalog.ColumnID) Row {
	r.missing = missing
	return r
}

// Missing returns the sorted column IDs omitted from r's payload. The caller
// does not change the slice.
func (r Row) Missing() []catalog.ColumnID { return r.missing }

// IsMissing reports whether the row payload omitted column id (as distinct
// from storing an explicit NULL field).
func (r Row) IsMissing(id catalog.ColumnID) bool {
	if len(r.missing) == 0 {
		return false
	}
	_, ok := slices.BinarySearch(r.missing, id)
	return ok
}

// LacksLate reports whether a columnar scan left out the value of a late
// column of r, which its .cpart file does not hold: r holds NULL there, and
// Materialize reads the value.
func (r Row) LacksLate() bool { return r.lacksLate }

// CursorValues returns a copy of r.Values with scanned index key columns
// substituted when an index entry disagrees with the table row, or nil when
// r.Values matches the scanned key.
func (r Row) CursorValues() []types.Value { return r.cursor }

// Size returns the counted size of the row r from Encode as the table stores
// it: the bytes of its key and the inline-equivalent bytes of its value.
func (r Row) Size() int { return int(rowvalue.CountedSize(r.key, r.value)) }

// Cells returns the out-of-line column payloads produced by Encode or
// EncodeFrom in ascending column ID order. The caller does not change it.
func (r Row) Cells() []Cell { return r.cells }

// Marks returns all external cell marks on r in ascending column ID order.
// The caller does not change the slice.
func (r Row) Marks() []ColumnMark { return r.marks }

// Mark returns the decoded external cell mark of column id on r, or false
// when column id is inline, NULL, or absent.
func (r Row) Mark(id catalog.ColumnID) (rowvalue.Mark, bool) {
	return findColumnMark(r.marks, id)
}
