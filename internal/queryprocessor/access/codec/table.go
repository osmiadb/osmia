package codec

import (
	"github.com/osmiadb/osmia/internal/format/ids"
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
}

// NewRow builds a Row holding values and the scan metadata supplied by a
// reader.
func NewRow(values []types.Value, key []byte, rowID ids.RowID, lacksLate bool, cursor []types.Value) Row {
	return Row{
		Values:    values,
		key:       key,
		rowID:     rowID,
		lacksLate: lacksLate,
		cursor:    cursor,
	}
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

// LacksLate reports whether a columnar scan left out the value of a late
// column of r, which its .cpart file does not hold: r holds NULL there, and
// Materialize reads the value.
func (r Row) LacksLate() bool { return r.lacksLate }

// CursorValues returns a copy of r.Values with scanned index key columns
// substituted when an index entry disagrees with the table row, or nil when
// r.Values matches the scanned key.
func (r Row) CursorValues() []types.Value { return r.cursor }

// Size returns the size of the row r from Encode as the table stores it: the
// bytes of its key and of its value.
func (r Row) Size() int { return len(r.key) + len(r.value) }
