// Package access reads and writes the tables of the statements: it maps
// rows to keys, values, and ranges of the KV Store.
//
// A statement says what it does to a row of a table: insert this row, change
// that row to this one, remove that row. The package turns each change into
// the writes of the transaction, with the entries of the indexes and of the
// unique constraints of the row, checks that no other row has the primary
// key of a new row, and turns a range of a key of a table into the range of
// keys that a scan reads: the keys of the rows for the primary key, and the
// keys of the entries for a unique constraint or an index. The keys of the
// definitions and of the names of the tables that DDL writes are built here
// too. Package keyspace builds every key from its parts.
//
// The definition of a table says whether the keys of its rows have a tenant
// ID: they have one when the table has a tenant column. The tenant ID of the
// key of a row is the tenant ID of the value of its tenant column. The tenant
// ID of the transaction does not build a key: it limits the rows that a
// statement reads and writes, and a row that the statement writes must have
// it. So no caller gives the tenant ID of a key, and a key always has the
// tenant ID of its row.
//
// The functions read and write through a Txn: the transaction of the
// statement, which records the reads that decide its conflicts. The
// transaction keeps the table with each write of a row. When the catalog
// changed before the commit, it builds the row again through the table,
// with the new definition.
//
// The events of the Streams are no rows: stream.go checks the parts of an
// event, which the transaction keeps until its commit, reads the events of
// a Stream through the keys of its indexes, and writes the definitions of
// the Streams. streampage.go reads a page of the events of one tenant in the
// order of seq.
//
// Single-column bitmap indexes and internal monotonic row IDs are maintained
// through BitmapTxn (ApplyBitmap), evaluated with 3-valued (True, False)
// RoaringBitmap algebra (EvalBitmap), ordered via 0x01 reverse entries
// (ScanBitmap), and key-order paginated over 0x00 chunks with row_id_map PK
// tie-breaking and a 64 MiB per-page scanned-byte cutoff (ScanBitmapPage).
// Tables without bitmap indexes write no row_id_counter, row_id_map, or
// table_row row ID tag.
//
// The rows of an Append-Only table have no key: the transaction keeps them
// for the Columnar Store, and a scan reads them by the range of their time
// index values (appendonly.go).
package access

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Txn is the transaction through which a statement reads and writes the
// keys of the tables.
type Txn interface {
	// Get returns the value at key, and adds key to the reads of the
	// transaction, as a read through the source src, or with no source for
	// nil.
	Get(src txn.Source, key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys, and adds the range to the reads of the
	// transaction, as a read through the source src, or with no source for
	// nil. lower is in the range, and upper is not. A nil upper is after
	// every key. fn must not keep key or value after it returns. Scan stops
	// at the first error of fn, and returns it.
	Scan(src txn.Source, lower, upper []byte, fn func(key, value []byte) error) error
	// Put writes value at key. The transaction keeps key and value, so the
	// caller does not change them after the call.
	Put(key, value []byte)
	// Delete removes key.
	Delete(key []byte)
	// PutRow writes value at key, as Put does. key and value encode a row of
	// rows. The transaction keeps rows, and builds the row again through it
	// when the catalog changed before its commit.
	PutRow(key, value []byte, rows txn.Rows)
	// DeleteRow removes key, as Delete does. key is the key of a row of
	// rows, which the transaction keeps as PutRow does.
	DeleteRow(key []byte, rows txn.Rows)
	// DeleteRange removes every key from lower up to upper: the keys at the
	// snapshot, and the keys that the transaction wrote before the call.
	// lower is in the range, and upper is not. lower is before upper. A key
	// that the transaction writes after the call stays, and later reads of
	// the transaction see only those keys in the range. The transaction
	// keeps lower and upper, so the caller does not change them after the
	// call.
	DeleteRange(lower, upper []byte)
	// Wrote reports whether the transaction wrote key: a Put or a Delete of
	// key, which no later DeleteRange removed.
	Wrote(key []byte) bool
	// Require adds a condition that the state at the commit must meet.
	Require(p txn.Precondition)
	// Truncated records that a statement truncated the rows of the table id
	// of the tenant ten, or of every tenant for the zero ID. HasTruncated
	// reports whether a statement of the transaction did so for the rows of
	// ten, and the transaction wrote no row of the table since.
	Truncated(id catalog.ObjectID, ten tenant.ID)
	HasTruncated(id catalog.ObjectID, ten tenant.ID) bool
	// Lookup returns the value at key, as Get does, and adds nothing to the
	// reads of the transaction.
	Lookup(key []byte) (value []byte, found bool, err error)
	// CatalogBytes returns the size of the catalog as the transaction reads
	// it: the sum of the sizes of the encoded definitions of its objects. It
	// adds nothing to the reads of the transaction.
	CatalogBytes() (int64, error)
	// ColumnarTxn appends, reads, and deletes the rows of the Append-Only
	// tables.
	ColumnarTxn
}

// ReverseTxn extends Txn with reverse range scanning and explicit OCC read
// recording used by reverse scans and key-order pagination.
type ReverseTxn interface {
	Txn
	// ScanReverse calls fn with each key from lower up to upper and its value,
	// in reverse key order, and adds the range to the reads of the transaction.
	ScanReverse(src txn.Source, lower, upper []byte, fn func(key, value []byte) error) error
	// LookupRange calls fn with each key from lower up to upper and its value,
	// in key order, without adding the range to the reads of the transaction.
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	// LookupRangeReverse calls fn with each key from lower up to upper and its
	// value, in reverse key order, without adding the range to the reads of
	// the transaction.
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// RecordReadRange adds the half-open range [lower, upper) to the reads of
	// the transaction under src without scanning.
	RecordReadRange(src txn.Source, lower, upper []byte) error
	// RecordReadKey adds the point read of key to the reads of the transaction
	// under src without reading its value.
	RecordReadKey(src txn.Source, key []byte) error
}

// Table is a table as one statement reads and writes it.
type Table struct {
	// Def is the definition of the table. It can be shared, so the package
	// does not change it.
	Def *catalog.Table
	// Name is the name of the table with its namespace, for the errors.
	Name string
	// Tenant is the tenant ID of the transaction of the statement, or the
	// zero ID when the transaction has none. In a table with a tenant
	// column, the statement reads and writes only the rows of Tenant, and
	// with the zero ID the rows of every tenant. A table without a tenant
	// column has no tenants, so the statement reads and writes each of its
	// rows.
	Tenant tenant.ID
	// Links holds what the checks of the links of a write to the table
	// read, or nil for a statement that only reads the table, or whose
	// table has no link and is the target of none.
	Links *Links
	// decoder is the decoder of the rows of the table that Prepare made,
	// or nil.
	decoder *rowDecoder
}

// EveryTenant reports whether the statement reads the rows of every tenant
// of t: t has a tenant column, and the transaction has no tenant ID. The key
// of a row has the tenant ID before the primary key, so these rows are not in
// the order of the primary key, and a range of the primary key is no range
// of their keys.
func (t Table) EveryTenant() bool { return t.Def.HasTenant() && t.Tenant == tenant.ID{} }

// rowMaxBytes is the limit of the size of a row, counted in the bytes of the
// encoded value of the row. A statement that writes a larger row fails with
// SIZE_LIMIT_EXCEEDED.
const rowMaxBytes = 32 << 20

// keyMaxBytes is the limit of the size of the primary key of a row, counted
// in the bytes of the encoded key of the row: the tag of its kind, the ID of
// the table, and the values of the primary key. A statement that writes a
// row with a larger key fails with INVALID_VALUE.
const keyMaxBytes = 4 << 10

// defectNullInNotNull is the defect of the test-only build that makes a
// statement write a row with NULL in a column that does not allow NULL,
// instead of failing with NOT_NULL_VIOLATION.
const defectNullInNotNull = "null_in_not_null_column"

// Row is a row of a table: its values, one for each column of the table in
// the order of its columns, and its key. A Row from Encode also has the
// value that the table stores. rowID is the internal monotonic row ID for
// tables with single-column bitmap indexes (0 when absent).
type Row struct {
	Values     []types.Value
	cursor     []types.Value
	key, value []byte
	rowID      uint64
	seq        uint64
}

// RowID returns the internal row ID of r, or 0 when r belongs to a table
// without single-column bitmap indexes.
func (r Row) RowID() uint64 { return r.rowID }

// Seq returns the sequence number of r, a row of an Append-Only table, or 0
// for a row of another table.
func (r Row) Seq() uint64 { return r.seq }

// CursorValues returns a copy of r.Values with scanned index key columns
// substituted when an index entry disagrees with the table row, or nil when
// r.Values matches the scanned key.
func (r Row) CursorValues() []types.Value { return r.cursor }

// columnError returns err, the failure of the check of the value of the
// column c of a row of t, with the column and the table in front of its
// message. It keeps the reason and the metadata of err.
func columnError(err error, t Table, c catalog.Column) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("encode a row of the table %d: the column %q: %w", t.Def.ID, c.Name, err)
	}
	//msgcheck:allow the text holds the names of a column and a table, which the rule allows
	return e.Within(fmt.Sprintf("the value of the column %s of the table %s", c.Name, t.Name))
}

// Encode checks the values of a row that a statement writes to t, and
// returns the row. It fails with NOT_NULL_VIOLATION when the row has NULL in
// a column that does not allow NULL, VALUE_OUT_OF_RANGE when a DECIMAL does
// not fit its type, INVALID_VALUE when a part of a value is NULL where its
// type has no NULL, such as a field of a Struct, INVALID_VALUE when the value of the
// tenant column breaks the rule of tenant IDs, TENANT_MISMATCH when the row
// is of another tenant than the transaction, INVALID_VALUE when the key of
// the row is larger than keyMaxBytes, and SIZE_LIMIT_EXCEEDED when the value
// of the row is larger than rowMaxBytes.
func Encode(t Table, values []types.Value) (Row, error) {
	def := t.Def
	if len(values) != len(def.Columns) {
		return Row{}, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", def.ID, len(values), len(def.Columns))
	}
	for j, c := range def.Columns {
		v := values[j]
		if v.IsNull() {
			if !allowsNull(c) {
				//msgcheck:allow the message and the metadata hold the names of a table and a column, which the rule allows
				return Row{}, dberr.New(reasons.NotNullViolation, fmt.Sprintf("the column %s of the table %s does not allow NULL", c.Name, t.Name),
					//msgcheck:allow the name of a table is allowed in an error
					dberr.Field(reasons.MetadataTable, t.Name),
					//msgcheck:allow the name of a column is allowed in an error
					dberr.Field(reasons.MetadataColumn, c.Name))
			}
			continue
		}
		if err := c.Type.Check(v); err != nil {
			return Row{}, columnError(err, t, c)
		}
	}
	id, err := t.writtenTenant(values)
	if err != nil {
		return Row{}, err
	}
	key, value, err := encodeRow(def, id, values)
	if err != nil {
		return Row{}, err
	}
	if len(key) > keyMaxBytes {
		//msgcheck:allow the message holds the names of a table and a constraint and sizes, which the rule allows
		return Row{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the primary key %s of a row of the table %s has %d bytes, more than the limit of %d bytes of a key", def.PrimaryKey.Name, t.Name, len(key), keyMaxBytes))
	}
	if len(value) > rowMaxBytes {
		//msgcheck:allow the message holds the name of a table and sizes, which the rule allows
		return Row{}, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("a row of the table %s has %d bytes, more than the limit of %d bytes of a row", t.Name, len(value), rowMaxBytes),
			dberr.Field(reasons.MetadataLimit, "row"))
	}
	return Row{Values: values, key: key, value: value}, nil
}

// writtenTenant returns the tenant ID of the row values that a statement
// writes to t, as rowTenant does. It fails with TENANT_MISMATCH when the row
// is of another tenant than the transaction.
func (t Table) writtenTenant(values []types.Value) (tenant.ID, error) {
	def := t.Def
	id, err := rowTenant(def, t.Name, values)
	if err != nil {
		return tenant.ID{}, err
	}
	if _, ok := t.Tenant.Get(); ok && def.HasTenant() && id != t.Tenant {
		pos, _ := def.ColumnIndex(def.TenantColumn)
		//msgcheck:allow the message holds the names of a column and a table, which the rule allows
		return tenant.ID{}, dberr.New(reasons.TenantMismatch, fmt.Sprintf("the tenant column %s of a row of the table %s has another tenant ID than the transaction; a transaction with a tenant ID writes only the rows of its tenant", def.Columns[pos].Name, t.Name))
	}
	return id, nil
}

// Size returns the size of the row r from Encode as the table stores it: the
// bytes of its key and of its value.
func (r Row) Size() int { return len(r.key) + len(r.value) }

// Change is the change of one row by a statement. Old is the row before the
// statement, from a scan, or nil for a row that the statement inserts. New
// is the row after the statement, from Encode, or nil for a row that the
// statement removes. N is the index of the row in the rows of the
// statement, counted from 0, which an error gives.
type Change struct {
	Old, New *Row
	N        int
}

// moves reports whether c removes the key of its old row: the statement
// removes the row, or gives it another primary key.
func (c Change) moves() bool {
	return c.Old != nil && (c.New == nil || string(c.Old.key) != string(c.New.key))
}

// writes returns the writes of the change c of a row: the old row whose key
// it removes, or nil, and the row that it writes, or nil, with whether the
// key of that row must be free. It is the one place that turns the change of
// a row into the writes of its key. The entries of the row follow the
// change by entryChanges.
func writes(c Change) (removed, put *Row, free bool) {
	if c.moves() {
		removed = c.Old
	}
	return removed, c.New, c.New != nil && (c.Old == nil || c.moves())
}

// Apply writes the changes of a statement to the table t, with the entries
// of its indexes and of its unique constraints, in two steps. It first
// removes the old row of each change that removes its key, and the entries
// that each change takes from its row. Then it writes the new row of each
// change, in the order of changes, and the entries that the change gives to
// its row. It fails with UNIQUE_VIOLATION when another row has the primary
// key of a row that the statement inserts or moves. So a row can take the
// key that another row of the same changes leaves, and an entry that
// another row of the changes leaves. Then it checks the entries that it
// wrote by the checks of their sets. Last, it checks the links of the
// changes, as Checks does at the end of a statement: a statement that
// passes its changes to one call of Apply ends with it. A statement that
// passes them to several calls keeps the checks of the links in a Checks.
// of names the rows of the statement in the errors, such as "VALUES".
//
// The transaction keeps t with each write of a row, as the table of the
// row, so the caller does not change t after the call. A statement that
// checks each row before the next passes one change at a time, with the
// same t. Apply passes each write through acct, the account of the
// statement, and stops at the first failure of the account. When Apply
// fails, tx can hold a part of the writes, and the transaction must not
// commit.
func Apply(tx Txn, acct *account.Statement, t *Table, of string, changes ...Change) error {
	var c Checks
	if err := c.Apply(tx, acct, t, of, changes...); err != nil {
		return err
	}
	return c.Finish(tx, acct)
}

// apply writes the changes as Apply does, with the sets of entries sets of
// the definition of t.
func apply(tx Txn, acct *account.Statement, t *Table, of string, sets []entrySet, changes []Change) error {
	for _, c := range changes {
		if removed, _, _ := writes(c); removed != nil {
			tx.DeleteRow(removed.key, (*rows)(t))
			if err := acct.Pass(len(removed.key)); err != nil {
				return err
			}
		}
		if err := removeEntries(tx, acct, *t, sets, c); err != nil {
			return err
		}
	}
	written := make([][]writtenEntry, len(sets))
	for _, c := range changes {
		_, put, free := writes(c)
		if put == nil {
			continue
		}
		if free {
			_, found, err := tx.Get(keyOf(*t, Key{Kind: PrimaryKey}), put.key)
			if err != nil {
				return err
			}
			if found {
				return duplicateKey(*t, rowName(c.N, of))
			}
		}
		tx.PutRow(put.key, put.value, (*rows)(t))
		if err := acct.Pass(len(put.key) + len(put.value)); err != nil {
			return err
		}
		if err := addEntries(tx, acct, *t, sets, c, rowName(c.N, of), written); err != nil {
			return err
		}
	}
	return verifyEntries(tx, acct, *t, sets, written)
}

// duplicateKey returns the UNIQUE_VIOLATION error of a row of the table t,
// whose primary key another row has. which says which row it is.
func duplicateKey(t Table, which string) error {
	//msgcheck:allow the message and the metadata hold the names of a table and a constraint, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.UniqueViolation, fmt.Sprintf("%s has the primary key of another row of the table %s; the constraint %s keeps the primary key unique", which, t.Name, t.Def.PrimaryKey.Name),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataTable, t.Name),
		//msgcheck:allow the name of a constraint is allowed in an error
		dberr.Field(reasons.MetadataConstraint, t.Def.PrimaryKey.Name))
}

// Wrote adds to the transaction the condition that the table t still exists
// at the commit. A statement calls it once, after it wrote rows of t. A
// table that the transaction created needs no condition, because no other
// transaction sees it before the commit. The transaction wrote the
// definition of such a table.
func Wrote(tx Txn, t Table) {
	if !tx.Wrote(catalog.DescriptorKey(t.Def.ID)) {
		tx.Require(tableExists{id: t.Def.ID, name: t.Name})
	}
}

// tableExists is the condition that the table with the object ID id, whose
// name with its namespace is name, still exists at the commit. A
// transaction that wrote rows of the table, which another transaction
// dropped after its snapshot, fails with OBJECT_NOT_FOUND.
type tableExists struct {
	id   catalog.ObjectID
	name string
}

// Check returns OBJECT_NOT_FOUND when state has no definition of the table.
func (c tableExists) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.id))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFound("table", c.name)
	}
	return nil
}
