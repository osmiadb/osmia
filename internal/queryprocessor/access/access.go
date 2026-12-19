// Package access reads and writes the tables of the statements: it maps
// rows to keys, values, and ranges of the KV Store.
//
// A statement says what it does to a row of a table: insert this row, change
// that row to this one, remove that row. The package turns each change into
// the writes of the transaction, with the entries of the indexes and of the
// unique constraints of the row, checks that no other row has the primary
// key of a new row, and turns a range of a key of a table into the range of
// keys that a scan reads: the keys of the rows for the primary key, and the
// keys of the entries for a unique constraint or an index. Package keyspace
// builds every key from its parts.
//
// The definition of a table says whether the keys of its rows have a tenant
// ID: they have one when the table has a tenant column. The tenant ID of the
// key of a row is the tenant ID of the value of its tenant column. The tenant
// ID of the transaction does not build a key: it limits the rows that a
// statement reads and writes, and a row that the statement writes must have
// it. So no caller gives the tenant ID of a key, and a key always has the
// tenant ID of its row.
//
// The functions that write go through a TableWriter: the transaction of the
// statement, which records the reads that decide its conflicts. The
// functions that only read go through a Reader, or an EventReader for the
// events of the Streams, which has no method that writes, so a scan cannot
// write. The transaction keeps the table with each write of a row. When the
// definition of the table changed before the commit, the commit builds the
// writes of the rows again with the new definition through a Builder
// (rebuild.go), which turns the change of each row into its writes as a
// statement does (changes.go).
//
// The events of the Streams are no rows: stream.go checks the parts of an
// event, which the transaction keeps until its commit, and reads the events
// of a Stream through the keys of its indexes. streampage.go reads a page of
// the events of one tenant in the order of seq. deadletters.go reads the events in the DLQ of a Consumer,
// and consumers_view.go the counts of the Consumers that the system views
// and the metrics show.
//
// Single-column bitmap indexes and internal monotonic row IDs are maintained
// through TableWriter (Apply), and evaluated with 3-valued (True, False)
// RoaringBitmap algebra (EvalBitmap). A scan in the order of one or more
// indexes, with pages or without, reads through ScanBitmapPage, which stops
// a page past a 64 MiB scanned-byte cutoff: it orders few or sparse
// candidates of WHERE by their 0x01 reverse entries (CandidateTopK), and
// otherwise walks the 0x00 chunks of the first index one value at a time
// (bitmap_order.go). bitmap_eval.go evaluates the bitmap predicate of one
// table, and bitmap_link.go pulls the rows of a cross-link predicate back
// along its hops, or probes them row by row (lazyLinkProbe). bitmap_scan.go
// scans the candidates in the order of their row IDs or of the primary key,
// bitmap_page.go walks the values of the first index of a page,
// bitmap_order.go orders the rows of each value, bitmap_topk.go is
// CandidateTopK, group_order.go holds the shared GroupOrderWalker and
// phase builder, and bitmap_link_page.go reads a page in the order of a
// column of the target of a LINK (ScanCrossLinkPage).
// Every table that is not SHARED gives each row an internal row ID, with or
// without bitmap indexes: the table_row row ID tag, the row_id_counter of
// each tenant, and the row_id_map. An UPDATE keeps the row ID, a DELETE
// removes the row_id_map entry, and no row ID is used twice: TRUNCATE TABLE
// keeps the row_id_counter. A SHARED table without bitmap indexes writes
// none of these keys.
//
// A scan through the entries of a unique constraint or through single-column
// bitmap indexes reads no row when the keys that it reads hold every column
// that the caller reads (cover.go).
//
// A scan of a table that is not SHARED reads the sealed rows of the
// columnar projection of the table from its .cpart files, and the other
// rows from the KV Store, with the reads of a scan of the KV Store
// (colscan.go).
//
// A read of every tenant of a CROSS TENANT query leaves out the fenced
// tenants that the reader gives it (fences.go).
//
// ClippedScan runs one LookupRange or LookupRangeReverse over a half-open span
// and records its OCC read range under the caller's ReadSource: the full span
// when the walk completes, or the prefix (forward) or suffix (reverse) bounded
// by Touch and Widen clamped to the span when stopped early.
// WalkComplementarySpans visits the uncovered sub-spans of a bounded span in
// key order (clipped_scan.go).
//
// TenantEnumerator enumerates the tenants of a tenanted table that may hold
// rows in TableRow key-prefix order by merging row_id_counter batches (cloning
// batch boundary keys before cursor buffers are reused) with uncommitted
// table_row puts from Written, falling back to seeking tenant prefixes in
// TableRowSpan when an overlapping DeleteRange is pending. Each records OCC
// read ranges on the TableRowSpan gaps around enumerated tenants rather than
// on row_id_counter keys, leaving rejected tenants and gaps past an early stop
// unrecorded (tenant_enum.go).
package access

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TableWriter is the write-side transaction through which statements read and
// write table rows, unique constraint entries, row IDs, and forward bitmap
// chunks.
type TableWriter interface {
	Reader
	// Put writes value at key. The transaction keeps key and value, so the
	// caller does not change them after the call. It fails with TX_TOO_LARGE
	// when the writes of the transaction would grow over their limit.
	Put(key, value []byte) error
	// Delete removes key. It fails with TX_TOO_LARGE when the writes of the
	// transaction would grow over their limit.
	Delete(key []byte) error
	// PutRow writes value at key, as Put does. key and value encode a row of
	// rows. The transaction keeps rows, and builds the row again through it
	// when the catalog changed before its commit.
	PutRow(key, value []byte, rows txn.Rows) error
	// DeleteRow removes key, as Delete does. key is the key of a row of
	// rows, which the transaction keeps as PutRow does.
	DeleteRow(key []byte, rows txn.Rows) error
	// DeleteRange removes every key from lower up to upper: the keys at the
	// snapshot, and the keys that the transaction wrote before the call. An
	// upper holding none deletes every key from lower on. A key that the
	// transaction writes after the call stays, and later reads of the
	// transaction see only those keys in the range. The transaction keeps
	// lower and upper, so the caller does not change them after the call.
	// It fails with TX_TOO_LARGE when the writes of the transaction would
	// grow over their limit.
	DeleteRange(lower []byte, upper opt.Val[[]byte]) error
	// SetBitmapBit buffers setting bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	SetBitmapBit(chunkKey []byte, offset uint16) error
	// ClearBitmapBit buffers clearing bit offset (0..4095) in the 4,096-bit
	// forward bitmap chunk at chunkKey.
	ClearBitmapBit(chunkKey []byte, offset uint16) error
	// TakeRowID allocates the next monotonic uint64 row ID (1..math.MaxUint64)
	// for tableID and ten, failing with VALUE_OUT_OF_RANGE past math.MaxUint64.
	TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error)
	// Wrote reports whether the transaction wrote key: a Put, a Delete, or a
	// bitmap edit of key that no later DeleteRange removed.
	Wrote(key []byte) bool
	// Require adds a condition that the state at the commit must meet.
	Require(p txn.Precondition)
	// Truncated records that a statement truncated the rows of the table def
	// of the tenant ten, or of every tenant for the zero ID, after it
	// checked the links that point to it in def. HasTruncated reports
	// whether a statement of the transaction did so for the rows of ten, and
	// the transaction wrote no row of the table since.
	Truncated(def *catalog.Table, ten tenant.Key)
	HasTruncated(id catalog.ObjectID, ten tenant.Key) bool
}

var _ TableWriter = (*txn.Tx)(nil)

// KVReader reads the keys of the state that a transaction reads, with the
// writes of the transaction over that state.
type KVReader interface {
	// Get returns the value at key, as Txn.Get does.
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, as
	// Txn.Scan does.
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// Lookup returns the value at key, as Get does, and adds nothing to the
	// reads of the transaction.
	Lookup(key []byte) (value []byte, found bool, err error)
	// ScanReverse calls fn with each key from lower up to upper and its value,
	// in reverse key order, and adds the range to the reads of the transaction.
	ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// LookupRange calls fn with each key from lower up to upper and its value,
	// in key order, without adding the range to the reads of the transaction.
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	// LookupRangeReverse calls fn with each key from lower up to upper and its
	// value, in reverse key order, without adding the range to the reads of
	// the transaction.
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// Cursor returns a ReadCursor whose reads are LookupRange reads of the
	// transaction, through one cursor of the state that moves forward when
	// the ranges come in the order of their keys. The caller closes it.
	Cursor() (txn.ReadCursor, error)
}

// OCCRecorder adds reads to the record of the reads of a transaction, which
// decide its conflicts, without reading their values.
type OCCRecorder interface {
	// RecordReadRange adds the half-open range [lower, upper) to the reads of
	// the transaction under src without scanning.
	RecordReadRange(src catalog.ReadSource, lower, upper []byte) error
	// RecordReadKey adds the point read of key to the reads of the transaction
	// under src without reading its value.
	RecordReadKey(src catalog.ReadSource, key []byte) error
	// RecordReadReverseBitmap adds the read of the reverse keys of the index
	// indexID of the table tableID and the tenant kt of the rows of rows to
	// the reads of the transaction under src, without reading their values.
	// A later write conflicts with it only when it writes the reverse key of
	// one of the rows. The transaction keeps a copy of rows.
	RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error
	// RemainingReadRecord returns the bytes by which the record of the
	// reads of the transaction can still grow before it reaches its limit.
	RemainingReadRecord() int64
}

// Reader is a transaction as the reads of a statement use it: the keys of
// its state, the record of its reads, the keys it wrote, and the columnar
// projection of its state. A Reader has no method that writes.
type Reader interface {
	KVReader
	OCCRecorder
	// Written calls fn with each key from lower up to upper that the
	// transaction wrote, as txn.Tx.Written does.
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
	// Columnar returns the columnar projection of the state that the
	// transaction reads, and false when the state has none.
	Columnar() (txn.Columnar, bool)
}

var _ Reader = (*txn.Tx)(nil)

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
}

// EveryTenant reports whether the statement reads the rows of every tenant
// of t: t has a tenant column, and the request has no tenant, which a CROSS
// TENANT query is. The key of a row has the tenant ID before the primary
// key, so these rows are not in the order of the primary key, and a range
// of the primary key is no range of their keys.
func (t Table) EveryTenant() bool { return t.Def.HasTenant() && t.Tenant == tenant.Key{} }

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

// Row is a row of a table: its values, one for each column of the table in
// the order of its columns, and its key. A Row from Encode also has the
// value that the table stores. rowID is the internal monotonic row ID for
// tables with row IDs (0 when absent). lacksLate is true when a columnar
// scan left out the value of a late column of the row.
type Row struct {
	Values     []types.Value
	cursor     []types.Value
	key, value []byte
	rowID      uint64
	lacksLate  bool
}

// RowID returns the internal row ID of r, or 0 when r belongs to a table
// without row IDs.
func (r Row) RowID() uint64 { return r.rowID }

// LacksLate reports whether a columnar scan left out the value of a late
// column of r, which its .cpart file does not hold: r holds NULL there, and
// Materialize reads the value.
func (r Row) LacksLate() bool { return r.lacksLate }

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
// the row is larger than KeyMaxBytes, and SIZE_LIMIT_EXCEEDED when the value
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
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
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
	if len(key) > KeyMaxBytes {
		//msgcheck:allow the message holds the names of a table and a constraint and sizes, which the rule allows
		return Row{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the primary key %s of a row of the table %s has %d bytes, more than the limit of %d bytes of a key", def.PrimaryKey.Name, t.Name, len(key), KeyMaxBytes))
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
func (t Table) writtenTenant(values []types.Value) (tenant.Key, error) {
	def := t.Def
	id, err := rowTenant(def, t.Name, values)
	if err != nil {
		return tenant.Key{}, err
	}
	if _, ok := t.Tenant.Get(); ok && def.HasTenant() && id != t.Tenant {
		pos, _ := def.ColumnIndex(def.TenantColumn)
		//msgcheck:allow the message holds the names of a column and a table, which the rule allows
		return tenant.Key{}, dberr.New(reasons.TenantMismatch, fmt.Sprintf("the tenant column %s of a row of the table %s has another tenant ID than the transaction; a transaction with a tenant ID writes only the rows of its tenant", def.Columns[pos].Name, t.Name))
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
func Apply(tx TableWriter, acct *account.Statement, t *Table, of string, changes ...Change) error {
	var c Checks
	if err := c.Apply(tx, acct, t, of, changes...); err != nil {
		return err
	}
	return c.Finish(tx, acct)
}

// duplicateKey returns the UNIQUE_VIOLATION error of a row of the table t,
// whose primary key another row has. which says which row it is.
func duplicateKey(t Table, which string) error {
	//msgcheck:allow the message and the metadata hold the names of a table and a constraint, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.UniqueViolation, fmt.Sprintf("%s has the primary key of another row of the table %s; the constraint %s keeps the primary key unique", which, t.Name, t.Def.PrimaryKey.Name),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
		//msgcheck:allow the name of a constraint is allowed in an error
		dberr.Field(reasons.MetadataConstraint, t.Def.PrimaryKey.Name))
}

// Wrote adds to the transaction the condition that the table t still exists
// at the commit. A statement calls it once, after it wrote rows of t. A
// table that the transaction created needs no condition, because no other
// transaction sees it before the commit. The transaction wrote the
// definition of such a table.
func Wrote(tx TableWriter, t Table) {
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

var _ txn.WriteCondition = tableExists{}

// Object returns the object ID of the table.
func (c tableExists) Object() catalog.ObjectID { return c.id }

// Check returns OBJECT_NOT_FOUND when state has no definition of the table.
func (c tableExists) Check(state txn.State) error {
	_, found, err := state.Get(catalog.DescriptorKey(c.id))
	if err != nil {
		return err
	}
	if !found {
		return catalog.NotFound(catalog.ObjectTable, c.name)
	}
	return nil
}
