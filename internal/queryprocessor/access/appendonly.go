package access

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The rows of an Append-Only table are in the Columnar Store, and have no
// key in the Table / State layer. The canonical value of a row has a field
// for each column whose value is not NULL, the tenant column and the column
// of TIME INDEX among them, in the order of the column IDs. A field has the
// encoding of a field of the value of a row of a standard table: the column
// ID, 1 more than the number of the bytes of the payload, and the payload.
// A column without a field is NULL.
//
// A statement appends the rows through the transaction, and reads them by
// the range of their time index values. The conflicts of the rows are
// ranges of the keys of the kind table_row with the time index value as the
// only value of the key, as package txn says: a read of the rows records the
// range of the time index values that it reads, and EXPLAIN shows it as a
// read by the key of the kind TIME INDEX.

// ColumnarTxn is the transaction through which a statement appends, reads,
// and deletes the rows of the Append-Only tables. txn.Tx describes each
// method.
type ColumnarTxn interface {
	Append(def *catalog.Table, rows []txn.Appended) error
	ScanColumnar(def *catalog.Table, o txn.ColumnarScan, fn func(txn.ColumnarRow) error) error
	TruncateColumnar(def *catalog.Table, ten tenant.ID) error
	PurgeColumnar(ten tenant.ID) error
}

// appendRowMaxBytes is the limit of the size of a row of an Append-Only
// table, counted in the bytes of its canonical value: the values of all its
// columns. A statement that appends a larger row fails with
// SIZE_LIMIT_EXCEEDED.
const appendRowMaxBytes = 1 << 20

// appendDaysMax is the limit of the UTC days of the rows that one INSERT or
// one structured AppendBatch appends: each day is a MemPart and a part of
// its own. A statement that appends the rows of more days fails with
// TX_TOO_LARGE.
const appendDaysMax = 64

// AppendRow is a row that a statement appends to an Append-Only table: its
// values, one for each column of the table in the order of its columns, and
// the row as the transaction keeps it.
type AppendRow struct {
	Values []types.Value
	row    txn.Appended
}

// Size returns the bytes of the canonical value of r.
func (r AppendRow) Size() int { return len(r.row.Value) }

// EncodeAppend returns the row of the Append-Only table t with the values
// values, one for each column of t, in the order of its columns. It fails
// with NOT_NULL_VIOLATION when a column that does not allow NULL is NULL,
// with the error of the type when a value does not fit its column, with
// TENANT_MISMATCH when the row is of another tenant than the transaction,
// and with SIZE_LIMIT_EXCEEDED when the canonical value of the row is larger
// than appendRowMaxBytes.
func EncodeAppend(t Table, values []types.Value) (AppendRow, error) {
	def := t.Def
	if !def.AppendOnly {
		return AppendRow{}, fmt.Errorf("append a row to the table %d, which is not an Append-Only table", def.ID)
	}
	if len(values) != len(def.Columns) {
		return AppendRow{}, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", def.ID, len(values), len(def.Columns))
	}
	if err := checkValues(t, values); err != nil {
		return AppendRow{}, err
	}
	id, err := t.writtenTenant(values)
	if err != nil {
		return AppendRow{}, err
	}
	pos, found := def.ColumnIndex(def.TimeIndexColumn)
	if !found {
		return AppendRow{}, fmt.Errorf("the Append-Only table %d has the TIME INDEX column ID %d, which is no column of the table", def.ID, def.TimeIndexColumn)
	}
	if values[pos].IsNull() {
		return AppendRow{}, fmt.Errorf("the TIME INDEX column of a row of the Append-Only table %d is NULL", def.ID)
	}
	var value []byte
	for _, at := range newRowDecoder(def).byID {
		c := def.Columns[at.pos]
		if v := values[at.pos]; !v.IsNull() {
			value = appendField(value, c, v)
		}
	}
	if len(value) > appendRowMaxBytes {
		//msgcheck:allow the message holds the name of a table and sizes, which the rule allows
		return AppendRow{}, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("a row of the Append-Only table %s has %d bytes, more than the limit of %d bytes of a row", t.Name, len(value), appendRowMaxBytes),
			dberr.Field(reasons.MetadataLimit, "row"))
	}
	return AppendRow{Values: values, row: txn.Appended{Tenant: id, Time: values[pos].AsTimestamp().Micros(), Value: value}}, nil
}

// checkValues checks that each value of values fits its column of t, as
// Encode does: NOT_NULL_VIOLATION for a NULL in a column that does not
// allow NULL, and the error of the type for a value of another type.
func checkValues(t Table, values []types.Value) error {
	for j, c := range t.Def.Columns {
		v := values[j]
		if v.IsNull() {
			if !allowsNull(c) {
				//msgcheck:allow the message and the metadata hold the names of a table and a column, which the rule allows
				return dberr.New(reasons.NotNullViolation, fmt.Sprintf("the column %s of the table %s does not allow NULL", c.Name, t.Name),
					//msgcheck:allow the name of a table is allowed in an error
					dberr.Field(reasons.MetadataTable, t.Name),
					//msgcheck:allow the name of a column is allowed in an error
					dberr.Field(reasons.MetadataColumn, c.Name))
			}
			continue
		}
		if err := c.Type.Check(v); err != nil {
			return columnError(err, t, c)
		}
	}
	return nil
}

// Appender appends the rows of one INSERT or one structured AppendBatch to
// an Append-Only table. It counts the UTC days of the rows of the
// statement, whose limit is appendDaysMax. After its first row, it adds to
// the transaction the condition that the table still exists at the commit,
// as Wrote does for the rows of a standard table: a transaction that
// appended to a table that another transaction dropped fails with
// OBJECT_NOT_FOUND.
type Appender struct {
	t     Table
	days  map[int32]bool
	wrote bool
}

// NewAppender returns the Appender of a statement that appends rows to the
// Append-Only table t.
func NewAppender(t Table) *Appender { return &Appender{t: t, days: map[int32]bool{}} }

// Append appends the row r through tx. It fails with TX_TOO_LARGE when r
// is in a UTC day after the appendDaysMax days of the rows before it, and
// with the failure of tx when the writes of the transaction grow over their
// limit. Then the statement fails, and the transaction must not commit.
func (a *Appender) Append(tx Txn, r AppendRow) error {
	day := logentry.PartitionDayOf(r.row.Time)
	if !a.days[day] {
		if len(a.days) == appendDaysMax {
			//msgcheck:allow the message holds the name of a table and counts, which the rule allows
			return dberr.New(reasons.TxTooLarge, fmt.Sprintf("the rows that the statement appends to the Append-Only table %s are in more than %d UTC days, the limit of one append", a.t.Name, appendDaysMax),
				dberr.Field(reasons.MetadataLimit, "writes"))
		}
		a.days[day] = true
	}
	if err := tx.Append(a.t.Def, []txn.Appended{r.row}); err != nil {
		return err
	}
	if !a.wrote {
		Wrote(tx, a.t)
		a.wrote = true
	}
	return nil
}

// TimeScan is what a scan of an Append-Only table reads: the rows whose
// time index values are from Lo up to Hi, both in the range. Equal holds,
// by column ID, the canonical payloads of the values of the conditions of
// equality on the indexed columns: the scan skips the row groups that hold
// none of them in the column, and still gives the other rows of the row
// groups that it reads.
type TimeScan struct {
	Lo, Hi int64
	Equal  map[uint32][][]byte
}

// FullTimeScan is the TimeScan of every row.
var FullTimeScan = TimeScan{Lo: math.MinInt64, Hi: math.MaxInt64}

// EqualPayloads returns the canonical payloads of the values values of the
// column c, which are not NULL, for TimeScan.Equal. It leaves out a value
// that does not fit c, which no row holds.
func EqualPayloads(c catalog.Column, values []types.Value) [][]byte {
	out := make([][]byte, 0, len(values))
	for _, v := range values {
		if v.IsNull() || c.Type.Check(v) != nil {
			continue
		}
		out = append(out, appendPayload(nil, c.Type, v))
	}
	return out
}

// errTimeScanStop stops a scan of the rows of an Append-Only table that its
// caller ended.
var errTimeScanStop = errors.New("the caller of the scan of an Append-Only table stopped it")

// ScanTime reads the rows of the Append-Only table t in the range s through
// tx, and calls fn with each row and the bytes of its canonical value. fn
// returns false to stop the scan. In a table with a tenant column, the
// statement reads the rows of the tenant of t, or of every tenant for the
// zero ID. Before it reads, ScanTime adds to the reads of tx the range of
// the conflicts of the rows of the range, with the source src.
func ScanTime(tx ReverseTxn, t Table, s TimeScan, src txn.Source, fn func(row Row, size int) (bool, error)) error {
	if s.Lo > s.Hi {
		return nil
	}
	def := t.Def
	lower, upper, err := txn.ColumnarRange(def, t.Tenant, s.Lo, s.Hi)
	if err != nil {
		return err
	}
	if err := tx.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	d := newAppendDecoder(def)
	o := txn.ColumnarScan{TimeMin: s.Lo, TimeMax: s.Hi, Equal: s.Equal}
	if def.HasTenant() {
		o.Tenant = t.Tenant
	}
	err = tx.ScanColumnar(def, o, func(r txn.ColumnarRow) error {
		values, err := d.decode(r.Value)
		if err != nil {
			return err
		}
		more, err := fn(Row{Values: values}, len(r.Value))
		if err == nil && !more {
			return errTimeScanStop
		}
		return err
	})
	if errors.Is(err, errTimeScanStop) {
		return nil
	}
	return err
}

// appendDecoder decodes the canonical values of the rows of an Append-Only
// table.
type appendDecoder struct {
	def  *catalog.Table
	byID []columnAt
}

// newAppendDecoder returns the decoder of the rows of the Append-Only table
// def.
func newAppendDecoder(def *catalog.Table) *appendDecoder {
	return &appendDecoder{def: def, byID: newRowDecoder(def).byID}
}

// decode returns the values of the row whose canonical value is value, one
// for each column of the table, in the order of its columns. It skips the
// field of a column that the table does not have, and fails when a column
// that does not allow NULL has no field.
func (d *appendDecoder) decode(value []byte) ([]types.Value, error) {
	t := d.def
	row := make([]types.Value, len(t.Columns))
	seen := make([]bool, len(t.Columns))
	next := 0
	var last uint64
	for rest := value; len(rest) > 0; {
		id, n := uvarint(rest)
		switch {
		case n == 0:
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: a column ID is not a varint in its shortest form", t.ID)
		case id <= last:
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the column ID %d follows the column ID %d", t.ID, id, last)
		}
		last = id
		rest = rest[n:]
		header, n := uvarint(rest)
		if n == 0 || header == 0 || header-1 > uint64(len(rest)-n) {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the field of the column ID %d has no valid header", t.ID, id)
		}
		payload := rest[n : n+int(header-1)]
		rest = rest[n+int(header-1):]
		for next < len(d.byID) && uint64(d.byID[next].id) < id {
			next++
		}
		if next == len(d.byID) || uint64(d.byID[next].id) != id {
			continue
		}
		pos := d.byID[next].pos
		v, err := decodeField(t.Columns[pos], false, payload)
		if err != nil {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the column %q: %w", t.ID, t.Columns[pos].Name, err)
		}
		row[pos], seen[pos] = v, true
	}
	for pos, c := range t.Columns {
		if seen[pos] {
			continue
		}
		if !c.Type.Nullable() {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the row has no value of the column %q, which does not allow NULL", t.ID, c.Name)
		}
		row[pos] = types.Null()
	}
	return row, nil
}

// TimeIndexName returns the name of the read of the Append-Only table def
// by its TIME INDEX, as EXPLAIN shows it: the column of TIME INDEX when
// narrows is true, and no column otherwise.
func TimeIndexName(def *catalog.Table, narrows bool) (kind string, columns []string) {
	if narrows {
		columns = []string{columnName(def, def.TimeIndexColumn)}
	}
	return KeyTypeTimeIndex, columns
}

// FilterIndexNames returns the names of the indexed columns of def whose
// positions are cols, in byte order.
func FilterIndexNames(def *catalog.Table, cols []int) []string {
	out := make([]string, 0, len(cols))
	for _, pos := range cols {
		out = append(out, def.Columns[pos].Name)
	}
	slices.SortFunc(out, cmp.Compare[string])
	return slices.Compact(out)
}

// AppendOnlySize returns the size of an Append-Only table: the number of its
// rows, and the bytes of their canonical values. scan calls its function
// with each row of the table, of every tenant, and records no read. Each
// row passes its turn through acct.
func AppendOnlySize(scan func(fn func(txn.ColumnarRow) error) error, acct *account.Statement) (Size, error) {
	var size Size
	err := scan(func(r txn.ColumnarRow) error {
		size.Rows++
		size.Bytes += uint64(len(r.Value))
		return acct.Pass(len(r.Value))
	})
	return size, err
}

// AppendOnlyTenantSizes calls fn with the tenant ID of each tenant that has
// rows in the Append-Only table t, which has a tenant column, and the size
// of the tenant in t, in the byte order of the tenant IDs. When id is not
// the zero ID, it calls fn for the tenant id alone, when the tenant has
// rows. It reads the rows through tx, which records no read, and each row
// passes its turn through acct. The rows of the tenants are in no order of
// their tenants across the UTC days, so it holds the size of each tenant
// until the end, in the working memory of the statement. It stops at the
// first error of fn, and returns it.
func AppendOnlyTenantSizes(tx ColumnarTxn, acct *account.Statement, t *catalog.Table, id tenant.ID, fn func(id string, s Size) error) error {
	sizes := map[string]*Size{}
	err := tx.ScanColumnar(t, txn.ColumnarScan{Tenant: id, TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, func(r txn.ColumnarRow) error {
		s, ok := sizes[r.Tenant]
		if !ok {
			if err := acct.Hold(len(r.Tenant) + 16); err != nil {
				return err
			}
			s = &Size{}
			sizes[r.Tenant] = s
		}
		s.Rows++
		s.Bytes += uint64(len(r.Value))
		return acct.Pass(len(r.Value))
	})
	if err != nil {
		return err
	}
	ids := slices.Sorted(maps.Keys(sizes))
	for _, k := range ids {
		if err := fn(k, *sizes[k]); err != nil {
			return err
		}
	}
	return nil
}
