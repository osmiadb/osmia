package access

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync/atomic"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The functions of this file encode and decode the rows of a table. They take
// a table whose definition catalog.EncodeDescriptor accepts, such as one that
// catalog.DecodeDescriptor returns.
//
// The key of a row is the tag of table_row, the table ID, the tenant ID of
// the row when the table has a tenant column, and the values of the primary
// key in the encoding of the key version of the table. Package keyspace
// builds and reads it. The tenant ID of a row is the tenant ID of the value
// of its tenant column, which package tenant converts.
//
// In the key version 1, each value of the primary key has the encoding that
// keeps the order of its type, the order of types.Compare:
//
//   - BOOL: the byte 00 or 01.
//   - INT64, and the microseconds of TIMESTAMP and INTERVAL and the days of
//     DATE: 8 bytes in big-endian order, with the sign bit inverted.
//   - UINT64: the encoding of an unsigned integer of keyspace, 1 to 9 bytes.
//   - FLOAT64: the 8 bytes of the bits, inverted for a negative value, and
//     with the sign bit inverted otherwise.
//   - DECIMAL(p, s): the value times 10^s, a signed 128-bit integer, in 16
//     bytes in big-endian order with the sign bit inverted. The encoding
//     depends on s and not on p.
//   - STRING and BYTES: the bytes, with 00 written as 00 ff, and then 00 01.
//   - UUID: its 16 bytes.
//
// The value of a row holds the value of each column whose value the key does
// not hold: each column that is not in the primary key, and is not the
// tenant column. The key holds the value of the tenant column as the tenant
// ID, and the decoding converts it back. The value holds each such column as
// a field: the column ID, a header, and the payload of the value. The fields
// are in the order of the column IDs. The column ID and the header are
// unsigned varints. The header is 0 for NULL, and otherwise 1 more than the
// number of the bytes of the payload. The payload of a value is:
//
//   - BOOL: 00 for false, and 01 for true.
//   - INT64, TIMESTAMP, DATE, and INTERVAL: the signed varint of the
//     integer, the microseconds, or the days.
//   - UINT64: the unsigned varint of the integer.
//   - FLOAT64: the 8 bytes of the bits in big-endian order.
//   - DECIMAL(p, s): the value times 10^s, a signed integer in two's
//     complement, in the fewest big-endian bytes that hold it, 1 to 16. As
//     in the key, the payload depends on s and not on p, so a wider p reads
//     the same bytes.
//   - STRING and BYTES: the bytes. JSON: the bytes of its text form.
//   - UUID: its 16 bytes.
//   - Array: the unsigned varint of the number of the elements, and then
//     each element: the unsigned varint of the number of the bytes of its
//     payload, and the payload.
//   - Map: the unsigned varint of the number of the entries, and then each
//     entry in the order of the keys: the key and then the value, each as an
//     element of an Array.
//   - Struct: each field whose value is not NULL, in the order of the field
//     IDs, which is the order of the fields: the unsigned varint of the
//     field ID, the unsigned varint of the number of the bytes of the
//     payload, and the payload. A field that the payload does not have is
//     NULL.
//
// Each varint is in its shortest form, and the decoding refuses every other
// form of a value, so that each value has one encoding.
//
// A reader skips the field of a column ID that the table does not have, by
// the header, without its type: the column was dropped, and the table never
// gives its ID again. In the same way, a reader skips the field of a Struct
// whose field ID the type does not have: the field was dropped, and the
// column never gives its ID again. A field that the type has and the payload
// does not is NULL: the field was added after the value was written, and an
// added field allows NULL. So adding or dropping a field rewrites no row. No
// column has the ID 0, so a value that begins with the byte 00 is free for
// another encoding of the value of a row.

// RowKey returns the key of the row of t whose primary key has the values
// pk, one for each column of the primary key, in the order of the key. In a
// table with a tenant column, the row is of the tenant of the transaction.
// It fails when a value does not fit its column, and when t has a tenant
// column and the transaction has no tenant ID.
func (t Table) RowKey(pk []types.Value) ([]byte, error) {
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	return rowKey(t.Def, kt, pk)
}

// ValuesKey returns a key that names the row of t whose key k has the
// non-NULL values vals: the key of the row for the primary key, and the start
// of the span of the entries with vals for a unique constraint, which holds
// at most one entry. The keys of two calls with other values differ, and
// their order is the order of the reads of the rows.
func (t Table) ValuesKey(k catalog.Key, vals []types.Value) ([]byte, error) {
	if k.Kind() == catalog.PrimaryKeyKind {
		return t.RowKey(vals)
	}
	span, err := t.EntrySpan(k, vals)
	return span.Start, err
}

// EntrySpan returns the span of the entries of the unique constraint k of t
// whose columns have the non-NULL values vals: it holds at most one entry.
func (t Table) EntrySpan(k catalog.Key, vals []types.Value) (keyspace.Span, error) {
	e, err := t.entryKeysOf(k)
	if err != nil {
		return keyspace.Span{}, err
	}
	return e.span(vals)
}

// rowKey returns the key of the row of t with the tenant part kt, from
// keyTenant, whose primary key has the values pk.
func rowKey(t *catalog.Table, kt keyspace.Tenant, pk []types.Value) ([]byte, error) {
	if len(pk) != len(t.PrimaryKey.Columns) {
		return nil, fmt.Errorf("encode the key of a row of the table %d: the key has %d values, and the primary key has %d columns", t.ID, len(pk), len(t.PrimaryKey.Columns))
	}
	values, err := keyValues(t, pk)
	if err != nil {
		return nil, err
	}
	return tablekey.TableRowKey(t.ID, kt, values)
}

// keyTenant returns the tenant part of the keys of the rows of t of the
// tenant id: no tenant ID when t has no tenant column, and id otherwise. It
// is the one place that gives the tenant part of a key, so the part agrees
// with the definition. It fails when t has a tenant column and id is the
// zero ID, or a tenant of another tenant type than t.
func keyTenant(t *catalog.Table, id tenant.Key) (keyspace.Tenant, error) {
	if !t.HasTenant() {
		return keyspace.NoTenant(), nil
	}
	s, ok := id.Get()
	if !ok {
		return keyspace.Tenant{}, fmt.Errorf("encode the key of a row of the table %d: the table has a tenant column, and the row has no tenant ID", t.ID)
	}
	if id.TypeID() != t.TenantTypeID() {
		return keyspace.Tenant{}, fmt.Errorf("encode the key of a row of the table %d: the table has the tenant type %d, and the tenant has the tenant type %d", t.ID, t.TenantTypeID(), id.TypeID())
	}
	return keyspace.ForTenant(t.TenantTypeID(), s), nil
}

// rowTenant returns the tenant ID of the row row of t, which has a value for
// each column of t: the tenant ID of the value of its tenant column, or the
// zero ID when t has no tenant column. It fails with INVALID_VALUE when the
// value breaks the rule of tenant IDs, and fails when the value does not fit
// the column. name is the name of the table, for the error.
func rowTenant(t *catalog.Table, name dberr.Ident, row []types.Value) (tenant.Key, error) {
	if !t.HasTenant() {
		return tenant.Key{}, nil
	}
	pos, found := t.ColumnIndex(t.TenantColumn)
	if !found {
		return tenant.Key{}, fmt.Errorf("the table %d has the tenant column ID %d, which is no column of the table", t.ID, t.TenantColumn)
	}
	c := t.Columns[pos]
	if err := checkValue(t, c, row[pos]); err != nil {
		return tenant.Key{}, fmt.Errorf("encode a row: %w", err)
	}
	return tenant.OfMsg(t.TenantTypeID(), row[pos], dberr.Sprintf("the tenant column %s of a row of the table %s", dberr.IdentOf(c), name))
}

// tenantSpans returns the spans of the keys of the rows of the tenant id in
// the table t, which has a tenant column, with the entries of its indexes,
// of its unique constraints, and of the keys of its REF columns of those
// rows: one span for the rows, then one for each index, one for each unique
// constraint, and one for each key of a REF column. It fails when t
// has no tenant column, or id is the zero ID.
func tenantSpans(t *catalog.Table, id tenant.Key) ([]keyspace.Span, error) {
	if !t.HasTenant() {
		return nil, fmt.Errorf("the spans of a tenant of the table %d: the table has no tenant column", t.ID)
	}
	kt, err := keyTenant(t, id)
	if err != nil {
		return nil, err
	}
	return tenantKeySpans(t, kt)
}

// tenantKeySpans returns the spans of the rows of t with the tenant part
// kt, and of their index entries, unique entries, entries of the keys of the
// REF columns, and row_id_map entries, in that order. It preserves
// row_id_counter and auto_increment counters.
func tenantKeySpans(t *catalog.Table, kt keyspace.Tenant) ([]keyspace.Span, error) {
	rows, err := tablekey.TableRowSpan(t.ID, kt.Scope())
	if err != nil {
		return nil, err
	}
	spans := []keyspace.Span{rows}
	for _, ix := range t.Indexes {
		s, err := tablekey.IndexEntrySpan(t.ID, ix.ID, kt.Scope())
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	for _, u := range t.Uniques {
		s, err := tablekey.UniqueEntrySpan(t.ID, u.ID, kt.Scope())
		if err != nil {
			return nil, err
		}
		spans = append(spans, s)
	}
	rowIDMap, err := tablekey.RowIdMapSpan(t.ID, kt.Scope())
	if err != nil {
		return nil, err
	}
	spans = append(spans, rowIDMap)
	return spans, nil
}

// keySpan returns the range of the keys of the rows of t whose primary key
// begins with the values pk, one for each of the first len(pk) columns of
// the primary key. In a table with a tenant column, the rows are of the
// tenant of the transaction. It fails when pk has more values than the
// primary key has columns, when a value does not fit its column, and when t
// has a tenant column and the transaction has no tenant ID.
func (t Table) keySpan(pk []types.Value) (keyspace.Span, error) {
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	values, err := keyValues(t.Def, pk)
	if err != nil {
		return keyspace.Span{}, err
	}
	return tablekey.TableRowValuesSpan(t.Def.ID, kt, values)
}

// keyValues returns the values pk of the first len(pk) columns of the
// primary key of t as the values of a key. It fails when pk has more values
// than the primary key has columns, or when a value does not fit its column.
func keyValues(t *catalog.Table, pk []types.Value) ([]tablekey.Value, error) {
	if len(pk) > len(t.PrimaryKey.Columns) {
		return nil, fmt.Errorf("encode the key of a row of the table %d: the key has %d values, and the primary key has %d columns", t.ID, len(pk), len(t.PrimaryKey.Columns))
	}
	values := make([]tablekey.Value, len(pk))
	for i, v := range pk {
		c, err := keyColumn(t, i)
		if err != nil {
			return nil, err
		}
		if err := checkValue(t, c, v); err != nil {
			return nil, fmt.Errorf("encode the key of a row: %w", err)
		}
		if values[i], err = keyValue(c.Type, v); err != nil {
			return nil, fmt.Errorf("encode the key of a row: the column %q of the table %d: %w", c.Name, t.ID, err)
		}
	}
	return values, nil
}

// keyValue returns the value v of the type t as a value of a key. v is not
// NULL and fits t. It fails when the values of t have no order. A REF holds
// the value of its key.
func keyValue(t types.Type, v types.Value) (tablekey.Value, error) {
	t = t.ValueType()
	// A key holds the kinds with an order. The others fail after the switch.
	switch t.Kind() {
	case types.Bool:
		return tablekey.Bool(v.AsBool()), nil
	case types.Int64:
		return tablekey.Int64(v.AsInt64()), nil
	case types.Uint64:
		return tablekey.Uint64(v.AsUint64()), nil
	case types.Float64:
		return tablekey.Float64(v.AsFloat64()), nil
	case types.Decimal:
		hi, lo, ok := v.AsDecimal().Unscaled(t.Scale())
		if !ok {
			return tablekey.Value{}, fmt.Errorf("the DECIMAL value does not fit the scale %d of the column", t.Scale())
		}
		return tablekey.Int128(hi, lo), nil
	case types.String:
		return tablekey.String(v.AsString()), nil
	case types.Bytes:
		return tablekey.String(v.AsBytes()), nil
	case types.UUID:
		return tablekey.Bytes16(v.AsUUID()), nil
	case types.Timestamp:
		return tablekey.Int64(v.AsTimestamp().Micros()), nil
	case types.Date:
		return tablekey.Int64(int64(v.AsDate().Days())), nil
	case types.Interval:
		return tablekey.Int64(v.AsInterval().Micros()), nil
	case types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return tablekey.Value{}, fmt.Errorf("a key has no value of the type %s", t)
}

// keyColumn returns the column i of the primary key of t.
func keyColumn(t *catalog.Table, i int) (catalog.Column, error) {
	id := t.PrimaryKey.Columns[i]
	pos, found := t.ColumnIndex(id)
	if !found {
		return catalog.Column{}, fmt.Errorf("the primary key %q of the table %d has the column ID %d, which is no column of the table", t.PrimaryKey.Name, t.ID, id)
	}
	return t.Columns[pos], nil
}

// keyKinds holds the kind of a value in a key for each kind of a column
// that a primary key can have.
var keyKinds = map[types.Kind]tablekey.ValueKind{
	types.Bool:      tablekey.BoolKind,
	types.Int64:     tablekey.Int64Kind,
	types.Uint64:    tablekey.Uint64Kind,
	types.Float64:   tablekey.Float64Kind,
	types.Decimal:   tablekey.Int128Kind,
	types.String:    tablekey.StringKind,
	types.Bytes:     tablekey.StringKind,
	types.UUID:      tablekey.Bytes16Kind,
	types.Timestamp: tablekey.Int64Kind,
	types.Date:      tablekey.Int64Kind,
	types.Interval:  tablekey.Int64Kind,
}

// rowDecoder is where the key and the value of a row of a table hold the
// values of its columns: what DecodeRow reads of the definition of the
// table for each row. A Table from Prepare keeps it, so that a statement
// finds it once for each table, and not again for each row that it reads.
type rowDecoder struct {
	// pk holds the position in the table of each column of the primary
	// key, in the order of the key, kinds the kind of its value in a key,
	// and values the type of the value that the key holds.
	pk     []int
	kinds  []tablekey.ValueKind
	values []types.Type
	// tenant is the position of the tenant column, or -1 when the table has
	// none.
	tenant int
	// byID holds the ID and the position of each column, in the order of
	// the IDs, and inKey whether the key holds the value of the column at
	// each position.
	byID  []columnAt
	inKey []bool
	// origins holds, at the position of each column that ADD COLUMN added,
	// the value of the rows that were there when it was added, which a row
	// without a field of the column has.
	origins []types.Value
	// lastTenant is the tenant ID of the key that decodeKey read last, and
	// the value of the tenant column that it holds. The keys of a scan of one
	// tenant all have it, so decodeKey parses the tenant ID of the first key
	// alone. The scans of one Table share its decoder, also at one time, so
	// the pair changes as one value.
	lastTenant atomic.Pointer[tenantValue]
}

// tenantValue is a tenant ID of a key, and the value of the tenant column
// that it gives.
type tenantValue struct {
	id    string
	value types.Value
}

// columnAt is the ID of a column of a table, and its position in the
// columns of the table.
type columnAt struct {
	id  catalog.ColumnID
	pos int
}

// newRowDecoder returns the decoder of the rows of t, or an error when the
// definition gives an invalid origin default, a missing primary key or tenant
// column, or a primary key column type that a key cannot encode.
func newRowDecoder(t *catalog.Table) (*rowDecoder, error) {
	d := &rowDecoder{tenant: -1, inKey: make([]bool, len(t.Columns))}
	d.byID = make([]columnAt, len(t.Columns))
	for pos, c := range t.Columns {
		d.byID[pos] = columnAt{id: c.ID, pos: pos}
	}
	slices.SortFunc(d.byID, func(a, b columnAt) int { return cmp.Compare(a.id, b.id) })
	for pos, c := range t.Columns {
		if !c.HasOriginDefault {
			continue
		}
		if d.origins == nil {
			d.origins = make([]types.Value, len(t.Columns))
		}
		v, err := originDefault(c)
		if err != nil {
			return nil, fmt.Errorf("decode a row of the table %d: the value of the rows before the column %q: %w", t.ID, c.Name, err)
		}
		d.origins[pos] = v
	}
	for i, id := range t.PrimaryKey.Columns {
		c, err := keyColumn(t, i)
		if err != nil {
			return nil, err
		}
		kind, ok := keyKinds[c.Type.ValueType().Kind()]
		if !ok {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the column %q of the primary key has the type %s, which a key has no value of", t.ID, c.Name, c.Type)
		}
		pos, _ := t.ColumnIndex(id)
		d.pk, d.kinds, d.values = append(d.pk, int(pos)), append(d.kinds, kind), append(d.values, c.Type.ValueType())
		d.inKey[pos] = true
	}
	if t.HasTenant() {
		pos, found := t.ColumnIndex(t.TenantColumn)
		if !found {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the tenant column ID %d is no column of the table", t.ID, t.TenantColumn)
		}
		d.tenant, d.inKey[pos] = int(pos), true
	}
	return d, nil
}

// Prepare returns the Table of t with the cached decoder of its rows when
// t.Def is valid. If building the decoder fails, Prepare leaves the cache
// empty so each decode call computes and returns the error directly.
func Prepare(t catalog.TableRef) Table {
	d, err := newRowDecoder(t.Def)
	if err != nil {
		return Table{TableRef: t}
	}
	return Table{TableRef: t, decoder: d}
}

// rowDecoder returns the decoder of the rows of t: the one that t keeps, or
// a new one.
func (t Table) rowDecoder() (*rowDecoder, error) {
	if t.decoder != nil {
		return t.decoder, nil
	}
	return newRowDecoder(t.Def)
}

// decodeKey returns the values that the key of a row of t holds, one for
// each column of t in the order of its columns: the values of the primary
// key and of the tenant column, and NULL for each other column. The key
// has a tenant ID when t has a tenant column.
func (d *rowDecoder) decodeKey(t *catalog.Table, key []byte) ([]types.Value, error) {
	id, kt, values, err := tablekey.DecodeTableRowKey(key, t.TenantTypeID(), d.kinds)
	if err != nil {
		return nil, fmt.Errorf("decode the key of a row of the table %d: %w", t.ID, err)
	}
	if catalog.ObjectID(id) != t.ID {
		return nil, fmt.Errorf("decode the key of a row of the table %d: the key is of the table %d", t.ID, id)
	}
	row := make([]types.Value, len(t.Columns))
	for i, v := range values {
		if row[d.pk[i]], err = keyValueOf(d.values[i], v); err != nil {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the column %q of the primary key: %w", t.ID, t.Columns[d.pk[i]].Name, err)
		}
	}
	if d.tenant < 0 {
		return row, nil
	}
	c := t.Columns[d.tenant]
	v, err := d.tenantValue(t, kt)
	switch {
	case err != nil:
		return nil, err
	case inPrimaryKey(t, c.ID) && !types.Equal(row[d.tenant], v):
		return nil, fmt.Errorf("decode the key of a row of the table %d: the tenant ID is not the value of the tenant column %q in the primary key", t.ID, c.Name)
	}
	row[d.tenant] = v
	return row, nil
}

// tenantValue returns the value of the tenant column of t that the tenant
// part kt of a key holds.
func (d *rowDecoder) tenantValue(t *catalog.Table, kt keyspace.Tenant) (types.Value, error) {
	s, _ := kt.ID()
	if last := d.lastTenant.Load(); last != nil && last.id == s {
		return last.value, nil
	}
	c := t.Columns[d.tenant]
	tid, err := tenant.Parse(t.TenantTypeID(), s, "the tenant ID")
	if err != nil {
		return types.Value{}, fmt.Errorf("decode the key of a row of the table %d: the tenant ID breaks the rule of tenant IDs", t.ID)
	}
	v, ok := tid.Value(c.Type.ValueType().Kind())
	if !ok {
		return types.Value{}, fmt.Errorf("decode the key of a row of the table %d: the tenant ID is no value of the tenant column %q of the type %s", t.ID, c.Name, c.Type)
	}
	d.lastTenant.Store(&tenantValue{id: s, value: v})
	return v, nil
}

// keyValueOf returns the value of the type t that the value v of a key
// holds. v has the kind of keyKinds for t. It fails when v is no value of
// t. A REF holds the value of its key.
func keyValueOf(t types.Type, v tablekey.Value) (types.Value, error) {
	t = t.ValueType()
	// The kinds with an order are in a key. TIMESTAMP, DATE, and INTERVAL take the path after the switch.
	switch t.Kind() {
	case types.Bool:
		return types.BoolValue(v.AsBool()), nil
	case types.Int64:
		return types.Int64Value(v.AsInt64()), nil
	case types.Uint64:
		return types.Uint64Value(v.AsUint64()), nil
	case types.Float64:
		return float64Value(v.AsFloat64())
	case types.Decimal:
		hi, lo := v.AsInt128()
		return decimalValue(t, hi, lo)
	case types.String:
		if !utf8.ValidString(v.AsString()) {
			return types.Value{}, fmt.Errorf("the STRING value is not valid UTF-8")
		}
		return types.StringValue(v.AsString()), nil
	case types.Bytes:
		return types.BytesValue(v.AsString()), nil
	case types.UUID:
		return types.UUIDValue(v.AsBytes16()), nil
	case types.Timestamp, types.Date, types.Interval, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return timeValue(t, v.AsInt64())
}

// float64Value returns the FLOAT64 value f. It fails when f is NaN, an
// infinity, or -0.0, which FLOAT64 does not have.
func float64Value(f float64) (types.Value, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || (f == 0 && math.Signbit(f)) {
		return types.Value{}, fmt.Errorf("the FLOAT64 value is NaN, an infinity, or -0.0, which a FLOAT64 does not have")
	}
	return types.Float64Value(f), nil
}

// decimalValue returns the value of the DECIMAL type t whose value times
// 10^s, for the scale s of t, is the signed 128-bit integer hi, lo. It fails
// when the value does not fit t.
func decimalValue(t types.Type, hi int64, lo uint64) (types.Value, error) {
	d, ok := decimal.FromUnscaled(hi, lo, t.Scale())
	if !ok || !d.FitsIn(t.Precision(), t.Scale()) {
		return types.Value{}, fmt.Errorf("the DECIMAL value does not fit %s", t)
	}
	return types.DecimalValue(d), nil
}

// timeValue returns the value of the type t, TIMESTAMP, DATE, or INTERVAL,
// with the microseconds or the days n. It fails when n is outside the range
// of t.
func timeValue(t types.Type, n int64) (types.Value, error) {
	// The other kinds have no value of an integer, and fail after the switch.
	switch t.Kind() {
	case types.Timestamp:
		if ts, ok := timeval.TimestampFromMicros(n); ok {
			return types.TimestampValue(ts), nil
		}
		return types.Value{}, fmt.Errorf("the TIMESTAMP value is outside the range of TIMESTAMP")
	case types.Date:
		if d, ok := timeval.DateFromDays(n); ok {
			return types.DateValue(d), nil
		}
		return types.Value{}, fmt.Errorf("the DATE value is outside the range of DATE")
	case types.Interval:
		if iv, ok := timeval.IntervalFromMicros(n); ok {
			return types.IntervalValue(iv), nil
		}
		return types.Value{}, fmt.Errorf("the INTERVAL value is outside the range of INTERVAL")
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.JSON, types.Array,
		types.Struct, types.Map, types.Nominal:
	}
	return types.Value{}, fmt.Errorf("the type %s has no value of an integer", t)
}

// EncodeRow returns the key and the value of the row of t with the values
// row, one for each column of t, in the order of its columns. The key has the
// tenant ID of the row, whatever the tenant of the transaction is. It fails
// when a value does not fit its column, or the value of the tenant column
// breaks the rule of tenant IDs. It checks no limit of the size of a row,
// and does not compare the tenant of the row with the tenant of the
// transaction: Encode does.
func (tbl Table) EncodeRow(row []types.Value) (key, value []byte, err error) {
	t := tbl.Def
	if len(row) != len(t.Columns) {
		return nil, nil, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", t.ID, len(row), len(t.Columns))
	}
	id, err := rowTenant(t, tbl.NameIdent, row)
	if err != nil {
		return nil, nil, err
	}
	return encodeRow(t, id, row)
}

// EncodeRowWithID encodes a row as EncodeRow does and prepends the internal
// [0x00, uvarint(rowID)] prefix when rowID > 0.
func (tbl Table) EncodeRowWithID(row []types.Value, rowID ids.RowID) (key, value []byte, err error) {
	key, value, err = tbl.EncodeRow(row)
	if err != nil || rowID == 0 {
		return key, value, err
	}
	return key, prependRowID(value, rowID), nil
}

// encodeRow returns the key and the value of the row row of t, whose tenant
// ID is id, from rowTenant.
func encodeRow(t *catalog.Table, id tenant.Key, row []types.Value) (key, value []byte, err error) {
	pk, err := primaryKeyOf(t, row)
	if err != nil {
		return nil, nil, err
	}
	kt, err := keyTenant(t, id)
	if err != nil {
		return nil, nil, err
	}
	key, err = rowKey(t, kt, pk)
	if err != nil {
		return nil, nil, err
	}
	for _, pos := range valueColumns(t) {
		c := t.Columns[pos]
		if err := checkValue(t, c, row[pos]); err != nil {
			return nil, nil, fmt.Errorf("encode a row: %w", err)
		}
		value = appendField(value, c, row[pos])
	}
	return key, value, nil
}

// primaryKeyOf returns the values of the primary key of t in row, which has
// a value for each column of t in the order of its columns. The values are
// in the order of the key.
func primaryKeyOf(t *catalog.Table, row []types.Value) ([]types.Value, error) {
	pk := make([]types.Value, len(t.PrimaryKey.Columns))
	for i, id := range t.PrimaryKey.Columns {
		pos, found := t.ColumnIndex(id)
		if !found {
			return nil, fmt.Errorf("encode a row: the primary key %q of the table %d has the column ID %d, which is no column of the table", t.PrimaryKey.Name, t.ID, id)
		}
		pk[i] = row[pos]
	}
	return pk, nil
}

// inPrimaryKey reports whether the column id is a column of the primary key
// of t.
func inPrimaryKey(t *catalog.Table, id catalog.ColumnID) bool {
	return slices.Contains(t.PrimaryKey.Columns, id)
}

// inKey reports whether the key of a row of t holds the value of the column
// id: the column is in the primary key, or is the tenant column.
func inKey(t *catalog.Table, id catalog.ColumnID) bool {
	return inPrimaryKey(t, id) || id == t.TenantColumn
}

// valueColumns returns the positions in t.Columns of the columns whose value
// the key of a row does not hold, in the order of their IDs.
func valueColumns(t *catalog.Table) []int {
	pos := make([]int, 0, len(t.Columns))
	for i, c := range t.Columns {
		if !inKey(t, c.ID) {
			pos = append(pos, i)
		}
	}
	slices.SortFunc(pos, func(a, b int) int { return cmp.Compare(t.Columns[a].ID, t.Columns[b].ID) })
	return pos
}

// allowsNull reports whether the column c takes NULL: c allows NULL, or the
// test-only build has the defect that writes NULL in a column that does not
// allow NULL.
func allowsNull(c catalog.Column) bool {
	return c.Type.Nullable() || defectOn(defectNullInNotNull)
}

// checkValue checks that v fits the column c of t: v is NULL and c takes
// NULL, or v is a value of the type of c.
func checkValue(t *catalog.Table, c catalog.Column, v types.Value) error {
	if v.IsNull() {
		if !allowsNull(c) {
			return fmt.Errorf("the column %q of the table %d does not allow NULL, and the value is NULL", c.Name, t.ID)
		}
		return nil
	}
	if err := c.Type.Check(v); err != nil {
		return fmt.Errorf("the value of the column %q of the table %d does not fit the type %s: %w", c.Name, t.ID, c.Type, err)
	}
	return nil
}

// ValuesSize returns the size of the values of a row of a result: for each
// value, about the bytes of the field that the value of a row of a table
// stores for it, without the ID of the column. A row of a result has no
// column of a table, so its values have no ID, and no type: a DECIMAL counts
// the digits of the value, and a field of a Struct counts an ID of 1 byte.
func ValuesSize(values []types.Value) int {
	n := 0
	for _, v := range values {
		if v.IsNull() {
			n++
			continue
		}
		size := valueSize(v)
		n += uvarintLen(uint64(size)+1) + size
	}
	return n
}

// BytesSize returns the size that ValuesSize counts for a value of STRING
// or BYTES of n bytes. A caller that builds such a value can know its size
// before it builds it.
func BytesSize(n int) int { return uvarintLen(uint64(n)+1) + n }

// valueSize returns about the size of the payload of the value v, which is
// not NULL, as ValuesSize counts it.
func valueSize(v types.Value) int {
	// A value has the kind of the values of its type: a REF has the kind of
	// its key.
	switch v.Kind() {
	case types.Bool:
		return 1
	case types.Int64:
		return varintLen(v.AsInt64())
	case types.Uint64:
		return uvarintLen(v.AsUint64())
	case types.Float64:
		return 8
	case types.Decimal:
		d := v.AsDecimal()
		hi, lo, _ := d.Unscaled(d.Scale())
		return len(appendInt128(nil, hi, lo))
	case types.String:
		return len(v.AsString())
	case types.Bytes:
		return len(v.AsBytes())
	case types.UUID:
		return 16
	case types.Timestamp:
		return varintLen(v.AsTimestamp().Micros())
	case types.Date:
		return varintLen(int64(v.AsDate().Days()))
	case types.Interval:
		return varintLen(v.AsInterval().Micros())
	case types.JSON:
		return len(v.AsJSON())
	case types.Array:
		n := uvarintLen(uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			s := valueSize(e)
			n += uvarintLen(uint64(s)) + s
		}
		return n
	case types.Map:
		n := uvarintLen(uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			ks, es := valueSize(k), valueSize(e)
			n += uvarintLen(uint64(ks)) + ks + uvarintLen(uint64(es)) + es
		}
		return n
	case types.Struct:
		n := 0
		for _, f := range v.Fields() {
			if !f.IsNull() {
				s := valueSize(f)
				n += 1 + uvarintLen(uint64(s)) + s
			}
		}
		return n
	case types.Nominal:
	}
	return 0
}

// appendField appends the field of the value v of the column c to dst. v
// fits c.
func appendField(dst []byte, c catalog.Column, v types.Value) []byte {
	dst = binary.AppendUvarint(dst, uint64(c.ID))
	if v.IsNull() {
		return append(dst, 0)
	}
	dst = binary.AppendUvarint(dst, uint64(payloadSize(c.Type, v))+1)
	return appendPayload(dst, c.Type, v)
}

// payloadSize returns the number of the bytes that appendPayload appends for
// the value v of the type t.
func payloadSize(t types.Type, v types.Value) int {
	t = t.ValueType()
	// The size of the other kinds does not depend on the type: valueSize gives it.
	switch t.Kind() {
	case types.Decimal:
		hi, lo, _ := v.AsDecimal().Unscaled(t.Scale())
		return len(appendInt128(nil, hi, lo))
	case types.Array:
		elem := t.Elem()
		n := uvarintLen(uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			n += sizedPayloadSize(elem, e)
		}
		return n
	case types.Map:
		n := uvarintLen(uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += sizedPayloadSize(t.Key(), k) + sizedPayloadSize(t.Value(), e)
		}
		return n
	case types.Struct:
		n := 0
		for i, f := range t.Fields() {
			if fv := v.Fields()[i]; !fv.IsNull() {
				n += uvarintLen(uint64(f.ID)) + sizedPayloadSize(f.Type, fv)
			}
		}
		return n
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval,
		types.JSON, types.Nominal:
	}
	return valueSize(v)
}

// sizedPayloadSize returns the number of the bytes of the payload of v,
// with the varint of its size in front.
func sizedPayloadSize(t types.Type, v types.Value) int {
	n := payloadSize(t, v)
	return uvarintLen(uint64(n)) + n
}

// appendPayload appends the payload of the value v of the type t to dst. v
// is not NULL and fits t.
func appendPayload(dst []byte, t types.Type, v types.Value) []byte {
	switch t.Kind() {
	case types.Nominal:
		return appendPayload(dst, t.ValueType(), v)
	case types.Bool:
		if v.AsBool() {
			return append(dst, 1)
		}
		return append(dst, 0)
	case types.Int64:
		return binary.AppendVarint(dst, v.AsInt64())
	case types.Uint64:
		return binary.AppendUvarint(dst, v.AsUint64())
	case types.Float64:
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(v.AsFloat64()))
	case types.Decimal:
		hi, lo, _ := v.AsDecimal().Unscaled(t.Scale())
		return appendInt128(dst, hi, lo)
	case types.String:
		return append(dst, v.AsString()...)
	case types.Bytes:
		return append(dst, v.AsBytes()...)
	case types.UUID:
		u := v.AsUUID()
		return append(dst, u[:]...)
	case types.Timestamp:
		return binary.AppendVarint(dst, v.AsTimestamp().Micros())
	case types.Date:
		return binary.AppendVarint(dst, int64(v.AsDate().Days()))
	case types.Interval:
		return binary.AppendVarint(dst, v.AsInterval().Micros())
	case types.JSON:
		return append(dst, v.AsJSON()...)
	case types.Array:
		dst = binary.AppendUvarint(dst, uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			dst = appendSizedPayload(dst, t.Elem(), e)
		}
		return dst
	case types.Map:
		dst = binary.AppendUvarint(dst, uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			dst = appendSizedPayload(appendSizedPayload(dst, t.Key(), k), t.Value(), e)
		}
		return dst
	case types.Struct:
		for i, f := range t.Fields() {
			if fv := v.Fields()[i]; !fv.IsNull() {
				dst = appendSizedPayload(binary.AppendUvarint(dst, uint64(f.ID)), f.Type, fv)
			}
		}
		return dst
	}
	panic(fmt.Sprintf("access: a payload of the type %s", t)) // unreachable: validated column types have a known Kind
}

// appendSizedPayload appends the unsigned varint of the size of the payload
// of v, and the payload, to dst.
func appendSizedPayload(dst []byte, t types.Type, v types.Value) []byte {
	return appendPayload(binary.AppendUvarint(dst, uint64(payloadSize(t, v))), t, v)
}

// appendInt128 appends the signed 128-bit integer hi, lo to dst in two's
// complement, in the fewest big-endian bytes that hold it: no first byte is
// 00 when the next byte is from 00 to 7f, or ff when the next byte is from
// 80 to ff.
func appendInt128(dst []byte, hi int64, lo uint64) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(hi))
	binary.BigEndian.PutUint64(b[8:], lo)
	i := 0
	for i < 15 && (b[i] == 0 && b[i+1] < 0x80 || b[i] == 0xff && b[i+1] >= 0x80) {
		i++
	}
	return append(dst, b[i:]...)
}

// decodeInt128 decodes a signed 128-bit integer that appendInt128 wrote as
// all of b. It fails when b has another form.
func decodeInt128(b []byte) (hi int64, lo uint64, err error) {
	if len(b) == 0 || len(b) > 16 {
		return 0, 0, fmt.Errorf("the integer has %d bytes, not 1 to 16", len(b))
	}
	if len(b) > 1 && (b[0] == 0 && b[1] < 0x80 || b[0] == 0xff && b[1] >= 0x80) {
		return 0, 0, fmt.Errorf("the integer has more bytes than its value needs")
	}
	var full [16]byte
	if b[0] >= 0x80 {
		full = [16]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	}
	copy(full[16-len(b):], b)
	return int64(binary.BigEndian.Uint64(full[:8])), binary.BigEndian.Uint64(full[8:]), nil
}

// prependRowID encodes [0x00, uvarint(rowID)] before the user-column bytes of
// a table_row value.
func prependRowID(value []byte, rowID ids.RowID) []byte {
	raw := uint64(rowID)
	prefixLen := 1 + uvarintLen(raw)
	out := make([]byte, prefixLen+len(value))
	out[0] = 0x00
	binary.PutUvarint(out[1:], raw)
	copy(out[prefixLen:], value)
	return out
}

// decodeRowIDPrefix checks whether value begins with the internal row ID tag
// [0x00, uvarint(rowID)] (with rowID >= 1 in shortest varint form) and returns
// the decoded row ID and remaining user-column bytes.
func decodeRowIDPrefix(tableID catalog.ObjectID, value []byte) (rowID ids.RowID, rest []byte, err error) {
	if len(value) == 0 || value[0] != 0x00 {
		return 0, value, nil
	}
	id, n := uvarint(value[1:])
	if n == 0 || id == 0 {
		return 0, nil, fmt.Errorf("decode the value of a row of the table %d: the row ID prefix after tag 0 is not a positive varint in its shortest form", tableID)
	}
	return ids.RowID(id), value[1+n:], nil
}

// DecodeRow returns the values of the row of t with the key and the value,
// one for each column of t, in the order of its columns. It reads the rows
// of every tenant, whatever the tenant of the transaction is. It skips the
// internal row ID prefix when present and skips the field of a column that t
// does not have. It fails when the value has no field of a column of t whose
// value the key does not hold, and which ADD COLUMN did not add.
func (tbl Table) DecodeRow(key, value []byte) ([]types.Value, error) {
	values, _, err := tbl.DecodeRowWithID(key, value)
	return values, err
}

// DecodeRowWithID decodes a table_row key and value, returning both the user
// column values and the internal row ID (0 when the value has no row ID tag).
// A column that ADD COLUMN added, whose field the value does not have, has
// the value of the rows that were there when it was added: the row was
// written before the column was added. An explicit NULL has a field.
func (tbl Table) DecodeRowWithID(key, value []byte) ([]types.Value, ids.RowID, error) {
	t := tbl.Def
	d, err := tbl.rowDecoder()
	if err != nil {
		return nil, 0, err
	}
	row, err := d.decodeKey(t, key)
	if err != nil {
		return nil, 0, err
	}
	rowID, rest, err := decodeRowIDPrefix(t.ID, value)
	if err != nil {
		return nil, 0, err
	}
	seen := make([]bool, len(t.Columns))
	var last uint64
	// next is the first column of d.byID whose ID is not before the ID of
	// the field: the IDs of the fields only grow.
	next := 0
	for len(rest) > 0 {
		at := len(value) - len(rest)
		f, after, err := cutField(value, rest, last)
		if err != nil {
			return nil, 0, fmt.Errorf("decode the value of a row of the table %d: %w", t.ID, err)
		}
		id, header, payload := f.id, f.header, f.payload
		if id > uint64(t.MaxColumnID) {
			return nil, 0, fmt.Errorf("decode the value of a row of the table %d: the field at the position %d has the column ID %d, which is not from 1 to the highest column ID %d", t.ID, at, id, t.MaxColumnID)
		}
		last, rest = id, after
		for next < len(d.byID) && uint64(d.byID[next].id) < id {
			next++
		}
		if next == len(d.byID) || uint64(d.byID[next].id) != id {
			continue
		}
		pos := d.byID[next].pos
		c := t.Columns[pos]
		if d.inKey[pos] {
			return nil, 0, fmt.Errorf("decode the value of a row of the table %d: the value has a field of the column %q, whose value the key holds", t.ID, c.Name)
		}
		v, err := decodeField(c, header == 0, payload)
		if err != nil {
			return nil, 0, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", t.ID, c.Name, err)
		}
		row[pos] = v
		seen[pos] = true
	}
	for pos, c := range t.Columns {
		switch {
		case seen[pos] || d.inKey[pos]:
		case c.HasOriginDefault:
			row[pos] = d.origins[pos]
		default:
			return nil, 0, fmt.Errorf("decode the value of a row of the table %d: the value has no field of the column %q", t.ID, c.Name)
		}
	}
	return row, rowID, nil
}

// originDefault returns the value of the rows that were there when ADD
// COLUMN added the column c: NULL for no bytes, and otherwise the value of
// the field whose header and payload the bytes are.
func originDefault(c catalog.Column) (types.Value, error) {
	b := c.OriginDefault
	if len(b) == 0 {
		return types.Null(), nil
	}
	header, n := uvarint(b)
	if n == 0 || header == 0 || header-1 != uint64(len(b)-n) {
		return types.Value{}, fmt.Errorf("the bytes are not the header and the payload of a field")
	}
	return decodeField(c, false, b[n:])
}

// rowField is one field of the value of a row, or of the columns of an event:
// the column ID, the header, and the payload. The header is 0 for NULL, and
// otherwise 1 more than the number of the bytes of the payload.
type rowField struct {
	id      uint64
	header  uint64
	payload []byte
}

// cutField reads the field at the start of rest, the bytes of value after
// the fields before it, whose column ID is last, or 0 for the first. It
// returns the field and the bytes after it. It fails when the column ID or
// the header is not a varint in its shortest form, when the column ID is 0
// or not after last, and when the payload has more bytes than rest.
func cutField(value, rest []byte, last uint64) (rowField, []byte, error) {
	at := len(value) - len(rest)
	id, n := uvarint(rest)
	switch {
	case n == 0:
		return rowField{}, nil, fmt.Errorf("the column ID of the field at the position %d is not a varint in its shortest form", at)
	case id == 0:
		return rowField{}, nil, fmt.Errorf("the field at the position %d has the column ID 0", at)
	case id <= last:
		return rowField{}, nil, fmt.Errorf("the field at the position %d has the column ID %d after the column ID %d", at, id, last)
	}
	rest = rest[n:]
	header, n := uvarint(rest)
	if n == 0 {
		return rowField{}, nil, fmt.Errorf("the header of the field of the column ID %d is not a varint in its shortest form", id)
	}
	rest = rest[n:]
	var payload []byte
	if header > 0 {
		if header-1 > uint64(len(rest)) {
			return rowField{}, nil, fmt.Errorf("the field of the column ID %d has %d bytes, and the value has %d bytes after its header", id, header-1, len(rest))
		}
		payload, rest = rest[:header-1], rest[header-1:]
	}
	return rowField{id: id, header: header, payload: payload}, rest, nil
}

// decodeField returns the value of the column c in a field: NULL when null
// is true, and otherwise the value whose payload is payload.
func decodeField(c catalog.Column, null bool, payload []byte) (types.Value, error) {
	if null {
		if !c.Type.Nullable() {
			return types.Value{}, fmt.Errorf("the value is NULL, and the column does not allow NULL")
		}
		return types.Null(), nil
	}
	return decodePayload(c.Type, c.MaxFieldID, payload)
}

// decodePayload returns the value of the type t whose payload is all of b.
// maxField is the highest field ID of the column. It fails when b is not
// the payload that appendPayload appends for a value of t.
func decodePayload(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	switch t.Kind() {
	case types.Nominal:
		return decodePayload(t.ValueType(), maxField, b)
	case types.Bool:
		if len(b) != 1 || b[0] > 1 {
			return types.Value{}, fmt.Errorf("the BOOL value is not the byte 00 or 01")
		}
		return types.BoolValue(b[0] == 1), nil
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		n, err := varint(b)
		if err != nil {
			return types.Value{}, fmt.Errorf("the %s value: %w", t.Kind(), err)
		}
		if t.Kind() == types.Int64 {
			return types.Int64Value(n), nil
		}
		return timeValue(t, n)
	case types.Uint64:
		n, size := uvarint(b)
		if size == 0 || size != len(b) {
			return types.Value{}, fmt.Errorf("the %d bytes of the UINT64 value are not a varint in its shortest form", len(b))
		}
		return types.Uint64Value(n), nil
	case types.Float64:
		if len(b) != 8 {
			return types.Value{}, fmt.Errorf("the FLOAT64 value has %d bytes, not 8", len(b))
		}
		return float64Value(math.Float64frombits(binary.BigEndian.Uint64(b)))
	case types.Decimal:
		hi, lo, err := decodeInt128(b)
		if err != nil {
			return types.Value{}, fmt.Errorf("the DECIMAL value: %w", err)
		}
		return decimalValue(t, hi, lo)
	case types.String:
		if !utf8.Valid(b) {
			return types.Value{}, fmt.Errorf("the STRING value is not valid UTF-8")
		}
		return types.StringValue(string(b)), nil
	case types.Bytes:
		return types.BytesValue(string(b)), nil
	case types.UUID:
		if len(b) != 16 {
			return types.Value{}, fmt.Errorf("the UUID value has %d bytes, not 16", len(b))
		}
		return types.UUIDValue([16]byte(b)), nil
	case types.JSON:
		doc, jerr := jsonvalue.Parse(string(b))
		if jerr != nil {
			return types.Value{}, fmt.Errorf("the JSON value: %w", jerr)
		}
		if doc.Text() != string(b) {
			return types.Value{}, fmt.Errorf("the JSON value is not in its text form")
		}
		return types.JSONValue(doc), nil
	case types.Array:
		return decodeArray(t, maxField, b)
	case types.Map:
		return decodeMap(t, maxField, b)
	case types.Struct:
		return decodeStruct(t, maxField, b)
	}
	return types.Value{}, fmt.Errorf("the type %s has no payload", t)
}

// decodeArray returns the Array value of the type t whose payload is b.
func decodeArray(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	n, rest, err := count(b, "elements of the Array")
	if err != nil {
		return types.Value{}, err
	}
	elems := make([]types.Value, n)
	for i := range elems {
		if elems[i], rest, err = sizedPayload(t.Elem(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the element %d of the Array: %w", i+1, err)
		}
	}
	if len(rest) != 0 {
		return types.Value{}, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
	}
	return types.ArrayValue(elems), nil
}

// decodeMap returns the Map value of the type t whose payload is b. The keys
// are in their order, and no key is there twice.
func decodeMap(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	n, rest, err := count(b, "entries of the Map")
	if err != nil {
		return types.Value{}, err
	}
	keys, values := make([]types.Value, n), make([]types.Value, n)
	for i := range keys {
		if keys[i], rest, err = sizedPayload(t.Key(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
		}
		if i > 0 && types.Compare(keys[i-1], keys[i]) >= 0 {
			return types.Value{}, fmt.Errorf("the key of the entry %d of the Map is not after the key before it", i+1)
		}
		if values[i], rest, err = sizedPayload(t.Value(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
		}
	}
	if len(rest) != 0 {
		return types.Value{}, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
	}
	m, err := types.MapValue(keys, values)
	if err != nil {
		// Broken bytes are a defect, not an error of the request, so the
		// error drops the reason of MapValue.
		return types.Value{}, fmt.Errorf("the Map value: %s", err.Error())
	}
	return m, nil
}

// decodeStruct returns the Struct value of the type t whose payload is b.
// It skips a field whose ID t does not have, and reads NULL for a field
// that b does not have.
func decodeStruct(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	fields := t.Fields()
	values := make([]types.Value, len(fields))
	seen := make([]bool, len(fields))
	var last uint64
	for rest := b; len(rest) > 0; {
		id, n := uvarint(rest)
		switch {
		case n == 0:
			return types.Value{}, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
		case id == 0 || id > uint64(maxField):
			return types.Value{}, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
		case id <= last:
			return types.Value{}, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
		}
		last = id
		i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
		if i < 0 {
			var err error
			if rest, err = skipSized(rest[n:]); err != nil {
				return types.Value{}, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
			}
			continue
		}
		var err error
		if values[i], rest, err = sizedPayload(fields[i].Type.NonNull(), maxField, rest[n:]); err != nil {
			return types.Value{}, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
		}
		seen[i] = true
	}
	for i, f := range fields {
		if !seen[i] && !f.Type.Nullable() {
			return types.Value{}, fmt.Errorf("the Struct has no value of the field %s, which does not allow NULL", f.Name)
		}
	}
	return types.StructValue(values), nil
}

// count reads the unsigned varint of the number of the elements or the
// entries, which what names, at the start of b. Each has at least one byte,
// so the number is at most the bytes after it.
func count(b []byte, what string) (int, []byte, error) {
	n, size := uvarint(b)
	if size == 0 {
		return 0, nil, fmt.Errorf("the number of the %s is not a varint in its shortest form", what)
	}
	if n > uint64(len(b)-size) {
		return 0, nil, fmt.Errorf("the number of the %s is %d, more than the %d bytes after it", what, n, len(b)-size)
	}
	return int(n), b[size:], nil
}

// sizedPayload decodes the unsigned varint of a size and the payload of
// that size of a value of the type t, at the start of b. It returns the
// value and the bytes after it.
func sizedPayload(t types.Type, maxField types.FieldID, b []byte) (types.Value, []byte, error) {
	payload, rest, err := sized(b)
	if err != nil {
		return types.Value{}, nil, err
	}
	v, err := decodePayload(t, maxField, payload)
	return v, rest, err
}

// skipSized returns the bytes after the unsigned varint of a size and the
// payload of that size at the start of b.
func skipSized(b []byte) ([]byte, error) {
	_, rest, err := sized(b)
	return rest, err
}

// sized returns the payload whose size the unsigned varint at the start of
// b gives, and the bytes after it.
func sized(b []byte) (payload, rest []byte, err error) {
	n, size := uvarint(b)
	switch {
	case size == 0:
		return nil, nil, fmt.Errorf("the size of the payload is not a varint in its shortest form")
	case n > uint64(len(b)-size):
		return nil, nil, fmt.Errorf("the payload has %d bytes, and %d bytes follow its size", n, len(b)-size)
	}
	return b[size : size+int(n)], b[size+int(n):], nil
}

// varint decodes the signed varint that is all of b. It fails when b is not
// a varint in its shortest form.
func varint(b []byte) (int64, error) {
	v, n := binary.Varint(b)
	if n <= 0 || n != len(b) || n != varintLen(v) {
		return 0, fmt.Errorf("the %d bytes are not a varint in its shortest form", len(b))
	}
	return v, nil
}

// uvarint decodes the unsigned varint at the start of b. n is the number of
// its bytes. n is 0 when b does not begin with a varint in its shortest
// form, so that the encoding of each value is one sequence of bytes.
func uvarint(b []byte) (v uint64, n int) {
	v, n = binary.Uvarint(b)
	if n <= 0 || n != uvarintLen(v) {
		return 0, 0
	}
	return v, n
}

// uvarintLen returns the number of the bytes of the unsigned varint of v.
func uvarintLen(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }

// varintLen returns the number of the bytes of the signed varint of v.
func varintLen(v int64) int { return uvarintLen(uint64(v)<<1 ^ uint64(v>>63)) }
