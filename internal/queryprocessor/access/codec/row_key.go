package codec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// RowKey returns the key of the row of t whose primary key has the values
// pk, one for each column of the primary key, in the order of the key. In a
// table with a tenant column, the row is of the tenant of the transaction.
// It fails when a value does not fit its column, and when t has a tenant
// column and the transaction has no tenant ID.
func (t Table) RowKey(pk []types.Value) ([]byte, error) {
	kt, err := KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	return BuildRowKey(t.Def, kt, pk)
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
	e, err := t.EntryKeysOf(k)
	if err != nil {
		return keyspace.Span{}, err
	}
	return e.Span(vals)
}

// KeySpan returns the range of the keys of the rows of t whose primary key
// begins with the values pk, one for each of the first len(pk) columns of
// the primary key. In a table with a tenant column, the rows are of the
// tenant of the transaction. It fails when pk has more values than the
// primary key has columns, when a value does not fit its column, and when t
// has a tenant column and the transaction has no tenant ID.
func (t Table) KeySpan(pk []types.Value) (keyspace.Span, error) {
	kt, err := KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return keyspace.Span{}, err
	}
	values, err := KeyValues(t.Def, pk)
	if err != nil {
		return keyspace.Span{}, err
	}
	return tablekey.TableRowValuesSpan(t.Def.ID, kt, values)
}

// DecodeKey decodes the primary key and tenant columns from key.
func (t Table) DecodeKey(key []byte) ([]types.Value, error) {
	d, err := t.rowDecoder()
	if err != nil {
		return nil, err
	}
	return d.decodeKey(t.Def, key)
}

// BuildRowKey returns the key of the row of t with the tenant part kt, from
// KeyTenant, whose primary key has the values pk.
func BuildRowKey(t *catalog.Table, kt keyspace.Tenant, pk []types.Value) ([]byte, error) {
	if len(pk) != len(t.PrimaryKey.Columns) {
		return nil, fmt.Errorf("encode the key of a row of the table %d: the key has %d values, and the primary key has %d columns", t.ID, len(pk), len(t.PrimaryKey.Columns))
	}
	values, err := KeyValues(t, pk)
	if err != nil {
		return nil, err
	}
	return tablekey.TableRowKey(t.ID, kt, values)
}

// BuildUniqueSpan returns the span of entries of the unique constraint
// constraintID of t for tenant kt whose columns hold vals.
func BuildUniqueSpan(t *catalog.Table, constraintID catalog.ConstraintID, kt keyspace.Tenant, vals []types.Value) (keyspace.Span, error) {
	ui := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.ID == constraintID })
	if ui < 0 {
		return keyspace.Span{}, fmt.Errorf("the table %d has no unique constraint with ID %d", t.ID, constraintID)
	}
	cols := t.Uniques[ui].Columns
	if len(vals) != len(cols) {
		return keyspace.Span{}, fmt.Errorf("encode a unique span of the constraint %d of the table %d: got %d values, want %d", constraintID, t.ID, len(vals), len(cols))
	}
	entryVals := make([]tablekey.EntryValue, len(vals))
	for i, v := range vals {
		if v.IsNull() {
			entryVals[i] = tablekey.EntryNull(false)
			continue
		}
		pos, ok := t.ColumnIndex(cols[i])
		if !ok {
			return keyspace.Span{}, fmt.Errorf("the unique constraint %d of the table %d references missing column %d", constraintID, t.ID, cols[i])
		}
		kv, err := KeyValue(t.Columns[pos].Type, v)
		if err != nil {
			return keyspace.Span{}, err
		}
		entryVals[i] = tablekey.EntryOf(kv, false)
	}
	return tablekey.UniqueEntryValuesSpan(t.ID, constraintID, kt, entryVals)
}

// KeyTenant returns the tenant part of the keys of the rows of t of the
// tenant id: no tenant ID when t has no tenant column, and id otherwise. It
// is the one place that gives the tenant part of a key, so the part agrees
// with the definition. It fails when t has a tenant column and id is the
// zero ID, or a tenant of another tenant type than t.
func KeyTenant(t *catalog.Table, id tenant.Key) (keyspace.Tenant, error) {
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

// RowTenant returns the tenant ID of the row row of t, which has a value for
// each column of t: the tenant ID of the value of its tenant column, or the
// zero ID when t has no tenant column. It fails with INVALID_VALUE when the
// value breaks the rule of tenant IDs, and fails when the value does not fit
// the column. name is the name of the table, for the error.
func RowTenant(t *catalog.Table, name dberr.Ident, row []types.Value) (tenant.Key, error) {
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

// WrittenTenant returns the tenant ID of the row values that a statement
// writes to t, as RowTenant does. It fails with TENANT_MISMATCH when the row
// is of another tenant than the transaction.
func (t Table) WrittenTenant(values []types.Value) (tenant.Key, error) {
	def := t.Def
	id, err := RowTenant(def, t.NameIdent, values)
	if err != nil {
		return tenant.Key{}, err
	}
	if _, ok := t.Tenant.Get(); ok && def.HasTenant() && id != t.Tenant {
		pos, _ := def.ColumnIndex(def.TenantColumn)
		return tenant.Key{}, dberr.NewMsg(reasons.TenantMismatch, dberr.Sprintf("the tenant column %s of a row of the table %s has another tenant ID than the transaction; a transaction with a tenant ID writes only the rows of its tenant", dberr.IdentOf(def.Columns[pos]), t.NameIdent))
	}
	return id, nil
}

// TenantSpans returns the spans of the keys of the rows of the tenant id in
// the table t, which has a tenant column, with the entries of its indexes,
// of its unique constraints, and of its row_id_map entries: one span for the
// rows, then one for each index, one for each unique constraint, and one for
// row_id_map. It fails when t has no tenant column, or id is the zero ID.
func TenantSpans(t *catalog.Table, id tenant.Key) ([]keyspace.Span, error) {
	if !t.HasTenant() {
		return nil, fmt.Errorf("the spans of a tenant of the table %d: the table has no tenant column", t.ID)
	}
	kt, err := KeyTenant(t, id)
	if err != nil {
		return nil, err
	}
	return TenantKeySpans(t, kt)
}

// TenantKeySpans returns the spans of the rows of t with the tenant part
// kt, and of their index entries, unique entries, and row_id_map entries, in
// that order. It preserves row_id_counter and auto_increment counters.
func TenantKeySpans(t *catalog.Table, kt keyspace.Tenant) ([]keyspace.Span, error) {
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

// KeyValues returns the values pk of the first len(pk) columns of the
// primary key of t as the values of a key. It fails when pk has more values
// than the primary key has columns, or when a value does not fit its column.
func KeyValues(t *catalog.Table, pk []types.Value) ([]tablekey.Value, error) {
	if len(pk) > len(t.PrimaryKey.Columns) {
		return nil, fmt.Errorf("encode the key of a row of the table %d: the key has %d values, and the primary key has %d columns", t.ID, len(pk), len(t.PrimaryKey.Columns))
	}
	values := make([]tablekey.Value, len(pk))
	for i, v := range pk {
		c, err := KeyColumn(t, i)
		if err != nil {
			return nil, err
		}
		if err := checkValue(t, c, v); err != nil {
			return nil, fmt.Errorf("encode the key of a row: %w", err)
		}
		if values[i], err = KeyValue(c.Type, v); err != nil {
			return nil, fmt.Errorf("encode the key of a row: the column %q of the table %d: %w", c.Name, t.ID, err)
		}
	}
	return values, nil
}

// KeyValue returns the value v of the type t as a value of a key. v is not
// NULL and fits t. It fails when the values of t have no order. A REF holds
// the value of its key.
func KeyValue(t types.Type, v types.Value) (tablekey.Value, error) {
	t = t.ValueType()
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

// KeyColumn returns the column i of the primary key of t.
func KeyColumn(t *catalog.Table, i int) (catalog.Column, error) {
	id := t.PrimaryKey.Columns[i]
	pos, found := t.ColumnIndex(id)
	if !found {
		return catalog.Column{}, fmt.Errorf("the primary key %q of the table %d has the column ID %d, which is no column of the table", t.PrimaryKey.Name, t.ID, id)
	}
	return t.Columns[pos], nil
}

// KeyKindOf returns the keyspace value kind for a column value kind that a
// primary key, unique constraint, or bitmap index can hold.
func KeyKindOf(k types.Kind) (tablekey.ValueKind, bool) {
	switch k {
	case types.Bool:
		return tablekey.BoolKind, true
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		return tablekey.Int64Kind, true
	case types.Uint64:
		return tablekey.Uint64Kind, true
	case types.Float64:
		return tablekey.Float64Kind, true
	case types.Decimal:
		return tablekey.Int128Kind, true
	case types.String, types.Bytes:
		return tablekey.StringKind, true
	case types.UUID:
		return tablekey.Bytes16Kind, true
	case types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
		return 0, false
	}
	return 0, false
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

// SealedSizes reports whether the size that the files store for each row of
// the table def is the size of the row in the state of def, for each row of a
// file that is not marked: def has a column for each column ID up to its
// highest one, no column that a row may lack, and no Struct column. The values
// of such a row are then the values that the row in the KV Store has for def.
//
// A column that an online ADD COLUMN added and finalized passes, because a row
// may no longer lack it. Its backfill wrote and marked each row that did not
// have it, so a file that holds such a row without it is not read for it.
func SealedSizes(def *catalog.Table) bool {
	if int(def.MaxColumnID) != len(def.Columns) {
		return false
	}
	return !slices.ContainsFunc(def.Columns, func(c catalog.Column) bool { return c.HasOriginDefault || c.MaxFieldID > 0 })
}

// EntryColumn is a column of the entries of a unique constraint.
type EntryColumn struct {
	// Pos is the position of the column in the columns of the table.
	Pos int
	Typ types.Type
}

// EntryColumnOf returns the column id of def as a column of entries.
func EntryColumnOf(def *catalog.Table, id catalog.ColumnID) (EntryColumn, error) {
	pos, found := def.ColumnIndex(id)
	if !found {
		return EntryColumn{}, fmt.Errorf("the column ID %d is no column of the table", id)
	}
	return EntryColumn{Pos: int(pos), Typ: def.Columns[pos].Type}, nil
}

// EntryRow is a row as its entries hold it: the tenant part of their keys,
// the values of the primary key of the row, and the values of the row, one
// for each column of the table.
type EntryRow struct {
	Kt     keyspace.Tenant
	PK     []tablekey.Value
	Values []types.Value
}

// EntryRowOf returns the row of t with the values values as its entries hold
// it.
func EntryRowOf(t Table, values []types.Value) (EntryRow, error) {
	id, err := RowTenant(t.Def, t.NameIdent, values)
	if err != nil {
		return EntryRow{}, err
	}
	kt, err := KeyTenant(t.Def, id)
	if err != nil {
		return EntryRow{}, err
	}
	pkv, err := primaryKeyOf(t.Def, values)
	if err != nil {
		return EntryRow{}, err
	}
	pk, err := KeyValues(t.Def, pkv)
	if err != nil {
		return EntryRow{}, err
	}
	return EntryRow{Kt: kt, PK: pk, Values: values}, nil
}

// EntryKeys describes a unique constraint of a table as the keys of its
// entries hold the values of its columns, for the rows of the tenant of t.
type EntryKeys struct {
	t       Table
	kt      keyspace.Tenant
	key     catalog.Key
	columns []EntryColumn
	decode  []tablekey.EntryColumn
	pk      []tablekey.ValueKind
}

// EntryKeysOf returns the EntryKeys for the unique constraint k of t. It fails
// when k is not a UniqueKey or t has no such unique constraint.
func (t Table) EntryKeysOf(k catalog.Key) (*EntryKeys, error) {
	var columns []catalog.ColumnID
	if cid, ok := k.Unique(); ok {
		for _, u := range t.Def.Uniques {
			if u.ID == cid {
				columns = u.Columns
				break
			}
		}
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("the table %d has no unique constraint of the key %+v", t.Def.ID, k)
	}
	kt, err := KeyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	e := &EntryKeys{t: t, kt: kt, key: k}
	for _, id := range columns {
		col, err := EntryColumnOf(t.Def, id)
		if err != nil {
			return nil, fmt.Errorf("the key %+v of the table %d: %w", k, t.Def.ID, err)
		}
		kind, ok := KeyKindOf(col.Typ.ValueType().Kind())
		if !ok {
			return nil, fmt.Errorf("the key %+v of the table %d has a column of the type %s, which a key does not hold", k, t.Def.ID, col.Typ)
		}
		e.columns = append(e.columns, col)
		e.decode = append(e.decode, tablekey.EntryColumn{Kind: kind})
	}
	for i := range t.Def.PrimaryKey.Columns {
		c, err := KeyColumn(t.Def, i)
		if err != nil {
			return nil, err
		}
		kind, _ := KeyKindOf(c.Type.ValueType().Kind())
		e.pk = append(e.pk, kind)
	}
	return e, nil
}

// Table returns the table of e.
func (e *EntryKeys) Table() Table { return e.t }

// Key returns the catalog key of e.
func (e *EntryKeys) Key() catalog.Key { return e.key }

// Tenant returns the tenant key part of e.
func (e *EntryKeys) Tenant() keyspace.Tenant { return e.kt }

// Len returns the number of columns in e.
func (e *EntryKeys) Len() int { return len(e.columns) }

// Column returns column i of e.
func (e *EntryKeys) Column(i int) EntryColumn { return e.columns[i] }

// ColumnAt returns the index in e of the table column at pos, or -1.
func (e *EntryKeys) ColumnAt(pos int) int {
	for i, c := range e.columns {
		if c.Pos == pos {
			return i
		}
	}
	return -1
}

// Values returns the values vs of the first len(vs) columns as the values
// of an entry.
func (e *EntryKeys) Values(vs []types.Value) ([]tablekey.EntryValue, error) {
	if len(vs) > len(e.columns) {
		return nil, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has values of %d", e.key, e.t.Def.ID, len(e.columns), len(vs))
	}
	out := make([]tablekey.EntryValue, len(vs))
	for i, v := range vs {
		if v.IsNull() {
			out[i] = tablekey.EntryNull(false)
			continue
		}
		kv, err := KeyValue(e.columns[i].Typ, v)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of the key %+v of the table %d: %w", i+1, e.key, e.t.Def.ID, err)
		}
		out[i] = tablekey.EntryOf(kv, false)
	}
	return out, nil
}

// Span returns the span of entries matching the prefix values vs.
func (e *EntryKeys) Span(vs []types.Value) (keyspace.Span, error) {
	values, err := e.Values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	cid, ok := e.key.Unique()
	if !ok {
		return keyspace.Span{}, fmt.Errorf("the key %+v is not a unique constraint key", e.key)
	}
	return tablekey.UniqueEntryValuesSpan(e.t.Def.ID, cid, e.kt, values)
}

// Between returns the span of entries matching prefix values vs and bounds lo
// and hi on column len(vs).
func (e *EntryKeys) Between(vs []types.Value, lo, hi []tablekey.EntryBound) (keyspace.Span, error) {
	values, err := e.Values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	if len(vs) >= len(e.columns) {
		return keyspace.Span{}, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has bounds on the column %d", e.key, e.t.Def.ID, len(e.columns), len(vs)+1)
	}
	cid, ok := e.key.Unique()
	if !ok {
		return keyspace.Span{}, fmt.Errorf("the key %+v is not a unique constraint key", e.key)
	}
	return tablekey.UniqueEntryRangeSpan(e.t.Def.ID, cid, e.kt, values, false, lo, hi)
}

// RowKey returns the key of the row of the entry with the key key.
func (e *EntryKeys) RowKey(key []byte) ([]byte, error) {
	rowKey, _, err := e.DecodeEntry(key)
	return rowKey, err
}

// DecodeEntry decodes key into its base table_row key and the encoded values
// of the indexed columns.
func (e *EntryKeys) DecodeEntry(key []byte) ([]byte, []tablekey.EntryValue, error) {
	_, _, kt, entryVals, pk, err := tablekey.DecodeUniqueEntryKey(key, e.t.Def.TenantTypeID(), e.decode, e.pk)
	if err != nil {
		return nil, nil, err
	}
	rowKey, err := tablekey.TableRowKey(e.t.Def.ID, kt, pk)
	if err != nil {
		return nil, nil, err
	}
	return rowKey, entryVals, nil
}

// CursorValues returns a copy of values with the entry's column values
// substituted when any indexed column disagrees with values, or nil when all
// indexed columns match.
func (e *EntryKeys) CursorValues(values []types.Value, entryVals []tablekey.EntryValue) ([]types.Value, error) {
	var cursor []types.Value
	for i, c := range e.columns {
		var ev types.Value
		if entryVals[i].IsNull() {
			ev = types.Null()
		} else {
			var err error
			ev, err = KeyValueOf(c.Typ, entryVals[i].Value())
			if err != nil {
				return nil, err
			}
		}
		if !types.Equal(values[c.Pos], ev) {
			if cursor == nil {
				cursor = slices.Clone(values)
			}
			cursor[c.Pos] = ev
		}
	}
	return cursor, nil
}

// UniqueKeys returns the keys of the entries of the unique constraints of t
// for the row with the values values, one for each column of t, in the order
// of the unique constraints of the definition.
func (t Table) UniqueKeys(values []types.Value) ([][]byte, error) {
	if len(t.Def.Uniques) == 0 {
		return nil, nil
	}
	r, err := EntryRowOf(t, values)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, u := range t.Def.Uniques {
		cols := make([]EntryColumn, len(u.Columns))
		for i, id := range u.Columns {
			col, err := EntryColumnOf(t.Def, id)
			if err != nil {
				return nil, fmt.Errorf("the constraint %q of the table %d: %w", u.Name, t.Def.ID, err)
			}
			cols[i] = col
		}
		vals := make([]tablekey.EntryValue, len(cols))
		for i, c := range cols {
			v := r.Values[c.Pos]
			if v.IsNull() {
				vals[i] = tablekey.EntryNull(false)
				continue
			}
			kv, err := KeyValue(c.Typ, v)
			if err != nil {
				return nil, fmt.Errorf("the constraint %q: %w", u.Name, err)
			}
			vals[i] = tablekey.EntryOf(kv, false)
		}
		key, err := tablekey.UniqueEntryKey(t.Def.ID, u.ID, r.Kt, vals, r.PK)
		if err != nil {
			return nil, err
		}
		out = append(out, key)
	}
	return out, nil
}

// KeyAfter returns the smallest key strictly greater than key.
func KeyAfter(key []byte) []byte {
	out := make([]byte, len(key)+1)
	copy(out, key)
	return out
}

// RowName returns the name of the row n of of, counted from 0, for the
// errors, such as "the row 2 of VALUES".
func RowName(n int, of dberr.ConstMsg) dberr.Msg {
	return dberr.Sprintf("the row %d of %s", n+1, dberr.Const(of))
}
