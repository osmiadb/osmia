package access

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan reads the rows of a table by its primary key or a unique constraint.
// The keys of the rows hold the primary key, so a scan by the primary key
// reads the rows in its ranges. The entries of a unique constraint hold the
// values of its columns and then the primary key of their row, so a scan by
// one reads the entries in its ranges, and then each row by the primary key of
// its entry. Its reads are the ranges of the entries, and the key of each row.
// A scan that reads only columns that the entries hold reads no row: its reads
// are the ranges of the entries alone (cover.go).
// Single-column secondary indexes are scanned through ScanBitmap and ScanBitmapPage.

// entryKeys is a unique constraint of a table, as the keys of its entries hold
// the values of its columns, for the rows of the tenant of the statement.
type entryKeys struct {
	t   Table
	kt  keyspace.Tenant
	key catalog.Key
	// columns are the columns of the entries, in the order of their key.
	columns []entryColumn
	// decode holds how the entries hold the values of columns, and pk the
	// kinds of the values of the primary key, for the decode of a key.
	decode []tablekey.EntryColumn
	pk     []tablekey.ValueKind
}

// entryKeysOf returns the entries of the unique constraint k of t. It fails
// when k is not a UniqueKey or t has no such unique constraint.
func (t Table) entryKeysOf(k catalog.Key) (*entryKeys, error) {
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
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	e := &entryKeys{t: t, kt: kt, key: k}
	for _, id := range columns {
		col, err := entryColumnOf(t.Def, id)
		if err != nil {
			return nil, fmt.Errorf("the key %+v of the table %d: %w", k, t.Def.ID, err)
		}
		kind, ok := keyKinds[col.typ.ValueType().Kind()]
		if !ok {
			return nil, fmt.Errorf("the key %+v of the table %d has a column of the type %s, which a key does not hold", k, t.Def.ID, col.typ)
		}
		e.columns = append(e.columns, col)
		e.decode = append(e.decode, tablekey.EntryColumn{Kind: kind})
	}
	for i := range t.Def.PrimaryKey.Columns {
		c, err := keyColumn(t.Def, i)
		if err != nil {
			return nil, err
		}
		e.pk = append(e.pk, keyKinds[c.Type.ValueType().Kind()])
	}
	return e, nil
}

func (e *entryKeys) width() int { return len(e.columns) }

func (e *entryKeys) column(i int) (types.Type, error) {
	return e.columns[i].typ, nil
}

func (*entryKeys) nulls() bool { return true }

// values returns the values vs of the first len(vs) columns as the values
// of an entry.
func (e *entryKeys) values(vs []types.Value) ([]tablekey.EntryValue, error) {
	if len(vs) > len(e.columns) {
		return nil, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has values of %d", e.key, e.t.Def.ID, len(e.columns), len(vs))
	}
	out := make([]tablekey.EntryValue, len(vs))
	for i, v := range vs {
		if v.IsNull() {
			out[i] = tablekey.EntryNull(false)
			continue
		}
		typ, _ := e.column(i)
		kv, err := keyValue(typ, v)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of the key %+v of the table %d: %w", i+1, e.key, e.t.Def.ID, err)
		}
		out[i] = tablekey.EntryOf(kv, false)
	}
	return out, nil
}

func (e *entryKeys) span(vs []types.Value) (keyspace.Span, error) {
	values, err := e.values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	cid, ok := e.key.Unique()
	if !ok {
		return keyspace.Span{}, fmt.Errorf("the key %+v is not a unique constraint key", e.key)
	}
	return tablekey.UniqueEntryValuesSpan(e.t.Def.ID, cid, e.kt, values)
}

func (e *entryKeys) between(vs []types.Value, lower, upper []scanplan.Bound[types.Value]) (keyspace.Span, error) {
	values, err := e.values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	if len(vs) >= len(e.columns) {
		return keyspace.Span{}, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has bounds on the column %d", e.key, e.t.Def.ID, len(e.columns), len(vs)+1)
	}
	typ, _ := e.column(len(vs))
	ends := func(bs []scanplan.Bound[types.Value]) ([]tablekey.EntryBound, error) {
		out := make([]tablekey.EntryBound, len(bs))
		for i, b := range bs {
			v, err := keyValue(typ, b.Value)
			if err != nil {
				return nil, fmt.Errorf("a bound of the column %d of the key %+v of the table %d: %w", len(vs)+1, e.key, e.t.Def.ID, err)
			}
			out[i] = tablekey.EntryBound{Value: v, Inclusive: b.Inclusive}
		}
		return out, nil
	}
	lo, err := ends(lower)
	if err != nil {
		return keyspace.Span{}, err
	}
	hi, err := ends(upper)
	if err != nil {
		return keyspace.Span{}, err
	}
	cid, ok := e.key.Unique()
	if !ok {
		return keyspace.Span{}, fmt.Errorf("the key %+v is not a unique constraint key", e.key)
	}
	return tablekey.UniqueEntryRangeSpan(e.t.Def.ID, cid, e.kt, values, false, lo, hi)
}

// rowKey returns the key of the row of the entry with the key key.
func (e *entryKeys) rowKey(key []byte) ([]byte, error) {
	rowKey, _, err := e.decodeEntry(key)
	return rowKey, err
}

// decodeEntry decodes key into its base table_row key and the encoded values
// of the indexed columns.
func (e *entryKeys) decodeEntry(key []byte) ([]byte, []tablekey.EntryValue, error) {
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

// cursorValues returns a copy of values with the entry's column values
// substituted when any indexed column disagrees with values, or nil when all
// indexed columns match.
func (e *entryKeys) cursorValues(values []types.Value, entryVals []tablekey.EntryValue) ([]types.Value, error) {
	var cursor []types.Value
	for i, c := range e.columns {
		var ev types.Value
		if entryVals[i].IsNull() {
			ev = types.Null()
		} else {
			var err error
			ev, err = keyValueOf(c.typ, entryVals[i].Value())
			if err != nil {
				return nil, err
			}
		}
		if !types.Equal(values[c.pos], ev) {
			if cursor == nil {
				cursor = slices.Clone(values)
			}
			cursor[c.pos] = ev
		}
	}
	return cursor, nil
}

// scanEntries reads the rows of t in the ranges of r, a range of the
// entries of a unique constraint, as Scan does, with the columns cols, in
// the reverse order when reverse is true. It passes each entry through acct,
// as a turn of the loop over the entries. The reads of the entries and of
// the rows have the source src.
func scanEntries(tx ScanSource, acct *account.Statement, t Table, r Range, cols []int, src catalog.ReadSource, reverse bool, fn func(row Row, size int) (bool, error)) error {
	e, err := t.entryKeysOf(r.Key)
	if err != nil {
		return err
	}
	cover, err := e.cover(cols)
	if err != nil {
		return err
	}
	return scanKeys(tx, acct, t, r, src, reverse, func(key, _ []byte) (bool, error) {
		if err := acct.Pass(len(key)); err != nil {
			return false, err
		}
		if cover != nil {
			row, err := cover.row(e, key)
			if err != nil {
				return false, err
			}
			return fn(row, len(key))
		}
		rowKey, err := e.rowKey(key)
		if err != nil {
			return false, err
		}
		value, found, err := tx.get(src, rowKey)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("the entry %x of the key %+v of the table %d has no row at %x", key, r.Key, t.Def.ID, rowKey)
		}
		values, rowID, err := t.DecodeRowWithID(rowKey, value)
		if err != nil {
			return false, err
		}
		return fn(Row{Values: values, key: rowKey, rowID: rowID}, len(rowKey)+len(value))
	})
}
