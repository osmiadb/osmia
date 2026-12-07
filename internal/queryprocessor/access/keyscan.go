package access

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
// Single-column secondary indexes and REF column keys are scanned through
// ScanBitmap and ScanBitmapPage.

// KeyKind is the kind of a key of a table that a scan reads with.
type KeyKind uint8

// The kinds of the keys.
const (
	// PrimaryKey is the primary key of the table.
	PrimaryKey KeyKind = iota
	// UniqueKey is a unique constraint of the table.
	UniqueKey
	// IndexKey is an index of the table.
	IndexKey
	// RefKey is the key of a REF column of the table, whose values the
	// primary key does not begin with.
	RefKey
	// TimeIndexKey is the TIME INDEX of an Append-Only table: the range of
	// the time index values of its rows.
	TimeIndexKey
)

// Key is a key of a table that a scan reads the rows with. ID is the ID of
// the unique constraint, of the index, or of the key of the REF column, and
// 0 for the primary key. The zero Key is the primary key.
type Key struct {
	Kind KeyKind
	ID   uint32
}

// entryKeys is a unique constraint of a table, as the keys of its entries hold
// the values of its columns, for the rows of the tenant of the statement.
type entryKeys struct {
	t   Table
	kt  keyspace.Tenant
	key Key
	// columns are the columns of the entries, in the order of their key.
	columns []entryColumn
	// decode holds how the entries hold the values of columns, and pk the
	// kinds of the values of the primary key, for the decode of a key.
	decode []keyspace.EntryColumn
	pk     []keyspace.ValueKind
}

// entryKeysOf returns the entries of the unique constraint k of t. It fails
// when k is not a UniqueKey or t has no such unique constraint.
func (t Table) entryKeysOf(k Key) (*entryKeys, error) {
	var columns []catalog.ColumnID
	if k.Kind == UniqueKey {
		for _, u := range t.Def.Uniques {
			if uint32(u.ID) == k.ID {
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
		e.decode = append(e.decode, keyspace.EntryColumn{Kind: kind})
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
func (e *entryKeys) values(vs []types.Value) ([]keyspace.EntryValue, error) {
	if len(vs) > len(e.columns) {
		return nil, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has values of %d", e.key, e.t.Def.ID, len(e.columns), len(vs))
	}
	out := make([]keyspace.EntryValue, len(vs))
	for i, v := range vs {
		if v.IsNull() {
			out[i] = keyspace.EntryNull(false)
			continue
		}
		typ, _ := e.column(i)
		kv, err := keyValue(typ, v)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of the key %+v of the table %d: %w", i+1, e.key, e.t.Def.ID, err)
		}
		out[i] = keyspace.EntryOf(kv, false)
	}
	return out, nil
}

func (e *entryKeys) span(vs []types.Value) (keyspace.Span, error) {
	values, err := e.values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	return keyspace.UniqueEntryValuesSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values)
}

func (e *entryKeys) between(vs []types.Value, lower, upper []Bound) (keyspace.Span, error) {
	values, err := e.values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	if len(vs) >= len(e.columns) {
		return keyspace.Span{}, fmt.Errorf("the entries of the key %+v of the table %d have %d columns, and a range has bounds on the column %d", e.key, e.t.Def.ID, len(e.columns), len(vs)+1)
	}
	typ, _ := e.column(len(vs))
	ends := func(bs []Bound) ([]keyspace.EntryBound, error) {
		out := make([]keyspace.EntryBound, len(bs))
		for i, b := range bs {
			v, err := keyValue(typ, b.Value)
			if err != nil {
				return nil, fmt.Errorf("a bound of the column %d of the key %+v of the table %d: %w", len(vs)+1, e.key, e.t.Def.ID, err)
			}
			out[i] = keyspace.EntryBound{Value: v, Inclusive: b.Inclusive}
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
	return keyspace.UniqueEntryRangeSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values, false, lo, hi)
}

// rowKey returns the key of the row of the entry with the key key.
func (e *entryKeys) rowKey(key []byte) ([]byte, error) {
	rowKey, _, err := e.decodeEntry(key)
	return rowKey, err
}

// decodeEntry decodes key into its base table_row key and the encoded values
// of the indexed columns.
func (e *entryKeys) decodeEntry(key []byte) ([]byte, []keyspace.EntryValue, error) {
	_, _, kt, entryVals, pk, err := keyspace.DecodeUniqueEntryKey(key, e.t.Def.HasTenant(), e.decode, e.pk)
	if err != nil {
		return nil, nil, err
	}
	rowKey, err := keyspace.TableRowKey(uint64(e.t.Def.ID), kt, pk)
	if err != nil {
		return nil, nil, err
	}
	return rowKey, entryVals, nil
}

// cursorValues returns a copy of values with the entry's column values
// substituted when any indexed column disagrees with values, or nil when all
// indexed columns match.
func (e *entryKeys) cursorValues(values []types.Value, entryVals []keyspace.EntryValue) ([]types.Value, error) {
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
// entries of a unique constraint, as Scan does, with the columns cols. It
// passes each entry through acct, as a turn of the loop over the entries. The
// reads of the entries and of the rows have the source src.
func scanEntries(tx Txn, acct *account.Statement, t Table, r Range, cols []int, src txn.Source, fn func(row Row, size int) (bool, error)) error {
	e, err := t.entryKeysOf(r.Key)
	if err != nil {
		return err
	}
	cover, err := e.cover(cols)
	if err != nil {
		return err
	}
	return scanKeys(tx, acct, t, r, src, func(key, _ []byte) (bool, error) {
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
		value, found, err := tx.Get(src, rowKey)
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

func scanEntriesReverse(tx ReverseTxn, acct *account.Statement, t Table, r Range, src txn.Source, fn func(row Row, size int) (bool, error)) error {
	e, err := t.entryKeysOf(r.Key)
	if err != nil {
		return err
	}
	return scanKeysReverse(tx, acct, t, r, src, func(key, _ []byte) (bool, error) {
		if err := acct.Pass(len(key)); err != nil {
			return false, err
		}
		rowKey, err := e.rowKey(key)
		if err != nil {
			return false, err
		}
		value, found, err := tx.Get(src, rowKey)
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
