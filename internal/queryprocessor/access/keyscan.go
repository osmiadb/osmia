package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan reads the rows of a table by one of its keys: the primary key, a
// unique constraint, an index, or the key of a REF column. The keys of the
// rows hold the primary key, so a scan by the primary key reads the rows in
// its ranges. The entries of a unique constraint, of an index, and of the
// key of a REF column hold the values of its columns and then the primary
// key of their row, so a scan by one reads
// the entries in its ranges, and then each row by the primary key of its
// entry. Its reads are the ranges of the entries, and the key of each row.
// A write that changes a row that the scan read through an entry writes
// that key, and a write that brings a row into the ranges, or takes one
// out, writes an entry in them. So a write conflicts with the scan when it
// changes a row of the ranges, as it does for a scan by the primary key.
//
// A multi-valued index has an entry for each element of the Array of a
// row, so its ranges can hold several entries of one row: the scan then
// passes the row at its first entry alone, and keeps the key of each row
// that it passed until it ends.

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
)

// Key is a key of a table that a scan reads the rows with. ID is the ID of
// the unique constraint, of the index, or of the key of the REF column, and
// 0 for the primary key. The zero Key is the primary key.
type Key struct {
	Kind KeyKind
	ID   uint32
}

// entryKeys is a unique constraint or an index of a table, as the keys of
// its entries hold the values of its columns, for the rows of the tenant
// of the statement.
type entryKeys struct {
	t   Table
	kt  keyspace.Tenant
	key Key
	// columns are the columns of the entries, in the order of their key.
	columns []entryColumn
	// array is the position in columns of the Array of a multi-valued
	// index, or -1.
	array int
	// decode holds how the entries hold the values of columns, and pk the
	// kinds of the values of the primary key, for the decode of a key.
	decode []keyspace.EntryColumn
	pk     []keyspace.ValueKind
}

// entryKeysOf returns the entries of the key k of t, a unique constraint,
// an index, or the key of a REF column. It fails when t has no such key.
func (t Table) entryKeysOf(k Key) (*entryKeys, error) {
	var columns []catalog.IndexColumn
	switch k.Kind {
	case UniqueKey:
		for _, u := range t.Def.Uniques {
			if uint32(u.ID) == k.ID {
				for _, id := range u.Columns {
					columns = append(columns, catalog.IndexColumn{ID: id})
				}
			}
		}
	case IndexKey:
		for _, ix := range t.Def.Indexes {
			if uint32(ix.ID) == k.ID {
				columns = ix.Columns
			}
		}
	case RefKey:
		for _, r := range t.Def.RefKeys {
			if uint32(r.ID) == k.ID {
				columns = []catalog.IndexColumn{{ID: r.Column}}
			}
		}
	case PrimaryKey:
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("the table %d has no unique constraint or index of the key %+v", t.Def.ID, k)
	}
	kt, err := keyTenant(t.Def, t.Tenant)
	if err != nil {
		return nil, err
	}
	e := &entryKeys{t: t, kt: kt, key: k, array: -1}
	for i, c := range columns {
		col, err := entryColumnOf(t.Def, c.ID, c.Descending)
		if err != nil {
			return nil, fmt.Errorf("the key %+v of the table %d: %w", k, t.Def.ID, err)
		}
		typ := col.typ
		if typ.Kind() == types.Array {
			e.array, typ = i, typ.Elem()
		}
		kind, ok := keyKinds[typ.ValueType().Kind()]
		if !ok {
			return nil, fmt.Errorf("the key %+v of the table %d has a column of the type %s, which a key does not hold", k, t.Def.ID, col.typ)
		}
		e.columns = append(e.columns, col)
		e.decode = append(e.decode, keyspace.EntryColumn{Kind: kind, Descending: c.Descending})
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
	if i == e.array {
		return e.columns[i].typ.Elem(), nil
	}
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
		desc := e.columns[i].desc
		if v.IsNull() {
			out[i] = keyspace.EntryNull(desc)
			continue
		}
		typ, _ := e.column(i)
		kv, err := keyValue(typ, v)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of the key %+v of the table %d: %w", i+1, e.key, e.t.Def.ID, err)
		}
		out[i] = keyspace.EntryOf(kv, desc)
	}
	return out, nil
}

func (e *entryKeys) span(vs []types.Value) (keyspace.Span, error) {
	values, err := e.values(vs)
	if err != nil {
		return keyspace.Span{}, err
	}
	if e.key.Kind == UniqueKey {
		return keyspace.UniqueEntryValuesSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values)
	}
	return keyspace.IndexEntryValuesSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values)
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
	desc := e.columns[len(vs)].desc
	if e.key.Kind == UniqueKey {
		return keyspace.UniqueEntryRangeSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values, desc, lo, hi)
	}
	return keyspace.IndexEntryRangeSpan(uint64(e.t.Def.ID), uint64(e.key.ID), e.kt, values, desc, lo, hi)
}

// rowKey returns the key of the row of the entry with the key key.
func (e *entryKeys) rowKey(key []byte) ([]byte, error) {
	decode := keyspace.DecodeIndexEntryKey
	if e.key.Kind == UniqueKey {
		decode = keyspace.DecodeUniqueEntryKey
	}
	_, _, kt, _, pk, err := decode(key, e.t.Def.HasTenant(), e.decode, e.pk)
	if err != nil {
		return nil, err
	}
	return keyspace.TableRowKey(uint64(e.t.Def.ID), kt, pk)
}

// repeats reports whether the ranges of r can hold two entries of one row:
// e is a multi-valued index, and r does not fix its Array column to one
// element.
func (e *entryKeys) repeats(r Range) bool {
	if e.array < 0 {
		return false
	}
	if e.array >= len(r.Columns) {
		return true
	}
	for _, vs := range r.Columns[e.array].Equal {
		if len(vs) <= 1 {
			return false
		}
	}
	return true
}

// scanEntries reads the rows of t in the ranges of r, a range of the
// entries of a unique constraint or of an index, as Scan does. It passes
// each entry through acct, as a turn of the loop over the entries, and
// holds the key of each row that it passed while the ranges can hold two
// entries of one row. The reads of the entries and of the rows have the
// source src.
func scanEntries(tx Txn, acct *account.Statement, t Table, r Range, src txn.Source, fn func(row Row, size int) (bool, error)) error {
	e, err := t.entryKeysOf(r.Key)
	if err != nil {
		return err
	}
	var seen map[string]struct{}
	held := acct.Scope()
	defer held.Release()
	if e.repeats(r) {
		seen = map[string]struct{}{}
	}
	return scanKeys(tx, acct, t, r, src, func(key, _ []byte) (bool, error) {
		if err := acct.Pass(len(key)); err != nil {
			return false, err
		}
		rowKey, err := e.rowKey(key)
		if err != nil {
			return false, err
		}
		if seen != nil {
			if _, ok := seen[string(rowKey)]; ok {
				return true, nil
			}
			if err := held.Hold(len(rowKey)); err != nil {
				return false, err
			}
			seen[string(rowKey)] = struct{}{}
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
	var seen map[string]struct{}
	held := acct.Scope()
	defer held.Release()
	if e.repeats(r) {
		seen = map[string]struct{}{}
	}
	return scanKeysReverse(tx, acct, t, r, src, func(key, _ []byte) (bool, error) {
		if err := acct.Pass(len(key)); err != nil {
			return false, err
		}
		rowKey, err := e.rowKey(key)
		if err != nil {
			return false, err
		}
		if seen != nil {
			if _, ok := seen[string(rowKey)]; ok {
				return true, nil
			}
			if err := held.Hold(len(rowKey)); err != nil {
				return false, err
			}
			seen[string(rowKey)] = struct{}{}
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
