package access

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Builder builds the writes of a transaction again with the definitions of
// a newer catalog, for txn.Tx.BuildAgain. Default returns the value of the
// DEFAULT of the column c of the table def, at the transaction time of the
// transaction, or NULL when c has no DEFAULT: the value of a column that
// the definition of the commit added, in a row that the transaction
// inserted, as an INSERT after the change of the definition writes it.
//
// A row of the commit is the last write of the transaction to its key,
// decoded with the definition of the commit: a field of a column that the
// definition does not have is skipped, a field of a Struct takes the field
// with the same ID, and a column that the definition added has the value of
// the rows that were there when it was added. A row that the transaction
// inserted has the DEFAULT of such a column instead. The row before the
// transaction at the key, which the change removes, decodes the same way.
type Builder struct {
	Default func(def *catalog.Table, c catalog.Column) (types.Value, error)
}

var _ txn.Builder = Builder{}

// rebuiltRow is the writer of the rows that Rows builds again: the row
// that a write was in a change, or the error of a defect of the caller.
const rebuiltRow = "a row that the transaction wrote"

// Rows writes the changes of the rows of the table of r to w, built with
// the definition def, through the changeWriter of the table, as txn.Builder
// says. The change of a row is from the row before the transaction at the
// key of its origin to its last write: the row of an UPDATE pairs with the
// row that it changed, also after it moved it to another key, and keeps its
// row ID. A row before the transaction that no write took is removed, and
// a row that the transaction inserted is added. It fails with
// txn.ErrNewRule when def has a link that points to the table that the
// definition of r does not have, and a change takes the key of a row away:
// the commit checks the link only with a read.
func (b Builder) Rows(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
	rw, ok := r.(*rows)
	if !ok {
		return fmt.Errorf("build the rows of the table %d again: the rows are of the type %T, which package access does not build", def.ID, r)
	}
	old := rw.t.Def
	t := Table{Def: def, Name: rw.t.Name, Tenant: rw.t.Tenant}.Prepare()
	removed := map[string]*Row{}
	for _, ch := range changes {
		value, found, err := before(ch.Key)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		values, rowID, err := t.DecodeRowWithID(ch.Key, value)
		if err != nil {
			return err
		}
		removed[string(ch.Key)] = &Row{Values: values, key: ch.Key, rowID: rowID}
	}
	var out []Change
	for _, ch := range changes {
		if ch.Deleted {
			if _, had := removed[string(ch.Key)]; !had {
				// The transaction inserted the row and removed it. The
				// delete of its key stays a write.
				w.DeleteRow(ch.Key, &rows{t: &t, from: ch.Origin})
			}
			continue
		}
		next, err := b.row(&t, old, ch)
		if err != nil {
			return err
		}
		c := Change{New: next, N: -1}
		if prev, ok := removed[string(ch.Origin)]; ok && ch.Origin != nil && (!HasBitmapIndexes(def) || prev.rowID == next.rowID) {
			c.Old = prev
			delete(removed, string(ch.Origin))
		}
		out = append(out, c)
	}
	for _, ch := range changes {
		if prev, ok := removed[string(ch.Key)]; ok {
			out = append(out, Change{Old: prev, N: -1})
		}
	}
	if slices.ContainsFunc(out, Change.moves) && addsLink(old, def) {
		return txn.ErrNewRule
	}
	sets, err := uniqueEntrySets(def)
	if err != nil {
		return err
	}
	cw, err := newChangeWriter(w, nil, &t, sets)
	if err != nil {
		return err
	}
	prep, err := cw.prepare(out)
	if err != nil {
		return err
	}
	for i, c := range out {
		if err := cw.remove(c, prep[i]); err != nil {
			return err
		}
	}
	written := make([][]writtenEntry, len(sets))
	for i, c := range out {
		if c.New == nil {
			continue
		}
		if err := cw.add(c, prep[i], rebuiltRow, written); err != nil {
			return err
		}
	}
	return nil
}

// row returns the row of the put ch, which the definition old encoded, for
// the table t with the definition of the commit. A row that the transaction
// inserted has the DEFAULT of each column that old does not have. The row
// keeps its row ID when t has bitmap indexes.
func (b Builder) row(t *Table, old *catalog.Table, ch txn.RowChange) (*Row, error) {
	values, rowID, err := t.DecodeRowWithID(ch.Key, ch.Value)
	if err != nil {
		return nil, err
	}
	if ch.Origin == nil {
		if err := b.defaults(t.Def, old, values); err != nil {
			return nil, err
		}
	}
	next, err := Encode(*t, values)
	if err != nil {
		return nil, err
	}
	if HasBitmapIndexes(t.Def) {
		if rowID == 0 {
			return nil, fmt.Errorf("build a row of the table %d again: the table has bitmap indexes, and the row has no row ID", t.Def.ID)
		}
		next.rowID = rowID
	}
	return &next, nil
}

// defaults sets in values, a row of def, the DEFAULT of each column of def
// that old does not have.
func (b Builder) defaults(def, old *catalog.Table, values []types.Value) error {
	for pos, c := range def.Columns {
		if _, had := old.ColumnIndex(c.ID); had {
			continue
		}
		v, err := b.Default(def, c)
		if err != nil {
			return err
		}
		values[pos] = v
	}
	return nil
}

// Truncation fails with txn.ErrNewRule when def has a link that points to
// the table that old, the definition whose links a TRUNCATE TABLE checked,
// does not have: the commit checks the link only with a read.
func (Builder) Truncation(old, def *catalog.Table) error {
	if addsLink(old, def) {
		return txn.ErrNewRule
	}
	return nil
}

// addsLink reports whether def has a link that points to the table that old
// does not have.
func addsLink(old, def *catalog.Table) bool {
	for _, l := range def.IncomingLinks {
		if !slices.ContainsFunc(old.IncomingLinks, func(o catalog.IncomingLink) bool { return o.Table == l.Table && o.Column == l.Column }) {
			return true
		}
	}
	for _, l := range def.IncomingTableLinks {
		if !slices.ContainsFunc(old.IncomingTableLinks, func(o catalog.IncomingTableLink) bool { return o.Table == l.Table && o.Link == l.Link }) {
			return true
		}
	}
	return false
}

// Append returns the canonical value of a row that the transaction appended
// to the Append-Only table old, built again for def: the value decoded with
// def, as a row of Rows is, with the DEFAULT of each column that old does
// not have, which the row of an INSERT has. name is the name of the table
// with its namespace. It fails as EncodeAppend fails for a value that does
// not fit def.
func (b Builder) Append(old, def *catalog.Table, name string, value []byte) ([]byte, error) {
	values, err := canonicalValues(def, value)
	if err != nil {
		return nil, err
	}
	if err := b.defaults(def, old, values); err != nil {
		return nil, err
	}
	t := Table{Def: def, Name: name}
	if err := checkValues(t, values); err != nil {
		return nil, err
	}
	return canonicalValue(def, values), nil
}

// canonicalValues returns the values of the columns of the Append-Only table
// def in the canonical value value of a row, one for each column of def in
// the order of its columns: NULL for a column that value has no field of.
// It skips the field of a column that def does not have.
func canonicalValues(def *catalog.Table, value []byte) ([]types.Value, error) {
	values := make([]types.Value, len(def.Columns))
	for i := range values {
		values[i] = types.Null()
	}
	var last uint64
	for rest := value; len(rest) > 0; {
		id, n := uvarint(rest)
		if n == 0 || id <= last {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: a column ID is not a varint in its shortest form, or is not after the one before it", def.ID)
		}
		last = id
		rest = rest[n:]
		header, h := uvarint(rest)
		if h == 0 || header == 0 || header-1 > uint64(len(rest)-h) {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the field of the column ID %d has no valid header", def.ID, id)
		}
		payload := rest[h : h+int(header-1)]
		rest = rest[h+int(header-1):]
		pos, found := def.ColumnIndex(catalog.ColumnID(id))
		if !found {
			continue
		}
		v, err := decodeField(def.Columns[pos], false, payload)
		if err != nil {
			return nil, fmt.Errorf("decode a row of the Append-Only table %d: the column %q: %w", def.ID, def.Columns[pos].Name, err)
		}
		values[pos] = v
	}
	return values, nil
}

// canonicalValue returns the canonical value of the row values of the
// Append-Only table def: the field of each value that is not NULL, in the
// order of the column IDs.
func canonicalValue(def *catalog.Table, values []types.Value) []byte {
	var value []byte
	for _, at := range newRowDecoder(def).byID {
		if v := values[at.pos]; !v.IsNull() {
			value = appendField(value, def.Columns[at.pos], v)
		}
	}
	return value
}

// Counter reports whether the table def keeps the counter at key: a counter
// of an AUTO_INCREMENT column that def has, or the counter of the row IDs of
// a table with bitmap indexes. It keeps every other counter.
func (Builder) Counter(def *catalog.Table, key []byte) (bool, error) {
	kind, _, _ := keyspace.GroupID(key)
	switch kind {
	case keys.RowIdCounter:
		return HasBitmapIndexes(def), nil
	case keys.AutoIncrement:
		_, col, _, err := keyspace.DecodeAutoIncrementKey(key, def.HasTenant())
		if err != nil {
			return false, err
		}
		pos, found := def.ColumnIndex(catalog.ColumnID(col))
		return found && def.Columns[pos].AutoIncrement, nil
	}
	return true, nil
}
