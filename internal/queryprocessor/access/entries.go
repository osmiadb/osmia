package access

import (
	"bytes"
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The rows of a table decide the entries of its unique constraints. For each
// row, a unique constraint has an entry whose key holds the values of its
// columns in the row and the primary key of the row. The value of an entry is
// empty.
//
// The definition of the table lists the unique constraints: uniqueEntrySets
// builds one entrySet for each unique constraint of the definition. The writes
// of rows keep every set in step with the rows. For the change of a row, Apply
// removes each entry of the old row that the new row does not have, and writes
// each entry of the new row that the old row does not have. An entry that both
// rows have is not written, so a change that keeps the values of the columns
// of a unique constraint does not conflict with the reads of that constraint.
//
// Single-column secondary indexes and REF column keys use bitmap entries
// maintained in bitmap_write.go.
//
// The entries are writes of the transaction like any other key. When the
// definition of the table changed after the snapshot, the commit builds the
// rows and their entries again with the new definition (changes.go).

// defectEntryKeptOnUpdate is the defect of the test-only build that makes a
// change of a row keep the entries of the old row that the new row does not
// have.
const defectEntryKeptOnUpdate = "entry_kept_on_update"

// entrySet is the entries of one unique constraint of a table.
type entrySet struct {
	// what names the constraint in the errors, such as "the constraint _email_key".
	what string
	// key returns the key of the entry with the values values of the
	// columns, of a row of the tenant part kt whose primary key has the
	// values pk.
	key func(kt keyspace.Tenant, values []keyspace.EntryValue, pk []keyspace.Value) ([]byte, error)
	// columns are the columns of the entries, in the order of their key.
	columns []entryColumn
	// verify checks an entry that a statement wrote, after the statement
	// wrote the entries of every change that it passed to Apply. It is nil
	// for a set with nothing to check.
	verify func(tx Txn, acct *account.Statement, t Table, e writtenEntry) error
}

// entryColumn is a column of the entries of an entrySet.
type entryColumn struct {
	// pos is the position of the column in the columns of the table.
	pos int
	typ types.Type
}

// writtenEntry is an entry that a statement wrote: its key, the values of
// its columns, and the tenant part of its key.
type writtenEntry struct {
	key    []byte
	values []keyspace.EntryValue
	kt     keyspace.Tenant
}

// uniqueEntries returns the entries of the unique constraint u of the table
// def.
func uniqueEntries(def *catalog.Table, u catalog.Unique) (entrySet, error) {
	s := entrySet{
		what: "the constraint " + u.Name,
		key: func(kt keyspace.Tenant, values []keyspace.EntryValue, pk []keyspace.Value) ([]byte, error) {
			return keyspace.UniqueEntryKey(uint64(def.ID), uint64(u.ID), kt, values, pk)
		},
		verify: uniqueCheck(def, u),
	}
	for _, id := range u.Columns {
		col, err := entryColumnOf(def, id)
		if err != nil {
			return entrySet{}, fmt.Errorf("%s of the table %d: %w", s.what, def.ID, err)
		}
		s.columns = append(s.columns, col)
	}
	return s, nil
}

// entryColumnOf returns the column id of def as a column of entries.
func entryColumnOf(def *catalog.Table, id catalog.ColumnID) (entryColumn, error) {
	pos, found := def.ColumnIndex(id)
	if !found {
		return entryColumn{}, fmt.Errorf("the column ID %d is no column of the table", id)
	}
	return entryColumn{pos: pos, typ: def.Columns[pos].Type}, nil
}

// entryRow is a row as its entries hold it: the tenant part of their keys,
// the values of the primary key of the row, and the values of the row, one
// for each column of the table.
type entryRow struct {
	kt     keyspace.Tenant
	pk     []keyspace.Value
	values []types.Value
}

// entryRowOf returns the row of t with the values values as its entries
// hold it.
func entryRowOf(t Table, values []types.Value) (entryRow, error) {
	id, err := rowTenant(t.Def, t.Name, values)
	if err != nil {
		return entryRow{}, err
	}
	kt, err := keyTenant(t.Def, id)
	if err != nil {
		return entryRow{}, err
	}
	pkv, err := primaryKeyOf(t.Def, values)
	if err != nil {
		return entryRow{}, err
	}
	pk, err := keyValues(t.Def, pkv)
	if err != nil {
		return entryRow{}, err
	}
	return entryRow{kt: kt, pk: pk, values: values}, nil
}

// entries returns the entry of s for the row r. It passes the entry through
// acct, and counts its key in held, which holds the entries until the caller
// releases it. With a nil acct, it passes and counts nothing.
func (s entrySet) entries(r entryRow, acct, held *account.Statement) ([]writtenEntry, error) {
	values := make([]keyspace.EntryValue, len(s.columns))
	for i, c := range s.columns {
		v := r.values[c.pos]
		if v.IsNull() {
			values[i] = keyspace.EntryNull(false)
			continue
		}
		kv, err := keyValue(c.typ, v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.what, err)
		}
		values[i] = keyspace.EntryOf(kv, false)
	}
	key, err := s.key(r.kt, values, r.pk)
	if err != nil {
		return nil, err
	}
	if acct != nil {
		if err := acct.Pass(len(key)); err != nil {
			return nil, err
		}
		if err := held.Hold(len(key)); err != nil {
			return nil, err
		}
	}
	return []writtenEntry{{key: key, values: values, kt: r.kt}}, nil
}

// entryChange is what the change of one row does to the entries of one
// set: the entries of the old row that the new row does not have, and the
// entries of the new row that the old row does not have, each in the order
// of their keys.
type entryChange struct {
	gone, added []writtenEntry
}

// entryChanges returns what the change c of a row of t does to each set of
// sets, in the order of sets. It passes each entry through acct, and counts
// the entries of both rows in held.
func entryChanges(t Table, sets []entrySet, c Change, acct, held *account.Statement) ([]entryChange, error) {
	old, err := changedRow(t, c.Old)
	if err != nil {
		return nil, err
	}
	next, err := changedRow(t, c.New)
	if err != nil {
		return nil, err
	}
	out := make([]entryChange, len(sets))
	for i, s := range sets {
		before, err := s.entriesOf(old, acct, held)
		if err != nil {
			return nil, err
		}
		after, err := s.entriesOf(next, acct, held)
		if err != nil {
			return nil, err
		}
		out[i] = entryChange{gone: without(before, after), added: without(after, before)}
	}
	return out, nil
}

// changedRow returns the row r of t, a row of a change, as its entries hold
// it, or nil when r is nil.
func changedRow(t Table, r *Row) (*entryRow, error) {
	if r == nil {
		return nil, nil
	}
	er, err := entryRowOf(t, r.Values)
	if err != nil {
		return nil, err
	}
	return &er, nil
}

// entriesOf returns the entries of s for the row r, as entries does, or
// none when r is nil.
func (s entrySet) entriesOf(r *entryRow, acct, held *account.Statement) ([]writtenEntry, error) {
	if r == nil {
		return nil, nil
	}
	return s.entries(*r, acct, held)
}

// without returns the entries of a that b does not have. Both are in the
// order of their keys, each once.
func without(a, b []writtenEntry) []writtenEntry {
	var out []writtenEntry
	j := 0
	for _, e := range a {
		for j < len(b) && bytes.Compare(b[j].key, e.key) < 0 {
			j++
		}
		if j < len(b) && bytes.Equal(b[j].key, e.key) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// removeEntries removes the entries of the unique constraints of the table
// of cw that the change c takes from its row.
func (cw *changeWriter) removeEntries(c Change) error {
	if len(cw.sets) == 0 || c.Old == nil || c.New != nil && cw.keepOnUpdate {
		return nil
	}
	held := cw.scope()
	defer held.release()
	changes, err := entryChanges(*cw.t, cw.sets, c, cw.acct, held.acct)
	if err != nil {
		return err
	}
	for _, ch := range changes {
		for _, e := range ch.gone {
			cw.w.Delete(e.key)
			if err := cw.pass(len(e.key)); err != nil {
				return err
			}
		}
	}
	return nil
}

// addEntries writes the entries of the unique constraints of the table of
// cw that the change c gives to its row, and appends to written the entries
// of the sets with a check, for verifyEntries. It fails with INVALID_VALUE
// when the key of an entry is larger than keyMaxBytes. which says which row
// it is, for the error.
func (cw *changeWriter) addEntries(c Change, which string, written [][]writtenEntry) error {
	if len(cw.sets) == 0 || c.New == nil {
		return nil
	}
	held := cw.scope()
	defer held.release()
	changes, err := entryChanges(*cw.t, cw.sets, c, cw.acct, held.acct)
	if err != nil {
		return err
	}
	for i, ch := range changes {
		for _, e := range ch.added {
			if err := cw.sets[i].checkSize(*cw.t, e, which); err != nil {
				return err
			}
			cw.w.Put(e.key, nil)
			if err := cw.pass(len(e.key)); err != nil {
				return err
			}
			if cw.sets[i].verify != nil && cw.acct != nil {
				if err := cw.acct.Hold(len(e.key)); err != nil {
					return err
				}
				written[i] = append(written[i], e)
			}
		}
	}
	return nil
}

// heldScope is the account of a scope that holds the entries of a change
// until release, or no account for a changeWriter without one.
type heldScope struct{ acct *account.Statement }

// scope returns the scope of the entries of one change.
func (cw *changeWriter) scope() heldScope {
	if cw.acct == nil {
		return heldScope{}
	}
	return heldScope{acct: cw.acct.Scope()}
}

func (h heldScope) release() {
	if h.acct != nil {
		h.acct.Release()
	}
}

// checkSize fails with INVALID_VALUE when the key of the entry e of s, an
// entry of a row of t, is larger than keyMaxBytes. which says which row it
// is, for the error.
func (s entrySet) checkSize(t Table, e writtenEntry, which string) error {
	if len(e.key) <= keyMaxBytes {
		return nil
	}
	//msgcheck:allow the message holds the names of an index or a constraint and of a table, and sizes, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("%s of the table %s has an entry of %d bytes for %s, more than the limit of %d bytes of a key", s.what, t.Name, len(e.key), which, keyMaxBytes))
}

// verifyEntries checks the entries written, with the sets that they are of,
// by the checks of their sets.
func verifyEntries(tx Txn, acct *account.Statement, t Table, sets []entrySet, written [][]writtenEntry) error {
	for i, entries := range written {
		for _, e := range entries {
			if err := sets[i].verify(tx, acct, t, e); err != nil {
				return err
			}
		}
	}
	return nil
}

// UniqueKeys returns the keys of the entries of the unique constraints of t
// for the row with the values values, one for each column of t, in the order
// of the unique constraints of the definition.
func (t Table) UniqueKeys(values []types.Value) ([][]byte, error) {
	sets, err := uniqueEntrySets(t.Def)
	if err != nil {
		return nil, err
	}
	if len(sets) == 0 {
		return nil, nil
	}
	r, err := entryRowOf(t, values)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, s := range sets {
		entries, err := s.entries(r, nil, nil)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			out = append(out, e.key)
		}
	}
	return out, nil
}

// rowName returns the name of the row n of of, counted from 0, for the
// errors, such as "the row 2 of VALUES".
func rowName(n int, of string) string { return "the row " + strconv.Itoa(n+1) + " of " + of }
