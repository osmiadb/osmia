package rowwrite

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
// maintained in codec/bitmap_spec.go.
//
// The entries are writes of the transaction like any other key. When the
// definition of the table changed after the snapshot, the commit builds the
// rows and their entries again with the new definition (rebuild.go).

// entrySet is the entries of one unique constraint of a table.
type entrySet struct {
	// stage is the online schema transition stage of the unique constraint.
	stage catalog.SchemaStage
	// what names the constraint in the errors, such as "the constraint _email_key".
	what dberr.Msg
	// key returns the key of the entry with the values values of the
	// columns, of a row of the tenant part kt whose primary key has the
	// values pk.
	key func(kt keyspace.Tenant, values []tablekey.EntryValue, pk []tablekey.Value) ([]byte, error)
	// columns are the columns of the entries, in the order of their key.
	columns []codec.EntryColumn
	// verify checks an entry that a statement wrote, after the statement
	// wrote the entries of every change that it passed to Apply. It is nil
	// for a set with nothing to check, including StageDeleteOnly constraints.
	verify func(tx TableWriter, acct *account.Statement, t codec.Table, e writtenEntry) error
}

// writtenEntry is an entry that a statement wrote: its key, the values of
// its columns, and the tenant part of its key.
type writtenEntry struct {
	key    []byte
	values []tablekey.EntryValue
	kt     keyspace.Tenant
}

// uniqueEntries returns the entries of the unique constraint u of the table
// def.
func uniqueEntries(def *catalog.Table, u catalog.Unique) (entrySet, error) {
	s := entrySet{
		stage: u.Stage,
		what:  dberr.Sprintf("the constraint %s", dberr.IdentOf(u)),
		key: func(kt keyspace.Tenant, values []tablekey.EntryValue, pk []tablekey.Value) ([]byte, error) {
			return tablekey.UniqueEntryKey(def.ID, u.ID, kt, values, pk)
		},
	}
	if u.Stage != catalog.StageDeleteOnly {
		s.verify = uniqueCheck(def, u)
	}
	for _, id := range u.Columns {
		col, err := codec.EntryColumnOf(def, id)
		if err != nil {
			return entrySet{}, fmt.Errorf("%s of the table %d: %w", s.what, def.ID, err)
		}
		s.columns = append(s.columns, col)
	}
	return s, nil
}

// entries returns the entry of s for the row r. It passes the entry through
// acct, and counts its key in held, which holds the entries until the caller
// releases it. With a nil acct, it passes and counts nothing.
func (s entrySet) entries(r codec.EntryRow, acct, held *account.Statement) ([]writtenEntry, error) {
	values := make([]tablekey.EntryValue, len(s.columns))
	for i, c := range s.columns {
		v := r.Values[c.Pos]
		if v.IsNull() {
			values[i] = tablekey.EntryNull(false)
			continue
		}
		kv, err := codec.KeyValue(c.Typ, v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", s.what, err)
		}
		values[i] = tablekey.EntryOf(kv, false)
	}
	key, err := s.key(r.Kt, values, r.PK)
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
	return []writtenEntry{{key: key, values: values, kt: r.Kt}}, nil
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
func entryChanges(t codec.Table, sets []entrySet, c Change, acct, held *account.Statement) ([]entryChange, error) {
	var oldRow opt.Val[codec.Row]
	if oldKV, ok := c.Old.Get(); ok {
		oldRow = opt.Some(oldKV.Row())
	}
	var newRow opt.Val[codec.Row]
	if next, ok := c.New.Get(); ok {
		newRow = opt.Some(next.row)
	}
	return entryChangesRows(t, sets, oldRow, newRow, acct, held)
}

func entryChangesRows(t codec.Table, sets []entrySet, oldRow, newRow opt.Val[codec.Row], acct, held *account.Statement) ([]entryChange, error) {
	old, err := changedRow(t, oldRow)
	if err != nil {
		return nil, err
	}
	next, err := changedRow(t, newRow)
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
// it, or None when r is None.
func changedRow(t codec.Table, r opt.Val[codec.Row]) (opt.Val[codec.EntryRow], error) {
	row, ok := r.Get()
	if !ok {
		return opt.None[codec.EntryRow](), nil
	}
	er, err := codec.EntryRowOf(t, row.Values)
	if err != nil {
		return opt.None[codec.EntryRow](), err
	}
	return opt.Some(er), nil
}

// entriesOf returns the entries of s for the row r, as entries does, or
// none when r is None.
func (s entrySet) entriesOf(r opt.Val[codec.EntryRow], acct, held *account.Statement) ([]writtenEntry, error) {
	er, ok := r.Get()
	if !ok {
		return nil, nil
	}
	return s.entries(er, acct, held)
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
	if len(cw.sets) == 0 || !c.Old.IsSome() || c.New.IsSome() && cw.keepOnUpdate {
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
			// Skip keys exceeding KeyMaxBytes because no committed unique
			// entry can exceed that limit (for example, a row written before
			// the constraint existed or while StageDeleteOnly was active).
			if len(e.key) > codec.KeyMaxBytes {
				continue
			}
			if err := cw.w.Delete(e.key); err != nil {
				return err
			}
			if err := cw.pass(len(e.key)); err != nil {
				return err
			}
		}
	}
	return nil
}

// addEntries writes the entries of ec, which a change gives to its row in
// the sets of the table of cw, and appends to written the entries of the
// sets with a check, for verifyEntries, when written is not nil.
func (cw *changeWriter) addEntries(ec []entryChange, written [][]writtenEntry) error {
	for i, ch := range ec {
		if cw.sets[i].stage == catalog.StageDeleteOnly {
			continue
		}
		for _, e := range ch.added {
			if err := cw.w.Put(e.key, nil); err != nil {
				return err
			}
			if err := cw.pass(len(e.key)); err != nil {
				return err
			}
			if written != nil && cw.sets[i].verify != nil && cw.acct != nil {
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
// entry of a row of t, is larger than codec.KeyMaxBytes. which says which row it
// is, for the error.
func (s entrySet) checkSize(t codec.Table, e writtenEntry, which dberr.Msg) error {
	if len(e.key) <= codec.KeyMaxBytes {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s of the table %s has an entry of %d bytes for %s, more than the limit of %d bytes of a key", s.what, t.NameIdent, len(e.key), which, codec.KeyMaxBytes))
}

// verifyEntries checks the entries written, with the sets that they are of,
// by the checks of their sets.
func verifyEntries(tx TableWriter, acct *account.Statement, t codec.Table, sets []entrySet, written [][]writtenEntry) error {
	for i, entries := range written {
		for _, e := range entries {
			if err := sets[i].verify(tx, acct, t, e); err != nil {
				return err
			}
		}
	}
	return nil
}

func uniqueEntrySets(def *catalog.Table) ([]entrySet, error) {
	if len(def.Uniques) == 0 {
		return nil, nil
	}
	sets := make([]entrySet, 0, len(def.Uniques))
	for _, u := range def.Uniques {
		s, err := uniqueEntries(def, u)
		if err != nil {
			return nil, err
		}
		sets = append(sets, s)
	}
	return sets, nil
}
