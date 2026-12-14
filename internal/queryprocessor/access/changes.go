package access

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A change of a row gives all the writes of the row: the delete of its old
// key and the put of the row, the entries of the unique constraints, the
// row ID map in a table with row IDs, and, in a table with single-column
// bitmap indexes, the bits of the forward chunks and the reverse entries. changeWriter is the one
// place that turns changes into those writes. A statement writes its
// changes through it, after the checks that read, and the commit of a
// transaction whose catalog changed after its snapshot builds the writes of
// a table again through it with the new definition, from the change of each
// row from before the transaction to its last write (rebuild.go).
//
// The writes of a change touch only what the change changes: an entry that
// the old and the new row both have is not written, and a bit of a value
// that an UPDATE keeps is not edited, so the change does not conflict with
// the reads of what it keeps.

// rowWriter takes the writes of the changes of rows: the transaction of a
// statement, or the writes that a commit builds again.
type rowWriter interface {
	Put(key, value []byte)
	Delete(key []byte)
	PutRow(key, value []byte, rows txn.Rows)
	DeleteRow(key []byte, rows txn.Rows)
}

// bitmapWriter edits the bits of the forward chunks of the single-column
// bitmap indexes.
type bitmapWriter interface {
	SetBitmapBit(chunkKey []byte, offset uint16) error
	ClearBitmapBit(chunkKey []byte, offset uint16) error
}

// rows is a table as a transaction keeps it with each write of a row: the
// table whose definition encoded the key and the value of the row, and the
// key of the row that the write replaces, as txn.Rows says.
type rows struct {
	t    *Table
	from []byte
}

var _ txn.Rows = (*rows)(nil)

// Def returns the definition of the table that encoded the row.
func (r *rows) Def() *catalog.Table { return r.t.Def }

// From returns the key of the row that the write replaces, or nil.
func (r *rows) From() []byte { return r.from }

// changeWriter turns the changes of rows of the table t into writes to w.
type changeWriter struct {
	w rowWriter
	// ids reports whether the rows of t have row IDs.
	ids bool
	// bm edits the bitmaps, and specs are the bitmap indexes of t. bm is
	// nil when t has no bitmap index.
	bm    bitmapWriter
	specs []bitmapIndexSpec
	t     *Table
	// sets are the entries of the unique constraints of t.
	sets []entrySet
	// acct is the account of the statement, which counts each write, or
	// nil for a commit that builds the writes again.
	acct *account.Statement
	// keepOnUpdate is the defect defectEntryKeptOnUpdate.
	keepOnUpdate bool
}

// newChangeWriter returns the changeWriter of the changes of t to w, with
// the account acct, or nil. w edits the bitmaps when t has bitmap indexes.
func newChangeWriter(w rowWriter, acct *account.Statement, t *Table, sets []entrySet) (*changeWriter, error) {
	cw := &changeWriter{w: w, ids: catalog.HasRowIDs(t.Def), t: t, sets: sets, acct: acct, keepOnUpdate: testport.Enabled && testport.Defect(defectEntryKeptOnUpdate)}
	if !catalog.HasBitmapIndexes(t.Def) {
		return cw, nil
	}
	bm, ok := w.(bitmapWriter)
	if !ok {
		return nil, fmt.Errorf("write to bitmap-indexed table %d: transaction does not implement BitmapTxn", t.Def.ID)
	}
	specs, err := bitmapIndexSpecs(t.Def)
	if err != nil {
		return nil, err
	}
	cw.bm, cw.specs = bm, specs
	return cw, nil
}

// pass passes a write of size bytes through the account, when there is one.
func (cw *changeWriter) pass(size int) error {
	if cw.acct == nil {
		return nil
	}
	return cw.acct.Pass(size)
}

// rowsOf returns the table of the writes of the change c: its put replaces
// the old row of c, or no row for an insert.
func (cw *changeWriter) rowsOf(c Change) *rows {
	r := &rows{t: cw.t}
	if c.Old != nil {
		r.from = c.Old.key
	}
	return r
}

// preparedChange is what the writes of the row IDs and the bitmaps of one
// change need: the tenant part of the keys of the old and of the new row,
// the primary key of the new row, the encoded values of the indexed columns
// of both rows, and whether the rows have one tenant and one row ID.
type preparedChange struct {
	oldKt   keyspace.Tenant
	newKt   keyspace.Tenant
	newPK   []byte
	oldEnc  []bitmapEncodedValue
	newEnc  []bitmapEncodedValue
	sameTen bool
}

// prepare returns the prepared change of each change, which a table without
// row IDs does not need.
func (cw *changeWriter) prepare(changes []Change) ([]preparedChange, error) {
	prep := make([]preparedChange, len(changes))
	if !cw.ids {
		return prep, nil
	}
	for i, ch := range changes {
		var pc preparedChange
		if ch.Old != nil {
			if ch.Old.rowID == 0 {
				return nil, fmt.Errorf("change a row of the table %d, which has row IDs: the old row has no row ID", cw.t.Def.ID)
			}
			kt, _, err := rowKeyTenantAndPK(cw.t.Def, ch.Old)
			if err != nil {
				return nil, err
			}
			pc.oldKt = kt
			if pc.oldEnc, err = cw.encode(ch.Old); err != nil {
				return nil, err
			}
		}
		if ch.New != nil {
			kt, pkBytes, err := rowKeyTenantAndPK(cw.t.Def, ch.New)
			if err != nil {
				return nil, err
			}
			pc.newKt, pc.newPK = kt, pkBytes
			if pc.newEnc, err = cw.encode(ch.New); err != nil {
				return nil, err
			}
		}
		pc.sameTen = ch.Old != nil && ch.New != nil && pc.oldKt == pc.newKt
		prep[i] = pc
	}
	return prep, nil
}

// encode returns the encoded value of each bitmap index of the row r.
func (cw *changeWriter) encode(r *Row) ([]bitmapEncodedValue, error) {
	out := make([]bitmapEncodedValue, len(cw.specs))
	for j, spec := range cw.specs {
		var err error
		if out[j], err = spec.encode(r.Values); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// remove writes what the change c takes from its old row: the delete of the
// key that c removes, the entries of the unique constraints that the new
// row does not have, and in a table with row IDs the row ID map, the bits,
// and the reverse entries of the old row that c changes.
func (cw *changeWriter) remove(c Change, pc preparedChange) error {
	if removed, _, _ := writes(c); removed != nil {
		cw.w.DeleteRow(removed.key, &rows{t: cw.t, from: removed.key})
		if err := cw.pass(len(removed.key)); err != nil {
			return err
		}
	}
	if err := cw.removeEntries(c); err != nil {
		return err
	}
	if !cw.ids || c.Old == nil {
		return nil
	}
	tableID := uint64(cw.t.Def.ID)
	oldID := c.Old.rowID
	chunkID := keyspace.BitmapChunkID(oldID)
	offset := keyspace.BitmapChunkOffset(oldID)
	if c.New == nil || !pc.sameTen {
		mapKey, err := keyspace.RowIdMapKey(tableID, pc.oldKt, oldID)
		if err != nil {
			return err
		}
		cw.w.Delete(mapKey)
		if err := cw.pass(len(mapKey)); err != nil {
			return err
		}
		for j, spec := range cw.specs {
			revKey, err := keyspace.BitmapReverseKey(tableID, spec.id, pc.oldKt, oldID)
			if err != nil {
				return err
			}
			cw.w.Delete(revKey)
			if err := cw.pass(len(revKey)); err != nil {
				return err
			}
			if c.New != nil && cw.keepOnUpdate {
				continue
			}
			if err := cw.editBits(spec, pc.oldKt, pc.oldEnc[j].fwdVals, chunkID, offset, false, ""); err != nil {
				return err
			}
		}
		return nil
	}
	// An UPDATE in one tenant clears the bits of the values that it changes.
	if cw.keepOnUpdate {
		return nil
	}
	for j, spec := range cw.specs {
		if bytes.Equal(pc.oldEnc[j].revVal, pc.newEnc[j].revVal) {
			continue
		}
		if err := cw.editBits(spec, pc.oldKt, diffSortedBytes(pc.oldEnc[j].fwdVals, pc.newEnc[j].fwdVals), chunkID, offset, false, ""); err != nil {
			return err
		}
	}
	return nil
}

// add writes what the change c gives its new row, whose row ID is set in a
// table with row IDs: the put of the row, and in a table with row IDs the
// row ID map of an inserted or a moved row, and the bits and the reverse
// entries of the values that c changes, and the entries of the unique
// constraints that the old row does not have, which it appends to written
// for the checks of their sets. which says which row it is, for the errors.
func (cw *changeWriter) add(c Change, pc preparedChange, which string, written [][]writtenEntry) error {
	_, put, _ := writes(c)
	value := put.value
	if cw.ids {
		value = prependRowID(put.value, put.rowID)
	}
	cw.w.PutRow(put.key, value, cw.rowsOf(c))
	if err := cw.pass(len(put.key) + len(value)); err != nil {
		return err
	}
	if cw.ids {
		if err := cw.addRowID(c, pc, put.rowID, which); err != nil {
			return err
		}
	}
	return cw.addEntries(c, which, written)
}

// addRowID writes the row ID map, the bits, and the reverse entries that
// the change c gives its new row with the row ID rowID.
func (cw *changeWriter) addRowID(c Change, pc preparedChange, rowID uint64, which string) error {
	tableID := uint64(cw.t.Def.ID)
	// The row ID map changes for an INSERT, a move to another tenant, and
	// a change of the primary key. An UPDATE that keeps the key keeps it.
	if c.Old == nil || !pc.sameTen || c.moves() {
		mapKey, err := keyspace.RowIdMapKey(tableID, pc.newKt, rowID)
		if err != nil {
			return err
		}
		cw.w.Put(mapKey, bytes.Clone(pc.newPK))
		if err := cw.pass(len(mapKey) + len(pc.newPK)); err != nil {
			return err
		}
	}
	chunkID := keyspace.BitmapChunkID(rowID)
	offset := keyspace.BitmapChunkOffset(rowID)
	for j, spec := range cw.specs {
		var toSet [][]byte
		writeRev := false
		if c.Old == nil || !pc.sameTen {
			toSet, writeRev = pc.newEnc[j].fwdVals, true
		} else if !bytes.Equal(pc.oldEnc[j].revVal, pc.newEnc[j].revVal) {
			toSet, writeRev = diffSortedBytes(pc.newEnc[j].fwdVals, pc.oldEnc[j].fwdVals), true
		}
		if err := cw.editBits(spec, pc.newKt, toSet, chunkID, offset, true, which); err != nil {
			return err
		}
		if writeRev {
			revKey, err := keyspace.BitmapReverseKey(tableID, spec.id, pc.newKt, rowID)
			if err != nil {
				return err
			}
			cw.w.Put(revKey, pc.newEnc[j].revVal)
			if err := cw.pass(len(revKey) + len(pc.newEnc[j].revVal)); err != nil {
				return err
			}
		}
	}
	return nil
}

// editBits sets or clears the bit at offset in the forward chunk chunkID of
// each encoded value of vals of the index spec, of the tenant part kt. A
// set checks the size of the key of the chunk; which says which row it is,
// for the error.
func (cw *changeWriter) editBits(spec bitmapIndexSpec, kt keyspace.Tenant, vals [][]byte, chunkID uint64, offset uint16, set bool, which string) error {
	tableID := uint64(cw.t.Def.ID)
	for _, encVal := range vals {
		fwdKey, err := keyspace.BitmapForwardKeyEncoded(tableID, spec.id, kt, encVal, chunkID)
		if err != nil {
			return err
		}
		if set {
			if err := checkBitmapKeySize(*cw.t, spec.what, fwdKey, which); err != nil {
				return err
			}
			err = cw.bm.SetBitmapBit(fwdKey, offset)
		} else {
			err = cw.bm.ClearBitmapBit(fwdKey, offset)
		}
		if err != nil {
			return err
		}
		if err := cw.pass(len(fwdKey)); err != nil {
			return err
		}
	}
	return nil
}

// apply writes the changes as Apply does, with the sets of entries sets of
// the definition of t, in two steps. It first writes what each change takes
// from its old row. Then, for each change in the order of changes, it
// checks that no other row has the primary key of a row that the change
// inserts or moves, gives the row of a table with row IDs its row ID, and
// writes what the change gives its new row. Last, it checks the entries
// that it wrote by the checks of their sets.
func apply(tx Txn, acct *account.Statement, t *Table, of string, sets []entrySet, changes []Change) error {
	cw, err := newChangeWriter(tx, acct, t, sets)
	if err != nil {
		return err
	}
	prep, err := cw.prepare(changes)
	if err != nil {
		return err
	}
	for i, c := range changes {
		if err := cw.remove(c, prep[i]); err != nil {
			return err
		}
	}
	written := make([][]writtenEntry, len(sets))
	for i, c := range changes {
		_, put, free := writes(c)
		if put == nil {
			continue
		}
		which := rowName(c.N, of)
		if free {
			_, found, err := tx.Get(keyOf(*t, catalog.Key{Kind: catalog.PrimaryKeyKind}), put.key)
			if err != nil {
				return err
			}
			if found {
				return duplicateKey(*t, which)
			}
		}
		if cw.ids {
			if err := takeRowID(tx, t, c, prep[i], put); err != nil {
				return err
			}
		}
		if err := cw.add(c, prep[i], which, written); err != nil {
			return err
		}
	}
	return verifyEntries(tx, acct, *t, sets, written)
}

// takeRowID gives put, the new row of the change c of a row of the table
// t, which has row IDs, its row ID: the row ID of the old row for an
// UPDATE in one tenant, and a new one from tx for an INSERT or a move to
// another tenant.
func takeRowID(tx Txn, t *Table, c Change, pc preparedChange, put *Row) error {
	if c.Old != nil && pc.sameTen {
		put.rowID = c.Old.rowID
		return nil
	}
	btx, ok := tx.(RowIDTxn)
	if !ok {
		return fmt.Errorf("write to the table %d, which has row IDs: the transaction does not implement RowIDTxn", t.Def.ID)
	}
	rowID, err := btx.TakeRowID(t.Def.ID, pc.newKt)
	if err != nil {
		return err
	}
	put.rowID = rowID
	return nil
}
