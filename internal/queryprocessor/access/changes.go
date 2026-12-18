package access

import (
	"bytes"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
	cw := &changeWriter{w: w, ids: catalog.HasRowIDs(t.Def), t: t, sets: sets, acct: acct, keepOnUpdate: defectOn(defectEntryKeptOnUpdate)}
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
	tableID := cw.t.Def.ID
	oldID := c.Old.rowID
	chunkID := tablekey.BitmapChunkID(ids.RowID(oldID))
	offset := tablekey.BitmapChunkOffset(ids.RowID(oldID))
	if c.New == nil || !pc.sameTen {
		mapKey, err := tablekey.RowIdMapKey(tableID, pc.oldKt, ids.RowID(oldID))
		if err != nil {
			return err
		}
		cw.w.Delete(mapKey)
		if err := cw.pass(len(mapKey)); err != nil {
			return err
		}
		for j, spec := range cw.specs {
			revKey, err := tablekey.BitmapReverseKey(tableID, spec.id, pc.oldKt, ids.RowID(oldID))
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
			if err := cw.editBits(spec, pc.oldKt, pc.oldEnc[j].fwdVals, uint64(chunkID), offset, false); err != nil {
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
		if err := cw.editBits(spec, pc.oldKt, diffSortedBytes(pc.oldEnc[j].fwdVals, pc.newEnc[j].fwdVals), uint64(chunkID), offset, false); err != nil {
			return err
		}
	}
	return nil
}

// sized returns what the change c does to the entries of the unique
// constraints, and checks the size of every key that c gives its new row
// before any write of c: each entry of a unique constraint and each forward
// chunk key of a bitmap index. It fails with INVALID_VALUE when one is
// larger than KeyMaxBytes. which says which row it is, for the error. It
// counts the entries in held, which holds them until the caller releases it.
//
// The key of a forward chunk ends with the chunk of the row ID, whose
// encoding is shorter for a small row ID. The check counts the chunk of the
// largest row ID, so a value fits in an index or does not whatever row ID
// its row takes, and the check runs before the row takes one.
func (cw *changeWriter) sized(c Change, pc preparedChange, which string, held heldScope) ([]entryChange, error) {
	var ec []entryChange
	if len(cw.sets) > 0 {
		var err error
		if ec, err = entryChanges(*cw.t, cw.sets, c, cw.acct, held.acct); err != nil {
			return nil, err
		}
		for i, ch := range ec {
			for _, e := range ch.added {
				if err := cw.sets[i].checkSize(*cw.t, e, which); err != nil {
					return nil, err
				}
			}
		}
	}
	if !cw.ids {
		return ec, nil
	}
	for j, spec := range cw.specs {
		vals, _ := cw.setBits(c, pc, j)
		for _, encVal := range vals {
			fwdKey, err := tablekey.BitmapForwardKeyEncoded(cw.t.Def.ID, spec.id, pc.newKt, encVal, lastBitmapChunk)
			if err != nil {
				return nil, err
			}
			if err := checkBitmapKeySize(*cw.t, spec.what, fwdKey, which); err != nil {
				return nil, err
			}
		}
	}
	return ec, nil
}

// lastBitmapChunk is the chunk of the largest row ID, whose forward chunk
// keys are the longest.
var lastBitmapChunk = tablekey.BitmapChunkID(math.MaxUint64)

// setBits returns the encoded values of the bitmap index j whose bits the
// change c sets for its new row, and whether it writes the reverse entry
// of the new row: every value of an inserted row and of a row that moves to
// another tenant, and the values that an UPDATE in one tenant adds.
func (cw *changeWriter) setBits(c Change, pc preparedChange, j int) ([][]byte, bool) {
	if c.Old == nil || !pc.sameTen {
		return pc.newEnc[j].fwdVals, true
	}
	if !bytes.Equal(pc.oldEnc[j].revVal, pc.newEnc[j].revVal) {
		return diffSortedBytes(pc.newEnc[j].fwdVals, pc.oldEnc[j].fwdVals), true
	}
	return nil, false
}

// add writes what the change c gives its new row, whose row ID is set in a
// table with row IDs: the put of the row, and in a table with row IDs the
// row ID map of an inserted or a moved row, and the bits and the reverse
// entries of the values that c changes, and the entries of ec, the entries
// of the unique constraints that the old row does not have, which sized
// checked. It appends to written the entries of the sets with a check, for
// verifyEntries, when written is not nil.
func (cw *changeWriter) add(c Change, pc preparedChange, ec []entryChange, written [][]writtenEntry) error {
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
		if err := cw.addRowID(c, pc, put.rowID); err != nil {
			return err
		}
	}
	return cw.addEntries(ec, written)
}

// addRowID writes the row ID map, the bits, and the reverse entries that
// the change c gives its new row with the row ID rowID.
func (cw *changeWriter) addRowID(c Change, pc preparedChange, rowID uint64) error {
	tableID := cw.t.Def.ID
	// The row ID map changes for an INSERT, a move to another tenant, and
	// a change of the primary key. An UPDATE that keeps the key keeps it.
	if c.Old == nil || !pc.sameTen || c.moves() {
		mapKey, err := tablekey.RowIdMapKey(tableID, pc.newKt, ids.RowID(rowID))
		if err != nil {
			return err
		}
		cw.w.Put(mapKey, bytes.Clone(pc.newPK))
		if err := cw.pass(len(mapKey) + len(pc.newPK)); err != nil {
			return err
		}
	}
	chunkID := tablekey.BitmapChunkID(ids.RowID(rowID))
	offset := tablekey.BitmapChunkOffset(ids.RowID(rowID))
	for j, spec := range cw.specs {
		toSet, writeRev := cw.setBits(c, pc, j)
		if err := cw.editBits(spec, pc.newKt, toSet, uint64(chunkID), offset, true); err != nil {
			return err
		}
		if writeRev {
			revKey, err := tablekey.BitmapReverseKey(tableID, spec.id, pc.newKt, ids.RowID(rowID))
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
// each encoded value of vals of the index spec, of the tenant part kt.
func (cw *changeWriter) editBits(spec bitmapIndexSpec, kt keyspace.Tenant, vals [][]byte, chunkID uint64, offset uint16, set bool) error {
	tableID := cw.t.Def.ID
	for _, encVal := range vals {
		fwdKey, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.id, kt, encVal, ids.ChunkID(chunkID))
		if err != nil {
			return err
		}
		if set {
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
// checks the new row of the change as sized and free do, gives the row of a
// table with row IDs its row ID, and writes what the change gives its new
// row. Last, it checks the entries that it wrote by the checks of their
// sets.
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
		if c.New == nil {
			continue
		}
		if err := cw.put(tx, c, prep[i], RowName(c.N, of), written); err != nil {
			return err
		}
	}
	return verifyEntries(tx, acct, *t, sets, written)
}

// put checks the new row of the change c, gives it its row ID in a table
// with row IDs, and writes what c gives it, as apply says.
func (cw *changeWriter) put(tx Txn, c Change, pc preparedChange, which string, written [][]writtenEntry) error {
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(c, pc, which, held)
	if err != nil {
		return err
	}
	if err := cw.free(tx, c, which); err != nil {
		return err
	}
	if cw.ids {
		if err := takeRowID(tx, cw.t, c, pc, c.New); err != nil {
			return err
		}
	}
	return cw.add(c, pc, ec, written)
}

// free fails with UNIQUE_VIOLATION when another row has the primary key of
// the new row of the change c, which the change inserts or moves. It reads
// the key, so a transaction that commits a row at the key after the
// snapshot conflicts with this one. which says which row it is, for the
// error.
func (cw *changeWriter) free(tx Txn, c Change, which string) error {
	if _, _, free := writes(c); !free {
		return nil
	}
	_, found, err := tx.Get(keyOf(*cw.t, catalog.Key{Kind: catalog.PrimaryKeyKind}), c.New.key)
	if err != nil {
		return err
	}
	if found {
		return duplicateKey(*cw.t, which)
	}
	return nil
}

// ApplyRow writes the change ch of one row of the table t, as Apply does
// with the one change, and checks the row before it writes it: every check
// that can fail for the row runs before ch writes a key or takes a row ID,
// so a failure leaves the transaction as it was before the call. ApplyRow
// checks the unique constraints and the ENFORCED links of the new row at
// once, on the state of the transaction before the change, and not after
// the last row of the statement as Apply and Checks do: a row that names a
// row that a later row of the statement writes fails. A link of the new row
// that names the row itself holds. ch keeps the primary key of its row, as
// an INSERT and an ON CONFLICT DO UPDATE do, so the only key that ch can take
// away from a link is the tuple of a UNIQUE constraint that DO UPDATE
// changes: ApplyRow checks the rows that point to it at once too. of names
// the rows of the statement in the errors. The reads of the checks are reads
// of the transaction.
func ApplyRow(tx Txn, acct *account.Statement, t *Table, of string, ch Change) error {
	if ch.moves() {
		return fmt.Errorf("apply a change of a row of the table %d one row at a time: the change moves the row", t.Def.ID)
	}
	sets, err := uniqueEntrySets(t.Def)
	if err != nil {
		return err
	}
	cw, err := newChangeWriter(tx, acct, t, sets)
	if err != nil {
		return err
	}
	prep, err := cw.prepare([]Change{ch})
	if err != nil {
		return err
	}
	pc, which := prep[0], RowName(ch.N, of)
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(ch, pc, which, held)
	if err != nil {
		return err
	}
	if err := cw.free(tx, ch, which); err != nil {
		return err
	}
	for i, x := range ec {
		if sets[i].verify == nil {
			continue
		}
		for _, e := range x.added {
			if err := sets[i].verify(tx, acct, *t, e); err != nil {
				return err
			}
		}
	}
	if err := checkTargetsNow(tx, acct, *t, ch); err != nil {
		return err
	}
	if err := checkTakenNow(tx, acct, *t, ch); err != nil {
		return err
	}
	if err := cw.remove(ch, pc); err != nil {
		return err
	}
	if cw.ids {
		if err := takeRowID(tx, t, ch, pc, ch.New); err != nil {
			return err
		}
	}
	return cw.add(ch, pc, ec, nil)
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
