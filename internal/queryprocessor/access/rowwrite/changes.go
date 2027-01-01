package rowwrite

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	Put(key, value []byte) error
	Delete(key []byte) error
	PutRow(key, value []byte, rows txn.Rows) error
	DeleteRow(key []byte, rows txn.Rows) error
	SetBitmapBit(chunkKey []byte, offset uint16) error
	ClearBitmapBit(chunkKey []byte, offset uint16) error
}

// rows is a table as a transaction keeps it with each write of a row: the
// table whose definition encoded the key and the value of the row, and the
// key of the row that the write replaces, as txn.Rows says.
type rows struct {
	t    *codec.Table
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
	ids   bool
	specs []codec.BitmapIndexSpec
	t     *codec.Table
	// sets are the entries of the unique constraints of t.
	sets []entrySet
	// acct is the account of the statement, which counts each write, or
	// nil for a commit that builds the writes again.
	acct *account.Statement
	// keepOnUpdate is the defect defectEntryKeptOnUpdate.
	keepOnUpdate bool
}

// newChangeWriter returns the changeWriter of the changes of t to w, with
// the account acct, or nil.
func newChangeWriter(w rowWriter, acct *account.Statement, t *codec.Table, sets []entrySet) (*changeWriter, error) {
	cw := &changeWriter{w: w, ids: catalog.HasRowIDs(t.Def), t: t, sets: sets, acct: acct, keepOnUpdate: defectOn(defectEntryKeptOnUpdate)}
	if !catalog.HasMaintenanceBitmapIndexes(t.Def) {
		return cw, nil
	}
	specs, err := codec.MaintenanceBitmapIndexSpecs(t.Def)
	if err != nil {
		return nil, err
	}
	cw.specs = specs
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
	if old, ok := c.Old.Get(); ok {
		r.from = old.Key()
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
	oldEnc  []codec.BitmapEncodedValue
	newEnc  []codec.BitmapEncodedValue
	sameTen bool
	cells   cellOps
}

// prepare returns the prepared change of each change, loading untouched moved
// cells through oldLook into held so PK swaps see pre-remove payloads.
func (cw *changeWriter) prepare(changes []Change, oldLook codec.Lookup, held heldScope) ([]preparedChange, error) {
	prep := make([]preparedChange, len(changes))
	charge := func(n int) error {
		if held.acct != nil {
			if err := held.acct.Hold(n); err != nil {
				return err
			}
		}
		return nil
	}
	for i, ch := range changes {
		pc, err := cw.prepareOne(ch, oldLook, nil, charge)
		if err != nil {
			return nil, err
		}
		prep[i] = pc
	}
	return prep, nil
}

// encode returns the encoded value of each bitmap index of the row values vals.
func (cw *changeWriter) encode(vals []types.Value) ([]codec.BitmapEncodedValue, error) {
	out := make([]codec.BitmapEncodedValue, len(cw.specs))
	for j, spec := range cw.specs {
		var err error
		if out[j], err = spec.Encode(vals); err != nil {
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
	if old, ok := c.Old.Get(); ok && c.moves() {
		rem := old.Row()
		if err := cw.w.DeleteRow(rem.Key(), &rows{t: cw.t, from: rem.Key()}); err != nil {
			return err
		}
		if err := cw.pass(len(rem.Key())); err != nil {
			return err
		}
	}
	if err := cw.removeCellOps(pc.cells); err != nil {
		return err
	}
	return cw.removeSecondary(c, pc)
}

func (cw *changeWriter) removeSecondary(c Change, pc preparedChange) error {
	if err := cw.removeEntries(c); err != nil {
		return err
	}
	return cw.removeRowIDSecondary(c, pc)
}

func (cw *changeWriter) removeRowIDSecondary(c Change, pc preparedChange) error {
	old, hasOld := c.Old.Get()
	if !cw.ids || !hasOld || old.RowID() == 0 {
		return nil
	}
	tableID := cw.t.Def.ID
	oldID := old.RowID()
	chunkID := tablekey.BitmapChunkID(oldID)
	offset := tablekey.BitmapChunkOffset(oldID)
	if !c.New.IsSome() || !pc.sameTen {
		mapKey, err := tablekey.RowIdMapKey(tableID, pc.oldKt, oldID)
		if err != nil {
			return err
		}
		if err := cw.w.Delete(mapKey); err != nil {
			return err
		}
		if err := cw.pass(len(mapKey)); err != nil {
			return err
		}
		for j, spec := range cw.specs {
			revKey, err := tablekey.BitmapReverseKey(tableID, spec.ID, pc.oldKt, oldID)
			if err != nil {
				return err
			}
			if err := cw.w.Delete(revKey); err != nil {
				return err
			}
			if err := cw.pass(len(revKey)); err != nil {
				return err
			}
			if c.New.IsSome() && cw.keepOnUpdate {
				continue
			}
			if err := cw.editBits(spec, pc.oldKt, pc.oldEnc[j].FwdVals, uint64(chunkID), offset, false); err != nil {
				return err
			}
		}
		return nil
	}
	// An UPDATE in one tenant clears the bits of the values that it changes.
	// A StageDeleteOnly index never sets new bits, so an UPDATE clears all of
	// its old bits and deletes its reverse entry instead of leaving stale data.
	if cw.keepOnUpdate {
		return nil
	}
	for j, spec := range cw.specs {
		if spec.Stage == catalog.StageDeleteOnly {
			revKey, err := tablekey.BitmapReverseKey(tableID, spec.ID, pc.oldKt, oldID)
			if err != nil {
				return err
			}
			if err := cw.w.Delete(revKey); err != nil {
				return err
			}
			if err := cw.pass(len(revKey)); err != nil {
				return err
			}
			if err := cw.editBits(spec, pc.oldKt, pc.oldEnc[j].FwdVals, uint64(chunkID), offset, false); err != nil {
				return err
			}
			continue
		}
		if bytes.Equal(pc.oldEnc[j].RevVal, pc.newEnc[j].RevVal) {
			continue
		}
		if err := cw.editBits(spec, pc.oldKt, codec.DiffSortedBytes(pc.oldEnc[j].FwdVals, pc.newEnc[j].FwdVals), uint64(chunkID), offset, false); err != nil {
			return err
		}
	}
	return nil
}

// sized returns what the change c does to the entries of the unique
// constraints, and checks the size of every key that c gives its new row
// before any write of c: each entry of a unique constraint and each forward
// chunk key of a bitmap index. It fails with INVALID_VALUE when one is
// larger than codec.KeyMaxBytes. which says which row it is, for the error. It
// counts the entries in held, which holds them until the caller releases it.
//
// The key of a forward chunk ends with the chunk of the row ID, whose
// encoding is shorter for a small row ID. The check counts the chunk of the
// largest row ID, so a value fits in an index or does not whatever row ID
// its row takes, and the check runs before the row takes one.
func (cw *changeWriter) sized(c Change, pc preparedChange, which dberr.Msg, held heldScope) ([]entryChange, error) {
	var ec []entryChange
	if len(cw.sets) > 0 {
		var err error
		if ec, err = entryChanges(*cw.t, cw.sets, c, cw.acct, held.acct); err != nil {
			return nil, err
		}
		for i, ch := range ec {
			if cw.sets[i].stage == catalog.StageDeleteOnly {
				continue
			}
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
		if spec.Stage == catalog.StageDeleteOnly {
			continue
		}
		vals, _ := cw.setBits(c, pc, j)
		for _, encVal := range vals {
			fwdKey, err := tablekey.BitmapForwardKeyEncoded(cw.t.Def.ID, spec.ID, pc.newKt, encVal, lastBitmapChunk)
			if err != nil {
				return nil, err
			}
			if err := codec.CheckBitmapKeySize(*cw.t, spec.What, fwdKey, which); err != nil {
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
	if cw.specs[j].Stage == catalog.StageDeleteOnly {
		return nil, false
	}
	old, hasOld := c.Old.Get()
	if !hasOld || old.RowID() == 0 || !pc.sameTen {
		return pc.newEnc[j].FwdVals, true
	}
	if !bytes.Equal(pc.oldEnc[j].RevVal, pc.newEnc[j].RevVal) {
		return codec.DiffSortedBytes(pc.newEnc[j].FwdVals, pc.oldEnc[j].FwdVals), true
	}
	return nil, false
}

// add writes what the change c gives its new row put, whose row ID is set in
// a table with row IDs: the put of the row, and in a table with row IDs the
// row ID map of an inserted or a moved row, and the bits and the reverse
// entries of the values that c changes, and the entries of ec, the entries
// of the unique constraints that the old row does not have, which sized
// checked. It appends to written the entries of the sets with a check, for
// verifyEntries, when written is not nil.
func (cw *changeWriter) add(c Change, put CheckedRow, pc preparedChange, ec []entryChange, written [][]writtenEntry) error {
	value := put.Value()
	if cw.ids {
		value = codec.PrependRowID(put.Value(), put.RowID())
	}
	if err := cw.w.PutRow(put.Key(), value, cw.rowsOf(c)); err != nil {
		return err
	}
	if err := cw.pass(len(put.Key()) + len(value)); err != nil {
		return err
	}
	if err := cw.addCellOps(pc.cells); err != nil {
		return err
	}
	if cw.ids {
		if err := cw.addRowID(c, pc, put.RowID()); err != nil {
			return err
		}
	}
	return cw.addEntries(ec, written)
}

// addRowID writes the row ID map, the bits, and the reverse entries that
// the change c gives its new row with the row ID rowID.
func (cw *changeWriter) addRowID(c Change, pc preparedChange, rowID ids.RowID) error {
	tableID := cw.t.Def.ID
	// The row ID map changes for an INSERT, a move to another tenant, and
	// a change of the primary key. An UPDATE that keeps the key keeps it.
	old, hasOld := c.Old.Get()
	if !hasOld || old.RowID() == 0 || !pc.sameTen || c.moves() {
		mapKey, err := tablekey.RowIdMapKey(tableID, pc.newKt, rowID)
		if err != nil {
			return err
		}
		if err := cw.w.Put(mapKey, bytes.Clone(pc.newPK)); err != nil {
			return err
		}
		if err := cw.pass(len(mapKey) + len(pc.newPK)); err != nil {
			return err
		}
	}
	chunkID := tablekey.BitmapChunkID(rowID)
	offset := tablekey.BitmapChunkOffset(rowID)
	for j, spec := range cw.specs {
		toSet, writeRev := cw.setBits(c, pc, j)
		if err := cw.editBits(spec, pc.newKt, toSet, uint64(chunkID), offset, true); err != nil {
			return err
		}
		if writeRev {
			revKey, err := tablekey.BitmapReverseKey(tableID, spec.ID, pc.newKt, rowID)
			if err != nil {
				return err
			}
			if err := cw.w.Put(revKey, pc.newEnc[j].RevVal); err != nil {
				return err
			}
			if err := cw.pass(len(revKey) + len(pc.newEnc[j].RevVal)); err != nil {
				return err
			}
		}
	}
	return nil
}

// editBits sets or clears the bit at offset in the forward chunk chunkID of
// each encoded value of vals of the index spec, of the tenant part kt.
func (cw *changeWriter) editBits(spec codec.BitmapIndexSpec, kt keyspace.Tenant, vals [][]byte, chunkID uint64, offset uint16, set bool) error {
	tableID := cw.t.Def.ID
	for _, encVal := range vals {
		fwdKey, err := tablekey.BitmapForwardKeyEncoded(tableID, spec.ID, kt, encVal, ids.ChunkID(chunkID))
		if err != nil {
			return err
		}
		// Skip clearing keys exceeding KeyMaxBytes because no committed
		// forward chunk key can exceed that limit.
		if !set && len(fwdKey) > codec.KeyMaxBytes {
			continue
		}
		if set {
			err = cw.w.SetBitmapBit(fwdKey, offset)
		} else {
			err = cw.w.ClearBitmapBit(fwdKey, offset)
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
func apply(tx TableWriter, acct *account.Statement, t *codec.Table, of dberr.ConstMsg, sets []entrySet, changes []Change) error {
	for _, ch := range changes {
		if next, ok := ch.New.Get(); ok && !next.valid {
			return dberr.Internal(errors.New("apply change with unvalidated checked row"))
		}
	}
	cw, err := newChangeWriter(tx, acct, t, sets)
	if err != nil {
		return err
	}
	cellHeld := cw.scope()
	defer cellHeld.release()
	prep, err := cw.prepare(changes, tableWriterLookup{w: tx, src: codec.KeyOf(*t, catalog.PKKey()), acct: acct}, cellHeld)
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
		next, ok := c.New.Get()
		if !ok {
			continue
		}
		if err := cw.put(tx, c, next, prep[i], codec.RowName(c.N, of), written); err != nil {
			return err
		}
	}
	return verifyEntries(tx, acct, *t, sets, written)
}

// put checks the new row next of the change c, gives it its row ID in a table
// with row IDs, and writes what c gives it, as apply says.
func (cw *changeWriter) put(tx TableWriter, c Change, next CheckedRow, pc preparedChange, which dberr.Msg, written [][]writtenEntry) error {
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(c, pc, which, held)
	if err != nil {
		return err
	}
	if err := cw.free(tx, c, next, which); err != nil {
		return err
	}
	if cw.ids {
		next, err = takeRowID(tx, cw.t, c, pc, next)
		if err != nil {
			return err
		}
	}
	return cw.add(c, next, pc, ec, written)
}

// free fails with UNIQUE_VIOLATION when another row has the primary key of
// the new row newRow of the change c, which the change inserts or moves. It
// reads the key, so a transaction that commits a row at the key after the
// snapshot conflicts with this one. which says which row it is, for the
// error.
func (cw *changeWriter) free(tx TableWriter, c Change, newRow CheckedRow, which dberr.Msg) error {
	if c.Old.IsSome() && !c.moves() {
		return nil
	}
	key := newRow.Key()
	value, found, err := tx.Get(codec.KeyOf(*cw.t, catalog.PKKey()), key)
	if !found || err != nil {
		return err
	}
	if err := cw.pass(len(key) + len(value)); err != nil {
		return err
	}
	cw.acct.AddScanBytes(uint64(rowvalue.CountedSize(key, value)))
	return duplicateKey(*cw.t, which)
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
func ApplyRow(tx TableWriter, acct *account.Statement, t *codec.Table, of dberr.ConstMsg, ch Change) error {
	next, ok := ch.New.Get()
	if !ok {
		return dberr.Internal(errors.New("apply row change has no new row"))
	}
	if !next.valid {
		return dberr.Internal(errors.New("apply row change has unvalidated checked row"))
	}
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
	cellHeld := cw.scope()
	defer cellHeld.release()
	prep, err := cw.prepare([]Change{ch}, tableWriterLookup{w: tx, src: codec.KeyOf(*t, catalog.PKKey()), acct: acct}, cellHeld)
	if err != nil {
		return err
	}
	pc, which := prep[0], codec.RowName(ch.N, of)
	held := cw.scope()
	defer held.release()
	ec, err := cw.sized(ch, pc, which, held)
	if err != nil {
		return err
	}
	if err := cw.free(tx, ch, next, which); err != nil {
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
		next, err = takeRowID(tx, t, ch, pc, next)
		if err != nil {
			return err
		}
	}
	return cw.add(ch, next, pc, ec, nil)
}

// takeRowID gives put, the new row of the change c of a row of the table
// t, which has row IDs, its row ID: the row ID of the old row for an
// UPDATE in one tenant, and a new one from tx for an INSERT or a move to
// another tenant.
func takeRowID(tx TableWriter, t *codec.Table, c Change, pc preparedChange, put CheckedRow) (CheckedRow, error) {
	if old, hasOld := c.Old.Get(); hasOld && old.RowID() != 0 && pc.sameTen {
		return put.withRowID(old.RowID()), nil
	}
	rowID, err := tx.TakeRowID(t.Def.ID, pc.newKt)
	if err != nil {
		return CheckedRow{}, err
	}
	return put.withRowID(ids.RowID(rowID)), nil
}

// CheckFunc validates the stored-form column values produced by
// codec.EncodeOmit or codec.EncodeFrom before a CheckedRow can be constructed.
type CheckFunc func(storedValues []types.Value) error

// CheckedRow is a validated table row ready for Change.New or
// WriteBackfillColumnRow. Its fields are unexported so callers outside
// rowwrite can construct one only through NewCheckedRow, NewCheckedRowFrom, or
// NewBackfillCheckedRowFrom. The zero value is invalid and rejected with
// INTERNAL by every write entry point.
type CheckedRow struct {
	row   codec.Row
	valid bool
}

// NewCheckedRow encodes values via codec.EncodeOmit (omitting StageDeleteOnly
// columns and any non-key column IDs in omit) and then runs check against the
// encoded stored-form values. It fails with INTERNAL when check is nil. The
// returned CheckedRow retains the caller's values slice; callers must not
// mutate values after construction.
func NewCheckedRow(t codec.Table, values []types.Value, omit []catalog.ColumnID, check CheckFunc) (CheckedRow, error) {
	if check == nil {
		return CheckedRow{}, dberr.Internal(errors.New("construct checked row without check callback"))
	}
	next, err := codec.EncodeOmit(t, values, omit)
	if err != nil {
		return CheckedRow{}, err
	}
	if err := check(next.Values); err != nil {
		return CheckedRow{}, err
	}
	return CheckedRow{row: next, valid: true}, nil
}

// NewCheckedRowFrom encodes an update from old via codec.EncodeFrom and then
// runs check against the encoded stored-form values. It fails with INTERNAL
// when check is nil. The returned CheckedRow retains the caller's values
// slice; callers must not mutate values after construction.
func NewCheckedRowFrom(t codec.Table, old codec.KVRow, values []types.Value, written []bool, omit []catalog.ColumnID, look codec.Lookup, check CheckFunc) (CheckedRow, error) {
	if check == nil {
		return CheckedRow{}, dberr.Internal(errors.New("construct checked row without check callback"))
	}
	next, err := codec.EncodeFrom(t, old, values, written, omit, look)
	if err != nil {
		return CheckedRow{}, err
	}
	if err := check(next.Values); err != nil {
		return CheckedRow{}, err
	}
	return CheckedRow{row: next, valid: true}, nil
}

// NewBackfillCheckedRowFrom encodes an online column-backfill update on an
// already-committed row via codec.EncodeFrom without running SQL CHECK
// constraints. The returned CheckedRow retains the caller's values slice;
// callers must not mutate values after construction.
func NewBackfillCheckedRowFrom(t codec.Table, old codec.KVRow, values []types.Value, written []bool, omit []catalog.ColumnID, look codec.Lookup) (CheckedRow, error) {
	next, err := codec.EncodeFrom(t, old, values, written, omit, look)
	if err != nil {
		return CheckedRow{}, err
	}
	return CheckedRow{row: next, valid: true}, nil
}

// Values returns the row's stored-form column values. The caller must not
// modify the returned slice.
func (r CheckedRow) Values() []types.Value { return r.row.Values }

// Key returns the encoded primary key bytes of the row. The caller must not
// modify the returned slice.
func (r CheckedRow) Key() []byte { return r.row.Key() }

// Value returns the encoded row payload bytes without the row ID prefix. The
// caller must not modify the returned slice.
func (r CheckedRow) Value() []byte { return r.row.Value() }

// Size returns the counted size of the encoded row in bytes.
func (r CheckedRow) Size() int { return r.row.Size() }

// RowID returns the internal row ID assigned to the row, or 0 when absent.
func (r CheckedRow) RowID() ids.RowID { return r.row.RowID() }

// Row returns a value copy of the underlying codec.Row for read-only
// inspection (such as samePublicStoredRow, Conflict, and returnedRows).
func (r CheckedRow) Row() codec.Row { return r.row }

// withRowID returns a copy of r carrying rowID.
func (r CheckedRow) withRowID(rowID ids.RowID) CheckedRow {
	r.row = r.row.WithRowID(rowID)
	return r
}

// Change is the change of one row by a statement. Old is the KV-decoded row
// before the statement (from codec.Stored.Row), or None for a row that the
// statement inserts. New is the validated row after the statement, or None for
// a row that the statement removes. N is the index of the row in the rows of
// the statement, counted from 0, which an error gives.
type Change struct {
	Old opt.Val[codec.KVRow]
	New opt.Val[CheckedRow]
	N   int
}

func (c Change) moves() bool {
	old, hasOld := c.Old.Get()
	if !hasOld {
		return false
	}
	next, hasNew := c.New.Get()
	return !hasNew || string(old.Key()) != string(next.Key())
}

// Apply writes the changes of a statement to the table t, with the entries of
// its unique constraints, row IDs, and single-column bitmap indexes, then
// verifies unique constraints and ENFORCED links.
func Apply(tx TableWriter, acct *account.Statement, t *codec.Table, of dberr.ConstMsg, changes ...Change) error {
	var c Checks
	if err := c.Apply(tx, acct, t, of, changes...); err != nil {
		return err
	}
	return c.Finish(tx, acct)
}

func duplicateKey(t codec.Table, which dberr.Msg) error {
	return dberr.NewMsg(reasons.UniqueViolation, dberr.Sprintf("%s has the primary key of another row of the table %s; the constraint %s keeps the primary key unique", which, t.NameIdent, dberr.IdentOf(t.Def.PrimaryKey)),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, t.NameIdent),
		dberr.FieldIdent(reasons.MetadataConstraint, dberr.IdentOf(t.Def.PrimaryKey)))
}

// Wrote adds to the transaction the condition that the table t still exists
// at the commit.
func Wrote(tx TableWriter, t codec.Table) {
	if !tx.Wrote(catalog.DescriptorKey(t.Def.ID)) {
		tx.Require(txn.ObjectExists(t.Def.ID, t.Def.ID, catalog.KindTable, t.NameIdent))
	}
}
