package rowwrite

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rebuildCellLookup serves external cell reads for one row during BuildAgain:
// buffered cells captured by forgetTable for the new key win over pre-tx cells
// from before. For a moved row (origin != key), pre-tx reads resolve against
// origin rather than key so PK swaps never observe another row's cell. All
// fetched bytes are charged to scope (returning txn.ErrNewRule when the 64 MiB
// bound is exceeded) and cached for the lifetime of that single row.
type rebuildCellLookup struct {
	key      []byte
	origin   []byte
	buffered map[catalog.ColumnID][]byte
	before   func([]byte) ([]byte, bool, error)
	scope    *account.Statement
	loaded   map[catalog.ColumnID][]byte
}

func newRebuildCellLookup(ch txn.RowChange, before func([]byte) ([]byte, bool, error), scope *account.Statement) *rebuildCellLookup {
	var buffered map[catalog.ColumnID][]byte
	if len(ch.Cells) > 0 {
		buffered = make(map[catalog.ColumnID][]byte, len(ch.Cells))
		for _, cp := range ch.Cells {
			buffered[cp.ColumnID] = cp.Payload
		}
	}
	return &rebuildCellLookup{
		key:      ch.Key,
		origin:   ch.Origin,
		buffered: buffered,
		before:   before,
		scope:    scope,
		loaded:   map[catalog.ColumnID][]byte{},
	}
}

func (l *rebuildCellLookup) bufferedPayload(id catalog.ColumnID) ([]byte, bool) {
	p, ok := l.buffered[id]
	return p, ok
}

func (l *rebuildCellLookup) Lookup(cellKey []byte) ([]byte, bool, error) {
	_, rawColID, err := rowvalue.DecodeCellKey(cellKey)
	if err != nil {
		return nil, false, err
	}
	colID := catalog.ColumnID(rawColID)
	if p, ok := l.loaded[colID]; ok {
		return p, true, nil
	}
	var payload []byte
	var found bool
	if p, ok := l.buffered[colID]; ok {
		payload, found = p, true
	} else if l.origin != nil {
		fetchKey := cellKey
		if !bytes.Equal(l.origin, l.key) {
			fetchKey, err = rowvalue.CellKey(l.origin, rawColID)
			if err != nil {
				return nil, false, err
			}
		}
		payload, found, err = l.before(fetchKey)
		if err != nil {
			return nil, false, err
		}
	}
	if !found {
		return nil, false, nil
	}
	if err := l.scope.Hold(len(payload)); err != nil {
		return nil, false, txn.ErrNewRule
	}
	recordRebuildCellBytes(l.scope.PeakMemory())
	l.loaded[colID] = payload
	return payload, true, nil
}

// originCellLookup reads pre-transaction cells of one origin row inside scope.
type originCellLookup struct {
	before func([]byte) ([]byte, bool, error)
	scope  *account.Statement
	loaded map[string][]byte
}

func (l *originCellLookup) Lookup(cellKey []byte) ([]byte, bool, error) {
	if p, ok := l.loaded[string(cellKey)]; ok {
		return p, true, nil
	}
	payload, found, err := l.before(cellKey)
	if err != nil || !found {
		return nil, found, err
	}
	if err := l.scope.Hold(len(payload)); err != nil {
		return nil, false, txn.ErrNewRule
	}
	recordRebuildCellBytes(l.scope.PeakMemory())
	l.loaded[string(cellKey)] = payload
	return payload, true, nil
}

func probeColumnMask(def *catalog.Table) []bool {
	mask := make([]bool, len(def.Columns))
	for _, id := range def.PrimaryKey.Columns {
		if pos, ok := def.ColumnIndex(id); ok {
			mask[pos] = true
		}
	}
	if def.HasTenant() {
		if pos, ok := def.ColumnIndex(def.TenantColumn); ok {
			mask[pos] = true
		}
	}
	for _, u := range def.Uniques {
		for _, cid := range u.Columns {
			if pos, ok := def.ColumnIndex(cid); ok {
				mask[pos] = true
			}
		}
	}
	for _, l := range def.Links {
		for _, cid := range l.Columns {
			if pos, ok := def.ColumnIndex(cid); ok {
				mask[pos] = true
			}
		}
	}
	for _, l := range def.IncomingTableLinks {
		if positions, ok := def.KeyPositions(l.TargetUnique); ok {
			for _, pos := range positions {
				mask[pos] = true
			}
		}
	}
	return mask
}

func rebuildRemoveNeed(def *catalog.Table) codec.Need {
	nb := codec.NewNeed(len(def.Columns))
	AddWriteOldColumns(nb, codec.Table{TableRef: catalog.TableRef{Def: def}})
	return nb.Build()
}

func addedChecks(old, def *catalog.Table) []catalog.Check {
	var added []catalog.Check
	for _, ck := range def.Checks {
		if !activeStage(ck.Stage) {
			continue
		}
		if slices.ContainsFunc(old.Checks, func(o catalog.Check) bool { return o.ID == ck.ID && activeStage(o.Stage) }) {
			continue
		}
		added = append(added, ck)
	}
	return added
}

func (b Builder) checkRowNewChecks(def *catalog.Table, name string, nameIdent dberr.Ident, added []catalog.Check, row []types.Value, step opt.Val[int]) error {
	if len(added) == 0 {
		return nil
	}
	if b.Check == nil {
		return txn.ErrNewRule
	}
	for _, ck := range added {
		if err := b.Check(def, name, nameIdent, ck, row); err != nil {
			return withStepIndex(err, step)
		}
	}
	return nil
}

func (b Builder) rowsStreaming(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
	rw, ok := r.(*rows)
	if !ok {
		return fmt.Errorf("build the rows again: the rows are of the type %T, which package access does not build", r)
	}
	old := rw.t.Def
	if def == nil {
		return fmt.Errorf("build the rows of the table %d again: the catalog of the commit has no such table", old.ID)
	}
	recordRebuildRowsCall()
	t := codec.Prepare(catalog.TableRef{Def: def, Name: rw.t.Name, NameIdent: rw.t.NameIdent})
	t.Tenant = rw.t.Tenant
	changes = slices.SortedStableFunc(slices.Values(changes), func(a, b txn.RowChange) int {
		return txn.CompareSteps(a.Step, b.Step)
	})
	removeNeed := rebuildRemoveNeed(def)
	hasUpdates := slices.ContainsFunc(changes, func(ch txn.RowChange) bool { return !ch.Deleted })
	var prevNeed, chNeed codec.Need
	var err error
	if hasUpdates {
		if prevNeed, err = rebuildNeed(old, def, rw.t.Name, b, true); err != nil {
			return err
		}
		if chNeed, err = rebuildNeed(old, def, rw.t.Name, b, false); err != nil {
			return err
		}
	}
	sets, err := uniqueEntrySets(def)
	if err != nil {
		return err
	}
	cw, err := newChangeWriter(w, nil, &t, sets)
	if err != nil {
		return err
	}
	// Load compact old rows (unique/bitmap/incoming-link columns + marks, never
	// unrelated large cell payloads).
	removed := map[string]codec.KVRow{}
	removedRaw := map[string][]byte{}
	cellAcct := account.NewRequest(context.Background(), rw.t.Tenant, account.User).Transaction(func() error { return nil }).Statement()
	for _, ch := range changes {
		value, found, err := before(ch.Key)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		scope := cellAcct.Scope()
		st, err := t.DecodeStored(ch.Key, value)
		if err != nil {
			scope.Release()
			return err
		}
		oldRow, err := st.Row(&originCellLookup{before: before, scope: scope, loaded: map[string][]byte{}}, removeNeed)
		scope.Release()
		if err != nil {
			return err
		}
		removed[string(ch.Key)] = oldRow
		removedRaw[string(ch.Key)] = value
	}
	// Pass 1: delete table_row and all old row_cell keys for deleted or moved
	// rows before Pass 2 writes any row_cell put, so PK swaps never overwrite
	// a newly written cell with an old delete.
	deletedInPass1 := map[string]bool{}
	for _, ch := range changes {
		if ch.Deleted {
			if prev, had := removed[string(ch.Key)]; had {
				if err := cw.removeRowAndCells(prev.Key(), prev.Marks()); err != nil {
					return err
				}
				deletedInPass1[string(ch.Key)] = true
			} else {
				if err := w.DeleteRow(ch.Key, &rows{t: &t, from: ch.Origin}); err != nil {
					return err
				}
			}
			continue
		}
		if ch.Origin != nil && !bytes.Equal(ch.Origin, ch.Key) {
			if prev, had := removed[string(ch.Origin)]; had && !deletedInPass1[string(ch.Origin)] {
				if err := cw.removeRowAndCells(prev.Key(), prev.Marks()); err != nil {
					return err
				}
				deletedInPass1[string(ch.Origin)] = true
			}
		}
	}
	hasHidden := slices.ContainsFunc(def.Columns, func(c catalog.Column) bool { return wasHiddenInOld(old, c.ID) })
	newChecks := addedChecks(old, def)
	probeMask := probeColumnMask(def)
	written := make([][]writtenEntry, len(sets))
	var out []Change
	var outSteps []opt.Val[int]
	// Pass 2: stream one updated/inserted row at a time, releasing loaded cell
	// payloads before advancing to the next row.
	for _, ch := range changes {
		if ch.Deleted {
			continue
		}
		c, err := b.rebuildOneRow(&t, old, def, rw.t.Name, rw.t.NameIdent, ch, removed, removedRaw, hasHidden, prevNeed, chNeed, newChecks, before, cw, cellAcct, written, probeMask)
		if err != nil {
			return err
		}
		out = append(out, c)
		outSteps = append(outSteps, ch.Step)
	}
	// Pass 3: remove secondary entries for deleted rows and tenant moves not
	// claimed in Pass 2.
	for _, ch := range changes {
		prev, ok := removed[string(ch.Key)]
		if !ok {
			continue
		}
		c := Change{Old: opt.Some(prev), N: -1}
		pc, err := cw.prepareOne(c, nil, nil, nil)
		if err != nil {
			return err
		}
		if err := cw.removeSecondary(c, pc); err != nil {
			return err
		}
		out = append(out, cloneWithoutCells(c, probeMask))
		outSteps = append(outSteps, ch.Step)
	}
	reader := &rebuildReader{before: before, scan: b.Scan, w: w}
	probeAcct := account.NewRequest(context.Background(), rw.t.Tenant, account.User).Transaction(func() error { return nil }).Statement()
	if err := b.probeNewIncomingLinks(t, old, def, out, outSteps, reader, probeAcct); err != nil {
		return err
	}
	if err := b.probeNewUniques(t, old, def, sets, out, outSteps, reader, probeAcct); err != nil {
		return err
	}
	return b.probeNewOutgoingLinks(t, old, def, out, outSteps, reader, probeAcct)
}

func (b Builder) rebuildOneRow(
	t *codec.Table,
	old, def *catalog.Table,
	name string,
	nameIdent dberr.Ident,
	ch txn.RowChange,
	removed map[string]codec.KVRow,
	removedRaw map[string][]byte,
	hasHidden bool,
	prevNeed, chNeed codec.Need,
	newChecks []catalog.Check,
	before func([]byte) ([]byte, bool, error),
	cw *changeWriter,
	cellAcct *account.Statement,
	written [][]writtenEntry,
	probeMask []bool,
) (Change, error) {
	rowScope := cellAcct.Scope()
	defer rowScope.Release()

	rowLook := newRebuildCellLookup(ch, before, rowScope)
	var prev opt.Val[codec.KVRow]
	var prevRaw []byte
	prevInRemoved := false
	if ch.Origin != nil {
		var found bool
		if _, ok := removed[string(ch.Origin)]; ok {
			prevRaw = removedRaw[string(ch.Origin)]
			found = true
			prevInRemoved = true
		} else {
			var err error
			prevRaw, found, err = before(ch.Origin)
			if err != nil {
				return Change{}, err
			}
		}
		if found {
			st, err := t.DecodeStored(ch.Origin, prevRaw)
			if err != nil {
				return Change{}, err
			}
			decoded, err := st.Row(&originCellLookup{before: before, scope: rowScope, loaded: map[string][]byte{}}, prevNeed)
			if err != nil {
				return Change{}, err
			}
			prev = opt.Some(decoded)
		}
	}
	next, err := b.row(t, old, ch, prev, prevRaw, hasHidden, chNeed, rowLook)
	if err != nil {
		return Change{}, withStepIndex(err, ch.Step)
	}
	if err := b.checkRowNewChecks(def, name, nameIdent, newChecks, next.Values, ch.Step); err != nil {
		return Change{}, err
	}
	c := Change{New: next, N: -1}
	if prevRow, ok := prev.Get(); prevInRemoved && ok && (!catalog.HasRowIDs(def) || prevRow.RowID() == next.RowID() || (def.Shared && prevRow.RowID() == 0)) {
		c.Old = opt.Some(prevRow)
		delete(removed, string(ch.Origin))
	}
	// If prev was not claimed (e.g., tenant move), carry the origin key/marks
	// only via rowLook when resolving untouched moved cells.
	var moveOldLook codec.Lookup = rowLook
	bufferedNew := rowLook.bufferedPayload
	if !c.Old.IsSome() && ch.Origin != nil && !bytes.Equal(ch.Origin, ch.Key) {
		if prevRow, ok := prev.Get(); ok {
			oldForCells := Change{Old: opt.Some(prevRow), New: next, N: -1}
			pc, err := cw.prepareOne(oldForCells, rowLook, bufferedNew, nil)
			if err != nil {
				return Change{}, err
			}
			pc.oldEnc = nil
			pc.sameTen = false
			if cw.ids {
				kt, pkBytes, kerr := codec.RowKeyTenantAndPK(t.Def, next)
				if kerr != nil {
					return Change{}, kerr
				}
				pc.newKt, pc.newPK = kt, pkBytes
				if pc.newEnc, err = cw.encode(next); err != nil {
					return Change{}, err
				}
			}
			if err := cw.rebuilt(c, pc, written); err != nil {
				return Change{}, withStepIndex(err, ch.Step)
			}
			return cloneWithoutCells(c, probeMask), nil
		}
	}
	pc, err := cw.prepareOne(c, moveOldLook, bufferedNew, nil)
	if err != nil {
		return Change{}, err
	}
	if c.Old.IsSome() {
		if err := cw.removeSecondary(c, pc); err != nil {
			return Change{}, err
		}
		if !c.moves() {
			if err := cw.removeCellOps(pc.cells); err != nil {
				return Change{}, err
			}
		}
	}
	if err := cw.rebuilt(c, pc, written); err != nil {
		return Change{}, withStepIndex(err, ch.Step)
	}
	return cloneWithoutCells(c, probeMask), nil
}
