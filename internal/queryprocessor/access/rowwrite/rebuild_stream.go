package rowwrite

import (
	"bytes"
	"context"
	"errors"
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
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

var errRebuildCellLimit = errors.New("rebuild row cell memory exceeds limit")

// holdRebuildCell charges n bytes of loaded external cell payload to scope.
// Each row side (old and new) is below the 32 MiB row limit, so valid rows
// stay below account.MemoryMax (64 MiB); exceeding the limit returns
// txn.ErrNewRule so BuildAgain falls back to retrying on the new definition.
func holdRebuildCell(scope *account.Statement, n int) error {
	var err error
	if scope.Memory()+int64(n) > rebuildCellLimit() {
		err = errRebuildCellLimit
	} else {
		err = scope.Hold(n)
	}
	if err != nil {
		return txn.ErrNewRule
	}
	recordRebuildCellBytes(scope.PeakMemory())
	return nil
}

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

func (l *rebuildCellLookup) dropBufferedPuts(ops *cellOps) {
	if len(l.buffered) == 0 {
		return
	}
	ops.puts = slices.DeleteFunc(ops.puts, func(cp cellPut) bool {
		_, colID, err := rowvalue.DecodeCellKey(cp.key)
		if err != nil {
			return false
		}
		_, isBuffered := l.buffered[catalog.ColumnID(colID)]
		return isBuffered
	})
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
	if err := holdRebuildCell(l.scope, len(payload)); err != nil {
		return nil, false, err
	}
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
	if err := holdRebuildCell(l.scope, len(payload)); err != nil {
		return nil, false, err
	}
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

func hasAddedDeleteHooks(old, def *catalog.Table) bool {
	return slices.ContainsFunc(def.OnDeleteEmits, func(hk catalog.OnDeleteEmit) bool {
		return activeStage(hk.Stage) && !slices.ContainsFunc(old.OnDeleteEmits, func(o catalog.OnDeleteEmit) bool {
			return o.ID == hk.ID && activeStage(o.Stage)
		})
	})
}

func (b Builder) checkRowNewDeleteHooks(ct codec.Table, hasNew bool, row codec.Row, step opt.Val[int]) error {
	if !hasNew {
		return nil
	}
	if b.CheckDeleteHooks == nil {
		return txn.ErrNewRule
	}
	if err := b.CheckDeleteHooks(ct, row); err != nil {
		return withStepIndex(err, step)
	}
	return nil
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

// Rows writes the changes of the rows of the table of r to w, built with
// the definition def, through the changeWriter of the table, as txn.Builder
// says. It builds, checks, and probes the rows in the order of txn.CompareSteps,
// so the first failure and the recorded RebuildReads follow the order of the
// statements and not the order of the keys.
//
// Pass 1 removes the table_row, row_cell, and secondary entries of every old
// row that is not updated in place, strictly before Pass 2 writes any new row,
// cell, or secondary entry (so same-key DELETE+INSERT and PK swaps never drop
// newly written UNIQUE entries or leave orphan cells). Both passes stream one
// row at a time, releasing loaded external cell payloads and compacting saved
// probe rows before moving to the next row.
func (b Builder) Rows(r txn.Rows, def *catalog.Table, changes []txn.RowChange, before func([]byte) ([]byte, bool, error), w txn.RowWriter) error {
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
		if prevNeed, err = rebuildNeed(old, def, rw.t.Name, rw.t.NameIdent, b, true); err != nil {
			return err
		}
		if chNeed, err = rebuildNeed(old, def, rw.t.Name, rw.t.NameIdent, b, false); err != nil {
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
	probeMask := probeColumnMask(def)
	probeNeed := maskNeed(probeMask)
	cellAcct := account.NewRequest(context.Background(), rw.t.Tenant, account.User).Transaction(func() error { return nil }).Statement()
	// candidates holds, for each origin, the indexes of the puts that name it.
	// Several puts can name one origin, as the two puts of a swap of primary
	// keys in one statement do, so the claim of an old row belongs to one
	// change and not to its origin.
	candidates := map[string][]int{}
	for i, ch := range changes {
		if !ch.Deleted && ch.Origin != nil {
			candidates[string(ch.Origin)] = append(candidates[string(ch.Origin)], i)
		}
	}
	claims := make([]rowClaimKind, len(changes))
	var out []Change
	var outSteps []opt.Val[int]
	// Pass 1: remove every unclaimed pre-transaction row completely (deleted
	// rows, same-key DELETE+INSERT replacements, overwritten targets, and
	// RowID mismatches) and remove only table_row, row_cell, and UNIQUE
	// entries of moved origins before Pass 2 writes any put.
	for _, ch := range changes {
		compactOld, claim, err := rebuildRemoveOne(def, &t, ch, changes, candidates[string(ch.Key)], removeNeed, probeNeed, before, w, cw, cellAcct, probeMask)
		if err != nil {
			return err
		}
		if c, ok := claim.Get(); ok {
			claims[c.change] = c.kind
			continue
		}
		if c, ok := compactOld.Get(); ok {
			out = append(out, c)
			outSteps = append(outSteps, ch.Step)
		}
	}
	hasHidden := slices.ContainsFunc(def.Columns, func(c catalog.Column) bool { return wasHiddenInOld(old, c.ID) })
	newChecks := addedChecks(old, def)
	hasNewDeleteHooks := hasAddedDeleteHooks(old, def)
	written := make([][]writtenEntry, len(sets))
	// Pass 2: stream one updated/inserted row at a time, releasing loaded cell
	// payloads before advancing to the next row.
	for i, ch := range changes {
		if ch.Deleted {
			continue
		}
		c, err := b.rebuildOneRow(&t, old, def, rw.t.Name, rw.t.NameIdent, ch, claims[i], hasHidden, prevNeed, chNeed, newChecks, hasNewDeleteHooks, before, cw, cellAcct, written, probeMask)
		if err != nil {
			return err
		}
		out = append(out, c)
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

type rowClaimKind uint8

const (
	rowClaimNone rowClaimKind = iota
	rowClaimInPlace
	rowClaimMoved
)

// rowClaim is the claim of one old row by the change that updates it: the
// index of the change in the changes of the table, and how it updates it.
type rowClaim struct {
	change int
	kind   rowClaimKind
}

func maskNeed(mask []bool) codec.Need {
	nb := codec.NewNeed(len(mask))
	for pos, keep := range mask {
		if keep {
			nb.Value(pos)
		}
	}
	return nb.Build()
}

func sameRowID(def *catalog.Table, oldRaw, chVal []byte) (bool, error) {
	if !catalog.HasRowIDs(def) || def.Shared {
		return true, nil
	}
	oldRID, _, err := rowvalue.DecodeRowIDPrefix(oldRaw)
	if err != nil {
		return false, err
	}
	chRID, _, err := rowvalue.DecodeRowIDPrefix(chVal)
	if err != nil {
		return false, err
	}
	return oldRID == chRID || (oldRID != 0 && chRID == 0), nil
}

// claimantOf returns the first change of candidates whose row is the old row
// oldRaw, and none when no candidate has its row ID.
func claimantOf(def *catalog.Table, oldRaw []byte, changes []txn.RowChange, candidates []int) (opt.Val[int], error) {
	for _, i := range candidates {
		same, err := sameRowID(def, oldRaw, changes[i].Value)
		if err != nil {
			return opt.None[int](), err
		}
		if same {
			return opt.Some(i), nil
		}
	}
	return opt.None[int](), nil
}

func rebuildRemoveOne(
	def *catalog.Table,
	t *codec.Table,
	ch txn.RowChange,
	changes []txn.RowChange,
	candidates []int,
	removeNeed, probeNeed codec.Need,
	before func([]byte) ([]byte, bool, error),
	w txn.RowWriter,
	cw *changeWriter,
	cellAcct *account.Statement,
	probeMask []bool,
) (compact opt.Val[Change], claim opt.Val[rowClaim], err error) {
	oldRaw, found, err := before(ch.Key)
	if err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	if !found {
		if ch.Deleted {
			if err := w.DeleteRow(ch.Key, &rows{t: t, from: ch.Origin}); err != nil {
				return opt.None[Change](), opt.None[rowClaim](), err
			}
		}
		return opt.None[Change](), opt.None[rowClaim](), nil
	}
	claimant, err := claimantOf(def, oldRaw, changes, candidates)
	if err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	if n, ok := claimant.Get(); ok {
		if bytes.Equal(changes[n].Key, ch.Key) {
			return opt.None[Change](), opt.Some(rowClaim{change: n, kind: rowClaimInPlace}), nil
		}
		rowScope := cellAcct.Scope()
		defer rowScope.Release()
		st, err := t.DecodeStored(ch.Key, oldRaw)
		if err != nil {
			return opt.None[Change](), opt.None[rowClaim](), err
		}
		oldRow, err := st.Row(&originCellLookup{before: before, scope: rowScope, loaded: map[string][]byte{}}, probeNeed)
		if err != nil {
			return opt.None[Change](), opt.None[rowClaim](), err
		}
		if err := cw.removeRowAndCells(oldRow.Key(), oldRow.Marks()); err != nil {
			return opt.None[Change](), opt.None[rowClaim](), err
		}
		if err := cw.removeEntries(Change{Old: opt.Some(oldRow), N: -1}); err != nil {
			return opt.None[Change](), opt.None[rowClaim](), err
		}
		return opt.None[Change](), opt.Some(rowClaim{change: n, kind: rowClaimMoved}), nil
	}
	rowScope := cellAcct.Scope()
	defer rowScope.Release()
	st, err := t.DecodeStored(ch.Key, oldRaw)
	if err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	oldRow, err := st.Row(&originCellLookup{before: before, scope: rowScope, loaded: map[string][]byte{}}, removeNeed)
	if err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	if err := cw.removeRowAndCells(oldRow.Key(), oldRow.Marks()); err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	c := Change{Old: opt.Some(oldRow), N: -1}
	pc, err := cw.prepareOne(c, nil, nil, nil)
	if err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	if err := cw.removeSecondary(c, pc); err != nil {
		return opt.None[Change](), opt.None[rowClaim](), err
	}
	return opt.Some(cloneWithoutCells(c, probeMask)), opt.None[rowClaim](), nil
}

func (b Builder) rebuildOneRow(
	t *codec.Table,
	old, def *catalog.Table,
	name string,
	nameIdent dberr.Ident,
	ch txn.RowChange,
	claim rowClaimKind,
	hasHidden bool,
	prevNeed, chNeed codec.Need,
	newChecks []catalog.Check,
	hasNewDeleteHooks bool,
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
	if ch.Origin != nil {
		var found bool
		var err error
		prevRaw, found, err = before(ch.Origin)
		if err != nil {
			return Change{}, err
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
	if err := b.checkRowNewDeleteHooks(*t, hasNewDeleteHooks, *next, ch.Step); err != nil {
		return Change{}, err
	}
	c := Change{New: next, N: -1}
	if claim != rowClaimNone {
		prevRow, ok := prev.Get()
		if !ok || (catalog.HasRowIDs(def) && prevRow.RowID() != next.RowID() && (!def.Shared || prevRow.RowID() != 0)) {
			return Change{}, fmt.Errorf("rebuild row %x with claimed origin %x: pre-transaction row missing or row ID changed", ch.Key, ch.Origin)
		}
		c.Old = opt.Some(prevRow)
	}
	bufferedNew := rowLook.bufferedPayload
	if claim == rowClaimNone && ch.Origin != nil && !bytes.Equal(ch.Origin, ch.Key) {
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
			if defectOn(testport.DefectCellLostByBuildAgain) {
				rowLook.dropBufferedPuts(&pc.cells)
			}
			if err := cw.rebuilt(c, pc, written); err != nil {
				return Change{}, withStepIndex(err, ch.Step)
			}
			return cloneWithoutCells(c, probeMask), nil
		}
	}
	pc, err := cw.prepareOne(c, rowLook, bufferedNew, nil)
	if err != nil {
		return Change{}, err
	}
	switch claim {
	case rowClaimInPlace:
		if err := cw.removeSecondary(c, pc); err != nil {
			return Change{}, err
		}
		if err := cw.removeCellOps(pc.cells); err != nil {
			return Change{}, err
		}
	case rowClaimMoved:
		// Pass 1 already removed old table_row, row_cell, and UNIQUE entries.
		// Diff only row ID map / bitmap state so unchanged bits stay untouched.
		if err := cw.removeRowIDSecondary(c, pc); err != nil {
			return Change{}, err
		}
	case rowClaimNone:
	}
	if defectOn(testport.DefectCellLostByBuildAgain) {
		rowLook.dropBufferedPuts(&pc.cells)
	}
	if err := cw.rebuilt(c, pc, written); err != nil {
		return Change{}, withStepIndex(err, ch.Step)
	}
	return cloneWithoutCells(c, probeMask), nil
}
