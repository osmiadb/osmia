package rowwrite

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type cellPut struct {
	key     []byte
	payload []byte
}

type cellOps struct {
	deletes [][]byte
	puts    []cellPut
}

type tableWriterLookup struct {
	w    TableWriter
	src  catalog.ReadSource
	acct *account.Statement
}

func (l tableWriterLookup) Lookup(key []byte) ([]byte, bool, error) {
	val, found, err := l.w.Get(l.src, key)
	if err != nil {
		return nil, false, err
	}
	if l.acct != nil {
		if err := l.acct.Pass(len(key) + len(val)); err != nil {
			return nil, false, err
		}
	}
	return val, found, nil
}

func findCell(cells []codec.Cell, id catalog.ColumnID) (codec.Cell, bool) {
	for _, c := range cells {
		if c.ColumnID == id {
			return c, true
		}
	}
	return codec.Cell{}, false
}

func findMark(marks []codec.ColumnMark, id catalog.ColumnID) (rowvalue.Mark, bool) {
	for _, m := range marks {
		if m.ColumnID == id {
			return m.Mark, true
		}
	}
	return rowvalue.Mark{}, false
}

// cells derives the exact row_cell deletes and puts for c from the marks of
// its old row and its new row. For a delete or a PK/tenant move, every old
// mark is deleted; for an in-place update, identical (encodedLength, SHA-256)
// marks produce zero cell writes and removed/shrunk/NULL/dropped marks are
// deleted. When a new mark needs its payload (new, changed, or moved) it is
// resolved from c.New.Cells(), then bufferedNew (for BuildAgain), then oldLook
// at the old cell key (for untouched moved columns). Only payloads loaded from
// oldLook are passed to charge.
func (cw *changeWriter) cells(
	c Change,
	oldLook codec.Lookup,
	bufferedNew func(catalog.ColumnID) ([]byte, bool),
	charge func(int) error,
) (cellOps, error) {
	old, hasOld := c.Old.Get()
	var oldMarks []codec.ColumnMark
	var oldKey []byte
	if hasOld {
		oldMarks = old.Marks()
		oldKey = old.Key()
	}
	next, hasNew := c.New.Get()
	var ops cellOps
	if !hasNew {
		for _, om := range oldMarks {
			ck, err := rowvalue.CellKey(oldKey, uint32(om.ColumnID))
			if err != nil {
				return cellOps{}, err
			}
			ops.deletes = append(ops.deletes, ck)
		}
		return ops, nil
	}
	moves := c.moves()
	newKey := next.Key()
	var newMarks []codec.ColumnMark
	if err := rowvalue.WalkMarks(next.Value(), func(cid uint32, m rowvalue.Mark) error {
		newMarks = append(newMarks, codec.ColumnMark{ColumnID: catalog.ColumnID(cid), Mark: m})
		return nil
	}); err != nil {
		return cellOps{}, err
	}
	for _, om := range oldMarks {
		if !moves {
			if _, stillMarked := findMark(newMarks, om.ColumnID); stillMarked {
				continue
			}
			_, live := cw.t.Def.ColumnIndex(om.ColumnID)
			if live && defectOn(testport.DefectCellKeptOnShrink) {
				continue
			}
			if !live && defectOn(testport.DefectCellKeptAfterDropColumn) {
				continue
			}
		}
		oldCK, err := rowvalue.CellKey(oldKey, uint32(om.ColumnID))
		if err != nil {
			return cellOps{}, err
		}
		ops.deletes = append(ops.deletes, oldCK)
	}
	newCells := next.row.Cells()
	for _, nm := range newMarks {
		om, hadOld := findMark(oldMarks, nm.ColumnID)
		if !moves && hadOld && om.EncodedLength == nm.Mark.EncodedLength && (defectOn(testport.DefectCellComparedByLength) || om.SHA256 == nm.Mark.SHA256) {
			continue
		}
		newCK, err := rowvalue.CellKey(newKey, uint32(nm.ColumnID))
		if err != nil {
			return cellOps{}, err
		}
		var payload []byte
		switch cell, ok := findCell(newCells, nm.ColumnID); {
		case ok:
			payload = cell.Payload
		case bufferedNew != nil:
			bp, bok := bufferedNew(nm.ColumnID)
			if bok {
				payload = bp
				break
			}
			if !moves || !hadOld {
				return cellOps{}, fmt.Errorf("write row_cell for table %d column %d: missing payload for mark", cw.t.Def.ID, nm.ColumnID)
			}
			oldCK, kerr := rowvalue.CellKey(oldKey, uint32(nm.ColumnID))
			if kerr != nil {
				return cellOps{}, kerr
			}
			loaded, lerr := codec.LoadCell(oldLook, oldCK, om)
			if lerr != nil {
				return cellOps{}, lerr
			}
			if charge != nil {
				if cerr := charge(len(loaded)); cerr != nil {
					return cellOps{}, cerr
				}
			}
			payload = loaded
		case moves && hadOld:
			oldCK, kerr := rowvalue.CellKey(oldKey, uint32(nm.ColumnID))
			if kerr != nil {
				return cellOps{}, kerr
			}
			loaded, lerr := codec.LoadCell(oldLook, oldCK, om)
			if lerr != nil {
				return cellOps{}, lerr
			}
			if charge != nil {
				if cerr := charge(len(loaded)); cerr != nil {
					return cellOps{}, cerr
				}
			}
			payload = loaded
		default:
			return cellOps{}, fmt.Errorf("write row_cell for table %d column %d: missing payload for mark", cw.t.Def.ID, nm.ColumnID)
		}
		ops.puts = append(ops.puts, cellPut{key: newCK, payload: payload})
	}
	return ops, nil
}

func (cw *changeWriter) removeCellOps(ops cellOps) error {
	for _, ck := range ops.deletes {
		if err := cw.w.Delete(ck); err != nil {
			return err
		}
		if err := cw.pass(len(ck)); err != nil {
			return err
		}
	}
	return nil
}

func (cw *changeWriter) addCellOps(ops cellOps) error {
	for _, cp := range ops.puts {
		if err := cw.w.Put(cp.key, cp.payload); err != nil {
			return err
		}
		if err := cw.pass(len(cp.key) + len(cp.payload)); err != nil {
			return err
		}
	}
	return nil
}

func (cw *changeWriter) removeRowAndCells(oldKey []byte, marks []codec.ColumnMark) error {
	if err := cw.w.DeleteRow(oldKey, &rows{t: cw.t, from: oldKey}); err != nil {
		return err
	}
	if err := cw.pass(len(oldKey)); err != nil {
		return err
	}
	for _, m := range marks {
		ck, err := rowvalue.CellKey(oldKey, uint32(m.ColumnID))
		if err != nil {
			return err
		}
		if err := cw.w.Delete(ck); err != nil {
			return err
		}
		if err := cw.pass(len(ck)); err != nil {
			return err
		}
	}
	return nil
}

func (cw *changeWriter) prepareOne(
	ch Change,
	oldLook codec.Lookup,
	bufferedNew func(catalog.ColumnID) ([]byte, bool),
	charge func(int) error,
) (preparedChange, error) {
	var pc preparedChange
	var err error
	if cw.ids {
		old, hasOld := ch.Old.Get()
		if hasOld {
			oldRow := old.Row()
			if old.RowID() == 0 && !cw.t.Def.Shared {
				return preparedChange{}, fmt.Errorf("change a row of the table %d, which has row IDs: the old row has no row ID", cw.t.Def.ID)
			}
			kt, _, kerr := codec.RowKeyTenantAndPK(cw.t.Def, &oldRow)
			if kerr != nil {
				return preparedChange{}, kerr
			}
			pc.oldKt = kt
			if old.RowID() != 0 {
				if pc.oldEnc, err = cw.encode(oldRow.Values); err != nil {
					return preparedChange{}, err
				}
			}
		}
		next, hasNew := ch.New.Get()
		if hasNew {
			kt, pkBytes, kerr := codec.RowKeyTenantAndPK(cw.t.Def, &next.row)
			if kerr != nil {
				return preparedChange{}, kerr
			}
			pc.newKt, pc.newPK = kt, pkBytes
			if pc.newEnc, err = cw.encode(next.Values()); err != nil {
				return preparedChange{}, err
			}
		}
		pc.sameTen = hasOld && hasNew && pc.oldKt == pc.newKt
	}
	pc.cells, err = cw.cells(ch, oldLook, bufferedNew, charge)
	if err != nil {
		return preparedChange{}, err
	}
	return pc, nil
}

// cloneWithoutCells returns a compact Change retaining only key, row ID, and
// probe-column values for unique/link verification after a row's cell payloads
// have been written and released.
func cloneWithoutCells(c Change, probeCols []bool) Change {
	out := Change{N: c.N}
	if old, ok := c.Old.Get(); ok {
		out.Old = opt.Some(old.Compact(probeCols))
	}
	if next, ok := c.New.Get(); ok {
		vals := make([]types.Value, len(next.Values()))
		for i, v := range next.Values() {
			if i < len(probeCols) && probeCols[i] {
				vals[i] = v
				continue
			}
			// Leave only probe/key columns materialized; non-probe columns
			// are never read by unique or link probes.
			vals[i] = types.HoleValue(0)
		}
		out.New = opt.Some(CheckedRow{row: codec.NewCoverRow(vals, next.Key(), next.RowID()), valid: true})
	}
	return out
}
