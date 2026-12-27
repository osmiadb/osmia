package txmodel

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func cellTestTable(id catalog.ObjectID) *catalog.Table {
	def := catalog.NewTable(id)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		panic(err)
	}
	if _, err := def.AddColumn("note", types.Of(types.Int64)); err != nil {
		panic(err)
	}
	if _, err := def.AddColumn("body", types.Of(types.Bytes)); err != nil {
		panic(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		panic(err)
	}
	return def
}

func cellMark(payload []byte) rowvalue.Mark {
	return rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
	}
}

func encodeInlineField(dst []byte, colID catalog.ColumnID, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(colID))
	dst = binary.AppendUvarint(dst, uint64(len(payload))+1)
	return append(dst, payload...)
}

func encodeInt64Field(dst []byte, colID catalog.ColumnID, v int64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutVarint(buf[:], v)
	return encodeInlineField(dst, colID, buf[:n])
}

func buildMarkedRow(t *testing.T, tbl *catalog.Table, pk, note int64, bodyCol catalog.ColumnID, body []byte, marked bool) (rowKey, rowVal, cellKey []byte) {
	t.Helper()
	var err error
	rowKey, err = codec.Table{Def: tbl}.RowKey([]types.Value{types.Int64Value(pk)})
	if err != nil {
		t.Fatal(err)
	}
	rowVal = encodeInt64Field(nil, 2, note)
	if marked {
		rowVal = rowvalue.EncodeMarkField(rowVal, uint32(bodyCol), cellMark(body))
	} else {
		rowVal = encodeInlineField(rowVal, bodyCol, body)
	}
	cellKey, err = rowvalue.CellKey(rowKey, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}
	return rowKey, rowVal, cellKey
}

func runCellEntry(t *testing.T, m *Model, lsn logentry.LSN, muts ...logentry.Mutation) (*EntryChanges, []string, map[string]uint64) {
	t.Helper()
	ch, err := m.Decode(logentry.Entry{LSN: lsn, Mutations: muts})
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	var vs []string
	scenes := CheckCells(m, ch, func(inv, format string, args ...any) {
		vs = append(vs, inv+": "+fmt.Sprintf(format, args...))
	})
	return ch, vs, scenes
}

func newModelWithCellTable(t *testing.T, tbl *catalog.Table) *Model {
	t.Helper()
	m := NewModel(sqlmodel.DefaultTenantLayout())
	ch := NewEntryChanges()
	ch.Tables[tbl.ID] = tbl
	ch.Names["cells"] = tbl.ID
	if err := m.Apply(1, ch, nil); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestCheckCellsEntryCases(t *testing.T) {
	tbl := cellTestTable(70)
	bigA := bytes.Repeat([]byte("a"), 600)
	bigB := bytes.Repeat([]byte("b"), 600)
	small := bytes.Repeat([]byte("s"), 16)
	rk, rvA, ck := buildMarkedRow(t, tbl, 1, 1, 3, bigA, true)
	_, rvA2, _ := buildMarkedRow(t, tbl, 1, 2, 3, bigA, true)
	_, rvB, _ := buildMarkedRow(t, tbl, 1, 2, 3, bigB, true)
	_, rvSmall, _ := buildMarkedRow(t, tbl, 1, 2, 3, small, false)

	t.Run("put before row", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch, vs, scenes := runCellEntry(t, m, 2,
			logentry.TablePut{Key: ck, Value: bigA},
			logentry.TablePut{Key: rk, Value: rvA},
		)
		requireClean(t, vs)
		if scenes[SceneCellWritten] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellWritten)
		}
		if _, ok := ch.Stored[string(rk)]; !ok {
			t.Fatalf("row failed to decode with cell put before row: %v", ch.Broken)
		}
	})

	t.Run("put after row", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch, vs, scenes := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs)
		if scenes[SceneCellWritten] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellWritten)
		}
		if _, ok := ch.Stored[string(rk)]; !ok {
			t.Fatalf("row failed to decode with cell put after row: %v", ch.Broken)
		}
	})

	t.Run("kept cell", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		_, vs2, scenes := runCellEntry(t, m, 3,
			logentry.TablePut{Key: rk, Value: rvA2},
		)
		requireClean(t, vs2)
		if scenes[SceneCellKeptOnRowWrite] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellKeptOnRowWrite)
		}
	})

	t.Run("missing put", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch, vs, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
		)
		if len(vs) != 1 || !strings.Contains(vs[0], "TX-2:") || !strings.Contains(vs[0], hex.EncodeToString(ck)) {
			t.Fatalf("vs = %v, want 1 TX-2 naming cell %x", vs, ck)
		}
		entryVs := EntryRowViolationsWithModel(m, 2, ch)
		if len(entryVs) != 1 || entryVs[0].Invariant != "TX-5" || !strings.Contains(entryVs[0].Message, hex.EncodeToString(ck)) {
			t.Fatalf("EntryRowViolationsWithModel = %v, want 1 TX-5 naming cell %x", entryVs, ck)
		}
	})

	t.Run("missing delete on shrink", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		_, vs2, _ := runCellEntry(t, m, 3,
			logentry.TablePut{Key: rk, Value: rvSmall},
		)
		if len(vs2) != 1 || !strings.Contains(vs2[0], "TX-2:") || !strings.Contains(vs2[0], hex.EncodeToString(ck)) {
			t.Fatalf("vs = %v, want 1 TX-2 naming cell %x", vs2, ck)
		}
		_, vsClean, scenes := runCellEntry(t, m, 3,
			logentry.TablePut{Key: rk, Value: rvSmall},
			logentry.TableDelete{Key: ck},
		)
		requireClean(t, vsClean)
		if scenes[SceneCellDeletedOnShrink] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellDeletedOnShrink)
		}
	})

	t.Run("needless put on unchanged mark", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		_, vs2, _ := runCellEntry(t, m, 3,
			logentry.TablePut{Key: rk, Value: rvA2},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		if len(vs2) != 1 || !strings.Contains(vs2[0], "TX-2:") || !strings.Contains(vs2[0], hex.EncodeToString(ck)) {
			t.Fatalf("vs = %v, want 1 TX-2 naming cell %x", vs2, ck)
		}
	})

	t.Run("same-length replacement missing put and wrong digest", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		_, vsMissing, _ := runCellEntry(t, m, 3, logentry.TablePut{Key: rk, Value: rvB})
		if len(vsMissing) != 1 || !strings.Contains(vsMissing[0], hex.EncodeToString(ck)) {
			t.Fatalf("vsMissing = %v, want 1 TX-2 naming %x", vsMissing, ck)
		}
		_, vsDigest, _ := runCellEntry(t, m, 3,
			logentry.TablePut{Key: rk, Value: rvB},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		if len(vsDigest) != 1 || !strings.Contains(vsDigest[0], "SHA-256") || !strings.Contains(vsDigest[0], hex.EncodeToString(ck)) {
			t.Fatalf("vsDigest = %v, want 1 TX-2 SHA-256 mismatch naming %x", vsDigest, ck)
		}
	})

	t.Run("drop column deletes cell on next write and raw copy preserves mark", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		dropped := tbl.Clone()
		dropped.Columns = dropped.Columns[:2]
		chDrop := NewEntryChanges()
		chDrop.Tables[dropped.ID] = dropped
		if err := m.Apply(3, chDrop, nil); err != nil {
			t.Fatal(err)
		}
		// Raw copy (such as SHARED row-ID backfill) keeping the dropped column's mark.
		rawCopy := codec.PrependRowID(rvA, ids.RowID(9))
		_, vsCopy, _ := runCellEntry(t, m, 4, logentry.TablePut{Key: rk, Value: rawCopy})
		requireClean(t, vsCopy)

		// Next normal row write removes the dropped column's field and cell.
		rvAfterDrop := encodeInt64Field(nil, 2, 7)
		_, vsMissDel, _ := runCellEntry(t, m, 4, logentry.TablePut{Key: rk, Value: rvAfterDrop})
		if len(vsMissDel) != 1 || !strings.Contains(vsMissDel[0], hex.EncodeToString(ck)) {
			t.Fatalf("vsMissDel = %v, want 1 TX-2 naming %x", vsMissDel, ck)
		}
		_, vsOk, scenes := runCellEntry(t, m, 4,
			logentry.TablePut{Key: rk, Value: rvAfterDrop},
			logentry.TableDelete{Key: ck},
		)
		requireClean(t, vsOk)
		if scenes[SceneCellDeletedAfterDropColumn] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellDeletedAfterDropColumn)
		}
	})

	t.Run("truncate and insert in same entry requires fresh cell put", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		rowSpan := tablekey.TableRowGroupSpan(tbl.ID)
		cellSpan := tablekey.RowCellGroupSpan(tbl.ID)
		chNoPut, vsNoPut, _ := runCellEntry(t, m, 3,
			logentry.TableDeleteRange{Lower: rowSpan.Start, Upper: rowSpan.End},
			logentry.TableDeleteRange{Lower: cellSpan.Start, Upper: cellSpan.End},
			logentry.TablePut{Key: rk, Value: rvA},
		)
		if len(vsNoPut) != 1 || !strings.Contains(vsNoPut[0], hex.EncodeToString(ck)) {
			t.Fatalf("vsNoPut = %v, want 1 TX-2 naming %x", vsNoPut, ck)
		}
		entryVs := EntryRowViolationsWithModel(m, 3, chNoPut)
		if len(entryVs) != 1 || entryVs[0].Invariant != "TX-5" || !strings.Contains(entryVs[0].Message, hex.EncodeToString(ck)) {
			t.Fatalf("EntryRowViolationsWithModel(Case A) = %v, want 1 TX-5 naming %x", entryVs, ck)
		}
		chWithPut, vsWithPut, scenes := runCellEntry(t, m, 3,
			logentry.TableDeleteRange{Lower: rowSpan.Start, Upper: rowSpan.End},
			logentry.TableDeleteRange{Lower: cellSpan.Start, Upper: cellSpan.End},
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vsWithPut)
		if len(chWithPut.Broken) != 0 {
			t.Fatalf("chWithPut.Broken = %v, want none", chWithPut.Broken)
		}
		if scenes[SceneCellWritten] != 1 {
			t.Fatalf("scenes = %v, want %s=1", scenes, SceneCellWritten)
		}
	})

	t.Run("cell range delete only with unchanged mark requires fresh cell put", func(t *testing.T) {
		m := newModelWithCellTable(t, tbl)
		ch1, vs1, _ := runCellEntry(t, m, 2,
			logentry.TablePut{Key: rk, Value: rvA},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vs1)
		if err := m.Apply(2, ch1, nil); err != nil {
			t.Fatal(err)
		}
		cellSpan := tablekey.RowCellGroupSpan(tbl.ID)
		chNoPut, vsNoPut, scenesNoPut := runCellEntry(t, m, 3,
			logentry.TableDeleteRange{Lower: cellSpan.Start, Upper: cellSpan.End},
			logentry.TablePut{Key: rk, Value: rvA2},
		)
		if len(vsNoPut) != 1 || !strings.Contains(vsNoPut[0], "is missing for mark on table_row") || !strings.Contains(vsNoPut[0], hex.EncodeToString(ck)) {
			t.Fatalf("vsNoPut = %v, want 1 TX-2 missing put naming %x", vsNoPut, ck)
		}
		if scenesNoPut[SceneCellKeptOnRowWrite] != 0 {
			t.Fatalf("scenesNoPut = %v, want %s=0", scenesNoPut, SceneCellKeptOnRowWrite)
		}
		entryVs := EntryRowViolationsWithModel(m, 3, chNoPut)
		if len(entryVs) != 1 || entryVs[0].Invariant != "TX-5" || !strings.Contains(entryVs[0].Message, hex.EncodeToString(ck)) {
			t.Fatalf("EntryRowViolationsWithModel(Case B) = %v, want 1 TX-5 naming %x", entryVs, ck)
		}
		chWithPut, vsWithPut, scenesWithPut := runCellEntry(t, m, 3,
			logentry.TableDeleteRange{Lower: cellSpan.Start, Upper: cellSpan.End},
			logentry.TablePut{Key: rk, Value: rvA2},
			logentry.TablePut{Key: ck, Value: bigA},
		)
		requireClean(t, vsWithPut)
		if len(chWithPut.Broken) != 0 {
			t.Fatalf("chWithPut.Broken = %v, want none", chWithPut.Broken)
		}
		if scenesWithPut[SceneCellWritten] != 1 || scenesWithPut[SceneCellKeptOnRowWrite] != 0 {
			t.Fatalf("scenesWithPut = %v, want %s=1 and %s=0", scenesWithPut, SceneCellWritten, SceneCellKeptOnRowWrite)
		}
	})
}
