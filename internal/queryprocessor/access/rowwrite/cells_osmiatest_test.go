//go:build osmiatest

package rowwrite

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type countingCellLookup struct {
	data  map[string][]byte
	reads int
}

func (l *countingCellLookup) Lookup(key []byte) ([]byte, bool, error) {
	l.reads++
	v, ok := l.data[string(key)]
	return v, ok, nil
}

func newCellTestTable(t *testing.T, withTenant bool) codec.Table {
	t.Helper()
	tbl := catalog.NewTable(91)
	if withTenant {
		tid, err := tbl.AddColumn("tn", types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		tbl.TenantColumn = tid
		tbl.TenantType = typestest.TenantTypeID
	}
	pk, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("payload", typestest.Nullable(types.Of(types.Bytes))); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("note", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	return codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
}

func rowCellKeys(t *testing.T, w *sink) []string {
	t.Helper()
	var out []string
	for k := range w.puts {
		if len(k) > 0 && k[0] == 0x2c {
			out = append(out, k)
		}
	}
	return out
}

func TestCellWriterTransitionsAndNoOpAndMoves(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	bigA := bytes.Repeat([]byte("A"), int(codec.CellMinimum)+100)
	bigB := bytes.Repeat([]byte("B"), int(codec.CellMinimum)+200)
	small := []byte("tiny")

	encode := func(id int64, payload types.Value, note int64) codec.Row {
		r, err := codec.EncodeOmit(tbl, []types.Value{types.Int64Value(id), payload, types.Int64Value(note)}, nil)
		if err != nil {
			t.Fatalf("EncodeOmit: %v", err)
		}
		return r
	}
	decodeKV := func(w *sink, key []byte) codec.KVRow {
		val, ok := w.puts[string(key)]
		if !ok {
			t.Fatalf("missing table_row %x", key)
		}
		st, err := tbl.DecodeStored(key, val)
		if err != nil {
			t.Fatal(err)
		}
		kv, err := st.Row(&countingCellLookup{data: w.puts}, codec.Every())
		if err != nil {
			t.Fatal(err)
		}
		return kv.WithoutRaw()
	}

	w := newSink()
	// 1. Inline -> inline (0 cell puts, 0 cell deletes).
	rInline := encode(1, types.BytesValue(string(small)), 1)
	if len(rInline.Cells()) != 0 {
		t.Fatalf("inline row emitted %d cells", len(rInline.Cells()))
	}
	cw, err := newChangeWriter(w, acct, &tbl, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.PutRow(rInline.Key(), rInline.Value(), &rows{t: &tbl}); err != nil {
		t.Fatal(err)
	}
	if len(rowCellKeys(t, w)) != 0 {
		t.Fatalf("expected 0 row_cell entries for inline insert, got %d", len(rowCellKeys(t, w)))
	}

	// 2. Inline -> cell (1 put, 0 deletes).
	old1 := decodeKV(w, rInline.Key())
	rBigA := encode(1, types.BytesValue(string(bigA)), 2)
	if len(rBigA.Cells()) != 1 {
		t.Fatalf("bigA row emitted %d cells, want 1", len(rBigA.Cells()))
	}
	ops, err := cw.cells(Change{Old: opt.Some(old1), New: &rBigA}, &countingCellLookup{data: w.puts}, nil, nil)
	if err != nil || len(ops.puts) != 1 || len(ops.deletes) != 0 {
		t.Fatalf("inline->cell ops = (puts:%d dels:%d, %v), want (1, 0, nil)", len(ops.puts), len(ops.deletes), err)
	}
	if err := w.PutRow(rBigA.Key(), rBigA.Value(), &rows{t: &tbl, from: rBigA.Key()}); err != nil {
		t.Fatal(err)
	}
	if err := cw.addCellOps(ops); err != nil {
		t.Fatal(err)
	}

	// 3. Cell -> same cell (equal length + SHA-256 -> 0 reads, 0 puts, 0 deletes).
	oldBigA := decodeKV(w, rBigA.Key())
	rBigASame := encode(1, types.BytesValue(string(bigA)), 3)
	look := &countingCellLookup{data: w.puts}
	ops, err = cw.cells(Change{Old: opt.Some(oldBigA), New: &rBigASame}, look, nil, nil)
	if err != nil || len(ops.puts) != 0 || len(ops.deletes) != 0 || look.reads != 0 {
		t.Fatalf("cell->same cell ops = (puts:%d dels:%d reads:%d, %v), want (0, 0, 0, nil)", len(ops.puts), len(ops.deletes), look.reads, err)
	}
	same, err := codec.SameStoredColumn(oldBigA, rBigASame, 1, look)
	if err != nil || !same || look.reads != 0 {
		t.Fatalf("no-op SameStoredColumn = (%v, %v) reads=%d, want (true, nil) reads=0", same, err, look.reads)
	}

	// 4. Cell -> changed cell (1 put, 0 deletes).
	rBigB := encode(1, types.BytesValue(string(bigB)), 4)
	look.reads = 0
	ops, err = cw.cells(Change{Old: opt.Some(oldBigA), New: &rBigB}, look, nil, nil)
	if err != nil || len(ops.puts) != 1 || len(ops.deletes) != 0 {
		t.Fatalf("cell->changed ops = (puts:%d dels:%d, %v), want (1, 0, nil)", len(ops.puts), len(ops.deletes), err)
	}
	if err := w.PutRow(rBigB.Key(), rBigB.Value(), &rows{t: &tbl, from: rBigB.Key()}); err != nil {
		t.Fatal(err)
	}
	if err := cw.addCellOps(ops); err != nil {
		t.Fatal(err)
	}

	// 5. Cell -> inline/NULL/dropped (0 puts, 1 delete).
	oldBigB := decodeKV(w, rBigB.Key())
	for _, tc := range []struct {
		name string
		val  types.Value
	}{
		{"shrink_inline", types.BytesValue(string(small))},
		{"null", types.Null()},
	} {
		next := encode(1, tc.val, 5)
		ops, err = cw.cells(Change{Old: opt.Some(oldBigB), New: &next}, look, nil, nil)
		if err != nil || len(ops.puts) != 0 || len(ops.deletes) != 1 {
			t.Fatalf("cell->%s ops = (puts:%d dels:%d, %v), want (0, 1, nil)", tc.name, len(ops.puts), len(ops.deletes), err)
		}
	}

	// 6. Delete row (0 puts, 1 delete per mark).
	ops, err = cw.cells(Change{Old: opt.Some(oldBigB)}, look, nil, nil)
	if err != nil || len(ops.puts) != 0 || len(ops.deletes) != 1 {
		t.Fatalf("delete row ops = (puts:%d dels:%d, %v), want (0, 1, nil)", len(ops.puts), len(ops.deletes), err)
	}

	// PK swap: id=1 (bigA) <-> id=2 (bigB) with untouched cell payloads.
	swapStore := newSink()
	r1 := encode(1, types.BytesValue(string(bigA)), 10).WithRowID(1)
	r2 := encode(2, types.BytesValue(string(bigB)), 20).WithRowID(2)
	cwSwap, err := newChangeWriter(swapStore, acct, &tbl, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []*codec.Row{&r1, &r2} {
		if err := swapStore.PutRow(r.Key(), codec.PrependRowID(r.Value(), r.RowID()), &rows{t: &tbl}); err != nil {
			t.Fatal(err)
		}
		for _, c := range r.Cells() {
			ck, err := rowvalue.CellKey(r.Key(), uint32(c.ColumnID))
			if err != nil {
				t.Fatal(err)
			}
			if err := swapStore.Put(ck, c.Payload); err != nil {
				t.Fatal(err)
			}
		}
	}
	kv1 := decodeKV(swapStore, r1.Key())
	kv2 := decodeKV(swapStore, r2.Key())
	new1 := encode(2, types.BytesValue(string(bigA)), 10).WithRowID(1)
	new2 := encode(1, types.BytesValue(string(bigB)), 20).WithRowID(2)
	swapLook := &countingCellLookup{data: swapStore.puts}
	swapChanges := []Change{
		{Old: opt.Some(kv1), New: &new1, N: 0},
		{Old: opt.Some(kv2), New: &new2, N: 1},
	}
	prep, err := cwSwap.prepare(swapChanges, swapLook, heldScope{acct: acct})
	if err != nil {
		t.Fatal(err)
	}
	for i, ch := range swapChanges {
		if err := cwSwap.remove(ch, prep[i]); err != nil {
			t.Fatal(err)
		}
	}
	for i, ch := range swapChanges {
		if err := cwSwap.add(ch, prep[i], nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := codec.VerifyRowCells(func(lo, hi []byte, fn func(k, v []byte) error) error {
		for k, v := range swapStore.puts {
			if bytes.Compare([]byte(k), lo) >= 0 && (hi == nil || bytes.Compare([]byte(k), hi) < 0) {
				if err := fn([]byte(k), v); err != nil {
					return err
				}
			}
		}
		return nil
	}, func(k []byte) ([]byte, bool, error) {
		v, ok := swapStore.puts[string(k)]
		return v, ok, nil
	}); err != nil {
		t.Fatalf("VerifyRowCells after PK swap: %v", err)
	}
	got1 := decodeKV(swapStore, r1.Key())
	got2 := decodeKV(swapStore, r2.Key())
	if got1.Values()[1].AsBytes() != string(bigB) || got2.Values()[1].AsBytes() != string(bigA) {
		t.Fatalf("PK swap corrupted payloads: pk1 len=%d pk2 len=%d", len(got1.Values()[1].AsBytes()), len(got2.Values()[1].AsBytes()))
	}

	// Tenant move: tenant-a -> tenant-b deletes old cell and writes new cell.
	ttbl := newCellTestTable(t, true)
	tenA, err := tenant.Parse(typestest.TenantTypeID, "tenant-a", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tenB, err := tenant.Parse(typestest.TenantTypeID, "tenant-b", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	ttbl.Tenant = tenA
	taRow, err := codec.EncodeOmit(ttbl, []types.Value{types.StringValue("tenant-a"), types.Int64Value(1), types.BytesValue(string(bigA)), types.Int64Value(7)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	taRow = taRow.WithRowID(1)
	tStore := newSink()
	if err := tStore.PutRow(taRow.Key(), codec.PrependRowID(taRow.Value(), taRow.RowID()), &rows{t: &ttbl}); err != nil {
		t.Fatal(err)
	}
	oldCK, err := rowvalue.CellKey(taRow.Key(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := tStore.Put(oldCK, taRow.Cells()[0].Payload); err != nil {
		t.Fatal(err)
	}
	stTA, err := ttbl.DecodeStored(taRow.Key(), tStore.puts[string(taRow.Key())])
	if err != nil {
		t.Fatal(err)
	}
	kvTA, err := stTA.Row(&countingCellLookup{data: tStore.puts}, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	ttbl.Tenant = tenB
	tbRow, err := codec.EncodeOmit(ttbl, []types.Value{types.StringValue("tenant-b"), types.Int64Value(1), types.BytesValue(string(bigA)), types.Int64Value(7)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tbRow = tbRow.WithRowID(2)
	cwTen, err := newChangeWriter(tStore, acct, &ttbl, nil)
	if err != nil {
		t.Fatal(err)
	}
	tCh := Change{Old: opt.Some(kvTA.WithoutRaw()), New: &tbRow, N: 0}
	tPrep, err := cwTen.prepare([]Change{tCh}, &countingCellLookup{data: tStore.puts}, heldScope{acct: acct})
	if err != nil {
		t.Fatal(err)
	}
	if len(tPrep[0].cells.deletes) != 1 || len(tPrep[0].cells.puts) != 1 {
		t.Fatalf("tenant move cell ops = (dels:%d puts:%d), want (1, 1)", len(tPrep[0].cells.deletes), len(tPrep[0].cells.puts))
	}
	if err := cwTen.remove(tCh, tPrep[0]); err != nil {
		t.Fatal(err)
	}
	if err := cwTen.add(tCh, tPrep[0], nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, still := tStore.puts[string(oldCK)]; still {
		t.Fatalf("tenant move left old cell %x", oldCK)
	}
	newCK, err := rowvalue.CellKey(tbRow.Key(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := tStore.puts[string(newCK)]; !exists {
		t.Fatalf("tenant move missed new cell %x", newCK)
	}
}

func TestStructDroppedFieldSameStoredColumnAndLoadCellCorruption(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	// Build a Struct type with field 1 (a INT64) and field 2 (b BYTES), insert a
	// row with a large field 2 (causing an external cell), then drop field 2.
	sFull, err := types.StructOf([]types.Field{
		{ID: 1, Name: "a", Type: types.Of(types.Int64)},
		{ID: 2, Name: "b", Type: types.Of(types.Bytes)},
	})
	if err != nil {
		t.Fatal(err)
	}
	defFull := catalog.NewTable(92)
	pkID, err := defFull.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	stID, err := defFull.AddColumn("st", sFull)
	if err != nil {
		t.Fatal(err)
	}
	defFull.Columns[1].MaxFieldID = 2
	if err := defFull.SetPrimaryKey("t_pkey", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	tblFull := codec.Prepare(catalog.TableRef{Def: defFull, Name: "public.s"})
	valFull := types.StructValue([]types.Value{
		types.Int64Value(7),
		types.BytesValue(string(bytes.Repeat([]byte("z"), int(codec.CellMinimum)+512))),
	})
	rFull, err := codec.EncodeOmit(tblFull, []types.Value{types.Int64Value(1), valFull}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rFull.Cells()) != 1 {
		t.Fatalf("expected 1 external struct cell, got %d", len(rFull.Cells()))
	}
	ck, err := rowvalue.CellKey(rFull.Key(), uint32(stID))
	if err != nil {
		t.Fatal(err)
	}
	store := map[string][]byte{string(ck): rFull.Cells()[0].Payload}

	// Schema after dropping field 2 ("b").
	sDropped, err := types.StructOf([]types.Field{
		{ID: 1, Name: "a", Type: types.Of(types.Int64)},
	})
	if err != nil {
		t.Fatal(err)
	}
	defDrop := defFull.Clone()
	defDrop.Columns[1].Type = sDropped
	defDrop.Columns[1].MaxFieldID = 2
	tblDrop := codec.Prepare(catalog.TableRef{Def: defDrop, Name: "public.s"})

	st, err := tblDrop.DecodeStored(rFull.Key(), rFull.Value())
	if err != nil {
		t.Fatal(err)
	}
	look := &countingCellLookup{data: store}
	oldKV, err := st.Row(look, codec.NewNeed(2).Value(0).Build())
	if err != nil {
		t.Fatal(err)
	}
	if look.reads != 0 {
		t.Fatalf("unread struct cell caused %d reads, want 0", look.reads)
	}
	valClean := types.StructValue([]types.Value{types.Int64Value(7)})
	next, err := codec.EncodeFrom(tblDrop, oldKV, []types.Value{types.Int64Value(1), valClean}, []bool{false, true}, nil, look)
	if err != nil {
		t.Fatal(err)
	}
	look.reads = 0
	same, err := codec.SameStoredColumn(oldKV, next, 1, look)
	if err != nil {
		t.Fatalf("SameStoredColumn: %v", err)
	}
	if !same {
		t.Fatalf("SameStoredColumn = false, want true when only dropped struct field differs")
	}
	if look.reads != 1 {
		t.Fatalf("SameStoredColumn performed %d cell reads, want exactly 1", look.reads)
	}

	// Unread, unassigned struct column with dropped fields strips the residual
	// bytes in EncodeFrom so a 20 MiB dropped field + 14 MiB live field fits
	// inside the 32 MiB row limit.
	const liveLen = 14 << 20
	const droppedLen = 20 << 20
	valHuge := types.StructValue([]types.Value{
		types.Int64Value(7),
		types.BytesValue(string(bytes.Repeat([]byte("d"), droppedLen))),
	})
	rHuge, err := codec.EncodeOmit(tblFull, []types.Value{types.Int64Value(2), valHuge}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defDropWithPad := defDrop.Clone()
	if _, err := defDropWithPad.AddColumn("pad", typestest.Nullable(types.Of(types.Bytes))); err != nil {
		t.Fatal(err)
	}
	tblDropPad := codec.Prepare(catalog.TableRef{Def: defDropWithPad, Name: "public.s"})
	hugeCK, err := rowvalue.CellKey(rHuge.Key(), uint32(stID))
	if err != nil {
		t.Fatal(err)
	}
	hugeStore := map[string][]byte{string(hugeCK): rHuge.Cells()[0].Payload}
	hugeRaw := rHuge.Value()
	// Append NULL field for newly added pad column (col 3) so DecodeStored accepts it.
	hugeRaw = append(hugeRaw, 3, 0)
	stHuge, err := tblDropPad.DecodeStored(rHuge.Key(), hugeRaw)
	if err != nil {
		t.Fatal(err)
	}
	oldHuge, err := stHuge.Row(&countingCellLookup{data: hugeStore}, codec.NewNeed(3).Value(0).Build())
	if err != nil {
		t.Fatal(err)
	}
	rStripped, err := codec.EncodeFrom(tblDropPad, oldHuge, []types.Value{types.Int64Value(2), types.HoleValue(0), types.BytesValue(string(bytes.Repeat([]byte("p"), liveLen)))}, []bool{false, false, true}, nil, &countingCellLookup{data: hugeStore})
	if err != nil {
		t.Fatalf("EncodeFrom must strip dropped fields from external struct cell and fit under 32 MiB: %v", err)
	}
	if rowvalue.CountedValueSize(rStripped.Value()) >= 20<<20 {
		t.Fatalf("stripped row counted size %d still includes dropped struct bytes", rowvalue.CountedValueSize(rStripped.Value()))
	}

	// Verify LoadCell catches missing, wrong-length, and SHA-256 corruption.
	orig := rFull.Cells()[0].Payload
	mark := rFull.Cells()[0].Mark
	if _, err := codec.LoadCell(&countingCellLookup{data: map[string][]byte{}}, ck, mark); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("missing cell err = %v, want ErrDataCorrupted", err)
	}
	if _, err := codec.LoadCell(&countingCellLookup{data: map[string][]byte{string(ck): orig[:len(orig)-1]}}, ck, mark); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("wrong-length cell err = %v, want ErrDataCorrupted", err)
	}
	corrupted := bytes.Clone(orig)
	corrupted[len(corrupted)-1] ^= 0xff
	if sum := sha256.Sum256(corrupted); sum == mark.SHA256 {
		t.Fatal("failed to corrupt digest")
	}
	if _, err := codec.LoadCell(&countingCellLookup{data: map[string][]byte{string(ck): corrupted}}, ck, mark); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("corrupted SHA-256 cell err = %v, want ErrDataCorrupted", err)
	}
	_ = ids.ColumnID(0)
	_ = binary.BigEndian
}
