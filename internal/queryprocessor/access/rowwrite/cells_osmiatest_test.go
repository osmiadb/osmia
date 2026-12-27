//go:build osmiatest

package rowwrite

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
}

type rebuildOrderSink struct {
	*sink
	onPutRow func(key []byte)
}

func (s *rebuildOrderSink) IsDropped([]byte) bool              { return false }
func (s *rebuildOrderSink) TouchesTable(catalog.ObjectID) bool { return false }
func (s *rebuildOrderSink) PutRow(k, v []byte, r txn.Rows) error {
	if s.onPutRow != nil {
		s.onPutRow(k)
	}
	return s.sink.PutRow(k, v, r)
}
func (s *rebuildOrderSink) RecordRebuildRead(catalog.ReadSource, commitrequest.Range, opt.Val[int]) error {
	return nil
}

func TestBuildAgainStreamingIndexedArrayNoPreload(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	defOld := catalog.NewTable(93)
	pkID, err := defOld.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	arrType, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	arrID, err := defOld.AddColumn("arr", arrType)
	if err != nil {
		t.Fatal(err)
	}
	if err := defOld.SetPrimaryKey("t_pkey", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddIndex(arrID); err != nil {
		t.Fatal(err)
	}
	tblOld := codec.Prepare(catalog.TableRef{Def: defOld, Name: "public.arr_stream"})
	defNew := defOld.Clone()
	if _, err := defNew.AddColumn("extra", typestest.Nullable(types.Of(types.Int64))); err != nil {
		t.Fatal(err)
	}
	defNew.Columns[len(defNew.Columns)-1].HasOriginDefault = true

	const numRows = 32
	elems := make([]types.Value, 100)
	for i := range elems {
		elems[i] = types.StringValue(fmt.Sprintf("%04d-%s", i, strings.Repeat("a", 1000)))
	}
	arrVal := types.ArrayValue(elems)

	beforeKV := map[string][]byte{}
	changes := make([]txn.RowChange, 0, numRows)
	rowKeyOwner := map[string]int{}
	for i := range numRows {
		id := int64(i + 1)
		r, err := codec.Encode(tblOld, []types.Value{types.Int64Value(id), types.Int64Value(1), arrVal})
		if err != nil {
			t.Fatal(err)
		}
		rid := ids.RowID(id)
		beforeKV[string(r.Key())] = codec.PrependRowID(r.Value(), rid)
		for _, c := range r.Cells() {
			ck, err := rowvalue.CellKey(r.Key(), uint32(c.ColumnID))
			if err != nil {
				t.Fatal(err)
			}
			beforeKV[string(ck)] = c.Payload
			rowKeyOwner[string(ck)] = i
		}
		next, err := codec.Encode(tblOld, []types.Value{types.Int64Value(id), types.Int64Value(2), arrVal})
		if err != nil {
			t.Fatal(err)
		}
		var cells []txn.CellPut
		for _, c := range next.Cells() {
			cells = append(cells, txn.CellPut{ColumnID: c.ColumnID, Payload: c.Payload})
		}
		changes = append(changes, txn.RowChange{
			Key:    next.Key(),
			Value:  codec.PrependRowID(next.Value(), rid),
			Origin: bytes.Clone(r.Key()),
			Step:   opt.Some(i),
			Cells:  cells,
		})
	}

	cellReads := 0
	putRows := 0
	maxLead := 0
	before := func(k []byte) ([]byte, bool, error) {
		if idx, isCell := rowKeyOwner[string(k)]; isCell {
			cellReads++
			if lead := idx - putRows; lead > maxLead {
				maxLead = lead
			}
		}
		v, ok := beforeKV[string(k)]
		return v, ok, nil
	}
	rw := &rebuildOrderSink{
		sink:     newSink(),
		onPutRow: func([]byte) { putRows++ },
	}
	ResetRebuildStatsForTest()
	if err := (Builder{}).Rows(&rows{t: &tblOld}, defNew, changes, before, rw); err != nil {
		t.Fatalf("Builder.Rows: %v", err)
	}
	_, peak := RebuildStatsForTest()
	if maxLead != 0 {
		t.Fatalf("BuildAgain preloaded cells %d rows ahead of PutRow (must stream 1 row at a time)", maxLead)
	}
	if cellReads > 2*numRows {
		t.Fatalf("BuildAgain read indexed Array cells %d times for %d rows, want <= %d (no preload pass)", cellReads, numRows, 2*numRows)
	}
	if peak == 0 || peak > 512<<10 {
		t.Fatalf("BuildAgain peak cell bytes = %d, want (0, 512 KiB]", peak)
	}

	// cloneWithoutCells must compact non-probe columns on c.Old to holes and clear marks.
	sampleKey := changes[0].Key
	st, err := tblOld.DecodeStored(sampleKey, beforeKV[string(sampleKey)])
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(&countingCellLookup{data: beforeKV}, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	compacted := cloneWithoutCells(Change{Old: opt.Some(kv), N: -1}, probeColumnMask(defNew))
	compOld, ok := compacted.Old.Get()
	if !ok {
		t.Fatal("compacted Old missing")
	}
	if len(compOld.Marks()) != 0 {
		t.Fatalf("compacted Old retained %d marks, want 0", len(compOld.Marks()))
	}
	if _, isHole := types.HoleMemorySize(compOld.Values()[2]); !isHole {
		t.Fatalf("compacted Old retained non-probe indexed Array value instead of hole")
	}
}

func TestBuildAgainCellMemoryBoundReturnsErrNewRule(t *testing.T) {
	restoreSplit := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restoreSplit()
	restoreLim := SetRebuildCellLimitForTest(512 << 10)
	defer restoreLim()

	defOld := catalog.NewTable(94)
	pkID, err := defOld.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddColumn("big", types.Of(types.Bytes)); err != nil {
		t.Fatal(err)
	}
	if err := defOld.SetPrimaryKey("t_pkey", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	tblOld := codec.Prepare(catalog.TableRef{Def: defOld, Name: "public.lim_stream"})
	defNew := defOld.Clone()
	if _, err := defNew.AddColumn("extra", typestest.Nullable(types.Of(types.Int64))); err != nil {
		t.Fatal(err)
	}
	defNew.Columns[len(defNew.Columns)-1].HasOriginDefault = true

	big1M := types.BytesValue(string(bytes.Repeat([]byte("z"), 1<<20)))
	r, err := codec.Encode(tblOld, []types.Value{types.Int64Value(1), types.Int64Value(1), big1M})
	if err != nil {
		t.Fatal(err)
	}
	beforeKV := map[string][]byte{string(r.Key()): codec.PrependRowID(r.Value(), 1)}
	var cells []txn.CellPut
	for _, c := range r.Cells() {
		ck, err := rowvalue.CellKey(r.Key(), uint32(c.ColumnID))
		if err != nil {
			t.Fatal(err)
		}
		beforeKV[string(ck)] = c.Payload
		cells = append(cells, txn.CellPut{ColumnID: c.ColumnID, Payload: c.Payload})
	}
	// Make Builder.Rows load the 1 MiB cell by adding a CHECK constraint reading col 2.
	ch := []txn.RowChange{{
		Key:    r.Key(),
		Value:  codec.PrependRowID(r.Value(), 1),
		Origin: bytes.Clone(r.Key()),
		Step:   opt.Some(0),
		Cells:  cells,
	}}
	ckID, err := defNew.AddCheck("ck_big", catalog.Expression{SQL: "byte_length(big) > 0"})
	if err != nil {
		t.Fatal(err)
	}
	_ = ckID
	rw := &rebuildOrderSink{sink: newSink()}
	b := Builder{
		Default:    func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil },
		CheckReads: func(*catalog.Table, string, catalog.Check) ([]int, error) { return []int{2}, nil },
		Check:      func(*catalog.Table, string, dberr.Ident, catalog.Check, []types.Value) error { return nil },
	}
	err = b.Rows(&rows{t: &tblOld}, defNew, ch, func(k []byte) ([]byte, bool, error) {
		v, ok := beforeKV[string(k)]
		return v, ok, nil
	}, rw)
	if !errors.Is(err, txn.ErrNewRule) {
		t.Fatalf("Builder.Rows over cell memory bound = %v, want txn.ErrNewRule", err)
	}
}

func TestDeleteWriteSizeIncludesRowCellDeletes(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	big := types.BytesValue(string(bytes.Repeat([]byte("d"), int(codec.CellMinimum)+64)))
	r, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(7)})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Cells()) != 1 {
		t.Fatalf("expected 1 external cell, got %d", len(r.Cells()))
	}
	ck, err := rowvalue.CellKey(r.Key(), uint32(r.Cells()[0].ColumnID))
	if err != nil {
		t.Fatal(err)
	}
	store := map[string][]byte{string(ck): r.Cells()[0].Payload}
	st, err := tbl.DecodeStored(r.Key(), r.Value())
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(&countingCellLookup{data: store}, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	// Compare against the same row encoded inline (no cell mark).
	restoreOff := codec.SetCellSplitForTest(0)
	inlineRow, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(7)})
	restoreOff()
	if err != nil {
		t.Fatal(err)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	baseSize, err := DeleteWriteSize(acct, tbl, inlineRow)
	if err != nil {
		t.Fatal(err)
	}
	want := baseSize + int64(len(ck))
	gotEncoded, err := DeleteWriteSize(acct, tbl, r)
	if err != nil {
		t.Fatal(err)
	}
	gotFromKV, err := DeleteWriteSize(acct, tbl, kv.Row())
	if err != nil {
		t.Fatal(err)
	}
	if gotEncoded != want || gotFromKV != want {
		t.Fatalf("DeleteWriteSize encoded=%d kv.Row=%d, want %d (base %d + cellKey %d)", gotEncoded, gotFromKV, want, baseSize, len(ck))
	}
}

func TestWriteBackfillColumnRowDeletesRemovedCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	big := types.BytesValue(string(bytes.Repeat([]byte("b"), int(codec.CellMinimum)+64)))
	oldRow, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	ck, err := rowvalue.CellKey(oldRow.Key(), uint32(oldRow.Cells()[0].ColumnID))
	if err != nil {
		t.Fatal(err)
	}
	w := &memTxn{keys: map[string][]byte{string(ck): oldRow.Cells()[0].Payload}}
	st, err := tbl.DecodeStored(oldRow.Key(), codec.PrependRowID(oldRow.Value(), 1))
	if err != nil {
		t.Fatal(err)
	}
	oldKV, err := st.Row(&countingCellLookup{data: w.keys}, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	nextRow, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), types.BytesValue("tiny"), types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WriteBackfillColumnRow(w, &tbl, oldKV, &nextRow); err != nil {
		t.Fatalf("WriteBackfillColumnRow: %v", err)
	}
	if _, still := w.keys[string(ck)]; still {
		t.Fatalf("WriteBackfillColumnRow failed to delete shrunk row_cell %x", ck)
	}
}

func TestPrepareChargesMovedCellMemory(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	big := types.BytesValue(string(bytes.Repeat([]byte("m"), int(codec.CellMinimum)+128)))
	r1, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	r1 = r1.WithRowID(1)
	ck, err := rowvalue.CellKey(r1.Key(), uint32(r1.Cells()[0].ColumnID))
	if err != nil {
		t.Fatal(err)
	}
	payload := r1.Cells()[0].Payload
	w := &memTxn{keys: map[string][]byte{string(ck): payload}}
	st, err := tbl.DecodeStored(r1.Key(), codec.PrependRowID(r1.Value(), 1))
	if err != nil {
		t.Fatal(err)
	}
	kv1, err := st.Row(&countingCellLookup{data: w.keys}, codec.NewNeed(3).Value(0).Value(2).Build())
	if err != nil {
		t.Fatal(err)
	}
	next, err := codec.EncodeFrom(tbl, kv1, []types.Value{types.Int64Value(2), types.HoleValue(0), types.Int64Value(1)}, []bool{true, false, false}, nil, &countingCellLookup{data: w.keys})
	if err != nil {
		t.Fatal(err)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	scope := acct.Scope()
	defer scope.Release()
	cw, err := newChangeWriter(w, acct, &tbl, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cw.prepare([]Change{{Old: opt.Some(kv1), New: &next}}, tableWriterLookup{w: w, acct: acct}, heldScope{acct: scope}); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if scope.Memory() != int64(len(payload)) {
		t.Fatalf("prepare charged %d bytes to heldScope, want %d", scope.Memory(), len(payload))
	}
}

func TestCellReadPathsPassAccount(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	big := types.BytesValue(string(bytes.Repeat([]byte("c"), 1<<20)))
	r, err := codec.Encode(tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	ck, err := rowvalue.CellKey(r.Key(), uint32(r.Cells()[0].ColumnID))
	if err != nil {
		t.Fatal(err)
	}
	w := &memTxn{keys: map[string][]byte{
		string(r.Key()): codec.PrependRowID(r.Value(), 1),
		string(ck):      r.Cells()[0].Payload,
	}}

	var checks int
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return nil
	}).Statement()
	if _, found, err := Conflict(w, acct, tbl, catalog.PKKey(), r, codec.Every()); err != nil || !found {
		t.Fatalf("Conflict = (%t, %v), want (true, nil)", found, err)
	}
	if checks == 0 {
		t.Fatal("Conflict on 1 MiB cell did not trigger acct.Pass check")
	}
}

func TestBuildAgainMoveOntoADeletedRowPreservesUniqueAndCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	defOld := catalog.NewTable(95)
	pkID, err := defOld.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	uID, err := defOld.AddColumn("u", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddColumn("big", typestest.Nullable(types.Of(types.Bytes))); err != nil {
		t.Fatal(err)
	}
	if err := defOld.SetPrimaryKey("t_pkey", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	if _, err := defOld.AddUnique("t_u", []catalog.ColumnID{uID}); err != nil {
		t.Fatal(err)
	}
	tblOld := codec.Prepare(catalog.TableRef{Def: defOld, Name: "public.mv"})
	defNew := defOld.Clone()
	if _, err := defNew.AddColumn("extra", typestest.Nullable(types.Of(types.Int64))); err != nil {
		t.Fatal(err)
	}
	defNew.Columns[len(defNew.Columns)-1].HasOriginDefault = true

	big1 := types.BytesValue(string(bytes.Repeat([]byte("1"), int(codec.CellMinimum)+10)))
	big2 := types.BytesValue(string(bytes.Repeat([]byte("2"), int(codec.CellMinimum)+20)))
	r1, err := codec.Encode(tblOld, []types.Value{types.Int64Value(1), types.Int64Value(100), big1})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := codec.Encode(tblOld, []types.Value{types.Int64Value(2), types.Int64Value(200), big2})
	if err != nil {
		t.Fatal(err)
	}
	r1 = r1.WithRowID(1)
	r2 = r2.WithRowID(2)
	seed := &memTxn{keys: map[string][]byte{}}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if err := Apply(seed, acct, &tblOld, "VALUES", Change{New: &r1}, Change{New: &r2}); err != nil {
		t.Fatal(err)
	}
	beforeKV := seed.keys

	run := func(name string, changes []txn.RowChange, wantRows, wantUnique int) {
		t.Run(name, func(t *testing.T) {
			s := newSink()
			rw := &rebuildOrderSink{sink: s}
			b := Builder{Default: func(*catalog.Table, catalog.Column) (types.Value, error) { return types.Null(), nil }}
			if err := b.Rows(&rows{t: &tblOld}, defNew, changes, func(k []byte) ([]byte, bool, error) {
				v, ok := beforeKV[string(k)]
				return v, ok, nil
			}, rw); err != nil {
				t.Fatalf("Builder.Rows: %v", err)
			}
			// Overlay final buffer state onto pre-tx beforeKV (last write wins).
			final := maps.Clone(beforeKV)
			for k := range s.deleted {
				delete(final, k)
			}
			for k, v := range s.puts {
				final[k] = v
			}
			if err := codec.VerifyRowCells(func(lo, hi []byte, fn func(k, v []byte) error) error {
				for k, v := range final {
					if bytes.Compare([]byte(k), lo) >= 0 && (hi == nil || bytes.Compare([]byte(k), hi) < 0) {
						if err := fn([]byte(k), v); err != nil {
							return err
						}
					}
				}
				return nil
			}, func(k []byte) ([]byte, bool, error) {
				v, ok := final[string(k)]
				return v, ok, nil
			}); err != nil {
				t.Fatalf("VerifyRowCells: %v", err)
			}
			gotRows, gotUQ := 0, 0
			for k := range final {
				kd, ok := keys.KindOf([]byte(k))
				if !ok {
					continue
				}
				if kd == keys.TableRow {
					gotRows++
				}
				if kd == keys.UniqueEntry {
					gotUQ++
				}
			}
			if gotRows != wantRows || gotUQ != wantUnique {
				t.Fatalf("got (rows:%d unique:%d), want (%d, %d)", gotRows, gotUQ, wantRows, wantUnique)
			}
		})
	}
	// Case 1: DELETE id=2 (with big2 cell), MOVE id=1 -> id=2 with u=200 and big=NULL.
	m2Null, err := codec.Encode(tblOld, []types.Value{types.Int64Value(2), types.Int64Value(200), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	run("delete_then_move_onto", []txn.RowChange{
		{Key: r1.Key(), Deleted: true, Origin: r1.Key(), Step: opt.Some(0)},
		{Key: m2Null.Key(), Value: codec.PrependRowID(m2Null.Value(), 1), Origin: r1.Key(), Step: opt.Some(1)},
	}, 1, 1)

}

// A statement that swaps the primary keys of two rows with cells that it does
// not change gives both puts one origin, and BuildAgain still builds each
// row with its own cell and UNIQUE entry.
func TestBuildAgainOfAPrimaryKeySwapKeepsTheCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	def := catalog.NewTable(96)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "u", Type: types.Of(types.Int64)}, {Name: "big", Type: types.Of(types.Bytes)}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("t_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.sw"})
	row := func(id int64) *codec.Row {
		big := bytes.Repeat([]byte{byte('0' + id)}, int(codec.CellMinimum)+int(id))
		return encoded(t, tbl, []types.Value{types.Int64Value(id), types.Int64Value(100 * id), types.BytesValue(string(big))})
	}
	w := &run{tbl: tbl, base: map[string][]byte{}, lead: &accessTestLeader{counters: map[string]uint64{}}}
	w.begin(t)
	w.statement(t, Change{New: row(1)}, Change{New: row(2), N: 1})
	req, failure, err := w.tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	applyRequest(w.base, req)
	w.base[string(catalog.DescriptorKey(def.ID))] = encodedDefinition(t, def)
	w.begin(t)

	var changes []Change
	for i, id := range []int64{1, 2} {
		old := w.current(t, id)
		values := slices.Clone(old.Values())
		values[0] = types.Int64Value(3 - id)
		changes = append(changes, Change{Old: opt.Some(old), New: encoded(t, tbl, values), N: i})
	}
	w.statement(t, changes...)
	renamed := def.Clone()
	renamed.Columns[1].Name = "renamed"
	state := w.wantSameState(t, renamed)

	get := func(k []byte) ([]byte, bool, error) {
		v, ok := state[string(k)]
		return v, ok, nil
	}
	if err := codec.VerifyRowCells(func(lo, hi []byte, fn func(k, v []byte) error) error {
		for _, k := range slices.Sorted(maps.Keys(state)) {
			if k >= string(lo) && (hi == nil || k < string(hi)) {
				if err := fn([]byte(k), state[k]); err != nil {
					return err
				}
			}
		}
		return nil
	}, get); err != nil {
		t.Fatalf("VerifyRowCells: %v", err)
	}
}

// discardWriter takes the writes that a commit builds again and keeps none,
// so that the heap holds only what Rows retains.
type discardWriter struct{ *rebuildOrderSink }

func (discardWriter) Put([]byte, []byte) error              { return nil }
func (discardWriter) Delete([]byte) error                   { return nil }
func (discardWriter) PutRow([]byte, []byte, txn.Rows) error { return nil }
func (discardWriter) DeleteRow([]byte, txn.Rows) error      { return nil }
func (discardWriter) SetBitmapBit([]byte, uint16) error     { return nil }
func (discardWriter) ClearBitmapBit([]byte, uint16) error   { return nil }

// BuildAgain holds the cells of one row at a time: what Rows retains on the
// heap while it reads the cells of the next row does not grow with the rows
// that it built or removed.
func TestBuildAgainRetainsTheCellsOfOneRow(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	const (
		numRows = 32
		cellLen = 1 << 20
		// retainedMax holds the old and the new cell of one row, and is
		// far below the cells of all the rows.
		retainedMax = 8 << 20
	)
	def := catalog.NewTable(97)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "k", Type: types.Of(types.Int64)}} {
		if _, err := def.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	arrType, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	arrID, err := def.AddColumn("arr", arrType)
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddIndex(arrID); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.one_row"})
	renamed := def.Clone()
	renamed.Columns[1].Name = "k2"
	elems := make([]types.Value, 4)
	for i := range elems {
		elems[i] = types.StringValue(fmt.Sprintf("%d%s", i, strings.Repeat("a", cellLen/len(elems))))
	}
	row := func(id, k int64) *codec.Row {
		return encoded(t, tbl, []types.Value{types.Int64Value(id), types.Int64Value(k), types.ArrayValue(elems)})
	}

	for _, c := range []struct {
		name    string
		deleted bool
	}{{name: "update"}, {name: "delete", deleted: true}} {
		t.Run(c.name, func(t *testing.T) {
			before := map[string][]byte{}
			var changes []txn.RowChange
			for i := range numRows {
				id := int64(i + 1)
				old := row(id, 1)
				before[string(old.Key())] = stored(old, uint64(id))
				ck, err := rowvalue.CellKey(old.Key(), uint32(arrID))
				if err != nil {
					t.Fatal(err)
				}
				before[string(ck)] = old.Cells()[0].Payload
				ch := txn.RowChange{Key: old.Key(), Origin: old.Key(), Step: opt.Some(i), Deleted: c.deleted}
				if !c.deleted {
					next := row(id, 2)
					ch.Value = stored(next, uint64(id))
					ch.Cells = []txn.CellPut{{ColumnID: arrID, Payload: next.Cells()[0].Payload}}
				}
				changes = append(changes, ch)
			}
			live := func() int64 {
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return int64(m.HeapAlloc)
			}
			var base, retained int64
			reads := 0
			get := func(k []byte) ([]byte, bool, error) {
				v, ok := before[string(k)]
				if _, _, err := rowvalue.DecodeCellKey(k); err == nil {
					reads++
					retained = max(retained, live()-base)
				}
				// The copy is what a store gives: the caller owns it.
				return bytes.Clone(v), ok, nil
			}
			ResetRebuildStatsForTest()
			base = live()
			if err := (Builder{}).Rows(&rows{t: &tbl}, renamed, changes, get, discardWriter{&rebuildOrderSink{sink: newSink()}}); err != nil {
				t.Fatalf("Builder.Rows: %v", err)
			}
			if reads < numRows {
				t.Fatalf("Builder.Rows read %d cells, want one for each of %d rows", reads, numRows)
			}
			if retained > retainedMax {
				t.Errorf("Builder.Rows retained %d KiB while it read the cells of %d rows, want at most %d KiB", retained>>10, numRows, retainedMax>>10)
			}
			if _, peak := RebuildStatsForTest(); peak < cellLen || peak > 2*cellLen+cellLen/2 {
				t.Errorf("Builder.Rows charged %d bytes of cells at its peak, want the cells of one row", peak)
			}
			runtime.KeepAlive(before)
			runtime.KeepAlive(changes)
		})
	}
}

// The lookup of Apply counts the cells that it loads through the account of
// the statement, so a check that fails there stops the statement before it
// writes.
func TestApplyPassesTheCellsThatItLoadsThroughTheAccount(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	tbl := newCellTestTable(t, false)
	big := types.BytesValue(string(bytes.Repeat([]byte("p"), 2<<20)))
	r := encoded(t, tbl, []types.Value{types.Int64Value(1), big, types.Int64Value(1)})
	ck, err := rowvalue.CellKey(r.Key(), uint32(r.Cells()[0].ColumnID))
	if err != nil {
		t.Fatal(err)
	}
	w := &memTxn{keys: map[string][]byte{string(ck): r.Cells()[0].Payload}}
	st, err := tbl.DecodeStored(r.Key(), stored(r, 1))
	if err != nil {
		t.Fatal(err)
	}
	old, err := st.Row(nil, codec.NewNeed(3).Value(0).Value(2).Build())
	if err != nil {
		t.Fatal(err)
	}
	// The statement moves the row and does not change its cell.
	next, err := codec.EncodeFrom(tbl, old, []types.Value{types.Int64Value(2), types.HoleValue(0), types.Int64Value(1)}, []bool{true, false, false}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop")
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return stop }).Statement()
	err = Apply(w, acct, &tbl, "VALUES", Change{Old: opt.Some(old), New: &next})
	if !errors.Is(err, stop) {
		t.Fatalf("Apply = %v, want the failure of the check", err)
	}
	if len(w.keys) != 1 {
		t.Errorf("Apply wrote %d keys before the check of the cell that it loaded, want none", len(w.keys)-1)
	}
}
