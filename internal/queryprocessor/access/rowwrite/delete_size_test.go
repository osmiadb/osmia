package rowwrite

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestDeleteWriteSizeIncludesUniqueEntriesAndRowIDAndBitmapChunks(t *testing.T) {
	// Table without UNIQUE or bitmap indexes.
	baseDef := catalog.NewTable(30)
	_, _ = baseDef.AddColumn("id", int64Type)
	_, _ = baseDef.AddColumn("owner", stringType)
	_, _ = baseDef.AddColumn("tag", stringType)
	if err := baseDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	baseTbl := codec.Table{TableRef: catalog.TableRef{Def: baseDef, Name: "public.base"}}
	vals := []types.Value{types.Int64Value(1), types.StringValue("alice"), types.StringValue("x")}
	baseRow, err := codec.Encode(baseTbl, vals)
	if err != nil {
		t.Fatal(err)
	}
	baseSize, err := DeleteWriteSize(statementAccount(t), baseTbl, baseRow)
	if err != nil {
		t.Fatal(err)
	}
	baseMapKey, err := tablekey.RowIdMapKey(baseDef.ID, keyspace.NoTenant(), ids.RowID(math.MaxUint64))
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(baseRow.Key()) + len(baseMapKey)); baseSize != want {
		t.Fatalf("base DeleteWriteSize = %d, want %d (row %d + rowIdMap %d)", baseSize, want, len(baseRow.Key()), len(baseMapKey))
	}

	// Table with UNIQUE constraint: non-nil account must not panic and adds exact unique entry key bytes.
	uqDef := baseDef.Clone()
	uqID, err := uqDef.AddUnique("owner_uq", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	uqTbl := codec.Table{TableRef: catalog.TableRef{Def: uqDef, Name: "public.uq"}}
	uqRow, err := codec.Encode(uqTbl, vals)
	if err != nil {
		t.Fatal(err)
	}
	uqAcct := statementAccount(t)
	uqSize, err := DeleteWriteSize(uqAcct, uqTbl, uqRow)
	if err != nil {
		t.Fatalf("DeleteWriteSize with UNIQUE and non-nil account: %v", err)
	}
	kv, err := codec.KeyValue(stringType, types.StringValue("alice"))
	if err != nil {
		t.Fatal(err)
	}
	pk, err := codec.KeyValue(int64Type, types.Int64Value(1))
	if err != nil {
		t.Fatal(err)
	}
	uqKey, err := tablekey.UniqueEntryKey(uqDef.ID, uqID, keyspace.NoTenant(), []tablekey.EntryValue{tablekey.EntryOf(kv, false)}, []tablekey.Value{pk})
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(len(uqRow.Key()) + len(uqKey) + len(baseMapKey)); uqSize != want {
		t.Fatalf("UNIQUE DeleteWriteSize = %d, want %d (row %d + unique %d + rowIdMap %d)", uqSize, want, len(uqRow.Key()), len(uqKey), len(baseMapKey))
	}

	// Table with bitmap index: includes RowIdMapKey + BitmapReverseKey + BitmapChunkWriteSize.
	bmTbl := bitmapItemsTable(t, 31, false)
	bmRow := encoded(t, bmTbl, makeItemValues(false, "", 1, types.StringValue("a"), types.Int64Value(1), strArray("x", "y"), types.Null(), types.Null()))
	atWrite, err := DeleteWriteSize(statementAccount(t), bmTbl, *bmRow)
	if err != nil {
		t.Fatalf("DeleteWriteSize with bitmap index (RowID=0): %v", err)
	}
	// Verify RowID=0 is >= every concrete RowID including math.MaxUint64.
	for _, id := range []ids.RowID{1, 300, 1 << 20, 1 << 40, math.MaxUint64} {
		atDel, err := DeleteWriteSize(statementAccount(t), bmTbl, bmRow.WithRowID(id))
		if err != nil {
			t.Fatalf("DeleteWriteSize(RowID=%d): %v", id, err)
		}
		if atWrite < atDel {
			t.Errorf("DeleteWriteSize(RowID=0)=%d < DeleteWriteSize(RowID=%d)=%d", atWrite, id, atDel)
		}
		if id == math.MaxUint64 && atWrite != atDel {
			t.Errorf("DeleteWriteSize(RowID=0)=%d != DeleteWriteSize(RowID=MaxUint64)=%d", atWrite, atDel)
		}
	}
	// Verify exact bitmap chunk bytes are included.
	specs, err := codec.MaintenanceBitmapIndexSpecs(bmTbl.Def)
	if err != nil {
		t.Fatal(err)
	}
	kt, _, err := codec.RowKeyTenantAndPK(bmTbl.Def, bmRow)
	if err != nil {
		t.Fatal(err)
	}
	mapKey, err := tablekey.RowIdMapKey(bmTbl.Def.ID, kt, ids.RowID(math.MaxUint64))
	if err != nil {
		t.Fatal(err)
	}
	wantBM := int64(len(bmRow.Key()) + len(mapKey))
	for _, spec := range specs {
		revKey, err := tablekey.BitmapReverseKey(bmTbl.Def.ID, spec.ID, kt, ids.RowID(math.MaxUint64))
		if err != nil {
			t.Fatal(err)
		}
		wantBM += int64(len(revKey))
		enc, err := spec.Encode(bmRow.Values)
		if err != nil {
			t.Fatal(err)
		}
		for _, fwdVal := range enc.FwdVals {
			fwdKey, err := tablekey.BitmapForwardKeyEncoded(bmTbl.Def.ID, spec.ID, kt, fwdVal, lastBitmapChunk)
			if err != nil {
				t.Fatal(err)
			}
			wantBM += txn.BitmapChunkWriteSize(len(fwdKey))
		}
	}
	if atWrite != wantBM {
		t.Fatalf("bitmap DeleteWriteSize = %d, want %d", atWrite, wantBM)
	}
}
