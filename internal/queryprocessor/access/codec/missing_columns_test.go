package codec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestMissingColumnsDistinguishesOmittedFromExplicitNull(t *testing.T) {
	base := catalog.NewTable(77)
	if _, err := base.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if _, err := base.AddColumn("name", stringType); err != nil {
		t.Fatal(err)
	}
	if err := base.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	oldTbl := Prepare(catalog.TableRef{Def: base, Name: "public.t", NameIdent: identOf("public", "t")})
	oldRow, err := Encode(oldTbl, []types.Value{types.Int64Value(1), types.StringValue("a")})
	if err != nil {
		t.Fatal(err)
	}

	def := base.Clone()
	colA, err := def.AddColumn("a", nullInt64)
	if err != nil {
		t.Fatal(err)
	}
	colB, err := def.AddColumn("b", nullString)
	if err != nil {
		t.Fatal(err)
	}
	def.Columns[2].HasOriginDefault = true
	def.Columns[2].Stage = catalog.StageWriteOnly
	def.Columns[3].HasOriginDefault = true
	def.Columns[3].Stage = catalog.StageWriteOnly
	newTbl := Prepare(catalog.TableRef{Def: def, Name: "public.t", NameIdent: identOf("public", "t")})

	// Old row payload omits both colA and colB.
	st1, err := newTbl.DecodeStored(oldRow.Key(), oldRow.Value())
	if err != nil {
		t.Fatal(err)
	}
	kv1, err := st1.Row(nil, Every())
	if err != nil {
		t.Fatal(err)
	}
	vals, missing := kv1.Values(), kv1.Missing()
	if !slices.Equal(missing, []catalog.ColumnID{colA, colB}) {
		t.Fatalf("old row missing = %v, want [%d %d]", missing, colA, colB)
	}
	r := newRow(vals, oldRow.Key(), 0, false, nil).WithMissing(missing)
	if !r.IsMissing(colA) || !r.IsMissing(colB) || r.IsMissing(1) || r.IsMissing(2) {
		t.Fatalf("IsMissing mismatch on %+v", r.Missing())
	}

	// EncodeOmit stores explicit NULL for colB (header == 0) while omitting colA.
	encoded, err := EncodeOmit(newTbl, []types.Value{types.Int64Value(2), types.StringValue("b"), types.Null(), types.Null()}, []catalog.ColumnID{colA})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(encoded.Missing(), []catalog.ColumnID{colA}) {
		t.Fatalf("EncodeOmit returned missing = %v, want [%d]", encoded.Missing(), colA)
	}
	st2, err := newTbl.DecodeStored(encoded.Key(), encoded.Value())
	if err != nil {
		t.Fatal(err)
	}
	kv2, err := st2.Row(nil, Every())
	if err != nil {
		t.Fatal(err)
	}
	vals2, missing2 := kv2.Values(), kv2.Missing()
	if !vals2[2].IsNull() || !vals2[3].IsNull() {
		t.Fatalf("decoded values = %v, want NULLs for colA and colB", vals2)
	}
	if !slices.Equal(missing2, []catalog.ColumnID{colA}) {
		t.Fatalf("decoded missing = %v, want [%d] (explicit NULL colB must not be missing)", missing2, colA)
	}
	r2 := newRow(vals2, encoded.Key(), 0, false, nil).WithMissing(missing2)
	if !r2.IsMissing(colA) || r2.IsMissing(colB) {
		t.Fatalf("IsMissing(colA)=%v IsMissing(colB)=%v, want true, false", r2.IsMissing(colA), r2.IsMissing(colB))
	}
}

func TestEncodeAndEncodeRowSkipDeleteOnlyAndCacheFlag(t *testing.T) {
	def := catalog.NewTable(78)
	if _, err := def.AddColumn("id", int64Type); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	clean := Prepare(catalog.TableRef{Def: def, Name: "public.t", NameIdent: identOf("public", "t")})
	pw, ok := clean.prepared.Get()
	if !ok || pw.hasDeleteOnly {
		t.Fatalf("clean preparedWrite = (%+v, %v), want cached with hasDeleteOnly=false", pw, ok)
	}

	withDel := def.Clone()
	delID, err := withDel.AddColumn("pending_del", int64Type)
	if err != nil {
		t.Fatal(err)
	}
	withDel.Columns[1].Stage = catalog.StageDeleteOnly
	withDel.Columns[1].HasOriginDefault = true
	delTbl := Prepare(catalog.TableRef{Def: withDel, Name: "public.t", NameIdent: identOf("public", "t")})
	pwDel, ok := delTbl.prepared.Get()
	if !ok || !pwDel.hasDeleteOnly {
		t.Fatalf("delete-only preparedWrite = (%+v, %v), want cached with hasDeleteOnly=true", pwDel, ok)
	}

	// StageDeleteOnly column is skipped even when passed a NULL value for a NOT NULL type.
	row, err := Encode(delTbl, []types.Value{types.Int64Value(1), types.Null()})
	if err != nil {
		t.Fatalf("Encode with StageDeleteOnly: %v", err)
	}
	fids, err := RowFieldIDs(withDel.ID, row.Value())
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fids, delID) {
		t.Fatalf("Encode wrote StageDeleteOnly field ID %d: %v", delID, fids)
	}

	_, rawVal, err := delTbl.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(99)})
	if err != nil {
		t.Fatalf("EncodeRow with StageDeleteOnly: %v", err)
	}
	fids2, err := RowFieldIDs(withDel.ID, rawVal)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fids2, delID) {
		t.Fatalf("EncodeRow wrote StageDeleteOnly field ID %d: %v", delID, fids2)
	}
}
