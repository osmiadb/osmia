package colproj

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestFillIgnoresUnprojectedColumnHoleAndMatchesFullMemorySize(t *testing.T) {
	def := catalog.NewTable(411)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("label", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("tags", typestest.Must(types.ArrayOf(types.Of(types.String)))); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.p"})
	vals := []types.Value{
		types.Int64Value(1),
		types.StringValue("ok"),
		types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("bbb")}),
	}
	enc, err := codec.Encode(tbl, vals)
	if err != nil {
		t.Fatal(err)
	}
	rawVal := codec.PrependRowID(enc.Value(), ids.RowID(5))
	proj := New(def)
	out := colpart.Row{RowID: 5}
	kept, err := proj.Fill(&out, enc.Key(), rawVal)
	if err != nil || !kept {
		t.Fatalf("Fill = (%v, %v), want (true, nil)", kept, err)
	}
	wantKVBytes := uint32(account.RowMemorySize(len(enc.Key())+len(rawVal), vals))
	if out.KVBytes != wantKVBytes {
		t.Fatalf("out.KVBytes = %d, want %d", out.KVBytes, wantKVBytes)
	}
}
