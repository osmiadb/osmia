//go:build osmiatest

package colproj_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestProjectionFillWithExternalStringMark(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	def := catalog.NewTable(77)
	pkID, err := def.AddColumn("id", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("s", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pkID}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.s"})
	// Use a BYTES PK of 200 zero bytes: order-preserving escaping doubles each
	// 0x00 byte so CountedSize exceeds ValuesMemorySize in RowMemorySize
	// (physical size is < 600 B and would lose the max comparison).
	pkVal := string(make([]byte, 200))
	fullStr := strings.Repeat("a", colpart.ZoneStringBoundBytes) + strings.Repeat("z", int(codec.CellMinimum))
	vals := []types.Value{types.BytesValue(pkVal), types.StringValue(fullStr)}
	encoded, err := codec.Encode(tbl, vals)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded.Cells()) != 1 {
		t.Fatalf("expected 1 external cell, got %d", len(encoded.Cells()))
	}
	rawVal := codec.PrependRowID(encoded.Value(), 1)

	proj := colproj.New(def)
	out := colpart.Row{RowID: 1}
	ok, err := proj.Fill(&out, encoded.Key(), rawVal)
	if err != nil || !ok {
		t.Fatalf("Fill = (%t, %v), want (true, nil)", ok, err)
	}
	wantKV := uint32(account.RowMemorySize(int(rowvalue.CountedSize(encoded.Key(), rawVal)), vals))
	if out.KVBytes != wantKV {
		t.Fatalf("Fill KVBytes = %d, want inline-equivalent %d (physical=%d)", out.KVBytes, wantKV, len(encoded.Key())+len(rawVal))
	}
	if len(out.Values) != 1 || !out.Values[0].Oversized {
		t.Fatalf("Fill STRING value = %+v, want Oversized=true", out.Values)
	}
	if wantPrefix := []byte(fullStr[:colpart.ZoneStringBoundBytes]); !bytes.Equal(out.Values[0].String, wantPrefix) {
		t.Fatalf("Fill STRING prefix = %x, want %x", out.Values[0].String, wantPrefix)
	}
}
