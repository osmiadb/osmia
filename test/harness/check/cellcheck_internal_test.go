package check

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func buildRowCellPairFixture(t *testing.T) (rk, rv, ck, payload []byte) {
	t.Helper()
	def := catalog.NewTable(88)
	def.Shared = true
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	bodyCol, err := def.AddColumn("body", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	rk, err = codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	payload = bytes.Repeat([]byte("z"), 600)
	mark := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
	}
	rv = rowvalue.EncodeMarkField(rowvalue.AppendRowIDPrefix(nil, 1), uint32(bodyCol), mark)
	ck, err = rowvalue.CellKey(rk, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}
	return rk, rv, ck, payload
}

func TestCheckStateReportsMissingRowCell(t *testing.T) {
	def := catalog.NewTable(88)
	def.Shared = true
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	bodyCol, err := def.AddColumn("body", types.Of(types.Bytes))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("pk", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	nameTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: def.ID})
	if err != nil {
		t.Fatal(err)
	}
	rk, err := codec.Table{Def: def}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("z"), 600)
	mark := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
	}
	rv := rowvalue.EncodeMarkField(nil, uint32(bodyCol), mark)
	ck, err := rowvalue.CellKey(rk, uint32(bodyCol))
	if err != nil {
		t.Fatal(err)
	}

	m := history.Model{Tables: map[string]string{
		string(catalog.DescriptorKey(def.ID)):          string(desc),
		string(catalog.NameKey(catalog.PublicID, "t")): string(nameTarget),
		string(rk): string(rv),
	}}
	vs := CheckState(m, sqlmodel.DefaultTenantLayout())
	var stateVs []history.Violation
	for _, v := range vs {
		if v.Invariant == "TX-5" && strings.Contains(v.Message, hex.EncodeToString(ck)) {
			stateVs = append(stateVs, v)
		}
	}
	if len(stateVs) != 1 {
		t.Fatalf("CheckState(missing cell) violations = %v, want 1 TX-5 naming %x", vs, ck)
	}

	m.Tables[string(ck)] = string(payload)
	if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) != 0 {
		t.Fatalf("CheckState(with cell) violations = %v, want none", vs)
	}
}

func TestCheckShardRowCellsReportsPairDefects(t *testing.T) {
	rk, rv, ck, payload := buildRowCellPairFixture(t)
	badPayload := bytes.Clone(payload)
	badPayload[0] ^= 0xff

	for _, tc := range []struct {
		name    string
		tables  map[string]string
		wantErr string
	}{
		{
			name:   "clean",
			tables: map[string]string{string(rk): string(rv), string(ck): string(payload)},
		},
		{
			name:    "missing cell",
			tables:  map[string]string{string(rk): string(rv)},
			wantErr: "missing row_cell " + hex.EncodeToString(ck),
		},
		{
			name:    "orphan cell",
			tables:  map[string]string{string(ck): string(payload)},
			wantErr: "orphan row_cell " + hex.EncodeToString(ck),
		},
		{
			name:    "wrong bytes",
			tables:  map[string]string{string(rk): string(rv), string(ck): string(badPayload)},
			wantErr: "row_cell " + hex.EncodeToString(ck) + " SHA-256 mismatch",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := CheckShardRowCells(map[ids.ShardID]history.Model{
				shardmap.GlobalID: {Tables: tc.tables},
			})
			if tc.wantErr == "" {
				if len(vs) != 0 {
					t.Fatalf("CheckShardRowCells violations = %+v, want none", vs)
				}
				return
			}
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || !strings.Contains(vs[0].Message, tc.wantErr) {
				t.Fatalf("CheckShardRowCells violations = %+v, want 1 TX-2 containing %q", vs, tc.wantErr)
			}
		})
	}
}

func TestCellSceneNamesReturnsFreshSlice(t *testing.T) {
	first := CellSceneNames()
	if len(first) != 4 {
		t.Fatalf("CellSceneNames len = %d, want 4", len(first))
	}
	orig := first[0]
	first[0] = "mutated"
	if got := CellSceneNames()[0]; got != orig {
		t.Fatalf("CellSceneNames returned shared slice: got %q, want %q", got, orig)
	}
}
