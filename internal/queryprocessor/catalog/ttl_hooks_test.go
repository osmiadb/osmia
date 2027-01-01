package catalog

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestTableTTLAndReservationRoundTrip(t *testing.T) {
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000aa")
	if err != nil {
		t.Fatal(err)
	}
	tbl := accounts(t, 50)
	tbl.RowTTL = opt.Some(TableTTLSpec{
		Expr:                Expression{SQL: "expires_at"},
		ReferencedColumnIDs: []ColumnID{1},
		LinkedRefs: []LinkedTableColumnRef{
			{OwnerTable: 50, Link: 1, TargetTable: 60, TargetColumn: opt.None[ColumnID]()},
			{OwnerTable: 60, Link: 2, TargetTable: 61, TargetColumn: opt.Some(ColumnID(2))},
		},
	})
	tbl.DMLReservation = opt.Some(DMLSlotReservation{JobID: jid, StopSeq: 5, Paused: true})

	enc, err := EncodeDescriptor(tbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	dec, err := DecodeDescriptor(tbl.ID, enc)
	if err != nil {
		t.Fatalf("DecodeDescriptor: %v", err)
	}
	if !reflect.DeepEqual(dec, tbl) {
		t.Fatalf("table round-trip mismatch:\ngot:  %#v\nwant: %#v", dec, tbl)
	}

	// Clone isolates slices inside RowTTL.
	cp := tbl.Clone()
	rowTTL, _ := cp.RowTTL.Get()
	rowTTL.ReferencedColumnIDs[0] = 99
	if orig, _ := tbl.RowTTL.Get(); orig.ReferencedColumnIDs[0] == 99 {
		t.Error("Table.Clone shared RowTTL.ReferencedColumnIDs")
	}

	// Rejections on table passive codec invariants.
	badCases := []struct {
		name string
		edit func(*Table)
	}{
		{"empty row TTL expr", func(x *Table) { x.RowTTL = opt.Some(TableTTLSpec{}) }},
		{"row TTL missing column ref", func(x *Table) {
			x.RowTTL = opt.Some(TableTTLSpec{Expr: Expression{SQL: "a"}, ReferencedColumnIDs: []ColumnID{999}})
		}},
		{"row TTL linked ref present zero column", func(x *Table) {
			x.RowTTL = opt.Some(TableTTLSpec{
				Expr: Expression{SQL: "a.b"},
				LinkedRefs: []LinkedTableColumnRef{
					{OwnerTable: 50, Link: 1, TargetTable: 60, TargetColumn: opt.Some(ColumnID(0))},
				},
			})
		}},
		{"DML reservation zero job ID", func(x *Table) { x.DMLReservation = opt.Some(DMLSlotReservation{}) }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := tbl.Clone()
			tc.edit(bad)
			if _, err := EncodeDescriptor(bad); err == nil {
				t.Fatalf("EncodeDescriptor accepted %s", tc.name)
			}
		})
	}

	// Proto decode rejects present target_column_id == 0 on linked refs. Each
	// case starts from a valid base table descriptor and includes a positive
	// control with the single tested defect corrected.
	baseTableMsg := func(t *testing.T) *internalv1.TableDescriptor {
		t.Helper()
		m, err := tableMessage(accounts(t, 50))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	for _, tc := range []struct {
		name    string
		build   func(t *testing.T) *internalv1.TableDescriptor
		fix     func(*internalv1.TableDescriptor)
		wantErr string
	}{
		{
			name: "row TTL linked ref target_column_id=0",
			build: func(t *testing.T) *internalv1.TableDescriptor {
				m := baseTableMsg(t)
				m.RowTtl = &internalv1.TableTtlSpec{
					Expr: &internalv1.Expression{Sql: "a.b"},
					LinkedRefs: []*internalv1.LinkedTableColumnRef{{
						OwnerTableId: 50, LinkId: 1, TargetTableId: 60, TargetColumnId: new(uint32(0)),
					}},
				}
				return m
			},
			fix: func(m *internalv1.TableDescriptor) {
				m.RowTtl.LinkedRefs[0].TargetColumnId = new(uint32(1))
			},
			wantErr: "linked ref 0 has target column ID 0",
		},
	} {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			msg := tc.build(t)
			raw, err := marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeDescriptor(tbl.ID, raw); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("DecodeDescriptor(%s) err = %v, want substring %q", tc.name, err, tc.wantErr)
			}
			tc.fix(msg)
			fixedRaw, err := marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeDescriptor(tbl.ID, fixedRaw); err != nil {
				t.Fatalf("DecodeDescriptor control for %s failed: %v", tc.name, err)
			}
		})
	}
}

func TestSetIDRewritesZeroTTLTableIDs(t *testing.T) {
	tbl := accounts(t, 0)
	tbl.RowTTL = opt.Some(TableTTLSpec{
		Expr:                Expression{SQL: "p.id"},
		ReferencedColumnIDs: []ColumnID{1},
		LinkedRefs: []LinkedTableColumnRef{
			{OwnerTable: 0, Link: 1, TargetTable: 0, TargetColumn: opt.Some(ColumnID(1))},
			{OwnerTable: 0, Link: 2, TargetTable: 99, TargetColumn: opt.Some(ColumnID(2))},
		},
	})
	tbl.SetID(42)
	rowSpec, ok := tbl.RowTTL.Get()
	if !ok {
		t.Fatal("RowTTL missing after SetID")
	}
	rowRefs := rowSpec.LinkedRefs
	if rowRefs[0].OwnerTable != 42 || rowRefs[0].TargetTable != 42 {
		t.Fatalf("row TTL self-link refs = %+v, want owner=42 target=42", rowRefs[0])
	}
	if rowRefs[1].OwnerTable != 42 || rowRefs[1].TargetTable != 99 {
		t.Fatalf("row TTL external ref = %+v, want owner=42 target=99", rowRefs[1])
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Fatalf("EncodeDescriptor after SetID: %v", err)
	}
}
