package catalog

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestTableTTLHooksAndReservationRoundTrip(t *testing.T) {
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
	tbl.Columns[1].TTL = opt.Some(ColumnTTLSpec{
		Expr:                Expression{SQL: "expires_at"},
		SetExpr:             Expression{SQL: "'redacted'"},
		ReferencedColumnIDs: []ColumnID{1, 2},
		LinkedRefs:          nil,
	})
	tbl.MaxDeleteHookID = 2
	tbl.OnDeleteEmits = []OnDeleteEmit{
		{
			ID:                  1,
			Name:                "emit_del",
			SystemNamed:         false,
			Target:              StreamTarget{ID: 70},
			TargetColumnIDs:     []ColumnID{1},
			Values:              []Expression{{SQL: "id"}},
			OrderingKey:         opt.Some(Expression{SQL: "id"}),
			Headers:             opt.Some(Expression{SQL: "map('k', 'v')"}),
			Where:               opt.Some(Expression{SQL: "id > 0"}),
			ReferencedColumnIDs: []ColumnID{1},
			Stage:               StageWriteOnly,
		},
		{
			ID:                  2,
			Name:                "emit_q",
			SystemNamed:         false,
			Target:              QueueTarget{ID: 71},
			TargetColumnIDs:     []ColumnID{1},
			Values:              []Expression{{SQL: "id"}},
			ReferencedColumnIDs: []ColumnID{1},
			Stage:               StagePublic,
		},
	}
	tbl.PendingDDL = []PendingDDL{PendingAddOnDelete{
		Header: PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
		HookID: 1,
	}}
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

	// Clone isolates slices inside RowTTL, Column.TTL, and OnDeleteEmits.
	cp := tbl.Clone()
	rowTTL, _ := cp.RowTTL.Get()
	rowTTL.ReferencedColumnIDs[0] = 99
	if orig, _ := tbl.RowTTL.Get(); orig.ReferencedColumnIDs[0] == 99 {
		t.Error("Table.Clone shared RowTTL.ReferencedColumnIDs")
	}
	colTTL, _ := cp.Columns[1].TTL.Get()
	colTTL.ReferencedColumnIDs[0] = 99
	if orig, _ := tbl.Columns[1].TTL.Get(); orig.ReferencedColumnIDs[0] == 99 {
		t.Error("Table.Clone shared Column.TTL.ReferencedColumnIDs")
	}
	cp.OnDeleteEmits[0].TargetColumnIDs[0] = 99
	if tbl.OnDeleteEmits[0].TargetColumnIDs[0] == 99 {
		t.Error("Table.Clone shared OnDeleteEmits.TargetColumnIDs")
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
		{"column TTL empty set expr", func(x *Table) { x.Columns[1].TTL = opt.Some(ColumnTTLSpec{Expr: Expression{SQL: "a"}}) }},
		{"column TTL linked ref present zero column", func(x *Table) {
			x.Columns[1].TTL = opt.Some(ColumnTTLSpec{
				Expr:    Expression{SQL: "a"},
				SetExpr: Expression{SQL: "NULL"},
				LinkedRefs: []LinkedTableColumnRef{
					{OwnerTable: 50, Link: 1, TargetTable: 60, TargetColumn: opt.Some(ColumnID(0))},
				},
			})
		}},
		{"delete hook nil target", func(x *Table) { x.OnDeleteEmits[0].Target = nil }},
		{"delete hook zero stream target ID", func(x *Table) { x.OnDeleteEmits[0].Target = StreamTarget{ID: 0} }},
		{"delete hook zero queue target ID", func(x *Table) { x.OnDeleteEmits[0].Target = QueueTarget{ID: 0} }},
		{"delete hook column/value length mismatch", func(x *Table) { x.OnDeleteEmits[0].Values = nil }},
		{"delete hook duplicate ID", func(x *Table) { x.OnDeleteEmits = append(x.OnDeleteEmits, x.OnDeleteEmits[0]) }},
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

	// Proto decode rejects present target_column_id == 0 on linked refs and
	// unspecified/unknown delete hook target kinds. Each case starts from a valid
	// base table descriptor and includes a positive control with the single
	// tested defect corrected.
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
		{
			name: "column TTL linked ref target_column_id=0",
			build: func(t *testing.T) *internalv1.TableDescriptor {
				m := baseTableMsg(t)
				m.Columns[1].Ttl = &internalv1.ColumnTtlSpec{
					Expr:    &internalv1.Expression{Sql: "a"},
					SetExpr: &internalv1.Expression{Sql: "NULL"},
					LinkedRefs: []*internalv1.LinkedTableColumnRef{{
						OwnerTableId: 50, LinkId: 1, TargetTableId: 60, TargetColumnId: new(uint32(0)),
					}},
				}
				return m
			},
			fix: func(m *internalv1.TableDescriptor) {
				m.Columns[1].Ttl.LinkedRefs[0].TargetColumnId = new(uint32(1))
			},
			wantErr: "linked ref 0 has target column ID 0",
		},
		{
			name: "delete hook unspecified target kind",
			build: func(t *testing.T) *internalv1.TableDescriptor {
				m := baseTableMsg(t)
				m.MaxDeleteHookId = 1
				m.OnDeleteEmits = []*internalv1.OnDeleteEmitDescriptor{{
					HookId: 1, Name: "h", TargetKind: internalv1.EmitTargetKind_EMIT_TARGET_KIND_UNSPECIFIED,
					TargetId: 70, Stage: internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC,
				}}
				return m
			},
			fix: func(m *internalv1.TableDescriptor) {
				m.OnDeleteEmits[0].TargetKind = internalv1.EmitTargetKind_EMIT_TARGET_KIND_STREAM
			},
			wantErr: "has unspecified target kind",
		},
		{
			name: "delete hook unknown target kind",
			build: func(t *testing.T) *internalv1.TableDescriptor {
				m := baseTableMsg(t)
				m.MaxDeleteHookId = 1
				m.OnDeleteEmits = []*internalv1.OnDeleteEmitDescriptor{{
					HookId: 1, Name: "h", TargetKind: internalv1.EmitTargetKind(99),
					TargetId: 70, Stage: internalv1.SchemaStage_SCHEMA_STAGE_PUBLIC,
				}}
				return m
			},
			fix: func(m *internalv1.TableDescriptor) {
				m.OnDeleteEmits[0].TargetKind = internalv1.EmitTargetKind_EMIT_TARGET_KIND_STREAM
			},
			wantErr: "has unknown target kind 99",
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

	// PendingAddOnDelete round-trips when paired with a matching StageWriteOnly
	// hook and is rejected when missing or mismatched.
	woHookTbl := tbl.Clone()
	woHookTbl.OnDeleteEmits = nil
	woHookTbl.PendingDDL = nil
	woHookID, err := AddOnDeleteEmit(woHookTbl, OnDeleteEmit{
		Name:            "h_wo",
		Target:          StreamTarget{ID: 70},
		TargetColumnIDs: []ColumnID{1},
		Values:          []Expression{{SQL: "id"}},
		Stage:           StageWriteOnly,
	})
	if err != nil {
		t.Fatal(err)
	}
	woHookTbl.PendingDDL = []PendingDDL{PendingAddOnDelete{
		Header: PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
		HookID: woHookID,
	}}
	rawPending, err := EncodeDescriptor(woHookTbl)
	if err != nil {
		t.Fatalf("EncodeDescriptor PendingAddOnDelete: %v", err)
	}
	decPending, err := DecodeDescriptor(woHookTbl.ID, rawPending)
	if err != nil {
		t.Fatalf("DecodeDescriptor PendingAddOnDelete: %v", err)
	}
	if !reflect.DeepEqual(decPending.(*Table).PendingDDL, woHookTbl.PendingDDL) {
		t.Fatalf("PendingAddOnDelete round-trip mismatch: got %#v want %#v", decPending.(*Table).PendingDDL, woHookTbl.PendingDDL)
	}
	badPending := woHookTbl.Clone()
	badPending.OnDeleteEmits[0].Stage = StagePublic
	if _, err := EncodeDescriptor(badPending); err == nil {
		t.Error("EncodeDescriptor accepted PendingAddOnDelete referencing StagePublic hook")
	}
	missingPending := tbl.Clone()
	missingPending.OnDeleteEmits = nil
	missingPending.PendingDDL = []PendingDDL{PendingAddOnDelete{
		Header: PendingDDLHeader{JobID: jid, Stage: StageWriteOnly},
		HookID: 1,
	}}
	if _, err := EncodeDescriptor(missingPending); err == nil {
		t.Error("EncodeDescriptor accepted PendingAddOnDelete referencing missing hook")
	}
}

func TestStreamAndQueueIncomingDeleteHooksRoundTrip(t *testing.T) {
	hooks := []IncomingDeleteHook{
		{Table: 10, Hook: 1, Stage: StagePublic},
		{Table: 10, Hook: 2, Stage: StageWriteOnly},
		{Table: 12, Hook: 1, Stage: StagePublic},
	}
	s := NewStream(70)
	s.IncomingDeleteHooks = hooks
	encS, err := EncodeDescriptor(s)
	if err != nil {
		t.Fatal(err)
	}
	decS, err := DecodeDescriptor(s.ID, encS)
	if err != nil || !reflect.DeepEqual(decS.(*Stream).IncomingDeleteHooks, hooks) {
		t.Fatalf("Stream IncomingDeleteHooks round-trip failed: %v %#v", err, decS)
	}
	badS := s.Clone()
	badS.IncomingDeleteHooks = []IncomingDeleteHook{{Table: 12, Hook: 1}, {Table: 10, Hook: 1}}
	if _, err := EncodeDescriptor(badS); err == nil {
		t.Error("EncodeDescriptor accepted unsorted Stream IncomingDeleteHooks")
	}

	q := newQueue(71)
	q.IncomingDeleteHooks = hooks
	encQ, err := EncodeDescriptor(q)
	if err != nil {
		t.Fatal(err)
	}
	decQ, err := DecodeDescriptor(q.ID, encQ)
	if err != nil || !reflect.DeepEqual(decQ.(*Queue).IncomingDeleteHooks, hooks) {
		t.Fatalf("Queue IncomingDeleteHooks round-trip failed: %v %#v", err, decQ)
	}
	badQ := q.Clone()
	badQ.IncomingDeleteHooks = []IncomingDeleteHook{{Table: 0, Hook: 1}}
	if _, err := EncodeDescriptor(badQ); err == nil {
		t.Error("EncodeDescriptor accepted zero Table in Queue IncomingDeleteHooks")
	}
}

func TestStreamAndQueueRejectColumnTTL(t *testing.T) {
	colTTL := opt.Some(ColumnTTLSpec{
		Expr:                Expression{SQL: "expires_at"},
		SetExpr:             Expression{SQL: "NULL"},
		ReferencedColumnIDs: []ColumnID{1},
	})
	colTTLPB := columnTTLMessage(colTTL)

	s := NewStream(70)
	s.Schema = typedEvents()
	s.Schema.Columns[0].TTL = colTTL
	if _, err := EncodeDescriptor(s); err == nil {
		t.Error("EncodeDescriptor accepted Stream column with TTL")
	}
	sMsg, err := streamMessage(s)
	if err != nil {
		t.Fatal(err)
	}
	sMsg.Schema.Columns[0].Ttl = colTTLPB
	sRaw, err := marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: sMsg}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeDescriptor(s.ID, sRaw); err == nil {
		t.Error("DecodeDescriptor accepted Stream column with TTL")
	}

	q := newQueue(71)
	q.Schema = typedEvents()
	q.Schema.Columns[0].TTL = colTTL
	if _, err := EncodeDescriptor(q); err == nil {
		t.Error("EncodeDescriptor accepted Queue column with TTL")
	}
	qMsg, err := queueMessage(q)
	if err != nil {
		t.Fatal(err)
	}
	qMsg.Schema.Columns[0].Ttl = colTTLPB
	qRaw, err := marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Queue{Queue: qMsg}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeDescriptor(q.ID, qRaw); err == nil {
		t.Error("DecodeDescriptor accepted Queue column with TTL")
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
	tbl.Columns[1].TTL = opt.Some(ColumnTTLSpec{
		Expr:                Expression{SQL: "p.id"},
		SetExpr:             Expression{SQL: "0"},
		ReferencedColumnIDs: []ColumnID{1},
		LinkedRefs: []LinkedTableColumnRef{
			{OwnerTable: 0, Link: 1, TargetTable: 0, TargetColumn: opt.None[ColumnID]()},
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
	colSpec, ok := tbl.Columns[1].TTL.Get()
	if !ok {
		t.Fatal("column TTL missing after SetID")
	}
	colRefs := colSpec.LinkedRefs
	if colRefs[0].OwnerTable != 42 || colRefs[0].TargetTable != 42 {
		t.Fatalf("column TTL self-link refs = %+v, want owner=42 target=42", colRefs[0])
	}
	if _, err := EncodeDescriptor(tbl); err != nil {
		t.Fatalf("EncodeDescriptor after SetID: %v", err)
	}
}
