package catalog

import (
	"reflect"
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
			{OwnerTable: 50, Link: 1, TargetTable: 60, TargetColumn: 2},
		},
	})
	tbl.Columns[1].TTL = opt.Some(ColumnTTLSpec{
		Expr:                Expression{SQL: "expires_at"},
		SetExpr:             Expression{SQL: "'redacted'"},
		ReferencedColumnIDs: []ColumnID{1, 2},
		LinkedRefs:          nil,
	})
	tbl.OnDeleteEmits = []OnDeleteEmit{
		{
			ID:                  1,
			Name:                "emit_del",
			SystemNamed:         false,
			TargetKind:          KindStream,
			TargetID:            70,
			TargetColumnIDs:     []ColumnID{1},
			Values:              []Expression{{SQL: "id"}},
			OrderingKey:         opt.Some(Expression{SQL: "id"}),
			Headers:             opt.Some(Expression{SQL: "map('k', 'v')"}),
			Where:               opt.Some(Expression{SQL: "id > 0"}),
			ReferencedColumnIDs: []ColumnID{1},
			Stage:               StageWriteOnly,
		},
	}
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
		{"column TTL empty set expr", func(x *Table) { x.Columns[1].TTL = opt.Some(ColumnTTLSpec{Expr: Expression{SQL: "a"}}) }},
		{"delete hook non-stream/queue target", func(x *Table) { x.OnDeleteEmits[0].TargetKind = KindTable }},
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

	// PendingDdl op=13 (add_on_delete) stays rejected while unimplemented.
	rawPending, err := marshal(&internalv1.Descriptor{
		Kind: &internalv1.Descriptor_Table{
			Table: &internalv1.TableDescriptor{
				KeyVersion: uint32(KeyVersion1),
				PendingDdl: []*internalv1.PendingDdl{{
					JobId: func() []byte { b := jid.Bytes(); return b[:] }(),
					Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
					Op:    &internalv1.PendingDdl_AddOnDelete{AddOnDelete: &internalv1.PendingAddOnDelete{HookId: 1}},
				}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeDescriptor(tbl.ID, rawPending); err == nil {
		t.Error("DecodeDescriptor unexpectedly accepted PendingAddOnDelete op=13")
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
