package catalog

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestEventDescriptorRoundTripAndDropMutations(t *testing.T) {
	ev := &Event{
		ID:              44,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		TenantKey:       opt.Some(TenantKeySpec{Column: 1, Type: 9}),
		Columns: []Column{
			{ID: 1, Name: "ws_id", Type: tenantType(9, types.Of(types.UUID)), Stage: StagePublic},
			{ID: 2, Name: "amount", Type: types.Of(types.Int64), Stage: StagePublic},
		},
		Checks:           []Check{{ID: 1, Name: "pos", Condition: Expression{SQL: "amount >= 0"}, Stage: StagePublic}},
		MaxAge:           opt.Some[ids.DurationMicros](StreamMaxAgeMinMicros),
		MaxSize:          opt.Some[uint64](StreamMaxSizeMinBytes),
		MaxSizePerTenant: opt.Some[uint64](StreamMaxSizeMinBytes),
	}
	raw, err := EncodeDescriptor(ev)
	if err != nil {
		t.Fatalf("EncodeDescriptor(Event): %v", err)
	}
	kind, err := PeekDescriptorKind(raw)
	if err != nil || kind != KindEvent {
		t.Fatalf("PeekDescriptorKind(Event) = (%v, %v), want (KindEvent, nil)", kind, err)
	}
	got, err := DecodeDescriptor(ev.ID, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor(Event): %v", err)
	}
	gotEv, ok := got.(*Event)
	if !ok {
		t.Fatalf("DecodeDescriptor(Event) type = %T, want *Event", got)
	}
	if !reflect.DeepEqual(gotEv, ev) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", gotEv, ev)
	}
	if _, hasColSchema := ColumnSchemaOf(ev); hasColSchema {
		t.Fatal("ColumnSchemaOf(Event) = true, want false (no LINK fields)")
	}
	if _, hasEvSchema := EventsOf(ev); hasEvSchema {
		t.Fatal("EventsOf(Event) = true, want false")
	}

	// Non-tenant Event rejects max_bytes_per_tenant.
	bad := &Event{ID: 45, MaxSizePerTenant: opt.Some[uint64](StreamMaxSizeMinBytes)}
	if _, err := EncodeDescriptor(bad); err == nil {
		t.Fatal("EncodeDescriptor accepted non-tenant Event with max_bytes_per_tenant")
	}

	// DropMutations targets 0x2e, 0x2f, and StreamDelete{Drop: true}.
	entries, meta := eventkey.EventEntryGroupSpan(44), eventkey.EventMetaGroupSpan(44)
	wantDrops := []logentry.Mutation{
		logentry.TableDeleteRange{Lower: entries.Start, Upper: entries.End},
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.StreamDelete{Stream: 44, Drop: true},
	}
	if gotDrops := DropMutations(ev); !reflect.DeepEqual(gotDrops, wantDrops) {
		t.Fatalf("DropMutations(Event) = %+v, want %+v", gotDrops, wantDrops)
	}

	// EventLogSystemColumns returns exactly the 5 EVENT system columns in fixed order.
	cols := EventLogSystemColumns()
	wantNames := []string{"_event_id", "_seq", "_emitted_at", "_headers", "_caused_by"}
	if len(cols) != len(wantNames) {
		t.Fatalf("len(EventLogSystemColumns()) = %d, want %d", len(cols), len(wantNames))
	}
	for i, w := range wantNames {
		if cols[i].Name != w {
			t.Errorf("EventLogSystemColumns()[%d].Name = %q, want %q", i, cols[i].Name, w)
		}
	}
}

func TestEventLimitsAndKindPredicates(t *testing.T) {
	evName := dberr.Qualified(dberr.IdentOf(mustValidName(t, "public")), dberr.IdentOf(mustValidName(t, "ev")))
	makeEvent := func(nCols, nChecks int) *Event {
		ev := NewEvent(50)
		ev.MaxColumnID = ColumnID(nCols)
		for i := range nCols {
			ev.Columns = append(ev.Columns, Column{ID: ColumnID(i + 1), Name: fmt.Sprintf("c%d", i+1), Type: types.Of(types.Int64), Stage: StagePublic})
		}
		ev.MaxConstraintID = ConstraintID(nChecks)
		for i := range nChecks {
			ev.Checks = append(ev.Checks, Check{ID: ConstraintID(i + 1), Name: fmt.Sprintf("chk%d", i+1), Condition: Expression{SQL: "c1 >= 0"}, Stage: StagePublic})
		}
		return ev
	}
	if err := CheckDefinition(makeEvent(ColumnsMax, EventChecksMax), evName, []byte("x")); err != nil {
		t.Fatalf("CheckDefinition at exact limits failed: %v", err)
	}
	if err := CheckDefinition(makeEvent(ColumnsMax+1, 0), evName, []byte("x")); err == nil {
		t.Fatalf("CheckDefinition accepted %d columns on Event", ColumnsMax+1)
	}
	if err := CheckDefinition(makeEvent(1, EventChecksMax+1), evName, []byte("x")); err == nil {
		t.Fatalf("CheckDefinition accepted %d CHECK constraints on Event", EventChecksMax+1)
	}

	if linkChildKind(KindEvent) {
		t.Fatal("linkChildKind(KindEvent) = true, want false")
	}
	if !columnOwnerKind(KindEvent) {
		t.Fatal("columnOwnerKind(KindEvent) = false, want true")
	}
	parent := NewTable(60)
	if _, err := parent.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := parent.SetPrimaryKey("pk", []ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	parent.AddIncomingTableLink(IncomingTableLink{ChildKind: KindEvent, Table: 50, Link: 1, TableName: "public.ev", LinkName: "l"})
	if err := parent.validate(); err == nil {
		t.Fatal("Table.validate accepted IncomingTableLink with ChildKind=KindEvent")
	}

	nt := &NominalType{
		ID:    70,
		Base:  types.Of(types.Int64),
		Users: []TypeUser{{UserKind: KindEvent, Table: 50, Column: 1, TableName: "public.ev"}},
	}
	if err := nt.validate(); err != nil {
		t.Fatalf("NominalType.validate rejected KindEvent user: %v", err)
	}
}
