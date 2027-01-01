package catalog

import (
	"reflect"
	"testing"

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
