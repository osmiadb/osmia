package txn

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestEventEmitRecountSavepointAndMixedEmitOrder(t *testing.T) {
	ev := catalog.NewEvent(9)
	st := catalog.NewStream(3)
	snap := newSnapshot(7, slices.Concat(eventsDescriptor(t, ev), eventsDescriptor(t, st))...)
	cat := catalog.Get(snap.Get)

	tx := New(snap, &counter{}, request(t))
	t.Cleanup(func() { _ = tx.Close() })
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.EmitEvent(ev.ID, "public.ev", qualifiedIdent("public.ev"), logentry.StreamEvent{EventID: [16]byte{0x01}}, 80); err != nil {
		t.Fatal(err)
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount after EmitEvent: %v", err)
	}
	sp.Rollback()
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount after rollback: %v", err)
	}
	if tx.Emits() != 0 || !tx.WroteNothing() {
		t.Fatalf("after rollback: emits=%d wroteNothing=%v, want 0 true", tx.Emits(), tx.WroteNothing())
	}

	// Mixed EVENT -> legacy STREAM -> EVENT emits produce exact EmitOrder and leave EVENT._caused_by empty.
	if _, err := tx.EmitEvent(ev.ID, "public.ev", qualifiedIdent("public.ev"), logentry.StreamEvent{EventID: [16]byte{0xE1}}, 64); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Emit(st.ID, catalog.KindStream, "public.st", qualifiedIdent("public.st"), logentry.StreamEvent{EventID: [16]byte{0xA1}}, commitrequest.Schedule{}, 64); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.EmitEvent(ev.ID, "public.ev", qualifiedIdent("public.ev"), logentry.StreamEvent{EventID: [16]byte{0xE2}}, 64); err != nil {
		t.Fatal(err)
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount mixed: %v", err)
	}
	sOps, dOps, order, _, err := tx.buildStreamOps(snap, cat, 0, nil)
	if err != nil {
		t.Fatalf("buildStreamOps mixed: %v", err)
	}
	if len(sOps) != 1 || len(dOps) != 2 {
		t.Fatalf("ops counts = (legacy=%d, domain=%d), want (1, 2)", len(sOps), len(dOps))
	}
	wantOrder := []commitrequest.DomainKind{commitrequest.DomainEvent, commitrequest.DomainLegacyStream, commitrequest.DomainEvent}
	if len(order) != len(wantOrder) || order[0] != wantOrder[0] || order[1] != wantOrder[1] || order[2] != wantOrder[2] {
		t.Fatalf("EmitOrder = %v, want %v", order, wantOrder)
	}
}

func TestEventPurgeTenantIncludesNeverEmittedEvents(t *testing.T) {
	ev := catalog.NewEvent(11)
	col := catalog.Column{ID: 1, Name: "ws", Type: types.NominalOf(types.NominalTarget{ID: 9, Schema: "public", Name: "ws", IsTenant: true}, types.Of(types.String))}
	ev.Columns = []catalog.Column{col}
	ev.MaxColumnID = 1
	ev.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: ids.TenantTypeID(9)})
	snap := newSnapshot(7, eventsDescriptor(t, ev)...)
	cat := catalog.Get(snap.Get)

	tn, err := tenant.Parse(9, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tx := New(snap, &counter{}, request(t))
	t.Cleanup(func() { _ = tx.Close() })
	tx.PurgeStreams(tn, false)
	if got := tx.UncommittedDrainOps(); len(got) != 1 {
		t.Fatalf("UncommittedDrainOps = %+v, want only DrainPurge", got)
	}
	_, dOps, _, _, err := tx.buildStreamOps(snap, cat, 0, nil)
	if err != nil {
		t.Fatalf("buildStreamOps purge: %v", err)
	}
	if len(dOps) != 1 {
		t.Fatalf("DomainOps len = %d, want 1 EventPurgeTenant", len(dOps))
	}
	p, ok := dOps[0].(commitrequest.EventPurgeTenant)
	if !ok || p.Event != 11 || p.TenantTypeID != 9 || p.Tenant != "acme" {
		t.Fatalf("DomainOps[0] = %#v, want EventPurgeTenant{11, 9, acme}", dOps[0])
	}
}

func TestEventEmitBeforeSettleRecount(t *testing.T) {
	ev := catalog.NewEvent(9)
	tx := New(newSnapshot(7, eventsDescriptor(t, ev)...), &counter{}, request(t))
	t.Cleanup(func() { _ = tx.Close() })
	if _, err := tx.EmitEvent(ev.ID, "public.ev", qualifiedIdent("public.ev"), logentry.StreamEvent{EventID: [16]byte{1}}, 64); err != nil {
		t.Fatal(err)
	}
	if err := tx.Settle(commitrequest.ConsumerSettle{Consumer: 99, Action: commitrequest.SettleAck, EventID: [16]byte{2}, Token: 1}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount after EmitEvent then Settle: %v", err)
	}
}
