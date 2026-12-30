package node

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/consumerupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// settleSQL runs the statement sql, such as "ACK ON w $p1", with the
// receipt as $p1, in a batch of the tenant tn on n.
func settleSQL(t *testing.T, n *Node, sql, receipt string, tn tenant.Key) error {
	t.Helper()
	_, err := executeTx(n.leader, t.Context(), tn, []queryprocessor.Step{{SQL: sql, Params: paramsOf(types.StringValue(receipt))}}, nil, nil)
	return err
}

// deliveredTenant returns the tenant of the event of d, or the zero Key for
// an event with no tenant.
func deliveredTenant(t *testing.T, d delivery.Delivered) tenant.Key {
	t.Helper()
	dt, ok := d.Tenant.Get()
	if !ok {
		return tenant.Key{}
	}
	tn, err := tenant.Parse(dt.TypeID, dt.ID, "the tenant of the delivery")
	if err != nil {
		t.Fatal(err)
	}
	return tn
}

// testTenant returns the tenant id of the tenant type testTenantType.
func testTenant(t *testing.T, id string) tenant.Key {
	t.Helper()
	tn, err := tenant.Parse(testTenantType, id, "the tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	return tn
}

// deliverAll subscribes a worker to the target for the tenant tn, takes
// count deliveries, closes the worker, and returns the deliveries by the
// tenant of their events.
func deliverAll(t *testing.T, n *Node, target string, tn tenant.Key, count int) map[string]delivery.Delivered {
	t.Helper()
	w, err := n.Delivery().Subscribe(t.Context(), target, tn, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.AddCredits(uint64(count)); err != nil {
		t.Fatal(err)
	}
	n.o.Executor.RunUntilQuiet()
	out := map[string]delivery.Delivered{}
	for range count {
		d, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		dt, _ := d.Tenant.Get()
		out[dt.ID] = d
	}
	return out
}

// typedQueue returns a global Queue whose events have one column, so that
// a request with a tenant is not in its partition.
func typedQueue() catalog.Queue {
	q := testQueueDef()
	q.Schema = catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "id", Type: types.Of(types.Int64)}}, MaxColumnID: 1}}
	return q
}

// Extend checks its target before its receipt: a name of no object of the
// kind of the extension fails with OBJECT_NOT_FOUND, and a partition that the
// events of the target do not have with INVALID_REQUEST, whatever the
// receipt. Then a receipt of another partition fails with TENANT_MISMATCH,
// and a receipt that does not decode, of the other kind, or of another
// object with RECEIPT_INVALID.
func TestExtendChecksItsTargetBeforeItsReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		registerTestTenantType(t, n)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		tdef := tenantStream()
		tdef.ID = createStream(t, n, "tjobs", *tdef)
		createConsumer(t, n, "tw", tdef, "tjobs", consumerDef())
		createQueue(t, n, "q", typedQueue())
		emitEvents(t, n, def.ID, *def, "", 1)
		emitEvents(t, n, tdef.ID, *tdef, "tenant-a", 1)
		global := deliverAll(t, n, "w", tenant.Key{}, 1)[""].Receipt
		a := deliverAll(t, n, "tw", tenant.Key{}, 1)["tenant-a"].Receipt
		tenantA := testTenant(t, "tenant-a")
		none := reasons.Error{}
		for _, c := range []struct {
			name string
			l    delivery.Extension
			want reasons.Error
		}{
			{"a delivery of no target", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "missing", Receipt: global}, reasons.ObjectNotFound},
			{"a delivery of a Stream", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "jobs", Receipt: global}, reasons.ObjectNotFound},
			{"a scheduled event of a Consumer", delivery.Extension{Kind: delivery.ScheduledExtension, Target: "w", Receipt: global}, reasons.ObjectNotFound},
			{"a tenant on a global typed Queue", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "q", Tenant: tenantA, Receipt: "nope"}, reasons.InvalidRequest},
			{"a tenant on a global Consumer", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "w", Tenant: tenantA, Receipt: "nope"}, reasons.InvalidRequest},
			{"no tenant on a Consumer with TENANT KEY", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "tw", Receipt: "nope"}, reasons.InvalidRequest},
			{"a receipt that does not decode", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "w", Receipt: "nope"}, reasons.ReceiptInvalid},
			{"a receipt of a tenant with no tenant", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "w", Receipt: a}, reasons.TenantMismatch},
			{"a receipt with no tenant with a tenant", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "tw", Tenant: tenantA, Receipt: global}, reasons.TenantMismatch},
			{"a receipt of another tenant", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "tw", Tenant: testTenant(t, "tenant-b"), Receipt: a}, reasons.TenantMismatch},
			{"a receipt of a delivery as a scheduled event", delivery.Extension{Kind: delivery.ScheduledExtension, Target: "jobs", Receipt: global}, reasons.ReceiptInvalid},
			{"a receipt of a delivery of another object", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "q", Receipt: global}, reasons.ReceiptInvalid},
			{"the delivery with no tenant", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "w", Receipt: global}, none},
			{"the delivery of a tenant", delivery.Extension{Kind: delivery.DeliveryExtension, Target: "public.tw", Tenant: tenantA, Receipt: a}, none},
		} {
			err := n.Delivery().Extend(t.Context(), c.l, 0, internalcap.MintLoopbackExtend())
			if (c.want == none) != (err == nil) || (err != nil && !hasReasonOf(err, c.want)) {
				t.Errorf("Extend of %s = %v, want %q", c.name, err, c.want.Reason())
			}
		}
	})
}

// Extend of a delivery moves its deadline to ack_wait after the extension:
// the receipt stays valid past the deadline of the delivery, while a
// delivery that no Extend moved expires.
func TestExtendMovesTheDeadlineOfTheDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		registerTestTenantType(t, n)
		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		tdef := tenantStream()
		tdef.ID = createStream(t, n, "tjobs", *tdef)
		createConsumer(t, n, "tw", tdef, "tjobs", consumerDef())
		emitEvents(t, n, def.ID, *def, "", 1)
		emitEvents(t, n, tdef.ID, *tdef, "tenant-a", 1)
		global := deliverAll(t, n, "w", tenant.Key{}, 1)[""]
		a := deliverAll(t, n, "tw", tenant.Key{}, 1)["tenant-a"]
		sleepBubble(20 * time.Second)
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.DeliveryExtension, Target: "w", Receipt: global.Receipt}, 0, internalcap.MintLoopbackExtend()); err != nil {
			t.Fatal(err)
		}
		sleepBubble(15 * time.Second)
		n.o.Executor.RunUntilQuiet()
		if err := settleSQL(t, n, "ACK ON w $p1", global.Receipt, tenant.Key{}); err != nil {
			t.Errorf("the ACK of the extended delivery after its first deadline = %v, want nil", err)
		}
		if err := settleSQL(t, n, "ACK ON tw $p1", a.Receipt, deliveredTenant(t, a)); !hasReasonOf(err, reasons.ReceiptInvalid) {
			t.Errorf("the ACK of the delivery that no Extend moved after its deadline = %v, want RECEIPT_INVALID", err)
		}
	})
}

// A worker that subscribes for one tenant gets the events of that tenant
// alone, also when the other tenants share its shard. A tenant of a target
// whose events have no tenant fails with INVALID_REQUEST.
func TestAWorkerOfOneTenantGetsTheEventsOfItsTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		createQueue(t, n, "q", typedQueue())
		first, second := sameShardTenants(t)
		emitEvents(t, n, def.ID, *def, second, 2)
		emitEvents(t, n, def.ID, *def, first, 2)
		w, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, first), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(6); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		for range 2 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if dt, ok := d.Tenant.Get(); !ok || dt.ID != first {
				t.Fatalf("the worker of %s got an event of the tenant %q", first, dt.ID)
			}
		}
		n.o.Executor.RunUntilQuiet()
		if queued := w.Queued(); queued != 0 {
			t.Fatalf("the worker of %s holds %d more events, want none", first, queued)
		}
		if _, err := n.Delivery().Subscribe(t.Context(), "q", testTenant(t, first), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {})); !hasReasonOf(err, reasons.InvalidRequest) {
			t.Fatalf("a worker of a tenant on a global typed Queue = %v, want INVALID_REQUEST", err)
		}
		all := deliverAll(t, n, "w", tenant.Key{}, 2)
		if _, ok := all[second]; !ok {
			t.Fatalf("the worker of every tenant got %v, want the events that the worker of %s left", all, first)
		}
	})
}

// tenantSchema returns the definition of the events of a target with
// TENANT KEY of the tenant type testTenantType.
func tenantSchema() catalog.EventSchema {
	ws := types.NominalOf(types.NominalTarget{ID: testTenantType, Schema: catalog.PublicName, Name: "tk", IsTenant: true}, types.Of(types.String))
	return catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "ws", Type: ws}}, MaxColumnID: 1, TenantColumn: 1, TenantType: testTenantType}}
}

// otherShardTenants returns two tenants of testTenantType on two Data
// Shards.
func otherShardTenants(t *testing.T) (string, string) {
	t.Helper()
	sm := shardmap.Default()
	first := "tenant-000"
	for i := 1; i < 200; i++ {
		tenant := fmt.Sprintf("tenant-%03d", i)
		if sm.ShardForTenant(testTenantType, tenant) != sm.ShardForTenant(testTenantType, first) {
			return first, tenant
		}
	}
	t.Fatal("all the tenants are on one shard")
	return "", ""
}

// A worker with no tenant on a Consumer of a Stream with TENANT KEY, and on
// a Queue with TENANT KEY, gets the events of every tenant from every Data
// Shard. A tenant of another tenant type fails with INVALID_REQUEST.
func TestAWorkerWithNoTenantGetsTheEventsOfEveryTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		registerTestTenantType(t, n)
		def := testStream()
		def.Schema = tenantSchema()
		def.ID = createStream(t, n, "jobs", *def)
		createConsumer(t, n, "w", def, "jobs", consumerDef())
		q := testQueueDef()
		q.Schema = tenantSchema()
		q.MaxInflight, q.MaxInflightPerTenant = opt.None[uint64](), opt.Some[uint64](16)
		q.ID = createQueue(t, n, "q", q)
		first, second := otherShardTenants(t)
		for i, tn := range []string{first, second} {
			emitEvents(t, n, def.ID, *def, tn, 1)
			sh := shardOf(n, tn)
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: q.ID, Limits: consumerupkeep.AdjudicatorLimits(q.Limits()),
				Event: logentry.StreamEvent{EventID: [16]byte{0x0a, 15: byte(i)}, HasTenant: true, TenantTypeID: testTenantType, Tenant: tn, Payload: logentry.NewEventBytes(eventPayload(t, q.Schema, tn, nil))},
			}}})
		}
		other, err := tenant.Parse(testTenantType+1, first, "the tenant of the test")
		if err != nil {
			t.Fatal(err)
		}
		for _, target := range []string{"w", "q"} {
			got := deliverAll(t, n, target, tenant.Key{}, 2)
			if _, ok := got[first]; !ok {
				t.Errorf("the worker of %s with no tenant got %v, want the events of %s and %s", target, got, first, second)
			}
			if _, ok := got[second]; !ok {
				t.Errorf("the worker of %s with no tenant got %v, want the events of %s and %s", target, got, first, second)
			}
			if _, err := n.Delivery().Subscribe(t.Context(), target, other, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {})); !hasReasonOf(err, reasons.InvalidRequest) {
				t.Errorf("a worker of %s for a tenant of another tenant type = %v, want INVALID_REQUEST", target, err)
			}
		}
	})
}

// A Queue extends the deadlines of its deliveries and of its scheduled events: a
// worker of one tenant gets the events of its tenant, Extend moves the
// deadline of a delivery and the visible_at of a VISIBLE AFTER event, and
// refuses a VISIBLE AT event. CANCEL ON the Queue deletes a scheduled event
// by its receipt and by its name, and DEFER ON the Queue delivers the event again without a new delivery in
// its count.
func TestTheDeadlinesOfAQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := streamNode(t, clock.NewVirtual(clock.Real{}), nil)
		registerTestTenantType(t, n)
		q := testQueueDef()
		q.Schema = withPayload(tenantSchema())
		q.MaxInflight, q.MaxInflightPerTenant = opt.None[uint64](), opt.Some[uint64](16)
		q.ID = createQueue(t, n, "jobs", q)
		first, second := sameShardTenants(t)
		sh := shardOf(n, first)
		emitNamed := func(tn string, b byte, sch commitrequest.Schedule, name string) string {
			t.Helper()
			id := [16]byte{0x09, 14: byte(sch.Kind), 15: b}
			commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), StreamOps: []commitrequest.StreamOp{commitrequest.StreamEmit{
				Stream: q.ID, Limits: consumerupkeep.AdjudicatorLimits(q.Limits()),
				Event:    logentry.StreamEvent{EventID: id, HasTenant: true, TenantTypeID: testTenantType, Tenant: tn, HasName: name != "", Name: logentry.NewEventText(name), Payload: logentry.NewEventBytes(eventPayload(t, q.Schema, tn, []byte{b}))},
				Schedule: sch,
			}}})
			if sch.Kind == commitrequest.ScheduleNone {
				return ""
			}
			r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: q.ID, EventID: id, Token: streamkey.NewReceiptToken(sch.Token), Tenant: keyspace.ForTenant(testTenantType, tn)})
			if err != nil {
				t.Fatal(err)
			}
			return r
		}
		emit := func(tn string, b byte, sch commitrequest.Schedule) string {
			t.Helper()
			return emitNamed(tn, b, sch, "")
		}
		emit(second, 1, commitrequest.Schedule{})
		emit(first, 2, commitrequest.Schedule{})
		after := emit(first, 3, commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 60_000_000, LatestMicros: testLatestTimestampMicros, Token: 5})
		at := emit(first, 4, commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(clock.Real{}.WallNow().Time().Add(time.Hour).UnixMicro()), LatestMicros: testLatestTimestampMicros, Token: 6})
		canceled := emit(first, 5, commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 60_000_000, LatestMicros: testLatestTimestampMicros, Token: 7})
		named := emitNamed(first, 6, commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: 60_000_000, LatestMicros: testLatestTimestampMicros, Token: 8}, "n")
		tn := testTenant(t, first)

		d := deliverAll(t, n, "jobs", tn, 1)[first]
		if p := payloadOf(d); len(p) != 1 || p[0] != 2 || d.DeliverCount != 1 {
			t.Fatalf("the worker of %s got the event %v with %d deliveries, want its visible event", first, p, d.DeliverCount)
		}
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.DeliveryExtension, Target: "jobs", Tenant: tn, Receipt: d.Receipt}, 0, internalcap.MintLoopbackExtend()); err != nil {
			t.Errorf("Extend of a delivery of the queue = %v", err)
		}
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.ScheduledExtension, Target: "jobs", Tenant: tn, Receipt: after}, 0, internalcap.MintLoopbackExtend()); err != nil {
			t.Errorf("Extend of a VISIBLE AFTER event of the queue = %v", err)
		}
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.ScheduledExtension, Target: "jobs", Tenant: tn, Receipt: at}, 0, internalcap.MintLoopbackExtend()); !hasReasonOf(err, reasons.ReceiptInvalid) {
			t.Errorf("Extend of a VISIBLE AT event of the queue = %v, want RECEIPT_INVALID", err)
		}
		if _, err := executeTx(n.leader, t.Context(), tn, []queryprocessor.Step{{SQL: "CANCEL ON jobs RECEIPT $p1", Params: paramsOf(types.StringValue(canceled))}}, nil, nil); err != nil {
			t.Errorf("CANCEL ON the queue = %v", err)
		}
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.ScheduledExtension, Target: "jobs", Tenant: tn, Receipt: canceled}, 0, internalcap.MintLoopbackExtend()); !hasReasonOf(err, reasons.ReceiptInvalid) {
			t.Errorf("Extend of a canceled event of the queue = %v, want RECEIPT_INVALID", err)
		}
		for i, want := range []uint64{1, 0} {
			res, err := executeTx(n.leader, t.Context(), tn, []queryprocessor.Step{{SQL: "CANCEL ON jobs NAMED 'n'"}}, nil, nil)
			if err != nil || len(res) != 1 || res[0].MatchedCount != opt.Some(want) || res[0].ChangedCount != opt.Some(want) {
				t.Errorf("CANCEL ON the queue NAMED 'n' %d = %+v, %v, want matched_count=%d changed_count=%d", i+1, res, err, want, want)
			}
		}
		if err := n.Delivery().Extend(t.Context(), delivery.Extension{Kind: delivery.ScheduledExtension, Target: "jobs", Tenant: tn, Receipt: named}, 0, internalcap.MintLoopbackExtend()); !hasReasonOf(err, reasons.ReceiptInvalid) {
			t.Errorf("Extend of the event of the queue that CANCEL NAMED canceled = %v, want RECEIPT_INVALID", err)
		}
		if err := settleSQL(t, n, "DEFER ON jobs $p1 DELAY 1s", d.Receipt, tn); err != nil {
			t.Fatalf("DEFER ON the queue = %v", err)
		}
		sleepBubble(2 * time.Second)
		if err := n.AdvanceTransitions(t.Context(), clock.Real{}.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		again := deliverAll(t, n, "jobs", tn, 1)[first]
		if p := payloadOf(again); len(p) != 1 || p[0] != 2 || again.DeliverCount != 1 {
			t.Fatalf("after DEFER the worker got the event %v with %d deliveries, want the same event with 1", p, again.DeliverCount)
		}
		if err := settleSQL(t, n, "ACK ON jobs $p1", again.Receipt, tn); err != nil {
			t.Fatalf("ACK ON the queue = %v", err)
		}
	})
}
