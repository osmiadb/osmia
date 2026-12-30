package adjudicator

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// fenceTx commits a transaction of the tenant with the token token, the
// fence transition tr, and the operations ops.
func (e *consumerEnv) fenceTx(t *testing.T, tenant string, token fencetoken.Digest, tr commitrequest.FenceTransition, ops ...commitrequest.StreamOp) {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog), StreamOps: ops,
		Tenant: tenantKey(tenant), FencePrecondition: &commitrequest.FencePrecondition{Token: token}, FenceTransition: tr,
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the transaction of the tenant %q with the fence transition %+v = %+v, %v, want Committed", tenant, tr, ans, err)
	}
	if ans.LSN != 0 {
		e.a.Release(ans.Ticket)
	}
}

var (
	fenceStepPlain   = commitrequest.FenceTransition{Fence: commitrequest.FencePlain}
	unfenceStepPlain = commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain}
)

// fencedConsumer returns a Consumer of the stream whose events have the
// tenant type of the tests.
func fencedConsumer(id uint64) Consumer {
	c := testConsumer(id, 1)
	c.TenantType = testTenantType
	return c
}

// tenantOfTest returns the state of the tenant of the tests in st.
func tenantOfTest(t *testing.T, st *consumerState, tenant string) *tenantState {
	t.Helper()
	ts, ok := st.tenants[string(tenantPart(t, tenant))]
	if !ok {
		t.Fatalf("the Consumer has no state of the tenant %q", tenant)
	}
	return ts
}

// inRing reports whether the ring of the scheduler of c holds the tenant.
func (e *consumerEnv) inRing(t *testing.T, c Consumer, tenant string) bool {
	t.Helper()
	part := tenantPart(t, tenant)
	s := e.a.streams.cons.scheds[c.ID]
	if s == nil {
		return false
	}
	st := s.members[string(part)]
	return st != nil && st.inRing
}

// FENCE TENANT gives back each event of the tenant in delivery: it waits
// for a delivery again with one delivery less and its ordering key free,
// and its receipt names no delivery. The fence uses up no max_deliver, so
// fences one after another move no event to the DLQ. While the tenant is
// fenced, no decision delivers its events, its waiting events that become
// due wait, the tenant has no key among the earliest waiting events, and
// the ring holds it not; another tenant goes on. UNFENCE TENANT writes the
// key again, wakes the Consumer, and the events are delivered with their
// counts. The cache holds nothing of the state before FENCE TENANT, so its
// decision reads what it needs and decides again.
func TestAFenceGivesBackTheDeliveriesOfItsTenant(t *testing.T) {
	c := fencedConsumer(10)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c))
	x, y, z, w := e.event(1, "a", "k"), e.event(1, "a", "k"), e.event(1, "a", ""), e.event(1, "b", "")
	e.mustCommit(t, x, y, z, w)
	first := e.deliver(t, c, 10)
	if len(first) != 3 {
		t.Fatalf("the first deliveries are %d, want x, z, and w", len(first))
	}
	byID := map[[16]byte]commitrequest.Delivery{}
	for _, d := range first {
		byID[d.EventID] = d
	}
	if err := e.settle(t, c, byID[x.Event.EventID], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	again := e.deliver(t, c, 10)
	if len(again) != 1 || again[0].EventID != x.Event.EventID || again[0].DeliverCount != 2 {
		t.Fatalf("the deliveries after a NAK are %+v, want x with its second delivery", again)
	}
	xd := again[0]
	if err := e.settle(t, c, byID[z.Event.EventID], commitrequest.SettleDefer, time.Hour, true); err != nil {
		t.Fatal(err)
	}
	zDue := e.clk.WallNow().Time().Add(time.Hour).UnixMicro()

	token := fenceToken(t, 1)
	e.dropStreamCache()
	e.fenceTx(t, "a", token, fenceStepPlain)
	st := e.checkConsumer(t, c)
	ts := tenantOfTest(t, st, "a")
	if p, ok := ts.pending[x.Event.EventID]; !ok || p.DeliverCount != 1 {
		t.Fatalf("after FENCE TENANT x waits for a delivery %v with %+v, want it with one delivery", ok, p)
	}
	if f := ts.inflight[z.Event.EventID]; f.State != consumerkey.StateDeferred || ts.stats.WaitDueAt != ids.EpochMicros(zDue) {
		t.Fatalf("after FENCE TENANT z has the state %d, and the counts the wait %d, want z deferred until %d", f.State, ts.stats.WaitDueAt, zDue)
	}
	if len(ts.locks[0]) != 0 || st.meta.ShardDeliveringCount != 1 || st.meta.ShardInProcessCount != 2 {
		t.Fatalf("after FENCE TENANT the tenant holds the ordering keys %v, and the shard %+v, want no key, w in delivery, and z deferred", ts.locks[0], st.meta)
	}
	if err := e.settle(t, c, xd, commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("an ACK of the delivery before the fence = %v, want RECEIPT_INVALID", err)
	}
	if e.inRing(t, c, "a") {
		t.Fatal("the ring holds the fenced tenant")
	}
	if ds := e.deliver(t, c, 10); len(ds) != 0 {
		t.Fatalf("the deliveries of a fenced tenant are %+v, want none", ds)
	}
	if ds := e.deliverTo(t, c, "a", 10); len(ds) != 0 {
		t.Fatalf("the deliveries to the fenced tenant alone are %+v, want none", ds)
	}
	e.clk.add(2 * time.Hour)
	v := e.event(1, "b", "")
	e.mustCommit(t, v)
	if ds := e.deliver(t, c, 10); len(ds) != 1 || ds[0].EventID != v.Event.EventID {
		t.Fatalf("the deliveries while a is fenced are %+v, want the new event of b alone", ds)
	}
	e.checkConsumer(t, c)

	ready := e.ready[c.ID]
	e.fenceTx(t, "a", token, unfenceStepPlain)
	st = e.checkConsumer(t, c)
	if st.waits[string(tenantPart(t, "a"))] != zDue || e.ready[c.ID] == ready {
		t.Fatalf("after UNFENCE TENANT the key of the waiting event of a is %v, and the Consumer was woken %v, want %d and woken", st.waits, e.ready[c.ID] != ready, zDue)
	}
	got := e.deliver(t, c, 10)
	if len(got) != 2 || got[0].EventID != x.Event.EventID || got[0].DeliverCount != 2 || got[1].EventID != z.Event.EventID || got[1].DeliverCount != 1 || got[1].DeferCount != 1 {
		t.Fatalf("the deliveries after UNFENCE TENANT are %+v, want x with its second delivery, then z after its DEFER", got)
	}
	xd = got[0]
	if err := e.settle(t, c, got[1], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		token := fenceToken(t, byte(2+i))
		e.fenceTx(t, "a", token, fenceStepPlain)
		e.fenceTx(t, "a", token, unfenceStepPlain)
		ds := e.deliverTo(t, c, "a", 10)
		if len(ds) != 1 || ds[0].EventID != x.Event.EventID || ds[0].DeliverCount != 2 {
			t.Fatalf("the deliveries after fence %d are %+v, want x with its second delivery", i, ds)
		}
		xd = ds[0]
	}
	if st := e.checkConsumer(t, c); st.meta.ShardDLQCount != 0 {
		t.Fatalf("the fences moved %d events to the DLQ", st.meta.ShardDLQCount)
	}
	if err := e.settle(t, c, xd, commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if ds := e.deliverTo(t, c, "a", 10); len(ds) != 1 || ds[0].EventID != y.Event.EventID {
		t.Fatalf("the deliveries after the ACK of x are %+v, want y, which waited for its ordering key", ds)
	}
	e.checkConsumer(t, c)
}

// tenantPart returns the tenant part of the tenant of the tests.
func tenantPart(t *testing.T, tenant string) []byte {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(tenantKey(tenant))
	if err != nil {
		t.Fatal(err)
	}
	return part
}

// A transaction with FENCE TENANT and UNFENCE TENANT gives back the
// deliveries of its tenant, and leaves the tenant not fenced: the key of its
// earliest waiting event stays, and the events are delivered again at once.
func TestAFenceAndAnUnfenceInOneTransactionGiveBackTheDeliveries(t *testing.T) {
	c := fencedConsumer(10)
	e := newConsumerEnv(newTestSet().add(c))
	x, z := e.event(1, "a", ""), e.event(1, "a", "")
	e.mustCommit(t, x, z)
	ds := e.deliver(t, c, 10)
	if len(ds) != 2 {
		t.Fatalf("the first deliveries are %d, want 2", len(ds))
	}
	if err := e.settle(t, c, ds[1], commitrequest.SettleDefer, time.Hour, true); err != nil {
		t.Fatal(err)
	}
	token := fenceToken(t, 1)
	e.fenceTx(t, "a", token, commitrequest.FenceTransition{Fence: commitrequest.FencePlain, Unfence: commitrequest.UnfencePlain})
	if _, fenced := e.a.TenantFence(tenantKey("a")); fenced {
		t.Fatal("the tenant is fenced after FENCE TENANT and UNFENCE TENANT")
	}
	st := e.checkConsumer(t, c)
	if _, ok := st.waits[string(tenantPart(t, "a"))]; !ok {
		t.Fatal("the transaction deleted the key of the waiting event of the tenant")
	}
	got := e.deliver(t, c, 10)
	if len(got) != 1 || got[0].EventID != ds[0].EventID || got[0].DeliverCount != 1 {
		t.Fatalf("the deliveries after the transaction are %+v, want the first event again with one delivery", got)
	}
}

// A walking scheduler passes a fenced tenant, and the other tenants take
// their turns. A REDRIVE of the fenced tenant in a transaction with its
// token puts no member of it in the ring. The test lowers the budget of the
// schedulers, so that 150 tenants take them over it.
func TestTheDeliveriesPassAFencedTenant(t *testing.T) {
	for _, walking := range []bool{false, true} {
		t.Run(fmt.Sprint("walking=", walking), func(t *testing.T) {
			c := fencedConsumer(10)
			c.MaxDeliver = 1
			budget := int64(0)
			if walking {
				budget = 4096
			}
			e := newConsumerEnvWithBudget(newTestSet().add(c), budget)
			var ops []commitrequest.StreamOp
			for i := range 150 {
				ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
			}
			a := []commitrequest.StreamOp{e.event(1, "a", ""), e.event(1, "a", "")}
			e.commitMany(t, append(ops, a...))
			dead := e.deliverTo(t, c, "a", 1)
			if len(dead) != 1 {
				t.Fatalf("the delivery to a is %+v, want one event", dead)
			}
			e.settleAll(t, c, commitrequest.SettleTerm, dead...)
			token := fenceToken(t, 1)
			e.fenceTx(t, "a", token, fenceStepPlain)
			e.fenceTx(t, "a", token, commitrequest.FenceTransition{}, e.redriveOf(t, c, dead...))
			if e.inRing(t, c, "a") {
				t.Fatal("the ring holds the fenced tenant after a REDRIVE")
			}
			got := e.deliverAll(t, c, 20, commitrequest.MaxDeliveredEvents)
			if walking {
				e.checkWalksCross(t, c, walkWindow)
			}
			if len(got) != 150 {
				t.Fatalf("the deliveries are %d, want one for each tenant that is not fenced", len(got))
			}
			for _, d := range got {
				if tenantID(d.Tenant) == "a" {
					t.Fatalf("the fenced tenant got the delivery %+v", d)
				}
			}
			e.fenceTx(t, "a", token, unfenceStepPlain)
			if got := e.deliverAll(t, c, 5, commitrequest.MaxDeliveredEvents); len(got) != 2 {
				t.Fatalf("the deliveries after UNFENCE TENANT are %d, want the two events of a", len(got))
			}
			e.checkConsumer(t, c)
		})
	}
}

// While a tenant is fenced, a change of its waiting events writes no key of
// its earliest waiting event: max_age deletes the earliest one, and the
// counts of the tenant hold the time of the next one alone.
func TestAFencedTenantGetsNoKeyOfItsWaitingEvents(t *testing.T) {
	c := fencedConsumer(10)
	e := newConsumerEnv(newTestSet().add(c))
	z1 := e.event(1, "a", "")
	e.mustCommit(t, z1)
	e.clk.add(30 * time.Minute)
	z2 := e.event(1, "a", "")
	e.mustCommit(t, z2)
	ds := e.deliver(t, c, 10)
	if len(ds) != 2 {
		t.Fatalf("the deliveries are %d, want 2", len(ds))
	}
	for i, d := range ds {
		if err := e.settle(t, c, d, commitrequest.SettleDefer, time.Duration(10+i)*time.Hour, true); err != nil {
			t.Fatal(err)
		}
	}
	token := fenceToken(t, 1)
	e.fenceTx(t, "a", token, fenceStepPlain)
	e.clk.add(45 * time.Minute)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Hour.Microseconds())})
	st := e.checkConsumer(t, c)
	ts := tenantOfTest(t, st, "a")
	if _, ok := ts.inflight[z1.Event.EventID]; ok || len(ts.inflight) != 1 {
		t.Fatalf("after max_age the tenant has %d events in process, want z2 alone", len(ts.inflight))
	}
	e.fenceTx(t, "a", token, unfenceStepPlain)
	st = e.checkConsumer(t, c)
	if at, ok := st.waits[string(tenantPart(t, "a"))]; !ok || ids.EpochMicros(at) != ts.stats.WaitDueAt {
		t.Fatalf("after UNFENCE TENANT the key of the earliest waiting event is at %d, %v, want %d", at, ok, ts.stats.WaitDueAt)
	}
}

// UNFENCE TENANT gives the time at which the earliest waiting event of the
// tenant is due as the NextDue of its answer, once its entry committed: the
// fence deleted the key of that event among the earliest waiting events, so
// a pass of the transitions while the tenant was fenced found no deadline
// of it, and the unfence brings the pass to the event at its time.
func TestAnUnfenceGivesTheTimeOfTheWaitingEventsOfItsTenant(t *testing.T) {
	c := fencedConsumer(10)
	e := newConsumerEnv(newTestSet().add(c))
	var due []int64
	e.a.nextDue = func(d commitrequest.NextDue) {
		if at, ok := d.Date.Get(); ok {
			due = append(due, int64(at))
		}
	}
	e.mustCommit(t, e.event(1, "a", ""))
	ds := e.deliver(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("the deliveries are %d, want 1", len(ds))
	}
	const delay = 10 * time.Second
	if err := e.settle(t, c, ds[0], commitrequest.SettleDefer, delay, true); err != nil {
		t.Fatal(err)
	}
	want := e.clk.WallNow().Time().Add(delay).UnixMicro()
	token := fenceToken(t, 1)
	e.clk.add(time.Second)
	e.fenceTx(t, "a", token, fenceStepPlain)
	e.clk.add(time.Second)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	e.clk.add(time.Second)
	due = nil
	e.fenceTx(t, "a", token, unfenceStepPlain)
	if !slices.Contains(due, want) {
		t.Fatalf("the UNFENCE TENANT gave the deadlines %v, want the time %d of the deferred event", due, want)
	}
}

// scanCursor returns the cursor of the scan of the tenant in the scheduler
// of c: the cursor of its member in the ring, or the cursor of the walk
// when it is in the tenant.
func (e *consumerEnv) scanCursor(t *testing.T, c Consumer, tenant string) []byte {
	t.Helper()
	s := e.a.streams.cons.scheds[c.ID]
	if s == nil {
		return nil
	}
	part := string(tenantPart(t, tenant))
	if s.overflow {
		if _, curPart, ok := pendingCursor(s.id, s.cursor); ok && curPart == part && !bytes.Equal(s.cursor, tenantStartCursor(s.id, part)) {
			return s.cursor
		}
		return nil
	}
	if st := s.members[part]; st != nil {
		return st.skip
	}
	return nil
}

// A FENCE TENANT and an UNFENCE TENANT in one transaction give back an
// event without an ordering key at a place before the cursor of the scan of
// its tenant, which events with a held ordering key moved past it. The scan
// starts again before the event, which the next decision delivers. The budget of
// the walking scheduler holds no member, and it reads two keys in a
// decision, so that its cursor stops among the held events.
func TestAFenceAndAnUnfenceInOneTransactionDeliverAnEventBeforeTheScan(t *testing.T) {
	for _, walking := range []bool{false, true} {
		t.Run(fmt.Sprint("walking=", walking), func(t *testing.T) {
			c := fencedConsumer(10)
			c.AckWaitMicros = ids.DurationMicros((2 * time.Hour).Microseconds())
			budget := int64(0)
			if walking {
				budget = 64
			}
			e := newConsumerEnvWithBudget(newTestSet().add(c), budget)
			e1, e2 := e.event(1, "a", ""), e.event(1, "a", "k")
			ops := []commitrequest.StreamOp{e1, e2}
			for range 10 {
				ops = append(ops, e.event(1, "a", "k"))
			}
			e.mustCommit(t, ops...)
			ds := e.deliverAll(t, c, 3, 10)
			if len(ds) != 2 || ds[0].EventID != e1.Event.EventID || ds[1].EventID != e2.Event.EventID {
				t.Fatalf("the first deliveries are %+v, want e1 and e2", ds)
			}
			if err := e.settle(t, c, ds[1], commitrequest.SettleDefer, time.Hour, true); err != nil {
				t.Fatal(err)
			}
			if walking {
				e.a.streams.cons.maxScan = 2
				if ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 10}); len(ans.Deliveries) != 0 {
					t.Fatalf("the deliveries while e2 holds its ordering key are %+v, want none", ans.Deliveries)
				}
			} else if got := e.deliverAll(t, c, 3, 10); len(got) != 0 {
				t.Fatalf("the deliveries while e2 holds its ordering key are %+v, want none", got)
			}
			if s := e.a.streams.cons.scheds[c.ID]; s == nil || s.overflow != walking {
				t.Fatalf("the scheduler walks %v, want %v", s != nil && s.overflow, walking)
			}
			if len(e.scanCursor(t, c, "a")) == 0 {
				t.Fatal("the scan of the tenant has no cursor past e1")
			}
			e.fenceTx(t, "a", fenceToken(t, 1), commitrequest.FenceTransition{Fence: commitrequest.FencePlain, Unfence: commitrequest.UnfencePlain})
			got := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: 10}).Deliveries
			if len(got) != 1 || got[0].EventID != e1.Event.EventID || got[0].DeliverCount != 1 {
				t.Fatalf("the deliveries of the decision after the transaction are %+v, want e1 with one delivery", got)
			}
			e.checkConsumer(t, c)
		})
	}
}

// An ACK, a NAK, a DEFER, or a TERM in the transaction of a FENCE TENANT
// finds the delivery before the fence given back, and fails with
// RECEIPT_INVALID. The transaction changes nothing.
func TestASettleInTheTransactionOfAFenceFindsTheDeliveryGivenBack(t *testing.T) {
	actions := []struct {
		name   string
		action commitrequest.SettleAction
	}{{"ACK", commitrequest.SettleAck}, {"NAK", commitrequest.SettleNak}, {"DEFER", commitrequest.SettleDefer}, {"TERM", commitrequest.SettleTerm}}
	for _, a := range actions {
		action := a.action
		t.Run(a.name, func(t *testing.T) {
			c := fencedConsumer(10)
			e := newConsumerEnv(newTestSet().add(c))
			x := e.event(1, "a", "")
			e.mustCommit(t, x)
			ds := e.deliver(t, c, 10)
			if len(ds) != 1 {
				t.Fatalf("the deliveries are %+v, want x", ds)
			}
			r, err := streamkey.DecodeReceipt(ds[0].Receipt)
			if err != nil {
				t.Fatal(err)
			}
			target := mustReceiptTarget(t, commitrequest.ReceiptObjectConsumer, "public", fmt.Sprintf("c%d", c.ID))
			settle := commitrequest.ConsumerSettle{
				Stream: c.Stream, Consumer: c.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"), EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
				Action: action, Delay: delayWhen(action == commitrequest.SettleNak || action == commitrequest.SettleDefer, time.Hour), LatestMicros: latestMicros, Target: target,
			}
			_, err = e.a.Commit(t.Context(), Request{
				Snapshot: e.j.last, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog), StreamOps: []commitrequest.StreamOp{settle},
				Tenant: tenantKey("a"), FencePrecondition: &commitrequest.FencePrecondition{Token: fenceToken(t, 1)}, FenceTransition: fenceStepPlain,
			})
			if !hasReason(err, reasons.ReceiptInvalid) {
				t.Fatalf("the settle in the transaction of FENCE TENANT = %v, want RECEIPT_INVALID", err)
			}
			if _, fenced := e.a.TenantFence(tenantKey("a")); fenced {
				t.Fatal("the failed transaction fenced the tenant")
			}
			st := e.checkConsumer(t, c)
			if f, ok := tenantOfTest(t, st, "a").inflight[x.Event.EventID]; !ok || f.State != consumerkey.StateDelivering {
				t.Fatalf("after the failed transaction x is %+v, %v, want it in delivery", f, ok)
			}
			if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
				t.Fatalf("an ACK after the failed transaction = %v, want the delivery settled", err)
			}
		})
	}
}

// FENCE TENANT gives back an event in delivery that came back from the
// DLQ after max_age deleted it from the Stream: it waits again in the band out of the Stream, and UNFENCE TENANT
// lets it be delivered again.
func TestAFenceGivesBackARedrivenDelivery(t *testing.T) {
	c := fencedConsumer(10)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c))
	x := e.event(1, "a", "")
	e.mustCommit(t, x)
	dead := e.deliver(t, c, 10)
	if len(dead) != 1 {
		t.Fatalf("the deliveries are %+v, want x", dead)
	}
	e.settleAll(t, c, commitrequest.SettleTerm, dead...)
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	e.mustCommit(t, e.redriveOf(t, c, dead...))
	ds := e.deliver(t, c, 10)
	if len(ds) != 1 || ds[0].EventID != x.Event.EventID {
		t.Fatalf("the deliveries after the REDRIVE are %+v, want x", ds)
	}
	if st := e.checkConsumer(t, c); tenantOfTest(t, st, "a").bandOf[x.Event.EventID] != consumerkey.BandOutOfStream {
		t.Fatal("the redriven delivery is not in the band out of the Stream")
	}
	token := fenceToken(t, 1)
	e.fenceTx(t, "a", token, fenceStepPlain)
	st := e.checkConsumer(t, c)
	ts := tenantOfTest(t, st, "a")
	if _, ok := ts.pending[x.Event.EventID]; !ok || ts.bandOf[x.Event.EventID] != consumerkey.BandOutOfStream || st.meta.ShardDeliveringCount != 0 {
		t.Fatalf("after FENCE TENANT x waits %v in the band %d, and the shard %+v, want it waiting out of the Stream", ok, ts.bandOf[x.Event.EventID], st.meta)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("an ACK of the redriven delivery before the fence = %v, want RECEIPT_INVALID", err)
	}
	e.fenceTx(t, "a", token, unfenceStepPlain)
	got := e.deliver(t, c, 10)
	if len(got) != 1 || got[0].EventID != x.Event.EventID {
		t.Fatalf("the deliveries after UNFENCE TENANT are %+v, want x", got)
	}
	e.checkConsumer(t, c)
}

// A SEEK in the transaction of a FENCE TENANT finds the tenant fenced: the
// change of its waiting events writes no key of its earliest waiting
// event, and UNFENCE TENANT writes it. The waiting event that stays is a
// redriven event out of the Stream, which the SEEK keeps.
func TestASeekInTheTransactionOfAFenceWritesNoKeyOfTheWaitingEvents(t *testing.T) {
	c := fencedConsumer(10)
	c.MaxDeliver = 1
	e := newConsumerEnv(newTestSet().add(c))
	x := e.event(1, "a", "")
	e.mustCommit(t, x)
	dead := e.deliver(t, c, 10)
	if len(dead) != 1 {
		t.Fatalf("the deliveries are %+v, want x", dead)
	}
	e.settleAll(t, c, commitrequest.SettleTerm, dead...)
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	e.mustCommit(t, e.redriveOf(t, c, dead...))
	y := e.event(1, "a", "")
	e.mustCommit(t, y)
	ds := e.deliver(t, c, 10)
	if len(ds) != 2 || ds[0].EventID != x.Event.EventID || ds[1].EventID != y.Event.EventID {
		t.Fatalf("the deliveries after the REDRIVE are %+v, want x and y", ds)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleDefer, 2*time.Hour, true); err != nil {
		t.Fatal(err)
	}
	xDue := e.clk.WallNow().Time().Add(2 * time.Hour).UnixMicro()
	if err := e.settle(t, c, ds[1], commitrequest.SettleDefer, time.Hour, true); err != nil {
		t.Fatal(err)
	}
	token := fenceToken(t, 1)
	e.fenceTx(t, "a", token, fenceStepPlain, seekOf(c, "a", commitrequest.SeekLatest, 0, 0))
	st := e.checkConsumer(t, c)
	if at, ok := st.waits[string(tenantPart(t, "a"))]; ok {
		t.Fatalf("the fenced tenant has the key of its earliest waiting event at %d", at)
	}
	if ts := tenantOfTest(t, st, "a"); ts.stats.WaitDueAt != ids.EpochMicros(xDue) {
		t.Fatalf("the counts of the fenced tenant hold the wait %d, want %d of x", ts.stats.WaitDueAt, xDue)
	}
	e.fenceTx(t, "a", token, unfenceStepPlain)
	st = e.checkConsumer(t, c)
	if at, ok := st.waits[string(tenantPart(t, "a"))]; !ok || at != xDue {
		t.Fatalf("after UNFENCE TENANT the key of the earliest waiting event is at %d, %v, want %d", at, ok, xDue)
	}
}
