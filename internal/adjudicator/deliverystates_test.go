package adjudicator

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// testQueue returns the Queue id with short times, whose Stream is its own
// ID, with the size limits lim.
func testQueue(id uint64, lim commitrequest.StreamLimits) Consumer {
	c := testConsumer(id, logentry.StreamID(id))
	lim.IsQueue = true
	c.IsQueue, c.Name, c.Limits = true, testQualifiedIdent("public", "jobs"), lim
	return c
}

// queueEvent returns an EMIT of an event of 10 bytes of the tenant to the
// Queue c.
func (e *consumerEnv) queueEvent(c Consumer, tenant string) commitrequest.StreamEmit {
	return e.emit(c.Stream, tenant, 10, c.Limits)
}

// queueBytes returns the bytes of the events of the Queue c on the shard,
// and the number of the keys of its Stream by sequence number.
func (e *consumerEnv) queueBytes(t *testing.T, c Consumer) (uint64, int) {
	t.Helper()
	keys := e.streamKeys()
	var bytes uint64
	if v, ok := keys[string(streamkey.StreamShardStatsKey(c.Stream))]; ok {
		st, err := streamkey.DecodeStreamShardStats(v)
		if err != nil {
			t.Fatal(err)
		}
		_, bytes = st.Events()
	}
	visible := 0
	for k := range keys {
		if _, _, _, err := streamkey.DecodeStreamBySeqKey([]byte(k)); err == nil {
			visible++
		}
	}
	return bytes, visible
}

// The events of a Queue go straight to its delivery state, and to no index
// of the visible events of a Stream. An ACK takes an event out of the Queue
// at once: its bytes leave the max_bytes, and its position is deleted. A
// move to the DLQ takes its bytes out of the max_bytes too, and the DLQ holds
// its position. A REDRIVE counts the events in the max_bytes again, and
// fails with BUFFER_FULL, naming the Queue, when they have no room. Each
// event counts 64 bytes, the least size of an event.
func TestAQueueFreesItsRoomAtAnACKAndAtTheDLQ(t *testing.T) {
	c := testQueue(5, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](192)})
	c.TenantType = ids.NoTenantType
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.queueEvent(c, ""), e.queueEvent(c, ""), e.queueEvent(c, ""))
	if _, err := e.commitOps(t, e.queueEvent(c, "")); !hasReason(err, reasons.BufferFull) {
		t.Fatalf("an EMIT over the max_bytes of the queue = %v, want BUFFER_FULL", err)
	}
	if bytes, visible := e.queueBytes(t, c); bytes != 192 || visible != 0 {
		t.Fatalf("the queue has %d bytes and %d visible keys, want 192 bytes and none", bytes, visible)
	}
	ds := e.deliver(t, c, 3)
	if len(ds) != 3 {
		t.Fatalf("the queue delivered %d events, want 3", len(ds))
	}
	e.settleAll(t, c, commitrequest.SettleAck, ds[0])
	if bytes, _ := e.queueBytes(t, c); bytes != 128 || !e.deletedPositions(c.Stream)[ds[0].Pos] {
		t.Fatalf("after an ACK the queue has %d bytes and the position deleted %v, want 128 and deleted", bytes, e.deletedPositions(c.Stream)[ds[0].Pos])
	}
	e.mustCommit(t, e.queueEvent(c, ""))
	e.settleAll(t, c, commitrequest.SettleTerm, ds[1])
	st := e.checkConsumer(t, c)
	if bytes, _ := e.queueBytes(t, c); bytes != 128 || st.meta.ShardDLQBytes != 64 || len(st.owners) != 1 || e.deletedPositions(c.Stream)[ds[1].Pos] {
		t.Fatalf("after a TERM the queue has %d bytes, its DLQ %d bytes and %d owner keys, want 128, 64, and the DLQ holding the position", bytes, st.meta.ShardDLQBytes, len(st.owners))
	}
	e.mustCommit(t, e.queueEvent(c, ""))
	_, err := e.commitOps(t, e.redriveOf(t, c, ds[1]))
	var de *dberr.Error
	if !hasReason(err, reasons.BufferFull) || !errors.As(err, &de) {
		t.Fatalf("a REDRIVE over the max_bytes of the queue = %v, want BUFFER_FULL", err)
	}
	if e.checkConsumer(t, c).meta.ShardDLQCount != 1 {
		t.Fatal("the REDRIVE that failed changed the DLQ")
	}
	e.settleAll(t, c, commitrequest.SettleAck, ds[2])
	e.mustCommit(t, e.redriveOf(t, c, ds[1]))
	st = e.checkConsumer(t, c)
	if bytes, _ := e.queueBytes(t, c); bytes != 192 || st.meta.ShardDLQCount != 0 || len(st.owners) != 0 {
		t.Fatalf("after the REDRIVE the queue has %d bytes, %d events in the DLQ, and %d owner keys, want 192, none, and none", bytes, st.meta.ShardDLQCount, len(st.owners))
	}
	if lowest, ok := e.lowestLivePos(t, c.Stream); !ok || lowest != ds[1].Pos {
		t.Fatalf("after the REDRIVE the lowest live position is %d, %v, want the redriven event at %d", lowest, ok, ds[1].Pos)
	}
}

// A request of a SEEK of a Queue fails: a Queue has no SEEK, and its state
// stays.
func TestASeekOfAQueueFails(t *testing.T) {
	c := testQueue(5, commitrequest.StreamLimits{})
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.queueEvent(c, ""))
	if _, err := e.commitOps(t, seekOf(c, "", commitrequest.SeekEarliest, 0, 0)); err == nil {
		t.Fatal("a SEEK of a queue committed")
	}
	if st := e.checkConsumer(t, c); st.tenants["\xff\xfe"].stats.InStream.PendingCount != 1 {
		t.Fatalf("after the SEEK that failed the queue has %+v, want its event waiting", st.tenants["\xff\xfe"].stats)
	}
}

// A REDRIVE of a Queue with TENANT KEY fails with TENANT_QUOTA_EXCEEDED
// when the tenant has no room for its events in max_bytes_per_tenant.
func TestARedriveOfAQueueChecksTheRoomOfTheTenant(t *testing.T) {
	c := testQueue(5, commitrequest.StreamLimits{MaxSizePerTenant: opt.Some[uint64](128)})
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.queueEvent(c, "a"), e.queueEvent(c, "a"))
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.queueEvent(c, "a"))
	if _, err := e.commitOps(t, e.redriveOf(t, c, ds...)); !hasReason(err, reasons.TenantQuotaExceeded) {
		t.Fatalf("a REDRIVE over the max_bytes_per_tenant of the queue = %v, want TENANT_QUOTA_EXCEEDED", err)
	}
	e.checkConsumer(t, c)
}

// A DEFER makes the event wait for the delay of the DEFER, in process: it
// keeps its place, its deliveries, and the ordering key, and counts in
// max_delivering_per_tenant, but not in the limit of the shard. Its next
// delivery does not count in its deliveries. A DEFER at max_defer moves the
// event to the DLQ with the reason MAX_DEFER, and does not count one more
// DEFER.
func TestADeferKeepsTheDeliveriesAndMaxDeferMovesToTheDLQ(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDefer, c.MaxInflightPerTenant = 2, 1
	e := newConsumerEnv(newTestSet().add(c))
	e.a.streams.cons.maxShardInflight = 1
	first := e.event(1, "a", "k")
	e.mustCommit(t, first, e.event(1, "a", ""), e.event(1, "b", ""))
	d := e.deliverTo(t, c, "a", 1)[0]
	defer1 := func(d commitrequest.Delivery, reason string) {
		t.Helper()
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		e.mustCommit(t, commitrequest.ConsumerSettle{
			Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
			Action: commitrequest.SettleDefer, Delay: opt.Some[ids.DurationMicros](ids.DurationMicros(time.Second.Microseconds())), Reason: reasonWhen(reason),
		})
	}
	defer1(d, "rate limited")
	st := e.checkConsumer(t, c)
	if st.meta.ShardDeliveringCount != 0 || st.meta.ShardInProcessCount != 1 {
		t.Fatalf("after a DEFER the shard counts %+v, want one event in process and none in delivery", st.meta)
	}
	got := e.deliver(t, c, 10)
	if len(got) != 1 || tenantID(got[0].Tenant) != "b" {
		t.Fatalf("while a deferred event holds the place of its tenant the deliveries are %+v, want the event of b alone", got)
	}
	e.settleAll(t, c, commitrequest.SettleAck, got...)
	e.clk.set(e.a.Stamp().Time().Add(time.Second))
	again := e.deliver(t, c, 10)
	if len(again) != 1 || again[0].EventID != first.Event.EventID || again[0].DeliverCount != 1 || again[0].DeferCount != 1 {
		t.Fatalf("after the delay of the DEFER the deliveries are %+v, want the deferred event with 1 delivery and 1 DEFER", again)
	}
	defer1(again[0], "")
	e.clk.set(e.a.Stamp().Time().Add(time.Second))
	again = e.deliver(t, c, 10)
	if len(again) != 1 || again[0].DeferCount != 2 || again[0].DeliverCount != 1 {
		t.Fatalf("after the second DEFER the deliveries are %+v, want the event with 2 DEFERs and 1 delivery", again)
	}
	defer1(again[0], "")
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	ts := e.checkConsumer(t, c).tenants[string(part)]
	dl, ok := ts.dlq[first.Event.EventID]
	if !ok || dl.Reason != consumerkey.DeadLetterMaxDefer || dl.DeferCount != 2 || dl.DeliverCount != 1 || !dl.LastError.IsSome() || dl.LastError != opt.Some("rate limited") {
		t.Fatalf("the DEFER at max_defer left the DLQ record %+v, %v, want MAX_DEFER with 2 DEFERs, 1 delivery, and the reason", dl, ok)
	}
	if got := e.deliver(t, c, 10); len(got) != 1 || tenantID(got[0].Tenant) != "a" || got[0].EventID == first.Event.EventID {
		t.Fatalf("after the move to the DLQ the deliveries are %+v, want the next event of a", got)
	}
}

// The redelivery of an event that waits for a redelivery or is deferred
// takes the place that the event had before: an event that waits for a
// delivery and became visible after it comes after it, and an event that
// came back from the DLQ comes after every event that waited before the
// REDRIVE.
func TestARedeliveryKeepsThePlaceOfItsEvent(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 2, 2
	e := newConsumerEnv(newTestSet().add(c))
	evs := []commitrequest.StreamOp{e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "a", "")}
	e.mustCommit(t, evs...)
	ds := e.deliver(t, c, 2)
	if !slices.Equal(idList(ds), emitIDs(evs[:2]...)) {
		t.Fatalf("the first deliveries are %x, want the first two events", idList(ds))
	}
	e.settleAll(t, c, commitrequest.SettleNak, ds[1])
	e.settleAll(t, c, commitrequest.SettleAck, ds[0])
	if got := e.deliver(t, c, 1); !slices.Equal(idList(got), emitIDs(evs[1])) || got[0].DeliverCount != 2 {
		t.Fatalf("after a NAK of the second event the delivery is %x, want the second event again before the third", idList(got))
	}
	e.clk.add(time.Second)
	later := e.event(1, "a", "")
	e.mustCommit(t, later)
	third := e.deliver(t, c, 1)
	if !slices.Equal(idList(third), emitIDs(evs[2])) {
		t.Fatalf("the next delivery is %x, want the third event", idList(third))
	}
	e.settleAll(t, c, commitrequest.SettleTerm, third...)
	e.mustCommit(t, e.redriveOf(t, c, third...))
	e.clk.add(time.Second)
	after := e.event(1, "a", "")
	e.mustCommit(t, after)
	st := e.checkConsumer(t, c)
	if n := st.meta.ShardInProcessCount; n != 1 {
		t.Fatalf("%d events in process, want the second event", n)
	}
	r, err := streamkey.DecodeReceipt(st.receiptOf(t, emitIDs(evs[1])[0]))
	if err != nil {
		t.Fatal(err)
	}
	e.mustCommit(t, commitrequest.ConsumerSettle{Stream: 1, Consumer: c.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"), EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleAck})
	got := e.deliver(t, c, 1)
	got = append(got, e.deliver(t, c, 1)...)
	e.settleAll(t, c, commitrequest.SettleAck, got...)
	got = append(got, e.deliver(t, c, 1)...)
	if want := emitIDs(later, evs[2], after); !slices.Equal(idList(got), want) {
		t.Fatalf("the deliveries are %x, want the waiting event, the redriven event, and the event after the REDRIVE %x", idList(got), want)
	}
}

// deliverTo delivers at most n events of the tenant of the Consumer c.
func (e *consumerEnv) deliverTo(t *testing.T, c Consumer, tenant string, n int) []commitrequest.Delivery {
	t.Helper()
	return e.run(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: n, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), tenant)})
}

// receiptOf returns the receipt of the delivery of the event id in process,
// as the deliveries of the tests rebuild it from its record.
func (s *consumerState) receiptOf(t *testing.T, id [16]byte) string {
	t.Helper()
	for part, ts := range s.tenants {
		f, ok := ts.inflight[id]
		if !ok {
			continue
		}
		tenant, err := streamkey.DecodeStreamTenantPart([]byte(part))
		if err != nil {
			t.Fatal(err)
		}
		r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: 10, EventID: id, SeekEpoch: f.ReceiptSeekEpoch, Token: streamkey.NewReceiptToken(f.Token), Tenant: tenant})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	t.Fatalf("the event %x is not in process", id)
	return ""
}

// An event that INSERT INTO dead_letters() puts in the DLQ of one Consumer
// gets a sequence number and a position, and no other Consumer of the
// Stream has it (EV-3): no index of the Stream has it, so no delivery, no
// backfill, and no SEEK gives it. A REDRIVE gives it to its Consumer alone,
// out of the Stream, and its ACK deletes its position.
func TestAnEventPutInTheDLQReachesItsConsumerAlone(t *testing.T) {
	c1, c2 := testConsumer(10, 1), testConsumer(11, 1)
	c2.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c1).add(c2))
	e.mustCommit(t, e.event(1, "a", ""))
	op := commitrequest.ConsumerInsertDLQ{
		Stream: 1, Consumer: c1.ID, Event: logentry.StreamEvent{EventID: [16]byte{0x09, 15: 1}, HasTenant: true, TenantTypeID: testTenantType, Tenant: "a", Payload: logentry.NewEventBytes([]byte("x"))},
		Reason: consumerkey.DeadLetterMaxDeliver, LastError: opt.Some("502"), DeliverCount: 20, DeferCount: 3, RedriveCount: 1,
	}
	ans := e.mustCommit(t, op)
	if len(ans.Emits) != 1 || ans.Emits[0].Seq != 2 || ans.Emits[0].EventID != op.Event.EventID {
		t.Fatalf("the answer of the insertion is %+v, want the event with the next sequence number 2", ans.Emits)
	}
	e.backfillAll(t, c2)
	e.mustCommit(t, seekOf(c2, "a", commitrequest.SeekEarliest, 0, 0))
	e.backfillAll(t, c2)
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	ts := e.checkConsumer(t, c1).tenants[string(part)]
	dl, ok := ts.dlq[op.Event.EventID]
	if !ok || dl.Reason != consumerkey.DeadLetterMaxDeliver || dl.DeliverCount != 20 || dl.DeferCount != 3 || dl.RedriveCount != 1 || dl.LastError != opt.Some("502") || dl.Event.Seq != 2 {
		t.Fatalf("the DLQ of the Consumer has %+v, %v, want the inserted event", dl, ok)
	}
	if got := e.deliver(t, c2, 10); len(got) != 1 || got[0].EventID == op.Event.EventID {
		t.Fatalf("the other Consumer delivered %x, want the event of the Stream alone", idList(got))
	}
	e.checkConsumer(t, c2)
	e.mustCommit(t, commitrequest.ConsumerRedrive{Stream: 1, Consumer: c1.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"),
		Items: []commitrequest.DeadLetter{{DeadLetteredAt: ids.EpochMicros(ts.dlqAt[op.Event.EventID]), EventID: op.Event.EventID}}})
	got := e.deliver(t, c1, 10)
	if len(got) != 2 || got[1].EventID != op.Event.EventID || got[1].RedriveCount != 2 {
		t.Fatalf("after the REDRIVE the Consumer delivered %+v, want the event of the Stream and then the inserted event with 2 redrives", got)
	}
	got = got[1:]
	if st := e.checkConsumer(t, c1); st.tenants[string(part)].stats.OutOfStream.DeliveringCount != 1 || st.meta.ShardOutOfStreamBytes == 0 {
		t.Fatalf("the redriven event is not out of the Stream: %+v", st.tenants[string(part)].stats)
	}
	e.settleAll(t, c1, commitrequest.SettleAck, got...)
	if !e.deletedPositions(1)[got[0].Pos] {
		t.Fatalf("the ACK of the inserted event did not delete its position %d", got[0].Pos)
	}
	e.checkConsumer(t, c1)
}

// A ConsumerDeliver for one tenant delivers its events alone, and the turn
// of the other tenants stays where it was.
func TestADeliveryForOneTenantKeepsTheTurnOfTheOthers(t *testing.T) {
	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for _, tn := range []string{"a", "b", "c"} {
		ops = append(ops, e.event(1, tn, ""), e.event(1, tn, ""))
	}
	e.mustCommit(t, ops...)
	first := e.deliver(t, c, 1)
	cursor := slices.Clone(e.a.streams.cons.scheds[c.ID].cursor)
	got := e.run(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "c")})
	if len(got) != 2 || tenantID(got[0].Tenant) != "c" || tenantID(got[1].Tenant) != "c" {
		t.Fatalf("the deliveries for the tenant c are %+v, want its two events", got)
	}
	if !slices.Equal(e.a.streams.cons.scheds[c.ID].cursor, cursor) {
		t.Fatal("the deliveries for one tenant moved the turn of the other tenants")
	}
	next := e.deliver(t, c, 1)
	if len(next) != 1 || next[0].Tenant == first[0].Tenant || tenantID(next[0].Tenant) == "c" {
		t.Fatalf("after %v the next turn delivers %+v, want the next tenant in turn", first[0].Tenant, next)
	}
	e.checkConsumer(t, c)
}

// The key of the earliest waiting event of a tenant follows its events that
// wait for a redelivery or are deferred: a NAK and a DEFER move it, a
// redelivery moves it to the next one, and a TRUNCATE deletes it. A SEEK
// keeps it for an event out of the Stream, which it does not forget. A
// scheduler that forgot the Consumer, as a new leader has none, delivers a
// due redelivery from the key.
func TestTheKeyOfTheEarliestWaitingEventFollowsTheWaitingEvents(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicros(time.Hour.Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	part := func(tn string) string {
		p, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, tn))
		return string(p)
	}
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "b", ""))
	ds := append(e.deliverTo(t, c, "a", 2), e.deliverTo(t, c, "b", 1)...)
	var waits [3]int64
	for i, delay := range []time.Duration{3 * time.Second, time.Second, 2 * time.Second} {
		op := settleOf(t, c, ds[i], commitrequest.SettleNak, "")
		op.Delay = opt.Some(ids.DurationMicrosOf(delay))
		ans := e.mustCommit(t, op)
		waits[i] = ans.CommitTime.Add(delay).UnixMicro()
	}
	st := e.checkConsumer(t, c)
	if st.waits[part("a")] != waits[1] || st.waits[part("b")] != waits[2] || len(st.waits) != 2 {
		t.Fatalf("the keys of the earliest waiting events are %v, want each tenant at its earliest", st.waits)
	}
	e.a.streams.cons.forget(c.ID)
	e.clk.set(time.UnixMicro(waits[1]))
	got := e.run(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10})
	if len(got) != 1 || got[0].EventID != ds[1].EventID {
		t.Fatalf("a new scheduler delivered %+v, want the due redelivery", got)
	}
	if st := e.checkConsumer(t, c); st.waits[part("a")] != waits[0] {
		t.Fatalf("after the redelivery the key of a is at %d, want the next waiting event", st.waits[part("a")])
	}
	e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "b")})
	if st := e.checkConsumer(t, c); len(st.waits) != 1 {
		t.Fatalf("after the TRUNCATE of b the keys of the earliest waiting events are %v, want a alone", st.waits)
	}
	e.mustCommit(t, commitrequest.StreamPurgeTenant{Stream: 1, TenantTypeID: testTenantType, Tenant: "a"})
	if st := e.checkConsumer(t, c); len(st.waits) != 0 || len(st.tenants) != 0 {
		t.Fatalf("after the PURGE of a the keys of the earliest waiting events are %v, want none", st.waits)
	}

	// An event out of the Stream that waits for a redelivery keeps its key
	// through a SEEK, which forgets the waiting event in the Stream.
	e.mustCommit(t, e.event(1, "c", ""), e.event(1, "c", ""))
	out := e.deliver(t, c, 2)
	e.settleAll(t, c, commitrequest.SettleTerm, out[0])
	e.mustCommit(t, e.redriveOf(t, c, out[0]))
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	redelivered := e.deliver(t, c, 1)
	if len(redelivered) != 1 || redelivered[0].EventID != out[0].EventID {
		t.Fatalf("the delivery after the REDRIVE is %+v, want the event out of the Stream", redelivered)
	}
	if err := e.settle(t, c, redelivered[0], commitrequest.SettleNak, 5*time.Second, true); err != nil {
		t.Fatal(err)
	}
	outAt := e.clk.WallNow().Time().Add(5 * time.Second).UnixMicro()
	e.mustCommit(t, seekOf(c, "c", commitrequest.SeekLatest, 0, 0))
	st = e.checkConsumer(t, c)
	if ts := st.tenants[part("c")]; st.waits[part("c")] != outAt || ts.stats.OutOfStream.RetryWaitingCount != 1 || ts.stats.InStream.InProcess() != 0 {
		t.Fatalf("after the SEEK the key of c is at %d and the counts %+v, want the event out of the Stream at %d", st.waits[part("c")], ts.stats, outAt)
	}
	e.clk.set(e.clk.WallNow().Time().Add(5 * time.Second))
	if got := e.deliver(t, c, 10); len(got) != 1 || got[0].EventID != out[0].EventID {
		t.Fatalf("after the SEEK the deliveries are %+v, want the event out of the Stream", got)
	}
	e.checkConsumer(t, c)
}

// A delivery that takes an event out of the Stream, whose place is the
// earliest, leaves the first event in the Stream that waits for a delivery
// to the next turn: one decision delivers both, in the order of their
// places.
func TestADeliveryOutOfTheStreamKeepsTheNextEventInTheStream(t *testing.T) {
	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	e := newConsumerEnv(newTestSet().add(c))
	first := e.event(1, "", "")
	e.mustCommit(t, first)
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	e.clk.add(2 * time.Minute)
	later := e.event(1, "", "")
	later.Limits = commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](ids.DurationMicros(time.Minute.Microseconds()))}
	e.mustCommit(t, later)
	if st := e.checkConsumer(t, c); st.tenants["\xff\xfe"].stats.OutOfStream.PendingCount != 1 || st.tenants["\xff\xfe"].stats.InStream.PendingCount != 1 {
		t.Fatalf("the counts are %+v, want one event waiting in each band", st.tenants["\xff\xfe"].stats)
	}
	if got := e.deliver(t, c, 10); !slices.Equal(idList(got), emitIDs(first, later)) {
		t.Fatalf("the deliveries are %x, want the event out of the Stream and then the event in it", idList(got))
	}
	e.checkConsumer(t, c)
}

// More tenants with due waiting events than one decision reads of their
// keys all come in turn: a decision that leaves some answers More.
func TestManyTenantsWithDueRedeliveriesAllComeInTurn(t *testing.T) {
	const tenants = walkWindow + 40
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicros(time.Hour.Microseconds())
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for i := range tenants {
		ops = append(ops, e.event(1, fmt.Sprintf("t%04d", i), ""))
	}
	e.commitMany(t, ops)
	ds := e.deliverAll(t, c, 10, commitrequest.MaxDeliveredEvents)
	if len(ds) != tenants {
		t.Fatalf("delivered %d events, want %d", len(ds), tenants)
	}
	var naks []commitrequest.StreamOp
	for _, d := range ds {
		op := settleOf(t, c, d, commitrequest.SettleNak, "")
		op.Delay = opt.Some(ids.DurationMicrosOf(time.Second))
		naks = append(naks, op)
	}
	e.commitMany(t, naks)
	e.clk.set(e.a.Stamp().Time().Add(time.Second))
	var again []commitrequest.Delivery
	for range 100 {
		ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
		again = append(again, ans.Deliveries...)
		if !ans.More {
			break
		}
	}
	if len(again) != tenants {
		t.Fatalf("redelivered %d events, want %d", len(again), tenants)
	}
	for _, d := range again {
		if d.DeliverCount != 2 {
			t.Fatalf("a redelivery has %d deliveries, want 2", d.DeliverCount)
		}
	}
	e.checkConsumer(t, c)
}

// An event that waits for a delivery with the counts of its deliveries and
// of its DEFERs keeps them: its next delivery counts one delivery more than
// the event has, and the DEFERs that it has.
func TestADeliveryCountsOnFromTheCountsOfAPendingEvent(t *testing.T) {
	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	e := newConsumerEnv(newTestSet().add(c))
	ev := e.event(1, "a", "")
	e.mustCommit(t, ev)
	span, err := consumerkey.ConsumerPendingSpan(c.ID, keyspace.ForTenant(testTenantType, "a"), consumerkey.BandInStream)
	if err != nil {
		t.Fatal(err)
	}
	e.cs.mu.Lock()
	e.cs.applyLocked()
	var key string
	for k := range e.cs.chunks {
		if span.Contains([]byte(k)) {
			key = k
		}
	}
	p, err := consumerkey.DecodeConsumerPending(e.cs.chunks[key])
	if err == nil {
		p.DeliverCount, p.DeferCount = 2, 5
		e.cs.put(key, consumerkey.EncodeConsumerPending(p))
	}
	e.cs.mu.Unlock()
	if err != nil {
		t.Fatalf("the pending event %x: %v", key, err)
	}
	e.dropStreamCache()
	got := e.deliver(t, c, 1)
	if len(got) != 1 || got[0].EventID != ev.Event.EventID || got[0].DeliverCount != 3 || got[0].DeferCount != 5 {
		t.Fatalf("the delivery is %+v, want the event with 3 deliveries and 5 DEFERs", got)
	}
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if f := e.checkConsumer(t, c).tenants[string(part)].inflight[ev.Event.EventID]; f.DeliverCount != 3 || f.DeferCount != 5 {
		t.Fatalf("the event in process has %d deliveries and %d DEFERs, want 3 and 5", f.DeliverCount, f.DeferCount)
	}
}
