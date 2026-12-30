package adjudicator

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// The parts of the largest events of the tests of the bounds of the writes:
// the longest tenant ID, ordering key, name, and reason.
var (
	longTenant = strings.Repeat("t", 128)
	longName   = strings.Repeat("n", commitrequest.MaxEventNameBytes)
	longReason = strings.Repeat("r", commitrequest.MaxReasonBytes)
)

// longKey returns the longest ordering key that begins with the byte b.
func longKey(b byte) string {
	return string(b) + strings.Repeat("k", commitrequest.MaxOrderingKeyBytes-1)
}

// entryWrites returns what the entry at lsn of the journal j writes, as a
// transaction counts its writes: the key and the value of each put, the key
// of each delete, the two keys of each range that it deletes, the record of
// each event that it appends to a Stream, and
// commitrequest.StreamDeleteBytes for each range of positions that it
// deletes from a Stream.
func entryWrites(t *testing.T, j *journal, lsn logentry.LSN) int {
	t.Helper()
	n := 0
	for _, m := range j.entry(t, lsn).Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			n += len(m.Key) + len(m.Value)
		case logentry.TableDelete:
			n += len(m.Key)
		case logentry.TableDeleteRange:
			n += len(m.Lower) + len(m.Upper)
		case logentry.StreamDelete:
			n += commitrequest.StreamDeleteBytes * len(m.Ranges)
		case logentry.StreamAppend:
			for _, ev := range m.Events {
				n += len(ev)
			}
		default:
			t.Fatalf("the entry at LSN %d has the mutation %T, which no operation of a transaction on a Consumer or a Stream writes", lsn, m)
		}
	}
	return n
}

// settleOf returns the settlement of the delivery d of the Consumer c with
// the action and the reason.
func settleOf(t *testing.T, c Consumer, d commitrequest.Delivery, action commitrequest.SettleAction, reason string) commitrequest.ConsumerSettle {
	t.Helper()
	r, err := streamkey.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	return commitrequest.ConsumerSettle{
		Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
		Action: action, Delay: delayWhen(action == commitrequest.SettleNak, 0), Reason: reasonWhen(reason), LatestMicros: latestMicros,
	}
}

// checkBound commits op, and checks that its entry writes at most what
// bound counts for it.
func checkBound(t *testing.T, e *consumerEnv, name string, bound func() (int, error), op commitrequest.StreamOp) {
	t.Helper()
	n, err := bound()
	if err != nil {
		t.Fatal(err)
	}
	ans := e.mustCommit(t, op)
	if got := entryWrites(t, e.j, ans.LSN); got > n {
		t.Errorf("%s writes %d bytes, over its bound of %d", name, got, n)
	}
}

// The entry of a settlement of an event that came back from the DLQ writes
// at most what MaxWrites counts for it, with the largest event and the
// longest reason: an ACK that releases the lowest held position, deletes the
// position, and moves the key of the lowest held position, and a TERM that
// moves the hold back to the DLQ.
func TestTheEntryOfASettlementOfARedrivenEventWritesAtMostItsBound(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for i := range 3 {
		ops = append(ops, e.event(1, longTenant, longKey(byte('a'+i))))
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 3)
	for _, d := range ds {
		e.mustCommit(t, settleOf(t, c, d, commitrequest.SettleTerm, longReason))
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	again := e.deliver(t, c, 3)
	if len(again) != 3 {
		t.Fatalf("got %d deliveries after the REDRIVE, want 3", len(again))
	}
	for _, x := range []struct {
		name   string
		d      commitrequest.Delivery
		action commitrequest.SettleAction
	}{
		{"the ACK of the redriven event at the lowest held position", again[0], commitrequest.SettleAck},
		{"the TERM of a redriven event", again[1], commitrequest.SettleTerm},
		{"the ACK of the last redriven event", again[2], commitrequest.SettleAck},
	} {
		op := settleOf(t, c, x.d, x.action, longReason)
		checkBound(t, e, x.name, func() (int, error) { return op.MaxWrites() }, op)
		e.checkConsumer(t, c)
	}
	if deleted := e.deletedPositions(1); !deleted[again[0].Pos] || !deleted[again[2].Pos] {
		t.Fatalf("the deleted positions are %v, want the positions of the ACKs", deleted)
	}
}

// The entry of a SEEK writes at most what MaxWrites counts for it, with the
// largest events and the longest tenant ID: a SEEK that gives
// commitrequest.MaxSeekEvents events and starts a backfill, forgets the
// events in process and the events that came back from the DLQ, and moves
// the lowest held position to the DLQ; and a SEEK that ends the backfill of
// the SEEK before it. The REDRIVE and the deletion of the events of the DLQ
// ahead of the cursor of the backfill write the keys of the events that the
// backfill skips within their bounds.
func TestTheEntryOfASeekWritesAtMostItsBound(t *testing.T) {
	useSmallThresholds(t)
	c := testConsumer(10, 1)
	c.Start, c.MaxInflightPerTenant, c.MaxInflight = ConsumerStartEarliest, 5000, 5000
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	n := commitrequest.MaxSeekEvents() + 20
	for i := range n {
		key := fmt.Sprintf("%03d", i) + longKey('k')[3:]
		ops = append(ops, e.event(1, longTenant, key))
	}
	e.commitMany(t, ops)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliverAll(t, c, 4, commitrequest.MaxDeliveredEvents)
	if len(ds) != n {
		t.Fatalf("got %d deliveries, want %d", len(ds), n)
	}
	for _, d := range append(slices.Clone(ds[:2]), ds[n-4:]...) {
		e.mustCommit(t, settleOf(t, c, d, commitrequest.SettleTerm, longReason))
	}
	e.mustCommit(t, e.redriveOf(t, c, ds[0]))
	seek := seekOf(c, longTenant, commitrequest.SeekEarliest, 0, 0)
	checkBound(t, e, "a SEEK that starts a backfill", seek.MaxWrites, seek)
	st := e.checkConsumer(t, c)
	if len(st.seeking) != 1 || st.meta.ShardInProcessCount != 0 {
		t.Fatalf("after the SEEK the counts are %+v with %d backfills, want none in process and a backfill", st.meta, len(st.seeking))
	}
	redrive := e.redriveOf(t, c, ds[n-1], ds[n-2])
	checkBound(t, e, "a REDRIVE ahead of the backfill", redrive.MaxWrites, redrive)
	del := e.deleteOf(t, c, ds[n-3])
	checkBound(t, e, "a deletion ahead of the backfill", del.MaxWrites, del)
	part, err := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, longTenant))
	if err != nil {
		t.Fatal(err)
	}
	if st := e.checkConsumer(t, c); len(st.tenants[string(part)].skips) != 3 {
		t.Fatal("the REDRIVE and the deletion ahead of the backfill left no keys of the events that it skips")
	}
	latest := seekOf(c, longTenant, commitrequest.SeekLatest, 0, 0)
	checkBound(t, e, "a SEEK that ends a backfill", latest.MaxWrites, latest)
	e.checkConsumer(t, c)
}

// The entry of a settlement writes at most what MaxWrites counts for it,
// on each path of its decision, with the largest events: an ACK that
// releases an ordering key, a NAK that writes the record again with a new
// deadline, a NAK at max_deliver that keeps the reason of the NAK before,
// an EXTEND that writes the record with a new deadline and not the counts
// of the tenant, and the TERMs that start the DLQ of a tenant and that move
// its lowest held position.
func TestTheEntryOfASettlementWritesAtMostItsBound(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start, c.MaxDeliver = ConsumerStartEarliest, 2
	e := newConsumerEnv(newTestSet().add(c))
	var ops []commitrequest.StreamOp
	for i := range 5 {
		ops = append(ops, e.event(1, longTenant, longKey(byte('a'+i))))
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, 4)
	if len(ds) != 4 {
		t.Fatalf("got %d deliveries, want 4", len(ds))
	}
	settle := func(name string, d commitrequest.Delivery, action commitrequest.SettleAction, reason string) logentry.LSN {
		t.Helper()
		r, err := streamkey.DecodeReceipt(d.Receipt)
		if err != nil {
			t.Fatal(err)
		}
		op := commitrequest.ConsumerSettle{
			Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
			Action: action, Delay: delayWhen(action == commitrequest.SettleNak, 0), Reason: reasonWhen(reason), LatestMicros: latestMicros,
		}
		bound, err := op.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		ans := e.mustCommit(t, op)
		if got := entryWrites(t, e.j, ans.LSN); got > bound {
			t.Errorf("%s writes %d bytes, over its bound of %d", name, got, bound)
		}
		return ans.LSN
	}
	settle("the first TERM of the tenant", ds[1], commitrequest.SettleTerm, longReason)
	settle("a TERM of a lower position than the DLQ holds", ds[0], commitrequest.SettleTerm, longReason)
	settle("a NAK that writes the record again", ds[2], commitrequest.SettleNak, longReason)
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].DeliverCount != 2 {
		t.Fatalf("got %+v, want the second delivery of the event of the NAK", again)
	}
	settle("a NAK at max_deliver", again[0], commitrequest.SettleNak, "")
	lsn := settle("an EXTEND", ds[3], commitrequest.SettleExtend, "")
	stats, err := consumerkey.ConsumerTenantStatsKey(c.ID, keyspace.ForTenant(testTenantType, longTenant))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range e.j.entry(t, lsn).Mutations {
		if p, ok := m.(logentry.TablePut); ok && bytes.Equal(p.Key, stats) {
			t.Errorf("the EXTEND writes the counts of the tenant, which it does not change")
		}
	}
	settle("an ACK of the oldest event", ds[3], commitrequest.SettleAck, "")
	e.checkConsumer(t, c)
}

// The entry of a CANCEL writes at most what MaxWrites counts for it: the
// CANCEL of the next scheduled event of a tenant, at its lowest position,
// with the longest name, moves the next scheduled event and the lowest
// position of the tenant.
func TestTheEntryOfACancelWritesAtMostItsBound(t *testing.T) {
	e := newStreamEnv(0)
	first := named(after(e.emit(1, longTenant, 10, commitrequest.StreamLimits{}), time.Hour, 1), longName, false)
	first.Event.HasOrderingKey, first.Event.OrderingKey = true, logentry.NewEventText(longKey('a'))
	second := after(e.emit(1, longTenant, 10, commitrequest.StreamLimits{}), 2*time.Hour, 2)
	e.mustCommit(t, first, second)
	c := cancelOf(first)
	bound, err := c.MaxWrites()
	if err != nil {
		t.Fatal(err)
	}
	ans := e.mustCommit(t, c)
	if got := entryWrites(t, e.j, ans.LSN); got > bound {
		t.Errorf("the CANCEL writes %d bytes, over its bound of %d", got, bound)
	}
}

// The entry of a REDRIVE and of a deletion from a DLQ writes at most what
// MaxWrites counts for it, with the largest events, the longest reason, and
// the longest tenant ID: a REDRIVE of the oldest events of the DLQ, which
// keeps their reasons and moves the key of the oldest event of the tenant,
// and a deletion of the rest, which moves the lowest held position and
// deletes positions that nothing else holds. On a 'LIMITS' Stream, max_age
// deleted the events from the Stream before, or the Stream still has them:
// the REDRIVE then releases the lowest held position for each event.
func TestTheEntryOfADLQOperationWritesAtMostItsBound(t *testing.T) {
	for _, expire := range []bool{true, false} {
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		e := newConsumerEnv(newTestSet().add(c))
		var ops []commitrequest.StreamOp
		for i := range 6 {
			ops = append(ops, e.event(1, longTenant, longKey(byte('a'+i))))
		}
		e.mustCommit(t, ops...)
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 6)
		if len(ds) != 6 {
			t.Fatalf("got %d deliveries, want 6", len(ds))
		}
		for _, d := range ds {
			e.clk.add(time.Second)
			r, err := streamkey.DecodeReceipt(d.Receipt)
			if err != nil {
				t.Fatal(err)
			}
			e.mustCommit(t, commitrequest.ConsumerSettle{
				Stream: c.Stream, Consumer: c.ID, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(),
				Action: commitrequest.SettleTerm, Reason: opt.Some(longReason),
			})
		}
		if expire {
			e.clk.add(time.Hour)
			e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(time.Minute.Microseconds())})
		}
		check := func(name string, op interface{ MaxWrites() (int, error) }) {
			t.Helper()
			bound, err := op.MaxWrites()
			if err != nil {
				t.Fatal(err)
			}
			ans := e.mustCommit(t, op.(commitrequest.StreamOp))
			if got := entryWrites(t, e.j, ans.LSN); got > bound {
				t.Errorf("expire %t: %s writes %d bytes, over its bound of %d", expire, name, got, bound)
			}
		}
		check("a REDRIVE of the two oldest events", e.redriveOf(t, c, ds[0], ds[1]))
		check("a deletion of the other events", e.deleteOf(t, c, ds[2], ds[3], ds[4], ds[5]))
		st := e.checkConsumer(t, c)
		if st.meta.ShardDLQCount != 0 || st.meta.RedrivenCount != 2 {
			t.Fatalf("expire %t: the counts are %+v, want an empty DLQ and 2 redriven", expire, st.meta)
		}
	}
}

// The entry of a DEFER writes at most what MaxWrites counts for it: a DEFER
// that writes the record again with its new state and moves the key of the
// earliest waiting event of the tenant, and a DEFER at max_defer, which
// moves the event to the DLQ. The settlements of a Queue also take their
// events out of the counts of the Queue, within the same bounds.
func TestTheEntryOfADeferAndOfASettlementOfAQueueWritesAtMostItsBound(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start, c.MaxDefer = ConsumerStartEarliest, 1
	q := testQueue(5, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1 << 20)})
	e := newConsumerEnv(newTestSet().add(c).add(q))
	var ops []commitrequest.StreamOp
	for i := range 2 {
		ops = append(ops, e.event(1, longTenant, longKey(byte('a'+i))))
		ev := e.queueEvent(q, longTenant)
		ev.Event.HasOrderingKey, ev.Event.OrderingKey = true, logentry.NewEventText(longKey(byte('a'+i)))
		ops = append(ops, ev)
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	settle := func(name string, c Consumer, d commitrequest.Delivery, action commitrequest.SettleAction, reason string) {
		t.Helper()
		op := settleOf(t, c, d, action, reason)
		op.Delay = delayWhen(action == commitrequest.SettleNak || action == commitrequest.SettleDefer, time.Second)
		checkBound(t, e, name, func() (int, error) { return op.MaxWrites() }, op)
	}
	ds := e.deliver(t, c, 2)
	settle("a DEFER that writes the record again", c, ds[0], commitrequest.SettleDefer, longReason)
	e.clk.set(e.a.Stamp().Time().Add(time.Second))
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].DeferCount != 1 {
		t.Fatalf("got %+v, want the delivery after the DEFER", again)
	}
	settle("a DEFER at max_defer", c, again[0], commitrequest.SettleDefer, "")
	qs := e.deliver(t, q, 2)
	if len(qs) != 2 {
		t.Fatalf("got %d deliveries of the queue, want 2", len(qs))
	}
	settle("an ACK of an event of a queue", q, qs[0], commitrequest.SettleAck, "")
	settle("a TERM of an event of a queue", q, qs[1], commitrequest.SettleTerm, longReason)
	redrive := e.redriveOf(t, q, qs[1])
	checkBound(t, e, "a REDRIVE of a queue", redrive.MaxWrites, redrive)
	e.checkConsumer(t, c)
	e.checkConsumer(t, q)
}

// The entry of an insertion in a DLQ writes at most what MaxWrites counts
// for it, with the largest event, the longest reason, and the longest
// tenant ID: the first insertion of the tenant, which starts its DLQ and
// its lowest held position, and a later one, in the DLQ of a Consumer and
// of a Queue.
func TestTheEntryOfAnInsertionInADLQWritesAtMostItsBound(t *testing.T) {
	c := testConsumer(10, 1)
	q := testQueue(5, commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1 << 20)})
	e := newConsumerEnv(newTestSet().add(c).add(q))
	insert := func(target Consumer, i int) commitrequest.ConsumerInsertDLQ {
		return commitrequest.ConsumerInsertDLQ{
			Stream: target.Stream, Consumer: target.ID,
			Event: logentry.StreamEvent{
				EventID: [16]byte{0x09, 15: byte(i)}, HasTenant: true, TenantTypeID: testTenantType, Tenant: longTenant,
				HasOrderingKey: true, OrderingKey: logentry.NewEventText(longKey(byte('a' + i))), HasName: true, Name: logentry.NewEventText(longName),
				Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}}, Payload: logentry.NewEventBytes([]byte("payload")),
			},
			Reason: consumerkey.DeadLetterMaxDefer, LastError: opt.Some(longReason), DeliverCount: math.MaxUint64, DeferCount: math.MaxUint64, RedriveCount: math.MaxUint64,
		}
	}
	for i, x := range []struct {
		name   string
		target Consumer
	}{
		{"the first insertion in the DLQ of a Consumer", c},
		{"a later insertion in the DLQ of a Consumer", c},
		{"the first insertion in the DLQ of a Queue", q},
		{"a later insertion in the DLQ of a Queue", q},
	} {
		op := insert(x.target, i)
		checkBound(t, e, x.name, op.MaxWrites, op)
		e.checkConsumer(t, x.target)
	}
}

// A settlement that replaces a prior REDRIVE completed_event record and evicts
// all MaxCompletedEvictPerSettle (8) oldest records inline from a 128-byte
// tenant stays within ConsumerSettle.MaxWrites().
func TestSettleWithEightInlineCompletedEvictionsWritesAtMostMaxWrites(t *testing.T) {
	c := testConsumer(10, 1)
	c.Start, c.MaxInflightPerTenant, c.MaxInflight = ConsumerStartEarliest, 64, 64
	e := newConsumerEnv(newTestSet().add(c))
	const n = commitrequest.MaxCompletedEvictPerSettle + 4
	var ops []commitrequest.StreamOp
	for i := range n {
		ops = append(ops, e.event(1, longTenant, longKey(byte('a'+i))))
	}
	e.mustCommit(t, ops...)
	e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
	ds := e.deliver(t, c, n)
	if len(ds) != n {
		t.Fatalf("got %d deliveries, want %d", len(ds), n)
	}
	// Create a prior completed record for ds[n-1] via TERM -> REDRIVE.
	e.mustCommit(t, settleOf(t, c, ds[n-1], commitrequest.SettleTerm, longReason))
	e.mustCommit(t, e.redriveOf(t, c, ds[n-1]))
	for i := range n - 1 {
		e.clk.add(time.Microsecond)
		e.mustCommit(t, settleOf(t, c, ds[i], commitrequest.SettleTerm, longReason))
	}
	small := c
	small.CompletedMaxSizeBytes = 100
	e.alter(t, small)
	again := e.deliver(t, small, 1)
	op := settleOf(t, small, again[0], commitrequest.SettleAck, "")
	bound, err := op.MaxWrites()
	if err != nil {
		t.Fatal(err)
	}
	ans := e.mustCommit(t, op)
	if got := countCompleted0x02Deletes(t, e, ans.LSN); got != commitrequest.MaxCompletedEvictPerSettle {
		t.Fatalf("inline eviction deleted %d 0x02 records, want %d", got, commitrequest.MaxCompletedEvictPerSettle)
	}
	if got := entryWrites(t, e.j, ans.LSN); got > bound {
		t.Fatalf("settle with 8 inline evictions writes %d bytes, over MaxWrites %d", got, bound)
	}
}
