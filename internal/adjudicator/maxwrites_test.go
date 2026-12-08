package adjudicator

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The parts of the largest events of the tests of the bounds of the writes:
// the longest tenant ID, TYPE, ordering key, name, and reason.
var (
	longTenant = strings.Repeat("t", 128)
	longType   = strings.Repeat("e", commitrequest.MaxEventTypeBytes)
	longName   = strings.Repeat("n", commitrequest.MaxEventNameBytes)
	longReason = strings.Repeat("r", commitrequest.MaxReasonBytes)
)

// longKey returns the longest ordering key that begins with the byte b.
func longKey(b byte) string {
	return string(b) + strings.Repeat("k", commitrequest.MaxOrderingKeyBytes-1)
}

// entryWrites returns what the entry at lsn of the journal j writes, as a
// transaction counts its writes: the key and the value of each put, the key
// of each delete, and commitrequest.StreamDeleteBytes for each range of
// positions that it deletes from a Stream.
func entryWrites(t *testing.T, j *journal, lsn logentry.LSN) int {
	t.Helper()
	n := 0
	for _, m := range j.entry(t, lsn).Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			n += len(m.Key) + len(m.Value)
		case logentry.TableDelete:
			n += len(m.Key)
		case logentry.StreamDelete:
			n += commitrequest.StreamDeleteBytes * len(m.Ranges)
		default:
			t.Fatalf("the entry at LSN %d has the mutation %T, which no settlement and no CANCEL writes", lsn, m)
		}
	}
	return n
}

// The entry of a settlement writes at most what MaxWrites counts for it,
// on each path of its decision, with the largest events: an ACK that
// releases an ordering key, a NAK that writes the record again with a new
// deadline, a NAK at max_deliver that keeps the reason of the NAK before,
// and the TERMs that start the DLQ of a tenant and that move its lowest
// held position. On a 'WORKQUEUE' Stream, the events leave the Stream, and
// the oldest event and the lowest position of the tenant move.
func TestTheEntryOfASettlementWritesAtMostItsBound(t *testing.T) {
	for _, workQueue := range []bool{false, true} {
		c := testConsumer(10, 1)
		c.Start, c.MaxDeliver = ConsumerStartEarliest, 2
		set := newTestSet()
		set.workQueue[1] = workQueue
		e := newConsumerEnv(set.add(c, "#"))
		var ops []commitrequest.StreamOp
		for i := range 5 {
			ops = append(ops, e.event(1, longTenant, longType, longKey(byte('a'+i))))
		}
		e.mustCommit(t, ops...)
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 4)
		if len(ds) != 4 {
			t.Fatalf("got %d deliveries, want 4", len(ds))
		}
		settle := func(name string, d commitrequest.Delivery, action commitrequest.SettleAction, reason string) {
			t.Helper()
			r, err := keyspace.DecodeReceipt(d.Receipt)
			if err != nil {
				t.Fatal(err)
			}
			op := commitrequest.ConsumerSettle{
				Stream: c.Stream, Consumer: c.ID, HasTenant: d.HasTenant, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
				Action: action, HasDelay: action == commitrequest.SettleNak, HasReason: reason != "", Reason: reason,
			}
			bound, err := op.MaxWrites(workQueue)
			if err != nil {
				t.Fatal(err)
			}
			ans := e.mustCommit(t, op)
			if got := entryWrites(t, e.j, ans.LSN); got > bound {
				t.Errorf("workQueue %t: %s writes %d bytes, over its bound of %d", workQueue, name, got, bound)
			}
		}
		settle("the first TERM of the tenant", ds[1], commitrequest.SettleTerm, longReason)
		settle("a TERM of a lower position than the DLQ holds", ds[0], commitrequest.SettleTerm, longReason)
		settle("a NAK that writes the record again", ds[2], commitrequest.SettleNak, longReason)
		again := e.deliver(t, c, 1)
		if len(again) != 1 || again[0].DeliverCount != 2 {
			t.Fatalf("got %+v, want the second delivery of the event of the NAK", again)
		}
		settle("a NAK at max_deliver", again[0], commitrequest.SettleNak, "")
		settle("an ACK of the oldest event", ds[3], commitrequest.SettleAck, "")
		e.checkConsumer(t, c)
	}
}

// The entry of a CANCEL writes at most what MaxWrites counts for it: the
// CANCEL of the next scheduled event of a tenant, at its lowest position,
// with the longest name, moves the next scheduled event and the lowest
// position of the tenant.
func TestTheEntryOfACancelWritesAtMostItsBound(t *testing.T) {
	e := newStreamEnv(0)
	first := named(after(e.emit(1, longTenant, 10, commitrequest.StreamLimits{}), time.Hour, 1), longName, false)
	first.Event.Type, first.Event.HasOrderingKey, first.Event.OrderingKey = longType, true, longKey('a')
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
// deleted the events from the Stream before.
func TestTheEntryOfADLQOperationWritesAtMostItsBound(t *testing.T) {
	for _, workQueue := range []bool{false, true} {
		c := testConsumer(10, 1)
		c.Start = ConsumerStartEarliest
		set := newTestSet()
		set.workQueue[1] = workQueue
		e := newConsumerEnv(set.add(c, "#"))
		var ops []commitrequest.StreamOp
		for i := range 6 {
			ops = append(ops, e.event(1, longTenant, longType, longKey(byte('a'+i))))
		}
		e.mustCommit(t, ops...)
		e.run(t, commitrequest.ConsumerBackfill{Stream: 1, Consumer: c.ID})
		ds := e.deliver(t, c, 6)
		if len(ds) != 6 {
			t.Fatalf("got %d deliveries, want 6", len(ds))
		}
		for _, d := range ds {
			e.clk.add(time.Second)
			r, err := keyspace.DecodeReceipt(d.Receipt)
			if err != nil {
				t.Fatal(err)
			}
			e.mustCommit(t, commitrequest.ConsumerSettle{
				Stream: c.Stream, Consumer: c.ID, HasTenant: d.HasTenant, Tenant: d.Tenant, EventID: r.EventID, SeekEpoch: r.SeekEpoch, Token: r.Token,
				Action: commitrequest.SettleTerm, HasReason: true, Reason: longReason,
			})
		}
		if !workQueue {
			e.clk.add(time.Hour)
			e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
		}
		check := func(name string, op interface{ MaxWrites() (int, error) }) {
			t.Helper()
			bound, err := op.MaxWrites()
			if err != nil {
				t.Fatal(err)
			}
			ans := e.mustCommit(t, op.(commitrequest.StreamOp))
			if got := entryWrites(t, e.j, ans.LSN); got > bound {
				t.Errorf("workQueue %t: %s writes %d bytes, over its bound of %d", workQueue, name, got, bound)
			}
		}
		check("a REDRIVE of the two oldest events", e.redriveOf(t, c, ds[0], ds[1]))
		check("a deletion of the other events", e.deleteOf(t, c, ds[2], ds[3], ds[4], ds[5]))
		st := e.checkConsumer(t, c)
		if st.meta.ShardDLQCount != 0 || st.meta.RedrivenCount != 2 {
			t.Fatalf("workQueue %t: the counts are %+v, want an empty DLQ and 2 redriven", workQueue, st.meta)
		}
	}
}
