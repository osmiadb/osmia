package adjudicator

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// countMetrics records the counts of the Consumers that the Adjudicator
// reports.
type countMetrics struct {
	mu      sync.Mutex
	counts  map[uint64]ConsumerCounts
	emitted map[uint64]uint64
	skipped map[uint64]ScheduleSkips
}

func (m *countMetrics) ScheduleSkipped(id ids.ObjectID, n ScheduleSkips) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.skipped == nil {
		m.skipped = map[uint64]ScheduleSkips{}
	}
	s := m.skipped[uint64(id)]
	s.Missed += n.Missed
	s.StillRunning += n.StillRunning
	m.skipped[uint64(id)] = s
}

// skippedOf returns the skipped times of the Schedule id that the entries
// reported.
func (m *countMetrics) skippedOf(id uint64) ScheduleSkips {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.skipped[id]
}

func (m *countMetrics) StreamEmitted(id ids.ObjectID, n uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.emitted[uint64(id)] += n
}

func (m *countMetrics) emittedInto(id uint64) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.emitted[id]
}

func (m *countMetrics) TxHistorySize(int64) {}

func (m *countMetrics) OutboxDelivered(uint64) {}

func (m *countMetrics) OutboxDiscarded(string, uint64) {}

func (m *countMetrics) ConsumerCounted(id ids.ObjectID, n ConsumerCounts) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counts[uint64(id)]
	c.Delivered += n.Delivered
	c.Acked += n.Acked
	c.Naked += n.Naked
	c.Termed += n.Termed
	c.Expired += n.Expired
	c.DeadLetteredMaxDeliver += n.DeadLetteredMaxDeliver
	c.DeadLetteredTerm += n.DeadLetteredTerm
	m.counts[uint64(id)] = c
}

func (m *countMetrics) of(id uint64) ConsumerCounts {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.counts[id]
}

// dropStreamCache drops every item of the cache of the Streams, so that the
// next decision reads what it needs, and decides again.
func (e *consumerEnv) dropStreamCache() {
	c := &e.a.streams
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache = kvcache.New(e.j.last, c.maxBytes)
}

// The Adjudicator counts the deliveries, the settlements, the expiries, and
// the moves to the DLQ of each Consumer once each entry that made them is
// appended. A decision that reads more and decides again counts its work
// once, and a settlement that fails counts nothing.
func TestTheCountsOfAConsumerAreTheWorkOfItsEntries(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c))
	m := &countMetrics{counts: map[uint64]ConsumerCounts{}, emitted: map[uint64]uint64{}}
	e.a.streams.cons.metrics = m
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "b", ""))
	e.dropStreamCache()
	ds := e.deliver(t, c, 3)
	if len(ds) != 3 {
		t.Fatalf("the Consumer delivered %d events, want 3", len(ds))
	}
	if got := m.of(uint64(c.ID)); got != (ConsumerCounts{Delivered: 3}) {
		t.Fatalf("after the deliveries the counts are %+v, want 3 deliveries", got)
	}
	e.dropStreamCache()
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("a second ACK = %v, want RECEIPT_INVALID", err)
	}
	e.dropStreamCache()
	if err := e.settle(t, c, ds[1], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	if err := e.settle(t, c, ds[2], commitrequest.SettleTerm, 0, false); err != nil {
		t.Fatal(err)
	}
	want := ConsumerCounts{Delivered: 3, Acked: 1, Naked: 1, Termed: 1, DeadLetteredTerm: 1}
	if got := m.of(uint64(c.ID)); got != want {
		t.Fatalf("after the settlements the counts are %+v, want %+v", got, want)
	}
	if again := e.deliver(t, c, 1); len(again) != 1 {
		t.Fatalf("the Consumer delivered %d events after the NAK, want 1", len(again))
	}
	e.clk.add(10 * time.Second)
	e.dropStreamCache()
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	want = ConsumerCounts{Delivered: 4, Acked: 1, Naked: 1, Termed: 1, Expired: 1, DeadLetteredMaxDeliver: 1, DeadLetteredTerm: 1}
	if got := m.of(uint64(c.ID)); got != want {
		t.Fatalf("after the expiry the counts are %+v, want %+v", got, want)
	}
}

// The Adjudicator counts the events that each appended entry emits into a
// Stream. An event that INSERT INTO dead_letters() puts in a DLQ takes a
// position of the Stream, and a REDRIVE gives it back to its Consumer, but
// neither emits it, so neither counts.
func TestTheEmittedCountIsTheEventsThatEntriesEmit(t *testing.T) {
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	m := &countMetrics{counts: map[uint64]ConsumerCounts{}, emitted: map[uint64]uint64{}}
	e.a.streams.cons.metrics = m
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "a", ""), e.event(1, "b", ""))
	if got := m.emittedInto(1); got != 3 {
		t.Fatalf("after an entry that emits 3 events the count is %d, want 3", got)
	}
	op := commitrequest.ConsumerInsertDLQ{
		Stream: 1, Consumer: c.ID, Event: logentry.StreamEvent{EventID: [16]byte{0x09, 15: 1}, HasTenant: true, TenantTypeID: testTenantType, Tenant: "a", Payload: []byte("x")},
		Reason: consumerkey.DeadLetterMaxDeliver,
	}
	e.mustCommit(t, op)
	if got := m.emittedInto(1); got != 3 {
		t.Fatalf("after an insertion into the DLQ the count is %d, want 3", got)
	}
	part, _ := streamkey.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	ts := e.checkConsumer(t, c).tenants[string(part)]
	e.mustCommit(t, commitrequest.ConsumerRedrive{Stream: 1, Consumer: c.ID, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a"),
		Items: []commitrequest.DeadLetter{{DeadLetteredAt: ids.EpochMicros(ts.dlqAt[op.Event.EventID]), EventID: op.Event.EventID}}})
	if got := e.deliver(t, c, 10); len(got) != 4 {
		t.Fatalf("after the REDRIVE the Consumer delivered %d events, want 4", len(got))
	}
	e.mustCommit(t, e.event(1, "b", ""))
	if got := m.emittedInto(1); got != 4 {
		t.Fatalf("after the REDRIVE and one more event the count is %d, want 4", got)
	}
	if len(m.emitted) != 1 {
		t.Fatalf("the Adjudicator counted the emitted events of %v, want the Stream 1 alone", m.emitted)
	}
}
