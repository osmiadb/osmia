package adjudicator

import (
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// countMetrics records the counts of the Consumers that the Adjudicator
// reports.
type countMetrics struct {
	mu     sync.Mutex
	counts map[uint64]ConsumerCounts
}

func (m *countMetrics) TxHistorySize(int64) {}

func (m *countMetrics) ConsumerCounted(id uint64, n ConsumerCounts) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counts[id]
	c.Delivered += n.Delivered
	c.Acked += n.Acked
	c.Naked += n.Naked
	c.Termed += n.Termed
	c.Expired += n.Expired
	c.DeadLetteredMaxDeliver += n.DeadLetteredMaxDeliver
	c.DeadLetteredTerm += n.DeadLetteredTerm
	m.counts[id] = c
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
	c.items, c.loose = map[string]*streamItem{}, map[string]*streamItem{}
	c.head, c.tail, c.bytes = nil, nil, 0
	c.floor = e.j.last
}

// The Adjudicator counts the deliveries, the settlements, the expiries, and
// the moves to the DLQ of each Consumer once each entry that made them is
// appended. A decision that reads more and decides again counts its work
// once, and a settlement that fails counts nothing.
func TestTheCountsOfAConsumerAreTheWorkOfItsEntries(t *testing.T) {
	c := testConsumer(10, 1)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c, "#"))
	m := &countMetrics{counts: map[uint64]ConsumerCounts{}}
	e.a.streams.cons.metrics = m
	e.mustCommit(t, e.event(1, "a", "e1", ""), e.event(1, "a", "e2", ""), e.event(1, "b", "e3", ""))
	e.dropStreamCache()
	ds := e.deliver(t, c, 3)
	if len(ds) != 3 {
		t.Fatalf("the Consumer delivered %d events, want 3", len(ds))
	}
	if got := m.of(c.ID); got != (ConsumerCounts{Delivered: 3}) {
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
	if got := m.of(c.ID); got != want {
		t.Fatalf("after the settlements the counts are %+v, want %+v", got, want)
	}
	if again := e.deliver(t, c, 1); len(again) != 1 {
		t.Fatalf("the Consumer delivered %d events after the NAK, want 1", len(again))
	}
	e.clk.add(10 * time.Second)
	e.dropStreamCache()
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	want = ConsumerCounts{Delivered: 4, Acked: 1, Naked: 1, Termed: 1, Expired: 1, DeadLetteredMaxDeliver: 1, DeadLetteredTerm: 1}
	if got := m.of(c.ID); got != want {
		t.Fatalf("after the expiry the counts are %+v, want %+v", got, want)
	}
}
