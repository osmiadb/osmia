//go:build osmiatest

package adjudicator

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// With the small thresholds, the schedulers of the deliveries hold 64 KiB
// of tenants. A Consumer with more tenants that have events to deliver
// walks its tenants from a cursor in the order of their keys, and still
// delivers each event once, in the order of each tenant, with the tenants
// in turn.
func TestTheSchedulerOverItsBudgetWalksTheTenantsInTurn(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	if e.a.streams.cons.maxBytes != smallSchedBytes {
		t.Fatalf("the budget of the schedulers is %d bytes, want %d", e.a.streams.cons.maxBytes, smallSchedBytes)
	}
	const tenants, each = 600, 3
	for i := 0; i < tenants; i += 250 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(tenants, i+250); j++ {
			for range each {
				ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", j), "e", ""))
			}
		}
		e.mustCommit(t, ops...)
	}
	got := map[string][]uint64{}
	total := 0
	for round := 0; total < tenants*each; round++ {
		ds := e.deliver(t, c, commitrequest.MaxDeliveredEvents)
		if len(ds) == 0 {
			t.Fatalf("after %d deliveries a delivery gave none, want %d", total, tenants*each)
		}
		for _, d := range ds {
			got[d.Tenant] = append(got[d.Tenant], d.Seq)
			total++
		}
		if round == 0 && !e.a.streams.cons.scheds[c.ID].overflow {
			t.Fatal("the scheduler holds the members of 600 tenants within 64 KiB")
		}
		counts := map[int]int{}
		for _, seqs := range got {
			counts[len(seqs)]++
		}
		if keys := slices.Sorted(maps.Keys(counts)); len(got) == tenants && keys[len(keys)-1]-keys[0] > 1 {
			t.Fatalf("after %d deliveries the tenants have the numbers of deliveries %v, want a difference of 1 at most", total, counts)
		}
	}
	for tn, seqs := range got {
		if len(seqs) != each || !slices.IsSorted(seqs) {
			t.Fatalf("the tenant %s got the events %v, want %d events in order", tn, seqs, each)
		}
	}
	e.checkConsumer(t, c)
}

// The defect cap_blocks_redelivery makes a redelivery count against
// max_inflight_per_tenant, so a NAK at the limit never comes again: the test
// of the redeliveries finds it.
func TestTheDefectCapBlocksRedeliveryHoldsBackARedelivery(t *testing.T) {
	testport.SetDefect("cap_blocks_redelivery", true)
	t.Cleanup(func() { testport.SetDefect("cap_blocks_redelivery", false) })
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 1
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	first := e.deliver(t, c, 1)
	if err := e.settle(t, c, first[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	if again := e.deliver(t, c, 1); len(again) != 0 {
		t.Fatalf("with the defect, the deliveries after a NAK at the limit are %+v, want none", again)
	}
}

// The defect ack_after_expiry makes a settlement of a delivery whose
// ack_wait passed take effect: the test of the stale receipts finds it.
func TestTheDefectAckAfterExpiryTakesAStaleReceipt(t *testing.T) {
	testport.SetDefect("ack_after_expiry", true)
	t.Cleanup(func() { testport.SetDefect("ack_after_expiry", false) })
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	d := e.deliver(t, c, 1)[0]
	e.clk.add(time.Minute)
	if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); hasReason(err, reasons.ReceiptInvalid) || err != nil {
		t.Fatalf("with the defect, an ACK after the deadline = %v, want it to take effect", err)
	}
}

// Over its budget, a Consumer that walks its tenants goes on with the scan
// of a tenant past a long run of held events in the next decision, so the
// event of a free key after the run and the tenants after it are delivered,
// and the walks end with no more work after that.
func TestAWalkingSchedulerGoesOnPastHeldEvents(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 100
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for i := range 600 {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), "e", ""))
	}
	for range maxScan + 500 {
		ops = append(ops, e.event(1, "a", "e", "k"))
	}
	free := e.event(1, "a", "e", "k2")
	e.commitMany(t, append(ops, free))
	got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100)
	if !e.a.streams.cons.scheds[c.ID].overflow {
		t.Fatal("the scheduler holds the members of 601 tenants within 64 KiB")
	}
	if len(got) != 602 || !got[free.Event.EventID] {
		t.Fatalf("the Consumer delivered %d events, want the 600 tenants, the first event of k, and the event of k2", len(got))
	}
	e.checkConsumer(t, c)
}

// A Consumer that walks its tenants answers that it has more to deliver
// after a decision that delivered: the decision takes one event of each
// tenant, so the tenants can have more. A worker that asks again while the
// answer says so gets every event.
func TestAWalkingSchedulerHasMoreAfterItsDeliveries(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	for _, limit := range []int{100, commitrequest.MaxDeliveredEvents} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant = 100
			e := newConsumerEnv(newTestSet().add(c, "#"))
			var ops []commitrequest.StreamOp
			for i := range 600 {
				for range 2 {
					ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), "e", ""))
				}
			}
			e.commitMany(t, ops)
			got := e.deliverWhileMore(t, c, limit, 100)
			if !e.a.streams.cons.scheds[c.ID].overflow {
				t.Fatal("the scheduler holds the members of 600 tenants within 64 KiB")
			}
			if len(got) != 1200 {
				t.Fatalf("asked again while the answer had more, the Consumer delivered %d events, want 1200", len(got))
			}
			e.checkConsumer(t, c)
		})
	}
}

// An event that comes in a tenant that the walks of a Consumer have passed,
// while they find nothing to deliver, is delivered: a change of the state of
// the Consumer starts the round that ends the walks again.
func TestAWalkingSchedulerGoesRoundAgainAfterAChange(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant = 100
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for i := range 1000 {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), "e", ""))
	}
	e.commitMany(t, ops)
	if got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100); len(got) != 1000 {
		t.Fatalf("the Consumer delivered %d events, want 1000", len(got))
	}
	s := e.a.streams.cons.scheds[c.ID]
	if !s.overflow {
		t.Fatal("the scheduler holds the members of 1000 tenants within 64 KiB")
	}
	from := s.cursor
	if from == nil {
		from = keyspace.ConsumerStateGroupSpan(c.ID).Start
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
	if err != nil || len(ans.Deliveries) != 0 || !ans.More {
		t.Fatalf("a walk with nothing to deliver = %+v, %v, want no delivery and more walks", ans, err)
	}
	to := s.cursor
	passed := ""
	for i := range 1000 {
		name := fmt.Sprintf("tenant-%04d", i)
		span, err := keyspace.ConsumerTenantStateSpan(c.ID, keyspace.ForTenant(name))
		if err != nil {
			t.Fatal(err)
		}
		after, before := bytes.Compare(span.Start, from) >= 0, bytes.Compare(span.Start, to) < 0
		if (bytes.Compare(from, to) < 0 && after && before) || (bytes.Compare(from, to) >= 0 && (after || before)) {
			passed = name
			break
		}
	}
	if passed == "" {
		t.Fatal("the walk passed no tenant")
	}
	late := e.event(1, passed, "e", "")
	e.mustCommit(t, late)
	got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100)
	if len(got) != 1 || !got[late.Event.EventID] {
		t.Fatalf("after an event in the tenant %s that the walk passed, the Consumer delivered %d events, want that event", passed, len(got))
	}
	e.checkConsumer(t, c)
}

// deliverWhileMore asks for the deliveries of the Consumer c, at most n in
// each request, as a worker with credits does: again while the answer says
// that c has more to deliver. It fails the test after bound requests.
func (e *consumerEnv) deliverWhileMore(t *testing.T, c Consumer, n, bound int) map[[16]byte]bool {
	t.Helper()
	got := map[[16]byte]bool{}
	for range bound {
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: n})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("delivery = %+v, %v", ans, err)
		}
		for _, d := range ans.Deliveries {
			if got[d.EventID] {
				t.Fatalf("the event %x was delivered twice", d.EventID)
			}
			got[d.EventID] = true
		}
		if !ans.More {
			return got
		}
	}
	t.Fatalf("the Consumer still had more to deliver after %d requests, with %d events delivered", bound, len(got))
	return nil
}
