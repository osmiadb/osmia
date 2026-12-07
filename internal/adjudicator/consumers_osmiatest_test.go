//go:build osmiatest

package adjudicator

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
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
	testport.SetDefect(defectCapBlocksRedelivery, true)
	t.Cleanup(func() { testport.SetDefect(defectCapBlocksRedelivery, false) })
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
	testport.SetDefect(defectAckAfterExpiry, true)
	t.Cleanup(func() { testport.SetDefect(defectAckAfterExpiry, false) })
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", ""))
	d := e.deliver(t, c, 1)[0]
	e.clk.add(time.Minute)
	if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); hasReason(err, reasons.ReceiptInvalid) || err != nil {
		t.Fatalf("with the defect, an ACK after the deadline = %v, want it to take effect", err)
	}
}
