//go:build osmiatest

package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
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
	e := newConsumerEnv(newTestSet().add(c))
	if e.a.streams.cons.maxBytes != smallSchedBytes {
		t.Fatalf("the budget of the schedulers is %d bytes, want %d", e.a.streams.cons.maxBytes, smallSchedBytes)
	}
	const tenants, each = 600, 3
	for i := 0; i < tenants; i += 250 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(tenants, i+250); j++ {
			for range each {
				ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", j), ""))
			}
		}
		e.mustCommit(t, ops...)
	}
	got := map[string][]ids.StreamSeq{}
	total := 0
	for round := 0; total < tenants*each; round++ {
		ds := e.deliver(t, c, commitrequest.MaxDeliveredEvents)
		if len(ds) == 0 {
			t.Fatalf("after %d deliveries a delivery gave none, want %d", total, tenants*each)
		}
		for _, d := range ds {
			got[tenantID(d.Tenant)] = append(got[tenantID(d.Tenant)], d.Seq)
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
// max_delivering_per_tenant, so a NAK at the limit never comes again: the test
// of the redeliveries finds it.
func TestTheDefectCapBlocksRedeliveryHoldsBackARedelivery(t *testing.T) {
	testport.SetDefect("cap_blocks_redelivery", true)
	t.Cleanup(func() { testport.SetDefect("cap_blocks_redelivery", false) })
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 1, 1
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""))
	first := e.deliver(t, c, 1)
	if err := e.settle(t, c, first[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	if again := e.deliver(t, c, 1); len(again) != 0 {
		t.Fatalf("with the defect, the deliveries after a NAK at the limit are %+v, want none", again)
	}
}

// The defect ack_after_expiry makes a settlement of a delivery already
// transitioned to StateRetryWaiting take effect: the test of the stale
// receipts finds it. Settling an INFLIGHT delivery whose ack_wait elapsed
// before ConsumerExpire commits remains valid.
func TestTheDefectAckAfterExpiryTakesAStaleReceipt(t *testing.T) {
	testport.SetDefect("ack_after_expiry", true)
	t.Cleanup(func() { testport.SetDefect("ack_after_expiry", false) })
	c := testConsumer(10, 1)
	c.MaxDeliver = 2
	e := newConsumerEnv(newTestSet().add(c))
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "b", ""))
	ds := e.deliver(t, c, 2)
	if len(ds) != 2 {
		t.Fatalf("deliver returned %d events, want 2", len(ds))
	}
	e.clk.add(time.Minute)
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("ACK of INFLIGHT delivery before ConsumerExpire = %v, want nil", err)
	}
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if err := e.settle(t, c, ds[1], commitrequest.SettleAck, 0, false); hasReason(err, reasons.ReceiptInvalid) || err != nil {
		t.Fatalf("with the defect, an ACK after ConsumerExpire = %v, want it to take effect", err)
	}
	assertReceiptInvalidTarget(t, "stale ACK after defect settle", e.settle(t, c, ds[1], commitrequest.SettleAck, 0, false), "CONSUMER", fmt.Sprintf("public.c%d", c.ID))
}

// The clock fault delivery_expiry_hold holds the end of a delivery whose
// ack_wait passed: while it is on, neither a ConsumerExpire nor a
// ConsumerDeliver ends it, and the ConsumerDeliver delivers no other event.
// Once the fault is off, a ConsumerExpire ends it.
func TestTheFaultDeliveryExpiryHoldKeepsAnExpiredDeliveryInProcess(t *testing.T) {
	testport.SetFault(testport.Clock, "delivery_expiry_hold", true)
	t.Cleanup(func() { testport.SetFault(testport.Clock, "delivery_expiry_hold", false) })
	c := testConsumer(10, 1)
	e := newConsumerEnv(newTestSet().add(c))
	m := &countMetrics{counts: map[uint64]ConsumerCounts{}, emitted: map[uint64]uint64{}}
	e.a.streams.cons.metrics = m
	e.mustCommit(t, e.event(1, "a", ""), e.event(1, "b", ""))
	ds := e.deliver(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("the Consumer delivered %d events, want 1", len(ds))
	}
	e.clk.add(time.Minute)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if got := e.deliver(t, c, 1); len(got) != 0 {
		t.Fatalf("with the fault on, the deliveries after the deadline are %+v, want none", got)
	}
	if got := m.of(uint64(c.ID)); got.Expired != 0 {
		t.Fatalf("with the fault on, %d deliveries ended after their deadline, want none", got.Expired)
	}
	// A delivery held past ack_wait stays valid to settle in committed state.
	if err := e.settle(t, c, ds[0], commitrequest.SettleExtend, 0, false); err != nil {
		t.Fatalf("with the fault on, extending held delivery past ack_wait = %v, want nil", err)
	}
	e.clk.add(time.Minute)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	testport.SetFault(testport.Clock, "delivery_expiry_hold", false)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if got := m.of(uint64(c.ID)); got.Expired != 1 {
		t.Fatalf("with the fault off, %d deliveries ended after their deadline, want 1", got.Expired)
	}
}

// Over its budget, a Consumer that walks its tenants goes on with the scan
// of a tenant past a long run of held events in the next decision, so the
// event of a free key after the run and the tenants after it are delivered,
// and the walks end with no more work after that. The test lowers the budget
// of the schedulers, so that 150 tenants take them over it.
func TestAWalkingSchedulerGoesOnPastHeldEvents(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 100, 100
	e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)
	var ops []commitrequest.StreamOp
	for i := range 150 {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
	}
	for range maxScan + 500 {
		ops = append(ops, e.event(1, "a", "k"))
	}
	free := e.event(1, "a", "k2")
	e.commitMany(t, append(ops, free))
	got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100)
	e.checkWalksCross(t, c, walkWindow)
	if len(got) != 152 || !got[free.Event.EventID] {
		t.Fatalf("the Consumer delivered %d events, want the 150 tenants, the first event of k, and the event of k2", len(got))
	}
	e.checkConsumer(t, c)
}

// A Consumer that walks its tenants answers that it has more to deliver
// after a decision that delivered: the decision takes one event of each
// tenant, so the tenants can have more. A worker that asks again while the
// answer says so gets every event. The test lowers the budget of the
// schedulers, so that 150 tenants take them over it.
func TestAWalkingSchedulerHasMoreAfterItsDeliveries(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	for _, limit := range []int{100, commitrequest.MaxDeliveredEvents} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant, c.MaxInflight = 100, 100
			e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)
			var ops []commitrequest.StreamOp
			for i := range 150 {
				for range 2 {
					ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
				}
			}
			e.commitMany(t, ops)
			got := e.deliverWhileMore(t, c, limit, 100)
			e.checkWalksCross(t, c, walkWindow)
			if len(got) != 300 {
				t.Fatalf("asked again while the answer had more, the Consumer delivered %d events, want 300", len(got))
			}
			e.checkConsumer(t, c)
		})
	}
}

// An event that comes in a tenant that the walks of a Consumer have passed,
// while they find nothing to deliver, is delivered: a change of the state of
// the Consumer starts the round that ends the walks again. The tenants have
// more keys than one decision reads, so a walk with nothing to deliver does
// not end its round.
func TestAWalkingSchedulerGoesRoundAgainAfterAChange(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	const tenants = 720
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 100, 100
	e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)
	var ops []commitrequest.StreamOp
	for i := range tenants {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
	}
	e.commitMany(t, ops)
	if got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100); len(got) != tenants {
		t.Fatalf("the Consumer delivered %d events, want %d", len(got), tenants)
	}
	e.checkWalksCross(t, c, walkWindow*walkReads)
	s := e.a.streams.cons.scheds[c.ID]
	from := s.cursor
	if from == nil {
		from = consumerkey.ConsumerStateGroupSpan(c.ID).Start
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
	if err != nil || len(ans.Deliveries) != 0 || !ans.More {
		t.Fatalf("a walk with nothing to deliver = %+v, %v, want no delivery and more walks", ans, err)
	}
	to := s.cursor
	passed := ""
	for i := range tenants {
		name := fmt.Sprintf("tenant-%04d", i)
		span, err := consumerkey.ConsumerTenantStateSpan(c.ID, keyspace.ForTenant(testTenantType, name))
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
	late := e.event(1, passed, "")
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

// A retry delay that expires for a tenant that an idle round of a walking
// scheduler already passed wakes the walk so the redelivery is delivered
// instead of ending the round with More=false. The tenants have more keys
// than one decision reads, so the idle round takes more than one decision.
func TestAWalkingSchedulerDeliversARedeliveryDueAfterTheWalkPassedItsTenant(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	const tenants = 720
	c := testConsumer(10, 1)
	e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)
	var ops []commitrequest.StreamOp
	for i := range tenants {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
	}
	e.commitMany(t, ops)
	var all []commitrequest.Delivery
	for range 100 {
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, ans.Deliveries...)
		if !ans.More {
			break
		}
	}
	if len(all) != tenants {
		t.Fatalf("delivered %d events, want %d", len(all), tenants)
	}
	e.checkWalksCross(t, c, walkWindow*walkReads)
	s := e.a.streams.cons.scheds[c.ID]
	from := s.cursor
	if len(from) == 0 {
		from = consumerkey.ConsumerStateGroupSpan(c.ID).Start
	}
	var target commitrequest.Delivery
	var best []byte
	for _, d := range all {
		span, err := consumerkey.ConsumerTenantStateSpan(c.ID, keyspace.ForTenant(testTenantType, tenantID(d.Tenant)))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(span.Start, from) >= 0 && (best == nil || bytes.Compare(span.Start, best) < 0) {
			best, target = span.Start, d
		}
	}
	if best == nil {
		t.Fatal("no tenant at or after cursor")
	}
	if err := e.settle(t, c, target, commitrequest.SettleNak, time.Second, true); err != nil {
		t.Fatal(err)
	}
	ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
	if err != nil || len(ans.Deliveries) != 0 || !ans.More {
		t.Fatalf("first idle walk = %+v, %v, want 0 deliveries and More=true", ans, err)
	}
	// The walk passed the tenant when its cursor is after it, or when it
	// wrapped past the end of the keys to a cursor before where it started.
	if bytes.Compare(s.cursor, best) <= 0 && bytes.Compare(s.cursor, from) >= 0 {
		t.Fatalf("walk did not pass %v", target.Tenant)
	}
	e.clk.add(2 * time.Second)
	got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100)
	if !got[target.EventID] {
		t.Fatalf("the due redelivery of %v was not delivered (got %d deliveries)", target.Tenant, len(got))
	}
	e.checkConsumer(t, c)
}

// Over its memory budget with more in-process timers than one decision
// walks past and a tenant holding more than maxScan pending events on one
// ordering key, the scheduler stays within its hard byte budget, delivers due
// redeliveries ahead of the held-run scan, and advances its scan cursor past
// the held run to deliver a free ordering key behind it. The test lowers the
// budget of the schedulers, so that fewer tenants take them over it.
func TestAWalkingSchedulerDeliversDueRedeliveriesPastAHeldRunWithinItsBudget(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	const tenants = 800
	c := testConsumer(10, 1)
	e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)
	var ops []commitrequest.StreamOp
	for range maxScan + 500 {
		ops = append(ops, e.event(1, "a", "k"))
	}
	for i := range tenants {
		ops = append(ops, e.event(1, fmt.Sprintf("t-%04d", i), ""))
	}
	e.commitMany(t, ops)
	var all []commitrequest.Delivery
	for range 100 {
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
		if err != nil {
			t.Fatal(err)
		}
		checkSchedulerBudget(t, &e.a.streams.cons)
		all = append(all, ans.Deliveries...)
		if !ans.More {
			break
		}
	}
	if len(all) != tenants+1 {
		t.Fatalf("delivered %d events, want %d", len(all), tenants+1)
	}
	for _, d := range all {
		if err := e.settle(t, c, d, commitrequest.SettleNak, 0, true); err != nil {
			t.Fatal(err)
		}
	}
	// Each tenant has its counts, its event in process, and its timer: more
	// keys than the reads of one decision.
	e.checkWalksCross(t, c, walkWindow*walkReads)
	got := map[[16]byte]bool{}
	decisions := 0
	for range 200 {
		ans, err := e.commitOps(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: commitrequest.MaxDeliveredEvents})
		if err != nil {
			t.Fatal(err)
		}
		decisions++
		checkSchedulerBudget(t, &e.a.streams.cons)
		for _, d := range ans.Deliveries {
			got[d.EventID] = true
		}
		if !ans.More {
			break
		}
	}
	if len(got) != tenants+1 {
		t.Fatalf("redelivered %d of %d NAKed events", len(got), tenants+1)
	}
	if decisions < 2 {
		t.Fatalf("the redeliveries took %d decision, want more than one", decisions)
	}
	free := e.event(1, "a", "k2")
	e.mustCommit(t, free)
	after := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 50)
	if len(after) != 1 || !after[free.Event.EventID] {
		t.Fatalf("deliveries of k2 behind held run while %d timers active = %d, want k2", tenants+1, len(after))
	}
	e.checkConsumer(t, c)
}

// When a walking decision scans a lexically late held tenant, wraps around to
// the start of the key range, and pauses at maxScan inside a lexically
// earlier tenant, the cursor keeps the paused position of that earlier tenant
// so the next decision finishes scanning it. The test lowers the budget of
// the schedulers, so that 150 tenants take them over it.
func TestAWalkingSchedulerKeepsTheScanCursorAcrossWrapAround(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	const tenants = 150
	c := testConsumer(10, 1)
	c.MaxInflightPerTenant, c.MaxInflight = 100, 100
	e := newConsumerEnvWithBudget(newTestSet().add(c), 4096)

	var early, late string
	var earlyStart, lateStart []byte
	for i := range tenants {
		name := fmt.Sprintf("tenant-%04d", i)
		sp, err := consumerkey.ConsumerTenantStateSpan(c.ID, keyspace.ForTenant(testTenantType, name))
		if err != nil {
			t.Fatal(err)
		}
		if earlyStart == nil || bytes.Compare(sp.Start, earlyStart) < 0 {
			early, earlyStart = name, sp.Start
		}
		if lateStart == nil || bytes.Compare(sp.Start, lateStart) > 0 {
			late, lateStart = name, sp.Start
		}
	}

	var ops []commitrequest.StreamOp
	for i := range tenants {
		name := fmt.Sprintf("tenant-%04d", i)
		if name == early || name == late {
			continue
		}
		ops = append(ops, e.event(1, name, ""))
	}
	for range 10 {
		ops = append(ops, e.event(1, late, "k"))
	}
	for range maxScan + 200 {
		ops = append(ops, e.event(1, early, "k"))
	}
	e.commitMany(t, ops)
	if got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 100); len(got) != tenants {
		t.Fatalf("initial deliveries = %d, want %d", len(got), tenants)
	}
	e.checkWalksCross(t, c, walkWindow)

	s := e.a.streams.cons.scheds[c.ID]
	e.a.streams.cons.setBytes(s, &s.cursor, lateStart)
	e.a.streams.cons.wakeWalk(s)

	free := e.event(1, early, "k2")
	e.mustCommit(t, free)
	got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 20)
	if len(got) != 1 || !got[free.Event.EventID] {
		t.Fatalf("after wrap-around across held tenants, delivered %d events, want k2 of %s", len(got), early)
	}
	e.checkConsumer(t, c)
}

// Randomized model-based checks over immediate and scheduled EMITs, deliveries,
// ACK, NAK (delay 0, explicit delay, and jittered backoff), TERM, TRUNCATE,
// ALTER max_delivering_per_tenant, and clock advances verify (I1), (I2), (I3),
// round-robin fairness (diff <= 1), (visible_at, seq) order across pending
// events and due redeliveries, and both in-process caps (including reaching
// the shard limit) in walking mode and under the normal 16 MiB bound. The
// walking runs lower the budget of the schedulers, so that 150 tenants take
// them over it, and together reach each kind of transition that the model
// checks.
func TestTheWalkingSchedulerModelInvariantsHold(t *testing.T) {
	t.Run("walking", func(t *testing.T) {
		testport.SetSmallThresholds(true)
		t.Cleanup(func() { testport.SetSmallThresholds(false) })
		reached := map[string]int{}
		for _, tc := range []schedModelConfig{
			{seed: 1, schedBytes: 4096, bgTenants: 150, steps: 130, wantOverflow: true},
			{seed: 2, schedBytes: 4096, bgTenants: 150, steps: 130, wantOverflow: true},
			{seed: 3, schedBytes: 4096, bgTenants: 150, steps: 130, shardCap: 14, wantOverflow: true},
			{seed: 4, schedBytes: 4096, bgTenants: 220, steps: 90, shardCap: 16, wantOverflow: true},
		} {
			t.Run(fmt.Sprint(tc.seed), func(t *testing.T) {
				addReached(reached, runSchedulerModel(t, tc))
			})
		}
		t.Run("held-burst", func(t *testing.T) {
			addReached(reached, runSchedulerModel(t, schedModelConfig{seed: 77, schedBytes: 4096, bgTenants: 150, heldBurst: maxScan + 200, steps: 90, wantOverflow: true}))
		})
		checkReached(t, reached, 5)
	})
	t.Run("normal-bound", func(t *testing.T) {
		testport.SetSmallThresholds(false)
		runSchedulerModel(t, schedModelConfig{seed: 1, bgTenants: 100, steps: 160, shardCap: 18, visitCap: 6, wantOverflow: false})
	})
}

// When the State Machine has applied only up to the LSN that ReadChunk and
// ReadState ask for, a walking scheduler still waits for the latest stream
// and consumer writes before scanning loose tenant and pending ranges, and
// replays timer windows across immediate NAK redeliveries. The test lowers
// the budget of the schedulers, so that 150 tenants take them over it.
func TestAWalkingSchedulerWaitsForTheStateMachineToApplyWrites(t *testing.T) {
	testport.SetSmallThresholds(true)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
	c := testConsumer(10, 1)
	set := newTestSet().add(c)
	j := newJournal(0)
	clk := &streamClock{now: t0}
	applied := logentry.LSN(0)
	kv := map[string][]byte{}
	applyTo := func(to logentry.LSN) logentry.LSN {
		j.mu.Lock()
		defer j.mu.Unlock()
		target := min(to, j.last)
		for applied < target {
			applied++
			entry, err := logentry.DecodeEntry(applied, j.entries[applied])
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range entry.Mutations {
				switch m := m.(type) {
				case logentry.TablePut:
					kv[string(m.Key)] = bytes.Clone(m.Value)
				case logentry.TableDelete:
					delete(kv, string(m.Key))
				case logentry.TableDeleteRange:
					for k := range kv {
						if bytes.Compare([]byte(k), m.Lower) >= 0 && (m.Upper == nil || bytes.Compare([]byte(k), m.Upper) < 0) {
							delete(kv, k)
						}
					}
				case logentry.StreamAppend:
					kv[string(streamkey.StreamEndKey(m.Stream))] = binary.BigEndian.AppendUint64(nil, uint64(m.Position)+uint64(len(m.Events)))
				}
			}
		}
		return max(applied, to)
	}
	readPoint := func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		at := applyTo(from)
		return valueAt(kv, key), at, nil
	}
	e := &consumerEnv{streamEnv: &streamEnv{j: j, cs: newChunkStore(j), clk: clk}, set: set, ready: map[ids.ObjectID]int{}}
	e.a = Start(Config{
		Journal: j, Clock: clk, ReadChunk: readPoint, ReadState: lazyState(applyTo, kv),
		Consumers:             consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil }),
		MaxConsumerSchedBytes: 4096,
		DeletableUpTo:         func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	var ops []commitrequest.StreamOp
	for i := range 150 {
		ops = append(ops, e.event(1, fmt.Sprintf("tenant-%04d", i), ""))
	}
	e.commitMany(t, ops)
	if got := e.deliverWhileMore(t, c, commitrequest.MaxDeliveredEvents, 50); len(got) != 150 {
		t.Fatalf("initial deliveries with lazy State Machine = %d, want 150", len(got))
	}
	if s := e.a.streams.cons.scheds[c.ID]; s == nil || !s.overflow {
		t.Fatal("the scheduler of the Consumer is within its budget, want it over the budget")
	}
	var other []commitrequest.StreamOp
	for i := range 400 {
		other = append(other, e.event(2, fmt.Sprintf("other-%04d", i), ""))
	}
	e.mustCommit(t, other...)
	late := e.event(1, "tenant-9999", "k1")
	e.mustCommit(t, late)
	ds := e.deliver(t, c, 10)
	if len(ds) != 1 || ds[0].EventID != late.Event.EventID {
		t.Fatalf("late delivery with lazy State Machine = %+v, want %x", ds, late.Event.EventID)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleNak, 0, true); err != nil {
		t.Fatal(err)
	}
	re := e.deliver(t, c, 10)
	if len(re) != 1 || re[0].EventID != late.Event.EventID || re[0].DeliverCount != 2 {
		t.Fatalf("redelivery after NAK(0) with lazy State Machine = %+v, want %x again", re, late.Event.EventID)
	}
	e.checkConsumer(t, c)

	c2 := testConsumer(20, 1)
	c2.Start = ConsumerStartEarliest
	j2 := newJournal(0)
	applied2 := logentry.LSN(0)
	kv2 := map[string][]byte{}
	applyTo2 := func(to logentry.LSN) logentry.LSN {
		j2.mu.Lock()
		defer j2.mu.Unlock()
		target := min(to, j2.last)
		for applied2 < target {
			applied2++
			entry, err := logentry.DecodeEntry(applied2, j2.entries[applied2])
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range entry.Mutations {
				switch m := m.(type) {
				case logentry.TablePut:
					kv2[string(m.Key)] = bytes.Clone(m.Value)
				case logentry.TableDelete:
					delete(kv2, string(m.Key))
				case logentry.StreamAppend:
					kv2[string(streamkey.StreamEndKey(m.Stream))] = binary.BigEndian.AppendUint64(nil, uint64(m.Position)+uint64(len(m.Events)))
				}
			}
		}
		return max(applied2, to)
	}
	e2 := &consumerEnv{streamEnv: &streamEnv{j: j2, cs: newChunkStore(j2), clk: clk}, set: newTestSet(), ready: map[ids.ObjectID]int{}}
	e2.a = Start(Config{
		Journal: j2, Clock: clk,
		ReadChunk: func(_ context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
			at := applyTo2(from)
			return valueAt(kv2, key), at, nil
		},
		ReadState:     lazyState(applyTo2, kv2),
		Consumers:     consumersOf(func(context.Context, logentry.LSN) (ConsumerSet, error) { return e2.set, nil }),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	for i := range 5 {
		e2.mustCommit(t, e2.event(1, fmt.Sprintf("early-%d", i), ""))
	}
	e2.changeCatalog(t, newTestSet().add(c2))
	e2.run(t, commitrequest.ConsumerBackfill{Stream: c2.Stream, Consumer: c2.ID})
	if got2 := e2.deliver(t, c2, 10); len(got2) != 5 {
		t.Fatalf("backfill deliveries with lazy State Machine = %d, want 5", len(got2))
	}
	e2.checkConsumer(t, c2)
}

// lazyState returns a reader of the state kv that applies the entries up to
// the LSN that a read asks for with apply, which returns the LSN of the
// state.
func lazyState(apply func(to logentry.LSN) logentry.LSN, kv map[string][]byte) commitrequest.ReadState {
	return func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return lazyRead{kv: kv, at: apply(from)}, nil
	}
}

// lazyRead is a read of the state of lazyState.
type lazyRead struct {
	kv map[string][]byte
	at logentry.LSN
}

func (r lazyRead) LSN() logentry.LSN { return r.at }

func (r lazyRead) Get(key []byte) (opt.Val[[]byte], error) { return valueAt(r.kv, key), nil }

func (r lazyRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	var ks []string
	for k := range r.kv {
		if k >= string(lower) && k < string(upper) {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	out := make([]commitrequest.KeyValue, 0, min(len(ks), limit))
	for _, k := range ks[:min(len(ks), limit)] {
		out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(r.kv[k])})
	}
	return out, nil
}

func (r lazyRead) Close() error { return nil }

// The defect consumer_delivers_while_paused makes a paused Consumer deliver
// the events that wait, and the check of the pause finds it.
func TestDefectConsumerDeliversWhilePaused(t *testing.T) {
	testport.SetDefect("consumer_delivers_while_paused", true)
	t.Cleanup(func() { testport.SetDefect("consumer_delivers_while_paused", false) })
	e, c, _ := pausedConsumer(t)
	if got := e.deliver(t, c, 10); len(got) == 0 {
		t.Fatal("with the defect, the paused consumer delivered nothing, want the event that waits")
	}
}
