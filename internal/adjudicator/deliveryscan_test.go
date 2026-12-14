package adjudicator

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// redrivenInDelivery gives the Consumer c of e one event of the tenant "a"
// that came back from the DLQ while the Stream has it and is in delivery,
// and returns its delivery.
func redrivenInDelivery(t *testing.T, e *consumerEnv, c Consumer) commitrequest.Delivery {
	t.Helper()
	e.mustCommit(t, e.event(1, "a", "e", ""))
	ds := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	e.mustCommit(t, e.redriveOf(t, c, ds...))
	again := e.deliver(t, c, 1)
	if len(again) != 1 || again[0].EventID != ds[0].EventID {
		t.Fatalf("the delivery after the REDRIVE is %+v, want the redriven event", again)
	}
	return again[0]
}

// stateOf returns the record of the event id of the tenant "a" of c, and its
// band.
func (s *consumerState) stateOf(t *testing.T, id [16]byte) (keyspace.ConsumerInflight, keyspace.ConsumerBand) {
	t.Helper()
	part, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	ts := s.tenants[string(part)]
	if ts == nil {
		t.Fatal("the tenant a has no state")
	}
	f, ok := ts.inflight[id]
	if !ok {
		t.Fatalf("the event %x is not in process", id)
	}
	return f, ts.bandOf[id]
}

// A redriven event in delivery that max_age moves out of the Stream keeps
// the deadline of its delivery: its ack_wait still ends it.
func TestARedrivenDeliveryMovedOutOfTheStreamEndsAtItsAckWait(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = (2 * time.Hour).Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	d := redrivenInDelivery(t, e, c)
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	if f, b := e.checkConsumer(t, c).stateOf(t, d.EventID); b != keyspace.BandOutOfStream || !f.Delivering() {
		t.Fatalf("after max_age the event is in the band %d with the state %d, want in delivery out of the Stream", b, f.State)
	}
	if tm := e.a.streams.cons.scheds[c.ID].timers[d.EventID]; tm == nil || tm.band != keyspace.BandOutOfStream {
		t.Fatalf("after max_age the deadline of the delivery is %+v, want one out of the Stream", tm)
	}
	e.clk.add(time.Hour)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, d.EventID); f.State != keyspace.StateRetryWaiting {
		t.Fatalf("after its ack_wait the event has the state %d, want waiting for a redelivery", f.State)
	}
}

// One request that moves a redriven event in delivery out of the Stream and
// then deletes its tenant leaves no deadline of the event: a later
// expiration of the deliveries finds nothing that the state does not hold.
func TestATruncateAfterAMoveOutOfTheStreamLeavesNoDeadline(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = (2 * time.Hour).Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	redrivenInDelivery(t, e, c)
	e.clk.add(time.Hour)
	e.mustCommit(t,
		commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()},
		commitrequest.StreamTruncate{Stream: 1, HasTenant: true, TenantTypeID: testTenantType, Tenant: "a"},
	)
	if n := len(e.a.streams.cons.scheds[c.ID].timers); n != 0 {
		t.Fatalf("after the TRUNCATE the scheduler holds %d deadlines, want none", n)
	}
	e.clk.add(2 * time.Hour)
	if _, err := e.commitOps(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID}); err != nil {
		t.Fatalf("the expiration after the TRUNCATE = %v", err)
	}
	if st := e.checkConsumer(t, c); len(st.tenants) != 0 {
		t.Fatalf("after the TRUNCATE the state has %d tenants, want none", len(st.tenants))
	}
}

// A TRUNCATE of a tenant of a Queue deletes no key among the oldest visible
// events of a Stream: the Queue has none.
func TestATruncateOfAQueueDeletesNoKeyOfTheOldestEvents(t *testing.T) {
	q := testQueue(5, commitrequest.StreamLimits{HasMaxSize: true, MaxSize: 1 << 20})
	e := newConsumerEnv(newTestSet().add(q, "#"))
	e.mustCommit(t, e.queueEvent(q, "a"), e.queueEvent(q, "a"))
	ans := e.mustCommit(t, commitrequest.StreamTruncate{Stream: q.Stream, HasTenant: true, TenantTypeID: testTenantType, Tenant: "a"})
	ages := keyspace.StreamShardAgeSpan(uint64(q.Stream))
	for _, m := range e.j.entry(t, ans.LSN).Mutations {
		if d, ok := m.(logentry.TableDelete); ok && ages.Contains(d.Key) {
			t.Fatalf("the TRUNCATE of the Queue deletes the key %x among the oldest visible events", d.Key)
		}
	}
	e.checkConsumer(t, q)
}

// heldOutOfTheStream gives the tenant "a" of the Consumer c of e, out of the
// Stream, n events that wait for a delivery behind the ordering key "k",
// which an event in delivery holds, and then one event of the free key
// "k2", which it returns.
func heldOutOfTheStream(t *testing.T, e *consumerEnv, c Consumer, n int) commitrequest.StreamEmit {
	t.Helper()
	var ops []commitrequest.StreamOp
	for range n + 1 {
		ops = append(ops, e.event(1, "a", "e", "k"))
	}
	free := e.event(1, "a", "e", "k2")
	e.mustCommit(t, append(ops, free)...)
	var dlq []commitrequest.Delivery
	for range 2 * (n + 2) {
		ds := e.deliver(t, c, n+2)
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		if dlq = append(dlq, ds...); len(dlq) == n+2 {
			break
		}
	}
	if len(dlq) != n+2 {
		t.Fatalf("%d events moved to the DLQ, want %d", len(dlq), n+2)
	}
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	e.mustCommit(t, e.redriveOf(t, c, dlq...))
	first := e.deliver(t, c, 1)
	if len(first) != 1 || first[0].OrderingKey != "k" {
		t.Fatalf("the first delivery after the REDRIVE is %+v, want an event of k", first)
	}
	st := e.checkConsumer(t, c)
	part, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if out := st.tenants[string(part)].stats.OutOfStream; out.PendingCount != uint64(n+1) || out.BlockedKeyCount != 1 {
		t.Fatalf("out of the Stream the counts are %+v, want %d events waiting and k held", out, n+1)
	}
	return free
}

// checkScanCursor fails the test when a cursor of the scheduler of c is
// inside the keys of a tenant after the band in the Stream: a cursor of a
// scan is a key of the band in the Stream.
func checkScanCursor(t *testing.T, e *consumerEnv, c Consumer) {
	t.Helper()
	s := e.a.streams.cons.scheds[c.ID]
	check := func(name string, key []byte) {
		cid, _, rest, err := keyspace.DecodeConsumerStatePrefix(key)
		if err == nil && cid == c.ID && len(rest) > 0 && rest[0] > 0x02 && rest[0] < keyspace.ConsumerTenantEndMark {
			t.Fatalf("the %s %x is not a key of the band in the Stream", name, key)
		}
	}
	check("cursor", s.cursor)
	for _, st := range s.members {
		check("scan cursor", st.skip)
	}
}

// A scan of the events out of the Stream that reaches the keys of a decision
// goes on in the next decision from where it stopped, as a scan in the
// Stream does: the event of a free key behind a long run of held events is
// delivered, in ring mode and when the scheduler walks the tenants. The test
// lowers the keys of a decision.
func TestAScanOutOfTheStreamGoesOnPastTheKeysOfADecision(t *testing.T) {
	for _, walking := range []bool{false, true} {
		t.Run(fmt.Sprintf("walking=%t", walking), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.AckWaitMicros, c.MaxInflightPerTenant, c.MaxInflight = (2 * time.Hour).Microseconds(), 100, 100
			e := newConsumerEnv(newTestSet().add(c, "#"))
			free := heldOutOfTheStream(t, e, c, 10)
			cs := &e.a.streams.cons
			if walking {
				cs.overflowed(cs.scheds[c.ID])
			}
			cs.maxScan = 4
			var got []commitrequest.Delivery
			for range 20 {
				ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10})
				checkScanCursor(t, e, c)
				got = append(got, ans.Deliveries...)
				if !ans.More {
					break
				}
			}
			if len(got) != 1 || got[0].EventID != free.Event.EventID {
				t.Fatalf("the deliveries behind the held run are %+v, want the event of k2", got)
			}
			if s := cs.scheds[c.ID]; s.overflow != walking {
				t.Fatalf("the scheduler walks the tenants: %t, want %t", s.overflow, walking)
			}
			e.checkConsumer(t, c)
		})
	}
}

// nakInReverse makes the n events of the tenant of e wait for a redelivery,
// with the deadline of each event after the deadline of the event after it,
// so that the order of their deadlines is the reverse of the order of their
// places, and returns their event IDs in the order of their places.
func nakInReverse(t *testing.T, e *consumerEnv, c Consumer, tenant string, n int) [][16]byte {
	t.Helper()
	var ops []commitrequest.StreamOp
	for range n {
		ops = append(ops, e.event(1, tenant, "e", ""))
	}
	e.mustCommit(t, ops...)
	ds := e.deliverAll(t, c, 2, n)
	if len(ds) != n {
		t.Fatalf("got %d deliveries, want %d", len(ds), n)
	}
	var naks []commitrequest.StreamOp
	for i, d := range ds {
		op := settleOf(t, c, d, commitrequest.SettleNak, "")
		op.DelayMicros = int64(n-i) * time.Millisecond.Microseconds()
		naks = append(naks, op)
	}
	e.mustCommit(t, naks...)
	e.clk.add(time.Second)
	return emitIDs(ops...)
}

// The due waiting events of one tenant that are more than the keys of a
// decision come back in the order of their places: a decision reads them
// all, and answers More while they wait. The deadlines of the events are in
// the reverse order of their places, so a decision that reads some of them
// takes a later one first. The test lowers the keys of a decision.
func TestManyDueWaitingEventsOfATenantComeBackInTheOrderOfTheirPlaces(t *testing.T) {
	for _, x := range []struct {
		name   string
		tenant string
		op     func(Consumer) commitrequest.ConsumerDeliver
	}{
		{"for one tenant", "a", func(c Consumer) commitrequest.ConsumerDeliver {
			return commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 100, HasTenant: true, TenantTypeID: testTenantType, Tenant: "a"}
		}},
		{"with no tenant", "", func(c Consumer) commitrequest.ConsumerDeliver {
			return commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 100}
		}},
	} {
		t.Run(x.name, func(t *testing.T) {
			const n = 20
			c := testConsumer(10, 1)
			c.AckWaitMicros, c.MaxInflightPerTenant, c.MaxInflight = time.Hour.Microseconds(), 100, 100
			e := newConsumerEnv(newTestSet().add(c, "#"))
			want := nakInReverse(t, e, c, x.tenant, n)
			e.a.streams.cons.maxScan = 8
			var got []commitrequest.Delivery
			for range 4 * n {
				ans := e.mustCommit(t, x.op(c))
				got = append(got, ans.Deliveries...)
				if !ans.More {
					break
				}
			}
			if !slices.Equal(ids(got), want) {
				t.Fatalf("the redeliveries are %x, want %x", ids(got), want)
			}
			e.checkConsumer(t, c)
		})
	}
}

// A tenant with more due waiting events than the keys of a decision, and an
// event of a held ordering key that waits before them, still gets its
// redeliveries: the scan of the events that wait for a delivery reads one
// key past the keys of the decision, so each decision moves on. The test
// lowers the keys of a decision.
func TestDueWaitingEventsPastTheKeysOfADecisionBehindAHeldEventComeBack(t *testing.T) {
	const n = 20
	c := testConsumer(10, 1)
	c.AckWaitMicros, c.MaxInflightPerTenant, c.MaxInflight = time.Hour.Microseconds(), 100, 100
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", "k"), e.event(1, "a", "e", "k"))
	if held := e.deliver(t, c, 2); len(held) != 1 {
		t.Fatalf("the deliveries of k are %+v, want the first event alone", held)
	}
	want := nakInReverse(t, e, c, "a", n)
	// A new scheduler, as a new leader has, scans the held event again.
	e.a.streams.cons.forget(c.ID)
	e.a.streams.cons.maxScan = 8
	var got []commitrequest.Delivery
	for range 4 * n {
		ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 100})
		got = append(got, ans.Deliveries...)
		if !ans.More {
			break
		}
	}
	if !slices.Equal(ids(got), want) {
		t.Fatalf("the redeliveries are %x, want %x", ids(got), want)
	}
	e.checkConsumer(t, c)
}

// A walk over the tenants that reaches the keys of its decision just before
// a tenant with a due waiting event gives the tenant its redelivery in its
// turn: the walk does not pass the tenant without it. The test lowers the
// keys of a decision to one, so that each decision comes to a tenant at
// that limit, and redelivers to it.
func TestAWalkAtTheKeysOfADecisionDoesNotPassADueTenant(t *testing.T) {
	const tenants = 5
	c := testConsumer(10, 1)
	c.AckWaitMicros = time.Hour.Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for i := range tenants {
		ops = append(ops, e.event(1, fmt.Sprintf("t%d", i), "e", ""))
	}
	e.mustCommit(t, ops...)
	ds := e.deliverAll(t, c, 2, tenants)
	if len(ds) != tenants {
		t.Fatalf("got %d deliveries, want %d", len(ds), tenants)
	}
	e.settleAll(t, c, commitrequest.SettleNak, ds...)
	e.clk.add(time.Minute)
	cs := &e.a.streams.cons
	cs.overflowed(cs.scheds[c.ID])
	cs.maxScan = 1
	seen := map[string]bool{}
	for i := range tenants {
		ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10})
		if len(ans.Deliveries) != 1 || seen[ans.Deliveries[0].Tenant] || !ans.More {
			t.Fatalf("the decision %d redelivered %+v with More %t, want the event of the next tenant in turn and more", i, ans.Deliveries, ans.More)
		}
		seen[ans.Deliveries[0].Tenant] = true
	}
	if ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10}); len(ans.Deliveries) != 0 {
		t.Fatalf("after a redelivery to each tenant the walk redelivered %+v, want none", ans.Deliveries)
	}
	e.checkConsumer(t, c)
}

// More tenants with two due waiting events each than one read of the keys
// of the due tenants holds take turns: every tenant gets its first
// redelivery before any tenant gets its second. The keys of the due tenants
// are in the order of their times, which is the same for all of them.
func TestManyTenantsWithTwoDueWaitingEventsTakeTurns(t *testing.T) {
	const tenants = walkWindow + 44
	c := testConsumer(10, 1)
	c.AckWaitMicros = time.Hour.Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	var ops []commitrequest.StreamOp
	for i := range tenants {
		for range 2 {
			ops = append(ops, e.event(1, fmt.Sprintf("t%04d", i), "e", ""))
		}
	}
	e.commitMany(t, ops)
	ds := e.deliverAll(t, c, 4, commitrequest.MaxDeliveredEvents)
	if len(ds) != 2*tenants {
		t.Fatalf("delivered %d events, want %d", len(ds), 2*tenants)
	}
	var naks []commitrequest.StreamOp
	for _, d := range ds {
		op := settleOf(t, c, d, commitrequest.SettleNak, "")
		op.DelayMicros = time.Second.Microseconds()
		naks = append(naks, op)
	}
	e.commitMany(t, naks)
	e.clk.add(time.Second)
	counts := map[string]int{}
	total := 0
	for range 200 {
		ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 50})
		for _, d := range ans.Deliveries {
			if counts[d.Tenant]++; counts[d.Tenant] == 2 && len(counts) < tenants {
				t.Fatalf("the tenant %s got its second redelivery while %d tenants have had none", d.Tenant, tenants-len(counts))
			}
			total++
		}
		if !ans.More {
			break
		}
	}
	if total != 2*tenants {
		t.Fatalf("redelivered %d events, want %d", total, 2*tenants)
	}
	e.checkConsumer(t, c)
}

// redrivenAfterASeek gives the tenant "a" of the Consumer c of e the events
// keyed, which leave the Stream in its DLQ, and then the events rest, which
// its deliveries settle. A SEEK TO EARLIEST of the tenant gives the events
// of rest in later entries, and a REDRIVE after it moves the events keyed
// back, out of the Stream, at places after every event that the SEEK gives.
// It returns the deliveries of the events keyed.
func redrivenAfterASeek(t *testing.T, e *consumerEnv, c Consumer, keyed, rest []commitrequest.StreamOp) []commitrequest.Delivery {
	t.Helper()
	e.mustCommit(t, keyed...)
	var dlq []commitrequest.Delivery
	for range 2 * len(keyed) {
		ds := e.deliver(t, c, len(keyed))
		e.settleAll(t, c, commitrequest.SettleTerm, ds...)
		if dlq = append(dlq, ds...); len(dlq) == len(keyed) {
			break
		}
	}
	if !slices.Equal(ids(dlq), emitIDs(keyed...)) {
		t.Fatalf("%d events moved to the DLQ, want the %d events keyed in order", len(dlq), len(keyed))
	}
	e.clk.add(time.Hour)
	e.commitMany(t, rest)
	if ds := e.deliverAll(t, c, 4, commitrequest.MaxDeliveredEvents); len(ds) != len(rest) {
		t.Fatalf("got %d deliveries, want %d", len(ds), len(rest))
	} else {
		e.settleAll(t, c, commitrequest.SettleAck, ds...)
	}
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekEarliest, 0, 0))
	if st := e.checkConsumer(t, c); len(st.seeking) != 1 {
		t.Fatal("the SEEK gave every event in its entry, and the test needs a backfill")
	}
	return dlq
}

// While the SEEK of a tenant gives events in later entries, an event that a
// REDRIVE after the SEEK moves back out of the Stream waits for them, as an
// event that becomes visible after the SEEK does: the tenant delivers in the
// order of the places across both bands, and the redriven event does not
// make the scan pass the newer event. A decision after the deliveries of the
// SEEK settle finds nothing to deliver before the end of the backfill. A
// last step of the backfill that gives no event, because the filter of the
// Consumer no longer matches the rest of the events, ends the backfill, and
// the tenant delivers the newer event and then the redriven one, in ring
// mode and when the scheduler walks the tenants.
func TestARedriveOutOfTheStreamWaitsForTheBackfillOfASeek(t *testing.T) {
	for _, walking := range []bool{false, true} {
		t.Run(fmt.Sprintf("walking=%t", walking), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
			c.AckWaitMicros = (2 * time.Hour).Microseconds()
			e := newConsumerEnv(newTestSet().add(c, "#"))
			var rest []commitrequest.StreamOp
			for i := range commitrequest.MaxSeekEvents + 5 {
				typ := "e"
				if i >= commitrequest.MaxSeekEvents {
					typ = "x"
				}
				rest = append(rest, e.event(1, "a", typ, ""))
			}
			dlq := redrivenAfterASeek(t, e, c, []commitrequest.StreamOp{e.event(1, "a", "e", "")}, rest)
			set := newTestSet().add(c, "e")
			set.catalog = e.set.catalog
			e.changeCatalog(t, set)
			e.clk.add(time.Second)
			newer := e.event(1, "a", "e", "")
			e.mustCommit(t, newer)
			e.clk.add(time.Second)
			e.mustCommit(t, e.redriveOf(t, c, dlq...))
			if walking {
				cs := &e.a.streams.cons
				cs.overflowed(cs.scheds[c.ID])
			}
			first := e.deliverAll(t, c, commitrequest.MaxSeekEvents+2, commitrequest.MaxDeliveredEvents)
			if want := emitIDs(rest[:commitrequest.MaxSeekEvents]...); !slices.Equal(ids(first), want) {
				t.Fatalf("before the end of the backfill the tenant gave %x, want the %d events of the entry of the SEEK", ids(first), len(want))
			}
			e.settleAll(t, c, commitrequest.SettleAck, first...)
			if ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10}); len(ans.Deliveries) != 0 || ans.More {
				t.Fatalf("at the place of the backfill the tenant gave %+v with More %t, want nothing and no more", ans.Deliveries, ans.More)
			}
			e.backfillAll(t, c)
			if st := e.checkConsumer(t, c); len(st.seeking) != 0 {
				t.Fatal("the backfill of the SEEK did not end")
			}
			got := e.deliverAll(t, c, 4, commitrequest.MaxDeliveredEvents)
			if want := [][16]byte{newer.Event.EventID, dlq[0].EventID}; !slices.Equal(ids(got), want) {
				t.Fatalf("after the end of the backfill the tenant gave %x, want the newer event and then the redriven one %x", ids(got), want)
			}
			e.checkConsumer(t, c)
		})
	}
}

// While the SEEK of a tenant gives events in later entries, more events out
// of the Stream after the cursor of its backfill than the keys of a
// decision, behind an ordering key that an event in delivery holds, do not
// keep the decisions busy: the tenant delivers the events of the SEEK, and
// then the decisions end with no more work, in ring mode and when the
// scheduler walks the tenants. The test lowers the keys of a decision.
func TestHeldEventsOutOfTheStreamAfterASeekDoNotKeepTheDecisionsBusy(t *testing.T) {
	for _, walking := range []bool{false, true} {
		t.Run(fmt.Sprintf("walking=%t", walking), func(t *testing.T) {
			c := testConsumer(10, 1)
			c.MaxInflightPerTenant, c.MaxInflight = 5000, 5000
			c.AckWaitMicros = (2 * time.Hour).Microseconds()
			e := newConsumerEnv(newTestSet().add(c, "#"))
			var keyed []commitrequest.StreamOp
			for range 10 {
				keyed = append(keyed, e.event(1, "a", "e", "k"))
			}
			rest := []commitrequest.StreamOp{e.event(1, "a", "e", "k")}
			for range commitrequest.MaxSeekEvents + 10 {
				rest = append(rest, e.event(1, "a", "e", ""))
			}
			dlq := redrivenAfterASeek(t, e, c, keyed, rest)
			e.clk.add(time.Second)
			e.mustCommit(t, e.redriveOf(t, c, dlq...))
			cs := &e.a.streams.cons
			if walking {
				cs.overflowed(cs.scheds[c.ID])
			}
			cs.maxScan = 4
			var got []commitrequest.Delivery
			more := true
			for range 4 * commitrequest.MaxSeekEvents {
				ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10})
				got = append(got, ans.Deliveries...)
				if more = ans.More; !more {
					break
				}
			}
			if more {
				t.Fatalf("the decisions still have more work after %d deliveries", len(got))
			}
			if want := emitIDs(rest[:commitrequest.MaxSeekEvents]...); !slices.Equal(ids(got), want) {
				t.Fatalf("before the end of the backfill the tenant gave %x, want the %d events of the entry of the SEEK", ids(got), len(want))
			}
			e.checkConsumer(t, c)
		})
	}
}

// An event out of the Stream that waits behind an ordering key, which an
// event in process in the Stream holds, is delivered after a SEEK TO LATEST
// of its tenant: the SEEK forgets the event in process and frees the key,
// and the scan of the tenant goes back to the event that it passed while
// the key was held. A walk over the tenants keeps no such scan, so the test
// runs in ring mode.
func TestASeekThatFreesAKeyDeliversTheHeldEventOutOfTheStream(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = (2 * time.Hour).Microseconds()
	e := newConsumerEnv(newTestSet().add(c, "#"))
	e.mustCommit(t, e.event(1, "a", "e", "k"))
	dlq := e.deliver(t, c, 1)
	e.settleAll(t, c, commitrequest.SettleTerm, dlq...)
	e.clk.add(time.Hour)
	e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: time.Minute.Microseconds()})
	e.mustCommit(t, e.event(1, "a", "e", "k"))
	if held := e.deliver(t, c, 1); len(held) != 1 || held[0].OrderingKey != "k" {
		t.Fatalf("the delivery in the Stream is %+v, want an event of k", held)
	}
	e.mustCommit(t, e.redriveOf(t, c, dlq...))
	if ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10}); len(ans.Deliveries) != 0 {
		t.Fatalf("while k is held the tenant gave %+v, want nothing", ans.Deliveries)
	}
	part, err := keyspace.EncodeStreamTenantPart(keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	if out := e.checkConsumer(t, c).tenants[string(part)].stats.OutOfStream; out.PendingCount != 1 {
		t.Fatalf("out of the Stream the counts are %+v, want one event waiting behind k", out)
	}
	e.mustCommit(t, seekOf(c, "a", commitrequest.SeekLatest, 0, 0))
	ans := e.mustCommit(t, commitrequest.ConsumerDeliver{Stream: 1, Consumer: c.ID, Max: 10})
	if len(ans.Deliveries) != 1 || ans.Deliveries[0].EventID != dlq[0].EventID {
		t.Fatalf("after the SEEK the tenant gave %+v, want the redriven event", ans.Deliveries)
	}
	e.checkConsumer(t, c)
}
