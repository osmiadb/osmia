package adjudicator

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func testOrderedConsumer(id ids.ObjectID, stream logentry.StreamID) Consumer {
	return Consumer{
		ID:                  id,
		Stream:              stream,
		Start:               ConsumerStartEarliest,
		AckWaitMicros:       ids.DurationMicrosOf(30 * time.Second),
		MaxDeliver:          5,
		RetryDelayMinMicros: ids.DurationMicrosOf(time.Second),
		RetryDelayMaxMicros: ids.DurationMicrosOf(10 * time.Second),
	}
}

// Event 1 of an ordering key is due at 10:00 and event 2 at 09:00 while the
// server is stopped from 08:00 to 11:00. Both become visible in one entry, so
// the place must keep _visible_at and the worker receives event 2 then 1.
func TestScheduledPromotionOrdersByVisibleAtWithinOneStamp(t *testing.T) {
	const (
		streamID   = logentry.StreamID(101)
		consumerID = ids.ObjectID(201)
	)
	c := testOrderedConsumer(consumerID, streamID)
	e := newConsumerEnv(newTestSet().add(c))
	e.backfillAll(t, c)
	// e.clk starts at t0 (treat as 08:00).
	t09 := t0.Add(time.Hour)
	t10 := t0.Add(2 * time.Hour)

	ev1 := e.event(streamID, "", "order-k")
	ev1.Event.EventID = emitID(1)
	ev1.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicrosOf(t10)}
	ev2 := e.event(streamID, "", "order-k")
	ev2.Event.EventID = emitID(2)
	ev2.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicrosOf(t09)}
	e.mustCommit(t, ev1, ev2)

	// Server stops from 08:00 until 11:00; both events become visible together.
	e.clk.add(3 * time.Hour)
	ds := e.deliver(t, c, 2)
	if len(ds) != 1 {
		t.Fatalf("first delivery returned %d events, want 1 (same ordering key)", len(ds))
	}
	if ds[0].EventID != emitID(2) {
		t.Fatalf("first delivered event ID = %x, want %x (due 09:00 before 10:00)", ds[0].EventID, emitID(2))
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("ack ev2: %v", err)
	}
	ds2 := e.deliver(t, c, 2)
	if len(ds2) != 1 {
		t.Fatalf("second delivery returned %d events, want 1", len(ds2))
	}
	if ds2[0].EventID != emitID(1) {
		t.Fatalf("second delivered event ID = %x, want %x", ds2[0].EventID, emitID(1))
	}
}

// While W stands still, two commits on one shard get strictly growing stamps
// in WAL order.
func TestCommitsOnStandingClockHaveStrictlyGrowingStamps(t *testing.T) {
	e := newStreamEnv(0)
	k1, k2 := []byte("a"), []byte("b")
	ans1, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, Writes: []commitrequest.Range{commitrequest.Point(k1)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: k1, Value: []byte("1")}},
	})
	if err != nil || ans1.Kind != Committed {
		t.Fatalf("commit 1 = (%+v, %v)", ans1, err)
	}
	e.a.Release(ans1.Ticket)
	ans2, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, Writes: []commitrequest.Range{commitrequest.Point(k2)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: k2, Value: []byte("2")}},
	})
	if err != nil || ans2.Kind != Committed {
		t.Fatalf("commit 2 = (%+v, %v)", ans2, err)
	}
	e.a.Release(ans2.Ticket)
	ent1 := e.j.entry(t, ans1.LSN)
	ent2 := e.j.entry(t, ans2.LSN)
	if ans1.LSN >= ans2.LSN || ent1.LeaderTime >= ent2.LeaderTime {
		t.Fatalf("WAL order/stamps not strictly growing: (LSN %d, %d) then (LSN %d, %d)", ans1.LSN, ent1.LeaderTime, ans2.LSN, ent2.LeaderTime)
	}
}

// Reading Now() moves last up to W without taking a stamp, so after W steps
// backward by 1 second, the next commit still receives a stamp after Now().
func TestNowMovesLastStampBeforeBackwardClockCommit(t *testing.T) {
	e := newStreamEnv(0)
	nowRead := e.a.clock.StampNow()
	e.clk.add(-time.Second)
	k := []byte("after-now")
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, Writes: []commitrequest.Range{commitrequest.Point(k)},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: k, Value: []byte("v")}},
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("commit after backward step = (%+v, %v)", ans, err)
	}
	e.a.Release(ans.Ticket)
	if ans.CommitStamp <= nowRead {
		t.Fatalf("commit stamp %d <= prior Now() %d after backward clock step", ans.CommitStamp, nowRead)
	}
}

// SEEK CONSUMER TO EARLIEST / TO TIMESTAMP (past and +10s future) and START AT
// TIMESTAMP (past and +10s future) deliver each qualifying event exactly once
// while new events become visible during backfill, and never deliver events
// whose _visible_at is before a future T.
func TestSeekAndStartAtTimestampDuringBackfill(t *testing.T) {
	const streamID = logentry.StreamID(102)
	idByName := map[string][16]byte{}
	nameByID := map[[16]byte]string{}
	var nextID uint64
	emit := func(e *consumerEnv, name string) ids.EpochMicros {
		t.Helper()
		nextID++
		id := emitID(nextID)
		idByName[name] = id
		nameByID[id] = name
		ev := e.event(streamID, "", "")
		ev.Event.EventID = id
		ans := e.mustCommit(t, ev)
		return ans.CommitStamp.EpochMicros()
	}
	drainAll := func(t *testing.T, e *consumerEnv, c Consumer) []string {
		t.Helper()
		var got []string
		for range 16 {
			ds := e.deliver(t, c, 20)
			if len(ds) == 0 {
				break
			}
			for _, d := range ds {
				got = append(got, nameByID[d.EventID])
				if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
					t.Fatalf("ack %s: %v", nameByID[d.EventID], err)
				}
			}
		}
		return got
	}

	t.Run("seek_earliest_and_timestamp", func(t *testing.T) {
		c := testOrderedConsumer(202, streamID)
		c.Start = ConsumerStartLatest
		e := newConsumerEnv(newTestSet().add(c))
		t1 := emit(e, "e1")
		e.clk.add(2 * time.Second)
		t2 := emit(e, "e2")
		e.clk.add(2 * time.Second)
		t3 := emit(e, "e3")
		e.backfillAll(t, c)

		// SEEK TO EARLIEST while e4 becomes visible during backfill.
		e.mustCommit(t, commitrequest.ConsumerSeek{Stream: streamID, Consumer: c.ID, To: commitrequest.SeekEarliest})
		emit(e, "e4")
		e.backfillAll(t, c)
		got := drainAll(t, e, c)
		if !slices.Equal(got, []string{"e1", "e2", "e3", "e4"}) {
			t.Fatalf("seek earliest got %v, want [e1 e2 e3 e4]", got)
		}

		// SEEK TO TIMESTAMP (past T = t2) while e5 becomes visible during backfill.
		e.mustCommit(t, commitrequest.ConsumerSeek{Stream: streamID, Consumer: c.ID, To: commitrequest.SeekTime, TimeMicros: t2})
		checkSeekFloor := func(label string, want consumerkey.ConsumerSeekFloor) {
			t.Helper()
			key, err := consumerkey.ConsumerTenantStatsKey(c.ID, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			e.cs.mu.Lock()
			e.cs.applyLocked()
			val, found := e.cs.chunks[string(key)]
			e.cs.mu.Unlock()
			if !found {
				t.Fatalf("%s: stats key missing", label)
			}
			st, err := consumerkey.DecodeConsumerTenantStats(val)
			if err != nil {
				t.Fatalf("%s: decode stats: %v", label, err)
			}
			if st.SeekFloor != want {
				t.Fatalf("%s: SeekFloor = %d, want %d", label, st.SeekFloor, want)
			}
		}
		checkSeekFloor("past T", consumerkey.SeekFloorTimePast)
		emit(e, "e5")
		e.backfillAll(t, c)
		got = drainAll(t, e, c)
		if !slices.Equal(got, []string{"e2", "e3", "e4", "e5"}) {
			t.Fatalf("seek past timestamp (t1=%d t2=%d t3=%d) got %v, want [e2 e3 e4 e5]", t1, t2, t3, got)
		}

		// Exact boundary T == commit saves SeekFloorTimePast.
		exactT := e.a.clock.peekDate()
		e.mustCommit(t, commitrequest.ConsumerSeek{Stream: streamID, Consumer: c.ID, To: commitrequest.SeekTime, TimeMicros: exactT})
		checkSeekFloor("exact T == commit", consumerkey.SeekFloorTimePast)

		// SEEK TO TIMESTAMP (future T = now + 10s): events before T are excluded;
		// events at or after T are delivered once.
		futureT := e.a.clock.Now().Add(ids.DurationMicrosOf(10 * time.Second))
		e.mustCommit(t, commitrequest.ConsumerSeek{Stream: streamID, Consumer: c.ID, To: commitrequest.SeekTime, TimeMicros: futureT})
		checkSeekFloor("future T", consumerkey.SeekFloorTime)
		e.clk.add(5 * time.Second)
		emit(e, "before-T")
		e.clk.add(6 * time.Second)
		emit(e, "after-T")
		e.backfillAll(t, c)
		got = drainAll(t, e, c)
		if !slices.Equal(got, []string{"after-T"}) {
			t.Fatalf("seek future timestamp got %v, want [after-T]", got)
		}
	})

	t.Run("start_at_timestamp_past_and_future", func(t *testing.T) {
		e := newConsumerEnv(newTestSet())
		emit(e, "p1")
		e.clk.add(2 * time.Second)
		tPast := emit(e, "p2")
		e.clk.add(2 * time.Second)
		nowAtCreate := e.a.clock.Now()
		tFuture := nowAtCreate.Add(ids.DurationMicrosOf(10 * time.Second))

		cPast := testOrderedConsumer(203, streamID)
		cPast.Start = ConsumerStartTime
		cPast.StartAtMicros = tPast
		cPast.StartTakesLater = true

		cFuture := testOrderedConsumer(204, streamID)
		cFuture.Start = ConsumerStartTime
		cFuture.StartAtMicros = tFuture
		cFuture.StartTakesLater = false

		e.changeCatalog(t, e.set.add(cPast).add(cFuture))
		// Emit during backfill window (before tFuture and after tFuture).
		emit(e, "during-before-future")
		e.backfillAll(t, cPast)
		e.backfillAll(t, cFuture)
		e.clk.add(12 * time.Second)
		emit(e, "after-future")
		e.backfillAll(t, cPast)
		e.backfillAll(t, cFuture)

		if got := drainAll(t, e, cPast); !slices.Equal(got, []string{"p2", "during-before-future", "after-future"}) {
			t.Fatalf("START AT past got %v, want [p2 during-before-future after-future]", got)
		}
		if got := drainAll(t, e, cFuture); !slices.Equal(got, []string{"after-future"}) {
			t.Fatalf("START AT future got %v, want [after-future]", got)
		}
	})
}

// Two REDRIVE ops in one transaction while other events wait place the
// redriven events after the waiters, in their redrive order, without colliding
// on (stamp, EnqueueSeq).
func TestDoubleRedriveInOneTxPreservesOrderAfterWaiters(t *testing.T) {
	const streamID = logentry.StreamID(103)
	c := testOrderedConsumer(205, streamID)
	e := newConsumerEnv(newTestSet().add(c))
	nameByID := map[[16]byte]string{}
	var nextID uint64
	emitPayload := func(p string) {
		nextID++
		id := emitID(nextID)
		nameByID[id] = p
		ev := e.event(streamID, "", "")
		ev.Event.EventID = id
		e.mustCommit(t, ev)
	}
	emitPayload("d1")
	emitPayload("d2")
	emitPayload("w1")
	emitPayload("w2")
	e.backfillAll(t, c)

	ds := e.deliver(t, c, 2)
	if len(ds) != 2 {
		t.Fatalf("expected 2 initial deliveries, got %d", len(ds))
	}
	e.settleAll(t, c, commitrequest.SettleTerm, ds...)
	dlq := e.dlqItems(t, c, ds...)

	// Double REDRIVE in one transaction: two separate ConsumerRedrive ops.
	e.mustCommit(t,
		commitrequest.ConsumerRedrive{Stream: streamID, Consumer: c.ID, Items: dlq[:1]},
		commitrequest.ConsumerRedrive{Stream: streamID, Consumer: c.ID, Items: dlq[1:2]},
	)

	got := make([]string, 0, 4)
	for _, d := range e.deliverAll(t, c, 4, 4) {
		got = append(got, nameByID[d.EventID])
	}
	want := []string{"w1", "w2", "d1", "d2"}
	if !slices.Equal(got, want) {
		t.Fatalf("delivery order after double redrive = %v, want %v", got, want)
	}
}

// When W steps back by 1 hour between EMIT ASYNC INTO send and delivery,
// T1 < T3 < T4 still holds, the payload is found under the stamp hour, and a
// second delivery is reported as a duplicate rather than storing twice.
func TestEmitAsyncClockBackOneHourKeepsHourAndDedups(t *testing.T) {
	sender := newOutboxEnv("s", 0)
	receiver := newOutboxEnv("r", 0)
	lim := commitrequest.StreamLimits{}
	g := outboxkey.OutboxGroup{Src: acme, Dst: beta, Target: 500}

	t1Ans := sender.must(t, acme, time.Time{}, sender.emitTo(beta, 500, 16))
	t1 := t1Ans.CommitStamp

	// Step W back by 1 hour on both sender and receiver between send and delivery.
	sender.clk.add(-time.Hour)
	receiver.clk.add(-time.Hour)

	deliv := deliverOf(t, sender, g, 1, lim)
	if len(deliv.Events) != 1 {
		t.Fatalf("deliverOf returned %d events, want 1", len(deliv.Events))
	}
	t3Ans := receiver.must(t, keyspace.NoTenant(), floorOf(deliv), deliv)
	t3 := t3Ans.CommitStamp
	if len(t3Ans.OutboxDeliver) != 1 || t3Ans.OutboxDeliver[0].Kind != commitrequest.OutboxStored {
		t.Fatalf("first delivery result = %+v, want OutboxStored", t3Ans.OutboxDeliver)
	}

	// Second delivery of the same event is a duplicate.
	dupAns := receiver.must(t, keyspace.NoTenant(), floorOf(deliv), deliv)
	if len(dupAns.OutboxDeliver) != 1 || dupAns.OutboxDeliver[0].Kind != commitrequest.OutboxDuplicate {
		t.Fatalf("second delivery result = %+v, want OutboxDuplicate", dupAns.OutboxDeliver)
	}

	ack := ackOf(deliv, t3Ans)
	t4Ans := sender.must(t, keyspace.NoTenant(), t3.Time(), ack)
	t4 := t4Ans.CommitStamp
	if t1 >= t3 || t3 >= t4 {
		t.Fatalf("EMIT ASYNC timestamps not strictly ordered: T1=%d T3=%d T4=%d", t1, t3, t4)
	}
}

// Entries right before and right after ReserveClosedTime within a single OS
// clock microsecond never fall at or before the closed stamp.
func TestReserveClosedTimeSeparatesEntriesWithinOneMicrosecond(t *testing.T) {
	clk := &streamClock{now: t0}
	lc := NewLeaderClock(clk, opt.None[ids.Stamp]())
	before, _ := lc.Next(opt.None[ids.Stamp]())
	closed := lc.ReserveClosedTime()
	nowAfter := lc.StampNow()
	closed2 := lc.ReserveClosedTime()
	after, _ := lc.Next(opt.None[ids.Stamp]())
	if before > closed {
		t.Fatalf("entry before cut (%d) > closed (%d)", before, closed)
	}
	if nowAfter <= closed {
		t.Fatalf("Now() after ReserveClosedTime = %d, want > %d", nowAfter, closed)
	}
	if closed2 <= closed {
		t.Fatalf("second ReserveClosedTime = %d, want > %d", closed2, closed)
	}
	if after <= closed2 {
		t.Fatalf("entry after cut = %d, want > %d", after, closed2)
	}
}

// While W stands still, each counter entry (flush, SaveNumbers, runBatch)
// takes its own strictly greater stamp between two commits.
func TestCounterEntriesTakeStrictlyGrowingStamps(t *testing.T) {
	j := newJournal(0)
	as := &appliedState{j: j, kv: map[string][]byte{}}
	clk := &streamClock{now: t0}
	a := Start(Config{
		Journal:         j,
		Clock:           clk,
		MaxHeldCounters: 1,
		FlushCounters:   1,
		ReadChunk:       as.readChunk(t),
		DeletableUpTo:   func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	s := &state{values: map[string]uint64{}}
	put := func(k string) ids.Stamp {
		t.Helper()
		key := []byte(k)
		ans, err := a.Commit(t.Context(), Request{
			Snapshot: j.last, Writes: []commitrequest.Range{commitrequest.Point(key)},
			Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}},
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("commit %s = (%+v, %v)", k, ans, err)
		}
		a.Release(ans.Ticket)
		return ans.CommitStamp
	}

	// Commit 1.
	put("c1")
	// flush: taking k2 with MaxHeldCounters=1 flushes k1.
	n1 := take(t, a, s, "k1", 100)
	take(t, a, s, "k2", 100)
	// SaveNumbers: persists reservation for k1 (or k2).
	if err := a.SaveNumbers(t.Context(), []commitrequest.Save{{Mark: counterMark("k2"), Number: n1}}); err != nil {
		t.Fatalf("SaveNumbers: %v", err)
	}
	// runBatch: TakeNumbersIfMatch referencing 2 distinct counters > MaxHeldCounters=1.
	out, err := a.TakeNumbersIfMatch(t.Context(), []commitrequest.CounterTake{
		{Mark: counterMark("b1"), Limit: 100, Floor: 0, Want: 1},
		{Mark: counterMark("b2"), Limit: 100, Floor: 0, Want: 1},
	}, fresh, func(k []byte) commitrequest.ReadCounter { return s.read(string(k)) })
	if err != nil {
		t.Fatalf("TakeNumbersIfMatch: %v", err)
	}
	if _, ok := out.(commitrequest.CounterTakesMatched); !ok {
		t.Fatalf("TakeNumbersIfMatch outcome = %T, want CounterTakesMatched", out)
	}
	// Commit 2.
	put("c2")

	if j.last < 5 {
		t.Fatalf("expected at least 5 WAL entries (commit1, flush, SaveNumbers, runBatch, commit2), got %d", j.last)
	}
	var prev opt.Val[ids.Stamp]
	for lsn := logentry.LSN(1); lsn <= j.last; lsn++ {
		ent := j.entry(t, lsn)
		if p, ok := prev.Get(); ok && ent.LeaderTime <= p {
			t.Fatalf("LSN %d stamp %d <= previous stamp %d", lsn, ent.LeaderTime, p)
		}
		prev = opt.Some(ent.LeaderTime)
	}
}

// A Now() of another caller while a decision prepares its entry, on a clock
// that advances at each read, does not make the commit retry.
func TestNextDuringPrepareDoesNotLivelock(t *testing.T) {
	const (
		streamID = logentry.StreamID(104)
		// maxRetries stops the Now() calls, so that a decision that retries
		// because of them ends and fails the test.
		maxRetries = 8
	)
	e := newConsumerEnv(newTestSet())
	// Warm the stream cache so the measured commits only exercise stamp taking.
	warm := e.event(streamID, "", "")
	warm.Event.EventID = emitID(999)
	e.mustCommit(t, warm)
	retries, reads := 0, 0
	e.a.afterRetry = func(context.Context) { retries++ }
	e.clk.tick = time.Microsecond
	e.set.onStream = func() {
		if retries < maxRetries {
			reads++
			e.a.clock.Now()
		}
	}
	defer func() {
		e.a.afterRetry = nil
		e.set.onStream = nil
	}()
	for i := range 8 {
		ev := e.event(streamID, "", "")
		ev.Event.EventID = emitID(uint64(1000 + i))
		e.mustCommit(t, ev)
	}
	if reads == 0 {
		t.Fatal("no Now() ran while a decision prepared its entry")
	}
	if retries != 0 {
		t.Fatalf("commits retried %d times under concurrent Now(), want 0", retries)
	}
}

// When promoting stream B advances the wall-clock date past the date at
// which stream A (earlier in sorted order) was checked, decide re-checks and
// promotes stream A's newly due event before running StreamCancel, so
// StreamCancel fails with RECEIPT_INVALID.
func TestPromoteDueRechecksWhenDecideStampAdvances(t *testing.T) {
	const (
		streamA = logentry.StreamID(105)
		streamB = logentry.StreamID(106)
	)
	e := newConsumerEnv(newTestSet())
	// Warm both streams' caches, including stream B's schedByTime window via
	// an earlier promoted event, so promoteDue promotes stream B at dueB
	// without a cache-miss retry advancing past dueA.
	for i, sid := range []logentry.StreamID{streamA, streamB} {
		w := e.event(sid, "", "")
		w.Event.EventID = emitID(uint64(100 + i))
		e.mustCommit(t, w)
	}
	warmB := e.event(streamB, "", "")
	warmB.Event.EventID = emitID(102)
	warmBAt := e.a.clock.peekDate().Add(5)
	warmB.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: warmBAt, Token: 76}
	e.mustCommit(t, warmB)
	e.clk.set(warmBAt.Time())
	e.mustCommit(t, commitrequest.StreamPromote{Stream: streamB})

	base := e.a.clock.peekDate().Add(10)
	dueB := base
	dueA := base.Add(1)

	evA := e.event(streamA, "", "")
	evA.Event.EventID = emitID(42)
	evA.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: dueA, Token: 77}
	e.mustCommit(t, evA)

	evB := e.event(streamB, "", "")
	evB.Event.EventID = emitID(43)
	evB.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: dueB, Token: 78}
	emitBAns := e.mustCommit(t, evB)

	// Set wall clock to dueB and advance it by 1us after the first Next read
	// (when stream B promotes), so stream A (checked earlier at dueB) is
	// re-checked and promoted at dueA before StreamCancel runs.
	e.clk.set(base.Time())
	e.clk.tick = time.Microsecond
	defer func() { e.clk.tick = 0 }()
	target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, dberr.Qualified(testTargetIdent("public"), testTargetIdent("s")))
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.commitOps(t,
		commitrequest.StreamCancel{
			Stream:  streamA,
			Tenant:  keyspace.NoTenant(),
			EventID: evA.Event.EventID,
			Token:   evA.Schedule.Token,
			Target:  target,
		},
		e.event(streamB, "", ""),
	)
	if err == nil {
		t.Fatal("StreamCancel succeeded on an event due at EntryDate; expected RECEIPT_INVALID after promotion")
	}
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok || de.Reason() != reasons.ReceiptInvalid {
		t.Fatalf("StreamCancel err = %v, want RECEIPT_INVALID", err)
	}
	if e.j.last != emitBAns.LSN+2 {
		t.Fatalf("expected two promotion entries (stream B then stream A): j.last=%d emitBLSN=%d", e.j.last, emitBAns.LSN)
	}
	if got := e.j.entry(t, emitBAns.LSN+1).EntryDate(); got < dueB {
		t.Fatalf("stream B promotion date = %d, want >= %d", got, dueB)
	}
	if got := e.j.entry(t, emitBAns.LSN+2).EntryDate(); got < dueA {
		t.Fatalf("stream A promotion date = %d, want >= %d", got, dueA)
	}
}
