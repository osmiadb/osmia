package adjudicator

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestEntryDateOnlyWhenDifferentFromStamp(t *testing.T) {
	e := newStreamEnv(0)
	put := func(k string) Answer {
		t.Helper()
		key := []byte(k)
		ans, err := e.a.Commit(t.Context(), Request{
			Snapshot:  e.j.last,
			Writes:    []commitrequest.Range{commitrequest.Point(key)},
			Mutations: []logentry.Mutation{logentry.TablePut{Key: key, Value: []byte("v")}},
		})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("commit %s = (%+v, %v)", k, ans, err)
		}
		e.a.Release(ans.Ticket)
		return ans
	}
	a1 := put("a1")
	e1 := e.j.entry(t, a1.LSN)
	if e1.Date.IsSome() {
		t.Fatalf("first entry carries Date %v when stamp == date", e1.Date)
	}
	// Step W back 3s: commit time follows W, entry stores Date, stamp grows.
	back := e.clk.WallNow().Time().Add(-3 * time.Second)
	e.clk.set(back)
	a2 := put("a2")
	e2 := e.j.entry(t, a2.LSN)
	if !a2.CommitTime.Equal(back) {
		t.Fatalf("second CommitTime = %s, want %s", a2.CommitTime, back)
	}
	if a2.CommitStamp <= a1.CommitStamp {
		t.Fatalf("second CommitStamp %d <= first %d", a2.CommitStamp, a1.CommitStamp)
	}
	if got, ok := e2.Date.Get(); !ok || got != ids.EpochMicrosOf(back) {
		t.Fatalf("second entry Date = (%v, %t), want Some(%d)", got, ok, ids.EpochMicrosOf(back))
	}
	if e2.EntryDate() != ids.EpochMicrosOf(back) {
		t.Fatalf("second entry EntryDate() = %d, want %d", e2.EntryDate(), ids.EpochMicrosOf(back))
	}
	// Once W moves past the stamp again, Date is omitted.
	ahead := a2.CommitStamp.Time().Add(time.Second)
	e.clk.set(ahead)
	a3 := put("a3")
	e3 := e.j.entry(t, a3.LSN)
	if e3.Date.IsSome() {
		t.Fatalf("third entry after W passed stamp carries Date %v, want None", e3.Date)
	}
	if !a3.CommitTime.Equal(ahead) {
		t.Fatalf("third CommitTime = %s, want %s", a3.CommitTime, ahead)
	}
}

func TestStreamDropOldestAndMaxAgeUseDate(t *testing.T) {
	day0 := time.Date(2026, time.December, 1, 8, 40, 0, 0, time.UTC)
	t.Run("drop_oldest_and_ordering_key", func(t *testing.T) {
		c := testConsumer(201, 1)
		c.Start = ConsumerStartEarliest
		e := newConsumerEnv(newTestSet().add(c))
		e.clk.set(day0.Add(20 * 24 * time.Hour))
		lim := commitrequest.StreamLimits{MaxSize: opt.Some[uint64](160), DropOldest: true}
		w1 := e.event(1, "a", "k1")
		w1.Limits = lim
		ans1 := e.mustCommit(t, w1)
		e.clk.set(day0.Add(time.Minute))
		w2 := e.event(1, "a", "k1")
		w2.Limits = lim
		ans2 := e.mustCommit(t, w2)
		// Emit a 3rd event to force DROP_OLDEST: w1 (visible first) is dropped.
		e.clk.set(day0.Add(2 * time.Minute))
		w3 := e.event(1, "a", "k1")
		w3.Limits = lim
		ans3 := e.mustCommit(t, w3)
		e.backfillAll(t, c)
		ds := e.deliver(t, c, 1)
		if len(ds) != 1 || ds[0].Seq != ans2.Emits[0].Seq {
			t.Fatalf("first delivery = %+v, want seq %d (w1 seq %d dropped first)", ds, ans2.Emits[0].Seq, ans1.Emits[0].Seq)
		}
		if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
			t.Fatal(err)
		}
		ds2 := e.deliver(t, c, 1)
		if len(ds2) != 1 || ds2[0].Seq != ans3.Emits[0].Seq {
			t.Fatalf("second delivery = %+v, want seq %d", ds2, ans3.Emits[0].Seq)
		}
	})

	t.Run("max_age_expires_later_tenant_on_time", func(t *testing.T) {
		e := newStreamEnv(0)
		maxAge := ids.DurationMicrosOf(time.Hour)
		lim := commitrequest.StreamLimits{MaxAge: opt.Some(maxAge)}
		e.clk.set(day0.Add(20 * 24 * time.Hour))
		e.mustCommit(t, e.emit(1, "t1", 20, lim))
		e.clk.set(day0)
		e.mustCommit(t, e.emit(1, "t1", 20, lim), e.emit(1, "t2", 20, lim))
		e.clk.set(day0.Add(time.Hour + time.Minute))
		e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: maxAge})
		var liveT2 int
		for k := range e.streamKeys() {
			if sid, tn, _, err := streamkey.DecodeStreamBySeqKey([]byte(k)); err == nil && sid == 1 && tenantID(tn) == "t2" {
				liveT2++
			}
		}
		if liveT2 != 0 {
			t.Fatalf("tenant t2 still has %d live events after max_age, want 0", liveT2)
		}
	})
}

func TestStartAtTimestampAfterClockStepBack(t *testing.T) {
	base := time.Date(2026, time.December, 1, 9, 0, 0, 0, time.UTC)
	e := newConsumerEnv(newTestSet())
	e.clk.set(base)
	// Start at 2s ago before stepping W back 1h and emitting 9 events.
	twoSecAgo := ids.EpochMicrosOf(base.Add(-2 * time.Second))
	cStart := testOrderedConsumer(302, 1)
	cStart.Start = ConsumerStartTime
	cStart.StartAtMicros = twoSecAgo
	cStart.StartTakesLater = true
	e.changeCatalog(t, e.set.add(cStart))
	e.clk.set(base.Add(-time.Hour))
	var want []ids.StreamSeq
	for i := range 9 {
		ev := e.event(1, "", "")
		ev.Event.EventID = emitID(uint64(500 + i))
		ans := e.mustCommit(t, ev)
		want = append(want, ans.Emits[0].Seq)
	}
	e.backfillAll(t, cStart)
	collect := func(c Consumer) []ids.StreamSeq {
		t.Helper()
		var got []ids.StreamSeq
		for _, d := range e.deliver(t, c, 20) {
			got = append(got, d.Seq)
			if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
				t.Fatal(err)
			}
		}
		return got
	}
	if got := collect(cStart); !slices.Equal(got, want) {
		t.Fatalf("START AT TIMESTAMP got %v, want %v", got, want)
	}
}

func TestDLQOldestAtReplacedWhenClockStepsBack(t *testing.T) {
	day0 := time.Date(2026, time.December, 1, 8, 39, 0, 0, time.UTC)
	day20 := day0.Add(20 * 24 * time.Hour)
	at841 := day0.Add(2 * time.Minute)
	at850 := day0.Add(11 * time.Minute)
	c := testConsumer(401, 1)
	c.Start = ConsumerStartEarliest
	c.MaxDeliver = 1
	c.DeadLetterMaxAge = opt.Some(ids.DurationMicrosOf(24 * time.Hour))
	e := newConsumerEnv(newTestSet().add(c))
	e.clk.set(day20)
	evA1 := e.event(1, "a", "")
	evA1.Event.EventID = emitID(601)
	evA2 := e.event(1, "a", "")
	evA2.Event.EventID = emitID(602)
	evB := e.event(1, "b", "")
	evB.Event.EventID = emitID(603)
	e.mustCommit(t, evA1, evA2, evB)
	e.backfillAll(t, c)
	ds := e.deliver(t, c, 10)
	byID := map[[16]byte]commitrequest.Delivery{}
	for _, d := range ds {
		byID[d.EventID] = d
	}
	// Term a1 at +20d 08:39, a2 at day0 08:41, b at day0 08:50.
	e.clk.set(day20)
	e.mustCommit(t, settleOf(t, c, byID[evA1.Event.EventID], commitrequest.SettleTerm, "bad"))
	e.clk.set(at841)
	e.mustCommit(t, settleOf(t, c, byID[evA2.Event.EventID], commitrequest.SettleTerm, "bad"))
	e.clk.set(at850)
	e.mustCommit(t, settleOf(t, c, byID[evB.Event.EventID], commitrequest.SettleTerm, "bad"))

	// dead_letter_max_age 1d expires a2 (08:41 day0) at 08:42 day1 while keeping a1 and b.
	e.clk.set(at841.Add(24*time.Hour + time.Minute))
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	st := e.checkConsumer(t, c)
	tnA := tenantOfTest(t, st, "a")
	tnB := tenantOfTest(t, st, "b")
	if _, ok := tnA.dlq[evA2.Event.EventID]; ok {
		t.Fatalf("event a2 (08:41 day0) survived dead_letter_max_age 1d")
	}
	if _, ok := tnA.dlq[evA1.Event.EventID]; !ok {
		t.Fatalf("event a1 (+20d 08:39) was expired before its max_age")
	}
	if _, ok := tnB.dlq[evB.Event.EventID]; !ok {
		t.Fatalf("event b (08:50 day0) was expired before its max_age")
	}
	// Re-add an earlier event on tenant a and enforce dead_letter_max_bytes: it evicts first.
	e.clk.set(at841)
	evA3 := e.event(1, "a", "")
	evA3.Event.EventID = emitID(604)
	e.mustCommit(t, evA3)
	e.backfillAll(t, c)
	ds3 := e.deliver(t, c, 1)
	if len(ds3) != 1 || ds3[0].EventID != evA3.Event.EventID {
		t.Fatalf("deliver evA3 = %+v", ds3)
	}
	c.DeadLetterMaxSize = opt.Some(uint64(evA1.Event.Size() + evB.Event.Size()))
	e.alter(t, c)
	e.mustCommit(t, settleOf(t, c, ds3[0], commitrequest.SettleTerm, "bad"))
	st = e.checkConsumer(t, c)
	if _, ok := tenantOfTest(t, st, "a").dlq[evA3.Event.EventID]; ok {
		t.Fatalf("earlier event a3 (08:41 day0) was not evicted by dead_letter_max_bytes")
	}
	if _, ok := tenantOfTest(t, st, "a").dlq[evA1.Event.EventID]; !ok {
		t.Fatalf("later event a1 (+20d 08:39) was evicted instead of a3")
	}
}

func TestEmitAsyncUsesSenderDateAcrossClockCorrection(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	day0 := time.Date(2026, time.December, 1, 8, 39, 0, 0, time.UTC)
	day20 := day0.Add(20 * 24 * time.Hour)
	// Raise sender stamp to +20d, then step sender W back to day0 08:39.
	snd.clk.set(day20)
	snd.a.clock.Now()
	snd.clk.set(day0)
	emitAns := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	if !emitAns.CommitTime.Equal(day0) {
		t.Fatalf("sender CommitTime = %s, want %s", emitAns.CommitTime, day0)
	}
	if emitAns.CommitStamp.Time().Before(day20) {
		t.Fatalf("sender CommitStamp = %s, want >= %s", emitAns.CommitStamp.Time(), day20)
	}
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	held := checkOutbox(t, snd.state())
	if len(held) != 1 {
		t.Fatalf("held = %d, want 1", len(held))
	}
	pk, _ := outboxkey.OutboxPayloadKey(held[0].entry.EmitHour, g, held[0].pos)
	p, err := outboxkey.DecodeOutboxPayload(snd.state()[string(pk)])
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := p.EmittedDate.Get(); !ok || got != ids.EpochMicrosOf(day0) {
		t.Fatalf("OutboxPayload.EmittedDate = (%v, %t), want Some(%d)", got, ok, ids.EpochMicrosOf(day0))
	}
	if p.Date() != ids.EpochMicrosOf(day0) {
		t.Fatalf("OutboxPayload.Date() = %d, want %d", p.Date(), ids.EpochMicrosOf(day0))
	}
	rcv.clk.set(day0.Add(2 * time.Minute))
	d := deliverOf(t, snd, g, 1, commitrequest.StreamLimits{})
	got := rcv.must(t, global, floorOf(d), d)
	if len(got.OutboxDeliver) != 1 || got.OutboxDeliver[0].Kind != commitrequest.OutboxStored {
		t.Fatalf("delivery = %+v, want OutboxStored", got.OutboxDeliver)
	}
	for _, m := range rcv.entryOf(t, got.LSN) {
		if a, ok := m.(logentry.StreamAppend); ok {
			ev, err := logentry.DecodeStreamEvent(a.Events[0])
			if err != nil {
				t.Fatal(err)
			}
			if ev.EmittedAt != ids.EpochMicrosOf(day0) {
				t.Fatalf("delivered _emitted_at = %d, want sender date %d", ev.EmittedAt, ids.EpochMicrosOf(day0))
			}
		}
	}
}

func TestUUIDv7GrowsOverBackwardClockCorrection(t *testing.T) {
	day0 := time.Date(2026, time.December, 1, 8, 40, 0, 0, time.UTC)
	day20 := day0.Add(20 * 24 * time.Hour)
	clk := &streamClock{now: day20}
	lc := NewLeaderClock(clk, opt.None[ids.Stamp]())
	u1 := lc.NewV7()
	clk.set(day0)
	u2 := lc.NewV7()
	if bytes.Compare(u2[:], u1[:]) <= 0 {
		t.Fatalf("uuidv7 %x after backward jump is not greater than %x", u2, u1)
	}

	// Even when no UUID was issued before the backward jump, a UUID issued
	// after the jump must follow the stamp (day20), not the date (day0).
	clk2 := &streamClock{now: day20}
	lc2 := NewLeaderClock(clk2, opt.None[ids.Stamp]())
	lc2.Next(opt.None[ids.Stamp]())
	clk2.set(day0)
	u3 := lc2.NewV7()
	ms := binary.BigEndian.Uint64(u3[:8]) >> 16
	if ms < uint64(day20.UnixMilli()) {
		t.Fatalf("uuidv7 millis = %d, want >= stamp millis %d (date millis %d)", ms, day20.UnixMilli(), day0.UnixMilli())
	}
}

func TestVisibleAfterAndRetryDelayUseDateAfterBackwardJump(t *testing.T) {
	day0 := time.Date(2026, time.December, 1, 8, 40, 0, 0, time.UTC)
	c := testConsumer(501, 1)
	c.Start = ConsumerStartEarliest
	e := newConsumerEnv(newTestSet().add(c))
	// Push stamp 20 days ahead, then step W back to day0 08:40.
	e.clk.set(day0.Add(20 * 24 * time.Hour))
	e.a.clock.Now()
	e.clk.set(day0)

	sched := e.event(1, "a", "")
	sched.Event.EventID = emitID(701)
	sched.Schedule = commitrequest.Schedule{
		Kind:         commitrequest.ScheduleAfter,
		AfterMicros:  ids.DurationMicrosOf(30 * time.Minute),
		LatestMicros: ids.EpochMicrosOf(day0.Add(time.Hour)),
	}
	schedAns := e.mustCommit(t, sched)
	wantVis := day0.Add(30 * time.Minute)
	if !schedAns.Emits[0].VisibleAt.Equal(wantVis) {
		t.Fatalf("VISIBLE AFTER 30m = %s, want %s", schedAns.Emits[0].VisibleAt, wantVis)
	}

	imm := e.event(1, "a", "")
	imm.Event.EventID = emitID(702)
	e.mustCommit(t, imm)
	e.backfillAll(t, c)
	ds := e.deliver(t, c, 1)
	if len(ds) != 1 || ds[0].EventID != imm.Event.EventID {
		t.Fatalf("deliveries = %+v, want %x", ds, imm.Event.EventID)
	}
	nakOp := settleOf(t, c, ds[0], commitrequest.SettleNak, "retry")
	nakOp.Delay = opt.Some(ids.DurationMicrosOf(10 * time.Second))
	nakAns := e.mustCommit(t, nakOp)
	wantRetry := ids.EpochMicrosOf(day0.Add(10 * time.Second))
	if nakAns.NextDue.Date != opt.Some(wantRetry) {
		t.Fatalf("NAK 10s NextDue.Date = %v, want Some(%d)", nakAns.NextDue.Date, wantRetry)
	}
}
