package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func countStreamKeys(e *consumerEnv, stream logentry.StreamID) (sched, visible int) {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	for k := range e.cs.chunks {
		if sid, _, _, err := streamkey.DecodeStreamSchedByIDKey([]byte(k)); err == nil && sid == stream {
			sched++
		}
		if sid, _, _, _, _, err := streamkey.DecodeStreamByVisibleAtKey([]byte(k)); err == nil && sid == stream {
			visible++
		}
	}
	return sched, visible
}

func TestBackgroundPausedBlocksAllAutonomousGatesAndResumesFromResumeMicros(t *testing.T) {
	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	c.MaxDeliver = 2
	sched := testSchedule(t, 93, "* * * * *", 64<<10)
	set := newTestSet().add(c).add(sched)
	set.backgroundPaused = false
	e := newConsumerEnv(set)
	e.setNow(scheduleStart)

	lim := commitrequest.StreamLimits{MaxAge: opt.Some(ids.DurationMicros(10 * time.Second.Microseconds()))}
	// Emit one visible event and one scheduled event due in 5s, deliver the visible one.
	e.mustCommit(t,
		e.emit(1, "", 10, lim),
		at(e.emit(1, "", 10, lim), scheduleStart.Add(5*time.Second).UnixMicro(), 1),
	)
	d := e.deliver(t, c, 1)[0]

	// Pause background work and jump past expiry, promotion, max_age, and 3 schedule minutes.
	e.set.backgroundPaused = true
	e.clk.add(3 * time.Minute)

	// promoteDue and PreEmitExpiry are gated while paused.
	e.mustCommit(t, e.emit(1, "", 10, lim))
	if sc, vis := countStreamKeys(e, 1); sc != 1 || vis != 2 {
		t.Fatalf("emit while background_paused mutated scheduled/visible events: sched=%d vis=%d, want 1/2", sc, vis)
	}
	// StreamPromote and StreamExpire ops are no-ops while paused.
	e.run(t, commitrequest.StreamPromote{Stream: 1})
	e.run(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(10 * time.Second.Microseconds())})
	if sc, vis := countStreamKeys(e, 1); sc != 1 || vis != 2 {
		t.Fatalf("StreamPromote/StreamExpire mutated state while paused: sched=%d vis=%d, want 1/2", sc, vis)
	}
	// ConsumerDeliver and ConsumerExpire are no-ops while paused.
	if ds := e.deliver(t, c, 4); len(ds) != 0 {
		t.Fatalf("ConsumerDeliver delivered %+v while paused", ds)
	}
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	// Receipt stays valid while INFLIGHT even past ack_wait.
	if err := e.settle(t, c, d, commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("INFLIGHT ACK while background_paused failed: %v", err)
	}
	// ScheduleFire is a no-op while paused.
	e.run(t, commitrequest.ScheduleFire{Schedule: sched.ID})
	if st := e.firingOf(t, sched); st.HasLastScheduled {
		t.Fatalf("ScheduleFire mutated state while paused: %+v", st)
	}
	// OutboxDeliver is held while paused.
	obOp := commitrequest.OutboxDeliver{
		Group: outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1},
		Name:  opt.Some(testQualifiedIdent("public", "s")),
		Events: []commitrequest.OutboxDeliverEvent{{
			OriginShardID: "shard_1",
			Event:         logentry.StreamEvent{EventID: [16]byte{7, 1}, EmittedAt: ids.EpochMicros(scheduleStart.UnixMicro() - 1)},
		}},
	}
	last := e.j.last
	obAns := e.mustCommit(t, obOp)
	if len(obAns.OutboxDeliver) != 1 || obAns.OutboxDeliver[0].Kind != commitrequest.OutboxDeferredAfterPrefix || e.j.last != last {
		t.Fatalf("OutboxDeliver while background_paused = (%+v, last=%d->%d), want deferred with no entry", obAns.OutboxDeliver, last, e.j.last)
	}

	// Resume at scheduleStart+3m: Schedule baseline advances to ScheduleResumeMicros so
	// paused minutes do not fire or skip; a minute later fires exactly 1 tick.
	// Both ScheduleFiring.Next and ScheduleFire read the same single source.
	resumeAt := ids.EpochMicros(e.clk.WallNow().Time().UnixMicro())
	e.set.backgroundPaused = false
	e.set.scheduleResumeMicros = opt.Some(resumeAt)
	wantNext := ids.EpochMicros(e.clk.WallNow().Time().Add(time.Minute).UnixMicro())
	if next, ok := sched.Firing.Next(e.firingOf(t, sched), e.set.ScheduleResumeMicros(), ids.EpochMicrosOf(e.clk.WallNow().Time())); !ok || next != wantNext {
		t.Fatalf("ScheduleFiring.Next after resume = (%v, %t), want (%v, true)", next, ok, wantNext)
	}
	e.run(t, commitrequest.ScheduleFire{Schedule: sched.ID})
	if st := e.firingOf(t, sched); st.HasLastScheduled || st.SkippedMissedCount != 0 {
		t.Fatalf("ScheduleFire immediately at resume = %+v, want no firing or skips", st)
	}
	e.clk.add(time.Minute)
	e.run(t, commitrequest.ScheduleFire{Schedule: sched.ID})
	if st := e.firingOf(t, sched); !st.HasLastScheduled || st.LastScheduledMicros != wantNext || st.SkippedMissedCount != 0 {
		t.Fatalf("ScheduleFire one minute after resume = %+v, want LastScheduledMicros=%v and 0 skips", st, wantNext)
	}
	// StreamPromote and StreamExpire resume too.
	e.run(t, commitrequest.StreamPromote{Stream: 1})
	if sc, _ := countStreamKeys(e, 1); sc != 0 {
		t.Fatalf("after resume StreamPromote left %d scheduled events, want 0", sc)
	}
	e.run(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(10 * time.Second.Microseconds())})
	if _, vis := countStreamKeys(e, 1); vis != 0 {
		t.Fatalf("after resume StreamExpire left %d visible events, want 0", vis)
	}
}

func TestBackgroundPausedIgnoredDefectBypassesAdjudicatorGates(t *testing.T) {
	if !testport.Enabled {
		t.Skip("defect switch requires osmiatest build")
	}
	testport.SetDefect(testport.BackgroundPausedIgnored, true)
	t.Cleanup(func() { testport.SetDefect(testport.BackgroundPausedIgnored, false) })

	c := testConsumer(10, 1)
	c.TenantType = ids.NoTenantType
	c.MaxDeliver = 1
	sched := testSchedule(t, 94, "* * * * *", 64<<10)
	set := newTestSet().add(c).add(sched)
	set.backgroundPaused = true
	e := newConsumerEnv(set)
	e.setNow(scheduleStart)

	lim := commitrequest.StreamLimits{MaxAge: opt.Some(ids.DurationMicros(10 * time.Second.Microseconds()))}
	e.mustCommit(t,
		e.emit(1, "", 10, lim),
		at(e.emit(1, "", 10, lim), scheduleStart.Add(5*time.Second).UnixMicro(), 1),
	)
	ds := e.deliver(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("with defect, ConsumerDeliver returned %d deliveries, want 1", len(ds))
	}
	e.clk.add(2 * time.Minute)
	e.run(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	e.run(t, commitrequest.StreamPromote{Stream: 1})
	e.run(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros(10 * time.Second.Microseconds())})
	e.run(t, commitrequest.ScheduleFire{Schedule: sched.ID})
	if sc, vis := countStreamKeys(e, 1); sc != 0 || vis != 0 {
		t.Fatalf("with defect, expected promote/expire to run: sched=%d vis=%d", sc, vis)
	}
	if st := e.firingOf(t, sched); !st.HasLastScheduled {
		t.Fatalf("with defect, expected ScheduleFire to run: %+v", st)
	}
	obOp := commitrequest.OutboxDeliver{
		Group: outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1},
		Name:  opt.Some(testQualifiedIdent("public", "s")),
		Events: []commitrequest.OutboxDeliverEvent{{
			OriginShardID: "shard_1",
			Event:         logentry.StreamEvent{EventID: [16]byte{7, 2}, EmittedAt: ids.EpochMicros(scheduleStart.UnixMicro() - 1)},
		}},
	}
	obAns := e.mustCommit(t, obOp)
	if len(obAns.OutboxDeliver) != 1 || obAns.OutboxDeliver[0].Kind != commitrequest.OutboxStored {
		t.Fatalf("with defect, OutboxDeliver = %+v, want stored", obAns.OutboxDeliver)
	}
}
