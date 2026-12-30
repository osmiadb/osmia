package adjudicator

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// dualClock keeps wall time and monotonic reading independent so tests can
// step W forward or backward while advancing M precisely.
type dualClock struct {
	mu     sync.Mutex
	wall   time.Time
	mono   time.Duration
	onWall func() time.Duration // optional per-WallNow wall adjustment
	onMono func()               // optional per-MonoNow adjustment
}

func (c *dualClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.onWall != nil {
		c.wall = c.wall.Add(c.onWall())
	}
	return clock.WallOf(c.wall)
}

func (c *dualClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.onMono != nil {
		c.onMono()
	}
	return clock.MonoFromElapsed(c.mono)
}

func (c *dualClock) jumpWall(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(d)
}

func (c *dualClock) advanceMono(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mono += d
}

func (c *dualClock) advanceBoth(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(d)
	c.mono += d
}

type dualConsumerEnv struct {
	*consumerEnv
	dclk *dualClock
}

func newDualConsumerEnv(set *testSet, wall time.Time, mono time.Duration) *dualConsumerEnv {
	dclk := &dualClock{wall: wall, mono: mono}
	j := newJournal(0)
	cs := newChunkStore(j)
	ready := map[ids.ObjectID]int{}
	a := Start(Config{
		Journal: j, Clock: dclk, ReadChunk: cs.read, ReadState: cs.readState,
		Consumers: opt.Some(ConsumersConfig{
			Source: func(context.Context, logentry.LSN) (ConsumerSet, error) { return set, nil },
			Ready: func(idList []ids.ObjectID) {
				for _, id := range idList {
					ready[id]++
				}
			},
			NextDue: func(commitrequest.NextDue) {},
		}),
		DeletableUpTo: func() ids.EpochMicros { return dclk.WallNow().EpochMicros() },
	})
	ce := &consumerEnv{
		streamEnv: &streamEnv{a: a, j: j, cs: cs, clk: &streamClock{now: wall}},
		set:       set,
		ready:     ready,
	}
	return &dualConsumerEnv{consumerEnv: ce, dclk: dclk}
}

// restart starts a new Adjudicator on the same journal and store with a fresh
// monotonic clock and wall time, simulating a process restart.
func (e *dualConsumerEnv) restart(set *testSet, wall time.Time, mono time.Duration) {
	dclk := &dualClock{wall: wall, mono: mono}
	e.dclk = dclk
	e.set = set
	e.clk.now = wall
	e.a = Start(Config{
		Journal: e.j, Clock: dclk, Floor: e.j.last, LeaderTime: opt.Some(ids.StampOf(wall)), CatalogVersion: e.a.catalog,
		ReadChunk: e.cs.read, ReadState: e.cs.readState,
		Consumers: opt.Some(ConsumersConfig{
			Source: func(context.Context, logentry.LSN) (ConsumerSet, error) { return e.set, nil },
			Ready: func(idList []ids.ObjectID) {
				for _, id := range idList {
					e.ready[id]++
				}
			},
			NextDue: func(commitrequest.NextDue) {},
		}),
		DeletableUpTo: func() ids.EpochMicros { return dclk.WallNow().EpochMicros() },
	})
}

func (e *dualConsumerEnv) mustCommitDual(t *testing.T, ops ...commitrequest.StreamOp) Answer {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, StreamOps: ops, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit(%T) = %+v, %v, want Committed", ops[0], ans, err)
	}
	if ans.LSN != 0 {
		e.a.Release(ans.Ticket)
	}
	return ans
}

func (e *dualConsumerEnv) deliverDual(t *testing.T, c Consumer, max int) []commitrequest.Delivery {
	t.Helper()
	for {
		ans := e.mustCommitDual(t, commitrequest.ConsumerDeliver{Stream: c.Stream, Consumer: c.ID, Max: max})
		if len(ans.Deliveries) > 0 || !ans.More {
			return ans.Deliveries
		}
	}
}

func (e *dualConsumerEnv) dlqCount(t *testing.T, c Consumer) uint64 {
	t.Helper()
	return e.checkConsumer(t, c).meta.ShardDLQCount
}

func TestAckWaitIgnoresForwardWallJump(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(time.Hour)
	c.MaxDeliver = 1
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	e.mustCommitDual(t, e.event(1, "a", ""))
	ds := e.deliverDual(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("delivered %d events, want 1", len(ds))
	}

	// 10 minutes after delivery, W jumps 20 days ahead.
	e.dclk.advanceBoth(10 * time.Minute)
	e.dclk.jumpWall(20 * 24 * time.Hour)

	// 30 minutes later on M (40 minutes total < 1 hour ack_wait), expire must
	// not end the delivery and ACK must succeed with an empty DLQ.
	e.dclk.advanceBoth(30 * time.Minute)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
		t.Fatalf("after forward wall jump, event state = %d, want Delivering", f.State)
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatalf("ACK after forward wall jump failed: %v", err)
	}
	if got := e.dlqCount(t, c); got != 0 {
		t.Fatalf("DLQ count = %d, want 0", got)
	}
}

func TestAckWaitExpiresOnMonoWhenWallStepsBack(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	e.mustCommitDual(t, e.event(1, "a", ""))
	ds := e.deliverDual(t, c, 1)
	origDue := e.checkConsumer(t, c).mustInflight(t, ds[0].EventID).DueAt

	// W goes back by 1 hour while M advances through ack_wait.
	e.dclk.jumpWall(-time.Hour)
	e.dclk.advanceMono(30*time.Second - time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() || f.DueAt != origDue {
		t.Fatalf("at ack_wait-1ns: state=%d due=%d, want Delivering due=%d", f.State, f.DueAt, origDue)
	}

	e.dclk.advanceMono(time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
		t.Fatalf("at ack_wait on M with W 1h behind: state=%d, want RetryWaiting", f.State)
	}
}

func TestExpireDeliveriesAllowsWallStepBackAcrossEntriesAndRejectsNonDelivering(t *testing.T) {
	const total = maxConsumerChanges + 5
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	for i := 0; i < total; i += 50 {
		var ops []commitrequest.StreamOp
		for j := i; j < min(i+50, total); j++ {
			ops = append(ops, e.event(1, fmt.Sprintf("t-%04d", j), ""))
		}
		e.mustCommitDual(t, ops...)
	}
	var delivered int
	for delivered < total {
		ds := e.deliverDual(t, c, commitrequest.MaxDeliveredEvents)
		if len(ds) == 0 {
			t.Fatalf("delivered only %d of %d events", delivered, total)
		}
		delivered += len(ds)
	}

	// Step W back by 1 hour before expiry, then by 1ms on every clock reading
	// so W moves backward between expiry entries while M is past ack_wait.
	e.dclk.jumpWall(-time.Hour)
	e.dclk.advanceMono(30 * time.Second)
	e.dclk.mu.Lock()
	e.dclk.onWall = func() time.Duration { return -time.Millisecond }
	e.dclk.mu.Unlock()

	ans1 := e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if !ans1.More {
		t.Fatalf("first ConsumerExpire More = false, want true for %d deliveries", total)
	}
	ans2 := e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if ans2.More {
		t.Fatalf("second ConsumerExpire More = true, want false")
	}
	st := e.checkConsumer(t, c)
	if st.meta.ShardDeliveringCount != 0 || st.meta.ShardInProcessCount != total {
		t.Fatalf("after expiry: delivering=%d inProcess=%d, want 0 and %d", st.meta.ShardDeliveringCount, st.meta.ShardInProcessCount, total)
	}

	// Keep the check that a timer pointing to a non-delivering event faults.
	e.dclk.mu.Lock()
	e.dclk.onWall = nil
	e.dclk.mu.Unlock()
	e.mustCommitDual(t, e.event(1, "bad", ""))
	ds := e.deliverDual(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("delivered %d events, want 1", len(ds))
	}
	if err := e.settle(t, c, ds[0], commitrequest.SettleNak, time.Minute, false); err != nil {
		t.Fatalf("NAK failed: %v", err)
	}
	s := e.a.streams.cons.sched(c.ID)
	s.expired = append(s.expired, &timer{
		id:    ds[0].EventID,
		part:  string(mustPart(t, ds[0].Tenant)),
		band:  consumerkey.BandInStream,
		due:   e.dclk.MonoNow(),
		index: -1,
	})
	if _, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID}},
		BaseCatalogVersion: ids.CatalogVersion(e.a.catalog),
	}); err == nil {
		t.Fatal("expireDeliveries accepted a non-delivering event, want error")
	}
}

func TestRestartGrantsFullAckWaitFromUnsettledIgnoringAlteredConfig(t *testing.T) {
	for _, tc := range []struct {
		name         string
		alteredWait  time.Duration
		ackBeforeEnd bool
	}{
		{"unchanged config, ACK 25s after restart", 30 * time.Second, true},
		{"unchanged config, expires at 30s after restart", 30 * time.Second, false},
		{"shorter altered ack_wait (5s)", 5 * time.Second, false},
		{"longer altered ack_wait (120s)", 120 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const origWait = 30 * time.Second
			c := testConsumer(10, 1)
			c.AckWaitMicros = ids.DurationMicrosOf(origWait)
			c.RetryDelayMinMicros = ids.DurationMicrosOf(time.Second)
			c.RetryDelayMaxMicros = ids.DurationMicrosOf(time.Second)
			c.MaxDeliver = 3
			e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
			e.mustCommitDual(t, e.event(1, "a", ""))
			ds := e.deliverDual(t, c, 1)
			origDue := e.checkConsumer(t, c).mustInflight(t, ds[0].EventID).DueAt

			// Stop 10s after delivery; optionally ALTER ack_wait before restart.
			e.dclk.advanceBoth(10 * time.Second)
			restartedSet := e.set
			if tc.alteredWait != origWait {
				c2 := c
				c2.AckWaitMicros = ids.DurationMicrosOf(tc.alteredWait)
				restartedSet = newTestSet().add(c2)
				restartedSet.catalog = e.a.catalog + 1
				e.changeCatalog(t, restartedSet)
			}

			// Restart 10 minutes later with a fresh M starting at 0.
			e.restart(restartedSet, t0.Add(10*time.Minute), 0)
			// Cold-start walk loads the running delivery with full origWait (30s).
			ans := e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if want := clock.MonoFromElapsed(origWait); ans.NextDue.Mono != opt.Some(want) {
				t.Fatalf("cold-start walk NextDue.Mono = %v, want %v", ans.NextDue.Mono, want)
			}
			// Stored DueAt keeps its old pre-restart value.
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.DueAt != origDue || !f.Delivering() {
				t.Fatalf("after restart walk: state=%d due=%d, want Delivering due=%d", f.State, f.DueAt, origDue)
			}

			if tc.ackBeforeEnd {
				e.dclk.advanceBoth(25 * time.Second)
				e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
				if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
					t.Fatalf("ACK 25s after restart failed: %v", err)
				}
				return
			}

			e.dclk.advanceBoth(origWait - time.Nanosecond)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
				t.Fatalf("at %v-1ns after restart: state=%d, want Delivering", origWait, f.State)
			}

			e.dclk.advanceBoth(time.Nanosecond)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
				t.Fatalf("at %v after restart: state=%d, want RetryWaiting", origWait, f.State)
			}

			e.dclk.advanceBoth(time.Second)
			again := e.deliverDual(t, c, 1)
			if len(again) != 1 || again[0].EventID != ds[0].EventID || again[0].DeliverCount != 2 {
				t.Fatalf("redelivery after restart = %+v, want event with DeliverCount=2", again)
			}
		})
	}
}

func TestExtendUpdatesMonoDeadlineAcrossWallStepBack(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	e.mustCommitDual(t, e.event(1, "a", ""))
	ds := e.deliverDual(t, c, 1)

	e.dclk.advanceBoth(20 * time.Second)
	e.dclk.jumpWall(-time.Hour)
	if err := e.settle(t, c, ds[0], commitrequest.SettleExtend, 0, false); err != nil {
		t.Fatalf("EXTEND failed: %v", err)
	}

	// 30s after delivery (10s after EXTEND) and 50s-1ns after delivery must stay Delivering.
	e.dclk.advanceMono(10 * time.Second)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
		t.Fatalf("10s after EXTEND: state=%d, want Delivering", f.State)
	}
	e.dclk.advanceMono(20*time.Second - time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
		t.Fatalf("30s-1ns after EXTEND: state=%d, want Delivering", f.State)
	}
	e.dclk.advanceMono(time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
		t.Fatalf("30s after EXTEND: state=%d, want RetryWaiting", f.State)
	}
}

func TestMigrateTimerPreservesEndAndCreatesNoTimerBeforeWalk(t *testing.T) {
	t.Run("loaded timer keeps original end", func(t *testing.T) {
		c := testConsumer(10, 1)
		c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
		e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
		d := redrivenInDeliveryDual(t, e, c)
		wantDue := clock.MonoFromElapsed(0).Add(30 * time.Second)

		e.dclk.advanceBoth(10 * time.Second)
		e.mustCommitDual(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicrosOf(time.Second)})
		tm := e.a.streams.cons.scheds[c.ID].timers[d.EventID]
		if tm == nil || tm.band != consumerkey.BandOutOfStream || tm.due != wantDue {
			t.Fatalf("timer after migrate = %+v, want band=%d due=%v", tm, consumerkey.BandOutOfStream, wantDue)
		}
		e.dclk.advanceMono(20*time.Second - time.Nanosecond)
		e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if f, b := e.checkConsumer(t, c).stateOf(t, d.EventID); b != consumerkey.BandOutOfStream || !f.Delivering() {
			t.Fatalf("at original end-1ns: band=%d state=%d, want OutOfStream Delivering", b, f.State)
		}
		e.dclk.advanceMono(time.Nanosecond)
		e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if f, b := e.checkConsumer(t, c).stateOf(t, d.EventID); b != consumerkey.BandOutOfStream || f.State != consumerkey.StateRetryWaiting {
			t.Fatalf("at original end: band=%d state=%d, want OutOfStream RetryWaiting", b, f.State)
		}
	})

	t.Run("pre-walk migrate creates no timer and walk sets it", func(t *testing.T) {
		c := testConsumer(10, 1)
		c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
		e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
		d := redrivenInDeliveryDual(t, e, c)

		// Restart so walkConsumer has not loaded the tenant yet.
		e.restart(e.set, t0.Add(time.Minute), 0)
		e.mustCommitDual(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicrosOf(time.Second)})
		if f, b := e.checkConsumer(t, c).stateOf(t, d.EventID); b != consumerkey.BandOutOfStream || !f.Delivering() {
			t.Fatalf("after pre-walk migrate: band=%d state=%d, want OutOfStream Delivering", b, f.State)
		}
		if s := e.a.streams.cons.scheds[c.ID]; s != nil && s.timers[d.EventID] != nil {
			t.Fatalf("pre-walk migrate created timer %+v, want none", s.timers[d.EventID])
		}

		// Advance M before the walk runs; the walk must assign a full 30s from walk time.
		e.dclk.advanceBoth(10 * time.Second)
		e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		wantDue := clock.MonoFromElapsed(10 * time.Second).Add(30 * time.Second)
		tm := e.a.streams.cons.scheds[c.ID].timers[d.EventID]
		if tm == nil || tm.band != consumerkey.BandOutOfStream || tm.due != wantDue {
			t.Fatalf("timer after walk = %+v, want band=%d due=%v", tm, consumerkey.BandOutOfStream, wantDue)
		}
	})
}

func TestMigrateAndSeekInSameEntryKeepsOutOfStreamTimer(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	d := redrivenInDeliveryDual(t, e, c)

	e.dclk.advanceBoth(10 * time.Second)
	emit := e.event(1, "a", "")
	emit.Limits.MaxAge = opt.Some(ids.DurationMicrosOf(time.Second))
	seek := commitrequest.ConsumerSeek{
		Stream:   c.Stream,
		Consumer: c.ID,
		Tenant:   d.Tenant,
		To:       commitrequest.SeekLatest,
	}
	e.mustCommitDual(t, emit, seek)

	f, b := e.checkConsumer(t, c).stateOf(t, d.EventID)
	if b != consumerkey.BandOutOfStream || !f.Delivering() {
		t.Fatalf("after emit+seek: band=%d state=%d, want OutOfStream Delivering", b, f.State)
	}
	wantDue := clock.MonoFromElapsed(0).Add(30 * time.Second)
	tm := e.a.streams.cons.scheds[c.ID].timers[d.EventID]
	if tm == nil || tm.band != consumerkey.BandOutOfStream || tm.due != wantDue {
		t.Fatalf("after emit+seek: timer=%+v, want band=%d due=%v", tm, consumerkey.BandOutOfStream, wantDue)
	}

	e.dclk.advanceMono(60 * time.Second)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f2, b2 := e.checkConsumer(t, c).stateOf(t, d.EventID); f2.Delivering() {
		tm2 := e.a.streams.cons.scheds[c.ID].timers[d.EventID]
		t.Fatalf("delivery %x in band %d stayed Delivering after 60s (>30s ack_wait), timer=%+v", d.EventID, b2, tm2)
	}
}

func TestWalkConsumerFaultsOnMissingAckWait(t *testing.T) {
	store := newStepMapStore()
	const cid, sid = ids.ObjectID(92), logentry.StreamID(92)
	set := newTestSet().add(stepConsumer(cid, sid))
	tn := testStepTenant(1)
	store.data[string(consumerkey.ConsumerShardMetaKey(cid))] = consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{BackfillDone: true, ShardInProcessCount: 1, ShardDeliveringCount: 1})
	store.data[string(stepMust(consumerkey.ConsumerTenantStatsKey(cid, tn)))] = consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{InStream: consumerkey.ConsumerBandCounts{DeliveringCount: 1}})
	k := stepMust(consumerkey.ConsumerStateDueKey(cid, tn, consumerkey.BandInStream, consumerkey.StateDelivering, ids.EpochMicrosOf(t0.Add(time.Hour)), 1))
	store.data[string(k)] = consumerkey.EncodeConsumerUnsettled(consumerkey.ConsumerUnsettled{EventID: stepEventID(1)})
	cache := newStepCache(set)
	loads := newStreamLoads()
	ops := []commitrequest.StreamOp{commitrequest.ConsumerExpire{Stream: sid, Consumer: cid}}
	for range 20 {
		et := entryTime{stamp: ids.StampOf(t0), date: ids.EpochMicrosOf(t0), monoCheck: clock.MonoFromElapsed(0), monoStart: clock.MonoFromElapsed(0)}
		run, err := cache.prepare(ops, loads, et, ids.EpochMicrosOf(t0), fenceStep{}, outboxStep{next: 1})
		if err != nil {
			return
		}
		if run != nil {
			due, _ := run.nextDue().Mono.Get()
			t.Fatalf("walkConsumer accepted a delivering key with no ack_wait, due=%v", due)
		}
		if err := cache.preload(t.Context(), loads, store.read); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("walkConsumer did not reach a decision")
}

func TestMigrateOfWaitingEventLeavesDeadlineRedelivery(t *testing.T) {
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(30 * time.Second)
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	d := redrivenInDeliveryDual(t, e, c)
	if err := e.settle(t, c, d, commitrequest.SettleNak, time.Hour, true); err != nil {
		t.Fatal(err)
	}
	e.dclk.advanceBoth(10 * time.Second)
	ans := e.mustCommitDual(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicrosOf(time.Second)})
	f, b := e.checkConsumer(t, c).stateOf(t, d.EventID)
	if b != consumerkey.BandOutOfStream || f.Delivering() {
		t.Fatalf("after migrate: band=%d state=%d, want OutOfStream waiting", b, f.State)
	}
	got, ok := ans.NextDue.Date.Get()
	if !ok || got != f.DueAt {
		t.Fatalf("after migrate of waiting event: NextDue.Date=%v, want %d", ans.NextDue.Date, f.DueAt)
	}
}

func callerHasSuffix(suffix string) bool {
	var pcs [16]uintptr
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, suffix) {
			return true
		}
		if !more {
			return false
		}
	}
}

func TestDeliveryDoesNotExpireBeforeDueAtWhenClockAdvancesInNext(t *testing.T) {
	const (
		ackWait = time.Second
		gap     = 40 * time.Millisecond
	)
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(ackWait)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	e.mustCommitDual(t, e.event(1, "a", ""))
	// Load the consumer scheduler before arming the clock hook.
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})

	fired := 0
	e.dclk.mu.Lock()
	e.dclk.onWall = func() time.Duration {
		if callerHasSuffix("(*LeaderClock).Next") {
			fired++
			e.dclk.mono += gap
			return gap
		}
		return 0
	}
	e.dclk.mu.Unlock()

	ds := e.deliverDual(t, c, 1)
	e.dclk.mu.Lock()
	e.dclk.onWall = nil
	e.dclk.mu.Unlock()

	if fired < 1 {
		t.Fatalf("LeaderClock.Next hook fired %d times, want >= 1", fired)
	}
	if len(ds) != 1 {
		t.Fatalf("delivered %d events, want 1", len(ds))
	}
	due := e.checkConsumer(t, c).mustInflight(t, ds[0].EventID).DueAt
	wantDue := ids.EpochMicrosOf(t0.Add(time.Duration(fired)*gap + ackWait))
	if due != wantDue {
		t.Fatalf("DueAt = t0 + %v, want t0 + %v", due.Time().Sub(t0), wantDue.Time().Sub(t0))
	}

	// ack_wait after the pre-Next instant, gap before DueAt.
	e.dclk.advanceBoth(ackWait - gap)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
		t.Fatalf("delivery ended %v before DueAt (state %d)", due.Time().Sub(e.dclk.WallNow().Time()), f.State)
	}

	e.dclk.advanceBoth(gap - time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
		t.Fatalf("delivery ended 1ns before DueAt (state %d)", f.State)
	}

	e.dclk.advanceBoth(time.Nanosecond)
	e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
	if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
		t.Fatalf("at DueAt: state = %d, want RetryWaiting", f.State)
	}
}

func TestExtendDoesNotExpireBeforeDueAtWhenClockAdvancesInNext(t *testing.T) {
	const (
		ackWait = time.Second
		gap     = 40 * time.Millisecond
	)
	c := testConsumer(10, 1)
	c.AckWaitMicros = ids.DurationMicrosOf(ackWait)
	c.MaxDeliver = 3
	e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
	e.mustCommitDual(t, e.event(1, "a", ""))
	ds := e.deliverDual(t, c, 1)
	if len(ds) != 1 {
		t.Fatalf("delivered %d events, want 1", len(ds))
	}

	for round := 1; round <= 2; round++ {
		e.dclk.advanceBoth(100 * time.Millisecond)
		fired := 0
		e.dclk.mu.Lock()
		base := e.dclk.wall
		e.dclk.onWall = func() time.Duration {
			if callerHasSuffix("(*LeaderClock).Next") {
				fired++
				e.dclk.mono += gap
				return gap
			}
			return 0
		}
		e.dclk.mu.Unlock()

		if err := e.settle(t, c, ds[0], commitrequest.SettleExtend, 0, false); err != nil {
			t.Fatalf("EXTEND round %d failed: %v", round, err)
		}
		e.dclk.mu.Lock()
		e.dclk.onWall = nil
		e.dclk.mu.Unlock()

		if fired != 1 {
			t.Fatalf("round %d: LeaderClock.Next hook fired %d times, want 1", round, fired)
		}
		due := e.checkConsumer(t, c).mustInflight(t, ds[0].EventID).DueAt
		wantDue := ids.EpochMicrosOf(base.Add(gap + ackWait))
		if due != wantDue {
			t.Fatalf("round %d: DueAt = t0 + %v, want t0 + %v", round, due.Time().Sub(t0), wantDue.Time().Sub(t0))
		}

		e.dclk.advanceBoth(ackWait - gap)
		e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
			t.Fatalf("round %d: extended delivery ended %v before DueAt (state %d)", round, due.Time().Sub(e.dclk.WallNow().Time()), f.State)
		}

		e.dclk.advanceBoth(gap - time.Nanosecond)
		e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
		if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
			t.Fatalf("round %d: extended delivery ended 1ns before DueAt (state %d)", round, f.State)
		}

		if round == 2 {
			e.dclk.advanceBoth(time.Nanosecond)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
				t.Fatalf("round %d: at DueAt state = %d, want RetryWaiting", round, f.State)
			}
		}
	}
}

func TestDeliveryAndExtendAfterPromoteDueDoNotExpireBeforeDueAt(t *testing.T) {
	const (
		ackWait    = time.Second
		schedDelay = 10 * time.Millisecond
		gap        = 40 * time.Millisecond
	)
	for _, tc := range []struct {
		name   string
		extend bool
	}{
		{"deliver", false},
		{"extend", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConsumer(10, 1)
			c.AckWaitMicros = ids.DurationMicrosOf(ackWait)
			c.MaxDeliver = 3
			e := newDualConsumerEnv(newTestSet().add(c), t0, 0)

			var existing commitrequest.Delivery
			if tc.extend {
				e.mustCommitDual(t, e.event(1, "a", ""))
				ds := e.deliverDual(t, c, 1)
				if len(ds) != 1 {
					t.Fatalf("delivered %d events, want 1", len(ds))
				}
				existing = ds[0]
			} else {
				// Warm up tenant "a" and the consumer scheduler so deliver
				// runs in the same decide call as promoteDue without a retry.
				e.mustCommitDual(t, e.event(1, "a", ""))
				ds := e.deliverDual(t, c, 1)
				if len(ds) != 1 {
					t.Fatalf("warmup delivered %d events, want 1", len(ds))
				}
				if err := e.settle(t, c, ds[0], commitrequest.SettleAck, 0, false); err != nil {
					t.Fatalf("warmup ACK failed: %v", err)
				}
			}

			schedTenant := "a"
			if tc.extend {
				schedTenant = "b"
			}
			sched := e.event(1, schedTenant, "")
			sched.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicrosOf(t0.Add(schedDelay))}
			e.mustCommitDual(t, sched)
			e.dclk.advanceBoth(schedDelay)

			fired := 0
			e.dclk.mu.Lock()
			e.dclk.onWall = func() time.Duration {
				if callerHasSuffix("(*Adjudicator).promoteDue") && callerHasSuffix("(*LeaderClock).Next") {
					fired++
					e.dclk.mono += gap
					return gap
				}
				return 0
			}
			e.dclk.mu.Unlock()

			var targetID [16]byte
			if tc.extend {
				if err := e.settle(t, c, existing, commitrequest.SettleExtend, 0, false); err != nil {
					t.Fatalf("EXTEND after promoteDue failed: %v", err)
				}
				targetID = existing.EventID
			} else {
				ds := e.deliverDual(t, c, 1)
				if len(ds) != 1 {
					t.Fatalf("delivered %d events after promoteDue, want 1", len(ds))
				}
				targetID = ds[0].EventID
			}
			e.dclk.mu.Lock()
			e.dclk.onWall = nil
			e.dclk.mu.Unlock()

			if fired != 1 {
				t.Fatalf("promoteDue LeaderClock.Next hook fired %d times, want 1", fired)
			}
			due := e.checkConsumer(t, c).mustInflight(t, targetID).DueAt
			wantDue := ids.EpochMicrosOf(t0.Add(schedDelay + gap + ackWait))
			if due != wantDue {
				t.Fatalf("DueAt = t0 + %v, want t0 + %v", due.Time().Sub(t0), wantDue.Time().Sub(t0))
			}

			e.dclk.advanceBoth(ackWait - gap)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, targetID); !f.Delivering() {
				t.Fatalf("delivery ended %v before DueAt after promoteDue (state %d)", due.Time().Sub(e.dclk.WallNow().Time()), f.State)
			}

			e.dclk.advanceBoth(gap - time.Nanosecond)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, targetID); !f.Delivering() {
				t.Fatalf("delivery ended 1ns before DueAt after promoteDue (state %d)", f.State)
			}

			e.dclk.advanceBoth(time.Nanosecond)
			e.mustCommitDual(t, commitrequest.ConsumerExpire{Stream: 1, Consumer: c.ID})
			if f, _ := e.checkConsumer(t, c).stateOf(t, targetID); f.State != consumerkey.StateRetryWaiting {
				t.Fatalf("at DueAt after promoteDue: state = %d, want RetryWaiting", f.State)
			}
		})
	}
}

func TestExpireDoesNotCommitBeforeDueAtWhenClockAdvancesAfterWall(t *testing.T) {
	const (
		ackWait = time.Second
		gap     = 40 * time.Millisecond
	)
	for _, tc := range []struct {
		name string
		op   commitrequest.StreamOp
	}{
		{"ConsumerExpire", commitrequest.ConsumerExpire{Stream: 1, Consumer: 10}},
		{"ConsumerDeliver", commitrequest.ConsumerDeliver{Stream: 1, Consumer: 10, Max: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConsumer(10, 1)
			c.AckWaitMicros = ids.DurationMicrosOf(ackWait)
			c.MaxDeliver = 3
			e := newDualConsumerEnv(newTestSet().add(c), t0, 0)
			e.mustCommitDual(t, e.event(1, "a", ""))
			ds := e.deliverDual(t, c, 1)
			if len(ds) != 1 {
				t.Fatalf("delivered %d events, want 1", len(ds))
			}
			due := e.checkConsumer(t, c).mustInflight(t, ds[0].EventID).DueAt

			// Stop gap before DueAt. Advance both W and M on the MonoNow read
			// that happens after LeaderClock.Next has already returned W.
			e.dclk.advanceBoth(ackWait - gap)
			afterWall := false
			fired := 0
			var expiryWall time.Time
			e.dclk.mu.Lock()
			e.dclk.onWall = func() time.Duration {
				if callerHasSuffix("(*LeaderClock).Next") {
					afterWall = true
					expiryWall = e.dclk.wall
				}
				return 0
			}
			e.dclk.onMono = func() {
				if afterWall {
					afterWall = false
					fired++
					e.dclk.wall = e.dclk.wall.Add(gap)
					e.dclk.mono += gap
				}
			}
			e.dclk.mu.Unlock()

			e.mustCommitDual(t, tc.op)
			e.dclk.mu.Lock()
			e.dclk.onWall = nil
			e.dclk.onMono = nil
			e.dclk.mu.Unlock()

			if fired != 1 {
				t.Fatalf("post-Wall MonoNow hook fired %d times, want 1", fired)
			}
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); !f.Delivering() {
				t.Fatalf("%s expired delivery at W=t0+%v before DueAt=t0+%v (state %d)", tc.name, expiryWall.Sub(t0), due.Time().Sub(t0), f.State)
			}

			// Now W and M are both at DueAt; the next call expires it.
			e.mustCommitDual(t, tc.op)
			if f, _ := e.checkConsumer(t, c).stateOf(t, ds[0].EventID); f.State != consumerkey.StateRetryWaiting {
				t.Fatalf("%s at DueAt: state = %d, want RetryWaiting", tc.name, f.State)
			}
		})
	}
}

func redrivenInDeliveryDual(t *testing.T, e *dualConsumerEnv, c Consumer) commitrequest.Delivery {
	t.Helper()
	e.mustCommitDual(t, e.event(1, "a", ""))
	ds := e.deliverDual(t, c, 1)
	if err := e.settle(t, c, ds[0], commitrequest.SettleTerm, 0, false); err != nil {
		t.Fatalf("TERM failed: %v", err)
	}
	e.mustCommitDual(t, e.redriveOf(t, c, ds...))
	again := e.deliverDual(t, c, 1)
	if len(again) != 1 || again[0].EventID != ds[0].EventID {
		t.Fatalf("redelivery after REDRIVE = %+v, want %x", again, ds[0].EventID)
	}
	return again[0]
}

func (s *consumerState) mustInflight(t *testing.T, id [16]byte) consumerkey.ConsumerInflight {
	t.Helper()
	f, _ := s.stateOf(t, id)
	return f
}

func mustPart(t *testing.T, tn keyspace.Tenant) []byte {
	t.Helper()
	part, err := streamkey.EncodeStreamTenantPart(tn)
	if err != nil {
		t.Fatal(err)
	}
	return part
}
