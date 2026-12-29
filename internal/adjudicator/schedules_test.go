package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// scheduleStart is the anchor of the Schedules of the tests: the time of
// their CREATE SCHEDULE.
var scheduleStart = time.Date(2026, time.December, 1, 9, 0, 0, 0, time.UTC)

// testSchedule returns the Schedule id whose cron expression is expr in
// UTC, with the anchor scheduleStart and the max_bytes of maxSize bytes.
func testSchedule(t *testing.T, id uint64, expr string, maxSize uint64) Consumer {
	t.Helper()
	rule, err := cron.Parse(expr, "UTC")
	if err != nil {
		t.Fatal(err)
	}
	return Consumer{
		ID: ids.ObjectID(id), Stream: logentry.StreamID(id), Start: ConsumerStartLatest, IsQueue: true, Name: testQualifiedIdent("public", "tick"),
		Limits:      commitrequest.StreamLimits{MaxSize: opt.Some[uint64](maxSize), IsQueue: true, IsSchedule: true},
		MaxInflight: 4, AckWaitMicros: ids.DurationMicros(time.Hour.Microseconds()), MaxDeliver: 5, MaxDefer: 3, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 8_000_000,
		Firing: ScheduleFiring{Cron: rule, AnchorMicros: ids.EpochMicros(scheduleStart.UnixMicro())},
	}
}

// scheduleEnv is a consumerEnv with the Schedule s, at the leader time
// scheduleStart, whose entries count in m.
func scheduleEnv(t *testing.T, s Consumer) (*consumerEnv, *countMetrics) {
	t.Helper()
	e := newConsumerEnv(newTestSet().add(s))
	m := &countMetrics{counts: map[uint64]ConsumerCounts{}, emitted: map[uint64]uint64{}}
	e.a.metrics, e.a.streams.cons.metrics = m, m
	e.clk.now = scheduleStart
	return e, m
}

// at sets the leader time to scheduleStart plus d.
func (e *consumerEnv) at(d time.Duration) { e.setNow(scheduleStart.Add(d)) }

func (e *consumerEnv) setNow(at time.Time) {
	e.clk.mu.Lock()
	defer e.clk.mu.Unlock()
	e.clk.now = at
}

// fire commits a ScheduleFire of s.
func (e *consumerEnv) fire(t *testing.T, s Consumer) Answer {
	t.Helper()
	return e.mustCommit(t, commitrequest.ScheduleFire{Schedule: s.ID})
}

// firingOf returns the state of the firing of s.
func (e *consumerEnv) firingOf(t *testing.T, s Consumer) streamkey.ScheduleState {
	t.Helper()
	v, _, err := e.cs.read(t.Context(), streamkey.ScheduleStateKey(s.ID), 0)
	if err != nil {
		t.Fatal(err)
	}
	raw, found := v.Get()
	if !found {
		return streamkey.ScheduleState{}
	}
	st, err := streamkey.DecodeScheduleState(raw)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// ticksOf returns the ticks of the stream of s that the Stream layer holds,
// in the order of their positions.
func (e *consumerEnv) ticksOf(t *testing.T, s Consumer) []logentry.StreamEvent {
	t.Helper()
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	var out []logentry.StreamEvent
	if st := e.cs.streams[s.Stream]; st != nil {
		for _, b := range st.events {
			ev, err := logentry.DecodeStreamEvent(b)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, ev)
		}
	}
	return out
}

// manual returns a TRIGGER SCHEDULE of s at the commit.
func (e *consumerEnv) manual(s Consumer) commitrequest.StreamEmit {
	e.ids++
	return commitrequest.StreamEmit{Stream: s.Stream, Name: s.Name, Limits: s.Limits, TickAtCommit: true,
		Event: logentry.StreamEvent{EventID: emitID(e.ids), HasTick: true, Trigger: logentry.TickManual}}
}

// schedMicros returns scheduleStart plus d in microseconds since the Unix epoch.
func schedMicros(d time.Duration) int64 { return scheduleStart.Add(d).UnixMicro() }

// wantFiring fails the test unless the state of the firing has the last
// counted time last, the skipped times missed and stillRunning, the reason
// of the last skipped time, and the wait.
func wantFiring(t *testing.T, st streamkey.ScheduleState, last int64, missed, stillRunning uint64, reason streamkey.ScheduleSkipReason, blocked streamkey.ScheduleBlockedReason) {
	t.Helper()
	if !st.HasLastScheduled || st.LastScheduledMicros != ids.EpochMicros(last) || st.SkippedMissedCount != missed || st.SkippedStillRunningCount != stillRunning ||
		st.LastSkipReason != reason || st.BlockedReason != blocked {
		t.Fatalf("the state of the firing is %+v, want the last time %d, %d missed and %d still running, the reason %d, and the wait %d",
			st, last, missed, stillRunning, reason, blocked)
	}
}

// A firing adds no tick before a scheduled time comes, and answers the next
// one. After three times passed, it adds one tick for the latest, with the
// leader time as its emitted_at and visible_at, counts the two others as
// 'MISSED', and answers the time after it. A firing at the same time again
// adds nothing and writes no entry.
func TestAFiringAddsOneTickForTheLatestTime(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, m := scheduleEnv(t, s)
	e.at(30 * time.Second)
	if ans := e.fire(t, s); ans.LSN != 0 || !ans.NextDue.Date.IsSome() || ans.NextDue.Date != opt.Some(ids.EpochMicros(schedMicros(time.Minute))) {
		t.Fatalf("a firing before the first time = %+v, want no entry and the next time %d", ans, schedMicros(time.Minute))
	}
	e.at(3*time.Minute + 10*time.Second)
	ans := e.fire(t, s)
	if len(ans.Emits) != 1 || !ans.NextDue.Date.IsSome() || ans.NextDue.Date != opt.Some(ids.EpochMicros(schedMicros(4*time.Minute))) {
		t.Fatalf("the firing after three times = %+v, want one tick and the next time %d", ans, schedMicros(4*time.Minute))
	}
	ticks := e.ticksOf(t, s)
	now := schedMicros(3*time.Minute + 10*time.Second)
	if len(ticks) != 1 || ticks[0].ScheduledAt != schedMicros(3*time.Minute) || ticks[0].Trigger != logentry.TickCron || ticks[0].EmittedAt != ids.EpochMicros(now) || ticks[0].VisibleAt != ids.EpochMicros(now) {
		t.Fatalf("the ticks are %+v, want one cron tick scheduled at %d and emitted at %d", ticks, schedMicros(3*time.Minute), now)
	}
	st := e.firingOf(t, s)
	wantFiring(t, st, schedMicros(3*time.Minute), 2, 0, streamkey.SkipMissed, streamkey.BlockedNone)
	if !st.HasLastAutoTick || st.LastAutoTickID != ticks[0].EventID || st.LastAutoTickSeq != ticks[0].Seq {
		t.Fatalf("the state of the firing has the last tick %v %x %d, want the tick %x %d", st.HasLastAutoTick, st.LastAutoTickID, st.LastAutoTickSeq, ticks[0].EventID, ticks[0].Seq)
	}
	if got := m.emittedInto(uint64(s.ID)); got != 1 {
		t.Fatalf("the metrics count %d ticks, want 1", got)
	}
	if got := m.skippedOf(uint64(s.ID)); got != (ScheduleSkips{Missed: 2}) {
		t.Fatalf("the metrics count the skipped times %+v, want 2 missed", got)
	}
	if ans := e.fire(t, s); ans.LSN != 0 || len(ans.Emits) != 0 || ans.NextDue.Date != opt.Some(ids.EpochMicros(schedMicros(4*time.Minute))) {
		t.Fatalf("a second firing at the same time = %+v, want no entry", ans)
	}
	e.checkConsumer(t, s)
}

// While the tick of the last firing is not settled, a firing adds no tick:
// it counts the latest time as 'STILL_RUNNING' and the others as 'MISSED',
// and moves the last counted time. The ACK of the tick says that a tick
// left, and the state forgets it, so the next firing adds a tick.
func TestAFiringSkipsWhileItsTickIsNotSettled(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, m := scheduleEnv(t, s)
	e.at(time.Minute)
	e.fire(t, s)
	ds := e.deliver(t, s, 1)
	if len(ds) != 1 {
		t.Fatalf("the delivery gave %d ticks, want 1", len(ds))
	}
	e.at(3*time.Minute + time.Second)
	if ans := e.fire(t, s); len(ans.Emits) != 0 || ans.NextDue.Date != opt.Some(ids.EpochMicros(schedMicros(4*time.Minute))) {
		t.Fatalf("a firing while the tick is in delivery = %+v, want no tick and the next time %d", ans, schedMicros(4*time.Minute))
	}
	st := e.firingOf(t, s)
	wantFiring(t, st, schedMicros(3*time.Minute), 1, 1, streamkey.SkipStillRunning, streamkey.BlockedNone)
	if got := m.skippedOf(uint64(s.ID)); got != (ScheduleSkips{Missed: 1, StillRunning: 1}) {
		t.Fatalf("the metrics count the skipped times %+v, want 1 missed and 1 still running", got)
	}
	r, err := streamkey.DecodeReceipt(ds[0].Receipt)
	if err != nil {
		t.Fatal(err)
	}
	ans := e.mustCommit(t, commitrequest.ConsumerSettle{Stream: s.Stream, Consumer: s.ID, EventID: r.EventID, SeekEpoch: uint64(r.SeekEpoch), Token: r.Token.Raw(), Action: commitrequest.SettleAck, LatestMicros: latestMicros})
	if !ans.TickLeft {
		t.Fatalf("the ACK of a tick = %+v, want TickLeft", ans)
	}
	if st := e.firingOf(t, s); st.HasLastAutoTick {
		t.Fatalf("after the ACK of the last tick, the state still has it: %+v", st)
	}
	e.at(4*time.Minute + time.Second)
	if ans := e.fire(t, s); len(ans.Emits) != 1 {
		t.Fatalf("the firing after the ACK = %+v, want one tick", ans)
	}
	e.checkConsumer(t, s)
}

// A tick that moved to the DLQ is settled for the firing, also after a
// REDRIVE brings it back, and a tick of TRIGGER SCHEDULE never holds the
// firing back: the next firings add their ticks.
func TestRedriveAndManualTicksDoNotHoldTheFiringBack(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	e.at(time.Minute)
	e.fire(t, s)
	ds := e.deliver(t, s, 1)
	if err := e.settle(t, s, ds[0], commitrequest.SettleTerm, 0, false); err != nil {
		t.Fatal(err)
	}
	if st := e.firingOf(t, s); st.HasLastAutoTick {
		t.Fatalf("after the TERM of the last tick, the state still has it: %+v", st)
	}
	e.mustCommit(t, e.redriveOf(t, s, ds[0]))
	e.mustCommit(t, e.manual(s))
	e.at(2 * time.Minute)
	if ans := e.fire(t, s); len(ans.Emits) != 1 {
		t.Fatalf("the firing with a redriven tick and a manual tick that wait = %+v, want one tick", ans)
	}
	if st := e.firingOf(t, s); st.SkippedStillRunningCount != 0 {
		t.Fatalf("the firing counted a time as still running: %+v", st)
	}
	e.checkConsumer(t, s)
}

// When the ticks that are not settled leave no room for a tick, a firing
// adds nothing and counts nothing: the first records the wait, and the
// next ones write no entry. The ACK of a tick makes room, and the next
// firing adds one tick for the latest time and counts the times before it
// as 'MISSED'.
func TestAFiringWaitsForRoom(t *testing.T) {
	tick := logentry.StreamEvent{HasTick: true}
	s := testSchedule(t, 7, "* * * * *", 2*tick.Size())
	e, _ := scheduleEnv(t, s)
	e.mustCommit(t, e.manual(s), e.manual(s))
	e.at(time.Minute)
	ans := e.fire(t, s)
	if len(ans.Emits) != 0 || ans.LSN == 0 || !ans.NextDue.IsZero() {
		t.Fatalf("the firing with no room = %+v, want an entry with no tick and no next time", ans)
	}
	st := e.firingOf(t, s)
	if st.BlockedReason != streamkey.BlockedBufferFull || st.HasLastScheduled || st.SkippedMissedCount != 0 {
		t.Fatalf("the state of the firing with no room is %+v, want the wait BUFFER_FULL and nothing counted", st)
	}
	e.at(3 * time.Minute)
	if ans := e.fire(t, s); ans.LSN != 0 {
		t.Fatalf("a second firing with no room = %+v, want no entry", ans)
	}
	ds := e.deliver(t, s, 1)
	if err := e.settle(t, s, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	if ans := e.fire(t, s); len(ans.Emits) != 1 {
		t.Fatalf("the firing after an ACK = %+v, want one tick", ans)
	}
	wantFiring(t, e.firingOf(t, s), schedMicros(3*time.Minute), 2, 0, streamkey.SkipMissed, streamkey.BlockedNone)
	e.checkConsumer(t, s)
}

// A paused Schedule does not fire, and answers no next time. A Schedule
// that the catalog does not have fires nothing either.
func TestAPausedScheduleDoesNotFire(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	s.Firing.Paused = true
	e, _ := scheduleEnv(t, s)
	e.at(5 * time.Minute)
	if ans := e.fire(t, s); ans.LSN != 0 || !ans.NextDue.IsZero() {
		t.Fatalf("the firing of a paused schedule = %+v, want nothing", ans)
	}
	if ans := e.mustCommit(t, commitrequest.ScheduleFire{Schedule: 99}); ans.LSN != 0 || !ans.NextDue.IsZero() {
		t.Fatalf("the firing of a schedule that the catalog does not have = %+v, want nothing", ans)
	}
	if got := e.ticksOf(t, s); len(got) != 0 {
		t.Fatalf("the paused schedule has the ticks %+v, want none", got)
	}
}

// liquidate commits a change of the catalog with the ScheduleLiquidate of
// s, with its rule, up to the time up.
func (e *consumerEnv) liquidate(t *testing.T, s Consumer, expr string, up int64) {
	t.Helper()
	version := e.a.catalog + 1
	op := commitrequest.ScheduleLiquidate{Schedule: s.ID, OldCron: expr, OldTimeZone: "UTC", OldAnchorMicros: s.Firing.AnchorMicros, UpToMicros: ids.EpochMicros(up)}
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot: e.j.last, Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("catalog"), Value: []byte{byte(version)}}},
		StreamOps: []commitrequest.StreamOp{op}, BaseCatalogVersion: ids.CatalogVersion(e.a.catalog), CatalogChange: opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(version))}),
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the change of the catalog with a liquidation = %+v, %v", ans, err)
	}
	e.a.Release(ans.Ticket)
	e.set.catalog = version
}

// A liquidation counts the times of the old rule that passed and that no
// tick took: all as 'MISSED' when the last tick is settled, and the latest
// as 'STILL_RUNNING' when it is not. It ends a wait, also with no time to
// count, and changes nothing with no time and no wait.
func TestALiquidationCountsTheTimesOfTheOldRule(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, m := scheduleEnv(t, s)
	e.at(time.Minute)
	e.fire(t, s)
	e.at(4*time.Minute + time.Second)
	e.liquidate(t, s, "* * * * *", schedMicros(4*time.Minute+time.Second))
	wantFiring(t, e.firingOf(t, s), schedMicros(4*time.Minute), 2, 1, streamkey.SkipStillRunning, streamkey.BlockedNone)
	ds := e.deliver(t, s, 1)
	if err := e.settle(t, s, ds[0], commitrequest.SettleAck, 0, false); err != nil {
		t.Fatal(err)
	}
	e.at(6*time.Minute + time.Second)
	e.liquidate(t, s, "* * * * *", schedMicros(6*time.Minute+time.Second))
	wantFiring(t, e.firingOf(t, s), schedMicros(6*time.Minute), 4, 1, streamkey.SkipMissed, streamkey.BlockedNone)
	if got := m.skippedOf(uint64(s.ID)); got != (ScheduleSkips{Missed: 4, StillRunning: 1}) {
		t.Fatalf("the metrics count the skipped times %+v, want 4 missed and 1 still running", got)
	}
	last := e.j.last
	e.liquidate(t, s, "* * * * *", schedMicros(6*time.Minute+time.Second))
	if e.j.last != last+1 {
		t.Fatalf("the liquidation with nothing to count appended %d entries, want only the change of the catalog", e.j.last-last)
	}
	wantFiring(t, e.firingOf(t, s), schedMicros(6*time.Minute), 4, 1, streamkey.SkipMissed, streamkey.BlockedNone)
}

// A liquidation ends the wait for room with no time to count.
func TestALiquidationEndsTheWait(t *testing.T) {
	tick := logentry.StreamEvent{HasTick: true}
	s := testSchedule(t, 7, "0 * * * *", tick.Size())
	e, _ := scheduleEnv(t, s)
	e.mustCommit(t, e.manual(s))
	e.at(time.Hour)
	e.fire(t, s)
	if st := e.firingOf(t, s); st.BlockedReason != streamkey.BlockedBufferFull {
		t.Fatalf("the state of the firing with no room is %+v, want the wait BUFFER_FULL", st)
	}
	e.liquidate(t, s, "0 * * * *", schedMicros(time.Hour))
	wantFiring(t, e.firingOf(t, s), schedMicros(time.Hour), 1, 0, streamkey.SkipMissed, streamkey.BlockedNone)
}

// ScheduleLiquidate belongs to a change of the catalog alone, and
// ScheduleFire runs alone in its request.
func TestTheOperationsOfASchedulePlaceThemselves(t *testing.T) {
	s := testSchedule(t, 7, "* * * * *", 1<<20)
	e, _ := scheduleEnv(t, s)
	if _, err := e.commitOps(t, commitrequest.ScheduleLiquidate{Schedule: s.ID, OldCron: "* * * * *", OldTimeZone: "UTC"}); err == nil {
		t.Fatal("a liquidation outside a change of the catalog committed")
	}
	if _, err := e.commitOps(t, commitrequest.ScheduleFire{Schedule: s.ID}, e.manual(s)); err == nil {
		t.Fatal("a firing with another operation committed")
	}
}
