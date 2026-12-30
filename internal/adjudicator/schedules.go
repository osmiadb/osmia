package adjudicator

import (
	"fmt"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The automatic firing of a Schedule runs on the Global Shard, in the
// entries of ScheduleFire and ScheduleLiquidate. The state of the firing of
// each Schedule is the key of the kind schedule_state with its object ID, a
// keyspace.ScheduleState: the last scheduled time that the firing counted,
// the skipped times by reason, the wait for room, and the last tick that
// the firing added. The entry that adds a tick writes that state too, so a
// new leader never adds a second tick for a scheduled time.
//
// The firing counts the scheduled times after its baseline: the latest of
// the anchor of the Schedule (the commit of its CREATE, of the last ALTER
// that changed its rule, or of its last RESUME), the last RESUME BACKGROUND
// commit time, and the last counted time. When the wall clock steps
// strictly behind a planned time before the stored baseline, the firing
// resets the baseline to the current date and records which anchor, resume
// time, and counted time that reset replaced; changing the anchor or resume
// time later leaves any still-unchanged replaced component suppressed. A
// ScheduleFire at the date now finds the scheduled times in (baseline, now]:
//
//   - With none, or while the Schedule is paused, it writes nothing.
//   - While disk space is full (DISK_FULL), it adds no tick and counts
//     nothing: it records the wait 'DISK_FULL' once, and a later
//     ScheduleFire after disk recovery proceeds with the rules below.
//   - When the last tick of the firing is not settled, it adds no tick,
//     counts the latest time as 'STILL_RUNNING' and the others as
//     'MISSED', and moves the last counted time to the latest one.
//   - When the ticks that are not settled leave no room for a tick, it adds
//     no tick and counts nothing: it records the wait 'BUFFER_FULL' once,
//     and a later ScheduleFire adds the tick when a settlement made room.
//   - Otherwise it adds one tick for the latest time, counts the others as
//     'MISSED', ends a wait, and records the tick as the last tick of the
//     firing.
//
// The answer has the next scheduled time after the last counted one, unless
// the firing waits or the Schedule is paused: the pass that submits the
// requests needs it when another request fired first.
//
// The last tick of the firing is not settled while the key of the tick
// among the unsettled ticks, by its sequence number, holds its event ID.
// When that tick is settled or moves to the DLQ, the state forgets it: a
// tick that REDRIVE brings back from the DLQ, and a tick of TRIGGER
// SCHEDULE, never hold the firing back.
//
// A change of the catalog that pauses a Schedule, or that changes its cron
// expression or its time zone, has a ScheduleLiquidate in the entry of the
// change. It counts the times of the old rule that passed before the change
// and that no tick took, as a ScheduleFire that adds no tick would, and
// ends a wait.

// ScheduleFiring is the automatic firing of a Schedule, as one catalog
// version has it: the parsed cron expression in its time zone, whether
// PAUSE SCHEDULE stopped it, and its anchor in microseconds since the Unix
// epoch.
type ScheduleFiring struct {
	Cron         cron.Schedule
	Paused       bool
	AnchorMicros ids.EpochMicros
}

// Next returns the next scheduled time of the firing f whose state is st and
// whose instance resume time is resume at date now. ok is false when no time
// comes. A time that is not after now is due, or waits for room.
func (f ScheduleFiring) Next(st streamkey.ScheduleState, resume opt.Val[ids.EpochMicros], now ids.EpochMicros) (next ids.EpochMicros, ok bool) {
	next, _, ok = f.NextAt(st, resume, now)
	return next, ok
}

// NextAt is Next and also reports whether now stepped strictly behind a
// planned time before the stored baseline so that ScheduleFire must persist
// the reset in ScheduleState.
func (f ScheduleFiring) NextAt(st streamkey.ScheduleState, resume opt.Val[ids.EpochMicros], now ids.EpochMicros) (next ids.EpochMicros, reset, ok bool) {
	base, reset := streamkey.ScheduleBase(f.Cron, f.AnchorMicros, resume, st, now)
	next, ok = cronNext(f.Cron, base)
	return next, reset, ok
}

// cronNext returns the first scheduled time of s after after, as
// cron.Schedule.Next does in microseconds since the Unix epoch.
func cronNext(s cron.Schedule, after ids.EpochMicros) (ids.EpochMicros, bool) {
	next, ok := s.Next(int64(after))
	return ids.EpochMicros(next), ok
}

// cronAdvance counts the scheduled times of s after after and up to upTo, as
// cron.Schedule.Advance does in microseconds since the Unix epoch.
func cronAdvance(s cron.Schedule, after, upTo ids.EpochMicros) (uint64, ids.EpochMicros) {
	count, last := s.Advance(int64(after), int64(upTo))
	return count, ids.EpochMicros(last)
}

// ScheduleSkips is the number of the scheduled times that the firing of a
// Schedule skipped, by reason.
type ScheduleSkips struct {
	Missed, StillRunning uint64
}

// runFiring is the state of the firing of one Schedule as a run changes it.
type runFiring struct {
	key   []byte
	state streamkey.ScheduleState
}

// scheduleDecider holds per-run Schedule firing and liquidation state.
type scheduleDecider struct {
	kv       *kvstage.Stage
	now      ids.EpochMicros
	set      ConsumerSet
	newID    func() uuid.UUID
	diskFull func() bool
	str      scheduleStreamHooks
	leave    func(DeadlineKind, ids.EpochMicros)

	firings  map[ids.ObjectID]*runFiring
	skipped  map[ids.ObjectID]ScheduleSkips
	tickGone bool
}

// firing returns the state of the firing of the Schedule id in the run.
func (d *scheduleDecider) firing(id ids.ObjectID) kvstage.Step[*runFiring] {
	if f, in := d.firings[id]; in {
		return kvstage.Ready(f)
	}
	key := streamkey.ScheduleStateKey(id)
	val, ab, ok := d.kv.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[*runFiring]()
	}
	f := &runFiring{key: key}
	if v, found := val.Get(); found {
		st, err := streamkey.DecodeScheduleState(v)
		if err != nil {
			return kvstage.Fault[*runFiring](fmt.Errorf("schedule %d: %w", id, err))
		}
		f.state = st
	}
	if d.firings == nil {
		d.firings = map[ids.ObjectID]*runFiring{}
	}
	d.firings[id] = f
	return kvstage.Ready(f)
}

// putFiring writes the state of the firing f.
func (d *scheduleDecider) putFiring(f *runFiring) {
	d.kv.PutConflict(f.key, streamkey.EncodeScheduleState(f.state), false)
}

// skip counts missed and stillRunning skipped times of the Schedule id in f,
// moves its last counted time (and active reset baseline) to last, and sets
// the reason of the last skipped time.
func (d *scheduleDecider) skip(id ids.ObjectID, f *runFiring, last ids.EpochMicros, missed, stillRunning uint64) {
	st := &f.state
	st.HasLastScheduled, st.LastScheduledMicros = true, last
	if st.HasResetBase {
		st.ResetBaseMicros = last
	}
	st.SkippedMissedCount += missed
	st.SkippedStillRunningCount += stillRunning
	switch {
	case stillRunning > 0:
		st.LastSkipReason = streamkey.SkipStillRunning
	case missed > 0:
		st.LastSkipReason = streamkey.SkipMissed
	}
	if missed+stillRunning > 0 {
		if d.skipped == nil {
			d.skipped = map[ids.ObjectID]ScheduleSkips{}
		}
		s := d.skipped[id]
		s.Missed += missed
		s.StillRunning += stillRunning
		d.skipped[id] = s
	}
}

// stillRunning reports whether the last tick of the firing of the Schedule
// id, which st holds, is not settled.
func (d *scheduleDecider) stillRunning(id ids.ObjectID, st streamkey.ScheduleState) kvstage.Step[bool] {
	if !st.HasLastAutoTick {
		return kvstage.Ready(false)
	}
	key, err := consumerkey.ConsumerUnsettledKey(id, keyspace.NoTenant(), consumerkey.BandInStream, st.LastAutoTickSeq)
	if err != nil {
		return kvstage.Fault[bool](err)
	}
	val, ab, ok := d.kv.Lookup(key).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	v, found := val.Get()
	if !found {
		return kvstage.Ready(false)
	}
	u, err := consumerkey.DecodeConsumerUnsettled(v)
	if err != nil {
		return kvstage.Fault[bool](fmt.Errorf("schedule %d: %w", id, err))
	}
	return kvstage.Ready(u.EventID == st.LastAutoTickID)
}

// fire runs the automatic firing of the Schedule of op at the leader time
// of the run, as the package documentation says. It does nothing when the
// catalog of the run has no such Schedule.
func (d *scheduleDecider) fire(op commitrequest.ScheduleFire) kvstage.Step[struct{}] {
	def, found := d.set.Consumer(op.Schedule)
	if !found || !def.Limits.IsSchedule || def.Stream != logentry.StreamID(op.Schedule) {
		return kvstage.Ready(struct{}{})
	}
	if d.set.BackgroundPaused() && !defectOn(defectBackgroundPausedIgnored) {
		return kvstage.Ready(struct{}{})
	}
	fd := def.Firing
	if fd.Paused && !defectOn(defectFiresWhilePaused) {
		return kvstage.Ready(struct{}{})
	}
	d.str.ensureStream(def.Stream)
	f, ab, ok := d.firing(op.Schedule).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	resume := d.set.ScheduleResumeMicros()
	base, reset := streamkey.ScheduleBase(fd.Cron, fd.AnchorMicros, resume, f.state, d.now)
	clearedReset := false
	if reset {
		f.state.SetReset(d.now, fd.AnchorMicros, resume)
	} else if f.state.HasResetBase && streamkey.RawScheduleBase(fd.AnchorMicros, resume, f.state) == base {
		f.state.ClearReset()
		clearedReset = true
	}
	count, latest := cronAdvance(fd.Cron, base, d.now)
	if count == 0 && defectOn(defectFiresBeforeScheduledAt) {
		if next, ok := cronNext(fd.Cron, base); ok {
			count, latest = 1, next
		}
	}
	if count == 0 {
		if reset || clearedReset {
			d.putFiring(f)
		}
		if next, ok := cronNext(fd.Cron, base); ok {
			d.leave(DeadlineScheduleFire, next)
		}
		return kvstage.Ready(struct{}{})
	}
	if d.diskFull != nil && d.diskFull() {
		if defectOn(defectScheduleSkipsWhenDiskFull) {
			d.skipWhenFull(op.Schedule, f, fd, latest, count)
			return kvstage.Ready(struct{}{})
		}
		if f.state.BlockedReason != streamkey.BlockedDiskFull {
			f.state.BlockedReason = streamkey.BlockedDiskFull
			d.putFiring(f)
			testport.Scene(testport.ScheduleBlockedDiskFull)
		}
		return kvstage.Ready(struct{}{})
	}
	running, ab, ok := d.stillRunning(op.Schedule, f.state).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if running && !defectOn(defectFiresWhileStillRunning) {
		d.skip(op.Schedule, f, latest, count-1, 1)
		f.state.ReconcileReset(fd.AnchorMicros, resume, latest)
		f.state.BlockedReason = streamkey.BlockedNone
		d.putFiring(f)
		d.leaveAfter(fd, latest)
		return kvstage.Ready(struct{}{})
	}
	used, ab, ok := d.str.shardEvents(def.Stream).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	tick := logentry.StreamEvent{HasTick: true, Trigger: logentry.TickCron}
	most, _ := def.Limits.MaxSize.Get()
	if !fits(used, tick.Size(), most) {
		if defectOn(defectSkipsWhenBufferFull) {
			d.skipWhenFull(op.Schedule, f, fd, latest, count)
			return kvstage.Ready(struct{}{})
		}
		if f.state.BlockedReason != streamkey.BlockedBufferFull {
			f.state.BlockedReason = streamkey.BlockedBufferFull
			d.putFiring(f)
		}
		return kvstage.Ready(struct{}{})
	}
	times := []ids.EpochMicros{latest}
	if defectOn(defectFiresOverdueBacklog) && count > 1 {
		times = overdueTicks(fd, base, latest)
		count = uint64(len(times))
	}
	for _, at := range times {
		tick.EventID, tick.ScheduledAt = [16]byte(d.newID()), int64(at)
		if _, ab, ok := d.str.emit(commitrequest.StreamEmit{Stream: def.Stream, Name: def.Name, Limits: def.Limits, Event: tick}).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	emitted := d.str.lastEmit()
	prevState := f.state
	d.skip(op.Schedule, f, latest, count-uint64(len(times)), 0)
	f.state.ReconcileReset(fd.AnchorMicros, resume, latest)
	if defectOn(defectReplaysLastScheduled) {
		f.state.HasLastScheduled, f.state.LastScheduledMicros = prevState.HasLastScheduled, prevState.LastScheduledMicros
		f.state.HasResetBase, f.state.ResetBaseMicros = prevState.HasResetBase, prevState.ResetBaseMicros
		f.state.ReplacedAnchorMicros = prevState.ReplacedAnchorMicros
		f.state.HasReplacedResume, f.state.ReplacedResumeMicros = prevState.HasReplacedResume, prevState.ReplacedResumeMicros
	}
	f.state.BlockedReason = streamkey.BlockedNone
	f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = true, emitted.EventID, emitted.Seq
	d.putFiring(f)
	d.leaveAfter(fd, latest)
	return kvstage.Ready(struct{}{})
}

// leaveAfter records the next scheduled time of the firing fd after the
// time at, when one comes.
func (d *scheduleDecider) leaveAfter(fd ScheduleFiring, at ids.EpochMicros) {
	if next, ok := cronNext(fd.Cron, at); ok {
		d.leave(DeadlineScheduleFire, next)
	}
}

// liquidate counts the scheduled times of the old rule of op that passed up
// to op.UpToMicros and that no tick took, and ends the wait of the firing,
// as the package documentation says.
func (d *scheduleDecider) liquidate(op commitrequest.ScheduleLiquidate) kvstage.Step[struct{}] {
	old, err := cron.Parse(op.OldCron, op.OldTimeZone)
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("schedule %d has the old cron expression %q in the time zone %q: %w", op.Schedule, op.OldCron, op.OldTimeZone, err))
	}
	d.str.ensureStream(logentry.StreamID(op.Schedule))
	f, ab, ok := d.firing(op.Schedule).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	changed := f.state.BlockedReason != streamkey.BlockedNone
	f.state.BlockedReason = streamkey.BlockedNone
	if count, latest := cronAdvance(old, streamkey.StoredScheduleBase(op.OldAnchorMicros, d.set.ScheduleResumeMicros(), f.state), op.UpToMicros); count > 0 {
		running, ab, ok := d.stillRunning(op.Schedule, f.state).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if running {
			d.skip(op.Schedule, f, latest, count-1, 1)
		} else {
			d.skip(op.Schedule, f, latest, count, 0)
		}
		changed = true
	}
	if changed {
		d.putFiring(f)
	}
	return kvstage.Ready(struct{}{})
}

// tickLeft records that the tick of the Schedule id with the sequence number
// seq left the ticks that are not settled: the state of the firing forgets
// it when it is the last tick of the firing.
func (d *scheduleDecider) tickLeft(id ids.ObjectID, seq ids.StreamSeq) kvstage.Step[struct{}] {
	d.tickGone = true
	f, ab, ok := d.firing(id).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if f.state.HasLastAutoTick && f.state.LastAutoTickSeq == seq {
		f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = false, [16]byte{}, 0
		d.putFiring(f)
	}
	return kvstage.Ready(struct{}{})
}
