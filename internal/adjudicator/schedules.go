package adjudicator

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cron"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The automatic firing of a Schedule runs on the Global Shard, in the
// entries of ScheduleFire and ScheduleLiquidate. The state of the firing of
// each Schedule is the key of the kind schedule_state with its object ID, a
// keyspace.ScheduleState: the last scheduled time that the firing counted,
// the skipped times by reason, the wait for room, and the last tick that
// the firing added. The entry that adds a tick writes that state too, so a
// new leader never adds a second tick for a scheduled time.
//
// The firing counts the scheduled times after its baseline: the anchor of
// the Schedule (the commit of its CREATE, of the last ALTER that changed its
// rule, or of its last RESUME), or the last counted time when that is
// later. A ScheduleFire at the leader time now finds the scheduled times in
// (baseline, now]:
//
//   - With none, or while the Schedule is paused, it writes nothing.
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

// The defects of the test-only build in the automatic firing. With
// defectFiresBeforeScheduledAt, a firing with no time that passed adds a
// tick for the next time, before it comes. With defectReplaysLastScheduled,
// a firing that adds a tick does not move the last counted time, so the
// next firing adds a tick for the same time again. With
// defectFiresOverdueBacklog, a firing adds a tick for each time that passed,
// and counts none as missed. With defectSkipsWhenBufferFull, a firing with
// no room counts the times as missed in place of waiting. With
// defectFiresWhilePaused, a firing ignores the pause. With
// defectFiresWhileStillRunning, a firing ignores the last tick that is not
// settled. With defectRedriveOrManualBlocks, a tick of TRIGGER SCHEDULE or
// of REDRIVE becomes the last tick of the firing, which holds the next
// firing back.
const (
	defectFiresBeforeScheduledAt = "schedule_fires_before_scheduled_at"
	defectReplaysLastScheduled   = "schedule_replays_last_scheduled_at"
	defectFiresOverdueBacklog    = "schedule_fires_overdue_backlog"
	defectSkipsWhenBufferFull    = "schedule_skips_when_buffer_full"
	defectFiresWhilePaused       = "schedule_fires_while_paused"
	defectFiresWhileStillRunning = "schedule_fires_while_still_running"
	defectRedriveOrManualBlocks  = "schedule_redrive_or_manual_blocks_still_running"
)

// maxBacklogTicks bounds the ticks of one firing with
// defectFiresOverdueBacklog.
const maxBacklogTicks = 100

// ScheduleFiring is the automatic firing of a Schedule, as one catalog
// version has it: the parsed cron expression in its time zone, whether
// PAUSE SCHEDULE stopped it, and its anchor in microseconds since the Unix
// epoch.
type ScheduleFiring struct {
	Cron         cron.Schedule
	Paused       bool
	AnchorMicros int64
}

// Next returns the next scheduled time of the firing f whose state is st:
// the first time of its cron expression after the anchor and after the last
// counted time. ok is false when no time comes. A time that is not after
// the leader time is due, or waits for room.
func (f ScheduleFiring) Next(st keyspace.ScheduleState) (next int64, ok bool) {
	return f.Cron.Next(baseline(f.AnchorMicros, st))
}

// ScheduleSkips is the number of the scheduled times that the firing of a
// Schedule skipped, by reason.
type ScheduleSkips struct {
	Missed, StillRunning uint64
}

// runFiring is the state of the firing of one Schedule as a run changes it.
type runFiring struct {
	key   []byte
	state keyspace.ScheduleState
}

// firing returns the state of the firing of the Schedule id in the run. ok
// is false when the run does not have it.
func (r *streamRun) firing(id uint64) (*runFiring, bool) {
	if f, in := r.firings[id]; in {
		return f, true
	}
	key := keyspace.ScheduleStateKey(id)
	v, found, ok := r.lookup(key)
	if !ok {
		return nil, false
	}
	f := &runFiring{key: key}
	if found {
		st, err := keyspace.DecodeScheduleState(v)
		if err != nil {
			r.err = fmt.Errorf("schedule %d: %w", id, err)
			return nil, false
		}
		f.state = st
	}
	if r.firings == nil {
		r.firings = map[uint64]*runFiring{}
	}
	r.firings[id] = f
	return f, true
}

// putFiring writes the state of the firing f.
func (r *streamRun) putFiring(f *runFiring) {
	r.cput(f.key, keyspace.EncodeScheduleState(f.state))
}

// skip counts missed and stillRunning skipped times of the Schedule id in f,
// moves its last counted time to last, and sets the reason of the last
// skipped time.
func (r *streamRun) skip(id uint64, f *runFiring, last int64, missed, stillRunning uint64) {
	st := &f.state
	st.HasLastScheduled, st.LastScheduledMicros = true, last
	st.SkippedMissedCount += missed
	st.SkippedStillRunningCount += stillRunning
	switch {
	case stillRunning > 0:
		st.LastSkipReason = keyspace.SkipStillRunning
	case missed > 0:
		st.LastSkipReason = keyspace.SkipMissed
	}
	if missed+stillRunning > 0 {
		if r.skipped == nil {
			r.skipped = map[uint64]ScheduleSkips{}
		}
		s := r.skipped[id]
		s.Missed += missed
		s.StillRunning += stillRunning
		r.skipped[id] = s
	}
}

// baseline returns the time after which the firing counts the scheduled
// times: the anchor, or the last counted time when that is later.
func baseline(anchor int64, st keyspace.ScheduleState) int64 {
	if st.HasLastScheduled {
		return max(anchor, st.LastScheduledMicros)
	}
	return anchor
}

// stillRunning reports whether the last tick of the firing of the Schedule
// id, which st holds, is not settled. ok is false when the run does not have
// what it needs.
func (r *streamRun) stillRunning(id uint64, st keyspace.ScheduleState) (running, ok bool) {
	if !st.HasLastAutoTick {
		return false, true
	}
	key, err := keyspace.ConsumerUnsettledKey(id, keyspace.NoTenant(), keyspace.BandInStream, st.LastAutoTickSeq)
	if err != nil {
		r.err = err
		return false, false
	}
	v, found, ok := r.lookup(key)
	if !ok || !found {
		return false, ok
	}
	u, err := keyspace.DecodeConsumerUnsettled(v)
	if err != nil {
		r.err = fmt.Errorf("schedule %d: %w", id, err)
		return false, false
	}
	return u.EventID == st.LastAutoTickID, true
}

// fire runs the automatic firing of the Schedule of op at the leader time
// of the run, as the package documentation says. It does nothing when the
// catalog of the run has no such Schedule.
func (r *streamRun) fire(op commitrequest.ScheduleFire) error {
	def, found := r.set.Consumer(op.Schedule)
	if !found || !def.Limits.IsSchedule || def.Stream != logentry.StreamID(op.Schedule) {
		return nil
	}
	fd := def.Firing
	if fd.Paused && !consumerDefect(defectFiresWhilePaused) {
		return nil
	}
	s := r.stream(def.Stream)
	f, ok := r.firing(op.Schedule)
	if !ok {
		return nil
	}
	base := baseline(fd.AnchorMicros, f.state)
	count, latest := fd.Cron.Advance(base, r.now)
	if count == 0 && consumerDefect(defectFiresBeforeScheduledAt) {
		if next, ok := fd.Cron.Next(base); ok {
			count, latest = 1, next
		}
	}
	if count == 0 {
		if next, ok := fd.Cron.Next(base); ok {
			r.leave(next)
		}
		return nil
	}
	running, ok := r.stillRunning(op.Schedule, f.state)
	if !ok {
		return nil
	}
	if running && !consumerDefect(defectFiresWhileStillRunning) {
		r.skip(op.Schedule, f, latest, count-1, 1)
		f.state.BlockedReason = keyspace.BlockedNone
		r.putFiring(f)
		r.leaveAfter(fd, latest)
		return nil
	}
	if !r.shardStats(s) {
		return nil
	}
	tick := logentry.StreamEvent{HasTick: true, Trigger: logentry.TickCron}
	if _, used := s.shard.Events(); !fits(used, tick.Size(), def.Limits.MaxSize) {
		if consumerDefect(defectSkipsWhenBufferFull) {
			r.skip(op.Schedule, f, latest, count, 0)
			r.putFiring(f)
			r.leaveAfter(fd, latest)
			return nil
		}
		if f.state.BlockedReason != keyspace.BlockedBufferFull {
			f.state.BlockedReason = keyspace.BlockedBufferFull
			r.putFiring(f)
		}
		return nil
	}
	times := []int64{latest}
	if consumerDefect(defectFiresOverdueBacklog) && count > 1 {
		times = times[:0]
		for at := base; len(times) < maxBacklogTicks; {
			next, ok := fd.Cron.Next(at)
			if !ok || next > latest {
				break
			}
			times, at = append(times, next), next
		}
		count = uint64(len(times))
	}
	for _, at := range times {
		tick.EventID, tick.ScheduledAt = [16]byte(r.c.newID()), at
		if err := r.emit(commitrequest.StreamEmit{Stream: def.Stream, Name: def.Name, Limits: def.Limits, Event: tick}); err != nil || r.missing || r.err != nil {
			return err
		}
	}
	emitted := r.emits[len(r.emits)-1]
	had, last := f.state.HasLastScheduled, f.state.LastScheduledMicros
	r.skip(op.Schedule, f, latest, count-uint64(len(times)), 0)
	if consumerDefect(defectReplaysLastScheduled) {
		f.state.HasLastScheduled, f.state.LastScheduledMicros = had, last
	}
	f.state.BlockedReason = keyspace.BlockedNone
	f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = true, emitted.EventID, emitted.Seq
	r.putFiring(f)
	r.leaveAfter(fd, latest)
	return nil
}

// leaveAfter records the next scheduled time of the firing fd after the
// time at, when one comes.
func (r *streamRun) leaveAfter(fd ScheduleFiring, at int64) {
	if next, ok := fd.Cron.Next(at); ok {
		r.leave(next)
	}
}

// liquidate counts the scheduled times of the old rule of op that passed up
// to op.UpToMicros and that no tick took, and ends the wait of the firing,
// as the package documentation says.
func (r *streamRun) liquidate(op commitrequest.ScheduleLiquidate) error {
	old, err := cron.Parse(op.OldCron, op.OldTimeZone)
	if err != nil {
		return fmt.Errorf("schedule %d has the old cron expression %q in the time zone %q: %w", op.Schedule, op.OldCron, op.OldTimeZone, err)
	}
	r.stream(logentry.StreamID(op.Schedule))
	f, ok := r.firing(op.Schedule)
	if !ok {
		return nil
	}
	changed := f.state.BlockedReason != keyspace.BlockedNone
	f.state.BlockedReason = keyspace.BlockedNone
	if count, latest := old.Advance(baseline(op.OldAnchorMicros, f.state), op.UpToMicros); count > 0 {
		running, ok := r.stillRunning(op.Schedule, f.state)
		if !ok {
			return nil
		}
		if running {
			r.skip(op.Schedule, f, latest, count-1, 1)
		} else {
			r.skip(op.Schedule, f, latest, count, 0)
		}
		changed = true
	}
	if changed {
		r.putFiring(f)
	}
	return nil
}

// tickLeft records that the tick of the Schedule id with the sequence number
// seq left the ticks that are not settled: the state of the firing forgets
// it when it is the last tick of the firing. It returns false when the run
// does not have what it needs.
func (r *streamRun) tickLeft(id, seq uint64) bool {
	r.tickGone = true
	f, ok := r.firing(id)
	if !ok {
		return false
	}
	if f.state.HasLastAutoTick && f.state.LastAutoTickSeq == seq {
		f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = false, [16]byte{}, 0
		r.putFiring(f)
	}
	return true
}

// blockingTick makes the tick id with the sequence number seq, which TRIGGER
// SCHEDULE or REDRIVE gave the Schedule sched, the last tick of its firing,
// with defectRedriveOrManualBlocks. It returns false when the run does not
// have what it needs.
func (r *streamRun) blockingTick(sched uint64, id [16]byte, seq uint64) bool {
	if !consumerDefect(defectRedriveOrManualBlocks) {
		return true
	}
	f, ok := r.firing(sched)
	if !ok {
		return false
	}
	f.state.HasLastAutoTick, f.state.LastAutoTickID, f.state.LastAutoTickSeq = true, id, seq
	r.putFiring(f)
	return true
}
