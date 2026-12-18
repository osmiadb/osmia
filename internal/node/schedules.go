package node

import (
	"context"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The automatic firing of the Schedules runs in the pass of the transitions,
// on the Global Shard, after the transitions of the Streams and of the
// Consumers of the shard. For each Schedule that is not paused, the pass
// reads the state of its firing and finds its next scheduled time. A time
// after the leader time is pending for the pass. For a time that came, the
// pass commits one ScheduleFire, once in the pass: the Adjudicator decides
// what the firing does at the leader time of its entry, as its package
// documentation says, and the answer gives the next scheduled time, which
// is pending for the pass. A request of TRIGGER SCHEDULE or of a settlement
// can run first, so no read of the pass would see that time.
//
// A firing that waits for room writes nothing, and the pass tries it again
// at its next run. A settlement that makes room wakes the pass: the answer
// of its commit says that a tick left. The apply of an entry that puts the
// definition of a Schedule wakes the pass too, so a RESUME SCHEDULE, or an
// ALTER SCHEDULE that gives a new rule or more room, takes effect also when
// its caller stopped waiting for the sync of the catalog.
//
// With the defect defectScheduleFiresBeforeScheduledAt, the pass commits a
// ScheduleFire also for a time after the leader time, once in the pass, so
// that the Adjudicator adds a tick before its scheduled time. With the
// defect defectScheduleFiresWhilePaused, the pass fires a paused Schedule
// too, so that the Adjudicator adds a tick while the Schedule is paused.

// syncSchedules catches the Global Shard up with the last catalog version
// of the Meta Shard that changed the definition of a Schedule. The Global
// Shard fires the Schedules of its own catalog, and a client that changes
// one need not send a request to the Global Shard after it: a CREATE
// SCHEDULE fires from its commit, and a DROP SCHEDULE stops its firing.
func (n *Node) syncSchedules(ctx context.Context) error {
	target := n.syncer.scheduleVersion()
	if n.global.catalogVersion() >= target {
		return nil
	}
	return n.syncer.SyncShardsTo(ctx, target, n.global.id)
}

// scheduleTransition runs the firing of the first Schedule of the Global
// Shard sh whose next scheduled time came at the leader time now, as the
// state v shows it, and that the pass did not fire. It reports false when
// there is none.
func (n *Node) scheduleTransition(ctx context.Context, sh *shardUnit, v *statemachine.View, now ids.EpochMicros) (bool, error) {
	if sh != n.global {
		return false, nil
	}
	p := &n.transitions
	set, err := sh.consumers.at(v)
	if err != nil {
		return false, err
	}
	for _, id := range set.schedules {
		c := set.consumers[id]
		if c.Firing.Paused && !defectOn(defectScheduleFiresWhilePaused) {
			continue
		}
		st, err := readScheduleState(v, id)
		if err != nil {
			return false, err
		}
		next, ok := c.Firing.Next(st)
		switch {
		case !ok:
		case next > now && !defectOn(defectScheduleFiresBeforeScheduledAt):
			p.pend(next)
		default:
			if w := (passWork{scheduleFireWork, id}); !p.finished(w) {
				return true, n.fireSchedule(ctx, sh, id, w)
			}
		}
	}
	return false, nil
}

// fireSchedule commits one ScheduleFire of the Schedule id on sh, and
// finishes the work w: the pass fires a Schedule once. The next scheduled
// time of the answer is pending for the pass.
func (n *Node) fireSchedule(ctx context.Context, sh *shardUnit, id ids.ObjectID, w passWork) error {
	n.transitions.finish(w)
	ans, err := n.consumerCommit(ctx, sh, commitrequest.ScheduleFire{Schedule: id})
	if err != nil {
		return err
	}
	if due, ok := ans.NextDue.Get(); ok {
		n.transitions.pend(due)
	}
	return nil
}

// readScheduleState returns the state of the firing of the Schedule id in
// v, or the zero state when it has none.
func readScheduleState(v *statemachine.View, id ids.ObjectID) (streamkey.ScheduleState, error) {
	value, found, err := v.Get(streamkey.ScheduleStateKey(id))
	if err != nil || !found {
		return streamkey.ScheduleState{}, err
	}
	return streamkey.DecodeScheduleState(value)
}

// overdue returns how long the firing c, whose state is st, has waited for
// its next scheduled time at now: 0 while it is paused, and while no time
// that came waits.
func overdue(c adjudicator.Consumer, st streamkey.ScheduleState, now time.Time) time.Duration {
	if c.Firing.Paused {
		return 0
	}
	next, ok := c.Firing.Next(st)
	if !ok {
		return 0
	}
	return max(0, now.Sub(time.UnixMicro(int64(next))))
}
