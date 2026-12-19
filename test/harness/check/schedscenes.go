package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scenes of the scheduled events of a run on a server. The harness
// counts them from the history, the committed entries, the kills, and the
// jumps of the clock that it made: each is a situation that a client of the
// DB can see.
const (
	// SceneTimeAtCommit is an EMIT with VISIBLE AT whose time came during
	// its transaction: after the commit of the last batch that succeeded
	// before the request started, and not after the commit of the EMIT, so
	// that the event is visible at its commit.
	SceneTimeAtCommit = "visible_time_at_commit"
	// SceneCancelAndVisibility is a CANCEL that failed with RECEIPT_INVALID
	// because its event became visible after the commit of the last batch
	// that succeeded before the CANCEL started.
	SceneCancelAndVisibility = "cancel_and_visibility_race"
	// SceneNamedEmitsOverlap is a request with an EMIT with a name that
	// overlaps a request of another worker with an EMIT with the same name,
	// in the same Stream, with the same tenant ID or with none: each starts
	// before the other ends.
	SceneNamedEmitsOverlap = "named_emits_overlap"
	// SceneVisibleAfterKill is a scheduled event that a life that a kill
	// ended committed, and that a later life made visible: the first entry
	// in which it is visible is one that the server appended before the
	// entry of a batch of a later life, when it decided that batch.
	SceneVisibleAfterKill = "visible_after_kill"
	// SceneClockBackWhileScheduled is a jump of the clock of the operating
	// system of a server back while the server has a scheduled event: a
	// request that ended before the jump committed the event, and the event
	// is still scheduled at the commit of a request that started after the
	// jump.
	SceneClockBackWhileScheduled = "os_clock_back_while_scheduled"
	// SceneVisibleAtLimit is an event of an EMIT with VISIBLE AFTER the
	// longest period that it takes, 365 days, which committed.
	SceneVisibleAtLimit = "visible_after_limit_committed"
	// SceneVisibleBeyondLimit is an EMIT with VISIBLE AT or VISIBLE AFTER
	// past the limit of 365 days, which failed with INVALID_VALUE.
	SceneVisibleBeyondLimit = "visible_beyond_limit_rejected"
	// SceneEventCheckRejected is an EMIT whose event breaks the CHECK
	// constraint of its Stream, which failed with CHECK_VIOLATION.
	SceneEventCheckRejected = "event_check_rejected"
	// SceneCancelNamed is a CANCEL ON <stream|queue> NAMED that canceled an
	// event.
	SceneCancelNamed = "cancel_named"
)

// ScheduledSceneNames are the scenes of the scheduled events. A run of many
// faults on servers reaches each of them: a single run reaches only some of
// them.
var ScheduledSceneNames = []string{
	SceneTimeAtCommit, SceneCancelAndVisibility, SceneNamedEmitsOverlap, SceneVisibleAfterKill, SceneClockBackWhileScheduled,
	SceneVisibleAtLimit, SceneVisibleBeyondLimit, SceneEventCheckRejected, SceneCancelNamed,
}

// countScheduledScenes counts the scenes of the scheduled events that the
// history and the committed entries show.
func (c *TxChecker) countScheduledScenes() error {
	s := Scenes{SceneTimeAtCommit: 0, SceneCancelAndVisibility: 0, SceneNamedEmitsOverlap: 0, SceneVisibleAtLimit: 0, SceneVisibleBeyondLimit: 0, SceneEventCheckRejected: 0, SceneCancelNamed: c.streams.namedCancels}
	for _, ce := range c.streams.byID {
		if ce.event.VisibleAt-ce.event.EmittedAt == workload.VisibleLimit.Microseconds() {
			s[SceneVisibleAtLimit]++
		}
	}
	done := c.done()
	for i, op := range c.ops {
		if r := op.Request; r != nil && !r.Planned && op.Outcome == history.Fail {
			if failsWith, hasFail := r.FailsWith.Get(); hasFail && op.Reason == failsWith {
				switch failsWith {
				case reasons.InvalidValue.Reason():
					s[SceneVisibleBeyondLimit]++
				case reasons.CheckViolation.Reason():
					s[SceneEventCheckRejected]++
				}
			}
		}
		at := c.committed[i]
		emits := op.Outcome == history.OK && len(at) == 1 && len(c.streams.appended[at[0]]) > 0
		cancels := op.Outcome == history.Fail && op.Reason == reasons.ReceiptInvalid.Reason()
		if !emits && !cancels {
			continue
		}
		lower, _, _ := c.window(i, done)
		if emits && lower > 0 {
			n, err := c.timesAtCommit(i, at[0], lower)
			if err != nil {
				return err
			}
			s[SceneTimeAtCommit] += n
		}
		if cancels && c.cancelLost(i, lower) {
			s[SceneCancelAndVisibility]++
		}
	}
	s[SceneNamedEmitsOverlap] = c.namedEmitsOverlap()
	c.findings.AddScenes(s)
	return nil
}

// timesAtCommit returns the number of the events of the EMIT statements
// with VISIBLE AT of operation i, committed at lsn, whose time is after the
// leader time of the commit at lower and not after their commit.
func (c *TxChecker) timesAtCommit(i int, lsn, lower logentry.LSN) (uint64, error) {
	want, _, err := c.batchEvents(i)
	if err != nil {
		return 0, err
	}
	from := c.leaderTime[lower].UnixMicro()
	var n uint64
	for _, w := range want {
		if !w.vis.at || w.step < 0 || w.vis.micros <= from {
			continue
		}
		k := slices.IndexFunc(c.streams.appended[lsn], func(ce *committedEvent) bool { return ce.payload() == w.payload })
		if k >= 0 && w.vis.micros <= c.streams.appended[lsn][k].event.EmittedAt {
			n++
		}
	}
	return n, nil
}

// cancelLost reports whether operation i, which failed with
// RECEIPT_INVALID, has a CANCEL of an event that became visible after the
// commit at lower.
func (c *TxChecker) cancelLost(i int, lower logentry.LSN) bool {
	op := c.ops[i]
	for j, s := range c.statements[i] {
		cs, ok := s.(*syntax.Cancel)
		if !ok {
			continue
		}
		text, ok := cancelOf(cs, op.Request.Steps()[j].Params)
		if !ok {
			continue
		}
		r, err := streamkey.DecodeReceipt(text)
		if err != nil {
			continue
		}
		if ce := c.streams.byID[r.EventID]; ce != nil && ce.heldAt > lower && ce.unschedAt == ce.heldAt {
			return true
		}
	}
	return false
}

// emitName is a name of an event that a request emits, in the Stream of
// its name, with the tenant ID of the request.
type emitName struct {
	stream, tenant, name string
}

// emitNames returns the names of the events that operation i emits.
func (c *TxChecker) emitNames(i int) []emitName {
	op := c.ops[i]
	var out []emitName
	for j, s := range c.statements[i] {
		e, ok := s.(*syntax.Emit)
		if !ok || e.Visibility == nil || e.Visibility.Named == nil {
			continue
		}
		opTn, _ := op.Request.Tenant.Get()
		if w, err := emitOf(e, op.Request.Steps()[j].Params); err == nil && w.hasName {
			out = append(out, emitName{stream: w.stream, tenant: opTn, name: w.name})
		}
	}
	if ex, ok := op.Request.ExecuteTx(); ok {
		opTn, _ := op.Request.Tenant.Get()
		for _, e := range ex.Emits {
			if e.Name != "" {
				out = append(out, emitName{stream: e.Stream, tenant: opTn, name: e.Name})
			}
		}
	}
	return out
}

// namedEmitsOverlap returns the number of the pairs of requests of two
// workers that emit an event with the same name in the same Stream, with
// the same tenant ID, and overlap. A request that has no end overlaps each
// later request of its life.
func (c *TxChecker) namedEmitsOverlap() uint64 {
	type named struct {
		i     int
		names []emitName
	}
	var ops []named
	for i, op := range c.ops {
		if names := c.emitNames(i); len(names) > 0 && op.Request != nil {
			ops = append(ops, named{i: i, names: names})
		}
	}
	var n uint64
	for a := range ops {
		x := c.ops[ops[a].i]
		for _, b := range ops[a+1:] {
			y := c.ops[b.i]
			if x.Worker == y.Worker || x.Request.Life != y.Request.Life || x.Ended >= 0 && x.Ended < y.Invoked {
				continue
			}
			if slices.ContainsFunc(ops[a].names, func(m emitName) bool { return slices.Contains(b.names, m) }) {
				n++
			}
		}
	}
	return n
}

// CountLifeScheduledScenes counts the scenes of the scheduled events that
// the kills and the jumps of the clock of the lives of a run on a server
// ends show, with the history and the committed entries that c checked.
func CountLifeScheduledScenes(c *TxChecker, ends workload.LifeEnds) Scenes {
	s := Scenes{SceneVisibleAfterKill: 0, SceneClockBackWhileScheduled: 0}
	for _, ce := range c.streams.byID {
		i, ok := c.commitOp[ce.lsn]
		if !ok || ce.schedAt == 0 || ce.heldAt == 0 {
			continue
		}
		// The Adjudicator makes the events whose time came visible before
		// it decides a batch, in entries with the leader time of the entry
		// of the batch.
		next := c.nextBatchAfter(ce.heldAt)
		if next == 0 || !c.leaderTime[next].Equal(c.leaderTime[ce.heldAt]) {
			continue
		}
		from, to := c.ops[i].Request.Life, c.ops[c.commitOp[next]].Request.Life
		if slices.ContainsFunc(ends.Killed, func(k int) bool { return from <= k && k < to }) {
			s[SceneVisibleAfterKill]++
		}
	}
	for _, j := range ends.Back {
		if c.scheduledAcross(j.At) {
			s[SceneClockBackWhileScheduled]++
		}
	}
	return s
}

// nextBatchAfter returns the LSN of the first commit of a batch after lsn on
// the shard of lsn, or 0.
func (c *TxChecker) nextBatchAfter(lsn logentry.LSN) logentry.LSN {
	shard := c.shardOf[lsn]
	k, _ := slices.BinarySearch(c.lsns, lsn)
	for k++; k < len(c.lsns); k++ {
		at := c.lsns[k]
		if _, ok := c.commitOp[at]; ok && c.shardOf[at] == shard {
			return at
		}
	}
	return 0
}

// scheduledAcross reports whether an event that a request that ended
// before the event at of the history committed is scheduled at the commit
// of a request that started after it.
func (c *TxChecker) scheduledAcross(at int) bool {
	after := logentry.LSN(0)
	for i, op := range c.ops {
		if lsns := c.committed[i]; op.Invoked > at && len(lsns) == 1 && (after == 0 || lsns[0] < after) {
			after = lsns[0]
		}
	}
	if after == 0 {
		return false
	}
	for _, ce := range c.streams.byID {
		i, ok := c.commitOp[ce.lsn]
		if ok && c.ops[i].Ended >= 0 && c.ops[i].Ended < at && ce.scheduledAtLSN(after) {
			return true
		}
	}
	return false
}
