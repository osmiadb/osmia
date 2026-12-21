package streamcheck

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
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
func (sc *Checker) CountScheduledScenes(env Env) error {
	s := checkcore.Scenes{SceneTimeAtCommit: 0, SceneCancelAndVisibility: 0, SceneNamedEmitsOverlap: 0, SceneVisibleAtLimit: 0, SceneVisibleBeyondLimit: 0, SceneEventCheckRejected: 0, SceneCancelNamed: sc.namedCancels}
	for _, id := range slices.SortedFunc(maps.Keys(sc.byID), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ce := sc.byID[id]
		if int64(ce.event.VisibleAt-ce.event.EmittedAt) == workload.VisibleLimit.Microseconds() {
			s[SceneVisibleAtLimit]++
		}
	}
	done := env.History.Done()
	for i, op := range env.History.Ops {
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
		at := env.History.Committed[i]
		emits := op.Outcome == history.OK && len(at) == 1 && len(sc.appended[at[0]]) > 0
		cancels := op.Outcome == history.Fail && op.Reason == reasons.ReceiptInvalid.Reason()
		if !emits && !cancels {
			continue
		}
		lower, _, _ := env.History.Window(env.Idem, i, done)
		if emits && lower > 0 {
			n, err := sc.timesAtCommit(env, i, at[0], lower)
			if err != nil {
				return err
			}
			s[SceneTimeAtCommit] += n
		}
		if cancels && sc.cancelLost(env, i, lower) {
			s[SceneCancelAndVisibility]++
		}
	}
	s[SceneNamedEmitsOverlap] = sc.namedEmitsOverlap(env)
	env.Findings.AddScenes(s)
	return nil
}

// timesAtCommit returns the number of the events of the EMIT statements
// with VISIBLE AT of operation i, committed at lsn, whose time is after the
// leader time of the commit at lower and not after their commit.
func (sc *Checker) timesAtCommit(env Env, i int, lsn, lower logentry.LSN) (uint64, error) {
	want, _, err := sc.batchEvents(env, i)
	if err != nil {
		return 0, err
	}
	from := env.History.LeaderTime[lower].UnixMicro()
	var n uint64
	for _, w := range want {
		if !w.Vis.At || w.Step < 0 || w.Vis.Micros <= from {
			continue
		}
		k := slices.IndexFunc(sc.appended[lsn], func(ce *committedEvent) bool { return ce.payload() == w.Payload })
		if k >= 0 && w.Vis.Micros <= int64(sc.appended[lsn][k].event.EmittedAt) {
			n++
		}
	}
	return n, nil
}

// cancelLost reports whether operation i, which failed with
// RECEIPT_INVALID, has a CANCEL of an event that became visible after the
// commit at lower.
func (sc *Checker) cancelLost(env Env, i int, lower logentry.LSN) bool {
	op := env.History.Ops[i]
	for j, s := range env.History.Statements[i] {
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
		if ce := sc.byID[r.EventID]; ce != nil && ce.heldAt > lower && ce.unschedAt == ce.heldAt {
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
func (sc *Checker) emitNames(env Env, i int) []emitName {
	op := env.History.Ops[i]
	var out []emitName
	for j, s := range env.History.Statements[i] {
		e, ok := s.(*syntax.Emit)
		if !ok || e.Visibility == nil || e.Visibility.Named == nil {
			continue
		}
		opTn, _ := op.Request.Tenant.Get()
		if w, err := EmitOf(e, op.Request.Steps()[j].Params); err == nil && w.HasName {
			out = append(out, emitName{stream: w.Stream, tenant: opTn, name: w.Name})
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
func (sc *Checker) namedEmitsOverlap(env Env) uint64 {
	type named struct {
		i     int
		names []emitName
	}
	var ops []named
	for i, op := range env.History.Ops {
		if names := sc.emitNames(env, i); len(names) > 0 && op.Request != nil {
			ops = append(ops, named{i: i, names: names})
		}
	}
	var n uint64
	for a := range ops {
		x := env.History.Ops[ops[a].i]
		for _, b := range ops[a+1:] {
			y := env.History.Ops[b.i]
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
func (sc *Checker) CountLifeScheduledScenes(h *checkcore.HistoryIndex, ends workload.LifeEnds) checkcore.Scenes {
	s := checkcore.Scenes{SceneVisibleAfterKill: 0, SceneClockBackWhileScheduled: 0}
	for _, id := range slices.SortedFunc(maps.Keys(sc.byID), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ce := sc.byID[id]
		i, ok := h.CommitOp[ce.lsn]
		if !ok || ce.schedAt == 0 || ce.heldAt == 0 {
			continue
		}
		// The Adjudicator makes the events whose time came visible before
		// it decides a batch, in entries with the leader time of the entry
		// of the batch.
		next := nextBatchAfter(h, ce.heldAt)
		if next == 0 || !h.LeaderTime[next].Equal(h.LeaderTime[ce.heldAt]) {
			continue
		}
		from, to := h.Ops[i].Request.Life, h.Ops[h.CommitOp[next]].Request.Life
		if slices.ContainsFunc(ends.Killed, func(k int) bool { return from <= k && k < to }) {
			s[SceneVisibleAfterKill]++
		}
	}
	for _, j := range ends.Back {
		if sc.scheduledAcross(h, j.At) {
			s[SceneClockBackWhileScheduled]++
		}
	}
	return s
}

// nextBatchAfter returns the LSN of the first commit of a batch after lsn on
// the shard of lsn, or 0.
func nextBatchAfter(h *checkcore.HistoryIndex, lsn logentry.LSN) logentry.LSN {
	shard := h.ShardOf[lsn]
	k, _ := slices.BinarySearch(h.LSNs, lsn)
	for k++; k < len(h.LSNs); k++ {
		at := h.LSNs[k]
		if _, ok := h.CommitOp[at]; ok && h.ShardOf[at] == shard {
			return at
		}
	}
	return 0
}

// scheduledAcross reports whether an event that a request that ended
// before the event at of the history committed is scheduled at the commit
// of a request that started after it.
func (sc *Checker) scheduledAcross(h *checkcore.HistoryIndex, at int) bool {
	after := logentry.LSN(0)
	for i, op := range h.Ops {
		if lsns := h.Committed[i]; op.Invoked > at && len(lsns) == 1 && (after == 0 || lsns[0] < after) {
			after = lsns[0]
		}
	}
	if after == 0 {
		return false
	}
	for _, id := range slices.SortedFunc(maps.Keys(sc.byID), func(a, b [16]byte) int { return bytes.Compare(a[:], b[:]) }) {
		ce := sc.byID[id]
		i, ok := h.CommitOp[ce.lsn]
		if ok && h.Ops[i].Ended >= 0 && h.Ops[i].Ended < at && ce.scheduledAtLSN(after) {
			return true
		}
	}
	return false
}
