package consumercheck

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The checks of the pauses of the Consumers and the Queues run on the record
// of the Consumers and on the history of a run on a server, as a part of
// checkConsumerEnds. They place each request by its start and its end in the
// history and in the record of the Consumers, and need no clock. A PAUSE
// that succeeded opens a paused window of its target, from the record of its
// answer up to the next RESUME of the target that the controller sent and
// that did not fail without running; a RESUME that is in flight when the
// PAUSE answers opens no window.
//
//   - EV-10: no delivery that a worker got before the RESUME of a window was
//     sent was decided after the PAUSE answered. The checks know that a
//     delivery was decided after the answer in two ways. Its event comes from
//     a batch that every send of it started after the answer. Or the streams
//     of Consume of the target that share the decisions of the deliveries
//     (the streams of one life, one target, and one SubscribeInit.tenant) got
//     more deliveries before the RESUME than the credits that they could
//     have sent before the answer: the server decides a delivery only for a
//     credit, and a worker sends consumerWindow credits when it opens a
//     stream and one after each delivery that it records. A stream that a
//     worker opened after it recorded the end of its stream before, and that
//     end came after the answer, sent no credit before the answer, and the
//     streams of a later life of the server sent none either.
//   - EV-10: a PAUSE or a RESUME that succeeded has the count 0. One that
//     overlaps no other PAUSE or RESUME of its target, and whose target has
//     a known state, has changed true exactly when the state of the target
//     differs from the state that it asks for. A target is ACTIVE until its
//     first PAUSE, takes the state of each PAUSE or RESUME that succeeded,
//     keeps its state through one that did not run, and has no known state
//     after one whose outcome is unknown.
//   - EV-10: a read of the state of a target (PauseStatsSQL) that started
//     after a PAUSE or a RESUME answered and ended before the next one was
//     sent, while the target has a known state, returns that state: PAUSED
//     with paused_at, or ACTIVE with no paused_at. The reads of one window
//     return the same paused_at: a PAUSE of a paused target keeps it.

// pauseGroup is the streams of Consume that share the decisions of their
// deliveries: those of one life, one target, and one tenant of
// SubscribeInit.tenant.
type pauseGroup struct {
	life              int
	target, oneTenant string
}

// pauseStream is a stream of Consume of a worker.
type pauseStream struct{ life, worker, conn int }

// checkPauses runs the checks of the pauses on the record of the Consumers
// and on the history.
func (cc *Checker) checkPauses(env Env) {
	controls := map[string][]history.ConsumeRecord{}
	for _, rc := range env.Consumes {
		// PAUSE SCHEDULE stops the firing alone, and not the deliveries: the
		// checks of the Schedules check it (checkSchedulePauses). The
		// controls of the outbox hold no delivery of a Consumer or a Queue
		// either: the checks of the outbox check them (outboxcheck.go).
		// Instance-wide PAUSE/RESUME BACKGROUND is checked by quiescecheck.
		if rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Kind != workload.KindSchedule && rc.Control.Kind != workload.KindOutbox && rc.Control.Kind != workload.KindBackground {
			controls[rc.Consumer] = append(controls[rc.Consumer], rc)
		}
	}
	spans := map[string][]checkcore.SettledSpan{}
	var windows []*checkcore.PauseWindow
	for _, target := range slices.Sorted(maps.Keys(controls)) {
		ws, ss, unchanged := checkcore.CheckControls(env.Findings, "EV-10", target, controls[target])
		windows, spans[target] = append(windows, ws...), ss
		cc.scenes[ScenePauseUnchanged] += unchanged
	}
	cc.checkPauseStats(env, spans)
	if len(windows) == 0 {
		return
	}
	cc.checkPausedDeliveries(env, windows)
	cc.countPauseScenes(env, windows)
}

// checkPauseStats checks each read of the state of a target that succeeded
// against the spans in which the target has a known state.
func (cc *Checker) checkPauseStats(env Env, spans map[string][]checkcore.SettledSpan) {
	for i, op := range env.History.Ops {
		if op.Request == nil || op.Outcome != history.OK || len(env.History.Statements[i]) != 1 || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		target, ok := pauseStatsTarget(env.History.Statements[i][0])
		if !ok {
			continue
		}
		rows := op.Response.Results[0].Rows
		if len(rows) != 1 || len(rows[0]) != 2 {
			// The target does not exist, as before the setup created it.
			continue
		}
		ss := spans[target]
		if ss == nil {
			ss = []checkcore.SettledSpan{{From: 0, To: math.MaxInt}}
		}
		k := slices.IndexFunc(ss, func(s checkcore.SettledSpan) bool { return op.Invoked >= s.From && op.Ended >= 0 && op.Ended < s.To })
		if k < 0 {
			continue
		}
		s := ss[k]
		state, at := rows[0][0], rows[0][1]
		switch {
		case state.String == nil || *state.String != checkcore.DescribePause(s.Paused) || s.Paused == at.Null:
			env.Findings.AddViolation("EV-10", "operation %d read the state %s with paused_at %s of %s, which was %s from event %d of the history up to the next PAUSE or RESUME", op.ID, checkcore.DescribeValue(state), checkcore.DescribeValue(at), target, checkcore.DescribePause(s.Paused), s.From)
		case s.Window != nil && s.Window.PausedAt == nil:
			s.Window.PausedAt, s.Window.PausedAtReadFrom = &at, op.ID
		case s.Window != nil && !checkcore.SameTimestamp(*s.Window.PausedAt, at):
			env.Findings.AddViolation("EV-10", "operation %d read paused_at %s of %s, and operation %d read %s in the same paused window, which a PAUSE of a paused target keeps", op.ID, checkcore.DescribeValue(at), target, s.Window.PausedAtReadFrom, checkcore.DescribeValue(*s.Window.PausedAt))
		}
		if s.Paused && s.Window != nil && op.Request.Life > s.Window.Life {
			cc.scenes[ScenePausedAcrossRestart]++
		}
	}
}

// checkPausedDeliveries checks the deliveries of the record of the
// Consumers against the windows.
func (cc *Checker) checkPausedDeliveries(env Env, windows []*checkcore.PauseWindow) {
	deliveries := map[pauseGroup][]history.ConsumeRecord{}
	streams := map[pauseGroup]map[pauseStream]bool{}
	ended := map[pauseStream]int{}
	addStream := func(g pauseGroup, s pauseStream) {
		if streams[g] == nil {
			streams[g] = map[pauseStream]bool{}
		}
		streams[g][s] = true
	}
	for _, rc := range env.Consumes {
		g := pauseGroup{life: rc.Life, target: rc.Consumer, oneTenant: rc.OneTenant}
		s := pauseStream{life: rc.Life, worker: rc.Worker, conn: rc.Conn}
		switch {
		case rc.Kind == history.ConsumeDelivery && rc.Delivery != nil:
			deliveries[g] = append(deliveries[g], rc)
			addStream(g, s)
		case rc.Kind == history.ConsumeDisconnect:
			addStream(g, s)
			if _, ok := ended[s]; !ok {
				ended[s] = rc.Index
			}
		}
	}
	groups := slices.SortedFunc(maps.Keys(deliveries), func(a, b pauseGroup) int {
		return cmp.Or(cmp.Compare(a.life, b.life), strings.Compare(a.target, b.target), strings.Compare(a.oneTenant, b.oneTenant))
	})
	for _, w := range windows {
		for _, g := range groups {
			if g.target != w.Target || g.life < w.Life {
				continue
			}
			credits := 0
			if g.life == w.Life {
				for _, s := range slices.SortedFunc(maps.Keys(streams[g]), func(a, b pauseStream) int {
					return cmp.Or(cmp.Compare(a.life, b.life), cmp.Compare(a.worker, b.worker), cmp.Compare(a.conn, b.conn))
				}) {
					if e, ok := ended[pauseStream{life: s.life, worker: s.worker, conn: s.conn - 1}]; s.conn == 0 || !ok || e < w.From {
						credits += workload.ConsumerWindow
					}
				}
				for _, d := range deliveries[g] {
					if d.Index < w.From {
						credits++
					}
				}
			}
			n := 0
			for _, d := range deliveries[g] {
				if d.Index >= w.To {
					break
				}
				if n++; n > credits {
					env.Findings.AddViolation("EV-10", "record %d of the Consumers is a delivery of the event %s to %s before the RESUME at record %d, which is delivery %d of the streams of Consume %s of the life %d, and these streams sent at most %d credits before the PAUSE answered at record %d", d.Index, d.Delivery.Tag, w.Target, w.To, n, describeGroupStreams(g), g.life, credits, w.From)
					break
				}
			}
		}
		for _, rc := range env.Consumes {
			if rc.Kind != history.ConsumeDelivery || rc.Delivery == nil || rc.Consumer != w.Target || !w.Holds(rc.Index) {
				continue
			}
			if start, _, ok := cc.emitterOf(env, rc.Delivery.Receipt); ok && start >= w.FromAt {
				env.Findings.AddViolation("EV-10", "record %d of the Consumers is a delivery of the event %s to %s before the RESUME at record %d, and every send of the batch of the event started after the PAUSE answered at record %d", rc.Index, rc.Delivery.Tag, w.Target, w.To, w.From)
				break
			}
		}
	}
}

// describeGroupStreams describes the streams of Consume of g.
func describeGroupStreams(g pauseGroup) string {
	if g.oneTenant == "" {
		return "of every tenant"
	}
	return "of the tenant " + g.oneTenant
}

// emitterOf returns the start of the earliest send and the end of the
// batch whose committed entry appended the event of the delivery of
// receipt, and false when the checks do not know that batch.
func (cc *Checker) emitterOf(env Env, receipt string) (start, end int, ok bool) {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return 0, 0, false
	}
	ce, ok := env.Streams.EventByID(r.EventID)
	if !ok {
		return 0, 0, false
	}
	i, ok := env.History.CommitOp[ce.LSN]
	if !ok {
		return 0, 0, false
	}
	return env.Idem.Started(env.History.Ops, i), env.History.Ops[i].Ended, true
}

// countPauseScenes counts the scenes of the windows.
func (cc *Checker) countPauseScenes(env Env, windows []*checkcore.PauseWindow) {
	s := cc.scenes
	for _, name := range []string{ScenePauseHeld, ScenePauseUnchanged, SceneSettleWhilePaused, SceneRedriveWhilePaused, SceneRedeliveredAfterPause, ScenePausedAcrossRestart} {
		s[name] += 0
	}
	type eventOf struct{ target, id string }
	last := map[eventOf]history.ConsumeRecord{}
	for _, rc := range env.Consumes {
		switch {
		case rc.Kind == history.ConsumeDelivery && rc.Delivery != nil:
			d, ev := rc.Delivery, eventOf{rc.Consumer, rc.Delivery.EventID}
			for _, w := range windows {
				if w.Target != rc.Consumer || rc.Index < w.To {
					continue
				}
				if start, end, ok := cc.emitterOf(env, d.Receipt); ok && d.DeliverCount == 1 && start >= w.FromAt && end >= 0 && end < w.ToAt {
					s[ScenePauseHeld]++
				}
				if before, ok := last[ev]; ok && d.DeliverCount == before.Delivery.DeliverCount+1 && before.Index < w.From {
					s[SceneRedeliveredAfterPause]++
				}
			}
			last[ev] = rc
		case rc.Kind == history.ConsumeSettle && rc.Settle != nil && rc.Settle.Outcome == history.OK && !slices.ContainsFunc(rc.Settle.Reasons, func(r string) bool { return r != "" }):
			if slices.ContainsFunc(windows, func(w *checkcore.PauseWindow) bool {
				return w.Target == rc.Consumer && rc.Settle.Invoked >= w.FromAt && rc.Index < w.To
			}) {
				s[SceneSettleWhilePaused]++
			}
		}
	}
	for i, op := range env.History.Ops {
		if op.Request == nil || op.Outcome != history.OK || op.Response == nil {
			continue
		}
		for j, stmt := range env.History.Statements[i] {
			rd, ok := stmt.(*syntax.Redrive)
			if !ok || j >= len(op.Response.Results) || op.Response.Results[j].ChangedCount == 0 {
				continue
			}
			col, ok := rd.DeadLetters.(*syntax.ColumnRef)
			if !ok || len(col.Parts) != 1 {
				continue
			}
			target := col.Parts[0].Name
			if slices.ContainsFunc(windows, func(w *checkcore.PauseWindow) bool {
				return w.Target == target && op.Invoked >= w.FromAt && op.Ended < w.ToAt
			}) {
				s[SceneRedriveWhilePaused]++
			}
		}
	}
}

func pauseStatsTarget(stmt syntax.Statement) (string, bool) {
	q, ok := stmt.(*syntax.Query)
	if !ok || q.CrossTenant || q.ExcludingFenced || len(q.Selects) != 1 || q.Selects[0].From == nil || len(q.OrderBy) != 0 || q.Limit != nil {
		return "", false
	}
	sel := q.Selects[0]
	if sel.Distinct || sel.From.Unnest != nil || len(sel.Items) != 2 {
		return "", false
	}
	for k, want := range []string{"state", "paused_at"} {
		col, ok := sel.Items[k].Expr.(*syntax.ColumnRef)
		if sel.Items[k].Star || sel.Items[k].Alias != nil || !ok || len(col.Parts) != 1 || col.Parts[0].Name != want {
			return "", false
		}
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name.Schema == nil || tn.Name.Schema.Name != "system" {
		return "", false
	}
	var wantCol string
	switch tn.Name.Name.Name {
	case "consumer_stats":
		wantCol = "consumer_name"
	case "queue_stats":
		wantCol = "queue_name"
	default:
		return "", false
	}
	w, ok := sel.Where.(*syntax.Binary)
	if !ok || w.Op != syntax.OpEq {
		return "", false
	}
	col, ok := w.L.(*syntax.ColumnRef)
	if !ok || len(col.Parts) != 1 || col.Parts[0].Name != wantCol {
		return "", false
	}
	lit, ok := w.R.(*syntax.Literal)
	if !ok || lit.Kind != syntax.LiteralString {
		return "", false
	}
	return lit.Text.Raw(), true
}
