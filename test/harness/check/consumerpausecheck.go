package check

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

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

// The states of a Consumer or a Queue in its view.
const (
	StatePaused = "PAUSED"
	stateActive = "ACTIVE"
)

// pauseWindow is a paused window of the target target, which the PAUSE of
// the record from opened in the life life. fromAt is the number of the
// events of the history at that record. to and toAt are the number of the
// records of the Consumers and of the events of the history when the
// RESUME after it was sent, or math.MaxInt for a window that no RESUME
// closed.
type pauseWindow struct {
	target           string
	life             int
	from, fromAt     int
	to, toAt         int
	pausedAt         *history.Value
	pausedAtReadFrom int
}

// holds reports whether the record of the Consumers k is in the window.
func (w *pauseWindow) holds(k int) bool { return k > w.from && k < w.to }

// settledSpan is a span of the history in which a target has a known state:
// a read of the state that starts at or after from and ends before to
// returns paused, in the window window when it is paused.
type settledSpan struct {
	from, to int
	paused   bool
	window   *pauseWindow
}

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
func (c *TxChecker) checkPauses() {
	controls := map[string][]history.ConsumeRecord{}
	for _, rc := range c.consumes {
		// PAUSE SCHEDULE stops the firing alone, and not the deliveries: the
		// checks of the Schedules check it (checkSchedulePauses). The
		// controls of the outbox hold no delivery of a Consumer or a Queue
		// either: the checks of the outbox check them (outboxcheck.go).
		if rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Kind != workload.KindSchedule && rc.Control.Kind != workload.KindOutbox {
			controls[rc.Consumer] = append(controls[rc.Consumer], rc)
		}
	}
	spans := map[string][]settledSpan{}
	var windows []*pauseWindow
	for _, target := range slices.Sorted(maps.Keys(controls)) {
		ws, ss, unchanged := c.checkControls("EV-10", target, controls[target])
		windows, spans[target] = append(windows, ws...), ss
		c.consumers.scenes[ScenePauseUnchanged] += unchanged
	}
	c.checkPauseStats(spans)
	if len(windows) == 0 {
		return
	}
	c.checkPausedDeliveries(windows)
	c.countPauseScenes(windows)
}

// checkControls checks the answers of the PAUSEs and the RESUMEs recs of the
// target target, in the order of their records, and reports each answer
// that breaks the rules of the comment of the checks of the pauses as a
// violation of inv. It returns the windows of the target, the spans in
// which it has a known state, and the number of the answers with changed
// false that the rules expect.
func (c *TxChecker) checkControls(inv, target string, recs []history.ConsumeRecord) (windows []*pauseWindow, spans []settledSpan, unchanged uint64) {
	known, paused := true, false
	var open *pauseWindow
	first := settledSpan{to: math.MaxInt}
	for _, rc := range recs {
		first.to = min(first.to, rc.Control.Invoked)
	}
	spans = []settledSpan{first}
	for k, rc := range recs {
		r := rc.Control
		overlaps := false
		for j, o := range recs {
			overlaps = overlaps || j != k && o.Control.Before < rc.Index && o.Index > r.Before
		}
		pause := r.Action == workload.ActionPause
		switch r.Outcome {
		case history.OK:
			if r.Count != 0 {
				c.add(inv, "record %d of the Consumers is %s %s %s, which succeeded with the count %d, and a statement that changes a state has the count 0", rc.Index, r.Action, r.Kind, target, r.Count)
			}
			if known && !overlaps {
				if want := paused != pause; r.Changed != want {
					c.add(inv, "record %d of the Consumers is %s %s %s, which succeeded with changed %t, and the target was %s before it", rc.Index, r.Action, r.Kind, target, r.Changed, describePause(paused))
				} else if !r.Changed {
					unchanged++
				}
			}
			known, paused = !overlaps, pause
		case history.Fail:
		case history.Unknown:
			known = false
		}
		switch {
		case pause && r.Outcome == history.OK && open == nil:
			w := &pauseWindow{target: target, life: rc.Life, from: rc.Index, fromAt: rc.At, to: math.MaxInt, toAt: math.MaxInt}
			for _, o := range recs[k+1:] {
				if o.Control.Action == workload.ActionResume && o.Control.Outcome != history.Fail {
					w.to, w.toAt = min(w.to, o.Control.Before), min(w.toAt, o.Control.Invoked)
				}
			}
			if w.to > w.from {
				open = w
				windows = append(windows, w)
			}
		case !pause && r.Outcome != history.Fail:
			open = nil
		}
		if known {
			s := settledSpan{from: rc.At, to: math.MaxInt, paused: paused}
			if k+1 < len(recs) {
				s.to = recs[k+1].Control.Invoked
			}
			if paused {
				s.window = open
			}
			spans = append(spans, s)
		}
	}
	return windows, spans, unchanged
}

// describePause returns the state of a target that paused says.
func describePause(paused bool) string {
	if paused {
		return StatePaused
	}
	return stateActive
}

// checkPauseStats checks each read of the state of a target that succeeded
// against the spans in which the target has a known state.
func (c *TxChecker) checkPauseStats(spans map[string][]settledSpan) {
	for i, op := range c.ops {
		if op.Request == nil || op.Outcome != history.OK || len(c.statements[i]) != 1 || op.Response == nil || len(op.Response.Results) != 1 {
			continue
		}
		target, ok := pauseStatsTarget(c.statements[i][0])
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
			ss = []settledSpan{{from: 0, to: math.MaxInt}}
		}
		k := slices.IndexFunc(ss, func(s settledSpan) bool { return op.Invoked >= s.from && op.Ended >= 0 && op.Ended < s.to })
		if k < 0 {
			continue
		}
		s := ss[k]
		state, at := rows[0][0], rows[0][1]
		switch {
		case state.String == nil || *state.String != describePause(s.paused) || s.paused == at.Null:
			c.add("EV-10", "operation %d read the state %s with paused_at %s of %s, which was %s from event %d of the history up to the next PAUSE or RESUME", op.ID, describeValue(state), describeValue(at), target, describePause(s.paused), s.from)
		case s.window != nil && s.window.pausedAt == nil:
			s.window.pausedAt, s.window.pausedAtReadFrom = &at, op.ID
		case s.window != nil && !sameTimestamp(*s.window.pausedAt, at):
			c.add("EV-10", "operation %d read paused_at %s of %s, and operation %d read %s in the same paused window, which a PAUSE of a paused target keeps", op.ID, describeValue(at), target, s.window.pausedAtReadFrom, describeValue(*s.window.pausedAt))
		}
		if s.paused && s.window != nil && op.Request.Life > s.window.life {
			c.consumers.scenes[ScenePausedAcrossRestart]++
		}
	}
}

// describeValue returns the text of a value of a read of a state.
func describeValue(v history.Value) string {
	switch {
	case v.Null:
		return "NULL"
	case v.String != nil:
		return *v.String
	case v.Timestamp != nil:
		return *v.Timestamp
	}
	return history.RowText([]history.Value{v})
}

// sameTimestamp reports whether a and b are the same time, which the
// entry points of a server can write in other forms.
func sameTimestamp(a, b history.Value) bool {
	if a.Timestamp == nil || b.Timestamp == nil {
		return a.Null == b.Null && a.Timestamp == nil && b.Timestamp == nil
	}
	ta, errA := time.Parse(time.RFC3339Nano, *a.Timestamp)
	tb, errB := time.Parse(time.RFC3339Nano, *b.Timestamp)
	if errA != nil || errB != nil {
		return *a.Timestamp == *b.Timestamp
	}
	return ta.Equal(tb)
}

// checkPausedDeliveries checks the deliveries of the record of the
// Consumers against the windows.
func (c *TxChecker) checkPausedDeliveries(windows []*pauseWindow) {
	deliveries := map[pauseGroup][]history.ConsumeRecord{}
	streams := map[pauseGroup]map[pauseStream]bool{}
	ended := map[pauseStream]int{}
	addStream := func(g pauseGroup, s pauseStream) {
		if streams[g] == nil {
			streams[g] = map[pauseStream]bool{}
		}
		streams[g][s] = true
	}
	for _, rc := range c.consumes {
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
			if g.target != w.target || g.life < w.life {
				continue
			}
			credits := 0
			if g.life == w.life {
				for s := range streams[g] {
					if e, ok := ended[pauseStream{life: s.life, worker: s.worker, conn: s.conn - 1}]; s.conn == 0 || !ok || e < w.from {
						credits += workload.ConsumerWindow
					}
				}
				for _, d := range deliveries[g] {
					if d.Index < w.from {
						credits++
					}
				}
			}
			n := 0
			for _, d := range deliveries[g] {
				if d.Index >= w.to {
					break
				}
				if n++; n > credits {
					c.add("EV-10", "record %d of the Consumers is a delivery of the event %s to %s before the RESUME at record %d, which is delivery %d of the streams of Consume %s of the life %d, and these streams sent at most %d credits before the PAUSE answered at record %d", d.Index, d.Delivery.Tag, w.target, w.to, n, describeGroupStreams(g), g.life, credits, w.from)
					break
				}
			}
		}
		for _, rc := range c.consumes {
			if rc.Kind != history.ConsumeDelivery || rc.Delivery == nil || rc.Consumer != w.target || !w.holds(rc.Index) {
				continue
			}
			if start, _, ok := c.emitterOf(rc.Delivery.Receipt); ok && start >= w.fromAt {
				c.add("EV-10", "record %d of the Consumers is a delivery of the event %s to %s before the RESUME at record %d, and every send of the batch of the event started after the PAUSE answered at record %d", rc.Index, rc.Delivery.Tag, w.target, w.to, w.from)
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
func (c *TxChecker) emitterOf(receipt string) (start, end int, ok bool) {
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		return 0, 0, false
	}
	ce := c.streams.byID[r.EventID]
	if ce == nil {
		return 0, 0, false
	}
	i, ok := c.commitOp[ce.lsn]
	if !ok {
		return 0, 0, false
	}
	return c.started(i), c.ops[i].Ended, true
}

// countPauseScenes counts the scenes of the windows.
func (c *TxChecker) countPauseScenes(windows []*pauseWindow) {
	s := c.consumers.scenes
	for _, name := range []string{ScenePauseHeld, ScenePauseUnchanged, SceneSettleWhilePaused, SceneRedriveWhilePaused, SceneRedeliveredAfterPause, ScenePausedAcrossRestart} {
		s[name] += 0
	}
	type eventOf struct{ target, id string }
	last := map[eventOf]history.ConsumeRecord{}
	for _, rc := range c.consumes {
		switch {
		case rc.Kind == history.ConsumeDelivery && rc.Delivery != nil:
			d, ev := rc.Delivery, eventOf{rc.Consumer, rc.Delivery.EventID}
			for _, w := range windows {
				if w.target != rc.Consumer || rc.Index < w.to {
					continue
				}
				if start, end, ok := c.emitterOf(d.Receipt); ok && d.DeliverCount == 1 && start >= w.fromAt && end >= 0 && end < w.toAt {
					s[ScenePauseHeld]++
				}
				if before, ok := last[ev]; ok && d.DeliverCount == before.Delivery.DeliverCount+1 && before.Index < w.from {
					s[SceneRedeliveredAfterPause]++
				}
			}
			last[ev] = rc
		case rc.Kind == history.ConsumeSettle && rc.Settle != nil && rc.Settle.Outcome == history.OK && !slices.ContainsFunc(rc.Settle.Reasons, func(r string) bool { return r != "" }):
			if slices.ContainsFunc(windows, func(w *pauseWindow) bool {
				return w.target == rc.Consumer && rc.Settle.Invoked >= w.fromAt && rc.Index < w.to
			}) {
				s[SceneSettleWhilePaused]++
			}
		}
	}
	for i, op := range c.ops {
		if op.Request == nil || op.Outcome != history.OK || op.Response == nil {
			continue
		}
		for j, stmt := range c.statements[i] {
			rd, ok := stmt.(*syntax.Redrive)
			if !ok || j >= len(op.Response.Results) || op.Response.Results[j].Count == 0 {
				continue
			}
			col, ok := rd.DeadLetters.(*syntax.ColumnRef)
			if !ok || len(col.Parts) != 1 {
				continue
			}
			target := col.Parts[0].Name
			if slices.ContainsFunc(windows, func(w *pauseWindow) bool {
				return w.target == target && op.Invoked >= w.fromAt && op.Ended < w.toAt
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
	return lit.Text, true
}
