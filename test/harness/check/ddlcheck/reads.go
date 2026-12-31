package ddlcheck

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// ReadColumns are the positions of the columns of the result of a read of the
// events: of each system column by its name, and of the columns of the
// definition, with their names.
//
//exhaustruct:enforce
type ReadColumns struct {
	System map[string]int
	Names  []string
	Pos    []int
}

// readColumnsOf returns the columns of the result res.
func readColumnsOf(res history.StepResult) ReadColumns {
	rc := ReadColumns{System: map[string]int{}, Names: nil, Pos: nil}
	for k, col := range res.Columns {
		if strings.HasPrefix(col.Name, "_") {
			rc.System[col.Name] = k
			continue
		}
		rc.Names, rc.Pos = append(rc.Names, col.Name), append(rc.Pos, k)
	}
	return rc
}

// CheckAlterEventReads checks the reads of the objects of the changes that the
// server answered: FROM <stream> and scheduled_events(<stream|queue>).
func (c *Checker) CheckAlterEventReads(env Env) {
	done := env.History.Done()
	for i, op := range env.History.Ops {
		res := checkcore.Results(op)
		if op.Outcome != history.OK {
			continue
		}
		lower, upper, _ := env.History.Window(env.Idempotency, i, done)
		for j, s := range env.History.Statements[i] {
			name, scheduled, ok := checkcore.StreamRead(s)
			if !ok || !checkcore.IsAlterEventsName(name) || j >= len(res) {
				continue
			}
			c.checkAlterEventRead(env, i, j, name, scheduled, s.(*syntax.Query), res[j], lower, upper)
		}
	}
}

// checkAlterEventRead checks statement j of operation i, a read of the
// object of the changes name, of its scheduled events when scheduled says
// so, whose result is res, and which read a state from lower to upper.
func (c *Checker) checkAlterEventRead(env Env, i, j int, name string, scheduled bool, q *syntax.Query, res history.StepResult, lower, upper logentry.LSN) {
	op := env.History.Ops[i]
	evIDs := c.hist.IDsOf(name, lower, upper)
	if len(evIDs) != 1 {
		env.Findings.AddViolation("TX-2", "statement %d of operation %d reads %s, which %d objects have from LSN %d to LSN %d", j, op.ID, name, len(evIDs), lower, upper)
		return
	}
	id := evIDs[0]
	rc := readColumnsOf(res)
	idPos, ok := rc.System["_event_id"]
	if !ok {
		env.Findings.AddViolation("", "statement %d of operation %d reads %s, and its result has no column _event_id", j, op.ID, name)
		return
	}
	read := make([]checkcore.StreamEventView, len(res.Rows))
	order := make([]ReadOrderEvent, len(res.Rows))
	seen := map[[16]byte]bool{}
	for k, row := range res.Rows {
		ce, err := readEventOf(env.Streams, row[idPos])
		if err != nil {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads the event %v of %s: %v", j, op.ID, row[idPos], name, err)
			return
		}
		if catalog.ObjectID(ce.Stream) != id {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads %s, and returns the event %s of the object %d", j, op.ID, name, checkcore.EventIDText(ce.ID), ce.Stream)
			return
		}
		if seen[ce.ID] {
			env.Findings.AddViolation("EV-1", "statement %d of operation %d reads %s, and returns the event %s twice", j, op.ID, name, checkcore.EventIDText(ce.ID))
		}
		read[k], seen[ce.ID] = ce, true
		order[k] = ReadOrderEvent{Seq: ce.Seq, Visible: ce.VisibleAt}
		checkReadEvent(env.Findings, op, j, row, rc, ce, scheduled, lower, upper)
	}
	env.CheckReadOrder(i, j, name, order)
	// A definition that the read can have used gives each event the values
	// that it returned.
	var why string
	matched := false
	versions := c.hist.Within(id, lower, upper)
	all := checkcore.SelectsAll(q)
	for k := len(versions) - 1; k >= 0 && !matched; k-- {
		d := c.readValuesDiff(versions[k].Table, rc, res.Rows, read, all)
		if matched = d == ""; !matched && why == "" {
			why = d
		}
		if matched {
			c.countReadScenes(env.History, env.Findings, op, versions[k].Table, rc, all, read, scheduled)
		}
	}
	if !matched {
		env.Findings.AddViolation("EV-1", "statement %d of operation %d reads the events of %s with values that no definition of it from LSN %d to LSN %d gives: %s", j, op.ID, name, lower, upper, why)
	}
	seq, bySeq := SeqEqualRead(q, op.Request.Steps()[j])
	bySeq = bySeq && !scheduled
	if bySeq {
		for _, ce := range read {
			if ce.Seq != seq {
				env.Findings.AddViolation("TX-3", "statement %d of operation %d reads the event of the sequence number %d of %s, and returns the event %s of the sequence number %d", j, op.ID, seq, name, checkcore.EventIDText(ce.ID), ce.Seq)
			}
		}
	}
	if !bySeq && !checkcore.WholeRead(q, op.Request.Steps()[j]) {
		return
	}
	for _, oid := range c.byObject[id] {
		ce, ok := env.Streams.EventByID(oid)
		if !ok {
			continue
		}
		if bySeq && ce.Seq != seq {
			continue
		}
		held := ce.HeldThrough(lower, upper)
		if scheduled {
			held = ce.ScheduledThrough(lower, upper)
		}
		evTn, hasEvTn := ce.Tenant.Get()
		if tn, hasTn := op.Request.Tenant.Get(); held && !seen[ce.ID] && (!hasTn || hasEvTn && evTn == tn) {
			env.Findings.AddViolation("TX-2", "statement %d of operation %d reads %s, and does not return its event %s of the committed entry at LSN %d, which it held from LSN %d to LSN %d", j, op.ID, name, checkcore.EventIDText(ce.ID), ce.LSN, lower, upper)
		}
	}
}

// SeqEqualRead returns the sequence number of the statement q of the step when
// it reads the events of one sequence number on one page: its WHERE is
// _seq = <integer>, and it has no LIMIT, no parameter, and no page size. ok is
// false for another statement.
func SeqEqualRead(q *syntax.Query, step history.Step) (seq uint64, ok bool) {
	if q.Limit != nil || len(step.Params) != 0 || step.PageSize != 0 {
		return 0, false
	}
	b, isBinary := q.Selects[0].Where.(*syntax.Binary)
	if !isBinary || b.Op != syntax.OpEq {
		return 0, false
	}
	ref, isRef := b.L.(*syntax.ColumnRef)
	lit, isLit := b.R.(*syntax.Literal)
	if !isRef || len(ref.Parts) != 1 || ref.Parts[0].Name != "_seq" || !isLit || lit.Kind != syntax.LiteralInt {
		return 0, false
	}
	seq, err := strconv.ParseUint(lit.Text.Raw(), 10, 64)
	return seq, err == nil
}

// readEventOf returns the committed event of the event ID v that a read
// returned.
func readEventOf(streams checkcore.StreamView, v history.Value) (checkcore.StreamEventView, error) {
	if v.UUID == nil {
		return checkcore.StreamEventView{}, errors.New("the _event_id is not a UUID")
	}
	id, err := uuidvalue.Parse(*v.UUID)
	if err != nil {
		return checkcore.StreamEventView{}, err
	}
	ce, ok := streams.EventByID(id)
	if !ok {
		return checkcore.StreamEventView{}, errors.New("no committed entry appends it")
	}
	return ce, nil
}

// checkReadEvent checks the system columns of the row of the event ce that
// statement j of operation i returned, and that the event is one that the
// read can see: of the tenant of the operation, and visible, or scheduled
// when scheduled says so, at some LSN from lower to upper.
func checkReadEvent(findings *checkcore.Findings, op history.Op, j int, row []history.Value, rc ReadColumns, ce checkcore.StreamEventView, scheduled bool, lower, upper logentry.LSN) {
	tag := checkcore.EventIDText(ce.ID)
	if k, ok := rc.System["_seq"]; ok && (row[k].Uint64 == nil || *row[k].Uint64 != ce.Seq) {
		findings.AddViolation("EV-1", "statement %d of operation %d reads the event %s with the _seq %s, and its entry gives it %d", j, op.ID, tag, history.RowText([]history.Value{row[k]}), ce.Seq)
	}
	sysWant := map[string]int64{"_emitted_at": ce.EmittedAt, "_visible_at": ce.VisibleAt}
	for _, col := range slices.Sorted(maps.Keys(sysWant)) {
		want := sysWant[col]
		k, ok := rc.System[col]
		if !ok {
			continue
		}
		var got time.Time
		var err error
		if row[k].Timestamp != nil {
			got, err = history.ParseTimestamp(*row[k].Timestamp)
		}
		if row[k].Timestamp == nil || err != nil || got.UnixMicro() != want {
			findings.AddViolation("EV-1", "statement %d of operation %d reads the event %s with the %s %s, and its entry gives it %d", j, op.ID, tag, col, history.RowText([]history.Value{row[k]}), want)
		}
	}
	evTn, hasEvTn := ce.Tenant.Get()
	if tn, hasTn := op.Request.Tenant.Get(); hasTn && (!hasEvTn || evTn != tn) {
		findings.AddViolation("TN-1", "statement %d of operation %d with the tenant %s reads the event %s %s", j, op.ID, tn, tag, checkcore.DescribeTenant(hasEvTn, evTn))
	}
	switch {
	case scheduled && !ce.ScheduledIn(lower, upper):
		findings.AddViolation("EV-5", "statement %d of operation %d reads the scheduled event %s, which the scheduled index did not hold from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	case !scheduled && !ce.HeldIn(lower, upper):
		findings.AddViolation("EV-5", "statement %d of operation %d reads the event %s, which was not visible from LSN %d to LSN %d", j, op.ID, tag, lower, upper)
	}
}

// readValuesDiff returns how the values of the columns of the definition t
// that the rows of a read with the columns rc returned differ from the values
// that t gives the events read, or "". The columns of the result are in the
// order of t, and a read of all the columns, which all says, has each column
// of t.
func (c *Checker) readValuesDiff(t *catalog.Table, rc ReadColumns, rows [][]history.Value, read []checkcore.StreamEventView, all bool) string {
	var cols []catalog.Column
	last := catalog.ColPos(-1)
	for _, name := range rc.Names {
		pos, ok := t.ColumnIndexByName(name)
		switch {
		case !ok:
			return fmt.Sprintf("the definition has no column %s", name)
		case pos <= last:
			return fmt.Sprintf("the column %s is not in the order of the definition", name)
		}
		last = pos
		cols = append(cols, t.Columns[pos])
	}
	if all && len(cols) != len(t.Columns) {
		return fmt.Sprintf("the result has the columns %v, and the definition has %d columns", rc.Names, len(t.Columns))
	}
	for k, row := range rows {
		ev, ok := c.values[read[k].ID]
		if !ok {
			return fmt.Sprintf("the event %s has no values of its commit", checkcore.EventIDText(read[k].ID))
		}
		for n, col := range cols {
			want, err := sqlmodel.ProjectEventValue(ev.cols, ev.values, col, checkcore.OriginValue)
			if err != nil {
				return err.Error()
			}
			if got := row[rc.Pos[n]]; history.RowText([]history.Value{got}) != history.RowText([]history.Value{want}) {
				return fmt.Sprintf("the event %s has %s in the column %s, and the definition gives %s", checkcore.EventIDText(read[k].ID), history.RowText([]history.Value{got}), col.Name, history.RowText([]history.Value{want}))
			}
		}
	}
	return ""
}

// countReadScenes counts the scenes of a read by op of the events read with
// the definition t, which returned the columns rc, and every column of t
// when all says so: an event from before a column that ADD COLUMN added and
// the read returned, an event from before the drop of a column that it had,
// read with every column, and an event that a life of the server before the
// read committed, from before a column that the read returned.
func (c *Checker) countReadScenes(hist *checkcore.HistoryIndex, findings *checkcore.Findings, op history.Op, t *catalog.Table, rc ReadColumns, all bool, read []checkcore.StreamEventView, scheduled bool) {
	for _, ce := range read {
		ev := c.values[ce.ID]
		added := slices.ContainsFunc(t.Columns, func(col catalog.Column) bool {
			return col.HasOriginDefault && slices.Contains(rc.Names, col.Name) && !slices.ContainsFunc(ev.cols, func(o catalog.Column) bool { return o.ID == col.ID })
		})
		dropped := all && slices.ContainsFunc(ev.cols, func(o catalog.Column) bool {
			_, ok := t.ColumnIndex(o.ID)
			return !ok
		})
		switch {
		case added && scheduled:
			findings.RecordScene(checkcore.SceneEventsScheduledOrigin, 1)
		case added:
			findings.RecordScene(checkcore.SceneEventsOriginRead, 1)
		}
		if dropped {
			findings.RecordScene(checkcore.SceneEventsDroppedHidden, 1)
		}
		if life, ok := hist.LifeOf(ce.LSN); added && ok && life < op.Request.Life {
			findings.RecordScene(checkcore.SceneEventsOriginAfterRestart, 1)
		}
	}
}

// eventStraddleOf returns ops[i] with its change, when ops[i] is a
// Transaction across a change of an object of the changes, as StraddleOf
// does for a change of a table: the change is the first batch of ALTER
// STREAM or ALTER QUEUE statements that the client of the Transaction sent
// while it ran.
func eventStraddleOf(ops []history.Op, i int) (checkcore.StraddleRun, bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Outcome == history.Unknown || tx.Ended < 0 || tx.Cut {
		return checkcore.StraddleRun{}, false
	}
	txBody, ok := tx.Request.Transaction()
	if !ok || !txBody.Straddle.IsSome() {
		return checkcore.StraddleRun{}, false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method() == history.MethodTransaction || !checkcore.EventAlters(op.Request.Steps()) {
			continue
		}
		return checkcore.StraddleRun{Tx: tx, Change: op}, op.Outcome == history.OK
	}
	return checkcore.StraddleRun{}, false
}

// EventStraddleEnv is the input of CheckEventStraddles.
//
//exhaustruct:enforce
type EventStraddleEnv struct {
	Ops []history.Op
	// Windows are the DiskSpaceWindow marks of the run.
	Windows []history.DiskSpaceWindow
	// CanSnapshotExpire reports whether the snapshot of op can have expired.
	// A nil func reports false.
	CanSnapshotExpire func(op history.Op) bool
	// PlanBrokenAt has, for each life whose plan of the worker of the
	// changes broke, the Invoked of the first request that did not follow it.
	PlanBrokenAt map[int]int
	Findings     *checkcore.Findings
}

// CheckEventStraddles checks the Transactions across a change of an object of
// the changes: each ends as the change gives it, and counts the scene of each
// that does. A Transaction that was sent after the plan of its life broke can
// fail in another way, but must not commit where the change forbids that.
func CheckEventStraddles(env EventStraddleEnv) {
	ops, findings := env.Ops, env.Findings
	for i := range ops {
		st, ok := eventStraddleOf(ops, i)
		if !ok {
			continue
		}
		want, got := st.Expect(), st.Got()
		txBody, _ := st.Tx.Request.Transaction()
		straddle, _ := txBody.Straddle.Get()
		broken, isBroken := env.PlanBrokenAt[st.Tx.Request.Life]
		switch {
		case got == want:
			findings.RecordScene(checkcore.EventStraddleScenes[straddle], 1)
		case got == checkcore.StraddleCommitted:
			findings.AddViolation("TX-3", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, committed, and the change gives it %s, as its run after the change in the commit order fails or gives another result", st.Tx.ID, straddle, st.Change.ID, want)
		case workload.NoAnswer(got):
		case got == reasons.DiskFull.Reason() && history.PossiblyFull(env.Windows, st.Tx.Request.Life, st.Tx.Invoked, st.Tx.Ended):
		case (got == reasons.SnapshotExpired.Reason() || got == reasons.TxConflict.Reason()) && env.CanSnapshotExpire != nil && env.CanSnapshotExpire(st.Tx):
			// A snapshot past the hold limit can also fail with TX_CONFLICT.
		case isBroken && st.Tx.Invoked > broken:
		default:
			findings.AddViolation("OP-1", "operation %d, a Transaction of the kind %s across the change of operation %d of an object of the changes, failed with %s, and the change gives it %s: %s", st.Tx.ID, straddle, st.Change.ID, got, want, strings.TrimSpace(st.Tx.Error))
		}
	}
}
