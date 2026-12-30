package check

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The tests of the checks of the scheduled events give the checks of the
// Streams a history that schedules events, makes them visible, cancels
// them, and reads them, with committed entries that they write by hand, as
// the tests of the checks of the Streams do. Each test breaks one rule of a
// history that keeps them all, and expects the violation of the invariant
// of the rule.

// schedEventOf returns an event of the tenant tn of the Stream of the
// scheduled events with the sequence number seq, whose payload begins with
// the tag of the marker m, which commits at emitted and becomes visible at
// visible, in microseconds, with the name name, or with none.
func schedEventOf(tn string, seq uint64, m int64, emitted, visible int64, name string) logentry.StreamEvent {
	e := eventOf(tn, seq, m, 0, 10)
	e.EmittedAt, e.VisibleAt = ids.EpochMicros(emitted), ids.EpochMicros(visible)
	e.HasName, e.Name = name != "", logentry.NewEventText(name)
	return e
}

// receiptOf returns the receipt of the event e of the Stream of the
// scheduled events.
func receiptOf(t *testing.T, e logentry.StreamEvent) string {
	t.Helper()
	r, err := streamkey.EncodeReceipt(streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: ids.ObjectID(uint64(schedID)), EventID: e.EventID, Token: streamkey.NewReceiptToken(tokenOf(e)), Tenant: tenantKey(e)})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// emitStep returns the EMIT of the event e to the Stream of the scheduled
// events with the clauses after its VALUES and their parameters.
func emitStep(e logentry.StreamEvent, clauses string, params ...history.Value) history.Step {
	typ, payload := EventText(e)
	return history.Step{SQL: "EMIT INTO " + workload.SchedStream + " (type, payload) VALUES ($p1, $p2)" + clauses, Params: append([]history.Value{history.StringValue(typ), history.BytesValue([]byte(payload))}, params...)}
}

// afterValue returns the INTERVAL of the period d.
func afterValue(d time.Duration) history.Value {
	iv, _ := timeval.IntervalFromMicros(d.Microseconds())
	return sqlmodel.IntervalValue(iv)
}

// scheduledResult returns the result of SELECT * of scheduled_events() that
// returns the events with the receipts.
func scheduledResult(t *testing.T, events ...logentry.StreamEvent) history.StepResult {
	t.Helper()
	res := readResult(events...)
	res.Columns = append(res.Columns, history.Column{Name: "_receipt"})
	for k, e := range events {
		if e.HasName {
			res.Rows[k][5] = history.StringValue(e.Name.Raw())
		}
		res.Rows[k] = append(res.Rows[k], history.StringValue(receiptOf(t, e)))
	}
	return res
}

// The name of the events of goodScheduledHistory.
const schedName = workload.MarkerEventName + ".0"

// The events of goodScheduledHistory: an event with a name that stays
// scheduled for an hour, an event that becomes visible after 50
// milliseconds, an event that a CANCEL cancels, and an event of VISIBLE AT
// in the past, which is visible at its commit.
var (
	evNamed    = schedEventOf(tenantA, 1, 11, 1000, 1000+time.Hour.Microseconds(), schedName)
	evShort    = schedEventOf(tenantA, 2, 12, 2000, 52000, "")
	evCanceled = schedEventOf(tenantA, 3, 13, 70000, 70000+time.Hour.Microseconds(), "")
	evPast     = schedEventOf(tenantA, 4, 18, 80000, 80000, "")
)

// The operations of goodScheduledHistory.
const (
	opSchedNamed = iota
	opSchedShort
	opSchedToCancel
	opSchedCancel
	opSchedIgnored
	opSchedReadScheduled
	opSchedReadVisible
	opSchedPast
)

// goodScheduledHistory returns a history that keeps every rule of the checks
// of the scheduled events.
func goodScheduledHistory(t *testing.T) *streamHistory {
	h := &streamHistory{t: t}
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(evNamed, " VISIBLE AFTER $p3 NAMED $p4", afterValue(time.Hour), history.StringValue(schedName)))
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(evShort, " VISIBLE AFTER $p3", afterValue(50*time.Millisecond)))
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(evCanceled, " VISIBLE AFTER $p3", afterValue(time.Hour)))
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, history.Step{SQL: "CANCEL ON " + workload.SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(receiptOf(t, evCanceled))}})
	ignored := schedEventOf(tenantA, 9, 14, 0, 0, schedName)
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(ignored, " VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE", afterValue(time.Hour), history.StringValue(schedName)))
	h.addOp(history.MethodQuery, tenantA, history.OK, &history.Response{Results: []history.StepResult{scheduledResult(t, evNamed)}}, history.Step{SQL: workload.ScheduledRead})
	h.addOp(history.MethodQuery, tenantA, history.OK, &history.Response{Results: []history.StepResult{readResult(evShort)}}, history.Step{SQL: "SELECT * FROM " + workload.SchedStream})
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(evPast, " VISIBLE AT $p3", history.TimestampValue(0, 0)))
	of := func(e logentry.StreamEvent) []streamEventOf { return []streamEventOf{{schedID, e}} }
	h.commits = []streamCommit{
		{op: opSchedNamed, shard: shardA, sched: of(evNamed), leader: int64(evNamed.EmittedAt)},
		{op: opSchedShort, shard: shardA, sched: of(evShort), leader: int64(evShort.EmittedAt)},
		{op: -1, shard: shardA, promote: of(evShort), leader: 60000},
		{op: opSchedToCancel, shard: shardA, sched: of(evCanceled), leader: int64(evCanceled.EmittedAt)},
		{op: opSchedCancel, shard: shardA, more: []logentry.Mutation{scheduledDelete(t, of(evCanceled)[0])}, leader: 75000},
		{op: opSchedIgnored, shard: shardA, leader: 76000},
		{op: opSchedPast, shard: shardA, events: of(evPast), leader: int64(evPast.EmittedAt)},
	}
	return h
}

func TestScheduledChecksPassAHistoryThatKeepsTheirRules(t *testing.T) {
	if vs := goodScheduledHistory(t).check(); len(vs) > 0 {
		t.Fatalf("the checks reported %v for a history that keeps their rules", vs)
	}
}

// EV-5: no entry makes an event visible before its visible_at, and the
// visible_at of an event is not before the time of its VISIBLE clause.
func TestScheduledChecksReportAnEventVisibleBeforeItsTime(t *testing.T) {
	h := goodScheduledHistory(t)
	h.commits[2].leader = 51999
	wantStreamViolation(t, h.check(), "EV-5", "with the leader time 51999, makes the event e12.0 visible before its visible_at 52000")

	h = goodScheduledHistory(t)
	early := evNamed
	early.VisibleAt = early.EmittedAt
	h.commits[0].sched, h.commits[0].events = nil, []streamEventOf{{schedID, early}}
	wantStreamViolation(t, h.check(), "EV-5", "gives the event e11.0 the visible_at 1000, before the time 3600001000 that its EMIT gives it")
}

// EV-5: a read of a Stream returns only events that became visible.
func TestScheduledChecksReportAReadOfAScheduledEvent(t *testing.T) {
	h := goodScheduledHistory(t)
	h.ops[opSchedReadVisible].Response = &history.Response{Results: []history.StepResult{readResult(evShort, evNamed)}}
	wantStreamViolation(t, h.check(), "EV-5", "statement 0 of operation 6 reads the event e11.0, which no committed entry made visible")
}

// EV-5: a canceled event never becomes visible, and the entry of a CANCEL
// removes its event from the scheduled index.
func TestScheduledChecksReportACanceledEventThatBecomesVisible(t *testing.T) {
	h := goodScheduledHistory(t)
	of := []streamEventOf{{schedID, evCanceled}}
	h.commits[4].more, h.commits[4].promote = nil, of
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 0 of the event e13.0, and makes the event visible")

	h = goodScheduledHistory(t)
	h.commits = append(h.commits, streamCommit{op: -1, shard: shardA, promote: of, leader: int64(evCanceled.VisibleAt)})
	wantStreamViolation(t, h.check(), "EV-5", "makes the event e13.0 visible, which the CANCEL of operation 3 canceled at LSN 5")

	h = goodScheduledHistory(t)
	h.commits[4].more = nil
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 0 of the event e13.0, and keeps the event in the scheduled index")
}

// EV-5: a CANCEL whose receipt names an event that became visible, that a
// CANCEL canceled, or that an entry deleted, does not commit.
func TestScheduledChecksReportACancelOfAnInvalidReceipt(t *testing.T) {
	h := goodScheduledHistory(t)
	h.ops[opSchedCancel].Request.Steps()[0].Params[0] = history.StringValue(receiptOf(t, evShort))
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 0 of the event e12.0, which became visible at LSN 3")

	h = goodScheduledHistory(t)
	again := h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, history.Step{SQL: "CANCEL ON " + workload.SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(receiptOf(t, evCanceled))}})
	h.commits = append(h.commits, streamCommit{op: again, shard: shardA, leader: 90000})
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 0 of the event e13.0, which the CANCEL of operation 3 canceled at LSN 5")

	h = goodScheduledHistory(t)
	h.commits[4].more = []logentry.Mutation{purgeRange(t, schedID, tenantA)}
	h.ops[opSchedCancel].Request = new(replaceSteps(*h.ops[opSchedCancel].Request, []history.Step{{SQL: "PURGE TENANT"}}))
	h.ops[opSchedIgnored].Request = new(replaceSteps(*h.ops[opSchedIgnored].Request, []history.Step{{SQL: "CANCEL ON " + workload.SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(receiptOf(t, evNamed))}}}))
	h.ops[opSchedReadScheduled].Response = &history.Response{Results: []history.StepResult{scheduledResult(t)}}
	h.ops[opSchedReadVisible].Response = &history.Response{Results: []history.StepResult{readResult()}}
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 0 of the event e11.0, which the committed entry at LSN 5 deleted")

	h = goodScheduledHistory(t)
	h.ops[opSchedPast].Request = new(replaceSteps(*h.ops[opSchedPast].Request, append(h.ops[opSchedPast].Request.Steps(), history.Step{SQL: "CANCEL ON " + workload.SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(receiptOf(t, evPast))}})))
	wantStreamViolation(t, h.check(), "EV-5", "has the CANCEL 1 of the event e18.0, which is visible at its commit")
}

// EV-5: at most one scheduled event of a Stream and a tenant has a name, and
// an EMIT of a name that a scheduled event holds emits no event.
func TestScheduledChecksReportTwoScheduledEventsWithOneName(t *testing.T) {
	h := goodScheduledHistory(t)
	second := schedEventOf(tenantA, 5, 14, 76000, 76000+time.Hour.Microseconds(), schedName)
	h.ops[opSchedIgnored].Request.Steps()[0] = emitStep(second, " VISIBLE AFTER $p3 NAMED $p4 ON CONFLICT IGNORE", afterValue(time.Hour), history.StringValue(schedName))
	h.commits[5].sched = []streamEventOf{{schedID, second}}
	vs := h.check()
	wantStreamViolation(t, vs, "EV-5", "after the committed entry at LSN 6, 2 scheduled events of the Stream ev_sched of the tenant tenant-a have one name, such as the events e11.0 and e14.0")
	wantStreamViolation(t, vs, "EV-5", "emits the event e14.0 with the name of the scheduled event e11.0")

	h = goodScheduledHistory(t)
	h.commits[0].sched = nil
	h.commits[0].events = []streamEventOf{{schedID, schedEventOf(tenantA, 1, 11, 1000, 1000, schedName)}}
	h.ops[opSchedNamed].Request.Steps()[0] = emitStep(evNamed, " VISIBLE AFTER $p3 NAMED $p4", afterValue(0), history.StringValue(schedName))
	h.ops[opSchedReadScheduled].Response = &history.Response{Results: []history.StepResult{scheduledResult(t)}}
	wantStreamViolation(t, h.check(), "TX-2", "does not append the event e14.0 that its batch emits to the Stream ev_sched")
}

// EV-5 and TX-2: a read of the scheduled events gives each event the receipt
// that names it, and returns no event that a batch removed from the
// scheduled index before the read started.
func TestScheduledChecksReportAReadOfTheScheduledEvents(t *testing.T) {
	h := goodScheduledHistory(t)
	res := scheduledResult(t, evNamed)
	res.Rows[0][len(res.Rows[0])-1] = history.StringValue(receiptOf(t, evShort))
	h.ops[opSchedReadScheduled].Response = &history.Response{Results: []history.StepResult{res}}
	wantStreamViolation(t, h.check(), "EV-5", "statement 0 of operation 5 reads the scheduled event e11.0 with a receipt that names another event")

	h = goodScheduledHistory(t)
	h.ops[opSchedReadScheduled].Response = &history.Response{Results: []history.StepResult{scheduledResult(t, evNamed, evCanceled)}}
	wantStreamViolation(t, h.check(), "TX-2", "statement 0 of operation 5 reads the scheduled event e13.0, which the committed entry at LSN 5 of operation 3 removed from the scheduled events")
}

// TestScheduledScenesAreCounted counts the scenes of the scheduled events on
// a history that has each of them once: an EMIT whose time of VISIBLE AT
// came during its transaction, a CANCEL that the visibility of its event
// beat, two overlapping EMITs of one name by two workers, an event that a
// kill left scheduled and that the next life made visible, and a jump of
// the clock back while an event is scheduled.
func TestScheduledScenesAreCounted(t *testing.T) {
	h := goodScheduledHistory(t)
	// The time of VISIBLE AT of the event of the past came after the commit
	// of the ignored EMIT, at 76000, and before its own commit, at 80000.
	h.ops[opSchedPast].Request.Steps()[0] = emitStep(evPast, " VISIBLE AT $p3", microsValue(79000))
	// A CANCEL of the short event starts after its commit, at LSN 2, and
	// fails: the event became visible at LSN 3, before the commit of the
	// CANCEL.
	lost := h.addOp(history.MethodExecuteTx, tenantA, history.Fail, nil, history.Step{SQL: "CANCEL ON " + workload.SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(receiptOf(t, evShort))}})
	h.ops[lost].Reason, h.ops[lost].Invoked, h.ops[lost].Ended = "RECEIPT_INVALID", 3, 4
	// An EMIT of the name of the first EMIT of another worker overlaps it,
	// and fails.
	rival := schedEventOf(tenantA, 9, 15, 0, 0, schedName)
	other := h.addOp(history.MethodExecuteTx, tenantA, history.Fail, nil, emitStep(rival, " VISIBLE AFTER $p3 NAMED $p4", afterValue(time.Hour), history.StringValue(schedName)))
	h.ops[other].Reason, h.ops[other].Worker, h.ops[other].Invoked, h.ops[other].Ended = "NAMED_EVENT_EXISTS", 1, 0, 2
	// A kill ended life 0 after the commit of the short event, and the batch
	// of life 1 that comes next made the event visible when it decided its
	// entry: the entry that makes the event visible has the leader time of
	// the entry of the batch.
	for i := range h.ops {
		if i != opSchedNamed && i != opSchedShort && i != other {
			h.ops[i].Request.Life = 1
		}
	}
	h.commits[2].leader = int64(evCanceled.EmittedAt)
	// An event VISIBLE AFTER the limit of 365 days, which a CANCEL NAMED
	// cancels, and an EMIT past the limit and one that breaks a CHECK
	// constraint, which fail.
	far := schedEventOf(tenantA, 10, 16, 90000, 90000+workload.VisibleLimit.Microseconds(), schedName+".far")
	farOp := h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(far, " VISIBLE AFTER $p3 NAMED $p4", afterValue(workload.VisibleLimit), history.StringValue(far.Name.Raw())))
	cancelOp := h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, history.Step{SQL: "CANCEL ON " + workload.SchedStream + " NAMED $p1", Params: []history.Value{history.StringValue(far.Name.Raw())}})
	of := func(e logentry.StreamEvent) []streamEventOf { return []streamEventOf{{schedID, e}} }
	h.commits = append(h.commits,
		streamCommit{op: farOp, shard: shardA, sched: of(far), leader: int64(far.EmittedAt)},
		streamCommit{op: cancelOp, shard: shardA, more: []logentry.Mutation{scheduledDelete(t, of(far)[0])}, leader: 95000},
	)
	for _, reason := range []string{"INVALID_VALUE", "CHECK_VIOLATION"} {
		k := h.addOp(history.MethodExecuteTx, tenantA, history.Fail, nil, emitStep(schedEventOf(tenantA, 11, 17, 0, 0, ""), " VISIBLE AFTER $p3", afterValue(2*workload.VisibleLimit)))
		h.ops[k].Reason, h.ops[k].Request.FailsWith = reason, opt.Some(reason)
	}
	c := h.checker()
	if len(c.Violations()) > 0 {
		t.Fatalf("the checks reported %v for a history that keeps their rules", c.Violations())
	}
	if err := c.streams.CountScheduledScenes(c.streamEnv()); err != nil {
		t.Fatal(err)
	}
	// The clock jumped back after the first EMIT ended, and the event of the
	// first EMIT is still scheduled at the commit of a later request.
	c.findings.AddScenes(CountLifeScheduledScenes(c, workload.LifeEnds{Killed: []int{0}, Back: []workload.ClockJump{{At: 2}}}))
	for _, name := range ScheduledSceneNames {
		if c.Scenes()[name] != 1 {
			t.Errorf("the checks counted the scene %s %d times, want 1: %v", name, c.Scenes()[name], c.Scenes())
		}
	}
}

// extended returns goodScheduledHistory with a lone extension of the named
// event that succeeded, and, with entry, the entry without a batch that
// extends it at the entry date entryDate, to the visible_at at.
func extended(t *testing.T, entry bool, entryDate, at int64) *streamHistory {
	h := goodScheduledHistory(t)
	h.consumes = []history.ConsumeRecord{{Kind: history.ConsumeSettle, Settle: &history.SettleRecord{
		Actions: []history.Settlement{{Receipt: receiptOf(t, evNamed), Action: history.SettleExtendScheduled, Target: workload.SchedStream}}, Outcome: history.OK, Reasons: []string{""},
	}}}
	if entry {
		e := evNamed
		e.VisibleAt = ids.EpochMicros(at)
		h.commits = append(h.commits, streamCommit{op: -1, shard: shardA, more: []logentry.Mutation{scheduledPut(t, streamEventOf{schedID, e}, 0)}, leader: entryDate})
	}
	return h
}

// An extension of a scheduled event with VISIBLE AFTER moves its
// visible_at to the entry date of its entry plus its period (including after a
// backward wall-clock jump), and a lone Extend that succeeded extends its
// event in a committed entry.
func TestScheduledChecksFollowAnExtension(t *testing.T) {
	c := extended(t, true, 100000, 100000+time.Hour.Microseconds()).checker()
	c.streams.CheckExtends(c.streamEnv())
	if len(c.Violations()) > 0 {
		t.Fatalf("the checks reported %v for an extension that keeps their rules", c.Violations())
	}
	c = extended(t, true, 100000, 100001+time.Hour.Microseconds()).checker()
	wantStreamViolation(t, c.Violations(), "EV-5", "extends the scheduled event e11.0 to the visible_at")
	// Backward wall-clock jump: evNamed was emitted at 1000 (old visible_at = 1000 + 1h),
	// and Extend commits at entry date 500 -> new visible_at = 500 + 1h (< old visible_at).
	c = extended(t, true, 500, 500+time.Hour.Microseconds()).checker()
	c.streams.CheckExtends(c.streamEnv())
	if len(c.Violations()) > 0 {
		t.Fatalf("the checks reported %v for an extension after a backward clock jump", c.Violations())
	}
	c = extended(t, true, 500, 500+time.Hour.Microseconds()-1).checker()
	wantStreamViolation(t, c.Violations(), "EV-5", "extends the scheduled event e11.0 to the visible_at")
	c = extended(t, true, 500, 1000+time.Hour.Microseconds()).checker()
	wantStreamViolation(t, c.Violations(), "EV-5", "extends the scheduled event e11.0 to the visible_at")
	c = extended(t, false, 100000, 0).checker()
	c.streams.CheckExtends(c.streamEnv())
	wantStreamViolation(t, c.Violations(), "EV-5", "lone extensions with Extend of the scheduled event e11.0 succeeded, and 0 committed entries extended it")
}

// A CANCEL NAMED deletes the scheduled event of its name.
func TestScheduledChecksReportACancelByNameThatKeepsTheEvent(t *testing.T) {
	h := goodScheduledHistory(t)
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, history.Step{SQL: "CANCEL ON " + workload.SchedStream + " NAMED $p1", Params: []history.Value{history.StringValue(schedName)}})
	h.commits = append(h.commits, streamCommit{op: len(h.ops) - 1, shard: shardA, leader: 99000})
	wantStreamViolation(t, h.check(), "EV-5", "by its name, and keeps the event in the scheduled index")
}

// No event becomes visible more than 365 days after its commit.
func TestScheduledChecksReportAnEventVisibleAfterTheLimit(t *testing.T) {
	h := goodScheduledHistory(t)
	far := schedEventOf(tenantA, 10, 16, 90000, 90000+workload.VisibleLimit.Microseconds()+1, "")
	h.addOp(history.MethodExecuteTx, tenantA, history.OK, &history.Response{}, emitStep(far, " VISIBLE AFTER $p3", afterValue(workload.VisibleLimit+time.Microsecond)))
	h.commits = append(h.commits, streamCommit{op: len(h.ops) - 1, shard: shardA, sched: []streamEventOf{{schedID, far}}, leader: int64(far.EmittedAt)})
	wantStreamViolation(t, h.check(), "EV-5", "more than the 31536000000000 that VISIBLE AT and VISIBLE AFTER take")
}
