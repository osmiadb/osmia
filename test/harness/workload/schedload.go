package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the scheduled events of a run on a server. Between their other
// requests, the workers send requests on the scheduled events, from streams
// of random numbers of their own (StreamScheduled):
//
//   - a batch that emits events with VISIBLE AFTER or VISIBLE AT, with EMIT
//     and with structured EmitMutations, sometimes with rows of a table in
//     the same transaction. An event becomes visible within a second after
//     the commit, after an hour, at once, at a time far in the past or far
//     in the future, or at a time that the client sets at the send to its
//     clock plus a few milliseconds, so that the time and the commit race.
//     The client keeps the receipts that some of these batches return,
//   - a batch that cancels the event of a receipt that the client kept, or
//     of markerReceipt when it kept none, which is no receipt. It comes
//     sometimes right after the batch whose answer gave the receipt, so that
//     the CANCEL and the time of the event race,
//   - a Transaction that emits an event with RETURNING receipt, and cancels
//     it with that receipt in the same transaction,
//   - a Transaction that reads the receipt of the next scheduled event
//     without a name with scheduled_events(), and cancels it,
//   - a Transaction that emits an event in CommitTx.steps, with RETURNING
//     seq, emitted_at, visible_at, and receipt, which the commit gives,
//   - a Transaction that emits an event with a name of its own, with ON
//     CONFLICT IGNORE and RETURNING receipt, and then in CommitTx.steps
//     cancels it with the receipt, or with CANCEL NAMED and its name, and
//     emits an event with the same name, with ON CONFLICT IGNORE and the
//     RETURNING of the commit,
//   - a batch that emits an event with a name, with ON CONFLICT REJECT or
//     IGNORE, or without ON CONFLICT, and with ON ROW ERROR SKIP at times,
//     which skips the event of a name that a scheduled event holds,
//   - a Query that reads the scheduled events with scheduled_events(), on
//     one page, or a page at a time of its tenant, or that
//     reads the visible events.
//
// A name is one of eventNames, or a name of its own of a Transaction that
// cancels its event and emits another with the name. Only an event that
// stays scheduled for an hour or more, or that is visible at its commit, has
// one, so that no event with a name becomes visible after its commit in a
// run, and the run of the batches one at a time in the commit order gives
// each EMIT with a name of eventNames the result of the run. A CANCEL
// cancels only events without a name, or the event with a name of its own
// of its Transaction, for the same reason: the serial run leaves out each
// CANCEL, whose receipt names an event of the run. The serial run gives the
// second EMIT with the name of its own another name (renameAfterCancel), so
// that it emits its event as in the run, and the checks do not compare the
// result of an EMIT with RETURNING.
//
// An event without a name has NAMED NULL now and then, which gives it no
// name. The setup emits an event with the first name to the Stream of the
// scheduled events, for each tenant (setupEvents). Before
// its other requests, worker 0 sends the requests of SchedSetupOps, which
// meet the defects of the scheduled events, cancel scheduled events of
// ev_q by receipt and by name, and probe the limits of the values of an
// EMIT (limitProbes). In about one load in
// dropOneIn, in the second half of the requests of a worker, the load drops
// the Stream of the scheduled events and creates it again, in one batch or
// in two.

// eventNames are the names of the events of the load.
var EventNames = []string{MarkerEventName + ".0", MarkerEventName + ".1", MarkerEventName + ".2"}

// visKind is the kind of the visibility of an event of the load.
type VisKind uint8

const (
	// visNone makes the event visible at the commit, with no receipt.
	VisNone VisKind = iota
	// visAfter is VISIBLE AFTER a period.
	VisAfter
	// visAt is VISIBLE AT a time.
	VisAt
	// visSoon is VISIBLE AT a time that the client sets at the send: its
	// clock plus soon.
	VisSoon
)

// visibility is when an event of the load becomes visible, and its name.
type Visibility struct {
	Kind  VisKind
	After time.Duration
	At    time.Time
	Soon  time.Duration
	// name is the name of NAMED, or "". conflict is the ON CONFLICT of the
	// name, or 0 for none. nullName says NAMED NULL, which gives the event no
	// name, with the ON CONFLICT of conflict.
	Name     string
	Conflict syntax.EmitConflict
	NullName bool
	// receipt says RETURNING _receipt, and committed RETURNING _seq,
	// _emitted_at, _visible_at, _receipt: the columns that the commit gives,
	// which only a batch and CommitTx.steps return.
	Receipt, Committed bool
}

// clause writes the clauses of the visibility of an EMIT after its HEADERS,
// and their parameters, and its RETURNING unless the EMIT has FROM, whose
// clauses come before its RETURNING. at is the index of the parameter that
// the client sets at the send, and ok says that there is one.
func (v Visibility) Clause(sql *strings.Builder, params *[]history.Value, from bool) (at int, ok bool) {
	switch v.Kind {
	case VisNone:
	case VisAfter:
		iv, _ := timeval.IntervalFromMicros(v.After.Microseconds())
		sql.WriteString(" VISIBLE AFTER " + Mark(len(*params)))
		*params = append(*params, sqlmodel.IntervalValue(iv))
	case VisAt:
		sql.WriteString(" VISIBLE AT " + Mark(len(*params)))
		*params = append(*params, history.TimestampValue(v.At.Unix(), int32(v.At.Nanosecond())))
	case VisSoon:
		sql.WriteString(" VISIBLE AT " + Mark(len(*params)))
		at, ok = len(*params), true
		*params = append(*params, history.NullValue())
	}
	if v.Name != "" || v.NullName && v.Kind != VisNone {
		sql.WriteString(" NAMED " + Mark(len(*params)))
		name := history.StringValue(v.Name)
		if v.Name == "" {
			name = history.NullValue()
		}
		*params = append(*params, name)
		switch v.Conflict {
		case syntax.ConflictReject:
			sql.WriteString(" ON CONFLICT REJECT")
		case syntax.ConflictIgnore:
			sql.WriteString(" ON CONFLICT IGNORE")
		}
	}
	switch {
	case from:
	case v.Committed:
		sql.WriteString(" RETURNING " + CommittedReturning)
	case v.Receipt:
		sql.WriteString(" RETURNING _receipt")
	}
	return at, ok
}

// structured gives the EmitMutation em the visibility v. A structured event
// has no visibility of the client's clock.
func (v Visibility) Structured(em *history.Emit) {
	switch v.Kind {
	case VisAfter:
		after := v.After.Microseconds()
		em.VisibleAfter = &after
	case VisAt:
		at := v.At
		em.VisibleAt = &at
	case VisNone, VisSoon:
	}
	em.Name, em.IgnoreConflict = v.Name, v.Conflict == syntax.ConflictIgnore
}

// paramPlace is a parameter of a statement of a request.
type ParamPlace struct{ Step, Param int }

// soonParam is a parameter of VISIBLE AT that the client sets at the send to
// its clock plus after.
type SoonParam struct {
	Place ParamPlace
	After time.Duration
}

// schedFill is what the client sets in a request at its send, and keeps of
// its answer.
type SchedFill struct {
	Soon []SoonParam
	// Cancel, when present, is the parameter of a CANCEL that the client sets
	// to a receipt that it kept for the tenant of the request, or to
	// markerReceipt when it kept none.
	Cancel opt.Val[ParamPlace]
	// Keep says that the client keeps the receipts that the answer gives.
	Keep bool
}

// schedOpOneIn says how often a worker sends a request on the scheduled
// events: before each of its requests, in about one in schedOpOneIn.
const schedOpOneIn = 20

// The times of the visibilities of the load. A short period is up to
// shortAfter, about the time of the start of a server and of its reads after
// the load, so that an event that a kill leaves scheduled becomes visible in
// the life after the kill. A period of an event that a CANCEL follows at
// once, and a time of the client, are up to soonAfter, about the time of a
// commit.
const (
	shortAfter = time.Second
	soonAfter  = 5 * time.Millisecond
)

// pastTime is the time of VISIBLE AT far in the past, and farAfter the
// period of VISIBLE AFTER far in the future, within the 365 days that
// VISIBLE AFTER takes.
var pastTime = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

const farAfter = 300 * 24 * time.Hour

// schedVisibility returns the visibility of an event without a name, with
// the random numbers of rng. One in nullNameOneIn has NAMED NULL, which
// gives it no name.
func schedVisibility(rng *rand.Rand) Visibility {
	v := schedTime(rng)
	if v.Kind != VisSoon && rng.IntN(nullNameOneIn) == 0 {
		v.NullName, v.Conflict = true, syntax.EmitConflict(rng.IntN(3))
	}
	return v
}

// nullNameOneIn says how often an event without a name has NAMED NULL.
const nullNameOneIn = 6

// schedTime returns the time of the visibility of an event without a name,
// with the random numbers of rng.
func schedTime(rng *rand.Rand) Visibility {
	switch k := rng.IntN(100); {
	case k < 40:
		return Visibility{Kind: VisAfter, After: time.Millisecond + time.Duration(rng.Int64N(int64(shortAfter)))}
	case k < 55:
		return Visibility{Kind: VisAfter, After: time.Hour}
	case k < 60:
		return Visibility{Kind: VisAfter, After: -time.Duration(rng.IntN(2)) * time.Second}
	case k < 70:
		return Visibility{Kind: VisAfter, After: farAfter + time.Duration(rng.IntN(1000))*time.Second}
	case k < 75:
		return Visibility{Kind: VisAt, At: pastTime}
	}
	return Visibility{Kind: VisSoon, Soon: time.Duration(rng.Int64N(int64(soonAfter)))}
}

// raceVisibility returns the visibility of an event that a CANCEL follows at
// once: a period of VISIBLE AFTER up to soonAfter.
func raceVisibility(rng *rand.Rand) Visibility {
	return Visibility{Kind: VisAfter, After: time.Duration(rng.Int64N(int64(soonAfter)))}
}

// namedVisibility returns the visibility of an event with a name, with the
// random numbers of rng: it stays scheduled for an hour or more, or it is
// visible at the commit, and so holds no name.
func namedVisibility(rng *rand.Rand) Visibility {
	v := Visibility{Kind: VisAfter, After: time.Hour}
	switch k := rng.IntN(100); {
	case k < 30:
		v = Visibility{Kind: VisAfter, After: farAfter + time.Duration(rng.IntN(1000))*time.Second}
	case k < 40:
		v = Visibility{Kind: VisAt, At: pastTime}
	}
	v.Name = EventNames[rng.IntN(len(EventNames))]
	v.Conflict = syntax.EmitConflict(rng.IntN(3))
	return v
}

// schedEvents returns n events of the next batch with the tenant ID tn, or
// with none, to the Stream of the scheduled events, as events does. Each has
// a visibility that vis gives, and in a batch, some go structured, without a
// visibility of the client's clock.
func (p *Planner) schedEvents(rng *rand.Rand, tn string, n int, batch bool, vis func(*rand.Rand) Visibility) []LoadEvent {
	events := p.Events(rng, tn, n, false)
	for k := range events {
		e := &events[k]
		e.Stream, e.Structured, e.Vis = SchedStream, false, vis(rng)
		if batch && e.Vis.Kind != VisSoon && rng.IntN(4) == 0 {
			e.Structured = true
		}
	}
	return events
}

// schedOp returns requests on the scheduled events, with the random numbers
// of rng.
func (p *Planner) SchedOp(rng *rand.Rand) []TxOp {
	tn := p.Tenants[rng.IntN(len(p.Tenants))]
	switch k := rng.IntN(100); {
	case k < 30:
		return []TxOp{p.schedEmitOp(rng, tn, rng.IntN(3) == 0, schedVisibility)}
	case k < 45:
		// The cancel comes right after the commit, about when the events
		// become visible.
		return []TxOp{p.schedEmitOp(rng, tn, true, raceVisibility), p.cancelKeptOp(tn)}
	case k < 50:
		return []TxOp{p.cancelKeptOp(tn)}
	case k < 54:
		return []TxOp{p.emitCancelOp(rng, tn, schedVisibility(rng))}
	case k < 56:
		return []TxOp{p.emitCommitOp(rng, tn)}
	case k < 58:
		return []TxOp{p.RenameOp(rng, tn)}
	case k < 64:
		return []TxOp{p.readCancelOp(tn)}
	case k < 76:
		events := p.Events(rng, tn, 1, false)
		events[0].Stream, events[0].Vis = SchedStream, namedVisibility(rng)
		events[0].Structured = rng.IntN(4) == 0
		// With ON ROW ERROR SKIP, a name that a scheduled event holds
		// skips the event with NAMED_EVENT_EXISTS, and fails no batch.
		events[0].Skip = !events[0].Structured && events[0].Vis.Conflict != syntax.ConflictIgnore && rng.IntN(2) == 0
		steps, emits := p.EmitSteps(tn, events)
		return []TxOp{{
			Tenant: tn,
			Body: ExecuteTxBody{
				Mode:        BatchReadWrite(),
				Steps:       p.MarkedIn(tn, steps),
				Emits:       emits,
				Settlements: nil,
				Idempotency: opt.None[BatchIdempotency](),
				Limit:       0,
				Cut:         opt.None[BatchCut](),
				Sched:       opt.None[SchedFill](),
			},
		}}
	case k < 92:
		return []TxOp{p.scheduledReadOp(rng, tn)}
	}
	return []TxOp{QueryStepOp(tn, history.Step{SQL: "SELECT * FROM " + SchedStream + " ORDER BY _seq"})}
}

// schedEmitOp returns a batch with the tenant ID tn, that emits
// scheduled events with the visibilities that vis gives, sometimes with rows
// of a table. It goes as a batch or as a Transaction, unless it has a
// structured EmitMutation, which only a batch has. With keep, the client
// keeps the receipts of its events: a batch returns the receipts of its
// EMIT statements.
func (p *Planner) schedEmitOp(rng *rand.Rand, tn string, keep bool, vis func(*rand.Rand) Visibility) TxOp {
	events := p.schedEvents(rng, tn, 1+rng.IntN(2), true, vis)
	for k := range events {
		events[k].Vis.Receipt = keep && !events[k].Structured
	}
	steps, emits, soon := p.EmitStepsSoon(tn, events)
	if rng.IntN(3) == 0 {
		writes := p.Writes(rng, tn)
		for k := range soon {
			soon[k].Place.Step += len(writes)
		}
		steps = append(writes, steps...)
	}
	sched := SchedFill{Soon: soon, Cancel: opt.None[ParamPlace](), Keep: keep || len(emits) > 0}
	if len(emits) == 0 && !keep && rng.IntN(100) < SameStatementsPercent {
		return TxOp{
			Tenant: tn,
			Body: TransactionBody{
				Steps:       p.MarkedIn(tn, steps),
				Decide:      nil,
				Rollback:    false,
				ReadOnly:    false,
				StepRefusal: false,
				Idempotency: opt.None[TxIdempotency](),
				Commit:      opt.None[TxCommitSteps](),
				Cut:         opt.None[TxStreamCut](),
				Sched:       opt.Some(sched),
				Settlements: nil,
				Between:     opt.None[TxBetween](),
			},
		}
	}
	return TxOp{
		Tenant: tn,
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       p.MarkedIn(tn, steps),
			Emits:       emits,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.Some(sched),
		},
	}
}

// cancelKeptOp returns a batch with the tenant ID tn, that
// cancels the event of a receipt that the client kept.
func (p *Planner) cancelKeptOp(tn string) TxOp {
	steps := p.MarkedIn(tn, []history.Step{{SQL: "CANCEL ON " + SchedStream + " RECEIPT $p1", Params: []history.Value{history.NullValue()}}})
	return TxOp{
		Tenant: tn,
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.Some(SchedFill{Soon: nil, Cancel: opt.Some(ParamPlace{}), Keep: false}),
		},
	}
}

// emitCancelOp returns a Transaction with the tenant ID tn,
// that emits an event with the visibility vis and RETURNING receipt, and
// then cancels it with the receipt, in the same transaction. An event that
// is visible at the commit has a receipt that is not valid then, so the
// commit fails.
func (p *Planner) emitCancelOp(rng *rand.Rand, tn string, vis Visibility) TxOp {
	return p.emitCancelOn(rng, tn, SchedStream, vis)
}

// emitCancelOn is emitCancelOp with the Stream or the Queue target.
func (p *Planner) emitCancelOn(rng *rand.Rand, tn, target string, vis Visibility) TxOp {
	events := p.Events(rng, tn, 1, false)
	vis.Receipt = true
	events[0].Stream, events[0].Structured, events[0].Vis, events[0].Join = target, false, vis, false
	steps, _, soon := p.EmitStepsSoon(tn, events)
	p.Markers++
	marker := MarkerStepIn(tn, p.Markers)
	return TxOp{
		Tenant: tn,
		Body: TransactionBody{
			Steps: steps,
			Decide: func(res []history.StepResult) ([]history.Step, bool) {
				r, ok := FirstReceipt(res)
				if !ok {
					return nil, true
				}
				return []history.Step{{SQL: "CANCEL ON " + target + " RECEIPT $p1", Params: []history.Value{history.StringValue(r)}}, marker}, false
			},
			Rollback:    false,
			ReadOnly:    false,
			StepRefusal: false,
			Idempotency: opt.None[TxIdempotency](),
			Commit:      opt.None[TxCommitSteps](),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.Some(SchedFill{Soon: soon, Cancel: opt.None[ParamPlace](), Keep: false}),
			Settlements: nil,
			Between:     opt.None[TxBetween](),
		},
	}
}

// emitCommitOp returns a Transaction with the tenant ID tn,
// that sometimes writes rows of a table, and emits an event with a
// visibility of schedVisibility and RETURNING seq, emitted_at, visible_at,
// and receipt, in CommitTx.steps with its marker: an interactive statement
// cannot return the columns that the commit gives.
func (p *Planner) emitCommitOp(rng *rand.Rand, tn string) TxOp {
	events := p.schedEvents(rng, tn, 1, false, schedVisibility)
	events[0].Vis.Committed = true
	steps, _, soon := p.EmitStepsSoon(tn, events)
	if rng.IntN(2) == 0 {
		writes := p.Writes(rng, tn)
		for k := range soon {
			soon[k].Place.Step += len(writes)
		}
		steps = append(writes, steps...)
	}
	return TxOp{
		Tenant: tn,
		Body: TransactionBody{
			Steps:       p.MarkedIn(tn, steps),
			Decide:      nil,
			Rollback:    false,
			ReadOnly:    false,
			StepRefusal: false,
			Idempotency: opt.None[TxIdempotency](),
			Commit:      opt.Some(TxCommitSteps{Count: 2, Only: true}),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.Some(SchedFill{Soon: soon, Cancel: opt.None[ParamPlace](), Keep: false}),
			Settlements: nil,
			Between:     opt.None[TxBetween](),
		},
	}
}

// renameOp returns a Transaction with the tenant ID tn, that
// emits an event with a name of its own that stays scheduled, with ON
// CONFLICT IGNORE and RETURNING receipt, and then in CommitTx.steps cancels
// it with the receipt and emits another event with the same name, with ON
// CONFLICT IGNORE and RETURNING seq, emitted_at, visible_at, and receipt.
// The CANCEL releases the name, so the second EMIT emits its event.
func (p *Planner) RenameOp(rng *rand.Rand, tn string) TxOp {
	return p.renameOn(rng, tn, SchedStream, rng.IntN(2) == 0)
}

// renameOn is renameOp with the Stream or the Queue target. With named, the
// CANCEL names the event by its name with CANCEL ON <target> NAMED, and
// asserts that it cancels one event.
func (p *Planner) renameOn(rng *rand.Rand, tn, target string, named bool) TxOp {
	p.Markers++
	name := fmt.Sprintf("%s.own.%d", MarkerEventName, p.Markers)
	marker := MarkerStepIn(tn, p.Markers)
	events := p.Events(rng, tn, 2, false)
	for k := range events {
		vis := Visibility{Kind: VisAfter, After: time.Hour}
		if rng.IntN(2) == 0 {
			vis = Visibility{Kind: VisAfter, After: farAfter + time.Duration(rng.IntN(1000))*time.Second}
		}
		vis.Name, vis.Conflict = name, syntax.ConflictIgnore
		vis.Receipt, vis.Committed = k == 0, k == 1
		events[k].Stream, events[k].Structured, events[k].Vis, events[k].Join = target, false, vis, false
	}
	steps, _, _ := p.EmitStepsSoon(tn, events)
	var decide func([]history.StepResult) ([]history.Step, bool)
	if named {
		cancel := history.Step{SQL: "CANCEL ON " + target + " NAMED $p1", Params: []history.Value{history.StringValue(name)}, Assert: history.MatchedBound(history.AssertEq, 1)}
		decide = func([]history.StepResult) ([]history.Step, bool) {
			return []history.Step{cancel, steps[1], marker}, false
		}
	} else {
		decide = func(res []history.StepResult) ([]history.Step, bool) {
			r, ok := FirstReceipt(res)
			if !ok {
				return nil, true
			}
			return []history.Step{{SQL: "CANCEL ON " + SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(r)}}, steps[1], marker}, false
		}
	}
	return TxOp{
		Tenant: tn,
		Body: TransactionBody{
			Steps:       steps[:1],
			Decide:      decide,
			Rollback:    false,
			ReadOnly:    false,
			StepRefusal: false,
			Idempotency: opt.None[TxIdempotency](),
			Commit:      opt.Some(TxCommitSteps{Count: 3, Only: true}),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.None[SchedFill](),
			Settlements: nil,
			Between:     opt.None[TxBetween](),
		},
	}
}

// readCancelOp returns a Transaction with the tenant ID tn that reads the
// receipt of the next scheduled event without a name of its tenant, and
// cancels it. It ends with RollbackTx when it reads none.
func (p *Planner) readCancelOp(tn string) TxOp {
	p.Markers++
	marker := MarkerStepIn(tn, p.Markers)
	read := history.Step{SQL: "SELECT _receipt FROM scheduled_events(" + SchedStream + ") WHERE _name IS NULL ORDER BY _visible_at LIMIT 1"}
	return TxOp{
		Tenant: tn,
		Body: TransactionBody{
			Steps: []history.Step{read},
			Decide: func(res []history.StepResult) ([]history.Step, bool) {
				r, ok := FirstReceipt(res)
				if !ok {
					return nil, true
				}
				return []history.Step{{SQL: "CANCEL ON " + SchedStream + " RECEIPT $p1", Params: []history.Value{history.StringValue(r)}}, marker}, false
			},
			Rollback:    false,
			ReadOnly:    false,
			StepRefusal: false,
			Idempotency: opt.None[TxIdempotency](),
			Commit:      opt.None[TxCommitSteps](),
			Cut:         opt.None[TxStreamCut](),
			Sched:       opt.None[SchedFill](),
			Settlements: nil,
			Between:     opt.None[TxBetween](),
		},
	}
}

// firstReceipt returns the first receipt of the last result of res.
func FirstReceipt(res []history.StepResult) (string, bool) {
	if len(res) == 0 {
		return "", false
	}
	r := res[len(res)-1]
	col := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "_receipt" })
	if col < 0 || len(r.Rows) == 0 || r.Rows[0][col].String == nil {
		return "", false
	}
	return *r.Rows[0][col].String, true
}

// scheduledReadOp returns a Query with the tenant ID tn of the scheduled
// events of the Stream of the scheduled events: all of them, in the order of
// _visible_at or in no order, or a page at a time.
func (p *Planner) scheduledReadOp(rng *rand.Rand, tn string) TxOp {
	step := history.Step{SQL: ScheduledRead}
	switch rng.IntN(3) {
	case 0:
		step.SQL += " ORDER BY _visible_at"
	case 1:
		step.SQL += " ORDER BY _visible_at"
		step.PageSize = uint32(1 + rng.IntN(3))
		return TxOp{
			Tenant: tn,
			Body: QueryPageWalkBody{
				Step:     step,
				ChainID:  0,
				Backward: false,
				MaxPages: 4,
				Yield:    false,
				Between:  opt.None[TxOp](),
				FollowUp: opt.None[QueryPageFollowUp](),
			},
		}
	}
	return QueryStepOp(tn, step)
}

// SchedSetupOps returns the requests on the scheduled events that worker 0
// sends before its other requests, with the first tenant of the load. They
// meet each
// defect of the scheduled events in each run on a server:
//
//   - an EMIT with the first name, with ON CONFLICT IGNORE, while the event
//     of the setup with that name is scheduled: it emits no event, so a
//     second scheduled event with the name breaks EV-5. It refers to the
//     Stream, so a decision that makes the events of the setup visible then
//     makes them visible before their visible_at,
//   - a Transaction that emits an event that becomes visible after an hour
//     and cancels it, which never becomes visible then,
//   - a Transaction that emits an event that is visible at the commit and
//     cancels it, whose commit fails because the receipt is not valid then,
//   - a Transaction that emits an event in CommitTx.steps with the RETURNING
//     of the columns that the commit gives, and one that cancels an event
//     with a name and emits another with the same name in CommitTx.steps.
func (p *Planner) SchedSetupOps(rng *rand.Rand) []TxOp {
	tn := p.Tenants[0]
	events := p.Events(rng, tn, 1, false)
	events[0].Stream, events[0].Structured = SchedStream, false
	events[0].Vis = Visibility{Kind: VisAfter, After: time.Hour, Name: EventNames[0], Conflict: syntax.ConflictIgnore}
	steps, _ := p.EmitSteps(tn, events)
	return append([]TxOp{
		ExecuteTxOp(tn, p.MarkedIn(tn, steps)...),
		p.emitCancelOp(rng, tn, Visibility{Kind: VisAfter, After: time.Hour}),
		p.emitCancelOp(rng, tn, Visibility{Kind: VisAt, At: pastTime}),
		p.emitCommitOp(rng, tn),
		p.RenameOp(rng, tn),
		p.renameOn(rng, tn, SchedStream, true),
		p.renameOn(rng, tn, QueueName, true),
		p.emitCancelOn(rng, tn, QueueName, Visibility{Kind: VisAfter, After: time.Hour}),
	}, p.limitProbes(rng, tn)...)
}

// limitProbes returns the batches of the tenant tn that emit at the limits
// of the values of an EMIT, with the random numbers of rng: VISIBLE AFTER
// visibleLimit, which commits, VISIBLE AT a time an hour before the limit
// of the clock of the client, which commits on a server whose clock is
// within an hour of it, VISIBLE AFTER a microsecond past the limit and
// VISIBLE AT a day past it, which fail with INVALID_VALUE, and an event whose
// n breaks the CHECK constraint of its Stream, which fails with
// CHECK_VIOLATION. Each that fails has the reason in its failsWith.
func (p *Planner) limitProbes(rng *rand.Rand, tn string) []TxOp {
	probe := func(vis Visibility, n int64, failsWith string) TxOp {
		events := p.Events(rng, tn, 1, false)
		e := &events[0]
		e.Stream, e.Structured, e.Join, e.Vis = SchedStream, false, false, vis
		if n < 0 {
			e.Cols = []ColValue{{Name: "n", V: history.Int64Value(n)}}
		}
		steps, _, soon := p.EmitStepsSoon(tn, events)
		return TxOp{
			Tenant:    tn,
			FailsWith: failsWith,
			Body: ExecuteTxBody{
				Mode:        BatchReadWrite(),
				Steps:       p.MarkedIn(tn, steps),
				Emits:       nil,
				Settlements: nil,
				Idempotency: opt.None[BatchIdempotency](),
				Limit:       0,
				Cut:         opt.None[BatchCut](),
				Sched:       opt.Some(SchedFill{Soon: soon, Cancel: opt.None[ParamPlace](), Keep: false}),
			},
		}
	}
	invalid := reasons.InvalidValue.Reason()
	return []TxOp{
		probe(Visibility{Kind: VisAfter, After: VisibleLimit}, 0, ""),
		probe(Visibility{Kind: VisSoon, Soon: VisibleLimit - time.Hour}, 0, ""),
		probe(Visibility{Kind: VisAfter, After: VisibleLimit + time.Microsecond}, 0, invalid),
		probe(Visibility{Kind: VisSoon, Soon: VisibleLimit + 24*time.Hour}, 0, invalid),
		probe(Visibility{}, -1, reasons.CheckViolation.Reason()),
	}
}

// dropOneIn says how often a load drops the Stream of the scheduled events:
// in about one load in dropOneIn. The drop changes the catalog of each shard,
// which costs a run on a server more than its other requests.
const dropOneIn = 3

// addSchedOps adds to l the requests on the scheduled events that each load
// has, with the random numbers of rng: the requests of SchedSetupOps at the
// start of the requests of worker 0, and in about one load in dropOneIn, in
// the second half of the requests of a worker, a drop of the Stream of the
// scheduled events and a create of it, in one batch, or in two batches of
// two workers.
func (p *Planner) AddSchedOps(rng *rand.Rand, l *TxLoad) {
	w := &l.Workers[0]
	w.Ops = slices.Concat(p.SchedSetupOps(rng), w.Ops)
	if rng.IntN(dropOneIn) != 0 {
		return
	}
	spec, _ := StreamSpecOf(SchedStream)
	create := spec.Create()
	half := func(w *TxWorker) int { return len(w.Ops)/2 + rng.IntN(len(w.Ops)/2+1) }
	w = &l.Workers[rng.IntN(len(l.Workers))]
	if rng.IntN(2) == 0 {
		w.Ops = slices.Insert(w.Ops, half(w), p.DDLOp([]history.Step{{SQL: "DROP STREAM " + SchedStream}, {SQL: create}}))
		return
	}
	w.Ops = slices.Insert(w.Ops, half(w), p.DDLOp([]history.Step{{SQL: "DROP STREAM IF EXISTS " + SchedStream}}))
	w = &l.Workers[rng.IntN(len(l.Workers))]
	w.Ops = append(w.Ops, p.DDLOp([]history.Step{{SQL: strings.Replace(create, "CREATE STREAM", "CREATE STREAM IF NOT EXISTS", 1)}}))
}
