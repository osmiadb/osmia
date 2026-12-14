package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the scheduled events of a run on a server. Between their other
// requests, the workers send requests on the scheduled events, from streams
// of random numbers of their own (streamScheduled):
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
//     cancels it with the receipt and emits an event with the same name,
//     with ON CONFLICT IGNORE and the RETURNING of the commit,
//   - a batch that emits an event with a name, with ON CONFLICT REJECT or
//     IGNORE, or without ON CONFLICT,
//   - a Query that reads the scheduled events with scheduled_events(), on
//     one page, or a page at a time of its tenant or of no tenant, or that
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
// The setup emits an event with the first name to the Stream of the
// scheduled events, for no tenant and for each tenant (setupEvents). Before
// its other requests, worker 0 sends the requests of schedSetupOps, which
// meet the defects of the scheduled events. In about one load in
// dropOneIn, in the second half of the requests of a worker, the load drops
// the Stream of the scheduled events and creates it again, in one batch or
// in two.

// schedStream is the Stream of the load that the scheduled events go to,
// and that the load drops and creates again.
const schedStream = "ev_sched"

// The markers of the outputs of the scheduled events. A receipt and a name
// of an event are data that no error and no log line may hold (EL-1).
// markerReceipt is a string that a CANCEL sends in place of a receipt, and
// each name of the load begins with markerEventName.
const (
	markerReceipt   = "osmia_harness_receipt_el1_marker"
	markerEventName = "osmia_harness_event_name_el1_marker"
)

// eventNames are the names of the events of the load.
var eventNames = []string{markerEventName + ".0", markerEventName + ".1", markerEventName + ".2"}

// scheduledRead is the Query of every scheduled event of the Stream of the
// scheduled events.
const scheduledRead = "SELECT * FROM scheduled_events(" + schedStream + ")"

// visKind is the kind of the visibility of an event of the load.
type visKind uint8

const (
	// visNone makes the event visible at the commit, with no receipt.
	visNone visKind = iota
	// visAfter is VISIBLE AFTER a period.
	visAfter
	// visAt is VISIBLE AT a time.
	visAt
	// visSoon is VISIBLE AT a time that the client sets at the send: its
	// clock plus soon.
	visSoon
)

// visibility is when an event of the load becomes visible, and its name.
type visibility struct {
	kind  visKind
	after time.Duration
	at    time.Time
	soon  time.Duration
	// name is the name of NAMED, or "". conflict is the ON CONFLICT of the
	// name, or 0 for none.
	name     string
	conflict syntax.EmitConflict
	// receipt says RETURNING receipt, and committed RETURNING seq,
	// emitted_at, visible_at, receipt: the columns that the commit gives,
	// which only a batch and CommitTx.steps return.
	receipt, committed bool
}

// clause writes the clauses of the visibility of an EMIT after its PAYLOAD,
// and their parameters. at is the index of the parameter that the client
// sets at the send, and ok says that there is one.
func (v visibility) clause(sql *strings.Builder, params *[]Value) (at int, ok bool) {
	switch v.kind {
	case visNone:
	case visAfter:
		iv, _ := timeval.IntervalFromMicros(v.after.Microseconds())
		sql.WriteString(" VISIBLE AFTER " + mark(len(*params)))
		*params = append(*params, IntervalValue(iv))
	case visAt:
		sql.WriteString(" VISIBLE AT " + mark(len(*params)))
		*params = append(*params, TimestampValue(v.at.Unix(), int32(v.at.Nanosecond())))
	case visSoon:
		sql.WriteString(" VISIBLE AT " + mark(len(*params)))
		at, ok = len(*params), true
		*params = append(*params, NullValue())
	}
	if v.name != "" {
		sql.WriteString(" NAMED " + mark(len(*params)))
		*params = append(*params, StringValue(v.name))
		switch v.conflict {
		case syntax.ConflictReject:
			sql.WriteString(" ON CONFLICT REJECT")
		case syntax.ConflictIgnore:
			sql.WriteString(" ON CONFLICT IGNORE")
		}
	}
	switch {
	case v.committed:
		sql.WriteString(" RETURNING " + committedReturning)
	case v.receipt:
		sql.WriteString(" RETURNING receipt")
	}
	return at, ok
}

// structured gives the EmitMutation em the visibility v. A structured event
// has no visibility of the client's clock.
func (v visibility) structured(em *Emit) {
	switch v.kind {
	case visAfter:
		after := v.after.Microseconds()
		em.VisibleAfter = &after
	case visAt:
		at := v.at
		em.VisibleAt = &at
	case visNone, visSoon:
	}
	em.Name, em.IgnoreConflict = v.name, v.conflict == syntax.ConflictIgnore
}

// committedReturning is the RETURNING of an EMIT of the columns that the
// commit gives the event, and of its receipt.
const committedReturning = "seq, emitted_at, visible_at, receipt"

// paramPlace is a parameter of a statement of a request.
type paramPlace struct{ step, param int }

// soonParam is a parameter of VISIBLE AT that the client sets at the send to
// its clock plus after.
type soonParam struct {
	place paramPlace
	after time.Duration
}

// schedFill is what the client sets in a request at its send, and keeps of
// its answer.
type schedFill struct {
	soon []soonParam
	// cancel, when it is not nil, is the parameter of a CANCEL that the
	// client sets to a receipt that it kept for the tenant of the request,
	// or to markerReceipt when it kept none.
	cancel *paramPlace
	// keep says that the client keeps the receipts that the answer gives.
	keep bool
}

// receiptKeeper holds the receipts that the answers of the requests of a
// worker gave, by the tenant ID of the request, or "" for none. A receipt
// that it gives out leaves it.
type receiptKeeper map[string][]string

// fill returns p with the parameters of its sched set: each time of VISIBLE
// AT to the clock of the client plus its period, and the receipt of a
// CANCEL.
func (k receiptKeeper) fill(p txOp) txOp {
	f := p.sched
	if f == nil || (len(f.soon) == 0 && f.cancel == nil) {
		return p
	}
	p.steps = slices.Clone(p.steps)
	set := func(at paramPlace, v Value) {
		params := slices.Clone(p.steps[at.step].Params)
		params[at.param] = v
		p.steps[at.step].Params = params
	}
	now := clock.Real{}.Now()
	for _, s := range f.soon {
		at := now.Add(s.after)
		set(s.place, TimestampValue(at.Unix(), int32(at.Nanosecond())))
	}
	if f.cancel != nil {
		r := markerReceipt
		if kept := k[p.tenant]; len(kept) > 0 {
			r, k[p.tenant] = kept[len(kept)-1], kept[:len(kept)-1]
		}
		set(*f.cancel, StringValue(r))
	}
	return p
}

// keep keeps the receipts that the answer res to p gives: those of its
// EmitMutations, and those of its columns named receipt.
func (k receiptKeeper) keep(p txOp, res *Response) {
	if p.sched == nil || !p.sched.keep || res == nil {
		return
	}
	for _, e := range res.Emits {
		if e.Receipt != "" {
			k[p.tenant] = append(k[p.tenant], e.Receipt)
		}
	}
	for _, r := range res.Results {
		col := slices.IndexFunc(r.Columns, func(c Column) bool { return c.Name == "receipt" })
		if col < 0 {
			continue
		}
		for _, row := range r.Rows {
			if v := row[col].String; v != nil {
				k[p.tenant] = append(k[p.tenant], *v)
			}
		}
	}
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

// pastTime and futureTime are the times of VISIBLE AT far in the past and far
// in the future.
var (
	pastTime   = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	futureTime = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
)

// schedVisibility returns the visibility of an event without a name, with
// the random numbers of rng.
func schedVisibility(rng *rand.Rand) visibility {
	switch k := rng.IntN(100); {
	case k < 40:
		return visibility{kind: visAfter, after: time.Millisecond + time.Duration(rng.Int64N(int64(shortAfter)))}
	case k < 55:
		return visibility{kind: visAfter, after: time.Hour}
	case k < 60:
		return visibility{kind: visAfter, after: -time.Duration(rng.IntN(2)) * time.Second}
	case k < 70:
		return visibility{kind: visAt, at: futureTime.Add(time.Duration(rng.IntN(1000)) * time.Second)}
	case k < 75:
		return visibility{kind: visAt, at: pastTime}
	}
	return visibility{kind: visSoon, soon: time.Duration(rng.Int64N(int64(soonAfter)))}
}

// raceVisibility returns the visibility of an event that a CANCEL follows at
// once: a period of VISIBLE AFTER up to soonAfter.
func raceVisibility(rng *rand.Rand) visibility {
	return visibility{kind: visAfter, after: time.Duration(rng.Int64N(int64(soonAfter)))}
}

// namedVisibility returns the visibility of an event with a name, with the
// random numbers of rng: it stays scheduled for an hour or more, or it is
// visible at the commit, and so holds no name.
func namedVisibility(rng *rand.Rand) visibility {
	v := visibility{kind: visAfter, after: time.Hour}
	switch k := rng.IntN(100); {
	case k < 30:
		v = visibility{kind: visAt, at: futureTime.Add(time.Duration(rng.IntN(1000)) * time.Second)}
	case k < 40:
		v = visibility{kind: visAt, at: pastTime}
	}
	v.name = eventNames[rng.IntN(len(eventNames))]
	v.conflict = syntax.EmitConflict(rng.IntN(3))
	return v
}

// schedEvents returns n events of the next batch with the tenant ID tn, or
// with none, to the Stream of the scheduled events, as events does. Each has
// a visibility that vis gives, and in a batch, some go structured, without a
// visibility of the client's clock.
func (p *planner) schedEvents(rng *rand.Rand, tn string, n int, batch bool, vis func(*rand.Rand) visibility) []loadEvent {
	events := p.events(rng, tn, n, false)
	for k := range events {
		e := &events[k]
		e.stream, e.structured, e.vis = schedStream, false, vis(rng)
		if batch && e.vis.kind != visSoon && rng.IntN(4) == 0 {
			e.structured = true
		}
	}
	return events
}

// schedOp returns requests on the scheduled events, with the random numbers
// of rng.
func (p *planner) schedOp(rng *rand.Rand) []txOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	switch k := rng.IntN(100); {
	case k < 30:
		return []txOp{p.schedEmitOp(rng, tn, rng.IntN(3) == 0, schedVisibility)}
	case k < 45:
		// The cancel comes right after the commit, about when the events
		// become visible.
		return []txOp{p.schedEmitOp(rng, tn, true, raceVisibility), p.cancelKeptOp(tn)}
	case k < 50:
		return []txOp{p.cancelKeptOp(tn)}
	case k < 54:
		return []txOp{p.emitCancelOp(rng, tn, schedVisibility(rng))}
	case k < 56:
		return []txOp{p.emitCommitOp(rng, tn)}
	case k < 58:
		return []txOp{p.renameOp(rng, tn)}
	case k < 64:
		return []txOp{p.readCancelOp(tn)}
	case k < 76:
		events := p.events(rng, tn, 1, false)
		events[0].stream, events[0].vis = schedStream, namedVisibility(rng)
		events[0].structured = rng.IntN(4) == 0
		steps, emits := p.emitSteps(tn, events)
		return []txOp{{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}}
	case k < 92:
		return []txOp{p.scheduledReadOp(rng, tn)}
	}
	return []txOp{{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT * FROM " + schedStream + " ORDER BY seq"}}}}
}

// schedEmitOp returns a batch with the tenant ID tn, or with none, that emits
// scheduled events with the visibilities that vis gives, sometimes with rows
// of a table. It goes as a batch or as a Transaction, unless it has a
// structured EmitMutation, which only a batch has. With keep, the client
// keeps the receipts of its events: a batch returns the receipts of its
// EMIT statements.
func (p *planner) schedEmitOp(rng *rand.Rand, tn string, keep bool, vis func(*rand.Rand) visibility) txOp {
	events := p.schedEvents(rng, tn, 1+rng.IntN(2), true, vis)
	for k := range events {
		events[k].vis.receipt = keep && !events[k].structured
	}
	steps, emits, soon := p.emitStepsSoon(tn, events)
	if rng.IntN(3) == 0 {
		writes := p.writes(rng, tn)
		for k := range soon {
			soon[k].place.step += len(writes)
		}
		steps = append(writes, steps...)
	}
	op := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps), emits: emits}
	op.sched = &schedFill{soon: soon, keep: keep || len(emits) > 0}
	if len(emits) == 0 && !keep && rng.IntN(100) < sameStatementsPercent {
		op.method = MethodTransaction
	}
	return op
}

// cancelKeptOp returns a batch with the tenant ID tn, or with none, that
// cancels the event of a receipt that the client kept.
func (p *planner) cancelKeptOp(tn string) txOp {
	steps := p.markedIn(tn, []Step{{SQL: "CANCEL ON " + schedStream + " RECEIPT $p1", Params: []Value{NullValue()}}})
	return txOp{method: MethodExecuteTx, tenant: tn, steps: steps, sched: &schedFill{cancel: &paramPlace{}}}
}

// emitCancelOp returns a Transaction with the tenant ID tn, or with none,
// that emits an event with the visibility vis and RETURNING receipt, and
// then cancels it with the receipt, in the same transaction. An event that
// is visible at the commit has a receipt that is not valid then, so the
// commit fails.
func (p *planner) emitCancelOp(rng *rand.Rand, tn string, vis visibility) txOp {
	events := p.events(rng, tn, 1, false)
	vis.receipt = true
	events[0].stream, events[0].structured, events[0].vis = schedStream, false, vis
	steps, _, soon := p.emitStepsSoon(tn, events)
	p.markers++
	marker := markerStepIn(tn, p.markers)
	return txOp{method: MethodTransaction, tenant: tn, steps: steps, sched: &schedFill{soon: soon}, decide: func(res []StepResult) ([]Step, bool) {
		r, ok := firstReceipt(res)
		if !ok {
			return nil, true
		}
		return []Step{{SQL: "CANCEL ON " + schedStream + " RECEIPT $p1", Params: []Value{StringValue(r)}}, marker}, false
	}}
}

// emitCommitOp returns a Transaction with the tenant ID tn, or with none,
// that sometimes writes rows of a table, and emits an event with a
// visibility of schedVisibility and RETURNING seq, emitted_at, visible_at,
// and receipt, in CommitTx.steps with its marker: an interactive statement
// cannot return the columns that the commit gives.
func (p *planner) emitCommitOp(rng *rand.Rand, tn string) txOp {
	events := p.schedEvents(rng, tn, 1, false, schedVisibility)
	events[0].vis.committed = true
	steps, _, soon := p.emitStepsSoon(tn, events)
	if rng.IntN(2) == 0 {
		writes := p.writes(rng, tn)
		for k := range soon {
			soon[k].place.step += len(writes)
		}
		steps = append(writes, steps...)
	}
	return txOp{method: MethodTransaction, tenant: tn, steps: p.markedIn(tn, steps), sched: &schedFill{soon: soon}, commitSteps: 2, commitOnly: true}
}

// renameOp returns a Transaction with the tenant ID tn, or with none, that
// emits an event with a name of its own that stays scheduled, with ON
// CONFLICT IGNORE and RETURNING receipt, and then in CommitTx.steps cancels
// it with the receipt and emits another event with the same name, with ON
// CONFLICT IGNORE and RETURNING seq, emitted_at, visible_at, and receipt.
// The CANCEL releases the name, so the second EMIT emits its event.
func (p *planner) renameOp(rng *rand.Rand, tn string) txOp {
	p.markers++
	name := fmt.Sprintf("%s.own.%d", markerEventName, p.markers)
	marker := markerStepIn(tn, p.markers)
	events := p.events(rng, tn, 2, false)
	for k := range events {
		vis := visibility{kind: visAfter, after: time.Hour}
		if rng.IntN(2) == 0 {
			vis = visibility{kind: visAt, at: futureTime.Add(time.Duration(rng.IntN(1000)) * time.Second)}
		}
		vis.name, vis.conflict = name, syntax.ConflictIgnore
		vis.receipt, vis.committed = k == 0, k == 1
		events[k].stream, events[k].structured, events[k].vis = schedStream, false, vis
	}
	steps, _, _ := p.emitStepsSoon(tn, events)
	return txOp{method: MethodTransaction, tenant: tn, steps: steps[:1], commitSteps: 3, commitOnly: true, decide: func(res []StepResult) ([]Step, bool) {
		r, ok := firstReceipt(res)
		if !ok {
			return nil, true
		}
		return []Step{{SQL: "CANCEL ON " + schedStream + " RECEIPT $p1", Params: []Value{StringValue(r)}}, steps[1], marker}, false
	}}
}

// readCancelOp returns a Transaction with the tenant ID tn, or with none,
// that reads the receipt of the next scheduled event without a name of its
// tenant, or of no tenant, and cancels it. It ends with RollbackTx when it
// reads none.
func (p *planner) readCancelOp(tn string) txOp {
	p.markers++
	marker := markerStepIn(tn, p.markers)
	where := " WHERE name IS NULL"
	if tn == "" {
		where += " AND tenant IS NULL"
	}
	read := Step{SQL: "SELECT receipt FROM scheduled_events(" + schedStream + ")" + where + " ORDER BY visible_at LIMIT 1"}
	return txOp{method: MethodTransaction, tenant: tn, steps: []Step{read}, decide: func(res []StepResult) ([]Step, bool) {
		r, ok := firstReceipt(res)
		if !ok {
			return nil, true
		}
		return []Step{{SQL: "CANCEL ON " + schedStream + " RECEIPT $p1", Params: []Value{StringValue(r)}}, marker}, false
	}}
}

// firstReceipt returns the first receipt of the last result of res.
func firstReceipt(res []StepResult) (string, bool) {
	if len(res) == 0 {
		return "", false
	}
	r := res[len(res)-1]
	col := slices.IndexFunc(r.Columns, func(c Column) bool { return c.Name == "receipt" })
	if col < 0 || len(r.Rows) == 0 || r.Rows[0][col].String == nil {
		return "", false
	}
	return *r.Rows[0][col].String, true
}

// scheduledReadOp returns a Query with the tenant ID tn, or with none, of
// the scheduled events of the Stream of the scheduled events: all of them,
// in the order of visible_at or in no order, or a page at a time.
func (p *planner) scheduledReadOp(rng *rand.Rand, tn string) txOp {
	step := Step{SQL: scheduledRead}
	op := txOp{method: MethodQuery, tenant: tn, steps: []Step{step}}
	switch rng.IntN(3) {
	case 0:
		op.steps[0].SQL += " ORDER BY visible_at"
	case 1:
		// A page of the events of every tenant would read every shard.
		if tn == "" {
			op.steps[0].SQL += " WHERE tenant IS NULL"
		}
		op.steps[0].SQL += " ORDER BY visible_at"
		op.steps[0].PageSize = uint32(1 + rng.IntN(3))
		op.pageWalk = &pageWalk{maxPages: 4}
	}
	return op
}

// schedSetupOps returns the requests on the scheduled events that worker 0
// sends before its other requests, without a tenant ID. They meet each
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
func (p *planner) schedSetupOps(rng *rand.Rand) []txOp {
	events := p.events(rng, "", 1, false)
	events[0].stream, events[0].structured = schedStream, false
	events[0].vis = visibility{kind: visAfter, after: time.Hour, name: eventNames[0], conflict: syntax.ConflictIgnore}
	steps, _ := p.emitSteps("", events)
	return []txOp{
		{method: MethodExecuteTx, steps: p.marked(steps)},
		p.emitCancelOp(rng, "", visibility{kind: visAfter, after: time.Hour}),
		p.emitCancelOp(rng, "", visibility{kind: visAt, at: pastTime}),
		p.emitCommitOp(rng, ""),
		p.renameOp(rng, ""),
	}
}

// dropOneIn says how often a load drops the Stream of the scheduled events:
// in about one load in dropOneIn. The drop changes the catalog of each shard,
// which costs a run on a server more than its other requests.
const dropOneIn = 3

// addSchedOps adds to l the requests on the scheduled events that each load
// has, with the random numbers of rng: the requests of schedSetupOps at the
// start of the requests of worker 0, and in about one load in dropOneIn, in
// the second half of the requests of a worker, a drop of the Stream of the
// scheduled events and a create of it, in one batch, or in two batches of
// two workers.
func (p *planner) addSchedOps(rng *rand.Rand, l *txLoad) {
	w := &l.workers[0]
	w.ops = slices.Concat(p.schedSetupOps(rng), w.ops)
	if rng.IntN(dropOneIn) != 0 {
		return
	}
	spec, _ := streamSpecOf(schedStream)
	create := "CREATE STREAM " + schedStream + " (" + spec.settings + ")"
	half := func(w *txWorker) int { return len(w.ops)/2 + rng.IntN(len(w.ops)/2+1) }
	w = &l.workers[rng.IntN(len(l.workers))]
	if rng.IntN(2) == 0 {
		w.ops = slices.Insert(w.ops, half(w), p.ddlOp([]Step{{SQL: "DROP STREAM " + schedStream}, {SQL: create}}))
		return
	}
	w.ops = slices.Insert(w.ops, half(w), p.ddlOp([]Step{{SQL: "DROP STREAM IF EXISTS " + schedStream}}))
	w = &l.workers[rng.IntN(len(l.workers))]
	w.ops = append(w.ops, p.ddlOp([]Step{{SQL: strings.Replace(create, "CREATE STREAM", "CREATE STREAM IF NOT EXISTS", 1)}}))
}
