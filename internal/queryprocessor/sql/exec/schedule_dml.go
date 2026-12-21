package exec

import (
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// triggerSchedule runs the plan p of a TRIGGER SCHEDULE: it gives the
// transaction one tick of its Schedule, with an ID of version 7 from the
// leader and the trigger 'manual', which the commit adds as it adds the
// event of an EMIT. The scheduled time of the tick is the value of AT, or
// the commit time without AT; a NULL AT fails with INVALID_VALUE. The tick
// neither reads nor changes the state of the automatic firing. Its count is
// 1.
//
// RETURNING gives the row of the tick. An item that reads _seq,
// _emitted_at, _visible_at, _caused_by, or _scheduled_at without AT gets
// its value from the commit: the result has Complete, which the commit
// calls.
func (r *writeRun) triggerSchedule(p *plan.TriggerSchedule, env *bind.Env) (Result, error) {
	s := p.Schedule
	r.tx.UseObject(s.ID, txn.UsedSchedule(), s.Schema, s.Object, s.NameIdent)
	e := logentry.StreamEvent{EventID: r.lead.NewV7(), HasTick: true, Trigger: logentry.TickManual}
	atExpr, hasAt := p.At.Get()
	atCommit := !hasAt
	scheduledAt := types.Null()
	if !atCommit {
		var err error
		if scheduledAt, err = atExpr.Eval(nil, env); err != nil {
			return Result{}, err
		}
		if scheduledAt.IsNull() {
			return Result{}, dberr.New(reasons.InvalidValue, "AT of TRIGGER SCHEDULE is NULL; write the scheduled time of the tick, or leave AT out for the commit time")
		}
	}
	first := r.tx.Emits()
	var ret *eventReturning
	var values []types.Value
	if p.Items != nil {
		committed, slots := committedValues, emitCommitted
		if atCommit {
			committed, slots = tickCommittedValues, tickCommitted
		}
		ret = new(newEventReturning(p.Items, p.CommittedSlot, p.Deferred, slots, committed, r.acct))
		values = tickRow(e.EventID, scheduledAt)
	}
	if !atCommit {
		e.ScheduledAt = scheduledAt.AsTimestamp().Micros()
	}
	if _, err := r.tx.Trigger(s.ID, s.Name, s.NameIdent, e, atCommit, access.EventWriteSize(e)); err != nil {
		return Result{}, err
	}
	access.WroteStream(r.tx, s.StreamRef)
	res := Result{ChangedCount: opt.Some[uint64](1)}
	if ret != nil {
		if err := ret.add(values, env); err != nil {
			return Result{}, err
		}
		res.Columns, res.Rows, res.Deferred = p.Columns, ret.rows, p.Deferred
		if ret.deferred {
			res.Complete = ret.complete(first, env)
		}
	}
	return res, nil
}

// tickRow returns the row of a tick of TRIGGER SCHEDULE with the event ID
// id and the scheduled time scheduledAt, in the order of
// catalog.TickReturningColumns, before its commit: the columns whose values
// the commit gives are NULL, and so is _scheduled_at without AT. A tick has
// no ordering key, no name, no headers, and no column.
func tickRow(id [16]byte, scheduledAt types.Value) []types.Value {
	row := make([]types.Value, len(catalog.TickReturningColumns()))
	for i := range row {
		row[i] = types.Null()
	}
	row[catalog.EventIDColumn] = types.UUIDValue(uuid.UUID(id))
	row[catalog.HeadersColumn] = emptyMap
	row[catalog.ScheduledAtColumn] = scheduledAt
	row[catalog.TriggerColumn] = types.StringValue("manual")
	return row
}

// emptyMap is the empty Map, the headers of a tick.
var emptyMap = func() types.Value {
	v, err := types.MapValue(nil, nil)
	if err != nil {
		panic("exec: the empty Map is no Map: " + err.Error()) // unreachable: empty map construction at init never fails
	}
	return v
}()

// tickCommitted holds the positions of the columns of the row of a tick of
// TRIGGER SCHEDULE without AT whose values the commit gives: those of an
// EMIT, and _scheduled_at.
var tickCommitted = append(emitCommitted[:len(emitCommitted):len(emitCommitted)], catalog.ScheduledAtColumn)

// tickCommittedValues returns the values of the columns of tickCommitted
// that the commit gave a tick of TRIGGER SCHEDULE without AT, by their
// positions: its scheduled time is its _emitted_at.
func tickCommittedValues(a commitrequest.AssignedEmit) (map[int]types.Value, error) {
	out, err := committedValues(a)
	if err != nil {
		return nil, err
	}
	out[catalog.ScheduledAtColumn] = out[catalog.EmittedAtColumn]
	return out, nil
}
