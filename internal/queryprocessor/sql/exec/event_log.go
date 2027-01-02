package exec

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// EventLogStager stages EVENT log append and truncate operations for commit.
type EventLogStager interface {
	EmitEvent(id catalog.ObjectID, name string, nameIdent dberr.Ident, e logentry.StreamEvent, size int) (txn.Emitted, error)
	TruncateEvent(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key)
	Emits() int
}

// eventLogDML executes EMIT INTO <event> and TRUNCATE EVENT <event> using only
// EventLogStager, PreconditionRecorder, and SchemaUseRecorder capabilities.
//
// # Invariants
//
//   - eventLogDML holds no Table, legacy Stream/Queue, Consumer, DDL, or
//     TenantAdmin capability.
//   - Uncommitted EVENT records are invisible to intra-transaction reads, so
//     emit always runs through writeEvents in rowErrorSkipStream{} mode under
//     ON ROW ERROR SKIP.
//   - EVENT _caused_by never carries legacy delivery settlement IDs.
//
//exhaustruct:enforce
type eventLogDML struct {
	tx      EventLogStager
	precond access.PreconditionRecorder
	uses    SchemaUseRecorder
	lead    Leader
	tenant  tenant.Key
	acct    *account.Statement
	rows    rowRunner
}

func newEventLogDML(tx Txn, r *run) *eventLogDML {
	return &eventLogDML{
		tx:      tx,
		precond: tx,
		uses:    tx,
		lead:    r.lead,
		tenant:  tx.Tenant(),
		acct:    r.acct,
		rows:    r.rowRunner(),
	}
}

func (d *eventLogDML) truncateEvent(p *plan.TruncateEvent) (Result, error) {
	ev := p.Event
	d.uses.UseEvent(ev.ID, ev.Schema, ev.Object, ev.NameIdent)
	d.tx.TruncateEvent(ev.ID, ev.Name, ev.NameIdent, d.tenant)
	access.WroteEvent(d.precond, ev.EventRef)
	return Result{}, nil
}

func (d *eventLogDML) emit(p *plan.EmitEvent, env *bind.Env) (Result, error) {
	ev := p.Event
	d.uses.UseEvent(ev.ID, ev.Schema, ev.Object, ev.NameIdent)
	useEventLogColumns(d.uses, ev, p.Targets, p.Generated)
	fill, err := fillEventLogTenant(d.tenant, ev.Def, ev.NameIdent, p.FillsTenant)
	if err != nil {
		return Result{}, err
	}
	first := d.tx.Emits()
	var ret *eventReturning
	if p.Items != nil {
		ret = new(newEventReturning(p.Items, p.CommittedSlot, p.Deferred, eventLogCommitted, eventLogCommittedValues, d.acct))
	}
	ref := ev.EventRef
	ref.Tenant = d.tenant
	in := eventInput{
		source: plan.MatchEmitInput(p.Input, plan.EmitInputCases[rowInputSource]{
			Values: func(v plan.EmitValues) rowInputSource {
				return valuesRowSource{rows: v.Rows}
			},
			Query: func(q plan.EmitQuery) rowInputSource {
				return queryRowSource{node: q.Source}
			},
		}),
		indexed:      p.RowIndexed,
		errorIndexed: p.ErrorRowIndexed,
		skip:         p.OnRowErrorSkip,
	}
	res, err := d.rows.writeEvents(in, ret, env, func(row []types.Value) ([]types.Value, bool, error) {
		parts, err := eventLogParts(p, fill, row, env)
		if err != nil {
			return nil, false, err
		}
		se, err := access.NewEventLogEvent(ref, parts, d.lead.NewV7())
		if err != nil {
			return nil, false, err
		}
		if err := checkEventLog(p, parts.Values, env); err != nil {
			return nil, false, err
		}
		var values []types.Value
		if p.Items != nil {
			if values, err = access.EventLogValues(se, ev.Def.Columns); err != nil {
				return nil, false, err
			}
		}
		if _, err := d.tx.EmitEvent(ev.ID, ev.Name, ev.NameIdent, se, access.EventWriteSize(se)); err != nil {
			return nil, false, err
		}
		return values, true, nil
	})
	if err != nil {
		return Result{}, err
	}
	if n, ok := res.ChangedCount.Get(); ok && n > 0 {
		access.WroteEvent(d.precond, ev.EventRef)
	}
	if ret != nil {
		res.Columns, res.Rows, res.Deferred = p.Columns, ret.rows, p.Deferred
		if ret.deferred {
			res.Complete = ret.complete(first, env)
		}
	}
	return res, nil
}

func fillEventLogTenant(tn tenant.Key, def *catalog.Event, name dberr.Ident, fills bool) (opt.Val[types.Value], error) {
	if !fills {
		return opt.None[types.Value](), nil
	}
	spec, ok := def.TenantKey.Get()
	if !ok {
		return opt.None[types.Value](), nil
	}
	pos, _ := def.ColumnIndex(spec.Column)
	col := def.Columns[pos]
	v, ok := tn.Value(col.Type.ValueType().Kind())
	if !ok {
		return opt.None[types.Value](), dberr.NewMsg(reasons.TenantMismatch, dberr.Sprintf("no value of the tenant column %s of the type %s of the event %s has the tenant ID of the transaction, so the statement cannot fill the column", dberr.IdentOf(col), dberr.IdentOf(col.Type), name))
	}
	return opt.Some(v), nil
}

func eventLogParts(p *plan.EmitEvent, fill opt.Val[types.Value], row []types.Value, env *bind.Env) (access.Event, error) {
	ev := p.Event
	values := make([]types.Value, len(ev.Def.Columns))
	for i := range values {
		values[i] = types.Null()
	}
	written := len(p.Targets)
	if fillVal, ok := fill.Get(); ok {
		written--
		values[p.Targets[written]] = fillVal
	}
	headersPos, hasHeaders := p.HeadersPos.Get()
	u := 0
	var headers []logentry.StreamHeader
	for inIdx, v := range row {
		if hasHeaders && inIdx == headersPos {
			if v.IsNull() {
				return access.Event{}, dberr.NewMsg(reasons.NotNullViolation,
					dberr.Sprintf("the column %s of the event %s does not allow NULL", catalog.EventLogSystemColumnIdent(catalog.EventLogHeadersColumn), ev.NameIdent),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectEvent),
					dberr.FieldIdent(reasons.MetadataObjectName, ev.NameIdent),
					dberr.FieldIdent(reasons.MetadataColumn, catalog.EventLogSystemColumnIdent(catalog.EventLogHeadersColumn)))
			}
			for i := range v.Entries() {
				name, value := v.Entry(i)
				headers = append(headers, logentry.StreamHeader{Name: name.AsString(), Value: logentry.NewEventText(value.AsString())})
			}
			continue
		}
		if u >= written {
			return access.Event{}, fmt.Errorf("event %s received more input columns than %d target columns", ev.Name, written)
		}
		values[p.Targets[u]] = v
		u++
	}
	if u != written {
		return access.Event{}, fmt.Errorf("event %s received %d input columns for %d target columns", ev.Name, u, written)
	}
	for _, d := range p.Defaults {
		v, err := d.Value.Eval(nil, env)
		if err != nil {
			return access.Event{}, err
		}
		values[d.Pos] = v
	}
	for _, g := range p.Generated {
		v, err := g.Value.Eval(values, env)
		if err != nil {
			return access.Event{}, err
		}
		values[g.Pos] = v
	}
	return access.Event{Values: values, Headers: headers}, nil
}

func checkEventLog(p *plan.EmitEvent, values []types.Value, env *bind.Env) error {
	ev := p.Event
	for _, c := range p.Checks {
		ok, err := c.Holds(values, env)
		if err != nil {
			var e *dberr.Error
			if !errors.As(err, &e) {
				return fmt.Errorf("evaluate the CHECK constraint %q of the event %d: %w", c.Name, ev.ID, err)
			}
			return e.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the event %s", c.NameIdent, ev.NameIdent))
		}
		if !ok {
			return dberr.NewMsg(reasons.CheckViolation,
				dberr.Sprintf("an event of the event %s breaks the CHECK constraint %s", ev.NameIdent, c.NameIdent),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectEvent),
				dberr.FieldIdent(reasons.MetadataObjectName, ev.NameIdent),
				dberr.FieldIdent(reasons.MetadataConstraint, c.NameIdent))
		}
	}
	return nil
}

func useEventLogColumns(tx SchemaUseRecorder, ev bind.Event, targets []int, generated []bind.ColumnExpr) {
	cols := ev.Def.Columns
	written := make([]catalog.ColumnID, len(targets))
	for i, pos := range targets {
		written[i] = cols[pos].ID
	}
	var defaults []catalog.ColumnID
	for pos, c := range cols {
		if c.Stage != catalog.StageDeleteOnly && c.Generated == nil && !slices.Contains(targets, pos) {
			defaults = append(defaults, c.ID)
		}
	}
	gen := make([]catalog.ColumnID, len(generated))
	for i, g := range generated {
		gen[i] = cols[g.Pos].ID
	}
	pos := ev.Reads.Positions()
	if pos == nil {
		pos = make([]int, len(cols))
		for i := range pos {
			pos[i] = i
		}
	}
	read := make([]catalog.ColumnID, len(pos))
	for i, at := range pos {
		read[i] = cols[at].ID
	}
	use := txn.ColumnUse{Read: read, Written: written, Defaults: defaults, Generated: gen}
	tx.UseEventColumns(ev.EventRef, ev.Schema, ev.Object, ev.NameIdent, use)
	useColumnsUseNominalTypes(tx, cols, use)
}

var eventLogCommitted = []int{
	catalog.EventLogSeqColumn,
	catalog.EventLogEmittedAtColumn,
	catalog.EventLogCausedByColumn,
}

func eventLogCommittedValues(a commitrequest.AssignedEmit, _ types.Value) (map[int]types.Value, error) {
	emitted, err := timestamp(a.EmittedAt)
	if err != nil {
		return nil, err
	}
	return map[int]types.Value{
		catalog.EventLogSeqColumn:       types.Uint64Value(uint64(a.Seq)),
		catalog.EventLogEmittedAtColumn: types.TimestampValue(emitted),
		catalog.EventLogCausedByColumn:  access.CausedByValue(nil),
	}, nil
}
