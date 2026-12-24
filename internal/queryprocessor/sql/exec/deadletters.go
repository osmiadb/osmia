package exec

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// deadLetterScan runs the DeadLetterScan n: it reads the events of the DLQ
// of its Consumer or Queue, of the tenant of the read, in the range that its
// keys give for the row left, and passes each event as a row. The read has
// the scan as its source. A read of every tenant checks the fences of the
// tenants first, and leaves the fenced tenants out (fenced_tenants.go).
func (r *run) deadLetterScan(n *plan.DeadLetterScan, env *bind.Env, left []types.Value, out emit) error {
	every, kt, tenantOK := deadLetterTenant(n, r.tx.Tenant(), left, env)
	fenced, ok, err := r.fences.ownerFences(n.Source.EventOwner, n.Keys.Tenants, left, env, every, kt)
	if err != nil || !ok || !tenantOK {
		return err
	}
	rng, ok := deadLetterRange(n.Keys, left, env)
	if !ok {
		return nil
	}
	rng.Fenced = fenced
	err = access.ScanDeadLetters(r.tx.eventSource(), n, r.acct, n.Source.DeadLetters, every, kt, rng, func(values []types.Value) error {
		more, err := out(values, codec.ValuesSize(values))
		switch {
		case err != nil:
			return err
		case !more:
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		return nil
	}
	return err
}

// deadLetterTenant returns the tenant whose DLQ the scan n reads for the
// row left, as ownerTenant says.
func deadLetterTenant(n *plan.DeadLetterScan, tn tenant.Key, left []types.Value, env *bind.Env) (every bool, kt keyspace.Tenant, ok bool) {
	return ownerTenant(n.Source.EventOwner, tn, n.Keys.Tenant, left, env)
}

// ownerTenant returns the tenant whose events of the Consumer or the Queue
// o a read reads for the row left in a transaction of the tenant tn, or
// every true for a read of every tenant. tenantKey is the value of the column of TENANT KEY that narrows a
// read of every tenant, or nil. Such a value that is NULL, or that no
// tenant has, leaves no event: ok is then false. One whose evaluation fails
// narrows nothing: the statement then evaluates its term on each event.
func ownerTenant(o bind.EventOwner, tn tenant.Key, tenantKey opt.Val[bind.EvalExpr], left []types.Value, env *bind.Env) (every bool, kt keyspace.Tenant, ok bool) {
	keyExpr, hasKey := tenantKey.Get()
	switch {
	case o.Every && hasKey:
		v, err := keyExpr.Eval(left, env)
		if err != nil {
			return true, keyspace.Tenant{}, true
		}
		if v.IsNull() {
			return false, keyspace.Tenant{}, false
		}
		typeID := o.Events.TenantType
		key, err := tenant.Of(typeID, v, "the value of the column of TENANT KEY")
		if err != nil {
			return false, keyspace.Tenant{}, false
		}
		id, _ := key.Get()
		return false, keyspace.ForTenant(typeID, id), true
	case o.Every:
		return true, keyspace.Tenant{}, true
	}
	if id, has := tn.Get(); has {
		return false, keyspace.ForTenant(tn.TypeID(), id), true
	}
	return false, keyspace.NoTenant(), true
}

// deadLetterSelectPage runs the paginated SELECT pp of the events of a DLQ.
// A read in the order of dead_lettered_at and then of event_id reads a page
// of the keys of the index of the DLQ of the tenant that the keys of the
// scan choose. A read in another order reads every event of the range of
// the DLQ of the tenant, as runHeapPage does. A paginated SELECT reads one
// tenant, or the events with no tenant.
func (pe *pageExecutor) deadLetterSelectPage(pp *plan.PagePlan, tokOpt opt.Val[decodedPageToken], page PageRequest, env *bind.Env, out Rows) (uint64, PageTokens, error) {
	tok, hasTok := tokOpt.Get()
	if hasTok && tok.skipValue {
		return 0, PageTokens{}, invalidPageToken()
	}
	dp := pp.DeadLetters
	_, kt, _ := deadLetterTenant(dp.Scan, pe.tx.Tenant(), nil, env)
	d := dp.Scan.Source.DeadLetters
	rng, ok := deadLetterRange(dp.Scan.Keys, nil, env)
	if !ok {
		return 0, emptyPageTokens(tokOpt, page.Fingerprint), nil
	}
	if pp.KeyOrder == plan.NoKeyOrder {
		return pe.runHeapPage(pp, func(scanAcct *account.Statement, fn func(row codec.Row, size int) (bool, error)) error {
			err := access.ScanDeadLetters(pe.tx.eventSource(), dp.Scan, scanAcct, d, false, kt, rng, func(values []types.Value) error {
				ok, err := holds(pp.Where, values, env)
				if err != nil || !ok {
					return err
				}
				more, err := fn(codec.Row{Values: values}, codec.ValuesSize(values))
				if err == nil && !more {
					err = errEnough
				}
				return err
			})
			if errors.Is(err, errEnough) {
				return nil
			}
			return err
		}, tokOpt, page, env, out)
	}
	opts := access.DeadLetterPageOptions{Range: rng, ScanLimit: page.ScanLimit}
	if hasTok {
		opts.Boundary = opt.Some(access.DeadLetterBoundary{
			At:        ids.EpochMicros(tok.values[dp.AtKey].AsTimestamp().Micros()),
			ID:        [16]byte(tok.values[dp.IDKey].AsUUID()),
			Inclusive: tok.inclusive,
		})
	}
	scan := func(reverse bool, fn func(row codec.Row, size int) (access.PageAction, error)) (pageEnd, error) {
		opts.Reverse = reverse
		res, err := access.ScanDeadLetterPage(pe.tx.eventSource(), dp.Scan, pe.acct, d, kt, opts, func(values []types.Value, size int) (access.PageAction, error) {
			return fn(codec.Row{Values: values}, size)
		})
		return scanPageEnd(res), err
	}
	return pe.runKeyOrderPage(pp, scan, tokOpt, page, env, out)
}

// insertDeadLetters runs the plan p of an INSERT INTO dead_letters(). It
// gives the transaction one event for each input row of the statement, in
// the order of the rows, as writeEvents says: each row of VALUES, or each
// row of the query. Each event goes to the DLQ of the Consumer or the Queue
// at the commit, which gives it its sequence number and its times, and to
// no delivery. No read of the transaction sees it. The count is the number
// of the events.
//
// The use of the definition of the events counts before the first row, so
// a change of the definition after the snapshot is a conflict of the
// transaction also when ON ROW ERROR SKIP skips every row. The statement
// requires the Consumer or the Queue at the commit when it gave the
// transaction an event.
//
// RETURNING gives one row for each event, as for an EMIT: an item that
// reads _seq, _emitted_at, _visible_at, _dead_lettered_at, or _caused_by
// gets its value from the commit.
func (d *consumerDML) insertDeadLetters(p *plan.InsertDeadLetters, env *bind.Env) (Result, error) {
	owner := deadLetterOwner(p.Target)
	fill, err := fillTenant(d.tenant, &p.Target.Events.ColumnSchema, p.Target.NameIdent, p.FillsTenant)
	if err != nil {
		return Result{}, err
	}
	first := d.emits()
	var ret *eventReturning
	if p.Items != nil {
		ret = new(newEventReturning(p.Items, p.CommittedSlot, p.Deferred, deadLetterCommitted, deadLetterCommittedValues, d.acct))
	}
	var src rowInputSource = valuesRowSource{rows: p.Rows}
	if p.Source != nil {
		src = queryRowSource{node: p.Source}
	}
	in := eventInput{source: src, indexed: p.RowIndexed, errorIndexed: p.ErrorRowIndexed, skip: p.OnRowErrorSkip}
	res, err := d.rows.writeEvents(in, ret, env, func(row []types.Value) ([]types.Value, bool, error) {
		op, values, err := d.deadLetterEvent(p, fill, row, env)
		if err != nil {
			return nil, false, err
		}
		if _, err := d.tx.InsertDeadLetter(owner, op); err != nil {
			return nil, false, err
		}
		return values, true, nil
	})
	if err != nil {
		return Result{}, err
	}
	if n, ok := res.ChangedCount.Get(); ok && n > 0 {
		access.WroteDeadLetters(d.precond, owner)
	}
	if ret != nil {
		res.Columns, res.Rows, res.Deferred = p.Columns, ret.rows, p.Deferred
		if ret.deferred {
			res.Complete = ret.complete(first, env)
		}
	}
	return res, nil
}

// The values of the system columns of an event that an INSERT INTO
// dead_letters() does not write.
var (
	deadLetterDefaults = map[int]types.Value{
		catalog.OrderingKeyColumn:      types.Null(),
		catalog.NameColumn:             types.Null(),
		catalog.HeadersColumn:          noHeaders(),
		catalog.DeadLetterReasonColumn: types.StringValue("TERM"),
		catalog.LastErrorColumn:        types.Null(),
		catalog.DeliverCountColumn:     types.Uint64Value(1),
		catalog.RedriveCountColumn:     types.Uint64Value(0),
		catalog.DeferCountColumn:       types.Uint64Value(0),
	}
)

// noHeaders returns the empty Map of the headers of an event.
func noHeaders() types.Value {
	v, err := types.MapValue(nil, nil)
	if err != nil {
		panic("exec: an empty Map is not a value: " + err.Error()) // unreachable: empty map construction at init never fails
	}
	return v
}

// deadLetterReasonOf maps the value of _dead_letter_reason that an INSERT
// INTO dead_letters() takes to the reason of the move to the DLQ.
var deadLetterReasonOf = map[string]consumerkey.DeadLetterReason{
	"MAX_DELIVER": consumerkey.DeadLetterMaxDeliver,
	"MAX_DEFER":   consumerkey.DeadLetterMaxDefer,
	"TERM":        consumerkey.DeadLetterTerm,
}

// deadLetterEvent returns the insertion in the DLQ of the event of the
// INSERT INTO dead_letters() p that the row row gives, with an event ID of
// version 7 from the leader, and the row of the event as dead_letters()
// reads it, with the values that the commit gives still NULL. The row has
// the values of the columns that the statement writes. The columns of the
// event follow the rules of an EMIT: a column that the statement does not
// write gets its DEFAULT, or NULL, a generated column the value of its
// expression, and then the values follow NOT NULL, the TENANT KEY of the
// transaction, the CHECK constraints, and the limits of an event. A system
// column that the statement does not write gets its value of
// deadLetterDefaults. A NULL _headers, _dead_letter_reason, _deliver_count,
// _redrive_count, or _defer_count fails with INVALID_VALUE, and so do a
// reason that is not MAX_DELIVER, MAX_DEFER, or TERM, a _last_error of more
// than 1 KiB, a _deliver_count of 0, and a _defer_count of 0 with the reason
// MAX_DEFER. A _name follows the rules of the name of an event, and takes no
// check that no scheduled event has it.
func (d *consumerDML) deadLetterEvent(p *plan.InsertDeadLetters, fill opt.Val[types.Value], row []types.Value, env *bind.Env) (commitrequest.ConsumerInsertDLQ, []types.Value, error) {
	dl := p.Target
	cols := dl.Events.Columns
	values := make([]types.Value, len(cols)+len(bind.DeadLetterWritable))
	for i := range values {
		values[i] = types.Null()
	}
	for i, slot := range bind.DeadLetterWritable {
		values[len(cols)+i] = deadLetterDefaults[slot]
	}
	written := len(p.Targets)
	if fillVal, ok := fill.Get(); ok {
		written--
		values[p.Targets[written]] = fillVal
	}
	for j := range written {
		values[p.Targets[j]] = row[j]
	}
	for _, x := range p.Defaults {
		v, err := x.Value.Eval(nil, env)
		if err != nil {
			return commitrequest.ConsumerInsertDLQ{}, nil, err
		}
		values[x.Pos] = v
	}
	for _, g := range p.Generated {
		v, err := g.Value.Eval(values, env)
		if err != nil {
			return commitrequest.ConsumerInsertDLQ{}, nil, err
		}
		values[g.Pos] = v
	}
	system := map[int]types.Value{}
	for i, slot := range bind.DeadLetterWritable {
		system[slot] = values[len(cols)+i]
	}
	op := commitrequest.ConsumerInsertDLQ{Stream: dl.EventsObjectID, Consumer: dl.ID}
	e := access.Event{Values: values[:len(cols)]}
	if v := system[catalog.OrderingKeyColumn]; !v.IsNull() {
		e.HasOrderingKey, e.OrderingKey = true, v.AsString()
	}
	headers := system[catalog.HeadersColumn]
	if headers.IsNull() {
		return op, nil, dberr.New(reasons.InvalidValue, "the _headers of the event are NULL; write a Map(STRING, STRING), or leave out _headers for an event with no headers")
	}
	for i := range headers.Entries() {
		name, value := headers.Entry(i)
		e.Headers = append(e.Headers, logentry.StreamHeader{Name: name.AsString(), Value: logentry.NewEventText(value.AsString())})
	}
	if err := deadLetterState(&op, system); err != nil {
		return op, nil, err
	}
	kind := catalog.KindConsumer
	if dl.Kind == catalog.KindQueue {
		kind = catalog.KindQueue
	}
	ref := streamInTenant(catalog.StreamRef{Kind: kind, ID: dl.EventsObjectID, Events: dl.Events, Name: dl.Name, NameIdent: dl.NameIdent}, d.tenant)
	ev, err := access.NewEvent(ref, e, d.lead.NewV7())
	if err != nil {
		return op, nil, err
	}
	if err := checkDeadLetterEvent(p, ref, values, env); err != nil {
		return op, nil, err
	}
	if v := system[catalog.NameColumn]; !v.IsNull() {
		if err := checkEventName(v.AsString()); err != nil {
			return op, nil, err
		}
		ev.HasName, ev.Name = true, logentry.NewEventText(v.AsString())
	}
	op.Event = ev
	out, err := access.EventValues(ev, cols, types.Null(),
		system[catalog.DeadLetterReasonColumn], system[catalog.DeliverCountColumn],
		system[catalog.DeferCountColumn], system[catalog.RedriveCountColumn], system[catalog.LastErrorColumn])
	return op, out, err
}

// deadLetterState sets in op what the DLQ keeps of an event of an INSERT
// INTO dead_letters() beside the event: its reason, its last error, and its
// counts, from the values system of its system columns, by their positions,
// and checks them as deadLetterEvent says.
func deadLetterState(op *commitrequest.ConsumerInsertDLQ, system map[int]types.Value) error {
	reason := system[catalog.DeadLetterReasonColumn]
	if reason.IsNull() {
		return dberr.New(reasons.InvalidValue, "the _dead_letter_reason of the event is NULL; write MAX_DELIVER, MAX_DEFER, or TERM")
	}
	r, ok := deadLetterReasonOf[reason.AsString()]
	if !ok {
		return dberr.New(reasons.InvalidValue, "the _dead_letter_reason of the event is not MAX_DELIVER, MAX_DEFER, or TERM")
	}
	op.Reason = r
	if v := system[catalog.LastErrorColumn]; !v.IsNull() {
		if len(v.AsString()) > commitrequest.MaxReasonBytes {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the _last_error of the event has %d bytes, more than the limit of %d bytes", len(v.AsString()), commitrequest.MaxReasonBytes))
		}
		op.LastError = opt.Some(v.AsString())
	}
	counts := []struct {
		slot int
		name dberr.Msg
		into *uint64
	}{
		{catalog.DeliverCountColumn, dberr.Sprintf("_deliver_count"), &op.DeliverCount},
		{catalog.RedriveCountColumn, dberr.Sprintf("_redrive_count"), &op.RedriveCount},
		{catalog.DeferCountColumn, dberr.Sprintf("_defer_count"), &op.DeferCount},
	}
	for _, c := range counts {
		v := system[c.slot]
		if v.IsNull() {
			var name dberr.Msg
			switch c.slot {
			case catalog.DeliverCountColumn:
				name = dberr.Sprintf("_deliver_count")
			case catalog.RedriveCountColumn:
				name = dberr.Sprintf("_redrive_count")
			default:
				name = dberr.Sprintf("_defer_count")
			}
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the %s of the event is NULL; write a count, or leave out the column for its default", name))
		}
		*c.into = v.AsUint64()
	}
	switch {
	case op.DeliverCount == 0:
		return dberr.New(reasons.InvalidValue, "the _deliver_count of the event is 0; an event in the DLQ was delivered at least once")
	case op.Reason == consumerkey.DeadLetterMaxDefer && op.DeferCount == 0:
		return dberr.New(reasons.InvalidValue, "the _defer_count of the event is 0, and its _dead_letter_reason is MAX_DEFER; an event that moved to the DLQ at max_defer was deferred at least once")
	}
	return nil
}

// checkDeadLetterEvent fails with CHECK_VIOLATION when the values of an
// event of the INSERT INTO dead_letters() p, of the events ref, break a
// CHECK constraint of the events, as checkEvent checks an event of an EMIT.
func checkDeadLetterEvent(p *plan.InsertDeadLetters, ref catalog.StreamRef, values []types.Value, env *bind.Env) error {
	for _, c := range p.Checks {
		ok, err := c.Holds(values, env)
		if err != nil {
			var e *dberr.Error
			if !errors.As(err, &e) {
				return fmt.Errorf("evaluate the CHECK constraint %q of the %s %d: %w", c.Name, strings.ToLower(ref.ObjectType()), ref.ID, err)
			}
			return e.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the %s %s", c.NameIdent, dberr.IdentOf(ref.Kind), ref.NameIdent))
		}
		if !ok {
			fields := []dberr.FieldValue{
				dberr.FieldIdent(reasons.MetadataObjectName, ref.NameIdent),
				dberr.FieldIdent(reasons.MetadataConstraint, c.NameIdent),
			}
			if fv, ok := catalog.ObjectTypeField(ref.ObjectType()); ok {
				fields = append(fields, fv)
			}
			return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("an event of the %s %s breaks the CHECK constraint %s", dberr.IdentOf(ref.Kind), ref.NameIdent, c.NameIdent), fields...)
		}
	}
	return nil
}

// deadLetterCommitted holds the positions of the columns of the row of an
// event in a DLQ whose values the commit of an INSERT INTO dead_letters()
// gives.
var deadLetterCommitted = []int{catalog.SeqColumn, catalog.EmittedAtColumn, catalog.VisibleAtColumn, catalog.DeadLetteredAtColumn, catalog.CausedByColumn}

// deadLetterCommittedValues returns the values of the columns of
// deadLetterCommitted that the commit gave an event of an INSERT INTO
// dead_letters(), by their positions: the event moved to the DLQ at its
// commit, so _dead_lettered_at is its _emitted_at.
func deadLetterCommittedValues(a commitrequest.AssignedEmit, causedBy types.Value) (map[int]types.Value, error) {
	out, err := committedValues(a, causedBy)
	if err != nil {
		return nil, err
	}
	out[catalog.DeadLetteredAtColumn] = out[catalog.EmittedAtColumn]
	return out, nil
}
