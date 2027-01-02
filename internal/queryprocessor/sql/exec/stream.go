package exec

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// streamScan runs the StreamScan n: it reads the events of its Stream in
// the range that the values of its bounds give for the row left of the
// items of FROM before it, and passes each event as a row. A read of every
// tenant checks the fences of the tenants first, and leaves the fenced
// tenants out (fenced_tenants.go). A bound whose
// value is NULL leaves no event, and a bound whose evaluation fails, or
// whose value has another type than its column, narrows nothing: the
// statement then evaluates its term on each event.
func (r *run) streamScan(n *plan.StreamScan, env *bind.Env, left []types.Value, out emit) error {
	var fenced access.FencedSet
	if n.Stream.Every {
		every, kt, _ := streamTenant(n, r.tx.Tenant(), left, env)
		var ok bool
		var err error
		if fenced, ok, err = r.fences.eventTenants(n.Stream.Events, n.Tenants, left, env, every, kt); err != nil || !ok {
			return err
		}
	}
	rng, ok, err := streamRange(n, r.tx.Tenant(), left, env)
	if err != nil || !ok {
		return err
	}
	rng.Fenced = fenced
	err = scanEvents(r.tx, r.acct, n, rng, func(values []types.Value) error {
		more, err := out(values, account.ValuesMemorySize(values))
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

// scanEvents calls fn with the values of each event of the scan n in the
// range rng: of each visible event, or of each scheduled event, with n as
// the source of the reads.
func scanEvents(tx ReadContext, acct *account.Statement, n *plan.StreamScan, rng access.StreamRange, fn func(values []types.Value) error) error {
	if n.Scheduled {
		return access.ScanScheduled(tx.eventSource(), n, acct, streamInTenant(n.Stream.StreamRef, tx.Tenant()), rng, fn)
	}
	return access.ScanStream(tx.eventSource(), n, acct, streamInTenant(n.Stream.StreamRef, tx.Tenant()), rng, fn)
}

// streamRange returns the range that the scan n reads for the row left, in
// the environment env, in a transaction of the tenant tn. ok is false when no event can be in the range. A
// value of the column of TENANT KEY that is NULL, or that no tenant has,
// leaves no event, and one whose evaluation fails narrows nothing: the
// statement then evaluates its term on each event. So does a key of a read
// by name or by event ID whose evaluation fails or whose value has another
// type than its column.
func streamRange(n *plan.StreamScan, tn tenant.Key, left []types.Value, env *bind.Env) (rng access.StreamRange, ok bool, err error) {
	every, kt, ok := streamTenant(n, tn, left, env)
	switch {
	case !ok:
		return rng, false, nil
	case every:
		return access.StreamRange{Every: true}, true, nil
	}
	rng.Index = n.Index
	rng.Tenant = kt
	if keyExpr, ok := n.Key.Get(); ok {
		v, err := keyExpr.Eval(left, env)
		switch {
		case err != nil:
			rng.Index = catalog.IndexVisibleAt
		case v.IsNull():
			return rng, false, nil
		case n.Index == catalog.IndexEventName && v.Kind() == types.String:
			rng.Name = v.AsString()
		case n.Index == catalog.IndexEventID && v.Kind() == types.UUID:
			rng.EventID = v.AsUUID()
		default:
			rng.Index = catalog.IndexVisibleAt
		}
		return rng, true, nil
	}
	byTime := n.Index != catalog.IndexEventSeq
	for _, b := range n.Lower {
		v, ok, empty := streamBound(b, byTime, true, left, env)
		switch {
		case empty:
			return rng, false, nil
		case !ok:
		case byTime:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.TimeLower.Get(); !has || at > prev {
				rng.TimeLower = opt.Some(at)
			}
		default:
			seq := ids.StreamSeq(v.seq)
			if prev, has := rng.SeqLower.Get(); !has || seq > prev {
				rng.SeqLower = opt.Some(seq)
			}
		}
	}
	for _, b := range n.Upper {
		v, ok, empty := streamBound(b, byTime, false, left, env)
		switch {
		case empty:
			return rng, false, nil
		case !ok:
		case byTime:
			at := ids.EpochMicros(v.time)
			if prev, has := rng.TimeUpper.Get(); !has || at < prev {
				rng.TimeUpper = opt.Some(at)
			}
		default:
			seq := ids.StreamSeq(v.seq)
			if prev, has := rng.SeqUpper.Get(); !has || seq < prev {
				rng.SeqUpper = opt.Some(seq)
			}
		}
	}
	return rng, true, nil
}

// streamTenant returns the tenant whose events the scan n reads for the
// row left in a transaction of the tenant tn, or every true for a read of
// every tenant, as ownerTenant says. A transaction with no tenant gives no
// tenant.
func streamTenant(n *plan.StreamScan, tn tenant.Key, left []types.Value, env *bind.Env) (every bool, kt keyspace.Tenant, ok bool) {
	s := n.Stream
	tenExpr, hasTen := n.Tenant.Get()
	switch {
	case s.Every && hasTen:
		v, err := tenExpr.Eval(left, env)
		if err != nil {
			return true, keyspace.Tenant{}, true
		}
		if v.IsNull() {
			return false, keyspace.Tenant{}, false
		}
		typeID := s.Events.TenantType
		key, err := tenant.Of(typeID, v, "the value of the column of TENANT KEY")
		if err != nil {
			return false, keyspace.Tenant{}, false
		}
		id, _ := key.Get()
		return false, keyspace.ForTenant(typeID, id), true
	case s.Every:
		return true, keyspace.Tenant{}, true
	}
	if id, has := tn.Get(); has {
		return false, keyspace.ForTenant(tn.TypeID(), id), true
	}
	return false, keyspace.Tenant{}, true
}

// indexValue is a value of an index of a Stream or a Queue: a sequence
// number, or emitted_at or visible_at in microseconds.
type indexValue struct {
	seq  uint64
	time int64
}

// streamBound returns the bound b of a scan of an index by time when byTime
// is true, and else by sequence number, as the first value of the
// range for a lower bound, and the first value after it for an upper one.
// ok is false when b narrows nothing. empty is true when no value is in the
// range: the value is NULL, or no value is after it, or before it.
func streamBound(b scanplan.Bound[bind.EvalExpr], byTime, lower bool, left []types.Value, env *bind.Env) (v indexValue, ok, empty bool) {
	x, err := b.Value.Eval(left, env)
	switch {
	case err != nil:
		return indexValue{}, false, false
	case x.IsNull():
		return indexValue{}, false, true
	}
	// past says that the value itself is out of the range: an exclusive
	// lower bound, or an inclusive upper one, takes the next value.
	past := lower != b.Inclusive
	if byTime {
		if x.Kind() != types.Timestamp {
			return indexValue{}, false, false
		}
		t := x.AsTimestamp().Micros()
		if past {
			if t == math.MaxInt64 {
				return indexValue{}, false, lower
			}
			t++
		}
		return indexValue{time: t}, true, false
	}
	var seq uint64
	if k := x.Kind(); k == types.Uint64 {
		seq = x.AsUint64()
	} else if k != types.Int64 {
		return indexValue{}, false, false
	} else if i := x.AsInt64(); i < 0 {
		// Every sequence number is above a negative value.
		return indexValue{}, false, !lower
	} else {
		seq = uint64(i)
	}
	if past {
		if seq == math.MaxUint64 {
			return indexValue{}, false, lower
		}
		seq++
	}
	return indexValue{seq: seq}, true, false
}

// eventDML executes Stream, Queue, and Schedule DML statements (EMIT, EMIT
// ASYNC, CANCEL, TRIGGER SCHEDULE, TRUNCATE STREAM, and TRUNCATE QUEUE) using
// only StreamStager, PreconditionRecorder, and SchemaUseRecorder write
// capabilities.
//
// # Invariants
//
//   - eventDML holds no Table, Consumer, DDL, or TenantAdmin capability.
//   - Uncommitted events staged through eventDML are invisible to SQL subqueries
//     and path expressions before commit, so writeEvents always runs in
//     rowErrorSkipStream{} mode under ON ROW ERROR SKIP.
//
//exhaustruct:enforce
type eventDML struct {
	tx      StreamStager
	precond access.PreconditionRecorder
	uses    SchemaUseRecorder
	lead    Leader
	tenant  tenant.Key
	now     time.Time
	acct    *account.Statement
	rows    rowRunner
}

func newEventDML(tx Txn, r *run) *eventDML {
	return &eventDML{
		tx:      tx,
		precond: tx,
		uses:    tx,
		lead:    r.lead,
		tenant:  tx.Tenant(),
		now:     tx.Time(),
		acct:    r.acct,
		rows:    r.rowRunner(),
	}
}

// createEvent runs the plan p of a CREATE EVENT.
func (d ddlExecutor) createEvent(p *plan.CreateEvent) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateEvent(d.tx, p.Namespace, p.Name, p.Full, def)
}

// createStream runs the plan p of a CREATE STREAM. The Stream gets an object
// ID that the instance never gave, which is not a read of the transaction.
func (d ddlExecutor) createStream(p *plan.CreateStream) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateStream(d.tx, p.Namespace, p.Name, p.Full, def)
}

// createQueue runs the plan p of a CREATE QUEUE, as createStream runs a
// CREATE STREAM.
func (d ddlExecutor) createQueue(p *plan.CreateQueue) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.ID = id
	return Result{}, ddl.CreateQueue(d.tx, p.Namespace, p.Name, p.Full, def)
}

// truncateQueue runs the plan p of a TRUNCATE QUEUE, as truncateStream runs
// a TRUNCATE STREAM. The commit fails with OBJECT_NOT_FOUND when the Queue
// is gone.
func (d *eventDML) truncateQueue(p *plan.TruncateQueue) (Result, error) {
	d.uses.UseQueue(p.ID, p.Schema, p.Object, p.NameIdent)
	d.tx.TruncateQueue(p.ID, p.Name, p.NameIdent, d.tenant)
	access.WroteQueue(d.precond, p.ID, p.NameIdent)
	return Result{}, nil
}

// truncateStream runs the plan p of a TRUNCATE STREAM. It deletes the events
// of the tenant of the transaction, or the events with no tenant, at the
// commit, so it reads no event, and the reads of the transaction see the
// events. The statement has no count.
func (d *eventDML) truncateStream(p *plan.TruncateStream) (Result, error) {
	s := p.Stream
	d.uses.UseStream(s.ID, s.Schema, s.Object, s.NameIdent)
	d.tx.TruncateStream(s.ID, s.Name, s.NameIdent, d.tenant)
	access.WroteStream(d.precond, s.StreamRef)
	return Result{}, nil
}

// useEvents records that a statement of tx used the definition of the
// Stream or the Queue s.
func useEvents(tx SchemaUseRecorder, s bind.Stream) {
	if s.Kind == catalog.KindQueue {
		tx.UseQueue(s.ID, s.Schema, s.Object, s.NameIdent)
		return
	}
	tx.UseStream(s.ID, s.Schema, s.Object, s.NameIdent)
}

// visibleMaxMicros is the longest period of VISIBLE AFTER, and the latest
// time of VISIBLE AT after the transaction time: 365 days, in
// microseconds.
const visibleMaxMicros = 365 * 24 * 60 * 60 * 1_000_000

// emit runs the plan p of an EMIT. It gives the transaction one event for
// each input row of the statement, in the order of the rows, through
// emitEvent: each tuple of VALUES of a statement without FROM, or each row of
// the query of a statement with FROM, as writeEvents says. The events show
// in no read of the transaction: the commit adds them, and gives them their
// sequence numbers and times. The count is the number of the events that the
// transaction emits: an event whose name conflicts, with ON CONFLICT IGNORE,
// does not count.
//
// RETURNING gives one row for each event that the transaction emits. An
// item that reads _seq, _emitted_at, _visible_at, or _caused_by gets its
// value from the commit: the result has Complete, which the commit calls.
// The rows of RETURNING count in the working memory of the statement, and
// so does the row of each event whose item the commit evaluates.
func (d *eventDML) emit(p *plan.Emit, env *bind.Env) (Result, error) {
	type outcome struct {
		res Result
		err error
	}
	got := plan.MatchEmitMode(p.Mode, plan.EmitModeCases[outcome]{
		Sync: func(m plan.EmitSync) outcome {
			s := p.Stream
			useEvents(d.uses, s)
			fill, err := fillTenant(d.tenant, &p.Stream.Events.ColumnSchema, p.Stream.NameIdent, m.FillsTenant)
			if err != nil {
				return outcome{err: err}
			}
			first := d.tx.Emits()
			var ret *eventReturning
			if p.Items != nil {
				ret = new(newEmitReturning(p, d.acct))
			}
			res, err := d.rows.writeEvents(emitEventInput(p), ret, env, func(row []types.Value) ([]types.Value, bool, error) {
				e, v, err := d.event(p, m, fill, row, env)
				if err != nil {
					return nil, false, err
				}
				var values []types.Value
				if p.Items != nil {
					if values, err = access.EventValues(e, s.Events.Columns, types.Null()); err != nil {
						return nil, false, err
					}
				}
				done, err := emitEvent(d.tx, d.lead, streamInTenant(s.StreamRef, d.tenant), e, v)
				if err != nil || done.Ignored {
					return nil, false, err
				}
				if done.Receipt != "" && values != nil {
					values[catalog.ReceiptColumn] = types.StringValue(done.Receipt)
				}
				return values, true, nil
			})
			if err != nil {
				return outcome{err: err}
			}
			if n, ok := res.ChangedCount.Get(); ok && n > 0 {
				access.WroteStream(d.precond, s.StreamRef)
			}
			if ret != nil {
				res.Columns, res.Rows, res.Deferred = p.Columns, ret.rows, p.Deferred
				if ret.deferred {
					res.Complete = ret.complete(first, env)
				}
			}
			return outcome{res: res}
		},
		Async: func(plan.EmitAsync) outcome {
			res, err := d.emitAsync(p, env)
			return outcome{res: res, err: err}
		},
	})
	return got.res, got.err
}

func emitEventInput(p *plan.Emit) eventInput {
	src := plan.MatchEmitInput(p.Input, plan.EmitInputCases[rowInputSource]{
		Values: func(v plan.EmitValues) rowInputSource {
			return valuesRowSource{rows: v.Rows}
		},
		Query: func(q plan.EmitQuery) rowInputSource {
			return queryRowSource{node: q.Source}
		},
	})
	return eventInput{source: src, indexed: p.RowIndexed, errorIndexed: p.ErrorRowIndexed, skip: p.OnRowErrorSkip}
}

// emitAsync runs the plan p of an EMIT ASYNC INTO, as emit runs an EMIT:
// it gives the transaction one event for each input row, through
// EmitAsync, for the receiver that the column of TENANT KEY of the event
// names, or for the Global Shard. RETURNING gives one row for each event;
// an item that reads _emitted_at or _caused_by gets its value from the
// commit.
func (d *eventDML) emitAsync(p *plan.Emit, env *bind.Env) (Result, error) {
	s := p.Stream
	useEvents(d.uses, s)
	first := d.tx.Emits()
	var ret *eventReturning
	if p.Items != nil {
		ret = new(newEventReturning(p.Items, p.CommittedSlot, p.Deferred, asyncCommitted, asyncCommittedValues, d.acct))
	}
	res, err := d.rows.writeEvents(emitEventInput(p), ret, env, func(row []types.Value) ([]types.Value, bool, error) {
		e, dst, err := d.outboxEvent(p, row, env)
		if err != nil {
			return nil, false, err
		}
		var values []types.Value
		if p.Items != nil {
			if values, err = access.EventValues(e, s.Events.Columns, types.Null()); err != nil {
				return nil, false, err
			}
		}
		if _, err := d.tx.EmitAsync(s.ID, s.Kind, s.Name, s.NameIdent, s.SchemaIdent, s.ObjectIdent, dst, e); err != nil {
			return nil, false, err
		}
		return values, true, nil
	})
	if err != nil {
		return Result{}, err
	}
	if n, ok := res.ChangedCount.Get(); ok && n > 0 {
		access.WroteStream(d.precond, s.StreamRef)
	}
	if ret != nil {
		res.Columns, res.Rows, res.Deferred = p.Columns, ret.rows, p.Deferred
		if ret.deferred {
			res.Complete = ret.complete(first, env)
		}
	}
	return res, nil
}

// asyncCommitted holds the positions of the columns _emitted_at and
// _caused_by in the row of an event of an EMIT ASYNC INTO, whose values
// the commit gives.
var asyncCommitted = []int{catalog.EmittedAtColumn, catalog.CausedByColumn}

// asyncCommittedValues returns the values of the columns _emitted_at and
// _caused_by that the commit gave an event of an EMIT ASYNC INTO, by their
// positions, as committedValues does for an EMIT.
func asyncCommittedValues(a commitrequest.AssignedEmit, causedBy types.Value) (map[int]types.Value, error) {
	emitted, err := timestamp(a.EmittedAt)
	if err != nil {
		return nil, err
	}
	return map[int]types.Value{
		catalog.EmittedAtColumn: types.TimestampValue(emitted),
		catalog.CausedByColumn:  causedBy,
	}, nil
}

// eventInput is the input of a statement that writes one event for each of
// its input rows: an EMIT, or an INSERT INTO dead_letters().
type eventInput struct {
	source rowInputSource
	// indexed, errorIndexed, and skip are RowIndexed, ErrorRowIndexed, and
	// OnRowErrorSkip of the statement.
	indexed, errorIndexed, skip bool
}

// eventSink gives the transaction the event of the input row row. It
// returns the row of the event that RETURNING reads, and ok false when the
// transaction takes no event for the row without an error: an EMIT ... ON
// CONFLICT IGNORE of a name that a scheduled event has. When it fails, the
// transaction holds nothing of the event, so ON ROW ERROR SKIP can skip the
// row.
type eventSink func(row []types.Value) (values []types.Value, ok bool, err error)

// writeEvents runs the statement whose input is in, which writes events:
// it gives sink the values of each input row, in the order of the rows, and
// ret, when it is not nil, the row of each event that the transaction
// takes. The result has the count of those events, and, when ret is not nil
// and the input rows have positions, the position of the input row of each
// row of RETURNING.
//
// Without ON ROW ERROR SKIP, the first error fails the statement, and names
// its input row by rowIndex when in.errorIndexed says so. With it, an error
// of the values of an input row, or of its event, that isRowCatchableError
// holds for skips the row: the result records it in RowErrors, and the
// statement goes on with the next row. The statement then evaluates the
// items of a query, which gives one row for each element of the array of a
// standalone unnest, for each element itself, so that an error of an item
// fails the row of its element alone. An error of RETURNING fails the
// statement: the transaction took the event before RETURNING reads it.
func (rr rowRunner) writeEvents(in eventInput, ret *eventReturning, env *bind.Env, sink eventSink) (Result, error) {
	var returned *returnedIndicesCollector
	if in.indexed && ret != nil {
		returned = &returnedIndicesCollector{acct: rr.acct}
	}
	var mode rowErrorMode = rowErrorStrict{bufferQuery: false}
	if in.skip {
		// Uncommitted stream, outbox, and DLQ events are invisible to SQL
		// subqueries and path expressions before commit, so event writes
		// always stream in one pass under ON ROW ERROR SKIP (unlike
		// insertRowPipeline, which switches to rowErrorSkipStaged{} when
		// subqueries or paths can observe uncommitted table rows).
		mode = rowErrorSkipStream{}
	}
	n := 0
	rowErrs, err := (rowPipeline{input: in.source, errors: mode}).runCommit(rr, env,
		func(_ int, row []types.Value) (opt.Val[[]types.Value], error) {
			values, ok, err := sink(row)
			if err != nil || !ok {
				return opt.None[[]types.Value](), err
			}
			return opt.Some(values), nil
		},
		func(at int, retValues []types.Value) error {
			n++
			if ret != nil {
				if err := ret.add(retValues, env); err != nil {
					return err
				}
			}
			if returned != nil {
				if err := returned.Add(uint32(at)); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		if in.errorIndexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	res := Result{ChangedCount: opt.Some(uint64(n)), RowErrors: rowErrs}
	if returned != nil {
		res.ReturnedRowIndices = returned.indices
	}
	return res, nil
}

// event returns the event of the EMIT p that the row row gives, with an ID
// of version 7 from the leader, and when it becomes visible. The row has
// the values of the columns that the statement writes, and then the parts
// of the event. A column that the statement does not write gets its DEFAULT,
// or NULL, and a generated column the value of its expression; then the
// values follow NOT NULL, the TENANT KEY of the transaction, and the CHECK
// constraints. A NULL HEADERS, VISIBLE AT, or VISIBLE AFTER fails with
// INVALID_VALUE, and so does a VISIBLE AFTER of more than 365 days or a
// VISIBLE AT more than 365 days after the transaction time. A NULL ORDERING
// KEY or NAMED leaves the event without an ordering key or a name, and
// ON CONFLICT does nothing for an event without a name.
func (d *eventDML) event(p *plan.Emit, m plan.EmitSync, fill opt.Val[types.Value], row []types.Value, env *bind.Env) (logentry.StreamEvent, Visibility, error) {
	e, at, err := eventParts(p, fill, row, env)
	if err != nil {
		return logentry.StreamEvent{}, Visibility{}, err
	}
	next := func() types.Value {
		v := row[at]
		at++
		return v
	}
	type visResult struct {
		vis   Visibility
		named opt.Val[plan.EmitName]
		err   error
	}
	vr := plan.MatchEmitVisibility(m.Visibility, plan.EmitVisibilityCases[visResult]{
		AtCommit: func(plan.EmitAtCommit) visResult {
			return visResult{vis: Visibility{Kind: bind.VisibleAtCommit}}
		},
		At: func(a plan.EmitAt) visResult {
			v := next()
			if v.IsNull() {
				return visResult{err: dberr.New(reasons.InvalidValue, "the time of VISIBLE AT is NULL; write a TIMESTAMP, or no VISIBLE AT for an event that is visible at the commit")}
			}
			vis := Visibility{Kind: bind.VisibleAt, At: v.AsTimestamp()}
			if latest := d.now.UnixMicro() + visibleMaxMicros; vis.At.Micros() > latest {
				return visResult{err: dberr.New(reasons.InvalidValue, "the time of VISIBLE AT is more than 365 days after the transaction time, the limit")}
			}
			return visResult{vis: vis, named: a.Named}
		},
		After: func(a plan.EmitAfter) visResult {
			v := next()
			if v.IsNull() {
				return visResult{err: dberr.New(reasons.InvalidValue, "the period of VISIBLE AFTER is NULL; write an INTERVAL, or no VISIBLE AFTER for an event that is visible at the commit")}
			}
			vis := Visibility{Kind: bind.VisibleAfter, After: v.AsInterval()}
			dMicros := vis.After.Micros()
			if dMicros > visibleMaxMicros {
				return visResult{err: dberr.New(reasons.InvalidValue, "the period of VISIBLE AFTER is more than the limit of 365 days")}
			}
			if dMicros > 0 && d.now.UnixMicro() > timeval.MaxTimestampMicros-dMicros {
				return visResult{err: dberr.New(reasons.ValueOutOfRange, "the transaction time plus the period of VISIBLE AFTER is after the last instant of TIMESTAMP")}
			}
			return visResult{vis: vis, named: a.Named}
		},
	})
	if vr.err != nil {
		return logentry.StreamEvent{}, Visibility{}, vr.err
	}
	vis := vr.vis
	var name types.Value
	named, hasName := vr.named.Get()
	if hasName {
		name = next()
	}
	ev, err := access.NewEvent(streamInTenant(p.Stream.StreamRef, d.tenant), e, d.lead.NewV7())
	if err != nil {
		return logentry.StreamEvent{}, Visibility{}, err
	}
	if err := checkEvent(p, e.Values, env); err != nil {
		return logentry.StreamEvent{}, Visibility{}, err
	}
	if hasName && !name.IsNull() {
		ev.HasName, ev.Name = true, logentry.NewEventText(name.AsString())
		vis.IgnoreConflict = named.IgnoreConflict
	}
	return ev, vis, nil
}

// outboxEvent returns the event of the EMIT ASYNC INTO p that the row row
// gives, with an ID of version 7 from the leader, and its receiver, as
// event does for an EMIT. The column of TENANT KEY of the event names its
// receiver.
func (d *eventDML) outboxEvent(p *plan.Emit, row []types.Value, env *bind.Env) (logentry.StreamEvent, keyspace.Tenant, error) {
	e, _, err := eventParts(p, opt.Val[types.Value]{}, row, env)
	if err != nil {
		return logentry.StreamEvent{}, keyspace.Tenant{}, err
	}
	ev, dst, err := access.NewOutboxEvent(streamInTenant(p.Stream.StreamRef, d.tenant), e, d.lead.NewV7())
	if err != nil {
		return logentry.StreamEvent{}, keyspace.Tenant{}, err
	}
	if err := checkEvent(p, e.Values, env); err != nil {
		return logentry.StreamEvent{}, keyspace.Tenant{}, err
	}
	return ev, dst, nil
}

// eventParts returns the values of the columns, the ordering key, and the
// headers of the event of the EMIT p that the row row gives, and the
// position in row of the next part of the event. When fill is present, its
// value fills the tenant column at the end of p.Targets.
func eventParts(p *plan.Emit, fill opt.Val[types.Value], row []types.Value, env *bind.Env) (access.Event, int, error) {
	s := p.Stream
	values := make([]types.Value, len(s.Events.Columns))
	for i := range values {
		values[i] = types.Null()
	}
	written := len(p.Targets)
	if fillVal, ok := fill.Get(); ok {
		written--
		values[p.Targets[written]] = fillVal
	}
	for j := range written {
		values[p.Targets[j]] = row[j]
	}
	for _, d := range p.Defaults {
		v, err := d.Value.Eval(nil, env)
		if err != nil {
			return access.Event{}, 0, err
		}
		values[d.Pos] = v
	}
	for _, g := range p.Generated {
		v, err := g.Value.Eval(values, env)
		if err != nil {
			return access.Event{}, 0, err
		}
		values[g.Pos] = v
	}
	e := access.Event{Values: values}
	at := written
	next := func() types.Value {
		v := row[at]
		at++
		return v
	}
	if p.HasOrderingKey {
		if v := next(); !v.IsNull() {
			e.HasOrderingKey, e.OrderingKey = true, v.AsString()
		}
	}
	if p.HasHeaders {
		v := next()
		if v.IsNull() {
			return access.Event{}, 0, dberr.New(reasons.InvalidValue, "the HEADERS of the event are NULL; write a Map(STRING, STRING), or no HEADERS for an event with no headers")
		}
		for i := range v.Entries() {
			name, value := v.Entry(i)
			e.Headers = append(e.Headers, logentry.StreamHeader{Name: name.AsString(), Value: logentry.NewEventText(value.AsString())})
		}
	}
	return e, at, nil
}

// checkEvent fails with CHECK_VIOLATION when the values of an event of the
// EMIT p break a CHECK constraint of its Stream or Queue, as checkRow checks
// a row of a table.
func checkEvent(p *plan.Emit, values []types.Value, env *bind.Env) error {
	s := p.Stream
	for _, c := range p.Checks {
		ok, err := c.Holds(values, env)
		if err != nil {
			var e *dberr.Error
			if !errors.As(err, &e) {
				return fmt.Errorf("evaluate the CHECK constraint %q of the %s %d: %w", c.Name, strings.ToLower(s.ObjectType()), s.ID, err)
			}
			return e.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the %s %s", c.NameIdent, dberr.IdentOf(s.Kind), s.NameIdent))
		}
		if !ok {
			fields := []dberr.FieldValue{
				dberr.FieldIdent(reasons.MetadataObjectName, s.NameIdent),
				dberr.FieldIdent(reasons.MetadataConstraint, c.NameIdent),
			}
			if fv, ok := catalog.ObjectTypeField(s.ObjectType()); ok {
				fields = append(fields, fv)
			}
			return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("an event of the %s %s breaks the CHECK constraint %s", dberr.IdentOf(s.Kind), s.NameIdent, c.NameIdent), fields...)
		}
	}
	return nil
}

// Visibility is when an event of an EMIT becomes visible: at the commit, at the time At, or the period After after the
// commit time. IgnoreConflict says what an event with a name does when its
// tenant has a scheduled event with the same name in the Stream or the
// Queue: it is not emitted when IgnoreConflict is true, and fails otherwise.
type Visibility struct {
	Kind           bind.Visible
	At             timeval.Timestamp
	After          timeval.Interval
	IgnoreConflict bool
}

// eventNameMaxBytes is the longest name of an event.
const eventNameMaxBytes = commitrequest.MaxEventNameBytes

// emitEvent gives tx the event e of the Stream or the Queue s, which
// becomes visible as v says, and returns what tx did with it: an EMIT gives
// each event through it. The name of e, when it has one, is 1 to
// eventNameMaxBytes bytes of UTF-8 with no control character, or the event
// fails with INVALID_VALUE. An event that becomes visible at the time of v,
// or after its period, gets a schedule with a random token for its receipt,
// from lead. The commit fails with VALUE_OUT_OF_RANGE when the commit time
// plus the period is after the last instant of TIMESTAMP.
func emitEvent(tx StreamStager, lead Leader, s catalog.StreamRef, e logentry.StreamEvent, v Visibility) (txn.Emitted, error) {
	conflict := commitrequest.NameConflictFail
	if v.IgnoreConflict {
		conflict = commitrequest.NameConflictIgnore
	}
	sch := commitrequest.Schedule{LatestMicros: timeval.MaxTimestampMicros, NameConflict: conflict}
	switch v.Kind {
	case bind.VisibleAtCommit:
		if e.HasName {
			return txn.Emitted{}, errors.New("the event has a name, and becomes visible at the commit")
		}
	case bind.VisibleAt:
		sch.Kind, sch.AtMicros = commitrequest.ScheduleAt, ids.EpochMicros(v.At.Micros())
	case bind.VisibleAfter:
		sch.Kind, sch.AfterMicros = commitrequest.ScheduleAfter, ids.DurationMicros(v.After.Micros())
	}
	if sch.Kind != commitrequest.ScheduleNone {
		u := lead.NewV4()
		sch.Token = binary.BigEndian.Uint64(u[:8]) ^ binary.BigEndian.Uint64(u[8:])
	}
	if e.HasName {
		if err := checkEventName(e.Name.Raw()); err != nil {
			return txn.Emitted{}, err
		}
	}
	return tx.Emit(s.ID, s.Kind, s.Name, s.NameIdent, e, sch, access.EventWriteSize(e))
}

// checkEventName checks the name of an event: 1 to eventNameMaxBytes bytes
// of UTF-8 with no control character.
func checkEventName(name string) error {
	switch {
	case name == "":
		return dberr.New(reasons.InvalidValue, "the name of the event is empty; a name has at least one byte")
	case len(name) > eventNameMaxBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the name of the event has %d bytes, more than the limit of %d bytes", len(name), eventNameMaxBytes))
	case !utf8.ValidString(name):
		return dberr.New(reasons.InvalidValue, "the name of the event is not valid UTF-8")
	case strings.IndexFunc(name, unicode.IsControl) >= 0:
		return dberr.New(reasons.InvalidValue, "the name of the event has a control character, which a name does not take")
	}
	return nil
}

// cancel runs the plan p of a CANCEL. It uses the definition of the Stream
// or the Queue of the statement, so a DROP of the target after the snapshot
// is a conflict of the transaction. A NULL receipt fails with
// INVALID_VALUE. The statement cancels the event of the receipt as
// cancelReceipt does, and its count is 1.
func (d *eventDML) cancel(p *plan.Cancel, env *bind.Env) (Result, error) {
	useTarget(d.uses, p.Target)
	receipt, ok := p.Receipt.Get()
	if !ok {
		return d.cancelNamed(p, env)
	}
	v, err := receipt.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	if v.IsNull() {
		return Result{}, dberr.New(reasons.InvalidValue, "the receipt of CANCEL is NULL; CANCEL takes the receipt of a scheduled event")
	}
	if err := cancelReceipt(d.tx, d.tenant, p.Target, v.AsString()); err != nil {
		return Result{}, err
	}
	return Result{MatchedCount: opt.Some[uint64](1), ChangedCount: opt.Some[uint64](1)}, nil
}

// useTarget records that a statement of tx used the definition of the
// Stream or the Queue t.
func useTarget(tx SchemaUseRecorder, t bind.EventTarget) {
	if t.Kind == catalog.KindQueue {
		tx.UseQueue(t.ID, t.Schema, t.Object, t.NameIdent)
		return
	}
	tx.UseStream(t.ID, t.Schema, t.Object, t.NameIdent)
}

// receiptTargetOf builds the ReceiptTarget metadata carrier for the event
// target t.
func receiptTargetOf(t bind.EventTarget) (commitrequest.ReceiptTarget, error) {
	rk, ok := t.Kind.ReceiptKind()
	if !ok {
		return commitrequest.ReceiptTarget{}, dberr.Internal(fmt.Errorf("event target has non-receipt object kind %s", t.Kind))
	}
	rt, err := commitrequest.NewReceiptTarget(rk, t.NameIdent)
	if err != nil {
		return commitrequest.ReceiptTarget{}, dberr.Internal(err)
	}
	return rt, nil
}

// cancelReceipt gives tx the deletion of the scheduled event of the Stream
// or the Queue t that the receipt s names, at the commit, where the
// Adjudicator checks that the event is still scheduled. So it reads no key
// of the event. A string that is not the receipt of a scheduled event of t
// fails with RECEIPT_INVALID, the receipt of an event of another tenant
// than txTenant with TENANT_MISMATCH, as receiptTenant says, and a
// receipt that a statement of the transaction named before, whatever its
// kind, with INVALID_REQUEST.
func cancelReceipt(tx StreamStager, txTenant tenant.Key, t bind.EventTarget, s string) error {
	target, err := receiptTargetOf(t)
	if err != nil {
		return err
	}
	rc, err := streamkey.DecodeReceipt(s)
	if err != nil {
		return target.ReceiptInvalid(dberr.Const("the receipt of CANCEL is not a receipt; CANCEL takes the receipt of a scheduled event"))
	}
	if err := receiptTenant(txTenant, rc.Tenant); err != nil {
		return err
	}
	if err := tx.NameReceipt(rc); err != nil {
		return err
	}
	if rc.Kind != streamkey.ReceiptScheduled || catalog.ObjectID(rc.ObjectID) != t.ID {
		return target.ReceiptInvalid(dberr.Sprintf("the receipt of CANCEL is not the receipt of a scheduled event of %s", t.NameIdent))
	}
	return tx.Cancel(rc, target)
}

// receiptTenant fails with TENANT_MISMATCH when the receipt of an event of
// the tenant tn names an event of another tenant than txTenant: a transaction
// with a tenant ID settles and cancels the events of its tenant, the same
// tenant type and the same tenant ID, and one without a tenant ID the
// events with no tenant.
func receiptTenant(txTenant tenant.Key, tn keyspace.Tenant) error {
	txID, tenanted := txTenant.Get()
	id, has := tn.ID()
	switch {
	case tenanted && !has:
		return dberr.New(reasons.TenantMismatch, "the receipt names an event with no tenant; a transaction with a tenant ID settles and cancels only the events of its tenant")
	case tenanted && (id != txID || tn.TypeID() != txTenant.TypeID()):
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of another tenant than the transaction; a transaction with a tenant ID settles and cancels only the events of its tenant")
	case !tenanted && has:
		return dberr.New(reasons.TenantMismatch, "the receipt names an event of a tenant; a transaction without a tenant ID settles and cancels only the events with no tenant, so specify the tenant ID on the request")
	}
	return nil
}

// cancelNamed runs the plan p of a CANCEL ON <target> NAMED <name>. It
// cancels the scheduled event with the name of the tenant of the
// transaction in the Stream or the Queue, or of no tenant in a transaction
// without a tenant ID, as the transaction sees it. The count is 1 when there
// is such an event, and 0 otherwise. A NULL name, and a name that no event
// can have, fail with INVALID_VALUE, as in an EMIT.
func (d *eventDML) cancelNamed(p *plan.Cancel, env *bind.Env) (Result, error) {
	nameExpr, _ := p.Name.Get()
	v, err := nameExpr.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	if v.IsNull() {
		return Result{}, dberr.New(reasons.InvalidValue, "the NAMED of CANCEL is NULL; CANCEL ON <target> NAMED takes the name of a scheduled event")
	}
	name := v.AsString()
	if err := checkEventName(name); err != nil {
		return Result{}, err
	}
	tn := keyspace.NoTenant()
	if kt, has := access.EventTenant(catalog.StreamRef{Tenant: d.tenant}).Get(); has {
		tn = kt
	}
	canceled, err := d.tx.CancelNamed(p.Target.ID, p.Target.Kind, p.Target.Name, p.Target.NameIdent, tn, name)
	if err != nil {
		return Result{}, err
	}
	if !canceled {
		return Result{MatchedCount: opt.Some[uint64](0), ChangedCount: opt.Some[uint64](0)}, nil
	}
	return Result{MatchedCount: opt.Some[uint64](1), ChangedCount: opt.Some[uint64](1)}, nil
}

// eventReturning collects the rows of RETURNING of a statement that adds
// events: an EMIT, or an INSERT INTO dead_letters().
type eventReturning struct {
	items         []bind.EvalExpr
	committedSlot []opt.Val[int]
	// late says, for each item, that it reads a value that the commit
	// gives, and committed returns those values of an event by their
	// positions in the row of the event.
	late      []bool
	committed func(commitrequest.AssignedEmit, types.Value) (map[int]types.Value, error)
	acct      *account.Statement
	rows      [][]types.Value
	// deferred is true when an item reads a value that the commit gives.
	// events holds the row of each event, when an item that is not one of
	// those columns alone reads one of them, and is nil otherwise.
	deferred bool
	events   [][]types.Value
}

// newEventReturning returns the collector of the rows of the items of
// RETURNING, which holds them in acct. late and committed are as
// eventReturning says, and slots holds the positions of the values that
// committed gives.
func newEventReturning(items []bind.EvalExpr, committedSlot []opt.Val[int], late []bool, slots []int, committed func(commitrequest.AssignedEmit, types.Value) (map[int]types.Value, error), acct *account.Statement) eventReturning {
	ret := eventReturning{items: items, committedSlot: committedSlot, late: late, committed: committed, acct: acct, rows: [][]types.Value{}}
	for i, d := range late {
		if !d {
			continue
		}
		ret.deferred = true
		slot, isLocal := committedSlot[i].Get()
		if !isLocal || !slices.Contains(slots, slot) {
			ret.events = [][]types.Value{}
		}
	}
	return ret
}

// newEmitReturning returns the collector of the rows of RETURNING of the
// EMIT p, which holds them in acct.
func newEmitReturning(p *plan.Emit, acct *account.Statement) eventReturning {
	return newEventReturning(p.Items, p.CommittedSlot, p.Deferred, emitCommitted, committedValues, acct)
}

// emitCommitted holds the positions of the columns _seq, _emitted_at,
// _visible_at, and _caused_by in the row of an event of an EMIT.
var emitCommitted = []int{catalog.SeqColumn, catalog.EmittedAtColumn, catalog.VisibleAtColumn, catalog.CausedByColumn}

// add adds the row of RETURNING of the event whose row is values. The items
// that read a value that the commit gives are NULL until the commit
// completes them.
func (ret *eventReturning) add(values []types.Value, env *bind.Env) error {
	row := make([]types.Value, len(ret.items))
	for j, x := range ret.items {
		if ret.late[j] {
			continue
		}
		v, err := x.Eval(values, env)
		if err != nil {
			return err
		}
		row[j] = v
	}
	if err := ret.acct.Hold(account.CollectedRowSize(row)); err != nil {
		return err
	}
	ret.rows = append(ret.rows, row)
	if ret.events != nil {
		if err := ret.acct.Hold(account.CollectedRowSize(values)); err != nil {
			return err
		}
		ret.events = append(ret.events, values)
	}
	return nil
}

const (
	// latePassWork matches account.passWork so deferred RETURNING checks ctx
	// cancellation once per 1024 work units without reading snapshot clocks or
	// acquiring heavy-statement seats.
	latePassWork      = 1024
	latePassUnitBytes = 1024
)

// lateReturningWork counts deferred RETURNING expression evaluation work after
// EnterCommit has succeeded. Pass checks only ctx.Err() every latePassWork
// units; RecordComputedValue forwards to acct without calling Hold.
type lateReturningWork struct {
	ctx   context.Context
	acct  *account.Statement
	since int
	total int
}

func (w *lateReturningWork) Pass(size int) error {
	units := 1 + max(size, 0)/latePassUnitBytes
	w.since += units
	w.total += units
	if w.since >= latePassWork {
		w.since = 0
		if err := w.ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (w *lateReturningWork) RecordComputedValue(size int) {
	w.acct.RecordComputedValue(size)
}

// complete returns the function that completes the rows of RETURNING with
// the values that the commit gives the events and the transaction's
// deduplicated settled event IDs. The events of the statement are the events
// of the transaction from the index first, in the order of the rows. It
// evaluates deferred expressions against a fresh bind.Env backed by
// lateReturningWork so completion never reads snapshot clocks, seats, IDs, or
// subqueries, and returns the counted work units even when it fails.
func (ret *eventReturning) complete(first int, env *bind.Env) func(context.Context, []commitrequest.AssignedEmit, [][16]byte) (int, error) {
	params, omitted, now := env.Params, env.Omitted, env.Now
	return func(ctx context.Context, emits []commitrequest.AssignedEmit, causedBy [][16]byte) (int, error) {
		work := &lateReturningWork{ctx: ctx, acct: ret.acct}
		evalEnv := bind.Env{Params: params, Omitted: omitted, Now: now, Work: work}
		if first+len(ret.rows) > len(emits) {
			return work.total, fmt.Errorf("the commit gave %d events, and the statement returned the events %d to %d", len(emits), first, first+len(ret.rows))
		}
		causedByVal := access.CausedByValue(causedBy)
		for i, row := range ret.rows {
			committed, err := ret.committed(emits[first+i], causedByVal)
			if err != nil {
				return work.total, err
			}
			var event []types.Value
			if ret.events != nil {
				event = ret.events[i]
				for pos, v := range committed {
					event[pos] = v
				}
			}
			for j, x := range ret.items {
				if !ret.late[j] {
					continue
				}
				if slot, isLocal := ret.committedSlot[j].Get(); isLocal {
					if v, ok := committed[slot]; ok {
						row[j] = v
						continue
					}
				}
				v, err := x.Eval(event, &evalEnv)
				if err != nil {
					return work.total, err
				}
				row[j] = v
			}
		}
		return work.total, nil
	}
}

// committedValues returns the values of the columns _seq, _emitted_at,
// _visible_at, and _caused_by that the commit gave an event, by their
// positions.
func committedValues(a commitrequest.AssignedEmit, causedBy types.Value) (map[int]types.Value, error) {
	emitted, err := timestamp(a.EmittedAt)
	if err != nil {
		return nil, err
	}
	visible, err := timestamp(a.VisibleAt)
	if err != nil {
		return nil, err
	}
	return map[int]types.Value{
		catalog.SeqColumn:       types.Uint64Value(uint64(a.Seq)),
		catalog.EmittedAtColumn: types.TimestampValue(emitted),
		catalog.VisibleAtColumn: types.TimestampValue(visible),
		catalog.CausedByColumn:  causedBy,
	}, nil
}

// timestamp returns the TIMESTAMP of the time t, which the commit gave.
func timestamp(t time.Time) (timeval.Timestamp, error) {
	ts, ok := timeval.TimestampFromMicros(t.UnixMicro())
	if !ok {
		return timeval.Timestamp{}, fmt.Errorf("the commit gave the time %d, outside the range of TIMESTAMP", t.UnixMicro())
	}
	return ts, nil
}
