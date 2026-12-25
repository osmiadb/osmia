package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// EventTarget is the object that a settlement or a CANCEL names: a
// Consumer, a Queue, or a Schedule for a settlement, and a Stream or a Queue
// for a CANCEL.
type EventTarget struct {
	Kind catalog.ObjectKind
	// ID is the object ID of the target, and Stream the object ID of its
	// Stream: the Stream of a Consumer, and the target itself otherwise.
	ID, Stream catalog.ObjectID
	// Schema and Object are the name of the target with its namespace, and
	// Name the two joined by a dot. NameIdent carries the validated
	// qualified name for errors and logs.
	Schema, Object, Name string
	NameIdent            dberr.Ident
}

// Settle is an ACK, a NAK, a DEFER, or a TERM, which settles at the commit
// the delivery of the Consumer, the Queue, or the Schedule Target that the
// receipt names.
type Settle struct {
	Nested
	// Action is statements.Ack, statements.Nak, statements.Defer, or
	// statements.Term.
	Action statements.Kind
	Target EventTarget
	// Receipt is the expression of the receipt, of the type STRING.
	Receipt *Expr
	// Delay is the expression of the DELAY of a NAK or a DEFER, of the type
	// INTERVAL, and Reason the expression of the REASON of a NAK, a DEFER,
	// or a TERM, of the type STRING. Each is nil when the statement does not
	// have it.
	Delay  *Expr
	Reason *Expr
}

func (*Settle) bound()                       {}
func (s *Settle) accept(v statementVisitors) { v.stream.settle(s) }

// bindSettle binds ACK, NAK, DEFER, and TERM. The target is a Consumer, a
// Queue, or a Schedule whose events are in the partition of the
// transaction. The receipt
// and REASON take STRING, and DELAY takes INTERVAL. Each also takes NULL,
// which the statement checks when it runs.
func (b eventBinder) bindSettle(s *syntax.Settle) (Statement, error) {
	target, err := b.eventTarget(s.Target, dberr.Sprintf("%s", dberr.IdentOf(s.Action)), catalog.ObjectConsumer, catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule)
	if err != nil {
		return nil, err
	}
	ek, err := eventKindOf(target.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivConsume, ek, target.Schema, target.Object); err != nil {
		return nil, err
	}
	out := &Settle{Action: s.Action, Target: target}
	parts := []struct {
		name dberr.Msg
		expr syntax.Expr
		kind types.Kind
		into **Expr
	}{
		{dberr.Sprintf("a receipt"), s.Receipt, types.String, &out.Receipt},
		{dberr.Sprintf("a DELAY"), s.Delay, types.Interval, &out.Delay},
		{dberr.Sprintf("a REASON"), s.Reason, types.String, &out.Reason},
	}
	for _, p := range parts {
		if p.expr == nil {
			continue
		}
		x, err := exprBinder(b).compileForParam(p.expr, &scope{}, types.Of(p.kind))
		if err != nil {
			return nil, err
		}
		if !typerule.IsNull(x.typ) && x.typ.Kind() != p.kind {
			return nil, typerule.Mismatch(p.expr.Pos(), dberr.Sprintf("%s takes %s of the type %s, and the expression has the type %s", dberr.IdentOf(s.Action), p.name, dberr.IdentOf(types.Of(p.kind)), dberr.IdentOf(x.typ)))
		}
		*p.into = x
	}
	return out, nil
}

// eventTarget binds the target name of the statement stmt, an object of one
// of the kinds kinds. A name that no object of those kinds has fails with
// OBJECT_NOT_FOUND of the object type notFound. A target whose events are
// not in the partition of the transaction fails with INVALID_REQUEST: a
// target with TENANT KEY takes a transaction of a tenant of its tenant
// type, and a target whose events have columns and no tenant a transaction
// without a tenant.
func (b eventBinder) eventTarget(name *syntax.ObjectName, stmt dberr.Msg, notFoundType string, kinds ...catalog.ObjectKind) (EventTarget, error) {
	c := b.s.cfg.catalog.Uses
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return EventTarget{}, typerule.At(err, name.Pos())
	}
	nameID := dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name))
	out := EventTarget{Kind: target.Kind, ID: target.ID, Stream: target.ID, Schema: nsName, Object: name.Name.Name, Name: nsName + "." + name.Name.Name, NameIdent: nameID}
	if !found || !slices.Contains(kinds, target.Kind) {
		return EventTarget{}, typerule.At(notFoundIdent(notFoundType, nameID), name.Pos())
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return EventTarget{}, err
	}
	var schema *catalog.EventSchema
	switch d := d.(type) {
	case *catalog.Consumer:
		st, ok, err := c.Descriptor(d.Stream)
		if err != nil {
			return EventTarget{}, err
		}
		if s, isStream := st.(*catalog.Stream); ok && isStream {
			out.Stream, schema = d.Stream, &s.Schema
		}
	case *catalog.Queue:
		schema = &d.Schema
	case *catalog.Stream:
		schema = &d.Schema
	case *catalog.Schedule:
		schema = d.Events()
	}
	if !found || schema == nil {
		return EventTarget{}, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, a stream, or a schedule", target.ID)
	}
	typeID, has := b.s.cfg.scope.TenantType.Get()
	if !schema.TakesTenant(has, typeID) {
		what := dberr.Sprintf("of a tenant type other than the one of the transaction")
		switch {
		case schema.HasTenant() && !has:
			what = dberr.Sprintf("of a tenant; send the statement with a tenant of its tenant type")
		case !schema.HasTenant():
			what = dberr.Sprintf("with no tenant; send the statement without a tenant")
		}
		return EventTarget{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s ON %s names a target whose events are %s", stmt, qualifiedIdent(out.Name), what))
	}
	return out, nil
}

// DeadLetterMatch is what a REDRIVE and a DELETE FROM dead_letters() take
// from the DLQ of a Consumer or a Queue: the events of the tenant of the
// transaction, or the events with no tenant, for which Where holds, in the
// order of dead_lettered_at and then of event_id, and at most Limit of them.
// Where reads the columns of catalog.DeadLetterSystemColumns and then the
// columns of the events.
type DeadLetterMatch struct {
	Source DeadLetters
	// Where is the condition of WHERE, and Limit the expression of LIMIT,
	// of the type INT64. Each is nil when the statement does not have it.
	Where *Expr
	Limit *Expr
}

// Redrive is a REDRIVE FROM dead_letters(), which moves the events that it
// matches back to the events that wait for a delivery at the commit.
// Returning reads the columns of each event as the DLQ has it, before the
// move.
type Redrive struct {
	Nested
	DeadLetterMatch
	Returning
}

// DeleteDeadLetters is a DELETE FROM dead_letters(), which deletes the
// events that it matches from the DLQ at the commit. Returning reads the
// columns of each event.
type DeleteDeadLetters struct {
	Nested
	DeadLetterMatch
	Returning
}

func (*Redrive) bound()           {}
func (*DeleteDeadLetters) bound() {}

func (s *Redrive) accept(v statementVisitors)           { v.stream.redrive(s) }
func (s *DeleteDeadLetters) accept(v statementVisitors) { v.stream.deleteDeadLetters(s) }

// bindRedrive binds REDRIVE FROM dead_letters(<consumer|queue>) [AS
// <alias>] [WHERE <condition>] [LIMIT <n>] [RETURNING <item>, ...].
func (b eventBinder) bindRedrive(s *syntax.Redrive) (Statement, error) {
	m, sc, err := b.deadLetterMatch(s.DeadLetters, s.Alias, s.Where, s.Limit)
	if err != nil {
		return nil, err
	}
	ek, err := eventKindOf(m.Source.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivRedrive, ek, m.Source.Schema, m.Source.Object); err != nil {
		return nil, err
	}
	ret, err := dmlBinder(b).returningIn(s.Returning, sc)
	if err != nil {
		return nil, err
	}
	return &Redrive{DeadLetterMatch: m, Returning: ret}, nil
}

// bindDeleteDeadLetters binds DELETE FROM dead_letters(<consumer|queue>)
// [AS <alias>] [WHERE <condition>] [LIMIT <n>] [RETURNING <item>, ...].
func (b eventBinder) bindDeleteDeadLetters(s *syntax.Delete) (Statement, error) {
	m, sc, err := b.deadLetterMatch(s.DeadLetters, s.Alias, s.Where, s.Limit)
	if err != nil {
		return nil, err
	}
	ek, err := eventKindOf(m.Source.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivDelete, ek, m.Source.Schema, m.Source.Object); err != nil {
		return nil, err
	}
	ret, err := dmlBinder(b).returningIn(s.Returning, sc)
	if err != nil {
		return nil, err
	}
	return &DeleteDeadLetters{DeadLetterMatch: m, Returning: ret}, nil
}

// deadLetterName returns the name of the Consumer or the Queue that the
// argument arg of dead_letters() of a statement that writes a DLQ names,
// with or without its namespace, as in the dead_letters() of FROM: an
// expression fails with TYPE_MISMATCH.
func deadLetterName(arg syntax.Expr) (*syntax.ObjectName, error) {
	ref, ok := arg.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) > 2 {
		return nil, typerule.Mismatch(arg.Pos(), dberr.Sprintf("dead_letters() takes the name of a consumer or a queue, not an expression"))
	}
	if len(ref.Parts) == 2 {
		return syntax.QualifiedObjectName(ref.Parts[0], ref.Parts[1]), nil
	}
	return syntax.UnqualifiedObjectName(ref.Parts[len(ref.Parts)-1]), nil
}

// deadLetterMatch binds the DLQ of the Consumer or the Queue that the
// argument arg of dead_letters() names, with the alias alias, the WHERE
// where, and the LIMIT limit of a statement that takes events from it, and
// returns the scope of its events. The name of another object fails with
// OBJECT_NOT_FOUND. alias, or else the name of the Consumer or the Queue,
// qualifies the columns of the events and starts their paths.
func (b eventBinder) deadLetterMatch(arg syntax.Expr, alias *syntax.Ident, where, limit syntax.Expr) (DeadLetterMatch, *scope, error) {
	name, err := deadLetterName(arg)
	if err != nil {
		return DeadLetterMatch{}, nil, err
	}
	src, err := b.deadLetters(name, arg.Pos())
	if err != nil {
		return DeadLetterMatch{}, nil, err
	}
	sc := newScope(nil)
	if err := sc.add(deadLetterRelation(src, arg.Pos(), alias), arg.Pos()); err != nil {
		return DeadLetterMatch{}, nil, err
	}
	m := DeadLetterMatch{Source: *src}
	if where != nil {
		if m.Where, err = exprBinder(b).condition(where, sc, "WHERE"); err != nil {
			return DeadLetterMatch{}, nil, err
		}
	}
	if m.Limit, err = queryBinder(b).count(limit); err != nil {
		return DeadLetterMatch{}, nil, err
	}
	return m, sc, nil
}

// InsertDeadLetters is an INSERT INTO dead_letters(), which puts one event
// in the DLQ of the Consumer or the Queue Target for each row of Rows or of
// Query, at the commit. The row of an event has the values of Targets
// before the tenant column that the statement fills, as the row of an
// INSERT does.
type InsertDeadLetters struct {
	Nested
	Target DeadLetters
	// Checks are the CHECK constraints of the events of Target.
	Checks []Check
	// Targets holds the position in the row that the statement writes of
	// each column that it writes, with the tenant column at the end when
	// FillsTenant is set. The row has the columns of the events of Target,
	// with their DEFAULTs and generated columns, and then the system
	// columns of DeadLetterWritable, which have no DEFAULT. EventTargets
	// holds the targets that are columns of the events.
	Targets, EventTargets []int
	// FillsTenant says that the statement fills the tenant column, the last
	// target, with the tenant ID of the transaction.
	FillsTenant bool
	// Defaults holds the DEFAULT of each column of the events that the
	// statement does not write, and Generated the expression of each
	// generated column.
	Defaults, Generated []ColumnExpr
	// Rows holds the rows of VALUES, each with one expression for each
	// target before the tenant column. Rows is nil when Query is set.
	Rows [][]*Expr
	// Query gives the rows of INSERT ... SELECT, or is nil.
	Query *Query
	// RowIndexed says that each input row of the statement has a position
	// from 0: the statement has VALUES, or its Query gives one row for each
	// element of the array of a standalone FROM unnest(<parameter>), in the
	// order of the array. ErrorRowIndexed says that an error of an event
	// names its input row by rowIndex: the statement has two or more rows of
	// VALUES, or its Query gives the rows of a standalone FROM unnest.
	RowIndexed, ErrorRowIndexed bool
	// OnRowErrorSkip says that the statement has ON ROW ERROR SKIP: it
	// skips an input row whose event fails with an error of the row, and
	// puts the events of the other rows in the DLQ.
	OnRowErrorSkip bool
	// Returning holds the items of RETURNING, which read the row of the
	// event in the DLQ: the columns of catalog.DeadLetterSystemColumns and
	// then the columns of the events.
	Returning
	// Deferred says, for each item of Returning, that the item reads
	// _seq, _emitted_at, _visible_at, _dead_lettered_at, or _caused_by,
	// whose values the commit gives: the statement evaluates it when the
	// transaction commits.
	Deferred []bool
}

func (*InsertDeadLetters) bound()                       {}
func (s *InsertDeadLetters) accept(v statementVisitors) { v.stream.insertDeadLetters(s) }

// DeadLetterWritable holds the system columns that an INSERT INTO
// dead_letters() writes, as their positions in
// catalog.DeadLetterSystemColumns: the columns of InsertDeadLetters.Table
// after the columns of the events are these, in this order.
var DeadLetterWritable = []int{
	catalog.OrderingKeyColumn, catalog.NameColumn, catalog.HeadersColumn,
	catalog.DeadLetterReasonColumn, catalog.LastErrorColumn,
	catalog.DeliverCountColumn, catalog.RedriveCountColumn, catalog.DeferCountColumn,
}

// deadLetterCommitted holds the columns of a DLQ whose values the commit of
// an INSERT INTO dead_letters() gives, as their positions in
// catalog.DeadLetterSystemColumns.
var deadLetterCommitted = []int{catalog.SeqColumn, catalog.EmittedAtColumn, catalog.VisibleAtColumn, catalog.DeadLetteredAtColumn, catalog.CausedByColumn}

// bindInsertDeadLetters binds INSERT INTO dead_letters(<consumer|queue>)
// (<column>, ...) { VALUES (...), ... | <query> } [RETURNING <item>, ...].
// The target is a Consumer or a Queue, and the request is in the partition
// of its events, as for a read of its DLQ. A Schedule takes only ticks, so
// its name fails with OBJECT_NOT_FOUND, as the name of another object
// does. The statement writes the columns
// of the events by the rules of an INSERT: a column that it does not name
// gets its DEFAULT, or NULL, and the tenant column the tenant ID of the
// transaction; it names no generated column. It also writes the system
// columns of DeadLetterWritable, whose values the statement checks when it
// runs. Another system column of the DLQ fails with INVALID_REQUEST. ON
// CONFLICT fails with INVALID_REQUEST. ON ROW ERROR SKIP takes a statement
// whose input rows have positions (InsertDeadLetters.RowIndexed), and fails
// with INVALID_REQUEST on another statement; the value of a literal of a
// row of VALUES that fails then fails its row, and not the statement.
func (b eventBinder) bindInsertDeadLetters(s *syntax.Insert) (Statement, error) {
	switch {
	case s.OnConflict != nil:
		return nil, dberr.New(reasons.InvalidRequest, "INSERT INTO dead_letters() takes no ON CONFLICT; the DLQ gives each event a new event ID")
	case b.s.ec.job:
		return nil, dberr.New(reasons.InvalidRequest, "START JOB takes no INSERT INTO dead_letters(); send the statement with ExecuteTx or Transaction")
	}
	name, err := deadLetterName(s.DeadLetters)
	if err != nil {
		return nil, err
	}
	src, err := b.deadLetters(name, s.DeadLetters.Pos())
	if err != nil {
		return nil, err
	}
	if src.Kind == catalog.KindSchedule {
		return nil, typerule.At(catalog.NotFound(catalog.ObjectConsumer, src.NameIdent), s.DeadLetters.Pos())
	}
	ek, err := eventKindOf(src.Kind)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordEventPriv(authz.PrivInsert, ek, src.Schema, src.Object); err != nil {
		return nil, err
	}
	t := deadLetterRow(src)
	checks, err := dmlBinder(b).rowChecks(t)
	if err != nil {
		return nil, err
	}
	for _, c := range s.Columns {
		if err := checkDeadLetterColumn(c); err != nil {
			return nil, err
		}
	}
	targets, err := insertColumns(s.Columns, t)
	if err != nil {
		return nil, err
	}
	out := &InsertDeadLetters{Target: *src, Checks: checks, OnRowErrorSkip: s.OnRowErrorSkip}
	if s.Query != nil {
		if out.Query, out.RowIndexed, _, err = dmlBinder(b).bindInsertQuery(s.Query, t, targets); err != nil {
			return nil, err
		}
		out.ErrorRowIndexed = out.RowIndexed
	} else {
		rowB := dmlBinder(b)
		rowB.s.ec.deferRowLiteral = s.OnRowErrorSkip
		out.Rows, err = rowB.insertValues(s.Values, t, targets)
		if err != nil {
			return nil, err
		}
		out.RowIndexed, out.ErrorRowIndexed = true, len(s.Values) > 1
	}
	if s.OnRowErrorSkip && !out.RowIndexed {
		return nil, dberr.New(reasons.InvalidRequest, "ON ROW ERROR SKIP takes an INSERT INTO dead_letters() with VALUES, or whose SELECT reads a standalone unnest(<parameter>) with no WITH, DISTINCT, WHERE, GROUP BY, HAVING, aggregate function, UNION, ORDER BY, or LIMIT")
	}
	out.Targets, out.FillsTenant = dmlBinder(b).fillTenant(t, targets)
	for _, pos := range out.Targets {
		if pos < len(src.Events.Columns) {
			out.EventTargets = append(out.EventTargets, pos)
		}
	}
	if out.Defaults, err = dmlBinder(b).insertDefaults(t, out.Targets); err != nil {
		return nil, err
	}
	if out.Generated, err = dmlBinder(b).generatedColumns(t); err != nil {
		return nil, err
	}
	if s.Returning != nil {
		r := deadLetterRelation(src, s.DeadLetters.Pos(), nil)
		if out.Returning, out.Deferred, err = b.committedReturning(s.Returning, r, deadLetterCommitted); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// deadLetterRow returns the row that an INSERT INTO dead_letters() writes
// in the DLQ d, as InsertDeadLetters.Targets says. The system columns are no
// columns of the catalog, and have no ID. The CHECK constraints and the
// generated columns of the row read only columns of the events, which
// d.Reads keeps.
func deadLetterRow(d *DeadLetters) writeRow {
	cols := slices.Clip(d.Events.Columns)
	system := catalog.DeadLetterSystemColumns()
	for _, slot := range DeadLetterWritable {
		s := system[slot]
		vn, err := types.ParseName("column", s.Name)
		if err != nil {
			panic(err) // unreachable: catalog.DeadLetterSystemColumns holds valid constant names
		}
		cols = append(cols, catalog.NewColumn(0, vn, s.Type))
	}
	return writeRow{def: eventsDef{id: d.EventsObjectID, e: d.Events}, cols: cols, schema: d.Schema, object: d.Object, reads: d.Reads}
}

// checkDeadLetterColumn fails with INVALID_REQUEST when an INSERT INTO
// dead_letters() names the column name, a system column of a DLQ that it
// does not write: the commit gives the value, or it is the place of the
// event in the DLQ.
func checkDeadLetterColumn(name *syntax.Ident) error {
	for slot, c := range catalog.DeadLetterSystemColumns() {
		if c.Name == name.Name && !slices.Contains(DeadLetterWritable, slot) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("INSERT INTO dead_letters() writes the column %s, which the DB gives the event; leave it out of the list of the columns", dberr.IdentOf(name)))
		}
	}
	return nil
}

// SeekConsumer is a SEEK CONSUMER, which moves the place from which the
// Consumer takes the events of the tenant of the transaction at the commit.
// The statement uses the definition of the Consumer.
type SeekConsumer struct {
	Nested
	Consumer *catalog.Consumer
	// Schema and Object are the name of the Consumer with its namespace.
	Schema    string
	Object    string
	NameIdent dberr.Ident
	To        syntax.SeekTo
	// Value is the expression of TIMESTAMP, of the type TIMESTAMP, or of
	// SEQ, of the type UINT64 or INT64, and nil for EARLIEST and LATEST.
	Value *Expr
}

func (*SeekConsumer) bound()                       {}
func (s *SeekConsumer) accept(v statementVisitors) { v.stream.seekConsumer(s) }

// bindSeek binds SEEK CONSUMER <consumer> TO { EARLIEST | LATEST | TIMESTAMP
// <time> | SEQ <seq> }. TIMESTAMP takes TIMESTAMP, and SEQ takes UINT64, or INT64, which the
// statement checks when it runs. Each also takes NULL, which the statement
// checks when it runs.
func (b eventBinder) bindSeek(s *syntax.SeekConsumer) (Statement, error) {
	def, _, schema, err := consumer(s.Consumer, b.s.cfg.catalog.Uses)
	if err != nil {
		return nil, typerule.At(err, s.Consumer.Pos())
	}
	d, found, err := b.s.cfg.catalog.Uses.Descriptor(def.Stream)
	if err != nil {
		return nil, err
	}
	if _, ok := d.(*catalog.Stream); !found || !ok {
		return nil, fmt.Errorf("the consumer %d names the stream %d, which has no definition of a stream", def.ID, def.Stream)
	}
	out := &SeekConsumer{Consumer: def, Schema: schema, Object: s.Consumer.Name.Name, NameIdent: dberr.Qualified(nameIdent("schema", schema), dberr.IdentOf(s.Consumer.Name)), To: s.To}
	if err := b.s.out.recordEventPriv(authz.PrivSeek, eventConsumer, schema, s.Consumer.Name.Name); err != nil {
		return nil, err
	}
	if s.Value == nil {
		return out, nil
	}
	want, what, takes := types.Timestamp, dberr.Sprintf("TIMESTAMP"), []types.Kind{types.Timestamp}
	if s.To == syntax.SeekSeq {
		want, what, takes = types.Uint64, dberr.Sprintf("SEQ"), []types.Kind{types.Uint64, types.Int64}
	}
	x, err := exprBinder(b).compileAs(s.Value, &scope{}, typerule.Expect{T: types.Of(want)})
	if err != nil {
		return nil, err
	}
	if !typerule.IsNull(x.typ) && !slices.Contains(takes, x.typ.Kind()) {
		return nil, typerule.Mismatch(s.Value.Pos(), dberr.Sprintf("SEEK CONSUMER TO %s takes %s, and the expression has the type %s", what, dberr.IdentOf(types.Of(want)), dberr.IdentOf(x.typ)))
	}
	out.Value = x
	return out, nil
}
