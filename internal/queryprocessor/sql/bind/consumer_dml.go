package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// EventTarget is the object that a settlement or a CANCEL names: a Consumer
// or a Queue for a settlement, and a Stream or a Queue for a CANCEL.
type EventTarget struct {
	Kind catalog.ObjectKind
	// ID is the object ID of the target, and Stream the object ID of its
	// Stream: the Stream of a Consumer, and the target itself otherwise.
	ID, Stream catalog.ObjectID
	// Schema and Object are the name of the target with its namespace, and
	// Name the two joined by a dot.
	Schema, Object, Name string
	// WorkQueue is true for a Consumer of a 'WORKQUEUE' Stream.
	WorkQueue bool
}

// Settle is an ACK, a NAK, a DEFER, or a TERM, which settles at the commit
// the delivery of the Consumer or the Queue Target that the receipt names.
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

func (*Settle) bound() {}

// bindSettle binds ACK, NAK, DEFER, and TERM. The target is a Consumer or a
// Queue whose events are in the partition of the transaction. The receipt
// and REASON take STRING, and DELAY takes INTERVAL. Each also takes NULL,
// which the statement checks when it runs.
func (b *binder) bindSettle(s *syntax.Settle) (Statement, error) {
	target, err := b.eventTarget(s.Target, s.Action.Name(), catalog.ObjectConsumer, catalog.KindConsumer, catalog.KindQueue)
	if err != nil {
		return nil, err
	}
	out := &Settle{Action: s.Action, Target: target}
	parts := []struct {
		name string
		expr syntax.Expr
		kind types.Kind
		into **Expr
	}{
		{"a receipt", s.Receipt, types.String, &out.Receipt},
		{"a DELAY", s.Delay, types.Interval, &out.Delay},
		{"a REASON", s.Reason, types.String, &out.Reason},
	}
	for _, p := range parts {
		if p.expr == nil {
			continue
		}
		x, err := b.compileForParam(p.expr, &scope{}, types.Of(p.kind))
		if err != nil {
			return nil, err
		}
		if !isNull(x.typ) && x.typ.Kind() != p.kind {
			return nil, mismatch(p.expr.Pos(), fmt.Sprintf("%s takes %s of the type %s, and the expression has the type %s", s.Action.Name(), p.name, types.Of(p.kind), x.typ))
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
func (b *binder) eventTarget(name *syntax.ObjectName, stmt, notFoundType string, kinds ...catalog.ObjectKind) (EventTarget, error) {
	c := b.catalog.Uses
	target, nsName, found, err := lookupObject(name, c)
	if err != nil {
		return EventTarget{}, at(err, name.Pos())
	}
	out := EventTarget{Kind: target.Kind, ID: target.ID, Stream: target.ID, Schema: nsName, Object: name.Name.Name, Name: nsName + "." + name.Name.Name}
	if !found || !slices.Contains(kinds, target.Kind) {
		return EventTarget{}, at(notFound(notFoundType, out.Name), name.Pos())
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
			out.Stream, out.WorkQueue, schema = d.Stream, s.Retention == catalog.RetentionWorkQueue, &s.Schema
		}
	case *catalog.Queue:
		schema = &d.Schema
	case *catalog.Stream:
		schema = &d.Schema
	}
	if !found || schema == nil {
		return EventTarget{}, fmt.Errorf("the name of the object %d names no definition of a consumer, a queue, or a stream", target.ID)
	}
	_, has := b.tenant.Get()
	if !schema.TakesTenant(has, catalog.ObjectID(b.tenant.TypeID())) {
		what := "of a tenant type other than the one of the transaction"
		switch {
		case schema.HasTenant() && !has:
			what = "of a tenant; send the statement with a tenant of its tenant type"
		case !schema.HasTenant():
			what = "with no tenant; send the statement without a tenant"
		}
		//msgcheck:allow the message holds the name of a consumer, a queue, or a stream, which the rule allows
		return EventTarget{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s ON %s names a target whose events are %s", stmt, out.Name, what))
	}
	return out, nil
}

// DeadLetterMatch is what a REDRIVE and a DELETE FROM dead_letters() take
// from the DLQ of a Consumer: the events of the tenant of the transaction,
// or the events with no tenant, for which Where holds, in the order of
// dead_lettered_at and then of event_id, and at most Limit of them. Where
// reads the columns of catalog.DeadLetterColumns.
type DeadLetterMatch struct {
	Source DeadLetters
	// Where is the condition of WHERE, and Limit the expression of LIMIT,
	// of the type INT64. Each is nil when the statement does not have it.
	Where *Expr
	Limit *Expr
}

// RedriveConsumer is a REDRIVE CONSUMER, which moves the events that it
// matches back to the events that wait for a delivery at the commit.
type RedriveConsumer struct {
	Nested
	DeadLetterMatch
}

// DeleteDeadLetters is a DELETE FROM dead_letters(), which deletes the
// events that it matches from the DLQ at the commit. Returning reads the
// columns of each event.
type DeleteDeadLetters struct {
	Nested
	DeadLetterMatch
	Returning
}

func (*RedriveConsumer) bound()   {}
func (*DeleteDeadLetters) bound() {}

// bindRedrive binds REDRIVE CONSUMER <consumer> [WHERE <condition>] [LIMIT
// <n>].
func (b *binder) bindRedrive(s *syntax.RedriveConsumer) (Statement, error) {
	if s.DeadLetters != nil {
		return nil, notBuilt("this server does not build REDRIVE FROM dead_letters()")
	}
	m, _, err := b.deadLetterMatch(s.Consumer, s.Consumer.Pos(), s.Where, s.Limit)
	if err != nil {
		return nil, err
	}
	return &RedriveConsumer{DeadLetterMatch: m}, nil
}

// bindDeleteDeadLetters binds DELETE FROM dead_letters(<consumer>) [WHERE
// <condition>] [LIMIT <n>] [RETURNING <item>, ...]. The argument is the name
// of a Consumer, as in the dead_letters() of FROM: an expression fails with
// TYPE_MISMATCH.
func (b *binder) bindDeleteDeadLetters(s *syntax.Delete) (Statement, error) {
	if s.Alias != nil {
		return nil, notBuilt("this server does not build AS aliases on DELETE FROM dead_letters()")
	}
	ref, ok := s.DeadLetters.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) > 2 {
		return nil, mismatch(s.DeadLetters.Pos(), "DELETE FROM dead_letters() takes the name of a consumer, not an expression")
	}
	name := &syntax.ObjectName{Name: ref.Parts[len(ref.Parts)-1]}
	if len(ref.Parts) == 2 {
		name.Schema = ref.Parts[0]
	}
	m, sc, err := b.deadLetterMatch(name, s.DeadLetters.Pos(), s.Where, s.Limit)
	if err != nil {
		return nil, err
	}
	ret, err := b.returningIn(s.Returning, sc)
	if err != nil {
		return nil, err
	}
	return &DeleteDeadLetters{DeadLetterMatch: m, Returning: ret}, nil
}

// deadLetterMatch binds the DLQ of the Consumer name, written at the offset
// pos, with the WHERE where and the LIMIT limit of a statement that writes
// it, and returns the scope of its events.
func (b *binder) deadLetterMatch(name *syntax.ObjectName, pos int, where, limit syntax.Expr) (DeadLetterMatch, *scope, error) {
	src, err := b.deadLetters(name, pos)
	if err != nil {
		return DeadLetterMatch{}, nil, err
	}
	sc := newScope(nil)
	if err := sc.add(deadLetterRelation("dead_letters", pos), pos); err != nil {
		return DeadLetterMatch{}, nil, err
	}
	m := DeadLetterMatch{Source: *src}
	if where != nil {
		if m.Where, err = b.condition(where, sc, "WHERE"); err != nil {
			return DeadLetterMatch{}, nil, err
		}
	}
	if m.Limit, err = b.count(limit); err != nil {
		return DeadLetterMatch{}, nil, err
	}
	return m, sc, nil
}

// SeekConsumer is a SEEK CONSUMER, which moves the place from which the
// Consumer takes the events of the tenant of the transaction at the commit.
// The statement uses the definition of the Consumer.
type SeekConsumer struct {
	Nested
	Consumer *catalog.Consumer
	// Schema and Object are the name of the Consumer with its namespace.
	Schema string
	Object string
	To     syntax.SeekTo
	// Value is the expression of TIMESTAMP, of the type TIMESTAMP, or of
	// SEQ, of the type UINT64 or INT64, and nil for EARLIEST and LATEST.
	Value *Expr
}

func (*SeekConsumer) bound() {}

// bindSeek binds SEEK CONSUMER <consumer> TO { EARLIEST | LATEST | TIMESTAMP
// <time> | SEQ <seq> }. A Consumer of a 'WORKQUEUE' Stream fails with
// INVALID_REQUEST: such a Stream keeps no event that a Consumer finished.
// TIMESTAMP takes TIMESTAMP, and SEQ takes UINT64, or INT64, which the
// statement checks when it runs. Each also takes NULL, which the statement
// checks when it runs.
func (b *binder) bindSeek(s *syntax.SeekConsumer) (Statement, error) {
	def, _, schema, err := consumer(s.Consumer, b.catalog.Uses)
	if err != nil {
		return nil, at(err, s.Consumer.Pos())
	}
	d, found, err := b.catalog.Uses.Descriptor(def.Stream)
	if err != nil {
		return nil, err
	}
	st, ok := d.(*catalog.Stream)
	if !found || !ok {
		return nil, fmt.Errorf("the consumer %d names the stream %d, which has no definition of a stream", def.ID, def.Stream)
	}
	full := schema + "." + s.Consumer.Name.Name
	if st.Retention == catalog.RetentionWorkQueue {
		//msgcheck:allow the message holds the names of a consumer and of its stream, which the rule allows
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("SEEK CONSUMER takes a consumer of a 'LIMITS' stream, and the consumer %s is on the 'WORKQUEUE' stream %s, which keeps no event that a consumer finished", full, def.StreamFull()))
	}
	out := &SeekConsumer{Consumer: def, Schema: schema, Object: s.Consumer.Name.Name, To: s.To}
	if s.Value == nil {
		return out, nil
	}
	want, what, takes := types.Timestamp, "TIMESTAMP", []types.Kind{types.Timestamp}
	if s.To == syntax.SeekSeq {
		want, what, takes = types.Uint64, "SEQ", []types.Kind{types.Uint64, types.Int64}
	}
	x, err := b.compileAs(s.Value, &scope{}, expect{t: types.Of(want)})
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && !slices.Contains(takes, x.typ.Kind()) {
		return nil, mismatch(s.Value.Pos(), fmt.Sprintf("SEEK CONSUMER TO %s takes %s, and the expression has the type %s", what, types.Of(want), x.typ))
	}
	out.Value = x
	return out, nil
}
