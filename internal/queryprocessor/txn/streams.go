package txn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A transaction keeps its operations on the Streams until its commit, in the
// order of its statements: the events of EMIT and the ticks of TRIGGER
// SCHEDULE, the scheduled events that CANCEL deletes, the settlements of
// ACK, NAK, and TERM, the events that REDRIVE moves, DELETE FROM
// dead_letters() deletes, and INSERT INTO dead_letters() puts in a DLQ, the
// deletions of TRUNCATE STREAM, and the deletions of PURGE TENANT in each
// Stream. They are
// no writes of keys: the Adjudicator applies them when it decides the
// commit, so that it gives the events their sequence numbers and times in
// the order of the commits, and checks the limits of the Streams and the
// receipts of CANCEL and of the settlements on the state of the commit. So
// no read of the transaction sees them.
//
// The request of the commit builds the operations with its catalog: an
// event takes the limits of its Stream, and PURGE TENANT deletes the events
// of its tenant in each Stream and Queue of its tenant type in the catalog.
// The commit builds them again with the catalog of the commit when the
// catalog changed after the snapshot, as it builds the rows. An event whose Stream or Queue has
// another definition of its events in the catalog of the commit is built
// again with that definition, as a row of a table is, as Builder.Event
// says: it loses the values of the columns that a change dropped, and has
// the DEFAULT of each column that a change added at the transaction time,
// as an EMIT after the change writes it. A new CHECK constraint of the
// events makes the commit conflict on the definition of the object: the
// commit evaluates no condition.
//
// The transaction decides at the EMIT whether an event with a name
// conflicts: whether its tenant has a scheduled event with that name in the
// Stream. It reads the key of the name on its snapshot, and counts its own
// operations before the EMIT: an event that an earlier EMIT gave the name
// holds it when the event can still be scheduled at the commit, and a
// CANCEL of an event releases the name of the event. The commit time is not
// before the transaction time, so an event whose VISIBLE AFTER is 0 or
// less, or whose VISIBLE AT is not after the transaction time, is visible at
// the commit, and holds no name. An event whose VISIBLE AT is after the
// transaction time holds its name, also when the commit comes after that
// time and makes the event visible at once: the transaction cannot know the
// commit time, and takes the stricter answer. A TRUNCATE STREAM or a PURGE
// TENANT of the transaction releases no name, as the reads of the
// transaction see no effect of them. An EMIT that conflicts fails with
// NAMED_EVENT_EXISTS, or, when its schedule ignores the conflict, emits
// nothing: the request has no operation for it. The read of the key makes a
// commit after the snapshot that adds, cancels, or makes visible an event
// with the name a conflict of the transaction. Only an EMIT adds a name, a
// commit that makes events visible before the entry of the request only
// releases names, and an event of the request that holds no name in the
// transaction is visible at the commit, so the Adjudicator finds no conflict
// on the names of the events of the request. The transaction owns the
// decision: snapshot-verified ON CONFLICT IGNORE named events are translated
// to NameConflictInvariant in buildStreamOps, so the Adjudicator rejects any
// unexpected conflict as an internal invariant error. Where the transaction
// found a conflict that the Adjudicator would not find, the request has no
// event of the EMIT, so the Adjudicator has nothing to disagree with.
//
// A CANCEL by name finds its event as the check of a name does, and then
// cancels it by its receipt: the transaction reads the token of the receipt
// of an event at the snapshot from the key of the event by its ID. When no
// event has the name, the CANCEL cancels nothing.
//
// The receipt of a scheduled event is known at the EMIT: it holds the
// Stream, the ID and the tenant of the event, and the token of its
// schedule, which the statement gives. The Adjudicator gives the event the
// same receipt.
//
// When the caller registers CompleteEmits and the request emits events,
// req.EmitCompletion runs the completion callback with the commit-assigned
// event results (and writes the idempotency record via CompleteEmitRecord when
// keyed). Otherwise req.EmitCompletion is None and any idempotency record is
// emitted directly in req.Marks.

// emitCompletionHook holds the commit-time event completion callback and the
// optional post-completion idempotency response builder.
type emitCompletionHook struct {
	complete func(context.Context, commitrequest.AssignedEmits, [][16]byte) error
	response func() ([]byte, error)
}

// eventTxBuffer holds the uncommitted Stream, Queue, Schedule, Consumer, DLQ,
// and outbox operations of a transaction, along with their accounted size,
// scheduled-event name state, named receipts, and optional commit completion
// hook.
type eventTxBuffer struct {
	ops          []eventOp
	emits        int
	causedEmits  int
	bytes        int64
	caused       causedByTracker
	outbox       map[string]uint64
	outboxLimits commitrequest.OutboxLimits
	names        streamNames
	receipts     map[string]struct{}
	complete     opt.Val[emitCompletionHook]
	dlq          dlqTaken
}

// eventOp is a sealed sum interface of uncommitted operations on Streams,
// Queues, Schedules, Consumers, DLQs, and the outbox.
type eventOp interface {
	acceptEvent(v eventOpVisitor)
}

type opEmit struct {
	stream       catalog.ObjectID
	name         string
	nameIdent    dberr.Ident
	objectKind   catalog.ObjectKind
	event        logentry.StreamEvent
	schedule     commitrequest.Schedule
	def          catalog.Descriptor
	tickAtCommit bool
}

type opEmitAsync struct {
	stream      catalog.ObjectID
	name        string
	nameIdent   dberr.Ident
	objectKind  catalog.ObjectKind
	event       logentry.StreamEvent
	def         catalog.Descriptor
	src, dst    keyspace.Tenant
	schemaIdent dberr.Ident
	objectIdent dberr.Ident
}

type opCancel struct {
	cancel commitrequest.StreamCancel
}

type opSettle struct {
	settle commitrequest.ConsumerSettle
}

type opTruncate struct {
	stream     catalog.ObjectID
	name       string
	nameIdent  dberr.Ident
	objectKind catalog.ObjectKind
	tenant     tenant.Key
}

type opPurge struct {
	tenant tenant.Key
	force  bool
}

type opRedrive struct {
	name       string
	nameIdent  dberr.Ident
	objectKind catalog.ObjectKind
	redrive    commitrequest.ConsumerRedrive
}

type opDeleteDLQ struct {
	name       string
	nameIdent  dberr.Ident
	objectKind catalog.ObjectKind
	deleteDLQ  commitrequest.ConsumerDeleteDLQ
}

type opInsertDLQ struct {
	stream     catalog.ObjectID
	name       string
	nameIdent  dberr.Ident
	objectKind catalog.ObjectKind
	def        catalog.Descriptor
	insertDLQ  commitrequest.ConsumerInsertDLQ
}

type opEventEmit struct {
	eventID   catalog.ObjectID
	name      string
	nameIdent dberr.Ident
	event     logentry.StreamEvent
	def       catalog.Descriptor
}

type opEventTruncate struct {
	eventID   catalog.ObjectID
	name      string
	nameIdent dberr.Ident
	tenant    tenant.Key
}

// eventOpCases holds one handler for each eventOp variant.
//
//exhaustruct:enforce
type eventOpCases[R any] struct {
	emit          func(*opEmit) R
	emitAsync     func(*opEmitAsync) R
	cancel        func(opCancel) R
	settle        func(opSettle) R
	truncate      func(opTruncate) R
	purge         func(opPurge) R
	redrive       func(*opRedrive) R
	deleteDLQ     func(*opDeleteDLQ) R
	insertDLQ     func(*opInsertDLQ) R
	eventEmit     func(*opEventEmit) R
	eventTruncate func(opEventTruncate) R
}

// matchEventOp runs the handler in c matching the concrete eventOp variant.
func matchEventOp[R any](op eventOp, c eventOpCases[R]) R {
	m := &eventOpMatcher[R]{cases: c}
	op.acceptEvent(m)
	return m.out
}

type eventOpVisitor interface {
	emit(*opEmit)
	emitAsync(*opEmitAsync)
	cancel(opCancel)
	settle(opSettle)
	truncate(opTruncate)
	purge(opPurge)
	redrive(*opRedrive)
	deleteDLQ(*opDeleteDLQ)
	insertDLQ(*opInsertDLQ)
	eventEmit(*opEventEmit)
	eventTruncate(opEventTruncate)
}

type eventOpMatcher[R any] struct {
	cases eventOpCases[R]
	out   R
}

func (m *eventOpMatcher[R]) emit(op *opEmit)                  { m.out = m.cases.emit(op) }
func (m *eventOpMatcher[R]) emitAsync(op *opEmitAsync)        { m.out = m.cases.emitAsync(op) }
func (m *eventOpMatcher[R]) cancel(op opCancel)               { m.out = m.cases.cancel(op) }
func (m *eventOpMatcher[R]) settle(op opSettle)               { m.out = m.cases.settle(op) }
func (m *eventOpMatcher[R]) truncate(op opTruncate)           { m.out = m.cases.truncate(op) }
func (m *eventOpMatcher[R]) purge(op opPurge)                 { m.out = m.cases.purge(op) }
func (m *eventOpMatcher[R]) redrive(op *opRedrive)            { m.out = m.cases.redrive(op) }
func (m *eventOpMatcher[R]) deleteDLQ(op *opDeleteDLQ)        { m.out = m.cases.deleteDLQ(op) }
func (m *eventOpMatcher[R]) insertDLQ(op *opInsertDLQ)        { m.out = m.cases.insertDLQ(op) }
func (m *eventOpMatcher[R]) eventEmit(op *opEventEmit)        { m.out = m.cases.eventEmit(op) }
func (m *eventOpMatcher[R]) eventTruncate(op opEventTruncate) { m.out = m.cases.eventTruncate(op) }

func (op *opEmit) acceptEvent(v eventOpVisitor)         { v.emit(op) }
func (op *opEmitAsync) acceptEvent(v eventOpVisitor)    { v.emitAsync(op) }
func (op opCancel) acceptEvent(v eventOpVisitor)        { v.cancel(op) }
func (op opSettle) acceptEvent(v eventOpVisitor)        { v.settle(op) }
func (op opTruncate) acceptEvent(v eventOpVisitor)      { v.truncate(op) }
func (op opPurge) acceptEvent(v eventOpVisitor)         { v.purge(op) }
func (op *opRedrive) acceptEvent(v eventOpVisitor)      { v.redrive(op) }
func (op *opDeleteDLQ) acceptEvent(v eventOpVisitor)    { v.deleteDLQ(op) }
func (op *opInsertDLQ) acceptEvent(v eventOpVisitor)    { v.insertDLQ(op) }
func (op *opEventEmit) acceptEvent(v eventOpVisitor)    { v.eventEmit(op) }
func (op opEventTruncate) acceptEvent(v eventOpVisitor) { v.eventTruncate(op) }

// DrainOp is a read-only value projection of an uncommitted event operation
// used to check whether a tenant is drained before PURGE TENANT.
//
//sumtype:decl
type DrainOp interface {
	drainOp()
	acceptDrain(v drainOpVisitor)
}

// DrainPurge projects a PURGE TENANT [FORCE] operation.
type DrainPurge struct {
	Tenant tenant.Key
	Force  bool
}

// DrainTruncate projects a TRUNCATE STREAM or TRUNCATE QUEUE operation.
type DrainTruncate struct {
	Stream catalog.ObjectID
	Tenant tenant.Key
}

// DrainEmitAsync projects an EMIT ASYNC INTO operation with its sender tenant.
type DrainEmitAsync struct {
	Src keyspace.Tenant
}

// DrainEmit projects an EMIT or TRIGGER SCHEDULE operation with whether the
// event may still be scheduled at commit pre-evaluated against the transaction
// time.
type DrainEmit struct {
	Stream         catalog.ObjectID
	Tenant         keyspace.Tenant
	MayBeScheduled bool
}

// DrainInsertDLQ projects an INSERT INTO dead_letters() operation.
type DrainInsertDLQ struct {
	Consumer catalog.ObjectID
	Tenant   keyspace.Tenant
}

// DrainDeleteDLQ projects a DELETE FROM dead_letters() operation.
type DrainDeleteDLQ struct {
	Consumer catalog.ObjectID
	Tenant   keyspace.Tenant
	Count    uint64
}

// DrainRedrive projects a REDRIVE FROM dead_letters() operation.
type DrainRedrive struct {
	Consumer catalog.ObjectID
	Tenant   keyspace.Tenant
	Count    uint64
}

// DrainCancel projects a CANCEL operation.
type DrainCancel struct {
	Stream catalog.ObjectID
	Tenant keyspace.Tenant
}

// DrainSettle projects an ACK, NAK, DEFER, or TERM operation.
type DrainSettle struct {
	Consumer catalog.ObjectID
	Tenant   keyspace.Tenant
	Action   commitrequest.SettleAction
}

func (DrainPurge) drainOp()     {}
func (DrainTruncate) drainOp()  {}
func (DrainEmitAsync) drainOp() {}
func (DrainEmit) drainOp()      {}
func (DrainInsertDLQ) drainOp() {}
func (DrainDeleteDLQ) drainOp() {}
func (DrainRedrive) drainOp()   {}
func (DrainCancel) drainOp()    {}
func (DrainSettle) drainOp()    {}

// DrainOpCases holds one handler for each DrainOp variant.
//
//exhaustruct:enforce
type DrainOpCases[R any] struct {
	Purge     func(DrainPurge) R
	Truncate  func(DrainTruncate) R
	EmitAsync func(DrainEmitAsync) R
	Emit      func(DrainEmit) R
	InsertDLQ func(DrainInsertDLQ) R
	DeleteDLQ func(DrainDeleteDLQ) R
	Redrive   func(DrainRedrive) R
	Cancel    func(DrainCancel) R
	Settle    func(DrainSettle) R
}

// MatchDrainOp runs the handler in c matching the concrete DrainOp variant.
func MatchDrainOp[R any](op DrainOp, c DrainOpCases[R]) R {
	m := &drainMatcher[R]{cases: c}
	op.acceptDrain(m)
	return m.out
}

type drainOpVisitor interface {
	purge(DrainPurge)
	truncate(DrainTruncate)
	emitAsync(DrainEmitAsync)
	emit(DrainEmit)
	insertDLQ(DrainInsertDLQ)
	deleteDLQ(DrainDeleteDLQ)
	redrive(DrainRedrive)
	cancel(DrainCancel)
	settle(DrainSettle)
}

type drainMatcher[R any] struct {
	cases DrainOpCases[R]
	out   R
}

func (m *drainMatcher[R]) purge(op DrainPurge)         { m.out = m.cases.Purge(op) }
func (m *drainMatcher[R]) truncate(op DrainTruncate)   { m.out = m.cases.Truncate(op) }
func (m *drainMatcher[R]) emitAsync(op DrainEmitAsync) { m.out = m.cases.EmitAsync(op) }
func (m *drainMatcher[R]) emit(op DrainEmit)           { m.out = m.cases.Emit(op) }
func (m *drainMatcher[R]) insertDLQ(op DrainInsertDLQ) { m.out = m.cases.InsertDLQ(op) }
func (m *drainMatcher[R]) deleteDLQ(op DrainDeleteDLQ) { m.out = m.cases.DeleteDLQ(op) }
func (m *drainMatcher[R]) redrive(op DrainRedrive)     { m.out = m.cases.Redrive(op) }
func (m *drainMatcher[R]) cancel(op DrainCancel)       { m.out = m.cases.Cancel(op) }
func (m *drainMatcher[R]) settle(op DrainSettle)       { m.out = m.cases.Settle(op) }

func (op DrainPurge) acceptDrain(v drainOpVisitor)     { v.purge(op) }
func (op DrainTruncate) acceptDrain(v drainOpVisitor)  { v.truncate(op) }
func (op DrainEmitAsync) acceptDrain(v drainOpVisitor) { v.emitAsync(op) }
func (op DrainEmit) acceptDrain(v drainOpVisitor)      { v.emit(op) }
func (op DrainInsertDLQ) acceptDrain(v drainOpVisitor) { v.insertDLQ(op) }
func (op DrainDeleteDLQ) acceptDrain(v drainOpVisitor) { v.deleteDLQ(op) }
func (op DrainRedrive) acceptDrain(v drainOpVisitor)   { v.redrive(op) }
func (op DrainCancel) acceptDrain(v drainOpVisitor)    { v.cancel(op) }
func (op DrainSettle) acceptDrain(v drainOpVisitor)    { v.settle(op) }

// UncommittedDrainOps returns read-only DrainOp projections of the
// uncommitted event operations of t in statement order.
func (t *Tx) UncommittedDrainOps() []DrainOp {
	if len(t.events.ops) == 0 {
		return nil
	}
	cases := eventOpCases[DrainOp]{
		emit: func(op *opEmit) DrainOp {
			return DrainEmit{
				Stream:         op.stream,
				Tenant:         eventTenant(eventTenantOpt(op.event)),
				MayBeScheduled: t.mayBeScheduled(op.schedule),
			}
		},
		emitAsync: func(op *opEmitAsync) DrainOp {
			return DrainEmitAsync{Src: op.src}
		},
		cancel: func(op opCancel) DrainOp {
			return DrainCancel{Stream: catalog.ObjectID(op.cancel.Stream), Tenant: op.cancel.Tenant}
		},
		settle: func(op opSettle) DrainOp {
			return DrainSettle{Consumer: catalog.ObjectID(op.settle.Consumer), Tenant: op.settle.Tenant, Action: op.settle.Action}
		},
		truncate: func(op opTruncate) DrainOp {
			return DrainTruncate{Stream: op.stream, Tenant: op.tenant}
		},
		purge: func(op opPurge) DrainOp {
			return DrainPurge{Tenant: op.tenant, Force: op.force}
		},
		redrive: func(op *opRedrive) DrainOp {
			return DrainRedrive{
				Consumer: catalog.ObjectID(op.redrive.Consumer),
				Tenant:   op.redrive.Tenant,
				Count:    uint64(len(op.redrive.Items)),
			}
		},
		deleteDLQ: func(op *opDeleteDLQ) DrainOp {
			return DrainDeleteDLQ{
				Consumer: catalog.ObjectID(op.deleteDLQ.Consumer),
				Tenant:   op.deleteDLQ.Tenant,
				Count:    uint64(len(op.deleteDLQ.Items)),
			}
		},
		insertDLQ: func(op *opInsertDLQ) DrainOp {
			e := op.insertDLQ.Event
			return DrainInsertDLQ{
				Consumer: catalog.ObjectID(op.insertDLQ.Consumer),
				Tenant:   eventTenant(eventTenantOpt(e)),
			}
		},
		eventEmit:     func(*opEventEmit) DrainOp { return nil },
		eventTruncate: func(opEventTruncate) DrainOp { return nil },
	}
	out := make([]DrainOp, 0, len(t.events.ops))
	for _, op := range t.events.ops {
		if d := matchEventOp(op, cases); d != nil {
			out = append(out, d)
		}
	}
	return out
}

// streamNames is what the EMITs and the CANCELs of a transaction did to the
// names of the scheduled events. Each map is bounded by the writes of the
// transaction, which count each event and each CANCEL.
type streamNames struct {
	// named maps the key of the name of each event that an EMIT of the
	// transaction gave a name to the event.
	named map[string]namedEvent
	// canceled holds the key by ID of each event that a CANCEL of the
	// transaction names.
	canceled map[string]struct{}
}

// namedEvent is an event with a name that an EMIT of a transaction emits:
// the key of the event by its ID, and its receipt.
type namedEvent struct {
	idKey   string
	receipt streamkey.Receipt
}

// Emitted is what Emit did with an event.
type Emitted struct {
	// Ignored is true when the name of the event conflicts, and its
	// schedule ignores the conflict: the transaction does not emit the
	// event.
	Ignored bool
	// Index is the index of the event among the events of the transaction,
	// from 0, when the transaction emits it.
	Index int
	// Receipt is the receipt of the event when its schedule is not the zero
	// Schedule, and empty otherwise.
	Receipt string
}

// Emit adds the event e to the Stream or the Queue id, of the kind kind, whose
// name with its namespace is name, at the commit of t, to become visible as sch
// says. The Adjudicator gives the event its sequence number and its times then.
// size is the size of the event that the writes of t count: when they would
// grow over their limit, t fails with TX_TOO_LARGE, and Emit returns it.
//
// When e has a name that a scheduled event of its tenant in the Stream has,
// as t sees it, Emit fails with NAMED_EVENT_EXISTS, or, when sch ignores the
// conflict, returns Ignored and adds nothing. The check records the read of
// the key of the name through an eventNameRead of the Stream. The event
// holds its name for the later EMITs of t when sch can leave it scheduled at
// the commit.
func (t *Tx) Emit(id catalog.ObjectID, kind catalog.ObjectKind, name string, nameIdent dberr.Ident, e logentry.StreamEvent, sch commitrequest.Schedule, size int) (Emitted, error) {
	tn := eventTenant(eventTenantOpt(e))
	var nameKey, idKey []byte
	if e.HasName {
		var err error
		if nameKey, err = streamkey.StreamSchedByNameKey(id, tn, e.Name.Raw()); err != nil {
			return Emitted{}, err
		}
		if idKey, err = streamkey.StreamSchedByIDKey(id, tn, e.EventID); err != nil {
			return Emitted{}, err
		}
		_, _, taken, err := t.namedEvent(id, tn, nameKey, eventNameOf(kind, name, nameIdent))
		switch {
		case err != nil:
			return Emitted{}, err
		case taken && sch.NameConflict == commitrequest.NameConflictIgnore:
			return Emitted{Ignored: true}, nil
		case taken:
			fields := []dberr.FieldValue{dberr.FieldIdent(reasons.MetadataObjectName, nameIdent)}
			if fv, ok := catalog.ObjectTypeField(kind.ObjectType()); ok {
				fields = append(fields, fv)
			}
			return Emitted{}, dberr.NewMsg(reasons.NamedEventExists, dberr.Sprintf("the tenant of the event has a scheduled event with the same name in the %s %s, so the event is not emitted; ignore the conflict to emit no event then", dberr.IdentOf(kind), nameIdent), fields...)
		}
	}
	var receipt string
	rc := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: id, EventID: e.EventID, Token: streamkey.NewReceiptToken(sch.Token), Tenant: tn}
	if sch.Kind != commitrequest.ScheduleNone {
		var err error
		if receipt, err = streamkey.EncodeReceipt(rc); err != nil {
			return Emitted{}, err
		}
	}
	if err := t.events.chargeEmit(t.acct, size); err != nil {
		return Emitted{}, err
	}
	t.events.ops = append(t.events.ops, &opEmit{stream: id, name: name, nameIdent: nameIdent, objectKind: kind, event: e, schedule: sch})
	if e.HasName && t.mayBeScheduled(sch) {
		if t.events.names.named == nil {
			t.events.names.named = map[string]namedEvent{}
		}
		t.sp.beforeNamed(&t.events, string(nameKey))
		t.events.names.named[string(nameKey)] = namedEvent{idKey: string(idKey), receipt: rc}
	}
	return Emitted{Index: t.events.emits - 1, Receipt: receipt}, nil
}

// Trigger adds the tick e to the Schedule id, whose name with its namespace
// is name, at the commit of t, as Emit adds an event that becomes visible
// at the commit. atCommit says that the scheduled time of the tick is the
// commit time, which the Adjudicator sets. size is the size of the tick
// that the writes of t count, as for Emit. The tick reads nothing, so it
// conflicts with nothing: the Adjudicator checks max_bytes at the commit.
func (t *Tx) Trigger(id catalog.ObjectID, name string, nameIdent dberr.Ident, e logentry.StreamEvent, atCommit bool, size int) (Emitted, error) {
	if !e.HasTick {
		return Emitted{}, fmt.Errorf("a TRIGGER SCHEDULE of the schedule %d adds an event that is no tick", id)
	}
	if err := t.events.chargeEmit(t.acct, size); err != nil {
		return Emitted{}, err
	}
	t.events.ops = append(t.events.ops, &opEmit{stream: id, name: name, nameIdent: nameIdent, objectKind: catalog.KindSchedule, event: e, tickAtCommit: atCommit})
	return Emitted{Index: t.events.emits - 1}, nil
}

// mayBeScheduled reports whether an event with the schedule sch can still be
// scheduled at the commit of t: whether its visible_at can be after the
// commit time. The commit time is not before the transaction time.
func (t *Tx) mayBeScheduled(sch commitrequest.Schedule) bool {
	switch sch.Kind {
	case commitrequest.ScheduleAt:
		return sch.AtMicros > ids.EpochMicrosOf(t.Time())
	case commitrequest.ScheduleAfter:
		return sch.AfterMicros > 0
	case commitrequest.ScheduleNone:
	}
	return false
}

// namedEvent returns the scheduled event of the tenant tn of the Stream id
// with the name whose key is key. own is true when t emitted the event;
// otherwise the receipt of ev has no token. found is false when no such event
// is scheduled, as t sees it.
func (t *Tx) namedEvent(id catalog.ObjectID, tn keyspace.Tenant, key []byte, src catalog.ReadSource) (ev namedEvent, own, found bool, err error) {
	if ev, ok := t.events.names.named[string(key)]; ok {
		if _, gone := t.events.names.canceled[ev.idKey]; !gone {
			return ev, true, true, nil
		}
	}
	value, found, err := t.Get(src, key)
	if err != nil || !found {
		return namedEvent{}, false, false, err
	}
	eventID, err := streamkey.DecodeStreamEventIDValue(value)
	if err != nil {
		return namedEvent{}, false, false, err
	}
	idKey, err := streamkey.StreamSchedByIDKey(id, tn, eventID)
	if err != nil {
		return namedEvent{}, false, false, err
	}
	if _, gone := t.events.names.canceled[string(idKey)]; gone {
		return namedEvent{}, false, false, nil
	}
	ev = namedEvent{idKey: string(idKey), receipt: streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: id, EventID: eventID, Tenant: tn}}
	return ev, false, true, nil
}

// Emits returns the number of the events that t emitted.
func (t *Tx) Emits() int { return t.events.emits }

// Cancel deletes the scheduled event that the receipt r names at the commit
// of t: the event of the Stream r.ObjectID with the ID and the tenant of r.
// The Adjudicator checks then that the event is still scheduled, and that r
// is its receipt: t reads nothing. The statement names r with NameReceipt
// first. A CANCEL counts in the writes of t the most that the entry of the
// commit writes for it, as commitrequest.StreamCancel.MaxWrites says.
func (t *Tx) Cancel(r streamkey.Receipt, target commitrequest.ReceiptTarget) error {
	if err := target.Check(); err != nil {
		return dberr.Internal(err)
	}
	idKey, err := streamkey.StreamSchedByIDKey(r.ObjectID, r.Tenant, r.EventID)
	if err != nil {
		return err
	}
	op := commitrequest.StreamCancel{Stream: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, Token: r.Token.Raw(), Target: target}
	size, err := op.MaxWrites()
	if err != nil {
		return err
	}
	if err := t.writeStreamOp(size); err != nil {
		return err
	}
	if t.events.names.canceled == nil {
		t.events.names.canceled = map[string]struct{}{}
	}
	t.sp.recordAddedCanceled(t.events.names.canceled, string(idKey))
	t.events.names.canceled[string(idKey)] = struct{}{}
	t.events.ops = append(t.events.ops, opCancel{cancel: op})
	return nil
}

// CancelNamed deletes at the commit of t the scheduled event of the tenant
// tn of the Stream or the Queue id, of the kind kind, whose name with its
// namespace is stream, with the name name, as Cancel does with its
// receipt,
// and reports whether such an event is scheduled, as t sees it: an event
// that an EMIT of t gave the name, or else the event with the name at the
// snapshot. It finds no event that a CANCEL of t names. For an event at the
// snapshot, it reads the key of the name and the key of the event by its
// ID, which holds the token of the receipt, so a commit after the snapshot
// that adds, cancels, extends, or makes visible an event with the name is a
// conflict of t. Both reads are the read of the event name of the Stream,
// as for an EMIT.
func (t *Tx) CancelNamed(id catalog.ObjectID, kind catalog.ObjectKind, stream string, streamIdent dberr.Ident, tn keyspace.Tenant, name string) (bool, error) {
	rk, ok := kind.ReceiptKind()
	if !ok {
		return false, dberr.Internal(fmt.Errorf("cancel target has non-receipt object kind %s", kind))
	}
	target, err := commitrequest.NewReceiptTarget(rk, streamIdent)
	if err != nil {
		return false, dberr.Internal(err)
	}
	key, err := streamkey.StreamSchedByNameKey(id, tn, name)
	if err != nil {
		return false, err
	}
	src := eventNameOf(kind, stream, streamIdent)
	ev, own, found, err := t.namedEvent(id, tn, key, src)
	if err != nil || !found {
		return false, err
	}
	if !own {
		value, found, err := t.Get(src, []byte(ev.idKey))
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("stream %d has a key of a scheduled event by name and no key of the event by its ID", id)
		}
		sched, err := streamkey.DecodeStreamScheduled(value)
		if err != nil {
			return false, err
		}
		ev.receipt.Token = streamkey.NewReceiptToken(sched.Token)
	}
	if err := t.NameReceipt(ev.receipt); err != nil {
		return false, err
	}
	return true, t.Cancel(ev.receipt, target)
}

// KeyTypeEventName is the kind of the key of the read of the name of a
// scheduled event, which an EMIT with a name and a CANCEL by name make.
// EXPLAIN shows no row for the read: a conflict names it by the Stream and
// this kind alone.
const KeyTypeEventName = "EVENT_NAME"

// eventNameRead is the source of the reads of the keys of the names of the
// scheduled events of the Stream or the Queue, of the kind kind, with the
// namespace schema and the name object.
type eventNameRead struct {
	kind           catalog.ObjectKind
	schema, object string
	nameIdent      dberr.Ident
}

// eventNameOf returns the source of the reads of the event names of the
// Stream or the Queue, of the kind kind, whose name with its namespace is
// name.
func eventNameOf(kind catalog.ObjectKind, name string, nameIdent dberr.Ident) eventNameRead {
	i := strings.LastIndexByte(name, '.')
	return eventNameRead{kind: kind, schema: name[:max(i, 0)], object: name[i+1:], nameIdent: nameIdent}
}

func (r eventNameRead) ReadName() catalog.ReadName {
	return catalog.ReadName{ObjectType: r.kind.ObjectType(), Schema: r.schema, Object: r.object, FullIdent: r.nameIdent, KeyType: KeyTypeEventName}
}

// eventTenantOpt returns the tenant carried by e when e.HasTenant is true.
func eventTenantOpt(e logentry.StreamEvent) opt.Val[keyspace.Tenant] {
	if !e.HasTenant {
		return opt.None[keyspace.Tenant]()
	}
	return opt.Some(keyspace.ForTenant(e.TenantTypeID, e.Tenant))
}

// eventTenant returns the tenant of kt, or NoTenant when kt is missing.
func eventTenant(kt opt.Val[keyspace.Tenant]) keyspace.Tenant {
	t, _ := kt.Get()
	return t
}

// KeyTenant returns the tenant of tn, or NoTenant for the zero Key.
func KeyTenant(tn tenant.Key) keyspace.Tenant {
	if id, has := tn.Get(); has {
		return eventTenant(opt.Some(keyspace.ForTenant(tn.TypeID(), id)))
	}
	return keyspace.NoTenant()
}

// TruncateStream deletes the events of the tenant tn of the Stream id at the
// commit of t, or its events with no tenant when tn is the zero Key.
func (t *Tx) TruncateStream(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key) {
	truncateEvents(t, id, name, nameIdent, tn, catalog.KindStream)
}

// TruncateQueue deletes the events of the tenant tn of the Queue id at the
// commit of t, or its events with no tenant when tn is the zero Key, as
// TruncateStream does for a Stream: the events of a Queue are on the shards
// as the events of a Stream are.
func (t *Tx) TruncateQueue(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key) {
	truncateEvents(t, id, name, nameIdent, tn, catalog.KindQueue)
}

// truncateEvents deletes the events of the tenant tn of the Stream or the
// Queue id, of the kind kind, at the commit of t.
func truncateEvents(t *Tx, id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key, kind catalog.ObjectKind) {
	t.events.ops = append(t.events.ops, opTruncate{stream: id, name: name, nameIdent: nameIdent, tenant: tn, objectKind: kind})
	if t.events.dlq.truncated == nil {
		t.events.dlq.truncated = map[streamTenant]struct{}{}
	}
	t.sp.recordAddedDLQTrunc(t.events.dlq.truncated, streamTenant{stream: id, tenant: KeyTenant(tn)})
	t.events.dlq.truncated[streamTenant{stream: id, tenant: KeyTenant(tn)}] = struct{}{}
}

// PurgeStreams deletes the events of the tenant tn, and every key of each
// Stream or Queue that holds the tenant, in each Stream and each Queue of
// its tenant type in the catalog of the commit of t, and the state of EMIT
// ASYNC INTO of the tenant: its outbox, and the records of the events that
// it received. Without force, the commit fails with TENANT_NOT_DRAINED when
// the tenant has events that are not finished in the state of the commit
// after the operations of t before the PURGE TENANT.
func (t *Tx) PurgeStreams(tn tenant.Key, force bool) {
	t.events.ops = append(t.events.ops, opPurge{tenant: tn, force: force})
	if t.events.dlq.purged == nil {
		t.events.dlq.purged = map[keyspace.Tenant]struct{}{}
	}
	t.sp.recordAddedDLQPurged(t.events.dlq.purged, KeyTenant(tn))
	t.events.dlq.purged[KeyTenant(tn)] = struct{}{}
}

// EmitEvent appends e to EVENT log id at commit without carrying legacy
// delivery _caused_by IDs. size counts toward transaction writes without
// quadratic caused_by wire charges.
func (t *Tx) EmitEvent(id catalog.ObjectID, name string, nameIdent dberr.Ident, e logentry.StreamEvent, size int) (Emitted, error) {
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return Emitted{}, err
	}
	t.events.bytes += int64(size)
	t.events.emits++
	t.events.ops = append(t.events.ops, &opEventEmit{eventID: id, name: name, nameIdent: nameIdent, event: e})
	return Emitted{Index: t.events.emits - 1}, nil
}

// TruncateEvent stages deletion of tenant tn's events (or NoTenant) from
// EVENT log id at commit while preserving sequence monotonicity.
func (t *Tx) TruncateEvent(id catalog.ObjectID, name string, nameIdent dberr.Ident, tn tenant.Key) {
	t.events.ops = append(t.events.ops, opEventTruncate{eventID: id, name: name, nameIdent: nameIdent, tenant: tn})
}

// UseEvent records that a statement of t used the definition of EVENT log id.
func (t *Tx) UseEvent(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectEvent, Schema: schema, Object: object, FullIdent: nameIdent})
}

// UseEventColumns records the columns read, written, defaulted, and generated
// on EVENT log ref so concurrent incompatible ALTER EVENT aborts cleanly.
func (t *Tx) UseEventColumns(ref catalog.EventRef, schema, object string, objectIdent dberr.Ident, use ColumnUse) {
	useColumns(t, ref.ID, ref.Def.Columns, schema+"."+object, objectIdent, use)
}

// UseStream records that a statement of t used the definition of the Stream
// id, whose namespace has the name schema, and which has the name object, as
// UseTable does for a table. The conflict names the Stream.
func (t *Tx) UseStream(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: schema, Object: object, FullIdent: nameIdent})
}

// UseQueue records that a statement of t used the definition of the Queue
// id, as UseStream does for a Stream. The conflict names the Queue.
func (t *Tx) UseQueue(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectQueue, Schema: schema, Object: object, FullIdent: nameIdent})
}

// UseSchedule records that a statement of t used the definition of the
// Schedule id, as UseStream does for a Stream. The conflict names the
// Schedule.
func (t *Tx) UseSchedule(id catalog.ObjectID, schema, object string, nameIdent dberr.Ident) {
	useObject(t, id, catalog.ReadName{ObjectType: catalog.ObjectSchedule, Schema: schema, Object: object, FullIdent: nameIdent})
}

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, at the snapshot of t. The
// writes of t hold no event, so the event is the one at the snapshot. It
// fails at once when t failed before.
func (t *Tx) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	s, err := t.snaps.Live()
	if err != nil {
		return nil, err
	}
	id, _, _, err := streamkey.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	return s.StreamEvent(logentry.StreamID(id), pos)
}

// StreamEventAt returns the bytes of the event at the position pos of the
// Stream streamID at the snapshot of t. A transaction reads one shard, so
// key, a key of the shard that names the tenant of the event, does not
// choose the shard. It fails at once when t failed before.
func (t *Tx) StreamEventAt(streamID logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	s, err := t.snaps.Live()
	if err != nil {
		return nil, err
	}
	return s.StreamEvent(streamID, pos)
}

// CompleteEmits registers commit-time event completion for t when the commit
// request emits events. complete must be non-nil; it receives the
// commit-assigned event results and derived caused_by IDs before the Journal
// append. When t also carries an idempotency record and emits events, response
// must be non-nil and computes the post-completion record suffix. Request
// rejects a nil complete callback, or a nil response callback on a keyed
// emitting request.
func (t *Tx) CompleteEmits(complete func(context.Context, commitrequest.AssignedEmits, [][16]byte) error, response func() ([]byte, error)) {
	t.events.complete = opt.Some(emitCompletionHook{complete: complete, response: response})
}

// buildStreamOps returns the operations of t on the Streams, built in the
// catalog c of the state view, and the transaction's derived caused_by IDs.
// b is nil for the request that Request gives, whose catalog built the events
// of t: each EMIT keeps the definition of its Stream or Queue in c, and so
// does each INSERT INTO dead_letters(). BuildAgain gives b, which builds each
// event again whose Stream or Queue has another definition in c, as eventAgain
// says.
func (t *Tx) buildStreamOps(view State, c catalog.Reader, version logentry.LSN, b Builder) ([]commitrequest.StreamOp, []commitrequest.DomainOp, []commitrequest.DomainKind, [][16]byte, error) {
	if len(t.events.ops) == 0 {
		return nil, nil, nil, nil, nil
	}
	ops := make([]commitrequest.StreamOp, 0, len(t.events.ops))
	var domainOps []commitrequest.DomainOp
	var order []commitrequest.DomainKind
	var legacyEmit, domainEmit bool
	causedBy := t.events.caused.derive(t.events.ops)
	limits := map[catalog.ObjectID]eventDef{}
	evDefs := map[catalog.ObjectID]eventLogDef{}
	var all catalogObjects
	listed := false
	cases := eventOpCases[error]{
		emit: func(op *opEmit) error {
			l, err := t.eventDefAt(op.stream, op.name, op.nameIdent, op.objectKind, &op.def, &op.event, limits, c, op.objectKind, b)
			if err != nil {
				return err
			}
			sch := op.schedule
			if op.event.HasName && sch.NameConflict == commitrequest.NameConflictIgnore {
				sch.NameConflict = commitrequest.NameConflictInvariant
			}
			ops = append(ops, commitrequest.StreamEmit{Stream: logentry.StreamID(op.stream), Name: op.nameIdent, Limits: l.limits, Event: withCausedBy(op.event, causedBy), Schedule: sch, TickAtCommit: op.tickAtCommit})
			order = append(order, commitrequest.DomainLegacyStream)
			legacyEmit = true
			return nil
		},
		emitAsync: func(op *opEmitAsync) error {
			if _, err := t.eventDefAt(op.stream, op.name, op.nameIdent, op.objectKind, &op.def, &op.event, limits, c, op.objectKind, b); err != nil {
				return err
			}
			ops = append(ops, withOutboxCausedBy(outboxEmit(op, version), causedBy))
			order = append(order, commitrequest.DomainLegacyStream)
			legacyEmit = true
			return nil
		},
		cancel: func(op opCancel) error {
			ops = append(ops, op.cancel)
			return nil
		},
		settle: func(op opSettle) error {
			ops = append(ops, op.settle)
			return nil
		},
		truncate: func(op opTruncate) error {
			if err := objectExists(c, op.stream, op.objectKind, op.nameIdent); err != nil {
				return err
			}
			ops = append(ops, commitrequest.StreamTruncate{Stream: op.stream, Tenant: KeyTenant(op.tenant)})
			return nil
		},
		purge: func(op opPurge) error {
			if !listed {
				var err error
				if all, err = objects(view, c); err != nil {
					return err
				}
				listed = true
			}
			id, _ := op.tenant.Get()
			typeID := op.tenant.TypeID()
			ops = append(ops, commitrequest.TenantPurge{TenantTypeID: typeID, Tenant: id, RequireDrained: !op.force})
			for _, ev := range all.tenantEvents(typeID) {
				ops = append(ops, commitrequest.StreamPurgeTenant{Stream: ev, TenantTypeID: typeID, Tenant: id})
			}
			for _, ev := range all.tenantEventLogs(typeID) {
				domainOps = append(domainOps, commitrequest.EventPurgeTenant{Event: ids.ObjectID(ev), TenantTypeID: typeID, Tenant: id})
			}
			return nil
		},
		redrive: func(op *opRedrive) error {
			if err := objectExists(c, catalog.ObjectID(op.redrive.Consumer), op.objectKind, op.nameIdent); err != nil {
				return err
			}
			ops = append(ops, op.redrive)
			return nil
		},
		deleteDLQ: func(op *opDeleteDLQ) error {
			if err := objectExists(c, catalog.ObjectID(op.deleteDLQ.Consumer), op.objectKind, op.nameIdent); err != nil {
				return err
			}
			ops = append(ops, op.deleteDLQ)
			return nil
		},
		insertDLQ: func(op *opInsertDLQ) error {
			if err := objectExists(c, catalog.ObjectID(op.insertDLQ.Consumer), op.objectKind, op.nameIdent); err != nil {
				return err
			}
			eventsKind := catalog.KindStream
			if op.objectKind == catalog.KindQueue {
				eventsKind = catalog.KindQueue
			}
			if _, err := t.eventDefAt(op.stream, op.name, op.nameIdent, op.objectKind, &op.def, &op.insertDLQ.Event, limits, c, eventsKind, b); err != nil {
				return err
			}
			ops = append(ops, withDLQCausedBy(op.insertDLQ, causedBy))
			order = append(order, commitrequest.DomainLegacyStream)
			legacyEmit = true
			return nil
		},
		eventEmit: func(op *opEventEmit) error {
			l, err := t.eventLogDefAt(op.eventID, op.name, op.nameIdent, &op.def, &op.event, evDefs, c, b)
			if err != nil {
				return err
			}
			domainOps = append(domainOps, commitrequest.EventEmit{
				Event:   ids.ObjectID(op.eventID),
				Name:    op.nameIdent,
				Limits:  l.limits,
				Payload: op.event,
			})
			order = append(order, commitrequest.DomainEvent)
			domainEmit = true
			return nil
		},
		eventTruncate: func(op opEventTruncate) error {
			if err := objectExists(c, op.eventID, catalog.KindEvent, op.nameIdent); err != nil {
				return err
			}
			domainOps = append(domainOps, commitrequest.EventTruncate{
				Event:  ids.ObjectID(op.eventID),
				Tenant: KeyTenant(op.tenant),
			})
			return nil
		},
	}
	for _, op := range t.events.ops {
		if err := matchEventOp(op, cases); err != nil {
			return nil, nil, nil, nil, err
		}
	}
	if !legacyEmit || !domainEmit {
		order = nil
	}
	return ops, domainOps, order, causedBy, nil
}

type eventLogDef struct {
	def    *catalog.Event
	schema *catalog.EventSchema
	limits commitrequest.EventLimits
	same   map[catalog.Descriptor]bool
}

func eventLogSchemaOf(ev *catalog.Event) *catalog.EventSchema {
	cs := catalog.ColumnSchema{
		Columns:         ev.Columns,
		MaxColumnID:     ev.MaxColumnID,
		MaxConstraintID: ev.MaxConstraintID,
		Checks:          ev.Checks,
	}
	if spec, ok := ev.TenantKey.Get(); ok {
		cs.TenantColumn = spec.Column
		cs.TenantType = spec.Type
	}
	return &catalog.EventSchema{ColumnSchema: cs}
}

func (t *Tx) eventLogDefAt(id catalog.ObjectID, name string, nameIdent dberr.Ident, def *catalog.Descriptor, ev *logentry.StreamEvent, cache map[catalog.ObjectID]eventLogDef, c catalog.Reader, b Builder) (eventLogDef, error) {
	l, ok := cache[id]
	if !ok {
		d, found, err := c.Descriptor(id)
		if err != nil {
			return eventLogDef{}, err
		}
		ed, isEvent := d.(*catalog.Event)
		if !found || !isEvent {
			return eventLogDef{}, catalog.NotFoundKind(catalog.KindEvent, nameIdent)
		}
		l = eventLogDef{
			def:    ed,
			schema: eventLogSchemaOf(ed),
			limits: commitrequest.EventLimits{MaxAge: ed.MaxAge, MaxSize: ed.MaxSize, MaxSizePerTenant: ed.MaxSizePerTenant},
			same:   map[catalog.Descriptor]bool{},
		}
		cache[id] = l
	}
	switch {
	case b != nil:
		if err := t.eventLogAgain(id, name, nameIdent, def, ev, l, b); err != nil {
			return eventLogDef{}, err
		}
	case *def == nil:
		*def = l.def
	}
	return l, nil
}

func (t *Tx) eventLogAgain(id catalog.ObjectID, name string, nameIdent dberr.Ident, def *catalog.Descriptor, ev *logentry.StreamEvent, d eventLogDef, b Builder) error {
	if *def == nil {
		return fmt.Errorf("build the event of the event %s again: the request of the transaction gave no definition that built it", name)
	}
	same, known := d.same[*def]
	if !known {
		var err error
		if same, err = sameDefinition(*def, d.def); err != nil {
			return err
		}
		d.same[*def] = same
	}
	if same {
		return nil
	}
	oldEv, ok := (*def).(*catalog.Event)
	if !ok {
		return fmt.Errorf("build the event of the event %s again: the definition that built it has the type %T", name, *def)
	}
	e, err := b.Event(eventLogSchemaOf(oldEv), catalog.StreamRef{Kind: catalog.KindEvent, ID: id, Events: d.schema, Name: name, NameIdent: nameIdent}, *ev)
	if errors.Is(err, ErrNewRule) {
		return DefinitionChanged{Read: t.definitionRead(id, t.firstUse(id))}
	}
	if err != nil {
		return err
	}
	switch grown := e.Payload.Len() - ev.Payload.Len(); {
	case grown > 0:
		if err := t.acct.WriteOfSize(nil, grown); err != nil {
			return err
		}
	case grown < 0:
		t.acct.UnwriteOfSize(nil, -grown)
	}
	t.events.bytes += int64(e.Payload.Len() - ev.Payload.Len())
	*ev, *def = e, d.def
	return nil
}

// eventDef is the definition of a Stream or a Queue, with the limits of its
// events. same holds whether each definition that built events of the
// object is def, as eventAgain finds it.
type eventDef struct {
	def    catalog.Descriptor
	events *catalog.EventSchema
	limits commitrequest.StreamLimits
	same   map[catalog.Descriptor]bool
}

// eventLimits returns the definition of the Stream, the Queue, or the
// Schedule id, of the kind kind, whose name with its namespace is name, in
// the catalog c, with the limits of its events as the Adjudicator takes them.
// An object that a statement of the transaction used and that c does not
// have was dropped after the snapshot: the drop wrote the definition, which
// the transaction read, so the commit conflicts before it builds the
// operations again. It fails with OBJECT_NOT_FOUND when c has no such
// object.
func eventLimits(c catalog.Reader, id catalog.ObjectID, kind catalog.ObjectKind, nameIdent dberr.Ident) (eventDef, error) {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return eventDef{}, err
	}
	if !found || d.Object().Kind != kind {
		return eventDef{}, catalog.NotFoundKind(kind, nameIdent)
	}
	type limited struct {
		events *catalog.EventSchema
		limits commitrequest.StreamLimits
	}
	none := func() limited { return limited{} }
	l := catalog.MatchDescriptor(d, catalog.DescriptorCases[limited]{
		Namespace:   func(*catalog.Namespace) limited { return none() },
		NominalType: func(*catalog.NominalType) limited { return none() },
		Table:       func(*catalog.Table) limited { return none() },
		Stream:      func(s *catalog.Stream) limited { return limited{&s.Schema, adjudicatorLimits(s.Limits())} },
		Queue:       func(q *catalog.Queue) limited { return limited{&q.Schema, adjudicatorLimits(q.Limits())} },
		Consumer:    func(*catalog.Consumer) limited { return none() },
		Schedule:    func(s *catalog.Schedule) limited { return limited{s.Events(), adjudicatorLimits(s.Limits())} },
		Event:       func(*catalog.Event) limited { return none() },
	})
	if l.events == nil {
		return eventDef{}, catalog.NotFoundKind(kind, nameIdent)
	}
	return eventDef{def: d, events: l.events, limits: l.limits, same: map[catalog.Descriptor]bool{}}, nil
}

// eventDefAt returns the definition in the catalog c of the Stream or the
// Queue of the events of an EMIT, EMIT ASYNC INTO, or INSERT INTO
// dead_letters(), of the kind kind, and keeps it in limits for the later
// operations on the object. With b, it builds ev again with that definition,
// as eventAgain says. Without b, the request that Request gives built ev with
// c, and def keeps that definition when it has none.
func (t *Tx) eventDefAt(stream catalog.ObjectID, name string, nameIdent dberr.Ident, objectKind catalog.ObjectKind, def *catalog.Descriptor, ev *logentry.StreamEvent, limits map[catalog.ObjectID]eventDef, c catalog.Reader, kind catalog.ObjectKind, b Builder) (eventDef, error) {
	l, ok := limits[stream]
	if !ok {
		var err error
		if l, err = eventLimits(c, stream, kind, nameIdent); err != nil {
			return eventDef{}, err
		}
		limits[stream] = l
	}
	switch {
	case b != nil:
		if err := t.eventAgain(stream, name, nameIdent, objectKind, def, ev, l, b); err != nil {
			return eventDef{}, err
		}
	case *def == nil:
		*def = l.def
	}
	return l, nil
}

// eventAgain builds ev again through b with the definition d of its Stream or
// Queue in the catalog of the commit, when the definition that built the
// event is another, and keeps the event in ev and d in def: a later commit
// builds the event again from them. The writes of t count the new size of
// the event. It fails with DefinitionChanged when b finds a new rule on the
// event, and fails when the event does not build, or the writes grow over
// their limit: t then must not commit.
func (t *Tx) eventAgain(stream catalog.ObjectID, name string, nameIdent dberr.Ident, objectKind catalog.ObjectKind, def *catalog.Descriptor, ev *logentry.StreamEvent, d eventDef, b Builder) error {
	if *def == nil {
		return fmt.Errorf("build the event of the %s %s again: the request of the transaction gave no definition that built it", objectKind, name)
	}
	if _, ok := d.def.(*catalog.Schedule); ok {
		// A tick has no column, so a change of the Schedule builds it the
		// same.
		*def = d.def
		return nil
	}
	same, known := d.same[*def]
	if !known {
		var err error
		if same, err = sameDefinition(*def, d.def); err != nil {
			return err
		}
		d.same[*def] = same
	}
	if same {
		return nil
	}
	old, ok := catalog.EventsOf(*def)
	if !ok {
		return fmt.Errorf("build the event of the %s %s again: the definition that built it has the type %T", objectKind, name, *def)
	}
	e, err := b.Event(old, catalog.StreamRef{Kind: objectKind, ID: stream, Events: d.events, Name: name, NameIdent: nameIdent}, *ev)
	if errors.Is(err, ErrNewRule) {
		return DefinitionChanged{Read: t.definitionRead(stream, t.firstUse(stream))}
	}
	if err != nil {
		return err
	}
	switch grown := e.Payload.Len() - ev.Payload.Len(); {
	case grown > 0:
		if err := t.acct.WriteOfSize(nil, grown); err != nil {
			return err
		}
	case grown < 0:
		t.acct.UnwriteOfSize(nil, -grown)
	}
	t.events.bytes += int64(e.Payload.Len() - ev.Payload.Len())
	*ev, *def = e, d.def
	return nil
}

// objectExists checks that the catalog c has the object id of the kind
// kind, whose name with its namespace is name: a Stream, a Queue, a
// Schedule, or a Consumer that an operation of the transaction writes. It
// fails with OBJECT_NOT_FOUND when c has no such object.
func objectExists(c catalog.Reader, id catalog.ObjectID, kind catalog.ObjectKind, nameIdent dberr.Ident) error {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return err
	}
	if !found || d.Object().Kind != kind {
		return catalog.NotFoundKind(kind, nameIdent)
	}
	return nil
}

// adjudicatorLimits returns the limits l of the catalog as the Adjudicator
// takes them.
func adjudicatorLimits(l catalog.Limits) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{
		MaxAge: l.MaxAge, MaxSize: l.MaxSize, MaxSizePerTenant: l.MaxSizePerTenant,
		DropOldest: l.DropOldest, IsQueue: l.IsQueue, IsSchedule: l.IsSchedule,
	}
}

// hasEmit reports whether ops has an event: of an EMIT, of an EMIT ASYNC
// INTO, or of an INSERT INTO dead_letters().
func hasEmit(ops []commitrequest.StreamOp) bool {
	return slices.ContainsFunc(ops, commitrequest.StreamOp.AssignsEmit)
}

func hasDomainEmit(ops []commitrequest.DomainOp) bool {
	return slices.ContainsFunc(ops, func(op commitrequest.DomainOp) bool {
		return op != nil && op.AssignsEmit()
	})
}

// catalogObjects is the definitions of the tables, the Streams, the Queues,
// and the Consumers of a catalog, each in the order of their IDs.
type catalogObjects struct {
	tables    []*catalog.Table
	streams   []*catalog.Stream
	queues    []*catalog.Queue
	consumers []*catalog.Consumer
	events    []*catalog.Event
}

// objects returns the definition of each table, each Stream, each Queue,
// and each Consumer of the catalog c. It finds their IDs in the descriptor
// keys of view, the state of c. Its reads are not reads of a transaction.
func objects(view State, c catalog.Reader) (catalogObjects, error) {
	var ids []catalog.ObjectID
	err := view.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, _ []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		ids = append(ids, id)
		return nil
	})
	if err != nil {
		return catalogObjects{}, err
	}
	var o catalogObjects
	for _, id := range ids {
		d, found, err := c.Descriptor(id)
		if err != nil {
			return catalogObjects{}, err
		}
		if !found {
			return catalogObjects{}, fmt.Errorf("the object %d has a descriptor key, and the catalog has no definition of it", id)
		}
		switch d := d.(type) {
		case *catalog.Table:
			o.tables = append(o.tables, d)
		case *catalog.Stream:
			o.streams = append(o.streams, d)
		case *catalog.Queue:
			o.queues = append(o.queues, d)
		case *catalog.Consumer:
			o.consumers = append(o.consumers, d)
		case *catalog.Event:
			o.events = append(o.events, d)
		case *catalog.Namespace, *catalog.NominalType, *catalog.Schedule:
		}
	}
	return o, nil
}

// tenantEvents returns the IDs of the Streams and the Queues of o whose
// events have the tenant type typeID, in increasing order.
func (o catalogObjects) tenantEvents(typeID ids.TenantTypeID) []catalog.ObjectID {
	var ids []catalog.ObjectID
	for _, s := range o.streams {
		if s.Schema.TenantType == typeID {
			ids = append(ids, s.ID)
		}
	}
	for _, q := range o.queues {
		if q.Schema.TenantType == typeID {
			ids = append(ids, q.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

func (o catalogObjects) tenantEventLogs(typeID ids.TenantTypeID) []catalog.ObjectID {
	var out []catalog.ObjectID
	for _, ev := range o.events {
		if ev.TenantTypeID() == typeID {
			out = append(out, ev.ID)
		}
	}
	slices.Sort(out)
	return out
}
