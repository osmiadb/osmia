package txn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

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
// decision: the Adjudicator checks the names again, and a commit where it
// finds a conflict fails, with NAMED_EVENT_EXISTS or in Finalize. Where the
// transaction found a conflict that the Adjudicator would not find, the
// request has no event of the EMIT, so the Adjudicator has nothing to
// disagree with.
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
// When the transaction emits events, the values that the commit gives them
// complete its results: the request has a Finalize, which runs the function
// that Finish gave with what the Adjudicator gave the events, and then
// builds the record of the idempotency key of the transaction, whose
// response holds the completed results. Without events, the record is a
// mark, as before.

// streamOpKind is the kind of an operation of a transaction on a Stream.
type streamOpKind uint8

const (
	opEmit streamOpKind = iota + 1
	opCancel
	opSettle
	opTruncate
	opPurge
	opRedrive
	opDeleteDLQ
	opInsertDLQ
	opSeek
	opEmitAsync
)

// streamOp is an operation of a transaction on a Stream.
type streamOp struct {
	kind streamOpKind
	// stream is the Stream of an EMIT and of a TRUNCATE STREAM, and the
	// Stream or the Queue of the event of an INSERT INTO dead_letters().
	// name is the name of the Stream with its namespace, or the name of the
	// Consumer or the Queue of a
	// REDRIVE, of a DELETE FROM dead_letters(), of an INSERT INTO
	// dead_letters(), and the name of the Consumer of a SEEK.
	stream catalog.ObjectID
	name   string
	// event is the event of an EMIT, and schedule when it becomes visible.
	// def is the definition of the Stream or the Queue whose events built
	// the typed columns of event, or of the event of insertDLQ, which the
	// request of the commit sets.
	event    logentry.StreamEvent
	schedule commitrequest.Schedule
	def      catalog.Descriptor
	// tickAtCommit says that the event of an EMIT is a tick of TRIGGER
	// SCHEDULE whose scheduled time is the commit time.
	tickAtCommit bool
	// cancel is the scheduled event that a CANCEL deletes, and settle the
	// settlement of an ACK, a NAK, or a TERM.
	cancel commitrequest.StreamCancel
	settle commitrequest.ConsumerSettle
	// redrive is the REDRIVE of a REDRIVE FROM dead_letters(), deleteDLQ
	// the deletion of a DELETE FROM dead_letters(), insertDLQ one event of
	// an INSERT INTO dead_letters(), and seek the SEEK of a SEEK CONSUMER.
	redrive   commitrequest.ConsumerRedrive
	deleteDLQ commitrequest.ConsumerDeleteDLQ
	insertDLQ commitrequest.ConsumerInsertDLQ
	seek      commitrequest.ConsumerSeek
	// tenant is the tenant of a TRUNCATE STREAM or a TRUNCATE QUEUE, the
	// zero Key for its events with no tenant, and the tenant of a PURGE
	// TENANT. force is true for a PURGE TENANT FORCE.
	tenant tenant.Key
	force  bool
	// src and dst are the sender and the receiver of the event of an EMIT
	// ASYNC INTO, and schema and object the namespace and the name of its
	// target.
	src, dst       keyspace.Tenant
	schema, object string
	// objectType is the type of the object of an EMIT: STREAM, QUEUE, or
	// SCHEDULE for a tick, of a TRUNCATE, as an error names it: STREAM or
	// QUEUE, or of the owner of the DLQ of an operation on a DLQ: CONSUMER,
	// QUEUE, or SCHEDULE.
	objectType string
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

// Emit adds the event e to the Stream or the Queue id, of the type
// objectType, whose name with its namespace is name, at the commit of t, to
// become visible as sch says. The Adjudicator
// gives the event its sequence number and its times then. size is the size
// of the event that the writes of t count: when the writes would grow over
// their limit, t fails with TX_TOO_LARGE, and Emit returns the failure.
//
// When e has a name that a scheduled event of its tenant in the Stream has,
// as t sees it, Emit fails with NAMED_EVENT_EXISTS, or, when sch ignores the
// conflict, returns Ignored and adds nothing. The check records the read of
// the key of the name through an eventNameRead of the Stream. The event
// holds its name for the later EMITs of t when sch can leave it scheduled at
// the commit.
func (t *Tx) Emit(id catalog.ObjectID, objectType, name string, e logentry.StreamEvent, sch commitrequest.Schedule, size int) (Emitted, error) {
	tn := eventTenant(e.HasTenant, e.TenantTypeID, e.Tenant)
	var nameKey, idKey []byte
	if e.HasName {
		var err error
		if nameKey, err = streamkey.StreamSchedByNameKey(id, tn, e.Name); err != nil {
			return Emitted{}, err
		}
		if idKey, err = streamkey.StreamSchedByIDKey(id, tn, e.EventID); err != nil {
			return Emitted{}, err
		}
		taken, err := t.nameTaken(id, tn, nameKey, eventNameOf(objectType, name))
		switch {
		case err != nil:
			return Emitted{}, err
		case taken && sch.IgnoreConflict:
			return Emitted{Ignored: true}, nil
		case taken:
			//msgcheck:allow the message and the metadata hold the type and the name of an object, which the rule allows
			return Emitted{}, dberr.New(reasons.NamedEventExists, fmt.Sprintf("the tenant of the event has a scheduled event with the same name in the %s %s, so the event is not emitted; ignore the conflict to emit no event then", strings.ToLower(objectType), name),
				//msgcheck:allow the type and the name of an object are allowed in an error
				dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, name))
		}
	}
	var receipt string
	rc := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: id, EventID: e.EventID, Token: sch.Token, Tenant: tn}
	if sch.Kind != commitrequest.ScheduleNone {
		var err error
		if receipt, err = streamkey.EncodeReceipt(rc); err != nil {
			return Emitted{}, err
		}
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return Emitted{}, err
	}
	t.streamOps = append(t.streamOps, streamOp{kind: opEmit, stream: id, name: name, objectType: objectType, event: e, schedule: sch})
	if e.HasName && t.mayBeScheduled(sch) {
		if t.names.named == nil {
			t.names.named = map[string]namedEvent{}
		}
		t.names.named[string(nameKey)] = namedEvent{idKey: string(idKey), receipt: rc}
	}
	t.emits++
	t.streamBytes += int64(size)
	return Emitted{Index: t.emits - 1, Receipt: receipt}, nil
}

// Trigger adds the tick e to the Schedule id, whose name with its namespace
// is name, at the commit of t, as Emit adds an event that becomes visible
// at the commit. atCommit says that the scheduled time of the tick is the
// commit time, which the Adjudicator sets. size is the size of the tick
// that the writes of t count, as for Emit. The tick reads nothing, so it
// conflicts with nothing: the Adjudicator checks max_size at the commit.
func (t *Tx) Trigger(id catalog.ObjectID, name string, e logentry.StreamEvent, atCommit bool, size int) (Emitted, error) {
	if !e.HasTick {
		return Emitted{}, fmt.Errorf("a TRIGGER SCHEDULE of the schedule %d adds an event that is no tick", id)
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return Emitted{}, err
	}
	t.streamOps = append(t.streamOps, streamOp{kind: opEmit, stream: id, name: name, objectType: catalog.ObjectSchedule, event: e, tickAtCommit: atCommit})
	t.emits++
	t.streamBytes += int64(size)
	return Emitted{Index: t.emits - 1}, nil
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

// nameTaken reports whether a scheduled event of the tenant tn of the Stream
// id has the name whose key is key, as t sees it: an event of an EMIT of t
// with the name, or else the event of the snapshot with the name, unless a
// CANCEL of t names the event. It reads the key on the snapshot when no
// event of t holds the name, through the source src.
func (t *Tx) nameTaken(id catalog.ObjectID, tn keyspace.Tenant, key []byte, src catalog.ReadSource) (bool, error) {
	_, _, taken, err := t.namedEvent(id, tn, key, src)
	return taken, err
}

// namedEvent returns the scheduled event of the tenant tn of the Stream id
// with the name whose key is key, as nameTaken finds it. own is true when t
// emitted the event; otherwise the receipt of ev has no token. found is
// false when no such event is scheduled, as t sees it.
func (t *Tx) namedEvent(id catalog.ObjectID, tn keyspace.Tenant, key []byte, src catalog.ReadSource) (ev namedEvent, own, found bool, err error) {
	if ev, ok := t.names.named[string(key)]; ok {
		if _, gone := t.names.canceled[ev.idKey]; !gone {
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
	if _, gone := t.names.canceled[string(idKey)]; gone {
		return namedEvent{}, false, false, nil
	}
	ev = namedEvent{idKey: string(idKey), receipt: streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: id, EventID: eventID, Tenant: tn}}
	return ev, false, true, nil
}

// Emits returns the number of the events that t emitted.
func (t *Tx) Emits() int { return t.emits }

// Cancel deletes the scheduled event that the receipt r names at the commit
// of t: the event of the Stream r.ObjectID with the ID and the tenant of r.
// The Adjudicator checks then that the event is still scheduled, and that r
// is its receipt: t reads nothing. The statement names r with NameReceipt
// first. A CANCEL counts in the writes of t the most that the entry of the
// commit writes for it, as commitrequest.StreamCancel.MaxWrites says.
func (t *Tx) Cancel(r streamkey.Receipt) error {
	idKey, err := streamkey.StreamSchedByIDKey(r.ObjectID, r.Tenant, r.EventID)
	if err != nil {
		return err
	}
	op := commitrequest.StreamCancel{Stream: r.ObjectID, Tenant: r.Tenant, EventID: r.EventID, Token: r.Token}
	size, err := op.MaxWrites()
	if err != nil {
		return err
	}
	if err := t.writeStreamOp(size); err != nil {
		return err
	}
	if t.names.canceled == nil {
		t.names.canceled = map[string]struct{}{}
	}
	t.names.canceled[string(idKey)] = struct{}{}
	t.streamOps = append(t.streamOps, streamOp{kind: opCancel, cancel: op})
	return nil
}

// CancelNamed deletes at the commit of t the scheduled event of the tenant
// tn of the Stream or the Queue id, of the type objectType, whose name with
// its namespace is stream, with the name name, as Cancel does with its
// receipt,
// and reports whether such an event is scheduled, as t sees it: an event
// that an EMIT of t gave the name, or else the event with the name at the
// snapshot. It finds no event that a CANCEL of t names. For an event at the
// snapshot, it reads the key of the name and the key of the event by its
// ID, which holds the token of the receipt, so a commit after the snapshot
// that adds, cancels, extends, or makes visible an event with the name is a
// conflict of t. Both reads are the read of the event name of the Stream,
// as for an EMIT.
func (t *Tx) CancelNamed(id catalog.ObjectID, objectType, stream string, tn keyspace.Tenant, name string) (bool, error) {
	key, err := streamkey.StreamSchedByNameKey(id, tn, name)
	if err != nil {
		return false, err
	}
	src := eventNameOf(objectType, stream)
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
		ev.receipt.Token = sched.Token
	}
	if err := t.NameReceipt(ev.receipt); err != nil {
		return false, err
	}
	return true, t.Cancel(ev.receipt)
}

// KeyTypeEventName is the kind of the key of the read of the name of a
// scheduled event, which an EMIT with a name and a CANCEL by name make.
// EXPLAIN shows no row for the read: a conflict names it by the Stream and
// this kind alone.
const KeyTypeEventName = "EVENT_NAME"

// eventNameRead is the source of the reads of the keys of the names of the
// scheduled events of the Stream or the Queue, of the type objectType, with
// the namespace schema and the name object.
type eventNameRead struct{ objectType, schema, object string }

// eventNameOf returns the source of the reads of the event names of the
// Stream or the Queue, of the type objectType, whose name with its
// namespace is name.
func eventNameOf(objectType, name string) eventNameRead {
	i := strings.LastIndexByte(name, '.')
	return eventNameRead{objectType: objectType, schema: name[:max(i, 0)], object: name[i+1:]}
}

func (r eventNameRead) ReadName() catalog.ReadName {
	return catalog.ReadName{ObjectType: r.objectType, Schema: r.schema, Object: r.object, KeyType: KeyTypeEventName}
}

// eventTenant returns the tenant of an event with the tenant ID tenant of
// the tenant type typeID, or with no tenant when has is false.
func eventTenant(has bool, typeID uint64, tenant string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(ids.TenantTypeID(typeID), tenant)
	}
	return keyspace.NoTenant()
}

// KeyTenant returns the tenant of the keys of the tenant tn, or NoTenant for
// the zero Key.
func KeyTenant(tn tenant.Key) keyspace.Tenant {
	id, has := tn.Get()
	return eventTenant(has, tn.TypeID(), id)
}

// TruncateStream deletes the events of the tenant tn of the Stream id at the
// commit of t, or its events with no tenant when tn is the zero Key.
func (t *Tx) TruncateStream(id catalog.ObjectID, name string, tn tenant.Key) {
	t.truncate(id, name, tn, catalog.ObjectStream)
}

// TruncateQueue deletes the events of the tenant tn of the Queue id at the
// commit of t, or its events with no tenant when tn is the zero Key, as
// TruncateStream does for a Stream: the events of a Queue are on the shards
// as the events of a Stream are.
func (t *Tx) TruncateQueue(id catalog.ObjectID, name string, tn tenant.Key) {
	t.truncate(id, name, tn, catalog.ObjectQueue)
}

// truncate deletes the events of the tenant tn of the Stream or the Queue
// id, whose type is objectType, at the commit of t.
func (t *Tx) truncate(id catalog.ObjectID, name string, tn tenant.Key, objectType string) {
	t.streamOps = append(t.streamOps, streamOp{kind: opTruncate, stream: id, name: name, tenant: tn, objectType: objectType})
	if t.dlq.truncated == nil {
		t.dlq.truncated = map[streamTenant]struct{}{}
	}
	t.dlq.truncated[streamTenant{stream: id, tenant: KeyTenant(tn)}] = struct{}{}
}

// PurgeStreams deletes the events of the tenant tn, and every key of each
// Stream or Queue that holds the tenant, in each Stream and each Queue of
// its tenant type in the catalog of the commit of t, and the state of EMIT
// ASYNC INTO of the tenant: its outbox, and the records of the events that
// it received. Without force, the commit fails with TENANT_NOT_DRAINED when
// the tenant has events that are not finished in the state of the commit
// after the operations of t before the PURGE TENANT.
func (t *Tx) PurgeStreams(tn tenant.Key, force bool) {
	t.streamOps = append(t.streamOps, streamOp{kind: opPurge, tenant: tn, force: force})
	if t.dlq.purged == nil {
		t.dlq.purged = map[keyspace.Tenant]struct{}{}
	}
	t.dlq.purged[KeyTenant(tn)] = struct{}{}
}

// UseStream records that a statement of t used the definition of the Stream
// id, whose namespace has the name schema, and which has the name object, as
// UseTable does for a table. The conflict names the Stream.
func (t *Tx) UseStream(id catalog.ObjectID, schema, object string) {
	t.use(id, catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: schema, Object: object})
}

// UseQueue records that a statement of t used the definition of the Queue
// id, as UseStream does for a Stream. The conflict names the Queue.
func (t *Tx) UseQueue(id catalog.ObjectID, schema, object string) {
	t.use(id, catalog.ReadName{ObjectType: catalog.ObjectQueue, Schema: schema, Object: object})
}

// UseSchedule records that a statement of t used the definition of the
// Schedule id, as UseStream does for a Stream. The conflict names the
// Schedule.
func (t *Tx) UseSchedule(id catalog.ObjectID, schema, object string) {
	t.use(id, catalog.ReadName{ObjectType: catalog.ObjectSchedule, Schema: schema, Object: object})
}

// StreamEvent returns the bytes of the event at the position pos of the
// Stream of key, a key of an index of the Stream, at the snapshot of t. The
// writes of t hold no event, so the event is the one at the snapshot. It
// fails at once when t failed before.
func (t *Tx) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	if err := t.Failed(); err != nil {
		return nil, err
	}
	id, _, _, err := streamkey.DecodeStreamEventPrefix(key)
	if err != nil {
		return nil, err
	}
	return t.snapshot.StreamEvent(logentry.StreamID(id), pos)
}

// StreamEventAt returns the bytes of the event at the position pos of the
// Stream streamID at the snapshot of t. A transaction reads one shard, so
// key, a key of the shard that names the tenant of the event, does not
// choose the shard. It fails at once when t failed before.
func (t *Tx) StreamEventAt(streamID logentry.StreamID, _ []byte, pos uint64) ([]byte, error) {
	if err := t.Failed(); err != nil {
		return nil, err
	}
	return t.snapshot.StreamEvent(streamID, pos)
}

// Finish makes fn run when the Adjudicator has decided that t commits, with
// what it gave the events of t, when t emitted events. fn completes the
// results of t with them. It runs while the Adjudicator decides no other
// request, so it does a bounded amount of work, and reads no state. When it
// fails, t does not commit, and the commit returns its error.
func (t *Tx) Finish(fn func(commitrequest.Finalized) error) { t.finish = fn }

// buildStreamOps returns the operations of t on the Streams, built in the
// catalog c of the state view. b is nil for the request that Request
// gives, whose catalog built the events of t: each EMIT keeps the
// definition of its Stream or Queue in c, and so does each INSERT INTO
// dead_letters(). BuildAgain gives b, which builds each event again whose
// Stream or Queue has another definition in c, as eventAgain says.
func (t *Tx) buildStreamOps(view State, c catalog.Reader, version logentry.LSN, b Builder) ([]commitrequest.StreamOp, error) {
	if len(t.streamOps) == 0 {
		return nil, nil
	}
	ops := make([]commitrequest.StreamOp, 0, len(t.streamOps))
	limits := map[catalog.ObjectID]eventDef{}
	var all catalogObjects
	listed := false
	for i := range t.streamOps {
		op := &t.streamOps[i]
		switch op.kind {
		case opEmit:
			l, err := t.eventDefAt(op, &op.event, limits, c, op.objectType, b)
			if err != nil {
				return nil, err
			}
			ops = append(ops, commitrequest.StreamEmit{Stream: logentry.StreamID(op.stream), Name: op.name, Limits: l.limits, Event: op.event, Schedule: op.schedule, TickAtCommit: op.tickAtCommit})
		case opEmitAsync:
			if _, err := t.eventDefAt(op, &op.event, limits, c, op.objectType, b); err != nil {
				return nil, err
			}
			ops = append(ops, outboxEmit(op, version))
		case opCancel:
			ops = append(ops, op.cancel)
		case opSettle:
			ops = append(ops, op.settle)
		case opRedrive:
			if err := dlqOwnerDef(c, catalog.ObjectID(op.redrive.Consumer), op.objectType, op.name); err != nil {
				return nil, err
			}
			ops = append(ops, op.redrive)
		case opDeleteDLQ:
			if err := dlqOwnerDef(c, catalog.ObjectID(op.deleteDLQ.Consumer), op.objectType, op.name); err != nil {
				return nil, err
			}
			ops = append(ops, op.deleteDLQ)
		case opInsertDLQ:
			if err := dlqOwnerDef(c, catalog.ObjectID(op.insertDLQ.Consumer), op.objectType, op.name); err != nil {
				return nil, err
			}
			eventsType := catalog.ObjectStream
			if op.objectType == catalog.ObjectQueue {
				eventsType = catalog.ObjectQueue
			}
			if _, err := t.eventDefAt(op, &op.insertDLQ.Event, limits, c, eventsType, b); err != nil {
				return nil, err
			}
			ops = append(ops, op.insertDLQ)
		case opSeek:
			if err := consumerDef(c, catalog.ObjectID(op.seek.Consumer), op.name); err != nil {
				return nil, err
			}
			ops = append(ops, op.seek)
		case opTruncate:
			if err := eventsExist(c, op.stream, op.objectType, op.name); err != nil {
				return nil, err
			}
			ops = append(ops, commitrequest.StreamTruncate{Stream: op.stream, Tenant: KeyTenant(op.tenant)})
		case opPurge:
			if !listed {
				var err error
				if all, err = objects(view, c); err != nil {
					return nil, err
				}
				listed = true
			}
			id, _ := op.tenant.Get()
			typeID := op.tenant.TypeID()
			ops = append(ops, commitrequest.TenantPurge{TenantTypeID: ids.TenantTypeID(typeID), Tenant: id, RequireDrained: !op.force})
			for _, ev := range all.tenantEvents(typeID) {
				ops = append(ops, commitrequest.StreamPurgeTenant{Stream: ev, TenantTypeID: ids.TenantTypeID(typeID), Tenant: id})
			}
		}
	}
	return ops, nil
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

// eventLimits returns the definition of the Stream or the Queue id, of the
// type objectType, whose name with its namespace is name, in the catalog c,
// with the limits of its events as the Adjudicator takes them. An object
// that a statement of the transaction used and that c does not have was
// dropped after the snapshot: the drop wrote the definition, which the
// transaction read, so the commit conflicts before it builds the operations
// again. It fails with OBJECT_NOT_FOUND when c has no such object.
func eventLimits(c catalog.Reader, id catalog.ObjectID, objectType, name string) (eventDef, error) {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return eventDef{}, err
	}
	if found {
		switch d := d.(type) {
		case *catalog.Stream:
			if objectType == catalog.ObjectStream {
				return eventDef{def: d, events: &d.Schema, limits: streamLimits(d), same: map[catalog.Descriptor]bool{}}, nil
			}
		case *catalog.Queue:
			if objectType == catalog.ObjectQueue {
				return eventDef{def: d, events: &d.Schema, limits: queueLimits(d), same: map[catalog.Descriptor]bool{}}, nil
			}
		case *catalog.Schedule:
			if objectType == catalog.ObjectSchedule {
				return eventDef{def: d, events: d.Events(), limits: scheduleLimits(d), same: map[catalog.Descriptor]bool{}}, nil
			}
		}
	}
	return eventDef{}, catalog.NotFound(objectType, name)
}

// eventDefAt returns the definition in the catalog c of the Stream or the
// Queue of the events of op, an EMIT or an INSERT INTO dead_letters(),
// whose type is objectType, and keeps it in limits for the later operations
// on the object. With b, it builds ev, the event of op, again with that
// definition, as eventAgain says. Without b, the request that Request gives
// built ev with c, and op keeps that definition when it has none.
func (t *Tx) eventDefAt(op *streamOp, ev *logentry.StreamEvent, limits map[catalog.ObjectID]eventDef, c catalog.Reader, objectType string, b Builder) (eventDef, error) {
	l, ok := limits[op.stream]
	if !ok {
		var err error
		if l, err = eventLimits(c, op.stream, objectType, op.name); err != nil {
			return eventDef{}, err
		}
		limits[op.stream] = l
	}
	switch {
	case b != nil:
		if err := t.eventAgain(op, ev, l, b); err != nil {
			return eventDef{}, err
		}
	case op.def == nil:
		op.def = l.def
	}
	return l, nil
}

// eventAgain builds ev, the event of op, an EMIT or an INSERT INTO
// dead_letters(), again through b with the definition d of its Stream or
// Queue in the catalog of the commit, when the definition that built the
// event is another, and keeps the event in ev and d in op: a later commit
// builds the event again from them. The writes of t count the new size of
// the event. It fails with DefinitionChanged when b finds a new rule on the
// event, and fails when the event does not build, or the writes grow over
// their limit: t then must not commit.
func (t *Tx) eventAgain(op *streamOp, ev *logentry.StreamEvent, d eventDef, b Builder) error {
	if op.def == nil {
		return fmt.Errorf("build the event of the %s %s again: the request of the transaction gave no definition that built it", strings.ToLower(op.objectType), op.name)
	}
	if _, ok := d.def.(*catalog.Schedule); ok {
		// A tick has no column, so a change of the Schedule builds it the
		// same.
		op.def = d.def
		return nil
	}
	same, known := d.same[op.def]
	if !known {
		var err error
		if same, err = sameDefinition(op.def, d.def); err != nil {
			return err
		}
		d.same[op.def] = same
	}
	if same {
		return nil
	}
	old, ok := eventsOf(op.def)
	if !ok {
		return fmt.Errorf("build the event of the %s %s again: the definition that built it has the type %T", strings.ToLower(op.objectType), op.name, op.def)
	}
	kind := catalog.KindStream
	switch op.objectType {
	case catalog.ObjectQueue:
		kind = catalog.KindQueue
	case catalog.ObjectConsumer:
		kind = catalog.KindConsumer
	}
	e, err := b.Event(old, catalog.StreamRef{Kind: kind, ID: op.stream, Events: d.events, Name: op.name}, *ev)
	if errors.Is(err, ErrNewRule) {
		return DefinitionChanged{Read: t.definitionRead(op.stream, t.firstUse(op.stream))}
	}
	if err != nil {
		return err
	}
	switch grown := len(e.Payload) - len(ev.Payload); {
	case grown > 0:
		if err := t.acct.WriteOfSize(nil, grown); err != nil {
			return err
		}
	case grown < 0:
		t.acct.UnwriteOfSize(nil, -grown)
	}
	t.streamBytes += int64(len(e.Payload) - len(ev.Payload))
	*ev, op.def = e, d.def
	return nil
}

// eventsOf returns the definition of the events of d, a Stream or a Queue.
// ok is false for another object.
func eventsOf(d catalog.Descriptor) (events *catalog.EventSchema, ok bool) {
	switch d := d.(type) {
	case *catalog.Stream:
		return &d.Schema, true
	case *catalog.Queue:
		return &d.Schema, true
	}
	return nil, false
}

// eventsExist checks that the catalog c has the Stream or the Queue id, of
// the type objectType, whose name with its namespace is name, as streamDef
// checks a Stream. It fails with OBJECT_NOT_FOUND when c has no such
// object.
func eventsExist(c catalog.Reader, id catalog.ObjectID, objectType, name string) error {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return err
	}
	if found {
		switch d.(type) {
		case *catalog.Stream:
			if objectType == catalog.ObjectStream {
				return nil
			}
		case *catalog.Queue:
			if objectType == catalog.ObjectQueue {
				return nil
			}
		case *catalog.Schedule:
			if objectType == catalog.ObjectSchedule {
				return nil
			}
		}
	}
	return catalog.NotFound(objectType, name)
}

// consumerDef checks that the catalog c has the Consumer id, whose name with
// its namespace is name, as streamDef checks a Stream. It fails with
// OBJECT_NOT_FOUND when c has no such Consumer.
func consumerDef(c catalog.Reader, id catalog.ObjectID, name string) error {
	d, found, err := c.Descriptor(id)
	if err != nil {
		return err
	}
	if _, ok := d.(*catalog.Consumer); !found || !ok {
		return catalog.NotFound(catalog.ObjectConsumer, name)
	}
	return nil
}

// dlqOwnerDef checks that the catalog c has the Consumer or the Queue id, of
// the type objectType, whose name with its namespace is name, as consumerDef
// checks a Consumer. It fails with OBJECT_NOT_FOUND when c has no such
// object.
func dlqOwnerDef(c catalog.Reader, id catalog.ObjectID, objectType, name string) error {
	if objectType == catalog.ObjectConsumer {
		return consumerDef(c, id, name)
	}
	return eventsExist(c, id, objectType, name)
}

// streamLimits returns the limits of the events of s, as the Adjudicator
// takes them.
func streamLimits(s *catalog.Stream) commitrequest.StreamLimits {
	lim := commitrequest.StreamLimits{
		MaxSize:          limitOf(s.HasMaxSize, s.MaxSizeBytes),
		MaxSizePerTenant: limitOf(s.HasMaxSizePerTenant, s.MaxSizePerTenantBytes),
		DropOldest:       s.OnFull == catalog.OnFullDropOldest,
	}
	if s.HasMaxAge {
		lim.MaxAge = opt.Some(ids.DurationMicros(s.MaxAgeMicros))
	}
	return lim
}

// queueLimits returns the limits of the events of q, as the Adjudicator
// takes them: a Queue rejects an event that a size limit has no room for.
func queueLimits(q *catalog.Queue) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{
		MaxSize:          limitOf(q.HasMaxSize, q.MaxSizeBytes),
		MaxSizePerTenant: limitOf(q.HasMaxSizePerTenant, q.MaxSizePerTenantBytes),
		IsQueue:          true,
	}
}

// scheduleLimits returns the limits of the ticks of s, as the Adjudicator
// takes them: a Schedule is a Queue of ticks with a max_size.
func scheduleLimits(s *catalog.Schedule) commitrequest.StreamLimits {
	return commitrequest.StreamLimits{MaxSize: opt.Some(s.MaxSizeBytes), IsQueue: true, IsSchedule: true}
}

// limitOf returns the size limit bytes of the catalog when has is true, and
// no limit otherwise.
func limitOf(has bool, bytes uint64) opt.Val[uint64] {
	if !has {
		return opt.None[uint64]()
	}
	return opt.Some(bytes)
}

// hasEmit reports whether ops has an event: of an EMIT, of an EMIT ASYNC
// INTO, or of an INSERT INTO dead_letters().
func hasEmit(ops []commitrequest.StreamOp) bool {
	for _, op := range ops {
		switch op.(type) {
		case commitrequest.StreamEmit, commitrequest.ConsumerInsertDLQ, commitrequest.OutboxEmit:
			return true
		}
	}
	return false
}

// finalize returns the Finalize of the request of t, whose operations on the
// Streams have events: it runs the function of Finish, and then returns the
// write of the record of the idempotency key of t, when t has one. It fails
// when the Adjudicator ignored an event of the request: t emits only events
// whose names it found free, so the commit would not agree with the results
// of t.
func (t *Tx) finalize() func(commitrequest.Finalized) ([]logentry.Mutation, error) {
	finish, record, response := t.finish, t.record, t.response
	return func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
		for i, a := range f.Emits {
			if a.Ignored {
				return nil, fmt.Errorf("the commit found a scheduled event with the name of the event %d of the transaction, whose name the transaction found free", i)
			}
		}
		if finish != nil {
			if err := finish(f); err != nil {
				return nil, err
			}
		}
		if record == nil {
			return nil, nil
		}
		suffix := record.Suffix
		if response != nil {
			var err error
			if suffix, err = response(); err != nil {
				return nil, err
			}
		}
		return []logentry.Mutation{logentry.TablePut{Key: record.Key, Value: fillTime(*record, f.CommitTime, suffix)}}, nil
	}
}

// fillTime returns the value that the mark m of the value LeaderTime writes
// at the commit time at, with suffix in place of the Suffix of m: as the
// Adjudicator fills such a mark.
func fillTime(m commitrequest.Mark, at time.Time, suffix []byte) []byte {
	v := uint64(at.UnixNano())
	value := make([]byte, 0, len(m.Prefix)+(1+len(m.Plus))*commitrequest.LeaderTimeBytes+len(suffix))
	value = binary.BigEndian.AppendUint64(append(value, m.Prefix...), v)
	for _, plus := range m.Plus {
		value = binary.BigEndian.AppendUint64(value, v+plus)
	}
	return append(value, suffix...)
}

// catalogObjects is the definitions of the tables, the Streams, the Queues,
// and the Consumers of a catalog, each in the order of their IDs.
type catalogObjects struct {
	tables    []*catalog.Table
	streams   []*catalog.Stream
	queues    []*catalog.Queue
	consumers []*catalog.Consumer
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
		}
	}
	return o, nil
}

// tenantEvents returns the IDs of the Streams and the Queues of o whose
// events have the tenant type typeID, in increasing order.
func (o catalogObjects) tenantEvents(typeID uint64) []catalog.ObjectID {
	var ids []catalog.ObjectID
	for _, s := range o.streams {
		if uint64(s.Schema.TenantType) == typeID {
			ids = append(ids, s.ID)
		}
	}
	for _, q := range o.queues {
		if uint64(q.Schema.TenantType) == typeID {
			ids = append(ids, q.ID)
		}
	}
	slices.Sort(ids)
	return ids
}
