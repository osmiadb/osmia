package txn

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A transaction keeps the settlements of its ACKs, NAKs, DEFERs, and TERMs
// among its operations on the Streams, in the order of its statements
// (streams.go). The Adjudicator of the shard applies each when it decides
// the commit, as it applies the extension of the Extend RPC: on the state
// after the last entry, at the leader time of the entry, where a delivery whose ack_wait
// passed is no longer in progress. The commit fails with RECEIPT_INVALID
// when a settlement names no delivery in progress then. The transaction
// reads no key for a settlement, so a commit after its snapshot that
// settles, expires, or deletes the delivery is no conflict: it makes the
// receipt invalid, and the transaction fails at its commit.
//
// The CANCELs and the settlements of a transaction name each receipt once:
// one set holds the receipts of both, by the string of the receipt, so a
// statement names a receipt before it reads what kind of receipt it is.
// The receipt of a delivery that a CANCEL names, and the receipt of a
// scheduled event that a settlement names, are names of a receipt too.

// NameReceipt adds the receipt r to the receipts that the statements of t
// name. It fails with INVALID_REQUEST when a statement of t named r before,
// and then adds nothing.
func (t *Tx) NameReceipt(r streamkey.Receipt) error {
	key, err := streamkey.EncodeReceipt(r)
	if err != nil {
		return err
	}
	if _, ok := t.events.receipts[key]; ok {
		return dberr.New(reasons.InvalidRequest, "the transaction settles or cancels the same receipt twice; a transaction names a receipt once")
	}
	if t.events.receipts == nil {
		t.events.receipts = map[string]struct{}{}
	}
	t.events.receipts[key] = struct{}{}
	t.sp.recordAddedReceipt(key)
	return nil
}

// Settle settles at the commit of t the delivery that s names. The statement
// names the receipt of s with NameReceipt first. A settlement counts in the
// writes of t the most that the entry of the commit writes for it, as
// commitrequest.ConsumerSettle.MaxWrites says. Settle fails with
// TX_TOO_LARGE when the writes of t would grow over their limit.
func (t *Tx) Settle(s commitrequest.ConsumerSettle) error {
	size, err := s.MaxWrites()
	if err != nil {
		return err
	}
	if err := t.events.caused.chargeSettle(t.acct, t.sp, s, size, t.events.emits); err != nil {
		return err
	}
	t.events.bytes += int64(size)
	t.events.ops = append(t.events.ops, opSettle{settle: s})
	return nil
}

// writeStreamOp counts size, the most that the entry of the commit writes
// for an operation on a Stream, in the writes of t. It fails with
// TX_TOO_LARGE when the writes would grow over their limit, and then counts
// nothing.
func (t *Tx) writeStreamOp(size int) error {
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	t.events.bytes += int64(size)
	return nil
}

// A REDRIVE and a DELETE FROM dead_letters() take events from the DLQ of a
// Consumer or a Queue for the tenant of the transaction, as the statement
// finds them on the snapshot (DeadLetterTake), and the Adjudicator moves or
// deletes them at the commit. Each event that a statement takes counts in
// the writes of the transaction the most that the entry of the commit
// writes for it, as the MaxWrites of its operation says, and the first event
// of a statement also what the operation writes once. So a statement that
// takes more than the writes allow fails with TX_TOO_LARGE at the event that
// passes the limit, before it reads the rest of the DLQ.
//
// An INSERT INTO dead_letters() gives each of its events to the transaction
// as one operation (InsertDeadLetter), which the Adjudicator applies at the
// commit: it gives the event its sequence number and its times, as to an
// event of an EMIT, so the events of the operations count among the events
// of the transaction, in the order of the operations. No read of the
// transaction sees the event, so no later statement of the transaction takes
// it from the DLQ.
//
// The transaction keeps the events that its statements took, by their keys
// in the DLQ by event ID, so that two of its statements do not take one
// event. It also keeps the Streams of its TRUNCATE STREAMs with their
// tenants, and the tenants of its PURGE TENANTs: those delete the DLQ of each
// Consumer of the Stream for the tenant at the commit, so a later statement
// takes no event there. A read of dead_letters() reads the snapshot, so it
// still finds the events. The sets are bounded by the writes, which count
// each event that the statements take, and by the statements.

// dlqTaken is what the statements of a transaction took from the DLQs of
// the Consumers and the Queues.
type dlqTaken struct {
	// events holds the key by event ID of each event that a statement took.
	events map[string]struct{}
	// truncated holds the Stream and the tenant of each TRUNCATE STREAM,
	// and purged the tenant of each PURGE TENANT.
	truncated map[streamTenant]struct{}
	purged    map[keyspace.Tenant]struct{}
}

// streamTenant is the tenant of a Stream.
type streamTenant struct {
	stream catalog.ObjectID
	tenant keyspace.Tenant
}

// deadLetterOp is the subset of eventOp that takes events from a DLQ. Only
// *opRedrive and *opDeleteDLQ implement it.
type deadLetterOp interface {
	eventOp
	consumer() catalog.ObjectID
	add(it commitrequest.DeadLetter)
}

func (op *opRedrive) consumer() catalog.ObjectID { return catalog.ObjectID(op.redrive.Consumer) }
func (op *opRedrive) add(it commitrequest.DeadLetter) {
	op.redrive.Items = append(op.redrive.Items, it)
}

func (op *opDeleteDLQ) consumer() catalog.ObjectID { return catalog.ObjectID(op.deleteDLQ.Consumer) }
func (op *opDeleteDLQ) add(it commitrequest.DeadLetter) {
	op.deleteDLQ.Items = append(op.deleteDLQ.Items, it)
}

// DeadLetterTake is one REDRIVE or one DELETE FROM dead_letters() of a
// transaction: the events that it takes from the DLQ of one Consumer or one
// Queue for the tenant of the transaction.
type DeadLetterTake struct {
	t      *Tx
	stream catalog.ObjectID
	tenant keyspace.Tenant
	op     deadLetterOp
	// at is the index of the operation among the operations of t on the
	// Streams, or -1 before the statement took an event. base is what the
	// operation writes once, and step what it writes for each event.
	at         int
	base, step int
}

// DeadLetterOwner is the Consumer or the Queue of a DLQ that a statement of
// a transaction writes.
type DeadLetterOwner struct {
	// ID is the object ID of the Consumer or the Queue, and Stream the
	// object ID of its Stream: the Stream of a Consumer, and the Queue
	// itself.
	ID, Stream catalog.ObjectID
	// Kind is KindConsumer, KindQueue, or KindSchedule, and Name the name of
	// the object with its namespace, as an error names it. NameIdent carries
	// the validated qualified identifier for errors and logs.
	Kind      catalog.ObjectKind
	Name      string
	NameIdent dberr.Ident
}

// TakeDeadLetters starts a statement of t that takes events from the DLQ of
// the Consumer or the Queue o: a REDRIVE when redrive is true, and a DELETE
// FROM dead_letters() otherwise. It fails at once when t failed before.
func (t *Tx) TakeDeadLetters(o DeadLetterOwner, redrive bool) (*DeadLetterTake, error) {
	if err := t.CheckLive(); err != nil {
		return nil, err
	}
	d := &DeadLetterTake{t: t, stream: o.Stream, tenant: KeyTenant(t.Tenant()), at: -1}
	bound := func(items []commitrequest.DeadLetter) (int, error) {
		if redrive {
			op := commitrequest.ConsumerRedrive{Stream: o.Stream, Consumer: o.ID, Tenant: d.tenant, Items: items}
			d.op = &opRedrive{name: o.Name, nameIdent: o.NameIdent, objectKind: o.Kind, redrive: op}
			return op.MaxWrites()
		}
		op := commitrequest.ConsumerDeleteDLQ{Stream: o.Stream, Consumer: o.ID, Tenant: d.tenant, Items: items}
		d.op = &opDeleteDLQ{name: o.Name, nameIdent: o.NameIdent, objectKind: o.Kind, deleteDLQ: op}
		return op.MaxWrites()
	}
	one, err := bound(make([]commitrequest.DeadLetter, 1))
	if err != nil {
		return nil, err
	}
	if d.base, err = bound(nil); err != nil {
		return nil, err
	}
	d.step = one - d.base
	return d, nil
}

// InsertDeadLetter puts at the commit of t the event of op in the DLQ of the
// Consumer or the Queue o, as one row of INSERT INTO dead_letters() does,
// and returns the index of the event among the events of t. The Adjudicator
// gives the event its sequence number and its times then. The operation
// counts in the writes of t the most that the entry of the commit writes for
// it, as commitrequest.ConsumerInsertDLQ.MaxWrites says: when the writes
// would grow over their limit, t fails with TX_TOO_LARGE, and
// InsertDeadLetter returns the failure. It fails at once when t failed
// before.
func (t *Tx) InsertDeadLetter(o DeadLetterOwner, op commitrequest.ConsumerInsertDLQ) (int, error) {
	if err := t.CheckLive(); err != nil {
		return 0, err
	}
	size, err := op.MaxWrites()
	if err != nil {
		return 0, err
	}
	if err := t.events.chargeEmit(t.acct, size); err != nil {
		return 0, err
	}
	t.events.ops = append(t.events.ops, &opInsertDLQ{stream: o.Stream, name: o.Name, nameIdent: o.NameIdent, objectKind: o.Kind, insertDLQ: op})
	return t.events.emits - 1, nil
}

// Gone reports whether a TRUNCATE STREAM or a PURGE TENANT of t deletes the
// DLQ that d takes from at the commit: d then takes no event.
func (d *DeadLetterTake) Gone() bool {
	_, truncated := d.t.events.dlq.truncated[streamTenant{stream: d.stream, tenant: d.tenant}]
	_, purged := d.t.events.dlq.purged[d.tenant]
	return truncated || purged
}

// Taken reports whether a statement of t took the event id of the DLQ
// before.
func (d *DeadLetterTake) Taken(id [16]byte) (bool, error) {
	key, err := consumerkey.ConsumerDLQByIDKey(d.op.consumer(), d.tenant, id)
	if err != nil {
		return false, err
	}
	_, taken := d.t.events.dlq.events[string(key)]
	return taken, nil
}

// Take takes the event it of the DLQ, which no statement of t took before.
// It counts the event in the writes of t, and the operation of d with its
// first event, and fails with TX_TOO_LARGE when the writes would grow over
// their limit: d then takes nothing more.
func (d *DeadLetterTake) Take(it commitrequest.DeadLetter) error {
	key, err := consumerkey.ConsumerDLQByIDKey(d.op.consumer(), d.tenant, it.EventID)
	if err != nil {
		return err
	}
	size := d.step
	if d.at < 0 {
		size += d.base
	}
	if err := d.t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	d.t.events.bytes += int64(size)
	if d.at < 0 {
		d.at = len(d.t.events.ops)
		d.t.events.ops = append(d.t.events.ops, d.op)
	}
	d.op.add(it)
	if d.t.events.dlq.events == nil {
		d.t.events.dlq.events = map[string]struct{}{}
	}
	ek := string(key)
	if _, ok := d.t.events.dlq.events[ek]; !ok {
		d.t.events.dlq.events[ek] = struct{}{}
		d.t.sp.recordAddedDLQEvent(ek)
	}
	return nil
}

// Seek moves at the commit of t the Consumer of s, whose name with its
// namespace is name, for the tenant of t, as s says. A SEEK reads nothing:
// it takes effect on the state at the commit. It counts in the writes of t
// the most that the entry of the commit writes for it, as
// commitrequest.ConsumerSeek.MaxWrites says, and fails with TX_TOO_LARGE
// when the writes would grow over their limit. It fails at once when t
// failed before.
func (t *Tx) Seek(s commitrequest.ConsumerSeek, name string, nameIdent dberr.Ident) error {
	if err := t.CheckLive(); err != nil {
		return err
	}
	size, err := s.MaxWrites()
	if err != nil {
		return err
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	t.events.bytes += int64(size)
	t.events.ops = append(t.events.ops, opSeek{name: name, nameIdent: nameIdent, seek: s})
	return nil
}
