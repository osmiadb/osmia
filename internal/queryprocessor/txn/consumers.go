package txn

import (
	"encoding/binary"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// A transaction keeps the settlements of its ACKs, NAKs, and TERMs among its
// operations on the Streams, in the order of its statements (streams.go).
// The Adjudicator of the shard applies each when it decides the commit, as
// it applies the settlement of the Settle RPC: on the state after the last
// entry, at the leader time of the entry, where a delivery whose ack_wait
// passed is no longer in progress. The commit fails with RECEIPT_INVALID
// when a settlement names no delivery in progress then. The transaction
// reads no key for a settlement, so a commit after its snapshot that
// settles, expires, or deletes the delivery is no conflict: it makes the
// receipt invalid, and the transaction fails at its commit.
//
// The CANCELs and the settlements of a transaction name each receipt once:
// one set holds the receipts of both, by the key of the scheduled event or
// of the delivery with the parts of the receipt that tell its issues apart.
// The two keys have different kinds, so the receipt of a scheduled event
// never equals the receipt of a delivery.

// Settle settles at the commit of t the delivery that s names, as the
// Adjudicator settles it for the Settle RPC, for a Consumer of a 'WORKQUEUE'
// Stream when workQueue is true. A settlement counts in the writes of t the
// most that the entry of the commit writes for it, as
// commitrequest.ConsumerSettle.MaxWrites says. Settle fails with
// INVALID_REQUEST when t settled or canceled the receipt before, and with
// TX_TOO_LARGE when the writes of t would grow over their limit.
func (t *Tx) Settle(s commitrequest.ConsumerSettle, workQueue bool) error {
	key, err := keyspace.ConsumerInflightKey(s.Consumer, eventTenant(s.HasTenant, s.TenantTypeID, s.Tenant), s.EventID)
	if err != nil {
		return err
	}
	size, err := s.MaxWrites(workQueue)
	if err != nil {
		return err
	}
	receipt := string(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(key, s.SeekEpoch), s.Token))
	if err := t.useReceipt(receipt, size); err != nil {
		return err
	}
	t.streamOps = append(t.streamOps, streamOp{kind: opSettle, settle: s})
	return nil
}

// useReceipt adds receipt, the key of a receipt, to the receipts that t
// settles or cancels, and counts size in the writes of t. It fails with
// INVALID_REQUEST when t named the receipt before, and with TX_TOO_LARGE
// when the writes would grow over their limit. Either way it adds nothing.
func (t *Tx) useReceipt(receipt string, size int) error {
	if _, ok := t.receipts[receipt]; ok {
		return dberr.New(reasons.InvalidRequest, "the transaction settles or cancels the same receipt twice; a transaction names a receipt once")
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	if t.receipts == nil {
		t.receipts = map[string]struct{}{}
	}
	t.receipts[receipt] = struct{}{}
	t.streamBytes += int64(size)
	return nil
}

// A REDRIVE and a DELETE FROM dead_letters() take events from the DLQ of a
// Consumer for the tenant of the transaction, as the statement finds them on
// the snapshot (DeadLetterTake), and the Adjudicator moves or deletes them at
// the commit. Each event that a statement takes counts in the writes of the
// transaction the most that the entry of the commit writes for it, as the
// MaxWrites of its operation says, and the first event of a statement also
// what the operation writes once. So a statement that takes more than the
// writes allow fails with TX_TOO_LARGE at the event that passes the limit,
// before it reads the rest of the DLQ.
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
// the Consumers.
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

// DeadLetterTake is one REDRIVE or one DELETE FROM dead_letters() of a
// transaction: the events that it takes from the DLQ of one Consumer for the
// tenant of the transaction.
type DeadLetterTake struct {
	t      *Tx
	stream catalog.ObjectID
	tenant keyspace.Tenant
	op     streamOp
	// at is the index of the operation among the operations of t on the
	// Streams, or -1 before the statement took an event. base is what the
	// operation writes once, and step what it writes for each event.
	at         int
	base, step int
}

// TakeDeadLetters starts a statement of t that takes events from the DLQ of
// the Consumer consumer of the Stream stream, whose name with its namespace
// is name: a REDRIVE when redrive is true, and a DELETE FROM dead_letters()
// otherwise. It fails at once when t failed before.
func (t *Tx) TakeDeadLetters(stream, consumer catalog.ObjectID, name string, redrive bool) (*DeadLetterTake, error) {
	if err := t.Failed(); err != nil {
		return nil, err
	}
	id, has := t.Tenant().Get()
	typeID := t.Tenant().TypeID()
	d := &DeadLetterTake{t: t, stream: stream, tenant: keyTenant(t.Tenant()), at: -1}
	bound := func(items []commitrequest.DeadLetter) (int, error) {
		if redrive {
			op := commitrequest.ConsumerRedrive{Stream: logentry.StreamID(stream), Consumer: uint64(consumer), HasTenant: has, TenantTypeID: typeID, Tenant: id, Items: items}
			d.op = streamOp{kind: opRedrive, name: name, redrive: op}
			return op.MaxWrites()
		}
		op := commitrequest.ConsumerDeleteDLQ{Stream: logentry.StreamID(stream), Consumer: uint64(consumer), HasTenant: has, TenantTypeID: typeID, Tenant: id, Items: items}
		d.op = streamOp{kind: opDeleteDLQ, name: name, deleteDLQ: op}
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

// Gone reports whether a TRUNCATE STREAM or a PURGE TENANT of t deletes the
// DLQ that d takes from at the commit: d then takes no event.
func (d *DeadLetterTake) Gone() bool {
	_, truncated := d.t.dlq.truncated[streamTenant{stream: d.stream, tenant: d.tenant}]
	_, purged := d.t.dlq.purged[d.tenant]
	return truncated || purged
}

// Taken reports whether a statement of t took the event id of the DLQ
// before.
func (d *DeadLetterTake) Taken(id [16]byte) (bool, error) {
	key, err := keyspace.ConsumerDLQByIDKey(uint64(d.consumer()), d.tenant, id)
	if err != nil {
		return false, err
	}
	_, taken := d.t.dlq.events[string(key)]
	return taken, nil
}

// Take takes the event it of the DLQ, which no statement of t took before.
// It counts the event in the writes of t, and the operation of d with its
// first event, and fails with TX_TOO_LARGE when the writes would grow over
// their limit: d then takes nothing more.
func (d *DeadLetterTake) Take(it commitrequest.DeadLetter) error {
	key, err := keyspace.ConsumerDLQByIDKey(uint64(d.consumer()), d.tenant, it.EventID)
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
	d.t.streamBytes += int64(size)
	if d.at < 0 {
		d.at = len(d.t.streamOps)
		d.t.streamOps = append(d.t.streamOps, d.op)
	}
	op := &d.t.streamOps[d.at]
	if op.kind == opRedrive {
		op.redrive.Items = append(op.redrive.Items, it)
	} else {
		op.deleteDLQ.Items = append(op.deleteDLQ.Items, it)
	}
	if d.t.dlq.events == nil {
		d.t.dlq.events = map[string]struct{}{}
	}
	d.t.dlq.events[string(key)] = struct{}{}
	return nil
}

// consumer returns the Consumer whose DLQ d takes from.
func (d *DeadLetterTake) consumer() catalog.ObjectID {
	if d.op.kind == opRedrive {
		return catalog.ObjectID(d.op.redrive.Consumer)
	}
	return catalog.ObjectID(d.op.deleteDLQ.Consumer)
}

// Seek moves at the commit of t the Consumer of s, whose name with its
// namespace is name, for the tenant of t, as s says. A SEEK reads nothing:
// it takes effect on the state at the commit. It counts in the writes of t
// the most that the entry of the commit writes for it, as
// commitrequest.ConsumerSeek.MaxWrites says, and fails with TX_TOO_LARGE
// when the writes would grow over their limit. It fails at once when t
// failed before.
func (t *Tx) Seek(s commitrequest.ConsumerSeek, name string) error {
	if err := t.Failed(); err != nil {
		return err
	}
	size, err := s.MaxWrites()
	if err != nil {
		return err
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	t.streamBytes += int64(size)
	t.streamOps = append(t.streamOps, streamOp{kind: opSeek, name: name, seek: s})
	return nil
}
