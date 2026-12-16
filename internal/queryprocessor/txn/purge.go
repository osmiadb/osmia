package txn

import (
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A PURGE TENANT without FORCE removes a tenant only when the tenant has no
// event that is not finished, as commitrequest.TenantDrain counts them. The
// Adjudicator decides it at the commit, on the state of the commit after
// the operations of the transaction before the PURGE TENANT, and the
// statement checks it too, so that a dry run and a statement of an
// interactive transaction before its commit fail as the commit would.
//
// The statement counts the events of the tenant at the snapshot of the
// transaction, in the Consumers, the Queues, and the Streams of its tenant
// type and in its outbox, and then applies the operations of the
// transaction before it in their order: an earlier PURGE TENANT FORCE and a
// TRUNCATE STREAM or TRUNCATE QUEUE remove what they remove, an EMIT ASYNC
// INTO adds an event to the outbox, an EMIT adds an event that waits for
// each Consumer of its Stream, for its Queue, or that is not visible yet,
// INSERT INTO dead_letters() adds an event to a DLQ, DELETE FROM
// dead_letters() and REDRIVE take the events that they name from a DLQ,
// REDRIVE gives them back to their Consumer, an ACK finishes its event, and
// a CANCEL removes its event. The receipts of an ACK and a CANCEL count as
// valid: a commit with a receipt that is not fails anyway. When an earlier
// operation has an effect that the statement cannot know before the commit
// (a NAK, a DEFER, or a TERM, which can move an event to a DLQ, a SEEK, and
// an EMIT whose VISIBLE AT can come before the commit time), the statement
// checks nothing, and the commit decides. The reads of the counts are no
// reads of the transaction: PURGE TENANT reads no range.

// drainConsumer is a Consumer or a Queue whose events have the tenant type
// that a PURGE TENANT checks, with its Stream: the Queue itself for a
// Queue.
type drainConsumer struct {
	id, stream catalog.ObjectID
}

// drainState is the events of a tenant that are not finished, as the
// statement of a PURGE TENANT counts them: by Consumer or Queue, by Stream
// or Queue, and in the outbox. A count does not go below 0.
type drainState struct {
	consumers []drainConsumer
	pending   map[catalog.ObjectID]uint64
	dlq       map[catalog.ObjectID]uint64
	scheduled map[catalog.ObjectID]uint64
	outbox    uint64
}

// clear removes every event of the tenant.
func (d *drainState) clear() {
	clear(d.pending)
	clear(d.dlq)
	clear(d.scheduled)
	d.outbox = 0
}

// truncate removes the events of the Stream or the Queue s, with the state
// of its Consumers.
func (d *drainState) truncate(s catalog.ObjectID) {
	delete(d.scheduled, s)
	for _, c := range d.consumers {
		if c.stream == s {
			delete(d.pending, c.id)
			delete(d.dlq, c.id)
		}
	}
}

// take takes n events from the count of key in m.
func take[K comparable](m map[K]uint64, key K, n uint64) {
	m[key] -= min(m[key], n)
}

// drain returns the counts of d.
func (d *drainState) drain() commitrequest.TenantDrain {
	var out commitrequest.TenantDrain
	for _, n := range d.pending {
		out.Pending += n
	}
	for _, n := range d.dlq {
		out.DLQ += n
	}
	for _, n := range d.scheduled {
		out.Scheduled += n
	}
	out.Outbox = d.outbox
	return out
}

// notDrained returns TENANT_NOT_DRAINED for the first kind of d that has
// events, or nil when d has none.
func notDrained(d commitrequest.TenantDrain) error {
	category, n, drained := d.Undrained()
	if drained {
		return nil
	}
	//msgcheck:allow the kind of the events is one of the four values of pendingCategory
	return dberr.New(reasons.TenantNotDrained, fmt.Sprintf("the tenant has %d events of the kind %s that are not finished, so PURGE TENANT does not remove it; finish them first, or write PURGE TENANT FORCE to remove them too", n, category),
		//msgcheck:allow the kind of the events is one of the four values of pendingCategory
		dberr.Field(reasons.MetadataPendingCategory, category),
		//msgcheck:allow the number of the events is no data value
		dberr.Field(reasons.MetadataPendingCount, strconv.FormatUint(n, 10)))
}

// CheckDrained fails with TENANT_NOT_DRAINED when the tenant tn has events
// that are not finished, as the statement of a PURGE TENANT counts them at
// the snapshot of t after the operations of t. It returns nil when an
// operation of t has an effect that only the commit knows.
func (t *Tx) CheckDrained(tn tenant.Key) error {
	if err := t.Failed(); err != nil {
		return err
	}
	d, err := t.snapshotDrain(tn)
	if err != nil {
		return err
	}
	kt := keyTenant(tn)
	queues := map[catalog.ObjectID]bool{}
	for _, c := range d.consumers {
		if c.id == c.stream {
			queues[c.id] = true
		}
	}
	for i := range t.streamOps {
		op := &t.streamOps[i]
		switch op.kind {
		case opPurge:
			if op.tenant == tn {
				d.clear()
			}
		case opTruncate:
			if op.tenant == tn {
				d.truncate(op.stream)
			}
		case opEmitAsync:
			d.outbox++
		case opEmit:
			if eventTenant(op.event.HasTenant, op.event.TenantTypeID, op.event.Tenant) != kt {
				continue
			}
			switch sch := op.schedule; {
			case sch.Kind == commitrequest.ScheduleAfter && sch.AfterMicros > 0:
				d.scheduled[op.stream]++
			case sch.Kind == commitrequest.ScheduleAt && sch.AtMicros > t.Time().UnixMicro():
				return nil
			case queues[op.stream]:
				d.pending[op.stream]++
			default:
				for _, c := range d.consumers {
					if c.stream == op.stream {
						d.pending[c.id]++
					}
				}
			}
		case opInsertDLQ:
			e := op.insertDLQ.Event
			if eventTenant(e.HasTenant, e.TenantTypeID, e.Tenant) == kt {
				d.dlq[catalog.ObjectID(op.insertDLQ.Consumer)]++
			}
		case opDeleteDLQ:
			x := op.deleteDLQ
			if eventTenant(x.HasTenant, x.TenantTypeID, x.Tenant) == kt {
				take(d.dlq, catalog.ObjectID(x.Consumer), uint64(len(x.Items)))
			}
		case opRedrive:
			x := op.redrive
			if eventTenant(x.HasTenant, x.TenantTypeID, x.Tenant) == kt {
				n := min(d.dlq[catalog.ObjectID(x.Consumer)], uint64(len(x.Items)))
				take(d.dlq, catalog.ObjectID(x.Consumer), n)
				d.pending[catalog.ObjectID(x.Consumer)] += n
			}
		case opCancel:
			x := op.cancel
			if eventTenant(x.HasTenant, x.TenantTypeID, x.Tenant) == kt {
				take(d.scheduled, catalog.ObjectID(x.Stream), 1)
			}
		case opSettle:
			x := op.settle
			if eventTenant(x.HasTenant, x.TenantTypeID, x.Tenant) != kt {
				continue
			}
			switch x.Action {
			case commitrequest.SettleAck:
				take(d.pending, catalog.ObjectID(x.Consumer), 1)
			case commitrequest.SettleExtend:
			case commitrequest.SettleNak, commitrequest.SettleTerm, commitrequest.SettleDefer:
				return nil
			}
		case opSeek:
			x := op.seek
			if eventTenant(x.HasTenant, x.TenantTypeID, x.Tenant) == kt {
				return nil
			}
		}
	}
	return notDrained(d.drain())
}

// snapshotDrain returns the events of the tenant tn that are not finished
// at the snapshot of t, in the Consumers, the Queues, and the Streams of
// its tenant type in the catalog of t, and in its outbox. It records no
// read.
func (t *Tx) snapshotDrain(tn tenant.Key) (*drainState, error) {
	o, err := objects(writesOver{t: t, state: t.snapshot}, t.Catalog())
	if err != nil {
		return nil, err
	}
	typeID, kt := tn.TypeID(), keyTenant(tn)
	d := &drainState{pending: map[catalog.ObjectID]uint64{}, dlq: map[catalog.ObjectID]uint64{}, scheduled: map[catalog.ObjectID]uint64{}}
	events := o.tenantEvents(typeID)
	for _, q := range o.queues {
		if uint64(q.Schema.TenantType) == typeID {
			d.consumers = append(d.consumers, drainConsumer{id: q.ID, stream: q.ID})
		}
	}
	ofType := map[catalog.ObjectID]bool{}
	for _, s := range o.streams {
		ofType[s.ID] = uint64(s.Schema.TenantType) == typeID
	}
	for _, c := range o.consumers {
		if ofType[c.Stream] {
			d.consumers = append(d.consumers, drainConsumer{id: c.ID, stream: c.Stream})
		}
	}
	for _, c := range d.consumers {
		key, err := keyspace.ConsumerTenantStatsKey(uint64(c.id), kt)
		if err != nil {
			return nil, err
		}
		v, found, err := t.Lookup(key)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		st, err := keyspace.DecodeConsumerTenantStats(v)
		if err != nil {
			return nil, err
		}
		d.pending[c.id] = st.PendingCount() + st.InProcess()
		d.dlq[c.id] = st.DLQCount
	}
	for _, s := range events {
		key, err := keyspace.StreamTenantStatsKey(uint64(s), kt)
		if err != nil {
			return nil, err
		}
		v, found, err := t.Lookup(key)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		st, err := keyspace.DecodeStreamTenantStats(v)
		if err != nil {
			return nil, err
		}
		d.scheduled[s] = st.ScheduledCount
	}
	key, err := keyspace.OutboxSenderStatsKey(kt)
	if err != nil {
		return nil, err
	}
	v, found, err := t.Lookup(key)
	if err != nil {
		return nil, err
	}
	if found {
		st, err := keyspace.DecodeOutboxStats(v)
		if err != nil {
			return nil, err
		}
		d.outbox = st.Count
	}
	return d, nil
}
