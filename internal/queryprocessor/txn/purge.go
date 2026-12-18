package txn

import (
	"fmt"
	"math"
	"strconv"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A PURGE TENANT without FORCE removes a tenant only when the tenant has no
// event that is not finished, as commitrequest.TenantDrain counts them. The
// Adjudicator decides it at the commit, on the state of the commit after
// the operations of the transaction before the PURGE TENANT, and the
// statement checks it too, on the state at the time of the transaction, so
// that a dry run and a statement of an interactive transaction before its
// commit fail as the commit would at that time.
//
// The statement counts the events of the tenant at the snapshot of the
// transaction, in the Consumers, the Queues, and the Streams of its tenant
// type and in its outbox. A scheduled event whose visible_at is at or
// before the time of the transaction is visible at that time, as the
// commit makes it visible before the operations of the transaction: it
// waits for its Queue, or for each Consumer of its Stream that takes it.
// The statement then applies the operations of the transaction before it
// in their order: an earlier PURGE TENANT [FORCE] and a TRUNCATE STREAM or
// TRUNCATE QUEUE remove what they remove, an EMIT ASYNC INTO adds an event
// to the outbox, an EMIT adds an event that is scheduled at the time of
// the transaction or else waits for its Queue or for each Consumer of its
// Stream that takes it, INSERT INTO dead_letters() adds an event to a DLQ,
// DELETE FROM dead_letters() and REDRIVE take the events that they name
// from a DLQ, REDRIVE gives them back to their Consumer, an ACK finishes
// its event, a TERM moves a waiting event to the DLQ, and a CANCEL removes
// its event. An EMIT and an INSERT INTO dead_letters() each take the next
// sequence number of their Stream. The receipts of an ACK, a TERM, and a CANCEL count as valid: a
// commit with a receipt that is not fails anyway.
//
// A NAK, a DEFER, and a SEEK of the tenant have an effect that the
// statement does not know: a NAK or a DEFER moves its event to the DLQ or
// not by the counts of its deliveries, and a SEEK gives the Consumer the
// events after its place. After one of them, the statement checks nothing,
// and the commit decides, until a later PURGE TENANT FORCE of the tenant
// removes its effect. A PURGE TENANT without FORCE does not: the commit can
// fail at it. The reads of the counts are no reads of the
// transaction: PURGE TENANT reads no range.

// drainConsumer is a Consumer or a Queue whose events have the tenant type
// that a PURGE TENANT checks, with its Stream: the Queue itself for a
// Queue. meta is its state on the shard, and stats the counts of the
// tenant in it, which decide whether it takes an event that becomes
// visible.
type drainConsumer struct {
	id, stream catalog.ObjectID
	queue      bool
	meta       consumerkey.ConsumerShardMeta
	stats      consumerkey.ConsumerTenantStats
}

// takes reports whether c takes the event of the tenant with the
// visible_at at and the sequence number seq that becomes visible.
func (c *drainConsumer) takes(at ids.EpochMicros, seq uint64) bool {
	return c.queue || c.stats.TakesVisible(c.meta, at, seq)
}

// drainState is the events of a tenant that are not finished, as the
// statement of a PURGE TENANT counts them: by Consumer or Queue, by Stream
// or Queue, and in the outbox. A count does not go below 0. nextSeq is the
// sequence number of the next event of each Stream, and unsure is true
// after an operation whose effect the statement does not know.
type drainState struct {
	consumers []*drainConsumer
	pending   map[catalog.ObjectID]uint64
	dlq       map[catalog.ObjectID]uint64
	scheduled map[catalog.ObjectID]uint64
	outbox    uint64
	nextSeq   map[catalog.ObjectID]uint64
	unsure    bool
}

// clear removes every event of the tenant, with the state of the tenant in
// each Consumer. It leaves unsure as it is.
func (d *drainState) clear() {
	clear(d.pending)
	clear(d.dlq)
	clear(d.scheduled)
	d.outbox = 0
	for _, c := range d.consumers {
		c.stats = consumerkey.ConsumerTenantStats{}
	}
}

// truncate removes the events of the Stream or the Queue s, with the state
// of the tenant in its Consumers.
func (d *drainState) truncate(s catalog.ObjectID) {
	delete(d.scheduled, s)
	for _, c := range d.consumers {
		if c.stream == s {
			delete(d.pending, c.id)
			delete(d.dlq, c.id)
			c.stats = consumerkey.ConsumerTenantStats{}
		}
	}
}

// becomeVisible makes the event of the tenant in the Stream or the Queue s
// with the visible_at at and the sequence number seq wait for each
// Consumer of s that takes it, or for the Queue s.
func (d *drainState) becomeVisible(s catalog.ObjectID, at ids.EpochMicros, seq uint64) {
	for _, c := range d.consumers {
		if c.stream == s && c.takes(at, seq) {
			d.pending[c.id]++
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
	now := ids.EpochMicrosOf(t.Time())
	d, err := t.snapshotDrain(tn, now)
	if err != nil {
		return err
	}
	kt := KeyTenant(tn)
	for i := range t.streamOps {
		op := &t.streamOps[i]
		switch op.kind {
		case opPurge:
			if op.tenant == tn {
				d.clear()
				// The drain check of a PURGE TENANT without FORCE can fail
				// at the commit on the effect that the statement does not
				// know, so only a FORCE removes that effect.
				if op.force {
					d.unsure = false
				}
			}
		case opTruncate:
			if op.tenant == tn {
				d.truncate(op.stream)
			}
		case opEmitAsync:
			if op.src == kt {
				d.outbox++
			}
		case opEmit:
			seq := d.nextSeq[op.stream]
			d.nextSeq[op.stream]++
			if eventTenant(op.event.HasTenant, op.event.TenantTypeID, op.event.Tenant) != kt {
				continue
			}
			if t.mayBeScheduled(op.schedule) {
				d.scheduled[op.stream]++
				continue
			}
			d.becomeVisible(op.stream, now, seq)
		case opInsertDLQ:
			d.nextSeq[op.stream]++
			e := op.insertDLQ.Event
			if eventTenant(e.HasTenant, e.TenantTypeID, e.Tenant) == kt {
				d.dlq[catalog.ObjectID(op.insertDLQ.Consumer)]++
			}
		case opDeleteDLQ:
			x := op.deleteDLQ
			if x.Tenant == kt {
				take(d.dlq, catalog.ObjectID(x.Consumer), uint64(len(x.Items)))
			}
		case opRedrive:
			x := op.redrive
			if x.Tenant == kt {
				n := min(d.dlq[catalog.ObjectID(x.Consumer)], uint64(len(x.Items)))
				take(d.dlq, catalog.ObjectID(x.Consumer), n)
				d.pending[catalog.ObjectID(x.Consumer)] += n
			}
		case opCancel:
			x := op.cancel
			if x.Tenant == kt {
				take(d.scheduled, catalog.ObjectID(x.Stream), 1)
			}
		case opSettle:
			x := op.settle
			if x.Tenant != kt {
				continue
			}
			switch x.Action {
			case commitrequest.SettleAck:
				take(d.pending, catalog.ObjectID(x.Consumer), 1)
			case commitrequest.SettleTerm:
				// With no waiting event, the receipt is not valid and the
				// commit fails, so the TERM puts nothing in the DLQ.
				if id := catalog.ObjectID(x.Consumer); d.pending[id] > 0 {
					d.pending[id]--
					d.dlq[id]++
				}
			case commitrequest.SettleExtend:
			case commitrequest.SettleNak, commitrequest.SettleDefer:
				d.unsure = true
			}
		case opSeek:
			x := op.seek
			if x.Tenant == kt {
				d.unsure = true
			}
		}
	}
	if d.unsure {
		return nil
	}
	return notDrained(d.drain())
}

// snapshotDrain returns the events of the tenant tn that are not finished
// at the snapshot of t and the time now, in the Consumers, the Queues, and
// the Streams of its tenant type in the catalog of t, and in its outbox.
// It records no read.
func (t *Tx) snapshotDrain(tn tenant.Key, now ids.EpochMicros) (*drainState, error) {
	o, err := objects(writesOver{t: t, state: t.snapshot}, t.Catalog())
	if err != nil {
		return nil, err
	}
	typeID, kt := tn.TypeID(), KeyTenant(tn)
	d := &drainState{
		pending: map[catalog.ObjectID]uint64{}, dlq: map[catalog.ObjectID]uint64{}, scheduled: map[catalog.ObjectID]uint64{},
		nextSeq: map[catalog.ObjectID]uint64{},
	}
	events := o.tenantEvents(typeID)
	for _, q := range o.queues {
		if uint64(q.Schema.TenantType) == typeID {
			d.consumers = append(d.consumers, &drainConsumer{id: q.ID, stream: q.ID, queue: true})
		}
	}
	ofType := map[catalog.ObjectID]bool{}
	for _, s := range o.streams {
		ofType[s.ID] = uint64(s.Schema.TenantType) == typeID
	}
	for _, c := range o.consumers {
		if !ofType[c.Stream] {
			continue
		}
		meta, err := t.consumerMeta(c, now)
		if err != nil {
			return nil, err
		}
		d.consumers = append(d.consumers, &drainConsumer{id: c.ID, stream: c.Stream, meta: meta})
	}
	for _, c := range d.consumers {
		key, err := consumerkey.ConsumerTenantStatsKey(c.id, kt)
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
		if c.stats, err = consumerkey.DecodeConsumerTenantStats(v); err != nil {
			return nil, err
		}
		d.pending[c.id] = c.stats.PendingCount() + c.stats.InProcess()
		d.dlq[c.id] = c.stats.DLQCount
	}
	for _, s := range events {
		v, found, err := t.Lookup(streamkey.StreamShardStatsKey(s))
		if err != nil {
			return nil, err
		}
		d.nextSeq[s] = 1
		if found {
			shard, err := streamkey.DecodeStreamShardStats(v)
			if err != nil {
				return nil, err
			}
			d.nextSeq[s] = shard.NextSeq
		}
		key, err := streamkey.StreamTenantStatsKey(s, kt)
		if err != nil {
			return nil, err
		}
		v, found, err = t.Lookup(key)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		st, err := streamkey.DecodeStreamTenantStats(v)
		if err != nil {
			return nil, err
		}
		d.scheduled[s] = st.ScheduledCount
		if st.ScheduledCount > 0 && st.NextScheduledAt <= now {
			if err := t.promoteDue(d, s, kt, now); err != nil {
				return nil, err
			}
		}
	}
	key, err := outboxkey.OutboxSenderStatsKey(kt)
	if err != nil {
		return nil, err
	}
	v, found, err := t.Lookup(key)
	if err != nil {
		return nil, err
	}
	if found {
		st, err := outboxkey.DecodeOutboxStats(v)
		if err != nil {
			return nil, err
		}
		d.outbox = st.Count
	}
	return d, nil
}

// consumerMeta returns the state on the shard of the Consumer c of a
// Stream at the snapshot of t: the state that the shard holds, or else the
// state that the commit at the time now gives it.
func (t *Tx) consumerMeta(c *catalog.Consumer, now ids.EpochMicros) (consumerkey.ConsumerShardMeta, error) {
	v, found, err := t.Lookup(consumerkey.ConsumerShardMetaKey(c.ID))
	if err != nil {
		return consumerkey.ConsumerShardMeta{}, err
	}
	if found {
		return consumerkey.DecodeConsumerShardMeta(v)
	}
	switch c.StartAt {
	case catalog.StartLatest:
		return consumerkey.ConsumerShardMeta{StartVisibleAt: now, LatestMode: true}, nil
	case catalog.StartTime:
		return consumerkey.ConsumerShardMeta{StartVisibleAt: ids.EpochMicros(c.StartAtMicros)}, nil
	case catalog.StartEarliest:
	}
	return consumerkey.ConsumerShardMeta{StartVisibleAt: math.MinInt64}, nil
}

// promoteDue makes the scheduled events of the tenant kt in the Stream or
// the Queue s whose visible_at is at or before now visible in d. No event
// has the largest sequence number, so the key of now and that number
// bounds the events that are due.
func (t *Tx) promoteDue(d *drainState, s catalog.ObjectID, kt keyspace.Tenant, now ids.EpochMicros) error {
	span, err := streamkey.StreamSchedByTimeSpan(s, kt)
	if err != nil {
		return err
	}
	end, err := streamkey.StreamSchedByTimeKey(s, kt, now, math.MaxUint64)
	if err != nil {
		return err
	}
	return t.LookupRange(span.Start, end, func(key, _ []byte) error {
		_, _, at, seq, err := streamkey.DecodeStreamSchedByTimeKey(key)
		if err != nil {
			return err
		}
		take(d.scheduled, s, 1)
		d.becomeVisible(s, at, seq)
		return nil
	})
}
