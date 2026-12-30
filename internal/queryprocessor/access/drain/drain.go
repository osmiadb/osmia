// Package drain checks whether a tenant has unfinished events before
// PURGE TENANT without FORCE removes it.
//
// A PURGE TENANT without FORCE removes a tenant only when the tenant has no
// event that is not finished, as commitrequest.TenantDrain counts them. The
// Adjudicator decides it at the commit, on the state of the commit after
// the operations of the transaction before the PURGE TENANT, and the
// statement checks it too, on the state at the time of the transaction, so
// that a dry run and a statement of an interactive transaction before its
// commit fail as the commit would at that time.
//
// Check counts the events of the tenant at the snapshot of the transaction,
// in the Consumers, the Queues, and the Streams of its tenant type and in
// its outbox. A scheduled event whose visible_at is at or before the time
// of the transaction is visible at that time, as the commit makes it
// visible before the operations of the transaction: it waits for its Queue,
// or for each Consumer of its Stream that takes it. Check then applies the
// uncommitted operations of the transaction before the PURGE TENANT in
// their order: an earlier PURGE TENANT [FORCE] and a TRUNCATE STREAM or
// TRUNCATE QUEUE remove what they remove, an EMIT ASYNC INTO adds an event
// to the outbox, an EMIT adds an event that is scheduled at the time of the
// transaction or else waits for its Queue or for each Consumer of its
// Stream that takes it, INSERT INTO dead_letters() adds an event to a DLQ,
// DELETE FROM dead_letters() and REDRIVE take the events that they name
// from a DLQ, REDRIVE gives them back to their Consumer, an ACK finishes
// its event, a TERM moves a waiting event to the DLQ, and a CANCEL removes
// its event. An EMIT and an INSERT INTO dead_letters() each take the next
// sequence number of their Stream. The receipts of an ACK, a TERM, and a
// CANCEL count as valid: a commit with a receipt that is not fails anyway.
//
// A NAK, a DEFER, and a SEEK of the tenant have an effect that Check does
// not know: a NAK or a DEFER moves its event to the DLQ or not by the
// counts of its deliveries, and a SEEK gives the Consumer the events after
// its place. After one of them, Check skips the failure and the commit
// decides, until a later PURGE TENANT FORCE of the tenant removes its
// effect. A PURGE TENANT without FORCE does not: the commit can fail at it.
// The reads of the counts are no reads of the transaction: PURGE TENANT
// reads no range.
package drain

import (
	"fmt"
	"math"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Reader reads the transaction liveness, transaction time, and snapshot
// state (with buffered writes overlaid) without recording OCC reads.
type Reader interface {
	CheckLive() error
	Time() time.Time
	Lookup(key []byte) ([]byte, bool, error)
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
}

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
	return c.queue || c.stats.TakesVisible(c.meta, math.MaxInt64, at, ids.StreamSeq(seq))
}

// drainState is the events of a tenant that are not finished, as the
// statement of a PURGE TENANT counts them: by Consumer or Queue, by Stream
// or Queue, and in the outbox. A count does not go below 0. nextSeq is the
// sequence number of the next event of each Stream, and unsure is true
// after an operation whose effect Check does not know.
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
	return dberr.NewMsg(reasons.TenantNotDrained, dberr.Sprintf("the tenant has %d events of the kind %s that are not finished, so PURGE TENANT does not remove it; finish them first, or write PURGE TENANT FORCE to remove them too", n, dberr.IdentOf(category)),
		dberr.FieldIdent(reasons.MetadataPendingCategory, dberr.IdentOf(category)),
		dberr.FieldUint(reasons.MetadataPendingCount, n))
}

// Check fails with TENANT_NOT_DRAINED when the tenant tn has events that are
// not finished, as the statement of a PURGE TENANT counts them at the
// snapshot of r with catalog c after ops. It returns nil when an operation
// of ops has an effect that only the commit knows.
func Check(r Reader, c catalog.Reader, ops []txn.DrainOp, tn tenant.Key) error {
	if err := r.CheckLive(); err != nil {
		return err
	}
	now := ids.EpochMicrosOf(r.Time())
	d, err := snapshotDrain(r, c, tn, now)
	if err != nil {
		return err
	}
	kt := txn.KeyTenant(tn)
	cases := txn.DrainOpCases[struct{}]{
		Purge: func(op txn.DrainPurge) struct{} {
			if op.Tenant == tn {
				d.clear()
				// The drain check of a PURGE TENANT without FORCE can fail
				// at the commit on the effect that the statement does not
				// know, so only a FORCE removes that effect.
				if op.Force {
					d.unsure = false
				}
			}
			return struct{}{}
		},
		Truncate: func(op txn.DrainTruncate) struct{} {
			if op.Tenant == tn {
				d.truncate(op.Stream)
			}
			return struct{}{}
		},
		EmitAsync: func(op txn.DrainEmitAsync) struct{} {
			if op.Src == kt {
				d.outbox++
			}
			return struct{}{}
		},
		Emit: func(op txn.DrainEmit) struct{} {
			seq := d.nextSeq[op.Stream]
			d.nextSeq[op.Stream]++
			if op.Tenant != kt {
				return struct{}{}
			}
			if op.MayBeScheduled {
				d.scheduled[op.Stream]++
				return struct{}{}
			}
			d.becomeVisible(op.Stream, now, seq)
			return struct{}{}
		},
		InsertDLQ: func(op txn.DrainInsertDLQ) struct{} {
			d.nextSeq[op.Stream]++
			if op.Tenant == kt {
				d.dlq[op.Consumer]++
			}
			return struct{}{}
		},
		DeleteDLQ: func(op txn.DrainDeleteDLQ) struct{} {
			if op.Tenant == kt {
				take(d.dlq, op.Consumer, op.Count)
			}
			return struct{}{}
		},
		Redrive: func(op txn.DrainRedrive) struct{} {
			if op.Tenant == kt {
				n := min(d.dlq[op.Consumer], op.Count)
				take(d.dlq, op.Consumer, n)
				d.pending[op.Consumer] += n
			}
			return struct{}{}
		},
		Cancel: func(op txn.DrainCancel) struct{} {
			if op.Tenant == kt {
				take(d.scheduled, op.Stream, 1)
			}
			return struct{}{}
		},
		Settle: func(op txn.DrainSettle) struct{} {
			if op.Tenant != kt {
				return struct{}{}
			}
			switch op.Action {
			case commitrequest.SettleAck:
				take(d.pending, op.Consumer, 1)
			case commitrequest.SettleTerm:
				// With no waiting event, the receipt is not valid and the
				// commit fails, so the TERM puts nothing in the DLQ.
				if d.pending[op.Consumer] > 0 {
					d.pending[op.Consumer]--
					d.dlq[op.Consumer]++
				}
			case commitrequest.SettleExtend:
			case commitrequest.SettleNak, commitrequest.SettleDefer:
				d.unsure = true
			}
			return struct{}{}
		},
		Seek: func(op txn.DrainSeek) struct{} {
			if op.Tenant == kt {
				d.unsure = true
			}
			return struct{}{}
		},
	}
	for _, op := range ops {
		txn.MatchDrainOp(op, cases)
	}
	if d.unsure {
		return nil
	}
	return notDrained(d.drain())
}

// snapshotDrain returns the events of the tenant tn that are not finished
// at the snapshot of r and the time now, in the Consumers, the Queues, and
// the Streams of its tenant type in catalog c, and in its outbox. It
// records no read.
func snapshotDrain(r Reader, c catalog.Reader, tn tenant.Key, now ids.EpochMicros) (*drainState, error) {
	span := keyspace.DescriptorSpan()
	var objIDs []catalog.ObjectID
	if err := r.LookupRange(span.Start, span.End, func(key, _ []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		objIDs = append(objIDs, id)
		return nil
	}); err != nil {
		return nil, err
	}
	var (
		streams   []*catalog.Stream
		queues    []*catalog.Queue
		consumers []*catalog.Consumer
	)
	for _, id := range objIDs {
		desc, found, err := c.Descriptor(id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("the object %d has a descriptor key, and the catalog has no definition of it", id)
		}
		switch desc := desc.(type) {
		case *catalog.Stream:
			streams = append(streams, desc)
		case *catalog.Queue:
			queues = append(queues, desc)
		case *catalog.Consumer:
			consumers = append(consumers, desc)
		}
	}
	typeID, kt := tn.TypeID(), txn.KeyTenant(tn)
	d := &drainState{
		pending:   map[catalog.ObjectID]uint64{},
		dlq:       map[catalog.ObjectID]uint64{},
		scheduled: map[catalog.ObjectID]uint64{},
		nextSeq:   map[catalog.ObjectID]uint64{},
	}
	var events []catalog.ObjectID
	for _, s := range streams {
		if s.Schema.TenantType == typeID {
			events = append(events, s.ID)
		}
	}
	for _, q := range queues {
		if q.Schema.TenantType == typeID {
			events = append(events, q.ID)
			d.consumers = append(d.consumers, &drainConsumer{id: q.ID, stream: q.ID, queue: true})
		}
	}
	ofType := map[catalog.ObjectID]bool{}
	for _, s := range streams {
		ofType[s.ID] = s.Schema.TenantType == typeID
	}
	for _, cons := range consumers {
		if !ofType[cons.Stream] {
			continue
		}
		meta, err := consumerMeta(r, cons)
		if err != nil {
			return nil, err
		}
		d.consumers = append(d.consumers, &drainConsumer{id: cons.ID, stream: cons.Stream, meta: meta})
	}
	for _, cons := range d.consumers {
		key, err := consumerkey.ConsumerTenantStatsKey(cons.id, kt)
		if err != nil {
			return nil, err
		}
		v, found, err := r.Lookup(key)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if cons.stats, err = consumerkey.DecodeConsumerTenantStats(v); err != nil {
			return nil, err
		}
		d.pending[cons.id] = cons.stats.PendingCount() + cons.stats.InProcess()
		d.dlq[cons.id] = cons.stats.DLQCount
	}
	for _, s := range events {
		v, found, err := r.Lookup(streamkey.StreamShardStatsKey(s))
		if err != nil {
			return nil, err
		}
		d.nextSeq[s] = 1
		if found {
			shard, err := streamkey.DecodeStreamShardStats(v)
			if err != nil {
				return nil, err
			}
			d.nextSeq[s] = uint64(shard.NextSeq)
		}
		key, err := streamkey.StreamTenantStatsKey(s, kt)
		if err != nil {
			return nil, err
		}
		v, found, err = r.Lookup(key)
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
			if err := promoteDue(r, d, s, kt, now); err != nil {
				return nil, err
			}
		}
	}
	key, err := outboxkey.OutboxSenderStatsKey(kt)
	if err != nil {
		return nil, err
	}
	v, found, err := r.Lookup(key)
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
// Stream at the snapshot of r: the state that the shard holds, or else the
// initial state from c's committed definition.
func consumerMeta(r Reader, c *catalog.Consumer) (consumerkey.ConsumerShardMeta, error) {
	v, found, err := r.Lookup(consumerkey.ConsumerShardMetaKey(c.ID))
	if err != nil {
		return consumerkey.ConsumerShardMeta{}, err
	}
	if found {
		return consumerkey.DecodeConsumerShardMeta(v)
	}
	var meta consumerkey.ConsumerShardMeta
	var metaErr error
	catalog.MatchConsumerStart(c.Start, catalog.ConsumerStartCases[struct{}]{
		Latest: func(catalog.StartLatest) struct{} {
			meta = consumerkey.ConsumerShardMeta{StartVisibleAt: math.MaxInt64, LatestMode: true}
			return struct{}{}
		},
		Time: func(catalog.StartTime) struct{} {
			at, takesLater, err := c.CommittedStartTime()
			if err != nil {
				metaErr = err
				return struct{}{}
			}
			meta = consumerkey.ConsumerShardMeta{StartVisibleAt: at, LatestMode: takesLater}
			return struct{}{}
		},
		Earliest: func(catalog.StartEarliest) struct{} {
			meta = consumerkey.ConsumerShardMeta{StartVisibleAt: math.MinInt64}
			return struct{}{}
		},
	})
	return meta, metaErr
}

// promoteDue makes the scheduled events of the tenant kt in the Stream or
// the Queue s whose visible_at is at or before now visible in d. No event
// has the largest sequence number, so the key of now and that number
// bounds the events that are due.
func promoteDue(r Reader, d *drainState, s catalog.ObjectID, kt keyspace.Tenant, now ids.EpochMicros) error {
	span, err := streamkey.StreamSchedByTimeSpan(s, kt)
	if err != nil {
		return err
	}
	end, err := streamkey.StreamSchedByTimeKey(s, kt, now, math.MaxUint64)
	if err != nil {
		return err
	}
	return r.LookupRange(span.Start, end, func(key, _ []byte) error {
		_, _, at, seq, err := streamkey.DecodeStreamSchedByTimeKey(key)
		if err != nil {
			return err
		}
		take(d.scheduled, s, 1)
		d.becomeVisible(s, at, uint64(seq))
		return nil
	})
}
