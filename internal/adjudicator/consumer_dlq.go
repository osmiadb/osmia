package adjudicator

import (
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// consumerDLQ decides dead-letter queue writes, redrives, deletes, and size,
// age, and per-tenant quota enforcement during a run.
//
//exhaustruct:enforce
type consumerDLQ struct {
	core  *consumerDecider
	holds *consumerHolds
	comp  *consumerCompleted
}

// dlqEvictPrefetch says whether the caller already ran shard-wide eviction
// prefetch for the current batch.
type dlqEvictPrefetch uint8

const (
	evictPrefetchHere dlqEvictPrefetch = iota
	evictPrefetchedByBatch
)

// toDLQ moves the event id of t, a tenant of c, in process in the band b
// with the record f, to the DLQ of c. The DLQ holds its position: an event
// of the band out of the Stream holds it already. An event of a Queue
// leaves the Queue.
func (d *consumerDLQ) toDLQ(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight, reason consumerkey.DeadLetterReason, prefetch dlqEvictPrefetch) kvstage.Step[struct{}] {
	if _, ab, ok := d.core.removeActive(c, t, b, id, f).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	switch b {
	case consumerkey.BandOutOfStream:
		size := uint64(f.Event.Size)
		if t.stats.OutOfStreamBytes < size || c.meta.ShardOutOfStreamBytes < size {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d moves an event out of the Stream of %d bytes to its DLQ, and its counts do not hold it", c.id, size))
		}
		t.stats.OutOfStreamBytes -= size
		c.meta.ShardOutOfStreamBytes -= size
		if _, ab, ok := d.holds.moveHold(c, t, consumerkey.HeldByOutOfStream, consumerkey.HeldByDLQ, uint64(f.Event.Pos)).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	case consumerkey.BandInStream:
		if _, ab, ok := d.holds.hold(c, t, consumerkey.HeldByDLQ, uint64(f.Event.Pos)).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		switch {
		case c.def.IsQueue:
			if _, ab, ok := d.core.queueLeave(c, t, f.Event, false).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
		case f.FromRedrive:
			if err := d.holds.dropRedriven(c, t, f.Event); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		}
	}
	rec := consumerkey.ConsumerDeadLetter{
		Event: f.Event, Reason: reason, LastError: f.LastError,
		DeliverCount: f.DeliverCount, DeferCount: f.DeferCount, RedriveCount: f.RedriveCount,
	}
	if err := d.putDeadLetter(c, t, id, rec); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	c.counts.deadLettered(reason)
	if _, ab, ok := d.enforceDLQLimits(c, t, prefetch).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	outcome, err := completedOutcomeOf(reason)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return d.comp.record(c, t, id, f, outcome)
}

// deadLettered counts one more event that moved to the DLQ for reason.
func (n *ConsumerCounts) deadLettered(reason consumerkey.DeadLetterReason) {
	switch reason {
	case consumerkey.DeadLetterTerm:
		n.DeadLetteredTerm++
	case consumerkey.DeadLetterMaxDefer:
		n.DeadLetteredMaxDefer++
	case consumerkey.DeadLetterMaxDeliver:
		n.DeadLetteredMaxDeliver++
	}
}

// enforceDLQLimits applies the limits of the size of the DLQ of c after an
// event of t, one of its tenants, entered it: first the
// dead_letter_max_bytes_per_tenant of t, which deletes the oldest events of
// t alone, and then the dead_letter_max_bytes of the shard, which deletes the
// oldest events of every tenant. The two delete at most maxConsumerChanges
// events together.
func (d *consumerDLQ) enforceDLQLimits(c *runConsumer, t *runCTenant, prefetch dlqEvictPrefetch) kvstage.Step[struct{}] {
	n, ab, ok := d.enforceTenantDLQSize(c, t, maxConsumerChanges).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	return d.enforceDLQSize(c, maxConsumerChanges-n, prefetch)
}

// putDeadLetter writes the event id of t, a tenant of c, with the record rec
// in the DLQ at the entry date, whose position the DLQ holds: its key, its
// keys by event ID and by ordering key, and the key of the oldest event of
// the DLQ of t when it is the first or earlier than the oldest, and counts it. The caller then applies
// the limits of the DLQ (enforceDLQLimits), which raise the bound of the
// bytes of each tenant to the bytes of t.
func (d *consumerDLQ) putDeadLetter(c *runConsumer, t *runCTenant, id [16]byte, rec consumerkey.ConsumerDeadLetter) error {
	at := d.core.now
	key, err := consumerkey.ConsumerDLQKey(c.id, t.tenant, at, id)
	if err != nil {
		return err
	}
	byID, err := consumerkey.ConsumerDLQByIDKey(c.id, t.tenant, id)
	if err != nil {
		return err
	}
	value := consumerkey.EncodeConsumerDeadLetter(rec)
	d.core.kv.PutConflict(key, value, false)
	t.dlq().Insert(key, value)
	d.core.kv.PutConflict(byID, consumerkey.EncodeConsumerTimeValue(at), false)
	if orderingKey, ok := rec.Event.OrderingKey.Get(); ok {
		byOrd, err := consumerkey.ConsumerDLQByOrdKey(c.id, t.tenant, orderingKey, at, id)
		if err != nil {
			return err
		}
		d.core.kv.PutConflict(byOrd, []byte{}, false)
	}
	if t.stats.DLQCount == 0 || at < t.stats.OldestDLQAt {
		if t.stats.DLQCount > 0 {
			oldAge, err := consumerkey.ConsumerDLQAgeKey(c.id, t.stats.OldestDLQAt, t.tenant)
			if err != nil {
				return err
			}
			d.core.kv.DelConflict(oldAge)
			c.dlq.age.Remove(oldAge)
		}
		t.stats.OldestDLQAt = at
		age, err := consumerkey.ConsumerDLQAgeKey(c.id, at, t.tenant)
		if err != nil {
			return err
		}
		d.core.kv.PutConflict(age, []byte{}, false)
		c.dlq.age.Insert(age, []byte{})
		if maxAge, ok := c.def.DeadLetterMaxAge.Get(); ok && at <= ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
			d.core.leave(DeadlineDLQAge, at.Add(maxAge))
		}
	}
	size := uint64(rec.Event.Size)
	t.stats.DLQCount++
	t.stats.DLQBytes += size
	c.meta.ShardDLQCount++
	c.meta.ShardDLQBytes += size
	d.core.putMeta(c)
	d.core.putCStats(c, t)
	return nil
}

// evictDLQ deletes the oldest event of the DLQ of c, of all its tenants on
// the shard, for a limit of the DLQ. The returned kvstage.Step[bool] is false when
// the DLQ is empty.
func (d *consumerDLQ) evictDLQ(c *runConsumer) kvstage.Step[bool] {
	fkv, ab, ok := d.core.kv.First(c.dlq.age).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	kv, found := fkv.Get()
	if !found {
		return kvstage.Ready(false)
	}
	_, at, tenant, err := consumerkey.DecodeConsumerDLQAgeKey(kv.Key)
	if err != nil {
		return kvstage.Fault[bool](err)
	}
	t, ab, ok := d.core.ctenant(c, tenant).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if t.stats.DLQCount == 0 || t.stats.OldestDLQAt != at {
		return kvstage.Fault[bool](fmt.Errorf("consumer %d has an oldest event in the DLQ of a tenant that the counts of the tenant do not name", c.id))
	}
	if _, ab, ok := d.evictTenantDLQ(c, t).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	return kvstage.Ready(true)
}

// evictTenantDLQ deletes the oldest event of the DLQ of t, a tenant of c
// with events in the DLQ, for a limit of the DLQ, and writes the counts.
func (d *consumerDLQ) evictTenantDLQ(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	ffirst, ab, ok := d.core.kv.First(t.dlq()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	first, found := ffirst.Get()
	if !found {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events in its DLQ and no such key", c.id, t.stats.DLQCount))
	}
	if _, ab, ok := d.dropDLQ(c, t, first).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	c.meta.DLQDroppedCount++
	d.core.putMeta(c)
	d.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// leaveDLQ deletes the event of the DLQ of t, a tenant of c, with the key and
// the value of kv, and returns its record. It moves the key of the oldest
// event of the DLQ of t when the event was the oldest. The last SEEK of t
// left the event in the DLQ, so when that SEEK gives the event in a later
// entry, it records that the event is not to be given. The caller writes
// the counts of c and of t.
func (d *consumerDLQ) leaveDLQ(c *runConsumer, t *runCTenant, kv commitrequest.KeyValue) kvstage.Step[consumerkey.ConsumerDeadLetter] {
	_, _, at, id, err := consumerkey.DecodeConsumerDLQKey(kv.Key)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
	}
	rec, err := consumerkey.DecodeConsumerDeadLetter(kv.Value)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	byID, err := consumerkey.ConsumerDLQByIDKey(c.id, t.tenant, id)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
	}
	size := uint64(rec.Event.Size)
	if t.stats.DLQCount == 0 || t.stats.DLQBytes < size || c.meta.ShardDLQCount == 0 || c.meta.ShardDLQBytes < size {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](fmt.Errorf("consumer %d deletes an event of %d bytes from its DLQ, and its counts do not hold it", c.id, size))
	}
	d.core.kv.DelConflict(kv.Key)
	t.dlq().Remove(kv.Key)
	d.core.kv.DelConflict(byID)
	if orderingKey, ok := rec.Event.OrderingKey.Get(); ok {
		byOrd, err := consumerkey.ConsumerDLQByOrdKey(c.id, t.tenant, orderingKey, at, id)
		if err != nil {
			return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
		}
		d.core.kv.DelConflict(byOrd)
	}
	if t.stats.SeekAhead(rec.Event.Stamp, rec.Event.VisibleAt, rec.Event.Seq) {
		skip, err := consumerkey.ConsumerSeekSkipKey(c.id, t.tenant, rec.Event.Stamp, rec.Event.VisibleAt, rec.Event.Seq)
		if err != nil {
			return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
		}
		d.core.kv.PutConflict(skip, []byte{}, false)
	}
	t.stats.DLQCount--
	t.stats.DLQBytes -= size
	c.meta.ShardDLQCount--
	c.meta.ShardDLQBytes -= size
	if at != t.stats.OldestDLQAt {
		return kvstage.Ready(rec)
	}
	age, err := consumerkey.ConsumerDLQAgeKey(c.id, at, t.tenant)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
	}
	d.core.kv.DelConflict(age)
	c.dlq.age.Remove(age)
	t.stats.OldestDLQAt = 0
	if t.stats.DLQCount == 0 {
		return kvstage.Ready(rec)
	}
	fnext, ab, ok := d.core.kv.First(t.dlq()).Unwrap()
	if !ok {
		return ab.Into[consumerkey.ConsumerDeadLetter]()
	}
	next, found := fnext.Get()
	if !found {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](fmt.Errorf("consumer %d has a tenant with %d events in its DLQ and no such key", c.id, t.stats.DLQCount))
	}
	_, _, nat, _, err := consumerkey.DecodeConsumerDLQKey(next.Key)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
	}
	t.stats.OldestDLQAt = nat
	nage, err := consumerkey.ConsumerDLQAgeKey(c.id, nat, t.tenant)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerDeadLetter](err)
	}
	d.core.kv.PutConflict(nage, []byte{}, false)
	c.dlq.age.Insert(nage, []byte{})
	return kvstage.Ready(rec)
}

// dropDLQ deletes the event of the DLQ of t, a tenant of c, with the key and
// the value of kv, as leaveDLQ does, and the position of the event in the
// Stream layer when nothing holds it any longer. The caller writes the
// counts of c and of t.
func (d *consumerDLQ) dropDLQ(c *runConsumer, t *runCTenant, kv commitrequest.KeyValue) kvstage.Step[struct{}] {
	rec, ab, ok := d.leaveDLQ(c, t, kv).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	free, ab, ok := d.holds.release(c, t, consumerkey.HeldByDLQ, uint64(rec.Event.Pos)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !free {
		return kvstage.Ready(struct{}{})
	}
	return d.core.str.freePos(c.id, c.def.Stream, c.def.IsQueue, t.tenant, rec.Event)
}

// enforceDLQSize deletes the oldest events of the DLQ of c until the bytes
// that the limits of the DLQ count (keyspace.ConsumerShardMeta.HeldBytes)
// fit its dead_letter_max_bytes, at most limit of them. The events that came
// back from the DLQ are not settled, so the limit deletes none of them.
func (d *consumerDLQ) enforceDLQSize(c *runConsumer, limit int, prefetch dlqEvictPrefetch) kvstage.Step[struct{}] {
	if defectOn(defectIgnoresDLQMaxSize) {
		return kvstage.Ready(struct{}{})
	}
	most, ok := c.def.DeadLetterMaxSize.Get()
	if !ok || c.meta.ShardDLQCount == 0 || c.meta.HeldBytes() <= most {
		return kvstage.Ready(struct{}{})
	}
	if limit <= 0 {
		d.core.setMore(true)
		return kvstage.Ready(struct{}{})
	}
	if prefetch == evictPrefetchHere {
		if _, ab, ok := d.prefetchShardEvictions(c, limit, opt.None[ids.EpochMicros](), opt.Some(c.meta.HeldBytes()-most)).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	over := func() bool {
		return c.meta.ShardDLQCount > 0 && c.meta.HeldBytes() > most
	}
	for n := 0; over(); n++ {
		if n == limit {
			d.core.setMore(true)
			return kvstage.Ready(struct{}{})
		}
		found, ab, ok := d.evictDLQ(c).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if !found {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has %d events in its DLQ on the shard and no oldest event", c.id, c.meta.ShardDLQCount))
		}
	}
	return kvstage.Ready(struct{}{})
}

// enforceDLQAge deletes the events of the DLQ of c that are older than its
// dead_letter_max_age, at most limit of them. It leaves the time at which
// the oldest event that stays becomes that old. Before the run, a reader of
// the first key of the ages sees only the oldest age of all the tenants.
// The DLQ keeps the age of the oldest event of each tenant only, so the age
// of the next event of a tenant whose oldest event the run deletes enters
// the state only with the run.
func (d *consumerDLQ) enforceDLQAge(c *runConsumer, limit int) kvstage.Step[struct{}] {
	maxAge, ok := c.def.DeadLetterMaxAge.Get()
	if !ok || d.core.deletable < ids.EpochMicros(math.MinInt64).Add(maxAge) {
		return kvstage.Ready(struct{}{})
	}
	cutoff := d.core.deletable.Sub(maxAge)
	if limit > 0 {
		if _, ab, ok := d.prefetchShardEvictions(c, limit, opt.Some(cutoff), opt.None[uint64]()).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	for n := 0; ; n++ {
		fkv, ab, ok := d.core.kv.First(c.dlq.age).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			return kvstage.Ready(struct{}{})
		}
		_, at, _, err := consumerkey.DecodeConsumerDLQAgeKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if at > cutoff {
			if at <= ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
				d.core.leave(DeadlineDLQAge, at.Add(maxAge))
			}
			return kvstage.Ready(struct{}{})
		}
		if n == limit {
			d.core.setMore(true)
			return kvstage.Ready(struct{}{})
		}
		if _, ab, ok := d.evictDLQ(c).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
}

// deadLetters returns the key and the value of each event items names in
// the DLQ of t, a tenant of c, in the order of items, or an empty KeyValue
// for an event that is not there. It reads every key before it returns, so
// that a run that misses keys reads them all at once.
func (d *consumerDLQ) deadLetters(c *runConsumer, t *runCTenant, items []commitrequest.DeadLetter) kvstage.Step[[]commitrequest.KeyValue] {
	kvs := make([]commitrequest.KeyValue, len(items))
	var g kvstage.PreloadGather
	for i, it := range items {
		key, err := consumerkey.ConsumerDLQKey(c.id, t.tenant, it.DeadLetteredAt, it.EventID)
		if err != nil {
			return kvstage.Fault[[]commitrequest.KeyValue](err)
		}
		val, ab, ok := kvstage.Gather(&g, d.core.kv.Lookup(key))
		if !ok {
			if ab.IsFault() {
				return ab.Into[[]commitrequest.KeyValue]()
			}
			continue
		}
		if v, found := val.Get(); found {
			kvs[i] = commitrequest.KeyValue{Key: key, Value: v}
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[[]commitrequest.KeyValue]()
	}
	return kvstage.Ready(kvs)
}

// redrive moves the events of op from the DLQ back to the events that wait
// for a delivery, as one REDRIVE does. They take places after every event of
// the tenant that waits for a delivery, in the order of seq: the effective
// visible time of the commit, or the last place of the tenant when that is
// later, with the next enqueue_seqs after the places at that time. Their
// deliveries and DEFERs start again from 0, and they keep the last reason.
//
// An event whose Stream still has it goes to the band in the Stream, which
// a SEEK replaces, and the key of its position among the events that came
// back from the DLQ says so. An event that the Stream no longer has, or that
// the DLQ took with no delivery, goes to the band out of the Stream, and
// holds its position. Both kinds of events of a Consumer stay in the bytes
// that the limits of its DLQ count until they are settled, so a REDRIVE does
// not change those bytes. The events of a Queue count in its size limits
// again: the REDRIVE fails with BUFFER_FULL or TENANT_QUOTA_EXCEEDED when
// they have no room.
func (d *consumerDLQ) redrive(op commitrequest.ConsumerRedrive) kvstage.Step[struct{}] {
	c, t, ab, ok := d.core.opTenant(op.Consumer, op.Stream, op.Tenant)
	if !ok {
		return ab.Into[struct{}]()
	}
	kvs, ab, ok := d.deadLetters(c, t, op.Items).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := d.prefetchHolds(c, t, kvs, false).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	type item struct {
		kv  commitrequest.KeyValue
		id  [16]byte
		rec consumerkey.ConsumerDeadLetter
	}
	var items []item
	var size uint64
	for i, kv := range kvs {
		if kv.Key == nil {
			continue
		}
		rec, err := consumerkey.DecodeConsumerDeadLetter(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		items = append(items, item{kv: kv, id: op.Items[i].EventID, rec: rec})
		size += uint64(rec.Event.Size)
	}
	slices.SortFunc(items, func(a, b item) int {
		switch {
		case a.rec.Event.Seq < b.rec.Event.Seq:
			return -1
		case a.rec.Event.Seq > b.rec.Event.Seq:
			return 1
		}
		return 0
	})
	if c.def.IsQueue && len(items) > 0 {
		if _, ab, ok := d.core.str.queueFits(c.def.Stream, t.tenant, c.def.Name, c.def.Limits, size).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	stamp, at, next := d.core.stamp, d.core.now, consumerkey.EnqueueSeq(0)
	if stamp <= t.stats.LastQueuedStamp {
		stamp, next = t.stats.LastQueuedStamp, t.stats.NextEnqueueSeq
	}
	if uint64(len(items)) > math.MaxUint64-uint64(next) {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has given every enqueue_seq at the stamp %d", c.id, stamp))
	}
	for _, it := range items {
		rec, ab, ok := d.leaveDLQ(c, t, it.kv).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		band, ab, ok := d.redriveBand(c, t, rec.Event).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		switch band {
		case consumerkey.BandOutOfStream:
			if _, ab, ok := d.holds.moveHold(c, t, consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream, uint64(rec.Event.Pos)).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			if err := addBytes(c.id, uint64(rec.Event.Size), &t.stats.OutOfStreamBytes, &c.meta.ShardOutOfStreamBytes); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		case consumerkey.BandInStream:
			if _, ab, ok := d.holds.release(c, t, consumerkey.HeldByDLQ, uint64(rec.Event.Pos)).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			if c.def.IsQueue {
				if _, ab, ok := d.core.str.queueEnter(c.def.Stream, t.tenant, rec.Event).Unwrap(); !ok {
					return ab.Into[struct{}]()
				}
				if c.def.Limits.IsSchedule && defectOn(defectRedriveOrManualBlocks) {
					if _, ab, ok := d.core.sch.blockingTick(c.id, it.id, rec.Event.Seq).Unwrap(); !ok {
						return ab.Into[struct{}]()
					}
				}
			} else {
				marker, err := consumerkey.ConsumerRedrivePosKey(c.id, t.tenant, rec.Event.Pos)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				d.core.kv.PutConflict(marker, []byte{}, false)
				if err := addBytes(c.id, uint64(rec.Event.Size), &t.stats.InStreamRedrivenBytes, &c.meta.ShardInStreamRedrivenBytes); err != nil {
					return kvstage.Fault[struct{}](err)
				}
			}
		}
		p := consumerkey.ConsumerPending{
			Event: rec.Event, RedriveCount: rec.RedriveCount + 1, FromRedrive: true, LastError: rec.LastError,
		}
		if defectOn(defectRedriveKeepsCount) {
			p.RedriveCount = rec.RedriveCount
		}
		pos := consumerkey.ConsumerQueuePos{Stamp: stamp, QueuedAt: at, EnqueueSeq: next}
		next++
		notePlace(&t.stats, pos)
		if _, ab, ok := d.core.queue(c, t, band, it.id, pos, p).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		c.meta.RedrivenCount++
	}
	d.core.putMeta(c)
	d.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// redriveBand returns the band of the event ev of t, a tenant of c, that
// comes back from the DLQ: the band in the Stream for an event of a Queue,
// and for an event that the Stream still has, and else the band out of the
// Stream.
func (d *consumerDLQ) redriveBand(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) kvstage.Step[consumerkey.ConsumerBand] {
	if c.def.IsQueue {
		return kvstage.Ready(consumerkey.BandInStream)
	}
	bySeq, err := streamkey.StreamBySeqKey(c.def.Stream, t.tenant, ev.Seq)
	if err != nil {
		return kvstage.Fault[consumerkey.ConsumerBand](err)
	}
	v, ab, ok := d.core.kv.Lookup(bySeq).Unwrap()
	if !ok {
		return ab.Into[consumerkey.ConsumerBand]()
	}
	if v.IsSome() {
		return kvstage.Ready(consumerkey.BandInStream)
	}
	return kvstage.Ready(consumerkey.BandOutOfStream)
}

// insertDLQ puts the event of op in the DLQ of its Consumer, as one row of
// INSERT INTO dead_letters() does: the event gets the next sequence number
// and the next position of the Stream, the commit time as its times, and
// the DLQ alone holds its position. No index of the Stream has it, so no
// Consumer delivers it, a SEEK does not give it, and a Queue does not count
// it in its size limits. It fails with VALUE_OUT_OF_RANGE when the stream
// has given every sequence number.
func (d *consumerDLQ) insertDLQ(op commitrequest.ConsumerInsertDLQ) kvstage.Step[struct{}] {
	var initG kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&initG, d.core.str.preloadAllocSeq(op.Stream)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	c, step := d.core.consumerOf(op.Consumer, op.Stream)
	hasC, ab, ok := kvstage.Gather(&initG, step)
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := initG.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if !hasC {
		c = nil
	}
	if err := opConsumer(c, op.Consumer, op.Stream); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if c.def.Limits.IsSchedule || op.Event.HasTick {
		return kvstage.Fault[struct{}](fmt.Errorf("an INSERT INTO dead_letters() of the consumer %d puts an event that is a tick: %v, in a DLQ of a schedule: %v; only ticks come to a schedule, by its firings", op.Consumer, op.Event.HasTick, c.def.Limits.IsSchedule))
	}
	ev := op.Event
	t, ab, ok := d.core.ctenant(c, tenantOf(ev.HasTenant, uint64(ev.TenantTypeID), ev.Tenant)).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	alloc, ab, ok := d.core.str.allocSeq(op.Stream, &ev).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	d.core.ensureMeta(c)
	rec := consumerkey.ConsumerDeadLetter{
		Event: consumerkey.ConsumerEvent{
			StreamEventRef: alloc.ref, Seq: alloc.seq, Stamp: d.core.stamp, EmittedAt: d.core.now, VisibleAt: d.core.now,
			OrderingKey: optionalOf(ev.HasOrderingKey, ev.OrderingKey.Raw()),
		},
		Reason: op.Reason, LastError: op.LastError,
		DeliverCount: op.DeliverCount, DeferCount: op.DeferCount, RedriveCount: op.RedriveCount,
	}
	if _, ab, ok := d.holds.hold(c, t, consumerkey.HeldByDLQ, uint64(alloc.ref.Pos)).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if err := d.putDeadLetter(c, t, ev.EventID, rec); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return d.enforceDLQLimits(c, t, evictPrefetchHere)
}

// deleteDLQ deletes the events of op from the DLQ, as one DELETE FROM
// dead_letters() does, with the position of each event in the Stream layer
// that nothing holds any longer.
func (d *consumerDLQ) deleteDLQ(op commitrequest.ConsumerDeleteDLQ) kvstage.Step[struct{}] {
	c, t, ab, ok := d.core.opTenant(op.Consumer, op.Stream, op.Tenant)
	if !ok {
		return ab.Into[struct{}]()
	}
	kvs, ab, ok := d.deadLetters(c, t, op.Items).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := d.prefetchHolds(c, t, kvs, true).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	for _, kv := range kvs {
		if kv.Key == nil {
			continue
		}
		if _, ab, ok := d.dropDLQ(c, t, kv).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	d.core.putMeta(c)
	d.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}
