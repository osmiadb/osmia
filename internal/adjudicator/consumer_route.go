package adjudicator

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
)

// routeVisible gives the event that became visible, of t, a tenant of s, to
// each Consumer of s that takes it (takesVisible): it waits for a delivery
// by each. The event has the key key by visible_at and the value v.
func (r *streamRun) routeVisible(s *runStream, t *runTenant, key []byte, v streamkey.StreamByVisibleAtValue) bool {
	consumers, found := r.con.set.Stream(s.id)
	if !found {
		return true
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		r.err = err
		return false
	}
	for _, id := range consumers {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false
		}
		if c == nil || c.sched.dropping {
			continue
		}
		r.ensureMeta(c)
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false
		}
		if c.takesVisible(ct, ev) && !r.addPending(c, ct, v.EventID, ev) {
			return false
		}
	}
	return true
}

// routeQueue makes the event ev of t, a tenant of the Queue s, with the
// event ID id, that became visible wait for a delivery by the Queue, and
// counts its bytes in the size limits of the Queue. The Stream of a Queue
// has no key of a visible event.
func (r *streamRun) routeQueue(s *runStream, t *runTenant, id [16]byte, ev consumerkey.ConsumerEvent) bool {
	c, ok := r.consumerOf(s.id, s.id)
	if !ok {
		return false
	}
	if c == nil || !c.queue {
		r.err = fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", s.id)
		return false
	}
	size := uint64(ev.Size)
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	t.stats.VisibleCount++
	t.stats.VisibleBytes += size
	r.ensureMeta(c)
	ct, ok := r.ctenant(c, t.tenant)
	if !ok {
		return false
	}
	return r.addPending(c, ct, id, ev)
}

// purgeConsumers deletes the state of each Consumer of s that is in the
// band in the Stream for the event that the limits of s delete: the event of
// t with the key key by visible_at and the value v. Its receipt is no longer
// valid, and its ordering key no longer stops the events after it. An event
// that came back from the DLQ moves to the band out of the Stream instead,
// with its state. held is true when a Consumer still holds the position of
// the event: in its DLQ, or in its band out of the Stream.
func (r *streamRun) purgeConsumers(s *runStream, t *runTenant, key []byte, v streamkey.StreamByVisibleAtValue) (held, ok bool) {
	consumers, found := r.con.set.Stream(s.id)
	if !found {
		return false, true
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		r.err = err
		return false, false
	}
	for _, id := range consumers {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false, false
		}
		if c == nil || !c.metaHas {
			continue
		}
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false, false
		}
		if !ct.has {
			continue
		}
		dropped, h, ok := r.dropEventState(c, ct, v.EventID, ev)
		if !ok {
			return false, false
		}
		held = held || h
		if dropped {
			c.meta.DroppedUnconsumedCount++
			r.putMeta(c)
		}
	}
	return held, true
}

// dropEventState deletes the state of the event ev with the ID id of t, a
// tenant of c, in the band in the Stream, when the Stream deletes the event:
// the event waits for a delivery, or is in process. dropped is true when it
// had such state. An event that came back from the DLQ moves to the band
// out of the Stream (migrate). held is true when an event of c holds the
// position of the event: in the DLQ, or in the band out of the Stream.
//
// The key of an event that became visible and waits for a delivery is the
// key of its place by visible_at and seq, so the event alone gives it. An
// event that came back from the DLQ has the key of the position of the
// event among the events that came back while the Stream has them.
func (r *streamRun) dropEventState(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent) (dropped, held, ok bool) {
	marker, err := consumerkey.ConsumerRedrivePosKey(c.id, t.tenant, ev.Pos)
	if err != nil {
		r.err = err
		return false, false, false
	}
	_, redriven, ok := r.kv.lookup(marker)
	if !ok {
		return false, false, false
	}
	if redriven {
		return false, true, r.migrate(c, t, id, ev, marker)
	}
	in := consumerkey.BandInStream
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, in, consumerkey.VisibleQueuePos(ev), id)
	if err != nil {
		r.err = err
		return false, false, false
	}
	_, found, ok := r.kv.lookup(pkey)
	if !ok {
		return false, false, false
	}
	if found {
		if !r.removePending(c, t, in, pkey, ev.VisibleAt, ev, false) {
			return false, false, false
		}
		dropped = true
	} else {
		f, found, ok := r.activeIn(c, t, in, id)
		if !ok {
			return false, false, false
		}
		if found {
			if !r.removeActive(c, t, in, id, f) {
				return false, false, false
			}
			dropped = true
		}
	}
	if t.stats.HeldCount > 0 {
		h, ok := r.holds(c.id, t.tenant, ev.Pos)
		if !ok {
			return false, false, false
		}
		held = h
	}
	return dropped, held, true
}

// migrate moves the state of the event ev with the ID id of t, a tenant of
// c, which came back from the DLQ while the Stream had it, from the band in
// the Stream to the band out of the Stream, as the Stream deletes the event:
// its place, its state, and the ordering key that it holds stay, and it
// holds its position itself. Its bytes move from the events that came back
// from the DLQ while the Stream had them to the band out of the Stream, so
// the bytes that the limits of the DLQ of c count stay. marker is the key of its position among the events that
// came back from the DLQ while the Stream has them.
func (r *streamRun) migrate(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent, marker []byte) bool {
	in, out := consumerkey.BandInStream, consumerkey.BandOutOfStream
	ukey, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, in, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	uv, found, ok := r.kv.lookup(ukey)
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("consumer %d has an event that came back from the DLQ and is not among its events that are not settled", c.id)
		return false
	}
	u, err := consumerkey.DecodeConsumerUnsettled(uv)
	if err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return false
	}
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, in, u.Place, id)
	if err != nil {
		r.err = err
		return false
	}
	pv, found, ok := r.kv.lookup(pkey)
	if !ok {
		return false
	}
	if found {
		p, err := consumerkey.DecodeConsumerPending(pv)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return false
		}
		if !r.queue(c, t, out, id, u.Place, p) || !r.removePending(c, t, in, pkey, u.Place.QueuedAt, ev, false) {
			return false
		}
	} else {
		f, found, ok := r.activeIn(c, t, in, id)
		if !ok {
			return false
		}
		if !found {
			r.err = fmt.Errorf("consumer %d has an event that came back from the DLQ with no state in the band in the Stream", c.id)
			return false
		}
		lockHeld := false
		if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
			lock := r.lockOf(c, t, in, orderingKey)
			if lock == nil {
				return false
			}
			v, found, ok := r.kv.lookup(lock)
			if !ok {
				return false
			}
			lockHeld = found && bytes.Equal(v, id[:])
		}
		if !r.putActive(c, t, out, id, f, nil) || !r.putUnsettled(c, t, out, id, f.Event, f.Place) || !r.removeActive(c, t, in, id, f) {
			return false
		}
		if lockHeld {
			orderingKey, _ := f.Event.OrderingKey.Get()
			lock := r.lockOf(c, t, out, orderingKey)
			if lock == nil {
				return false
			}
			r.cput(lock, streamkey.EncodeStreamEventIDValue(id))
			t.stats.OutOfStream.BlockedKeyCount++
		}
	}
	r.cdel(marker)
	if !r.hold(c, t, consumerkey.HeldByOutOfStream, ev.Pos) {
		return false
	}
	size := uint64(ev.Size)
	if !r.subRedriven(c, t, size) || !r.addBytes(c, size, &t.stats.OutOfStreamBytes, &c.meta.ShardOutOfStreamBytes) {
		return false
	}
	r.putMeta(c)
	r.putCStats(c, t)
	return true
}

// truncateConsumers deletes the state of each Consumer of s for the tenant
// t, whose events the run deletes: one range for each Consumer, the keys of
// the oldest event in its DLQ and of its earliest waiting event, and the key
// of the lowest position that it holds. The receipts of its deliveries are
// no longer valid.
func (r *streamRun) truncateConsumers(s *runStream, t *runTenant) bool {
	ids, found := r.con.set.Stream(s.id)
	if !found {
		return true
	}
	for _, id := range ids {
		c, ok := r.consumerOf(id, s.id)
		if !ok {
			return false
		}
		if c == nil || !c.metaHas {
			continue
		}
		ct, ok := r.ctenant(c, t.tenant)
		if !ok {
			return false
		}
		if !r.deleteCTenant(c, ct) {
			return false
		}
	}
	return true
}

// deleteCTenant deletes the state of c for the tenant t with one range, and
// the keys under the keys of the shard and of the Stream that name t. The
// deadlines that the run gave the deliveries of t before end with them.
func (r *streamRun) deleteCTenant(c *runConsumer, t *runCTenant) bool {
	st := t.stats
	if t.has {
		delivering := st.Of(consumerkey.StateDelivering)
		if c.meta.ShardDeliveringCount < delivering || c.meta.ShardInProcessCount < st.InProcess() || c.meta.ShardDLQCount < st.DLQCount ||
			c.meta.ShardDLQBytes < st.DLQBytes || c.meta.ShardOutOfStreamBytes < st.OutOfStreamBytes || c.meta.ShardInStreamRedrivenBytes < st.InStreamRedrivenBytes {
			r.err = fmt.Errorf("consumer %d has fewer events on the shard than a tenant has", c.id)
			return false
		}
		c.meta.ShardDeliveringCount -= delivering
		c.meta.ShardInProcessCount -= st.InProcess()
		c.meta.ShardDLQCount -= st.DLQCount
		c.meta.ShardDLQBytes -= st.DLQBytes
		c.meta.ShardOutOfStreamBytes -= st.OutOfStreamBytes
		c.meta.ShardInStreamRedrivenBytes -= st.InStreamRedrivenBytes
		r.putMeta(c)
		if st.DLQCount > 0 {
			age, err := consumerkey.ConsumerDLQAgeKey(c.id, st.OldestDLQAt, t.tenant)
			if err != nil {
				r.err = err
				return false
			}
			r.cdel(age)
			c.dlqAge.Remove(age)
		}
		if st.Waiting() > 0 && !r.moveWait(c, t, true, false, 0) {
			return false
		}
		if st.HeldCount > 0 {
			r.cdel(streamkey.StreamShardMinPosKey(c.s.id, st.MinHeldPos, streamkey.StreamOwnerConsumer(c.id)))
		}
		if st.SeekBackfill.IsSome() && !r.delSeekKey(c, t) {
			return false
		}
	}
	span := t.keys.StateSpan()
	for k := range numWindowKinds {
		t.window(k).Truncate()
		t.scans[k] = nil
	}
	t.has, t.stats = false, consumerkey.ConsumerTenantStats{}
	r.kv.clearRange(span)
	part := string(t.part)
	c.truncated[part], c.skips[part], c.touched[part], c.notify = true, nil, true, true
	c.timers = slices.DeleteFunc(c.timers, func(op timerOp) bool { return op.t != nil && op.t.part == part })
	return true
}
