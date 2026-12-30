package adjudicator

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// consumerRouter routes visible Stream events, purges/truncates Consumer
// state, migrates redriven events out of the Stream band, and detaches dropped
// Consumers during a run.
//
//exhaustruct:enforce
type consumerRouter struct {
	core  *consumerDecider
	holds *consumerHolds
	comp  *consumerCompleted
}

// routeVisible gives the event that became visible, of tenant tn of sid, to
// each Consumer of sid that takes it (takesVisible): it waits for a delivery
// by each. The event has the key key by visible_at and the value v.
func (rt *consumerRouter) routeVisible(sid logentry.StreamID, tn keyspace.Tenant, key []byte, v streamkey.StreamByVisibleAtValue) kvstage.Step[struct{}] {
	consumers, found := rt.core.set.Stream(sid)
	if !found {
		return kvstage.Ready(struct{}{})
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var g kvstage.PreloadGather
	for _, id := range consumers {
		c, step := rt.core.consumerOf(id, sid)
		hasC, ab, ok := kvstage.Gather(&g, step)
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if !hasC || c.sched.dropFence.Active() {
			continue
		}
		rt.core.ensureMeta(c)
		ct, ab, ok := kvstage.Gather(&g, rt.core.ctenant(c, tn))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if c.takesVisible(ct, ev) {
			if _, ab, ok := kvstage.Gather(&g, rt.core.addPending(c, ct, v.EventID, ev)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}

// enqueueQueueEvent makes the event ev of tenant tn of Queue sid wait for a
// delivery by the Queue.
func (rt *consumerRouter) enqueueQueueEvent(sid logentry.StreamID, tn keyspace.Tenant, id [16]byte, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	c, step := rt.core.consumerOf(sid, sid)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || !c.def.IsQueue {
		return kvstage.Fault[struct{}](fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", sid))
	}
	rt.core.ensureMeta(c)
	ct, ab, ok := rt.core.ctenant(c, tn).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	return rt.core.addPending(c, ct, id, ev)
}

// lowestQueuedPos returns the lowest position of the events of tn in Queue
// sid that are not settled.
func (rt *consumerRouter) lowestQueuedPos(sid logentry.StreamID, tn keyspace.Tenant) kvstage.Step[uint64] {
	c, step := rt.core.consumerOf(sid, sid)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	if !found {
		return kvstage.Fault[uint64](fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", sid))
	}
	ct, ab, ok := rt.core.ctenant(c, tn).Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	fkv, ab, ok := rt.core.kv.First(ct.unsettled(consumerkey.BandInStream)).Unwrap()
	if !ok {
		return ab.Into[uint64]()
	}
	kv, found := fkv.Get()
	if !found {
		return kvstage.Fault[uint64](fmt.Errorf("queue %d has a tenant with no event that is not settled", sid))
	}
	u, err := consumerkey.DecodeConsumerUnsettled(kv.Value)
	if err != nil {
		return kvstage.Fault[uint64](fmt.Errorf("queue %d: %w", sid, err))
	}
	return kvstage.Ready(uint64(u.Pos))
}

// purgeConsumers deletes the state of each Consumer of sid that is in the
// band in the Stream for the event that the limits of sid delete. It returns
// true when a Consumer still holds the position of the event.
func (rt *consumerRouter) purgeConsumers(sid logentry.StreamID, tn keyspace.Tenant, key []byte, v streamkey.StreamByVisibleAtValue) kvstage.Step[bool] {
	consumers, found := rt.core.set.Stream(sid)
	if !found {
		return kvstage.Ready(false)
	}
	ev, err := consumerEvent(key, v)
	if err != nil {
		return kvstage.Fault[bool](err)
	}
	held := false
	for _, id := range consumers {
		c, step := rt.core.consumerOf(id, sid)
		hasC, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[bool]()
		}
		if !hasC || !c.metaHas {
			continue
		}
		ct, ab, ok := rt.core.ctenant(c, tn).Unwrap()
		if !ok {
			return ab.Into[bool]()
		}
		if !ct.has {
			continue
		}
		dropped, step := rt.dropEventState(c, ct, v.EventID, ev)
		h, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[bool]()
		}
		held = held || h
		if dropped {
			c.meta.DroppedUnconsumedCount++
			rt.core.putMeta(c)
		}
	}
	return kvstage.Ready(held)
}

// dropEventState deletes the state of the event ev with the ID id of t, a
// tenant of c, in the band in the Stream, when the Stream deletes the event:
// the event waits for a delivery, or is in process. dropped is true when it
// had such state. An event that came back from the DLQ moves to the band
// out of the Stream (migrate). The returned kvstage.Step[bool] is true when an event
// of c holds the position of the event: in the DLQ, or in the band out of
// the Stream.
//
// The key of an event that became visible and waits for a delivery is the
// key of its place by visible_at and seq, so the event alone gives it. An
// event that came back from the DLQ has the key of the position of the
// event among the events that came back while the Stream has them.
func (rt *consumerRouter) dropEventState(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent) (dropped bool, step kvstage.Step[bool]) {
	marker, err := consumerkey.ConsumerRedrivePosKey(c.id, t.tenant, ev.Pos)
	if err != nil {
		return false, kvstage.Fault[bool](err)
	}
	mv, ab, ok := rt.core.kv.Lookup(marker).Unwrap()
	if !ok {
		return false, ab.Into[bool]()
	}
	if mv.IsSome() {
		if _, ab, ok := rt.migrate(c, t, id, ev, marker).Unwrap(); !ok {
			return false, ab.Into[bool]()
		}
		return false, kvstage.Ready(true)
	}
	in := consumerkey.BandInStream
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, in, consumerkey.VisibleQueuePos(ev), id)
	if err != nil {
		return false, kvstage.Fault[bool](err)
	}
	pv, ab, ok := rt.core.kv.Lookup(pkey).Unwrap()
	if !ok {
		return false, ab.Into[bool]()
	}
	if pv.IsSome() {
		if _, ab, ok := rt.core.removePending(c, t, in, pkey, ev.Stamp, ev.VisibleAt, ev, false).Unwrap(); !ok {
			return false, ab.Into[bool]()
		}
		dropped = true
	} else {
		fv, ab, ok := rt.core.activeIn(c, t, in, id).Unwrap()
		if !ok {
			return false, ab.Into[bool]()
		}
		if f, found := fv.Get(); found {
			if _, ab, ok := rt.core.removeActive(c, t, in, id, f).Unwrap(); !ok {
				return false, ab.Into[bool]()
			}
			dropped = true
		}
	}
	held := false
	if t.stats.HeldCount > 0 {
		h, ab, ok := rt.holds.holds(c.id, t.tenant, uint64(ev.Pos)).Unwrap()
		if !ok {
			return false, ab.Into[bool]()
		}
		held = h
	}
	return dropped, kvstage.Ready(held)
}

// migrate moves the state of the event ev with the ID id of t, a tenant of
// c, which came back from the DLQ while the Stream had it, from the band in
// the Stream to the band out of the Stream, as the Stream deletes the event:
// its place, its state, and the ordering key that it holds stay, and it
// holds its position itself. Its bytes move from the events that came back
// from the DLQ while the Stream had them to the band out of the Stream, so
// the bytes that the limits of the DLQ of c count stay. marker is the key of its position among the events that
// came back from the DLQ while the Stream has them.
func (rt *consumerRouter) migrate(c *runConsumer, t *runCTenant, id [16]byte, ev consumerkey.ConsumerEvent, marker []byte) kvstage.Step[struct{}] {
	in, out := consumerkey.BandInStream, consumerkey.BandOutOfStream
	ukey, err := consumerkey.ConsumerUnsettledKey(c.id, t.tenant, in, ev.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	uval, ab, ok := rt.core.kv.Lookup(ukey).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	uv, found := uval.Get()
	if !found {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has an event that came back from the DLQ and is not among its events that are not settled", c.id))
	}
	u, err := consumerkey.DecodeConsumerUnsettled(uv)
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, in, u.Place, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	pval, ab, ok := rt.core.kv.Lookup(pkey).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if pv, found := pval.Get(); found {
		p, err := consumerkey.DecodeConsumerPending(pv)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		if _, ab, ok := rt.core.queue(c, t, out, id, u.Place, p).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := rt.core.removePending(c, t, in, pkey, u.Place.Stamp, u.Place.QueuedAt, ev, false).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	} else {
		fv, ab, ok := rt.core.activeIn(c, t, in, id).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		f, found := fv.Get()
		if !found {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has an event that came back from the DLQ with no state in the band in the Stream", c.id))
		}
		lockHeld := false
		if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
			lock, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, in, orderingKey)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			lval, ab, ok := rt.core.kv.Lookup(lock).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			v, found := lval.Get()
			lockHeld = found && bytes.Equal(v, id[:])
		}
		if _, ab, ok := rt.core.putActive(c, t, out, id, f, nil, activeTimerMove).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if err := rt.core.putUnsettled(c, t, out, id, f.Event, f.Place); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if _, ab, ok := rt.core.removeActive(c, t, in, id, f).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if lockHeld {
			orderingKey, _ := f.Event.OrderingKey.Get()
			lock, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, out, orderingKey)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			rt.core.kv.PutConflict(lock, streamkey.EncodeStreamEventIDValue(id), false)
			t.stats.OutOfStream.BlockedKeyCount++
		}
	}
	rt.core.kv.DelConflict(marker)
	if _, ab, ok := rt.holds.hold(c, t, consumerkey.HeldByOutOfStream, uint64(ev.Pos)).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := uint64(ev.Size)
	if err := rt.holds.subRedriven(c, t, size); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if err := addBytes(c.id, size, &t.stats.OutOfStreamBytes, &c.meta.ShardOutOfStreamBytes); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	rt.core.putMeta(c)
	rt.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// truncateConsumers deletes the state of each Consumer of sid for tenant tn,
// whose events the run deletes.
func (rt *consumerRouter) truncateConsumers(sid logentry.StreamID, tn keyspace.Tenant) kvstage.Step[struct{}] {
	ids, found := rt.core.set.Stream(sid)
	if !found {
		return kvstage.Ready(struct{}{})
	}
	var g kvstage.PreloadGather
	for _, id := range ids {
		c, step := rt.core.consumerOf(id, sid)
		hasC, ab, ok := kvstage.Gather(&g, step)
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if !hasC || !c.metaHas {
			continue
		}
		ct, ab, ok := kvstage.Gather(&g, rt.core.ctenant(c, tn))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if _, ab, ok := kvstage.Gather(&g, rt.deleteCTenant(c, ct)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := kvstage.Gather(&g, rt.comp.clearTenant(c, ct.tenant)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	return g.Done()
}

// deleteCTenant deletes the state of c for the tenant t with one range, and
// the keys under the keys of the shard and of the Stream that name t. The
// deadlines that the run gave the deliveries of t before end with them.
func (rt *consumerRouter) deleteCTenant(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	st := t.stats
	if t.has {
		if st.HeldCount > 0 {
			if _, ab, ok := markDiffPending(rt.core.kv, c.def.Stream).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
		}
		delivering := st.Of(consumerkey.StateDelivering)
		if c.meta.ShardDeliveringCount < delivering || c.meta.ShardInProcessCount < st.InProcess() || c.meta.ShardDLQCount < st.DLQCount ||
			c.meta.ShardDLQBytes < st.DLQBytes || c.meta.ShardOutOfStreamBytes < st.OutOfStreamBytes || c.meta.ShardInStreamRedrivenBytes < st.InStreamRedrivenBytes {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has fewer events on the shard than a tenant has", c.id))
		}
		c.meta.ShardDeliveringCount -= delivering
		c.meta.ShardInProcessCount -= st.InProcess()
		c.meta.ShardDLQCount -= st.DLQCount
		c.meta.ShardDLQBytes -= st.DLQBytes
		c.meta.ShardOutOfStreamBytes -= st.OutOfStreamBytes
		c.meta.ShardInStreamRedrivenBytes -= st.InStreamRedrivenBytes
		rt.core.putMeta(c)
		if st.DLQCount > 0 {
			age, err := consumerkey.ConsumerDLQAgeKey(c.id, st.OldestDLQAt, t.tenant)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			rt.core.kv.DelConflict(age)
			c.dlq.age.Remove(age)
		}
		if st.Waiting() > 0 {
			if err := rt.core.moveWait(c, t, true, false, 0); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		}
		if st.HeldCount > 0 {
			rt.core.kv.DelConflict(streamkey.StreamShardMinPosKey(c.def.Stream, st.MinHeldPos, streamkey.StreamOwnerConsumer(c.id)))
		}
		if st.SeekBackfill.IsSome() {
			if err := delSeekKey(rt.core.kv, c, t); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		}
	}
	span := t.keys.StateSpan()
	for k := range numWindowKinds {
		t.window(k).Truncate()
		t.scans[k] = nil
	}
	t.has, t.stats = false, consumerkey.ConsumerTenantStats{}
	rt.core.kv.ClearRange(span)
	part := string(t.part)
	c.changes.truncated[part], c.delivery.skips[part], c.changes.touched[part], c.delivery.notify = true, nil, true, true
	c.changes.timers = append(c.changes.timers, timerRemoveTenant{part: part, band: opt.None[consumerkey.ConsumerBand]()})
	return kvstage.Ready(struct{}{})
}

// detach takes a step of the drop of the Consumer id from the shard: it
// deletes the state of its tenants, one range for each, with the keys
// under the keys of the shard and of the Stream that name them. The returned
// kvstage.Step[bool] is true when no tenant has state left.
func (rt *consumerRouter) detach(id ids.ObjectID) kvstage.Step[bool] {
	def, found := rt.core.set.Consumer(id)
	if !found {
		return kvstage.Ready(true)
	}
	c, step := rt.core.consumerOf(id, def.Stream)
	hasC, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if !hasC {
		return kvstage.Ready(true)
	}
	group := consumerkey.ConsumerStateGroupSpan(id)
	pos := group.Start
	changes := 0
	for {
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		rt.core.kv.WantLoose(w.Span(), walkWindow)
		if _, ab, ok := rt.core.kv.Load(w).Unwrap(); !ok {
			return ab.Into[bool]()
		}
		entries := w.Peek(walkWindow)
		next, tenants, err := walkStep(id, entries, pos, !w.Complete() || len(entries) == walkWindow)
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		var g kvstage.PreloadGather
		loaded := make([]*runCTenant, 0, len(tenants))
		for _, wt := range tenants {
			t, ab, ok := kvstage.Gather(&g, rt.core.ctenant(c, wt.tenant))
			if !ok {
				if ab.IsFault() {
					return ab.Into[bool]()
				}
				continue
			}
			loaded = append(loaded, t)
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[bool]()
		}
		for _, t := range loaded {
			if _, ab, ok := rt.deleteCTenant(c, t).Unwrap(); !ok {
				return ab.Into[bool]()
			}
			if changes++; changes >= maxConsumerChanges {
				return kvstage.Ready(false)
			}
		}
		if next == nil {
			return kvstage.Ready(true)
		}
		pos = next
	}
}
