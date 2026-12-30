package adjudicator

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// A fenced tenant (FENCE TENANT) takes no delivery. The entry that sets a
// new fence of a tenant, on a tenant that was not fenced or in place of
// the fence of another token, gives back each event of the tenant in
// delivery: the event waits for a delivery again at its place, with one
// delivery less, so that the fence uses up no max_deliver, and the receipt
// of the delivery names no delivery in progress. The event keeps its keys
// among the events that are not settled, and its ordering key is free.
//
// While the tenant is fenced, no decision delivers an event of it or
// delivers again an event of it that waits for a redelivery or is
// deferred, and the ring of the Consumers holds no member of it, so the
// other tenants take their turns. Its waiting events keep the time at
// which the earliest of them is due in the counts of the tenant
// (ConsumerTenantStats.WaitDueAt), and the tenant has no key among the
// earliest waiting events, so that the next due time of a Consumer is the
// time of a tenant that is not fenced. The entry that removes the fence
// writes that key again, and the Consumers of the tenant can deliver again.

// fenceStep is the change of the fence of the tenant of a request that its
// entry makes.
type fenceStep struct {
	tenant keyspace.Tenant
	out    commitrequest.FenceOutcome
}

// runFence is the change of the fence of a tenant in a run: fenced is true
// when the run set a new fence, and unfenced when it removed the fence at
// the end.
type runFence struct {
	tenant   keyspace.Tenant
	part     string
	fenced   bool
	unfenced bool
}

// runFenceState holds the per-run tenant fence transition independently of
// consumerDecider so other units can query fenced without creating a pointer
// cycle back to consumerFencer.
//
//exhaustruct:enforce
type runFenceState struct {
	cons   *consumers
	change opt.Val[runFence]
}

// fenced reports whether the tenant is fenced at this point of the run: the
// run sets a new fence before its operations, and removes a fence after
// them.
func (s *runFenceState) fenced(tenant keyspace.Tenant) bool {
	if f, ok := s.change.Get(); ok && f.tenant == tenant {
		if f.unfenced {
			return false
		}
		if f.fenced {
			return true
		}
	}
	return s.cons.fenced(tenant)
}

// consumerFencer applies tenant fence and unfence transitions across the
// Consumers of a tenant type during a run.
//
//exhaustruct:enforce
type consumerFencer struct {
	core  *consumerDecider
	state *runFenceState
}

// fenceTenant gives back the events of the tenant in delivery of each
// Consumer of the shard, and deletes the keys of the tenant among the
// earliest waiting events, in the entry that sets a new fence of the
// tenant.
func (f *consumerFencer) fenceTenant(tenant keyspace.Tenant) kvstage.Step[struct{}] {
	if err := f.noteFence(tenant, true); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return f.eachFenced(tenant, func(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
		var g kvstage.PreloadGather
		for _, b := range bands {
			if _, ab, ok := kvstage.Gather(&g, f.giveBack(c, t, b)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if t.stats.Waiting() > 0 {
			if err := f.core.dropWait(c, t); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		}
		return kvstage.Ready(struct{}{})
	})
}

// unfenceTenant writes the keys of the tenant among the earliest waiting
// events of each Consumer of the shard, in the entry that removes the
// fence of the tenant, and leaves the time of each such key: the fence
// deleted the key, so no deadline that the pass of the transitions knows
// brings it.
func (f *consumerFencer) unfenceTenant(tenant keyspace.Tenant) kvstage.Step[struct{}] {
	if err := f.noteFence(tenant, false); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return f.eachFenced(tenant, func(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
		if t.stats.Waiting() > 0 {
			f.core.leave(DeadlineRedelivery, t.stats.WaitDueAt)
			if err := f.core.putWait(c, t); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		}
		return kvstage.Ready(struct{}{})
	})
}

// noteFence records the change of the fence of the tenant in the run.
func (f *consumerFencer) noteFence(tenant keyspace.Tenant, fenced bool) error {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		return err
	}
	rf, ok := f.state.change.Get()
	if !ok {
		rf = runFence{tenant: tenant, part: string(part)}
	}
	if fenced {
		rf.fenced = true
	} else {
		rf.unfenced = true
	}
	f.state.change = opt.Some(rf)
	return nil
}

// eachFenced calls fn with each Consumer of the tenant type of the tenant
// that has state of the tenant on the shard. It reads the state of every
// such Consumer before it stops at one that the run does not have, so that
// the next try of the request reads them all at once.
func (f *consumerFencer) eachFenced(tenant keyspace.Tenant, fn func(c *runConsumer, t *runCTenant) kvstage.Step[struct{}]) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	for _, id := range f.core.set.OfTenantType(tenant.TypeID()) {
		def, found := f.core.set.Consumer(id)
		if !found {
			continue
		}
		c, step := f.core.consumerOf(id, def.Stream)
		hasC, ab, ok := kvstage.Gather(&g, step)
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			// Queue the tenant stats key in the same preload round even while
			// the consumer shard meta key is missing.
			key, err := consumerkey.ConsumerTenantStatsKey(id, tenant)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if _, ab, ok := kvstage.Gather(&g, f.core.kv.Lookup(key)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if !hasC || c.sched.dropFence.Active() {
			continue
		}
		t, ab, ok := kvstage.Gather(&g, f.core.ctenant(c, tenant))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if !t.has {
			continue
		}
		if _, ab, ok := kvstage.Gather(&g, fn(c, t)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	return g.Done()
}

// giveBack makes each event of t, a tenant of c, in delivery in the band b
// wait for a delivery again. It reads the keys of all of them first, which
// MaxShardInflight bounds.
func (f *consumerFencer) giveBack(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand) kvstage.Step[struct{}] {
	n := t.stats.Band(b).DeliveringCount
	if n == 0 {
		return kvstage.Ready(struct{}{})
	}
	if n > MaxShardInflight {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events in delivery, more than %d", c.id, n, MaxShardInflight))
	}
	w := t.state(b, consumerkey.StateDelivering)
	f.core.kv.WantWindow(w.Span(), int(n)+1)
	if _, ab, ok := f.core.kv.Load(w).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	entries := w.Peek(int(n) + 1)
	if uint64(len(entries)) != n {
		if uint64(len(entries)) < n && !w.Complete() {
			return kvstage.Missing[struct{}]()
		}
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events in delivery and %d keys of them by state", c.id, n, len(entries)))
	}
	ids := make([][16]byte, 0, len(entries))
	for _, e := range entries {
		u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		ids = append(ids, u.EventID)
	}
	records := make([]consumerkey.ConsumerInflight, len(ids))
	var g kvstage.PreloadGather
	for i, id := range ids {
		fv, ab, ok := kvstage.Gather(&g, f.core.activeIn(c, t, b, id))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		rec, found := fv.Get()
		if !found || !rec.Delivering() {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a key by state of an event in delivery with no such record", c.id))
		}
		records[i] = rec
		if orderingKey, ok := rec.Event.OrderingKey.Get(); ok {
			lock, err := consumerkey.ConsumerOrderingKey(c.id, t.tenant, b, orderingKey)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if _, ab, ok := kvstage.Gather(&g, f.core.kv.Lookup(lock)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	for i, id := range ids {
		if _, ab, ok := f.undeliver(c, t, b, id, records[i]).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	f.core.putMeta(c)
	f.core.putCStats(c, t)
	return kvstage.Ready(struct{}{})
}

// undeliver makes the event id of t, a tenant of c, with the record rec in
// delivery in the band b wait for a delivery again at its place, with one
// delivery less. Its place may be before the cursor of the scan of the
// tenant, which noteInserted moves back. It does not write the counts.
func (f *consumerFencer) undeliver(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, rec consumerkey.ConsumerInflight) kvstage.Step[struct{}] {
	n := t.stats.Band(b)
	if rec.DeliverCount == 0 || n.DeliveringCount == 0 || c.meta.ShardInProcessCount == 0 || c.meta.ShardDeliveringCount == 0 {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d gives back an event in delivery, and its counts hold none", c.id))
	}
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	stateKey, err := consumerkey.ConsumerStateDueKey(c.id, t.tenant, b, rec.State, rec.DueAt, rec.Event.Seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if _, ab, ok := f.core.releaseKey(c, t, b, id, rec.Event).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	f.core.kv.DelConflict(key)
	f.core.kv.DelConflict(stateKey)
	t.active(b).Remove(key)
	t.state(b, consumerkey.StateDelivering).Remove(stateKey)
	n.Add(consumerkey.StateDelivering, -1)
	c.meta.ShardInProcessCount--
	c.meta.ShardDeliveringCount--
	c.changes.timers = append(c.changes.timers, timerRemove{id: id, band: b})
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, b, rec.Place, id)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	value := consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{
		Event: rec.Event, DeliverCount: rec.DeliverCount - 1, DeferCount: rec.DeferCount,
		RedriveCount: rec.RedriveCount, FromRedrive: rec.FromRedrive, LastError: rec.LastError,
	})
	f.core.kv.PutConflict(pkey, value, false)
	t.pending(b).Insert(pkey, value)
	f.core.noteInserted(c, t, pkey)
	if n.PendingCount == 0 || rec.Place.Stamp < n.OldestPendingStamp || (rec.Place.Stamp == n.OldestPendingStamp && rec.Place.QueuedAt < n.OldestPendingAt) {
		n.OldestPendingStamp, n.OldestPendingAt = rec.Place.Stamp, rec.Place.QueuedAt
	}
	n.PendingCount++
	return kvstage.Ready(struct{}{})
}
