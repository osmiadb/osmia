package adjudicator

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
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

// fenceTenant gives back the events of the tenant in delivery of each
// Consumer of the shard, and deletes the keys of the tenant among the
// earliest waiting events, in the entry that sets a new fence of the
// tenant.
func (r *streamRun) fenceTenant(tenant keyspace.Tenant) {
	if !r.noteFence(tenant, true) {
		return
	}
	r.eachFenced(tenant, func(c *runConsumer, t *runCTenant) bool {
		for _, b := range bands {
			if !r.giveBack(c, t, b) {
				return false
			}
		}
		if t.stats.Waiting() > 0 {
			return r.dropWait(c, t)
		}
		return true
	})
}

// unfenceTenant writes the keys of the tenant among the earliest waiting
// events of each Consumer of the shard, in the entry that removes the
// fence of the tenant, and leaves the time of each such key: the fence
// deleted the key, so no deadline that the pass of the transitions knows
// brings it.
func (r *streamRun) unfenceTenant(tenant keyspace.Tenant) {
	if !r.noteFence(tenant, false) {
		return
	}
	r.eachFenced(tenant, func(c *runConsumer, t *runCTenant) bool {
		if t.stats.Waiting() > 0 {
			r.leave(DeadlineRedelivery, t.stats.WaitDueAt)
			return r.putWait(c, t)
		}
		return true
	})
}

// fenced reports whether the tenant is fenced at this point of the run: the
// run sets a new fence before its operations, and removes a fence after
// them.
func (r *streamRun) fenced(tenant keyspace.Tenant) bool {
	if f := r.con.fence; f != nil && f.tenant == tenant {
		if f.unfenced {
			return false
		}
		if f.fenced {
			return true
		}
	}
	return r.c.cons.fenced(tenant)
}

// noteFence records the change of the fence of the tenant in the run.
func (r *streamRun) noteFence(tenant keyspace.Tenant, fenced bool) bool {
	part, err := streamkey.EncodeStreamTenantPart(tenant)
	if err != nil {
		r.err = err
		return false
	}
	if r.con.fence == nil {
		r.con.fence = &runFence{tenant: tenant, part: string(part)}
	}
	if fenced {
		r.con.fence.fenced = true
	} else {
		r.con.fence.unfenced = true
	}
	return true
}

// eachFenced calls fn with each Consumer of the tenant type of the tenant
// that has state of the tenant on the shard. It reads the state of every
// such Consumer before it stops at one that the run does not have, so that
// the next try of the request reads them all at once.
func (r *streamRun) eachFenced(tenant keyspace.Tenant, fn func(c *runConsumer, t *runCTenant) bool) {
	for _, id := range r.con.set.OfTenantType(tenant.TypeID()) {
		def, found := r.con.set.Consumer(id)
		if !found {
			continue
		}
		c, ok := r.consumerOf(id, def.Stream)
		if !ok || c == nil || c.sched.dropping {
			continue
		}
		t, ok := r.ctenant(c, tenant)
		if !ok || !t.has {
			continue
		}
		if !fn(c, t) && r.err != nil {
			return
		}
	}
}

// giveBack makes each event of t, a tenant of c, in delivery in the band b
// wait for a delivery again. It reads the keys of all of them first, which
// MaxShardInflight bounds.
func (r *streamRun) giveBack(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand) bool {
	n := t.stats.Band(b).DeliveringCount
	if n == 0 {
		return true
	}
	if n > MaxShardInflight {
		r.err = fmt.Errorf("consumer %d has a tenant with %d events in delivery, more than %d", c.id, n, MaxShardInflight)
		return false
	}
	w := t.state(b, consumerkey.StateDelivering)
	r.kv.loads.wantWindow(w.Span(), int(n)+1)
	if !r.kv.load(w) {
		return false
	}
	entries := w.Peek(int(n) + 1)
	if uint64(len(entries)) != n {
		if uint64(len(entries)) < n && !w.Complete() {
			r.kv.missing = true
			return false
		}
		r.err = fmt.Errorf("consumer %d has a tenant with %d events in delivery and %d keys of them by state", c.id, n, len(entries))
		return false
	}
	ids := make([][16]byte, 0, len(entries))
	for _, e := range entries {
		u, err := consumerkey.DecodeConsumerUnsettled(e.Value)
		if err != nil {
			r.err = fmt.Errorf("consumer %d: %w", c.id, err)
			return false
		}
		ids = append(ids, u.EventID)
	}
	records := make([]consumerkey.ConsumerInflight, len(ids))
	missing := false
	for i, id := range ids {
		f, found, ok := r.activeIn(c, t, b, id)
		if !ok {
			missing = true
			continue
		}
		if !found || !f.Delivering() {
			r.err = fmt.Errorf("consumer %d has a key by state of an event in delivery with no such record", c.id)
			return false
		}
		records[i] = f
		if orderingKey, ok := f.Event.OrderingKey.Get(); ok {
			lock := r.lockOf(c, t, b, orderingKey)
			if lock == nil {
				return false
			}
			if _, _, ok := r.kv.lookup(lock); !ok {
				missing = true
			}
		}
	}
	if missing || r.err != nil {
		return false
	}
	for i, id := range ids {
		if !r.undeliver(c, t, b, id, records[i]) {
			return false
		}
	}
	r.putMeta(c)
	r.putCStats(c, t)
	return true
}

// undeliver makes the event id of t, a tenant of c, with the record f in
// delivery in the band b wait for a delivery again at its place, with one
// delivery less. Its place may be before the cursor of the scan of the
// tenant, which noteInserted moves back. It does not write the counts.
func (r *streamRun) undeliver(c *runConsumer, t *runCTenant, b consumerkey.ConsumerBand, id [16]byte, f consumerkey.ConsumerInflight) bool {
	n := t.stats.Band(b)
	if f.DeliverCount == 0 || n.DeliveringCount == 0 || c.meta.ShardInProcessCount == 0 || c.meta.ShardDeliveringCount == 0 {
		r.err = fmt.Errorf("consumer %d gives back an event in delivery, and its counts hold none", c.id)
		return false
	}
	key, err := consumerkey.ConsumerActiveKey(c.id, t.tenant, b, id)
	if err != nil {
		r.err = err
		return false
	}
	stateKey := r.stateKey(c, t, b, f)
	if stateKey == nil || !r.releaseKey(c, t, b, id, f.Event) {
		return false
	}
	r.cdel(key)
	r.cdel(stateKey)
	t.active(b).Remove(key)
	t.state(b, consumerkey.StateDelivering).Remove(stateKey)
	n.Add(consumerkey.StateDelivering, -1)
	c.meta.ShardInProcessCount--
	c.meta.ShardDeliveringCount--
	c.timers = append(c.timers, timerOp{id: id, band: b})
	pkey, err := consumerkey.ConsumerPendingKey(c.id, t.tenant, b, f.Place, id)
	if err != nil {
		r.err = err
		return false
	}
	value := consumerkey.EncodeConsumerPending(consumerkey.ConsumerPending{
		Event: f.Event, DeliverCount: f.DeliverCount - 1, DeferCount: f.DeferCount,
		RedriveCount: f.RedriveCount, FromRedrive: f.FromRedrive, LastError: f.LastError,
	})
	r.cput(pkey, value)
	t.pending(b).Insert(pkey, value)
	r.noteInserted(c, t, pkey)
	if n.PendingCount == 0 || f.Place.QueuedAt < n.OldestPendingAt {
		n.OldestPendingAt = f.Place.QueuedAt
	}
	n.PendingCount++
	return true
}
