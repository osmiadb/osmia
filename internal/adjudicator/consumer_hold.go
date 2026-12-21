package adjudicator

import (
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// holds reports whether an event of the Consumer id of the tenant, in the
// DLQ or in the band out of the Stream, holds the position pos.
func (r *consumerDecider) holds(id ids.ObjectID, tenant keyspace.Tenant, pos uint64) kvstage.Step[bool] {
	var g kvstage.PreloadGather
	held := false
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		key, err := consumerkey.ConsumerHeldPosKey(id, tenant, h, ids.StreamPos(pos))
		if err != nil {
			return kvstage.Fault[bool](err)
		}
		v, ab, ok := kvstage.Gather(&g, r.kv.Lookup(key))
		if !ok {
			if ab.IsFault() {
				return ab.Into[bool]()
			}
			continue
		}
		held = held || v.IsSome()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[bool]()
	}
	return kvstage.Ready(held)
}

// heldWindow returns the window of the positions that h holds for t.
func (t *runCTenant) heldWindow(h consumerkey.ConsumerHolder) *kvcache.Window {
	if h == consumerkey.HeldByDLQ {
		return t.dlqHeld()
	}
	return t.outHeld()
}

// heldCount returns the key of the position pos that h holds for t, a
// tenant of c, with the number of its events that hold it there, 0 when
// none does.
func (r *consumerDecider) heldCount(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) ([]byte, kvstage.Step[uint64]) {
	key, err := consumerkey.ConsumerHeldPosKey(c.id, t.tenant, h, ids.StreamPos(pos))
	if err != nil {
		return nil, kvstage.Fault[uint64](err)
	}
	val, ab, ok := r.kv.Lookup(key).Unwrap()
	if !ok {
		return key, ab.Into[uint64]()
	}
	v, found := val.Get()
	if !found {
		return key, kvstage.Ready[uint64](0)
	}
	n, err := consumerkey.DecodeConsumerHeldCount(v)
	if err != nil {
		return nil, kvstage.Fault[uint64](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	return key, kvstage.Ready(n)
}

// setHeld writes n, the number of the events that hold the position of key
// for h, or deletes the key for 0, and changes the window of h.
func (r *consumerDecider) setHeld(t *runCTenant, h consumerkey.ConsumerHolder, key []byte, old, n uint64) {
	w := t.heldWindow(h)
	if old > 0 {
		w.Remove(key)
	}
	if n == 0 {
		r.cdel(key)
		return
	}
	value := consumerkey.EncodeConsumerHeldCount(n)
	r.cput(key, value)
	w.Insert(key, value)
}

// hold records that one more event of c, which h names, holds the position
// pos for the tenant t.
func (r *consumerDecider) hold(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) kvstage.Step[struct{}] {
	key, step := r.heldCount(c, t, h, pos)
	n, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	r.setHeld(t, h, key, n, n+1)
	first := t.stats.HeldCount == 0
	t.stats.HeldCount++
	owner := streamkey.StreamOwnerConsumer(c.id)
	switch {
	case first:
	case ids.StreamPos(pos) < t.stats.MinHeldPos:
		r.kv.Del(streamkey.StreamShardMinPosKey(c.stream, t.stats.MinHeldPos, owner))
	default:
		return kvstage.Ready(struct{}{})
	}
	t.stats.MinHeldPos = ids.StreamPos(pos)
	r.kv.Put(streamkey.StreamShardMinPosKey(c.stream, ids.StreamPos(pos), owner), t.part, false)
	return kvstage.Ready(struct{}{})
}

// moveHold records that the event of c that holds the position pos for the
// tenant t now holds it as to names, and no longer as from names: the
// position stays held, so the lowest held position does not move.
func (r *consumerDecider) moveHold(c *runConsumer, t *runCTenant, from, to consumerkey.ConsumerHolder, pos uint64) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	fromKey, fromStep := r.heldCount(c, t, from, pos)
	n, ab, ok := kvstage.Gather(&g, fromStep)
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	toKey, toStep := r.heldCount(c, t, to, pos)
	m, ab, ok := kvstage.Gather(&g, toStep)
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if n == 0 || t.stats.HeldCount == 0 {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d moves the hold of a position that no event of it holds", c.id))
	}
	r.setHeld(t, from, fromKey, n, n-1)
	r.setHeld(t, to, toKey, m, m+1)
	return kvstage.Ready(struct{}{})
}

// release records that one event less of c, which h names, holds the
// position pos for the tenant t. It returns true when no event of c holds
// pos any longer.
func (r *consumerDecider) release(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) kvstage.Step[bool] {
	key, step := r.heldCount(c, t, h, pos)
	n, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if n == 0 || t.stats.HeldCount == 0 {
		return kvstage.Fault[bool](fmt.Errorf("consumer %d releases a position that no event of it holds", c.id))
	}
	t.stats.HeldCount--
	r.setHeld(t, h, key, n, n-1)
	if n > 1 {
		return kvstage.Ready(false)
	}
	if ids.StreamPos(pos) != t.stats.MinHeldPos {
		return kvstage.Ready(true)
	}
	r.kv.Del(streamkey.StreamShardMinPosKey(c.stream, ids.StreamPos(pos), streamkey.StreamOwnerConsumer(c.id)))
	if _, ab, ok := r.moveMinHeld(c, t).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	return kvstage.Ready(true)
}

// moveMinHeld gives t, a tenant of c whose key of the lowest held position
// the run deleted, the lowest position that its events hold now, and its
// key, when they hold any.
func (r *consumerDecider) moveMinHeld(c *runConsumer, t *runCTenant) kvstage.Step[struct{}] {
	t.stats.MinHeldPos = 0
	if t.stats.HeldCount == 0 {
		return kvstage.Ready(struct{}{})
	}
	next, found := uint64(math.MaxUint64), false
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		fkv, ab, ok := r.kv.First(t.heldWindow(h)).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, got := fkv.Get()
		if !got {
			continue
		}
		_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		next, found = min(next, uint64(pos)), true
	}
	if !found {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events that hold positions and no held position", c.id, t.stats.HeldCount))
	}
	t.stats.MinHeldPos = ids.StreamPos(next)
	r.kv.Put(streamkey.StreamShardMinPosKey(c.stream, ids.StreamPos(next), streamkey.StreamOwnerConsumer(c.id)), t.part, false)
	return kvstage.Ready(struct{}{})
}

// freePos delegates deleting ev.Pos to streamDecider.FreePos.
func (r *consumerDecider) freePos(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) kvstage.Step[struct{}] {
	return r.str.freePos(c.id, c.stream, c.queue, t.tenant, ev)
}

// otherConsumerHolds reports whether any Consumer of sid other than cid
// holds pos for tenant tn.
func (r *consumerDecider) otherConsumerHolds(cid ids.ObjectID, sid logentry.StreamID, tn keyspace.Tenant, pos uint64) kvstage.Step[bool] {
	consumers, _ := r.set.Stream(sid)
	for _, id := range consumers {
		if id == cid {
			continue
		}
		o, step := r.consumerOf(id, sid)
		found, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[bool]()
		}
		if !found || !o.metaHas {
			continue
		}
		held, ab, ok := r.holds(o.id, tn, pos).Unwrap()
		if !ok {
			return ab.Into[bool]()
		}
		if held {
			return kvstage.Ready(true)
		}
	}
	return kvstage.Ready(false)
}

// dropRedriven deletes the key of the position of the event ev of t, a
// tenant of c, among the events that came back from the DLQ while the Stream
// has them, and takes its bytes out of the bytes that the limits of the DLQ
// count: the event is settled, or moves to the DLQ. The caller writes the
// counts of c and of t.
func (r *consumerDecider) dropRedriven(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) error {
	marker, err := consumerkey.ConsumerRedrivePosKey(c.id, t.tenant, ev.Pos)
	if err != nil {
		return err
	}
	r.cdel(marker)
	return r.subRedriven(c, t, uint64(ev.Size))
}

// subRedriven takes size bytes out of the bytes of t, a tenant of c, and of
// the shard, of the events that came back from the DLQ while the Stream had
// them.
func (r *consumerDecider) subRedriven(c *runConsumer, t *runCTenant, size uint64) error {
	if t.stats.InStreamRedrivenBytes < size || c.meta.ShardInStreamRedrivenBytes < size {
		return fmt.Errorf("consumer %d takes an event of %d bytes out of the events that came back from its DLQ, and its counts do not hold it", c.id, size)
	}
	t.stats.InStreamRedrivenBytes -= size
	c.meta.ShardInStreamRedrivenBytes -= size
	return nil
}

// addBytes adds size to the count of bytes of t, a tenant of c, and to the
// count of the shard. It fails when one of them does not fit in 64 bits, and
// then changes neither.
func (r *consumerDecider) addBytes(c *runConsumer, size uint64, tenant, shard *uint64) error {
	tn, tc := bits.Add64(*tenant, size, 0)
	sn, sc := bits.Add64(*shard, size, 0)
	if tc != 0 || sc != 0 {
		return fmt.Errorf("consumer %d counts more bytes of events than fit in 64 bits", c.id)
	}
	*tenant, *shard = tn, sn
	return nil
}
