package adjudicator

import (
	"fmt"
	"math"
	"math/bits"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
)

// holds reports whether an event of the Consumer id of the tenant, in the
// DLQ or in the band out of the Stream, holds the position pos.
func (r *streamRun) holds(id ids.ObjectID, tenant keyspace.Tenant, pos uint64) Step[bool] {
	var g PreloadGather
	held := false
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		key, err := consumerkey.ConsumerHeldPosKey(id, tenant, h, pos)
		if err != nil {
			return Fault[bool](err)
		}
		v, ab, ok := Gather(&g, r.kv.lookup(key))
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
	return Ready(held)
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
func (r *streamRun) heldCount(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) ([]byte, Step[uint64]) {
	key, err := consumerkey.ConsumerHeldPosKey(c.id, t.tenant, h, pos)
	if err != nil {
		return nil, Fault[uint64](err)
	}
	val, ab, ok := r.kv.lookup(key).Unwrap()
	if !ok {
		return key, ab.Into[uint64]()
	}
	v, found := val.Get()
	if !found {
		return key, Ready[uint64](0)
	}
	n, err := consumerkey.DecodeConsumerHeldCount(v)
	if err != nil {
		return nil, Fault[uint64](fmt.Errorf("consumer %d: %w", c.id, err))
	}
	return key, Ready(n)
}

// setHeld writes n, the number of the events that hold the position of key
// for h, or deletes the key for 0, and changes the window of h.
func (r *streamRun) setHeld(t *runCTenant, h consumerkey.ConsumerHolder, key []byte, old, n uint64) {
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
func (r *streamRun) hold(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) Step[struct{}] {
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
	case pos < t.stats.MinHeldPos:
		r.kv.del(streamkey.StreamShardMinPosKey(c.s.id, t.stats.MinHeldPos, owner))
	default:
		return Ready(struct{}{})
	}
	t.stats.MinHeldPos = pos
	r.kv.put(streamkey.StreamShardMinPosKey(c.s.id, pos, owner), t.part, false)
	return Ready(struct{}{})
}

// moveHold records that the event of c that holds the position pos for the
// tenant t now holds it as to names, and no longer as from names: the
// position stays held, so the lowest held position does not move.
func (r *streamRun) moveHold(c *runConsumer, t *runCTenant, from, to consumerkey.ConsumerHolder, pos uint64) Step[struct{}] {
	var g PreloadGather
	fromKey, fromStep := r.heldCount(c, t, from, pos)
	n, ab, ok := Gather(&g, fromStep)
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	toKey, toStep := r.heldCount(c, t, to, pos)
	m, ab, ok := Gather(&g, toStep)
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if n == 0 || t.stats.HeldCount == 0 {
		return Fault[struct{}](fmt.Errorf("consumer %d moves the hold of a position that no event of it holds", c.id))
	}
	r.setHeld(t, from, fromKey, n, n-1)
	r.setHeld(t, to, toKey, m, m+1)
	return Ready(struct{}{})
}

// release records that one event less of c, which h names, holds the
// position pos for the tenant t. It returns true when no event of c holds
// pos any longer.
func (r *streamRun) release(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) Step[bool] {
	key, step := r.heldCount(c, t, h, pos)
	n, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if n == 0 || t.stats.HeldCount == 0 {
		return Fault[bool](fmt.Errorf("consumer %d releases a position that no event of it holds", c.id))
	}
	t.stats.HeldCount--
	r.setHeld(t, h, key, n, n-1)
	if n > 1 {
		return Ready(false)
	}
	if pos != t.stats.MinHeldPos {
		return Ready(true)
	}
	r.kv.del(streamkey.StreamShardMinPosKey(c.s.id, pos, streamkey.StreamOwnerConsumer(c.id)))
	if _, ab, ok := r.moveMinHeld(c, t).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	return Ready(true)
}

// moveMinHeld gives t, a tenant of c whose key of the lowest held position
// the run deleted, the lowest position that its events hold now, and its
// key, when they hold any.
func (r *streamRun) moveMinHeld(c *runConsumer, t *runCTenant) Step[struct{}] {
	t.stats.MinHeldPos = 0
	if t.stats.HeldCount == 0 {
		return Ready(struct{}{})
	}
	next, found := uint64(math.MaxUint64), false
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		fkv, ab, ok := r.kv.first(t.heldWindow(h)).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, got := fkv.Get()
		if !got {
			continue
		}
		_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(kv.Key)
		if err != nil {
			return Fault[struct{}](err)
		}
		next, found = min(next, pos), true
	}
	if !found {
		return Fault[struct{}](fmt.Errorf("consumer %d has a tenant with %d events that hold positions and no held position", c.id, t.stats.HeldCount))
	}
	t.stats.MinHeldPos = next
	r.kv.put(streamkey.StreamShardMinPosKey(c.s.id, next, streamkey.StreamOwnerConsumer(c.id)), t.part, false)
	return Ready(struct{}{})
}

// freePos deletes the position of the event ev of t, a tenant of c, from the
// Stream layer when no event of c holds it any longer, and nothing else
// does: no visible event of the Stream, and no event of another Consumer
// that holds positions. The position of an event of a Queue has no other
// holder.
func (r *streamRun) freePos(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) Step[struct{}] {
	s := c.s
	if !c.queue {
		bySeq, err := streamkey.StreamBySeqKey(s.id, t.tenant, ev.Seq)
		if err != nil {
			return Fault[struct{}](err)
		}
		val, ab, ok := r.kv.lookup(bySeq).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if val.IsSome() {
			return Ready(struct{}{})
		}
		consumers, _ := r.con.set.Stream(s.id)
		for _, id := range consumers {
			if id == c.id {
				continue
			}
			o, step := r.consumerOf(id, s.id)
			found, ab, ok := step.Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if !found || !o.metaHas {
				continue
			}
			held, ab, ok := r.holds(o.id, t.tenant, ev.Pos).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			if held {
				return Ready(struct{}{})
			}
		}
	}
	s.deleted = append(s.deleted, ev.Pos)
	return Ready(struct{}{})
}

// dropRedriven deletes the key of the position of the event ev of t, a
// tenant of c, among the events that came back from the DLQ while the Stream
// has them, and takes its bytes out of the bytes that the limits of the DLQ
// count: the event is settled, or moves to the DLQ. The caller writes the
// counts of c and of t.
func (r *streamRun) dropRedriven(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) error {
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
func (r *streamRun) subRedriven(c *runConsumer, t *runCTenant, size uint64) error {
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
func (r *streamRun) addBytes(c *runConsumer, size uint64, tenant, shard *uint64) error {
	tn, tc := bits.Add64(*tenant, size, 0)
	sn, sc := bits.Add64(*shard, size, 0)
	if tc != 0 || sc != 0 {
		return fmt.Errorf("consumer %d counts more bytes of events than fit in 64 bits", c.id)
	}
	*tenant, *shard = tn, sn
	return nil
}
