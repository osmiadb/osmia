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
// DLQ or in the band out of the Stream, holds the position pos. ok is false
// when the run does not have the keys.
func (r *streamRun) holds(id ids.ObjectID, tenant keyspace.Tenant, pos uint64) (held, ok bool) {
	ok = true
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		key, err := consumerkey.ConsumerHeldPosKey(id, tenant, h, pos)
		if err != nil {
			r.err = err
			return false, false
		}
		_, found, got := r.kv.lookup(key)
		held, ok = held || found, ok && got
	}
	return held, ok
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
// none does. ok is false when the run does not have it.
func (r *streamRun) heldCount(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) (key []byte, n uint64, ok bool) {
	key, err := consumerkey.ConsumerHeldPosKey(c.id, t.tenant, h, pos)
	if err != nil {
		r.err = err
		return nil, 0, false
	}
	v, found, ok := r.kv.lookup(key)
	if !ok || !found {
		return key, 0, ok
	}
	if n, err = consumerkey.DecodeConsumerHeldCount(v); err != nil {
		r.err = fmt.Errorf("consumer %d: %w", c.id, err)
		return nil, 0, false
	}
	return key, n, true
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
func (r *streamRun) hold(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) bool {
	key, n, ok := r.heldCount(c, t, h, pos)
	if !ok {
		return false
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
		return true
	}
	t.stats.MinHeldPos = pos
	r.kv.put(streamkey.StreamShardMinPosKey(c.s.id, pos, owner), t.part, false)
	return true
}

// moveHold records that the event of c that holds the position pos for the
// tenant t now holds it as to names, and no longer as from names: the
// position stays held, so the lowest held position does not move.
func (r *streamRun) moveHold(c *runConsumer, t *runCTenant, from, to consumerkey.ConsumerHolder, pos uint64) bool {
	fromKey, n, ok := r.heldCount(c, t, from, pos)
	if !ok {
		return false
	}
	toKey, m, ok := r.heldCount(c, t, to, pos)
	if !ok {
		return false
	}
	if n == 0 || t.stats.HeldCount == 0 {
		r.err = fmt.Errorf("consumer %d moves the hold of a position that no event of it holds", c.id)
		return false
	}
	r.setHeld(t, from, fromKey, n, n-1)
	r.setHeld(t, to, toKey, m, m+1)
	return true
}

// release records that one event less of c, which h names, holds the
// position pos for the tenant t. free is true when no event of c holds pos
// any longer.
func (r *streamRun) release(c *runConsumer, t *runCTenant, h consumerkey.ConsumerHolder, pos uint64) (free, ok bool) {
	key, n, ok := r.heldCount(c, t, h, pos)
	if !ok {
		return false, false
	}
	if n == 0 || t.stats.HeldCount == 0 {
		r.err = fmt.Errorf("consumer %d releases a position that no event of it holds", c.id)
		return false, false
	}
	t.stats.HeldCount--
	r.setHeld(t, h, key, n, n-1)
	if n > 1 {
		return false, true
	}
	if pos != t.stats.MinHeldPos {
		return true, true
	}
	r.kv.del(streamkey.StreamShardMinPosKey(c.s.id, pos, streamkey.StreamOwnerConsumer(c.id)))
	return true, r.moveMinHeld(c, t)
}

// moveMinHeld gives t, a tenant of c whose key of the lowest held position
// the run deleted, the lowest position that its events hold now, and its
// key, when they hold any.
func (r *streamRun) moveMinHeld(c *runConsumer, t *runCTenant) bool {
	t.stats.MinHeldPos = 0
	if t.stats.HeldCount == 0 {
		return true
	}
	next, found := uint64(math.MaxUint64), false
	for _, h := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
		kv, got, ok := r.kv.first(t.heldWindow(h))
		if !ok {
			return false
		}
		if !got {
			continue
		}
		_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(kv.Key)
		if err != nil {
			r.err = err
			return false
		}
		next, found = min(next, pos), true
	}
	if !found {
		r.err = fmt.Errorf("consumer %d has a tenant with %d events that hold positions and no held position", c.id, t.stats.HeldCount)
		return false
	}
	t.stats.MinHeldPos = next
	r.kv.put(streamkey.StreamShardMinPosKey(c.s.id, next, streamkey.StreamOwnerConsumer(c.id)), t.part, false)
	return true
}

// freePos deletes the position of the event ev of t, a tenant of c, from the
// Stream layer when no event of c holds it any longer, and nothing else
// does: no visible event of the Stream, and no event of another Consumer
// that holds positions. The position of an event of a Queue has no other
// holder.
func (r *streamRun) freePos(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) bool {
	s := c.s
	if !c.queue {
		bySeq, err := streamkey.StreamBySeqKey(s.id, t.tenant, ev.Seq)
		if err != nil {
			r.err = err
			return false
		}
		_, found, ok := r.kv.lookup(bySeq)
		if !ok {
			return false
		}
		if found {
			return true
		}
		consumers, _ := r.con.set.Stream(s.id)
		for _, id := range consumers {
			if id == c.id {
				continue
			}
			o, ok := r.consumerOf(id, s.id)
			if !ok {
				return false
			}
			if o == nil || !o.metaHas {
				continue
			}
			held, ok := r.holds(o.id, t.tenant, ev.Pos)
			if !ok {
				return false
			}
			if held {
				return true
			}
		}
	}
	s.deleted = append(s.deleted, ev.Pos)
	return true
}

// dropRedriven deletes the key of the position of the event ev of t, a
// tenant of c, among the events that came back from the DLQ while the Stream
// has them, and takes its bytes out of the bytes that the limits of the DLQ
// count: the event is settled, or moves to the DLQ. The caller writes the
// counts of c and of t.
func (r *streamRun) dropRedriven(c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent) bool {
	marker, err := consumerkey.ConsumerRedrivePosKey(c.id, t.tenant, ev.Pos)
	if err != nil {
		r.err = err
		return false
	}
	r.cdel(marker)
	return r.subRedriven(c, t, uint64(ev.Size))
}

// subRedriven takes size bytes out of the bytes of t, a tenant of c, and of
// the shard, of the events that came back from the DLQ while the Stream had
// them.
func (r *streamRun) subRedriven(c *runConsumer, t *runCTenant, size uint64) bool {
	if t.stats.InStreamRedrivenBytes < size || c.meta.ShardInStreamRedrivenBytes < size {
		r.err = fmt.Errorf("consumer %d takes an event of %d bytes out of the events that came back from its DLQ, and its counts do not hold it", c.id, size)
		return false
	}
	t.stats.InStreamRedrivenBytes -= size
	c.meta.ShardInStreamRedrivenBytes -= size
	return true
}

// addBytes adds size to the count of bytes of t, a tenant of c, and to the
// count of the shard. It fails when one of them does not fit in 64 bits, and
// then changes neither.
func (r *streamRun) addBytes(c *runConsumer, size uint64, tenant, shard *uint64) bool {
	tn, tc := bits.Add64(*tenant, size, 0)
	sn, sc := bits.Add64(*shard, size, 0)
	if tc != 0 || sc != 0 {
		r.err = fmt.Errorf("consumer %d counts more bytes of events than fit in 64 bits", c.id)
		return false
	}
	*tenant, *shard = tn, sn
	return true
}
