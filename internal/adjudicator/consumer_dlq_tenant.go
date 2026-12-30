package adjudicator

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// The bytes that the DLQ of a Consumer holds for one tenant
// (keyspace.ConsumerTenantStats.HeldBytes) grow only when an event enters
// the DLQ: a REDRIVE moves bytes from the DLQ to the events that came back,
// and the delete of an event from the Stream moves them to the band out of
// the Stream. So the limit of a tenant deletes the oldest events of the
// tenant each time that an event of the tenant enters the DLQ, and the bound
// of the bytes of each tenant of the shard
// (keyspace.ConsumerShardMeta.ConvergedPerTenantBytes) holds whenever that
// limit holds for every tenant with events in the DLQ. Two things leave a
// tenant above the limit: an ALTER that lowers it, and a move to the DLQ
// whose deletes stop at the most changes of an entry. Both leave the bound
// above the limit, and a walk over the tenants with events in the DLQ
// (convergeTenantDLQ) brings each within the limit in steps of ConsumerExpire
// before the bound becomes the limit.

// enforceTenantDLQSize deletes the oldest events of the DLQ of t, a tenant
// of c, until the bytes that the DLQ holds for t fit the
// dead_letter_max_bytes_per_tenant of c, at most limit of them, and returns
// how many it deleted. Then it raises the bound of the bytes of each tenant
// to the bytes of t, when t keeps events in the DLQ. When it stops at limit
// with t above the limit, the bound stays above the limit, and the walk of
// the tenants goes back to t.
func (d *consumerDLQ) enforceTenantDLQSize(c *runConsumer, t *runCTenant, limit int) kvstage.Step[int] {
	if defectOn(defectIgnoresDLQMaxSize) {
		return kvstage.Ready(0)
	}
	n := 0
	most, has := c.def.DeadLetterMaxSizePerTenant.Get()
	if has && t.stats.DLQCount > 0 && t.stats.HeldBytes() > most && limit > 0 {
		target := []dlqEvictTarget{{t: t, excess: t.stats.HeldBytes() - most}}
		if _, ab, ok := d.prefetchTenantEvictions(c, target, limit).Unwrap(); !ok {
			return ab.Into[int]()
		}
	}
	for has && t.stats.DLQCount > 0 && t.stats.HeldBytes() > most {
		if n == limit {
			d.core.setMore(true)
			if err := d.rewindDLQWalk(c, t); err != nil {
				return kvstage.Fault[int](err)
			}
			break
		}
		if _, ab, ok := d.evictTenantDLQ(c, t).Unwrap(); !ok {
			return ab.Into[int]()
		}
		n++
	}
	if held := t.stats.HeldBytes(); t.stats.DLQCount > 0 && held > c.meta.ConvergedPerTenantBytes {
		c.meta.ConvergedPerTenantBytes = held
		d.core.putMeta(c)
	}
	return kvstage.Ready(n)
}

// rewindDLQWalk records that the walk of the tenants of c with events in the
// DLQ goes back to the key of the oldest event of t, one of them, which stays
// above its limit.
func (d *consumerDLQ) rewindDLQWalk(c *runConsumer, t *runCTenant) error {
	key, err := consumerkey.ConsumerDLQAgeKey(c.id, t.stats.OldestDLQAt, t.tenant)
	if err != nil {
		return err
	}
	if c.dlq.rewind == nil || bytes.Compare(key, c.dlq.rewind) < 0 {
		c.dlq.rewind = key
	}
	return nil
}

// convergeTenantDLQ takes a step of the walk over the tenants of c with
// events in the DLQ, in the order of the keys of their oldest events, that
// brings the bytes of each within the dead_letter_max_bytes_per_tenant of c,
// while the bound of the bytes of each tenant is above that limit. A step
// reads at most walkWindow tenants and deletes at most limit events, and
// a step that deletes none writes nothing. The cursor of the walk is in the
// memory of the leader: a new leader, or a walk with another limit, starts
// again from the first tenant. When the walk reaches the end with no tenant
// left above the limit in the run, the bound becomes the limit. A Consumer
// with no walk to take lets go of the cursor that it holds.
func (d *consumerDLQ) convergeTenantDLQ(c *runConsumer, limit int) kvstage.Step[struct{}] {
	most, has := c.def.DeadLetterMaxSizePerTenant.Get()
	s := c.sched
	if !has || c.meta.ConvergedPerTenantBytes <= most || defectOn(defectIgnoresDLQMaxSize) {
		if s.dlqWalk != nil {
			c.dlq.walk = opt.Some(dlqWalkUpdate{next: nil, limit: 0})
		}
		return kvstage.Ready(struct{}{})
	}
	span := consumerkey.ConsumerDLQAgeSpan(c.id)
	pos := s.dlqWalk
	if pos == nil || s.dlqWalkLimit != most {
		pos = span.Start
	}
	w := kvcache.NewWindow(keyspace.Span{Start: pos, End: span.End})
	d.core.kv.WantLoose(w.Span(), walkWindow)
	if _, ab, ok := d.core.kv.Load(w).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	raw := w.Peek(walkWindow)
	entries, more := walkEntries(d.core.kv, w)
	tenants := make([]*runCTenant, 0, len(entries))
	var g kvstage.PreloadGather
	for _, e := range entries {
		_, _, tenant, err := consumerkey.DecodeConsumerDLQAgeKey(e.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		t, ab, ok := kvstage.Gather(&g, d.core.ctenant(c, tenant))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		tenants = append(tenants, t)
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	var over []dlqEvictTarget
	for _, t := range tenants {
		if t.stats.DLQCount > 0 && t.stats.HeldBytes() > most {
			over = append(over, dlqEvictTarget{t: t, excess: t.stats.HeldBytes() - most})
		}
	}
	if len(over) > 0 && limit > 0 {
		if _, ab, ok := d.prefetchTenantEvictions(c, over, limit).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	var next []byte
	n := 0
	for i, t := range tenants {
		used, ab, ok := d.enforceTenantDLQSize(c, t, limit-n).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		n += used
		if t.stats.DLQCount > 0 && t.stats.HeldBytes() > most {
			next = entries[i].Key
			break
		}
	}
	switch {
	case next != nil:
	case more && len(raw) > 0:
		next = append(bytes.Clone(raw[len(raw)-1].Key), 0)
	case c.dlq.rewind != nil:
		next = c.dlq.rewind
	default:
		c.meta.ConvergedPerTenantBytes = most
		d.core.putMeta(c)
	}
	if next != nil {
		d.core.setMore(true)
	}
	c.dlq.walk = opt.Some(dlqWalkUpdate{next: next, limit: most})
	return kvstage.Ready(struct{}{})
}
