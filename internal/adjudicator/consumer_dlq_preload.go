package adjudicator

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
)

// dlqMove describes one active delivery about to move to the DLQ via toDLQ.
type dlqMove struct {
	t    *runCTenant
	band consumerkey.ConsumerBand
	ev   consumerkey.ConsumerEvent
}

// dlqEvictTarget describes a tenant whose DLQ must drop at least excess bytes
// to fit dead_letter_max_size_per_tenant.
type dlqEvictTarget struct {
	t      *runCTenant
	excess uint64
}

func satAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func bytesOver(held, added, limit uint64) (uint64, bool) {
	if held > limit {
		return satAdd(held-limit, added), true
	}
	room := limit - held
	if added > room {
		return added - room, true
	}
	return 0, false
}

// growWindowWant returns a preload size strictly larger than w's base while
// covering need entries.
func growWindowWant(w *kvcache.Window, need int) int {
	if base := len(w.Base()); base >= need {
		return max(kvstage.DefaultWindow, 2*base)
	}
	return max(need, kvstage.DefaultWindow)
}

func (d *consumerDLQ) gatherLookup(g *kvstage.PreloadGather, key []byte, err error) kvstage.Step[struct{}] {
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if _, ab, ok := kvstage.Gather(g, d.core.kv.Lookup(key)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	return kvstage.Ready(struct{}{})
}

// gatherFreePos queues the keys that freePos reads for ev of t in c:
// StreamBySeqKey, and when withPeers is true, each peer Consumer's shard
// metadata and hold keys for ev.Pos.
func (d *consumerDLQ) gatherFreePos(g *kvstage.PreloadGather, c *runConsumer, t *runCTenant, ev consumerkey.ConsumerEvent, withPeers bool) kvstage.Step[struct{}] {
	if c.def.IsQueue {
		return kvstage.Ready(struct{}{})
	}
	key, err := streamkey.StreamBySeqKey(c.def.Stream, t.tenant, ev.Seq)
	if _, ab, ok := d.gatherLookup(g, key, err).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if !withPeers {
		return kvstage.Ready(struct{}{})
	}
	consumers, _ := d.core.set.Stream(c.def.Stream)
	for _, id := range consumers {
		if id == c.id {
			continue
		}
		if _, ab, ok := d.gatherLookup(g, consumerkey.ConsumerShardMetaKey(id), nil).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		key, err = consumerkey.ConsumerHeldPosKey(id, t.tenant, consumerkey.HeldByDLQ, ev.Pos)
		if _, ab, ok := d.gatherLookup(g, key, err).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		key, err = consumerkey.ConsumerHeldPosKey(id, t.tenant, consumerkey.HeldByOutOfStream, ev.Pos)
		if _, ab, ok := d.gatherLookup(g, key, err).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	return kvstage.Ready(struct{}{})
}

// gatherHoldWindows queues t's held-position windows for moveMinHeld when
// releasing up to need DLQ holds.
func (d *consumerDLQ) gatherHoldWindows(g *kvstage.PreloadGather, t *runCTenant, need int) kvstage.Step[struct{}] {
	dlqHeld := t.dlqHeld()
	d.core.kv.WantWindow(dlqHeld.Span(), need+1)
	if _, ab, ok := kvstage.Gather(g, d.core.kv.Load(dlqHeld)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	outHeld := t.outHeld()
	d.core.kv.WantWindow(outHeld.Span(), 1)
	if _, ab, ok := kvstage.Gather(g, d.core.kv.Load(outHeld)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	return kvstage.Ready(struct{}{})
}

// prefetchMoves reads the hold keys, ordering-key locks, and (when a DLQ size
// cap can immediately evict the events) freePos and eviction keys needed by
// toDLQ for moves. Every missing key is queued into one preload round.
func (d *consumerDLQ) prefetchMoves(c *runConsumer, moves []dlqMove) kvstage.Step[struct{}] {
	if len(moves) == 0 {
		return kvstage.Ready(struct{}{})
	}
	maxTenant, hasTenantCap := c.def.DeadLetterMaxSizePerTenant.Get()
	maxShard, hasShardCap := c.def.DeadLetterMaxSize.Get()
	checkCaps := !defectOn(defectIgnoresDLQMaxSize) && (hasTenantCap || hasShardCap)
	var addedByPart map[string]uint64
	var tenantsByPart map[string]*runCTenant
	var movesByPart map[string][]dlqMove
	var totalAdded uint64
	if checkCaps && hasTenantCap {
		addedByPart = map[string]uint64{}
		tenantsByPart = map[string]*runCTenant{}
		movesByPart = map[string][]dlqMove{}
	}
	var g kvstage.PreloadGather
	for _, m := range moves {
		key, err := consumerkey.ConsumerHeldPosKey(c.id, m.t.tenant, consumerkey.HeldByDLQ, m.ev.Pos)
		if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if m.band == consumerkey.BandOutOfStream {
			key, err = consumerkey.ConsumerHeldPosKey(c.id, m.t.tenant, consumerkey.HeldByOutOfStream, m.ev.Pos)
			if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
		}
		if orderingKey, has := m.ev.OrderingKey.Get(); has {
			key, err = consumerkey.ConsumerOrderingKey(c.id, m.t.tenant, m.band, orderingKey)
			if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
		}
		if checkCaps && hasTenantCap {
			part := string(m.t.part)
			addedByPart[part] = satAdd(addedByPart[part], uint64(m.ev.Size))
			tenantsByPart[part] = m.t
			movesByPart[part] = append(movesByPart[part], m)
		}
		if checkCaps && hasShardCap {
			totalAdded = satAdd(totalAdded, uint64(m.ev.Size))
		}
	}
	if checkCaps {
		// Immediate eviction calls prefetchHolds on the newly inserted entry,
		// which also looks up HeldByOutOfStream and freePos keys.
		gatherImmediateEvict := func(m dlqMove) kvstage.Step[struct{}] {
			if m.band == consumerkey.BandInStream {
				key, err := consumerkey.ConsumerHeldPosKey(c.id, m.t.tenant, consumerkey.HeldByOutOfStream, m.ev.Pos)
				if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
					return ab.Into[struct{}]()
				}
			}
			return d.gatherFreePos(&g, c, m.t, m.ev, true)
		}
		var freePrefetched map[string]bool
		if hasTenantCap {
			freePrefetched = map[string]bool{}
			var targets []dlqEvictTarget
			for _, part := range slices.Sorted(maps.Keys(tenantsByPart)) {
				t := tenantsByPart[part]
				excess, over := bytesOver(t.stats.HeldBytes(), addedByPart[part], maxTenant)
				if !over {
					continue
				}
				freePrefetched[part] = true
				for _, m := range movesByPart[part] {
					if _, ab, ok := gatherImmediateEvict(m).Unwrap(); !ok {
						return ab.Into[struct{}]()
					}
				}
				if _, ab, ok := d.gatherHoldWindows(&g, t, len(movesByPart[part])).Unwrap(); !ok {
					return ab.Into[struct{}]()
				}
				if t.stats.DLQCount > 0 {
					targets = append(targets, dlqEvictTarget{t: t, excess: excess})
				} else if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(t.dlq())); !ok && ab.IsFault() {
					return ab.Into[struct{}]()
				}
			}
			if len(targets) > 0 {
				if _, ab, ok := kvstage.Gather(&g, d.prefetchTenantEvictions(c, targets, maxConsumerChanges)); !ok && ab.IsFault() {
					return ab.Into[struct{}]()
				}
			}
		}
		if hasShardCap {
			if excess, over := bytesOver(c.meta.HeldBytes(), totalAdded, maxShard); over {
				seenHold := map[string]bool{}
				for _, m := range moves {
					part := string(m.t.part)
					if freePrefetched[part] {
						continue
					}
					if _, ab, ok := gatherImmediateEvict(m).Unwrap(); !ok {
						return ab.Into[struct{}]()
					}
					if !seenHold[part] {
						seenHold[part] = true
						if _, ab, ok := d.gatherHoldWindows(&g, m.t, len(moves)).Unwrap(); !ok {
							return ab.Into[struct{}]()
						}
						if m.t.stats.DLQCount == 0 {
							if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(m.t.dlq())); !ok && ab.IsFault() {
								return ab.Into[struct{}]()
							}
						}
					}
				}
				if c.meta.ShardDLQCount > 0 {
					if _, ab, ok := kvstage.Gather(&g, d.prefetchShardEvictions(c, maxConsumerChanges, opt.None[ids.EpochMicros](), opt.Some(excess))); !ok && ab.IsFault() {
						return ab.Into[struct{}]()
					}
				}
			}
		}
	}
	return g.Done()
}

// prefetchTenantEvictions loads DLQ entries for targets (up to limit total)
// and prefetches the hold and freePos keys for the oldest prefix needed to
// cover each target's excess bytes.
func (d *consumerDLQ) prefetchTenantEvictions(c *runConsumer, targets []dlqEvictTarget, limit int) kvstage.Step[struct{}] {
	if len(targets) == 0 || limit <= 0 {
		return kvstage.Ready(struct{}{})
	}
	perTenant := max(1, (limit+len(targets)-1)/len(targets))
	var g kvstage.PreloadGather
	for _, target := range targets {
		if target.t.stats.DLQCount == 0 {
			continue
		}
		w := target.t.dlq()
		want := int(min(uint64(perTenant), target.t.stats.DLQCount)) + 1
		d.core.kv.WantWindow(w.Span(), want)
		if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(w)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	remaining := limit
	for _, target := range targets {
		if remaining <= 0 {
			break
		}
		if target.t.stats.DLQCount == 0 {
			continue
		}
		w := target.t.dlq()
		capN := int(min(uint64(remaining), target.t.stats.DLQCount))
		raw := w.Peek(capN)
		var kvs []commitrequest.KeyValue
		var dropped uint64
		for _, kv := range raw {
			rec, err := consumerkey.DecodeConsumerDeadLetter(kv.Value)
			if err != nil {
				return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
			}
			kvs = append(kvs, kv)
			dropped = satAdd(dropped, uint64(rec.Event.Size))
			if dropped >= target.excess {
				break
			}
		}
		if len(kvs) > 0 {
			if _, ab, ok := kvstage.Gather(&g, d.prefetchHolds(c, target.t, kvs, true)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
		remaining -= len(kvs)
		if dropped < target.excess && remaining > 0 && !w.Complete() && len(raw) < capN {
			d.core.kv.WantWindow(w.Span(), growWindowWant(w, capN+1))
			kvstage.Gather(&g, kvstage.Missing[struct{}]())
			break
		}
	}
	return g.Done()
}

// prefetchShardEvictions loads up to limit oldest DLQ entries across all
// tenants of c (stopping at cutoff when set, or once needBytes are covered
// when set) and prefetches their tenant stats, DLQ windows, hold keys, and
// freePos keys.
func (d *consumerDLQ) prefetchShardEvictions(c *runConsumer, limit int, cutoff opt.Val[ids.EpochMicros], needBytes opt.Val[uint64]) kvstage.Step[struct{}] {
	if limit <= 0 {
		return kvstage.Ready(struct{}{})
	}
	d.core.kv.WantWindow(c.dlq.age.Span(), limit+1)
	if _, ab, ok := d.core.kv.Load(c.dlq.age).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	cut, hasCut := cutoff.Get()
	rawAge := c.dlq.age.Peek(limit)
	type eligibleEntry struct {
		at     ids.EpochMicros
		ageKey []byte
		tenant keyspace.Tenant
		t      *runCTenant
	}
	var eligible []eligibleEntry
	allEligible := true
	for _, kv := range rawAge {
		_, at, tenant, err := consumerkey.DecodeConsumerDLQAgeKey(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if hasCut && at > cut {
			allEligible = false
			break
		}
		eligible = append(eligible, eligibleEntry{at: at, ageKey: kv.Key, tenant: tenant, t: nil})
	}
	ageShort := allEligible && !c.dlq.age.Complete() && len(rawAge) < limit
	if len(eligible) == 0 {
		if ageShort {
			d.core.kv.WantWindow(c.dlq.age.Span(), growWindowWant(c.dlq.age, limit+1))
			return kvstage.Missing[struct{}]()
		}
		return kvstage.Ready(struct{}{})
	}
	perTenant := max(1, (limit+len(eligible)-1)/len(eligible))
	var g kvstage.PreloadGather
	for i, e := range eligible {
		t, ab, okT := kvstage.Gather(&g, d.core.ctenant(c, e.tenant))
		if !okT {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
			// Queue the tenant's DLQ window in the same preload round while
			// its stats key is missing.
			keys, err := consumerkey.NewConsumerTenantKeys(c.id, e.tenant)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			span := keys.DLQSpan()
			d.core.kv.WantWindow(span, perTenant+1)
			if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(kvcache.NewWindow(span))); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
			continue
		}
		if t.stats.DLQCount == 0 || t.stats.OldestDLQAt != e.at {
			continue
		}
		eligible[i].t = t
		w := t.dlq()
		want := int(min(uint64(perTenant), t.stats.DLQCount)) + 1
		d.core.kv.WantWindow(w.Span(), want)
		if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(w)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	type dlqCursor struct {
		t        *runCTenant
		entries  []commitrequest.KeyValue
		idx      int
		ageKey   []byte
		complete bool
	}
	h := heapx.New(func(a, b *dlqCursor) bool {
		return bytes.Compare(a.ageKey, b.ageKey) < 0
	})
	for _, e := range eligible {
		if e.t == nil {
			continue
		}
		w := e.t.dlq()
		entries := w.Peek(int(min(uint64(limit), e.t.stats.DLQCount)))
		if len(entries) == 0 {
			continue
		}
		_, _, at, _, err := consumerkey.DecodeConsumerDLQKey(entries[0].Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if hasCut && at > cut {
			continue
		}
		ageKey, err := consumerkey.ConsumerDLQAgeKey(c.id, at, e.t.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		h.Push(&dlqCursor{
			t: e.t, entries: entries, ageKey: ageKey,
			complete: w.Complete(),
		})
	}
	pickedByPart := map[string][]commitrequest.KeyValue{}
	tenantByPart := map[string]*runCTenant{}
	target, hasTarget := needBytes.Get()
	var dropped uint64
	count := 0
	needMore := false
	for h.Len() > 0 && count < limit && (!hasTarget || dropped < target) {
		cur, _ := h.Pop()
		kv := cur.entries[cur.idx]
		rec, err := consumerkey.DecodeConsumerDeadLetter(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		part := string(cur.t.part)
		pickedByPart[part] = append(pickedByPart[part], kv)
		tenantByPart[part] = cur.t
		dropped = satAdd(dropped, uint64(rec.Event.Size))
		count++
		cur.idx++
		if cur.idx < len(cur.entries) {
			_, _, nat, _, err := consumerkey.DecodeConsumerDLQKey(cur.entries[cur.idx].Key)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if !hasCut || nat <= cut {
				ageKey, err := consumerkey.ConsumerDLQAgeKey(c.id, nat, cur.t.tenant)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				cur.ageKey = ageKey
				h.Push(cur)
			}
		} else if !cur.complete && count < limit && (!hasTarget || dropped < target) {
			capN := int(min(uint64(limit), cur.t.stats.DLQCount))
			d.core.kv.WantWindow(cur.t.dlq().Span(), growWindowWant(cur.t.dlq(), capN+1))
			needMore = true
			break
		}
	}
	if ageShort && !needMore && count < limit && (!hasTarget || dropped < target) {
		d.core.kv.WantWindow(c.dlq.age.Span(), growWindowWant(c.dlq.age, limit+1))
		needMore = true
	}
	for _, part := range slices.Sorted(maps.Keys(pickedByPart)) {
		if _, ab, ok := kvstage.Gather(&g, d.prefetchHolds(c, tenantByPart[part], pickedByPart[part], true)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if needMore {
		kvstage.Gather(&g, kvstage.Missing[struct{}]())
	}
	return g.Done()
}

// prefetchHolds reads the keys that moveHold or release read for the
// events of the DLQ of t, a tenant of c, with the keys and the values of
// kvs: the counts of each position, the held-position windows, whether the
// Stream has the event, and, when free is true, whether another Consumer
// holds it. It also loads t's DLQ window when kvs includes t's oldest DLQ
// entry. It reads every key before it returns, as deadLetters does.
func (d *consumerDLQ) prefetchHolds(c *runConsumer, t *runCTenant, kvs []commitrequest.KeyValue, free bool) kvstage.Step[struct{}] {
	var g kvstage.PreloadGather
	need := 0
	touchesOldest := false
	for _, kv := range kvs {
		if kv.Key == nil {
			continue
		}
		need++
		rec, err := consumerkey.DecodeConsumerDeadLetter(kv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		if !touchesOldest && t.stats.DLQCount > 0 {
			if _, _, at, _, err := consumerkey.DecodeConsumerDLQKey(kv.Key); err == nil && at == t.stats.OldestDLQAt {
				touchesOldest = true
			}
		}
		key, err := consumerkey.ConsumerHeldPosKey(c.id, t.tenant, consumerkey.HeldByDLQ, rec.Event.Pos)
		if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		key, err = consumerkey.ConsumerHeldPosKey(c.id, t.tenant, consumerkey.HeldByOutOfStream, rec.Event.Pos)
		if _, ab, ok := d.gatherLookup(&g, key, err).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if _, ab, ok := d.gatherFreePos(&g, c, t, rec.Event, free).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if need > 0 {
		if _, ab, ok := d.gatherHoldWindows(&g, t, need).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		if touchesOldest {
			dlq := t.dlq()
			d.core.kv.WantWindow(dlq.Span(), int(min(uint64(need), t.stats.DLQCount))+1)
			if _, ab, ok := kvstage.Gather(&g, d.core.kv.Load(dlq)); !ok && ab.IsFault() {
				return ab.Into[struct{}]()
			}
		}
	}
	return g.Done()
}
