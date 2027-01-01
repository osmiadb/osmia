package adjudicator

import (
	"bytes"
	"math"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// consumerBackfiller decides initial Consumer START AT backfill steps during a
// run.
//
//exhaustruct:enforce
type consumerBackfiller struct {
	core *consumerDecider
}

// takesVisible reports whether c takes ev when it becomes visible.
func (c *runConsumer) takesVisible(ev consumerkey.ConsumerEvent) bool {
	return c.def.IsQueue || c.meta.Takes(ev.VisibleAt)
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// backfill takes a step of the backfill of the Consumer of op: it walks the
// tenants of the Stream in the order of their keys, and gives the Consumer
// each visible event that it takes and does not have yet: the events from
// its start_at. The Consumer delivers nothing before its backfill ends, so
// each event that it took still waits for a delivery, and a backfill that a
// new leader runs again from the start adds no event twice.
func (b *consumerBackfiller) backfill(op commitrequest.ConsumerBackfill) kvstage.Step[struct{}] {
	c, step := b.core.consumerOf(op.Consumer, op.Stream)
	found, ab, ok := step.Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if !found || c.sched.dropFence.Active() {
		return kvstage.Ready(struct{}{})
	}
	b.core.ensureMeta(c)
	if c.meta.BackfillDone {
		return kvstage.Ready(struct{}{})
	}
	group := streamkey.StreamEventGroupSpan(c.def.Stream)
	pos := c.sched.backfill
	if pos == nil {
		pos = group.Start
	}
	added, limit := 0, commitrequest.MaxBackfilledEvents()
	for {
		if added >= limit || b.core.scanned > b.core.cons.maxScan {
			c.backfill = opt.Some(backfillUpdate{next: pos})
			b.core.setMore(true)
			return kvstage.Ready(struct{}{})
		}
		w := kvcache.NewWindow(keyspace.Span{Start: pos, End: group.End})
		b.core.kv.WantLoose(w.Span(), 1)
		fkv, ab, ok := b.core.kv.First(w).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		kv, found := fkv.Get()
		if !found {
			break
		}
		_, tenant, _, err := streamkey.DecodeStreamEventPrefix(kv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		scope, err := streamkey.StreamEventSpan(c.def.Stream, tenant.Scope())
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		t, ab, ok := b.core.str.streamTenant(c.def.Stream, tenant).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		index := t.byVisible().Span()
		if bytes.Compare(pos, index.End) >= 0 || t.stats.VisibleCount == 0 {
			pos = scope.End
			continue
		}
		from := pos
		if bytes.Compare(from, index.Start) < 0 {
			from = index.Start
		}
		if c.def.Start == ConsumerStartTime {
			startKey, err := streamkey.StreamByVisibleAtKey(c.def.Stream, tenant, ids.Stamp(c.def.StartAtMicros), math.MinInt64, 0)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			if bytes.Compare(from, startKey) < 0 {
				from = startKey
			}
		}
		iw := kvcache.NewWindow(keyspace.Span{Start: from, End: index.End})
		b.core.kv.WantLoose(iw.Span(), streamWindow)
		if _, ab, ok := b.core.kv.Load(iw).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		entries := iw.Peek(streamWindow)
		n, next, step := b.backfillEntries(c, c.def.Stream, tenant, entries, limit-added)
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
		added += n
		switch {
		case next != nil:
			pos = next
		case !iw.Complete() || len(entries) == streamWindow:
			pos = append(bytes.Clone(entries[len(entries)-1].Key), 0)
		default:
			pos = scope.End
		}
	}
	c.meta.BackfillDone = true
	b.core.putMeta(c)
	c.backfill = opt.Some(backfillUpdate{next: nil})
	c.delivery.notify = true
	return kvstage.Ready(struct{}{})
}

// backfillEntries gives c the events of entries, keys of tenant of sid,
// in the index that the backfill of c reads, at most limit of them. It reads
// every key that it needs before it changes anything, so that a run that
// misses keys reads them all at once. next is the key at which the backfill
// stops within entries, or nil when it took them all.
func (b *consumerBackfiller) backfillEntries(c *runConsumer, sid logentry.StreamID, tenant keyspace.Tenant, entries []commitrequest.KeyValue, limit int) (n int, next []byte, step kvstage.Step[struct{}]) {
	type candidate struct {
		ev consumerkey.ConsumerEvent
		id [16]byte
	}
	var cands []candidate
	var g kvstage.PreloadGather
	ct, ab, hasCT := kvstage.Gather(&g, b.core.ctenant(c, tenant))
	if !hasCT && ab.IsFault() {
		return 0, nil, ab.Into[struct{}]()
	}
	for _, e := range entries {
		b.core.scanned++
		_, _, _, visibleAt, _, err := streamkey.DecodeStreamByVisibleAtKey(e.Key)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		key, value := e.Key, e.Value
		v, err := streamkey.DecodeStreamByVisibleAtValue(value)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		if !c.def.IsQueue && visibleAt < c.meta.StartVisibleAt {
			continue
		}
		ev, err := consumerEvent(key, v)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		pkey, err := consumerkey.ConsumerPendingKey(c.id, tenant, consumerkey.BandInStream, consumerkey.VisibleQueuePos(ev), v.EventID)
		if err != nil {
			return 0, nil, kvstage.Fault[struct{}](err)
		}
		val, ab, ok := kvstage.Gather(&g, b.core.kv.Lookup(pkey))
		if !ok {
			if ab.IsFault() {
				return 0, nil, ab.Into[struct{}]()
			}
			continue
		}
		if !val.IsSome() {
			cands = append(cands, candidate{ev: ev, id: v.EventID})
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return 0, nil, ab.Into[struct{}]()
	}
	for i, x := range cands {
		if i == limit {
			key, err := streamkey.StreamByVisibleAtKey(sid, tenant, x.ev.Stamp, x.ev.VisibleAt, x.ev.Seq)
			if err != nil {
				return 0, nil, kvstage.Fault[struct{}](err)
			}
			return i, key, kvstage.Ready(struct{}{})
		}
		if _, ab, ok := b.core.addPending(c, ct, x.id, x.ev).Unwrap(); !ok {
			return 0, nil, ab.Into[struct{}]()
		}
	}
	return len(cands), nil, kvstage.Ready(struct{}{})
}
