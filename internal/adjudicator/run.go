package adjudicator

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/outboxstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The bounds of the cache of the state of the Streams of one Adjudicator.
const (
	// maxStreamCacheBytes is the memory budget of the cache.
	maxStreamCacheBytes = 16 << 20
	// smallStreamCacheBytes is the budget with the small thresholds of the
	// test-only build.
	smallStreamCacheBytes = 16 << 10
	// streamWindow is the number of keys of the first read of the oldest
	// events of a Stream or of a tenant. A decision that needs more reads
	// twice as many.
	streamWindow = kvstage.DefaultWindow
)

// streamCache holds the state of the Streams of the shard that the decisions
// read: a kvstage.Cache of its points and windows, the Consumers of the shard,
// the tick UUID generator, and the outbox configuration.
type streamCache struct {
	cache *kvstage.Cache
	// cons holds the Consumers of the shard. Only the holder of the token
	// of serial uses it.
	cons consumers
	// newID gives the event IDs of the ticks of the automatic firing of the
	// Schedules: UUIDs of version 7 of the leader clock.
	newID func() uuid.UUID
	// outbox is what the operations of EMIT ASYNC INTO need of the shard.
	outbox outboxstage.Config
	// diskFull reports whether free disk space is currently below
	// disk_write_stop_bytes.
	diskFull func() bool
}

func newStreamCache(floor logentry.LSN, maxBytes int64, newID func() uuid.UUID, diskFull func() bool) streamCache {
	return streamCache{
		cache:    kvstage.NewCache(floor, maxBytes),
		newID:    newID,
		diskFull: diskFull,
	}
}

// streamLoads holds what the decisions of one request need, and what preload
// read of it. It lives across the tries of the request.
type streamLoads struct {
	// streams are the Streams that the request references.
	streams []logentry.StreamID
	kv      *kvstage.Loads
	// catalog is the catalog version whose ConsumerSet the decision needs,
	// needSet is true when the cache does not hold it, and set is the set
	// that preload read.
	catalog logentry.LSN
	needSet bool
	set     ConsumerSet
}

func newStreamLoads() *streamLoads {
	return &streamLoads{kv: kvstage.NewLoads()}
}

// preload loads the requested ConsumerSet when missing and delegates KV
// preloading to kvstage.Cache.Preload.
func (c *streamCache) preload(ctx context.Context, loads *streamLoads, read commitrequest.ReadState) error {
	if loads == nil {
		return nil
	}
	if loads.needSet && c.cons.source != nil {
		set, err := c.cons.source(ctx, loads.catalog)
		if err != nil {
			return err
		}
		loads.set, loads.needSet = set, false
	}
	return c.cache.Preload(ctx, loads.kv, read)
}

// TransitionSchedule is what the operation of a run left for the
// transitions over time: More is true when it left work that a next request
// of the same operation does now, and NextDue holds the earliest wall-clock
// deadline and the earliest monotonic end of an ack_wait that it left.
type TransitionSchedule struct {
	More    bool
	NextDue commitrequest.NextDue
}

// transitionOnly reports whether req does nothing but the changes over time
// of the Streams, the Consumers, and the Schedules: StreamExpire,
// StreamPromote, ConsumerDeliver, ConsumerExpire, ConsumerBackfill, and
// ScheduleFire, or an operation of EMIT ASYNC INTO that runs alone. Its
// entry is empty when nothing changes, and then it makes no entry.
func transitionOnly(req commitrequest.Request) bool {
	if (len(req.StreamOps) == 0 && len(req.DomainOps) == 0) || len(req.Mutations) > 0 || len(req.Marks) > 0 || len(req.CommitFills) > 0 ||
		len(req.BitmapEdits) > 0 || req.EmitCompletion.IsSome() || req.CatalogChange.IsSome() {
		return false
	}
	for _, op := range req.StreamOps {
		if !op.IsTransitionOnly() {
			return false
		}
	}
	for _, op := range req.DomainOps {
		if !op.IsTransitionOnly() {
			return false
		}
	}
	return true
}

// positionRanges returns the positions as ranges in increasing order that do
// not overlap and do not touch.
func positionRanges(positions []uint64) []logentry.StreamPosRange {
	ps := slices.Clone(positions)
	slices.Sort(ps)
	ps = slices.Compact(ps)
	var out []logentry.StreamPosRange
	for _, p := range ps {
		if n := len(out); n > 0 && out[n-1].End == logentry.StreamPos(p) {
			out[n-1].End++
			continue
		}
		out = append(out, logentry.StreamPosRange{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)})
	}
	return out
}

// commit records the entry at lsn, which the Journal took: it drops each
// item that a mutation of mutations writes and each item in a range that
// the run r truncated, and then holds the state that r wrote.
func (c *streamCache) commit(lsn logentry.LSN, mutations []logentry.Mutation, r *runCoord, ext kvstage.DomainDecision) {
	if r.str != nil {
		if r.str.dropped {
			testport.Scene(sceneDropOldest)
		}
		if r.str.expired {
			testport.Scene(sceneMaxAgeExpired)
		}
		for _, s := range r.str.streams {
			if s.emitted > 0 {
				c.cons.metrics.StreamEmitted(s.id, s.emitted)
			}
		}
	}
	for _, em := range ext.Emitted {
		if em.Count > 0 {
			c.cons.metrics.StreamEmitted(em.ObjectID, em.Count)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(r.skipped())) {
		c.cons.metrics.ScheduleSkipped(id, r.sch.skipped[id])
	}
	if n := r.outboxDelivered(); n > 0 {
		c.cons.metrics.OutboxDelivered(n)
	}
	if n := r.outboxDiscarded(); n > 0 {
		c.cons.metrics.OutboxDiscarded(r.outboxDiscardCause(), n)
	}
	written := writtenRanges(mutations)
	hasStreams := r.str != nil && len(r.str.streams) > 0
	hasWrites := r.kv != nil && r.kv.WritesState()
	hasExt := len(ext.CachePoints) > 0 || len(ext.CacheWindows) > 0 || len(ext.CacheRanges) > 0
	if !hasStreams && !hasWrites && !hasExt && len(written) == 0 {
		c.applyConsumers(r)
		return
	}
	var e kvcache.Commit
	if r.kv != nil {
		e = r.kv.Commit(lsn, written)
	} else {
		e = kvcache.Commit{LSN: lsn, Ranges: written[:len(written):len(written)]}
	}
	if len(ext.CacheRanges) > 0 {
		e.Ranges = append(e.Ranges, ext.CacheRanges...)
	}
	if len(ext.CachePoints) > 0 {
		e.Points = append(e.Points, ext.CachePoints...)
	}
	if len(ext.CacheWindows) > 0 {
		e.Windows = append(e.Windows, ext.CacheWindows...)
	}
	if r.str != nil {
		for _, s := range r.str.streams {
			for _, t := range s.tenants {
				if t.statsDirty {
					v := opt.None[[]byte]()
					if t.has {
						v = opt.Some(streamkey.EncodeStreamTenantStats(t.stats))
					}
					e.Points = append(e.Points, kvcache.Point{Key: t.statsKey, Value: v})
				}
				for _, w := range t.windows {
					if w != nil {
						e.Windows = append(e.Windows, w)
					}
				}
			}
			if s.shardDirty {
				e.Points = append(e.Points, kvcache.Point{Key: streamkey.StreamShardStatsKey(s.id), Value: opt.Some(streamkey.EncodeStreamShardStats(s.shard))})
			}
			if len(s.events) > 0 {
				e.Points = append(e.Points, kvcache.Point{Key: streamkey.StreamEndKey(s.id), Value: opt.Some(streamEndValue(s.end))})
			}
			e.Windows = append(e.Windows, s.ages, s.scheds)
		}
	}
	if r.con != nil {
		for _, rc := range r.con.decider.consList {
			for _, t := range rc.tenants {
				for _, w := range t.windows {
					if w != nil {
						e.Windows = append(e.Windows, w)
					}
				}
			}
			e.Windows = append(e.Windows, rc.dlq.age)
		}
	}
	c.cache.ApplyCommit(e)
	c.applyConsumers(r)
}

// writtenRanges returns the ranges of the state of the Streams that the
// mutations write, in the order of the mutations.
func writtenRanges(mutations []logentry.Mutation) []commitrequest.Range {
	w := &streamWrites{}
	for _, m := range mutations {
		m.AcceptMutation(w)
	}
	return w.ranges
}

// streamWrites collects the ranges of the state of the Streams that the
// mutations that it visits write: the key of a write of a key of the kinds
// of streamKinds, a deletion of a range that overlaps such kinds, and the
// end of a stream of the Stream layer that a mutation of the stream changes.
type streamWrites struct{ ranges []commitrequest.Range }

func (w *streamWrites) VisitTablePut(m logentry.TablePut)       { w.key(m.Key) }
func (w *streamWrites) VisitTableDelete(m logentry.TableDelete) { w.key(m.Key) }

func (w *streamWrites) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	for _, k := range streamKinds {
		if bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
			w.ranges = append(w.ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
			return
		}
	}
}

func (w *streamWrites) VisitStreamAppend(m logentry.StreamAppend) {
	w.ranges = append(w.ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
}

func (w *streamWrites) VisitStreamDelete(m logentry.StreamDelete) {
	w.ranges = append(w.ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
}

func (w *streamWrites) key(key []byte) {
	if k, ok := keys.KindOf(key); ok && slices.Contains(streamKinds, k) {
		w.ranges = append(w.ranges, commitrequest.Point(key))
	}
}
