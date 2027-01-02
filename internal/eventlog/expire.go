package eventlog

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/kvstage"
)

func (r *eventRun) expire(op commitrequest.EventExpire) kvstage.Step[struct{}] {
	s := r.eventLog(op.Event)
	shardStats, ab, ok := r.shardStats(s).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	if shardStats.Count == 0 {
		return kvstage.Ready(struct{}{})
	}
	maxAge := op.MaxAgeMicros
	effectiveNow := min(r.dctx.CommitDate, r.dctx.DeletableUpTo)
	if effectiveNow < ids.EpochMicros(math.MinInt64).Add(maxAge) {
		return kvstage.Ready(struct{}{})
	}
	cutoff := effectiveNow.Sub(maxAge)

	removed := 0
	writeBytes := 0
	for {
		fkv, ab, ok := r.stage.First(s.ages).Unwrap()
		if !ok {
			if !ab.IsFault() {
				r.prefetchExpire(s, cutoff)
			}
			return ab.Into[struct{}]()
		}
		akv, found := fkv.Get()
		if !found {
			return kvstage.Ready(struct{}{})
		}
		_, oldestEmittedAt, oldestSeq, err := eventkey.DecodeEventShardAgeKey(akv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
		}
		if oldestEmittedAt > cutoff {
			r.leaveDeleteDue(oldestEmittedAt, maxAge)
			return kvstage.Ready(struct{}{})
		}
		if removed >= MaxEventExpireBatch || writeBytes >= MaxEventExpireWriteBytes {
			r.more = true
			return kvstage.Ready(struct{}{})
		}
		tn, err := eventkey.DecodeEventTenantPart(akv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
		}
		t, ab, ok := r.partition(s, tn).Unwrap()
		if !ok {
			if !ab.IsFault() {
				r.prefetchExpire(s, cutoff)
			}
			return ab.Into[struct{}]()
		}
		if t.stats.Count == 0 || t.stats.OldestEmittedAt != oldestEmittedAt || t.stats.OldestSeq != oldestSeq {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d has an oldest event of a tenant at sequence %d that the counts of the tenant do not name", s.id, oldestSeq))
		}

		deletedAny := false
		stoppedByCutoff := false
		for removed < MaxEventExpireBatch && writeBytes < MaxEventExpireWriteBytes {
			bfkv, ab, ok := r.stage.First(t.bySeq()).Unwrap()
			if !ok {
				if !ab.IsFault() {
					r.prefetchExpire(s, cutoff)
				}
				return ab.Into[struct{}]()
			}
			bkv, bfound := bfkv.Get()
			if !bfound {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d has a tenant with %d events and no event in its index by _seq", s.id, t.stats.Count))
			}
			_, _, seq, err := eventkey.DecodeEventBySeqKey(bkv.Key)
			if err != nil {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
			}
			evVal, err := eventkey.DecodeEventBySeqValue(bkv.Value)
			if err != nil {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
			}
			if !deletedAny && (seq != t.stats.OldestSeq || evVal.EmittedAt != t.stats.OldestEmittedAt) {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d has a tenant whose oldest event does not match the head of its index by _seq", s.id))
			}
			if evVal.EmittedAt > cutoff {
				stoppedByCutoff = true
				break
			}
			if t.stats.Count == 0 || t.stats.Bytes < uint64(evVal.Size) || s.shard.Count == 0 || s.shard.Bytes < uint64(evVal.Size) {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d deletes an event of %d bytes, and its counts do not hold it", s.id, evVal.Size))
			}
			if !deletedAny {
				r.dropAge(s, t)
				if err := r.dropMinPos(s, t); err != nil {
					return kvstage.Fault[struct{}](err)
				}
				deletedAny = true
			}
			byEmittedKey, err := eventkey.EventByEmittedAtKey(s.id, t.tenant, evVal.EmittedAt, seq)
			if err != nil {
				return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
			}
			t.bySeq().Remove(bkv.Key)
			t.byEmittedAt().Remove(byEmittedKey)
			r.stage.DelConflict(bkv.Key)
			r.stage.DelConflict(byEmittedKey)
			s.deleted = append(s.deleted, uint64(evVal.Pos))
			s.shard.Count--
			s.shard.Bytes -= uint64(evVal.Size)
			s.shardDirty = true
			t.stats.Count--
			t.stats.Bytes -= uint64(evVal.Size)
			removed++
			writeBytes += len(bkv.Key) + len(byEmittedKey) + 16
			if t.stats.Count == 0 {
				break
			}
		}

		if !deletedAny && stoppedByCutoff {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d has a tenant age key at %d that precedes its first event by _seq", s.id, oldestEmittedAt))
		}
		if !deletedAny {
			r.more = true
			return kvstage.Ready(struct{}{})
		}
		if t.stats.Count == 0 {
			t.has = false
			t.stats = eventkey.EventTenantStats{}
			t.statsDirty = true
			r.stage.Del(t.statsKey)
			writeBytes += len(t.statsKey)
			continue
		}
		nfkv, ab, ok := r.stage.First(t.bySeq()).Unwrap()
		if !ok {
			if !ab.IsFault() {
				r.prefetchExpire(s, cutoff)
			}
			return ab.Into[struct{}]()
		}
		nkv, nfound := nfkv.Get()
		if !nfound {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d has a tenant with %d remaining events and no event in its index by _seq", s.id, t.stats.Count))
		}
		_, _, nextSeq, err := eventkey.DecodeEventBySeqKey(nkv.Key)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
		}
		nextVal, err := eventkey.DecodeEventBySeqValue(nkv.Value)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", s.id, err))
		}
		t.stats.OldestEmittedAt = nextVal.EmittedAt
		t.stats.OldestSeq = nextSeq
		t.stats.MinLivePos = nextVal.Pos
		r.putAge(s, t)
		if err := r.putMinPos(s, t); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		r.putStats(t)
		writeBytes += len(t.statsKey) + eventkey.EventTenantStatsValueSize + len(t.part) + 64
	}
}

func (r *eventRun) prefetchExpire(s *runEvent, cutoff ids.EpochMicros) {
	if !s.ages.Loaded() || (!s.ages.Complete() && len(s.ages.Base()) < MaxExpirePrefetchPartitions) {
		r.stage.WantWindowFill(s.ages.Span(), 1, MaxExpirePrefetchPartitions)
	}
	for _, kv := range s.ages.Peek(MaxExpirePrefetchPartitions) {
		_, oldestEmittedAt, _, err := eventkey.DecodeEventShardAgeKey(kv.Key)
		if err != nil || oldestEmittedAt > cutoff {
			return
		}
		tn, err := eventkey.DecodeEventTenantPart(kv.Value)
		if err != nil {
			return
		}
		if key, err := eventkey.EventTenantStatsKey(s.id, tn); err == nil {
			r.stage.WantPoint(key)
		}
		if span, err := eventkey.EventBySeqSpan(s.id, tn); err == nil {
			r.stage.WantWindowFill(span, 1, kvstage.DefaultWindow)
		}
	}
}
