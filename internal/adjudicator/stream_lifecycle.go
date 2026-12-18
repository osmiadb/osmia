package adjudicator

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
)

// oldestTenant returns the tenant of the oldest visible event of s, with
// the visible_at of the event. found is false when s has no visible event.
func (r *streamRun) oldestTenant(s *runStream) (t *runTenant, visibleAt ids.EpochMicros, found, ok bool) {
	kv, found, ok := r.kv.first(s.ages)
	if !ok || !found {
		return nil, 0, found, ok
	}
	_, visibleAt, seq, err := streamkey.DecodeStreamShardAgeKey(kv.Key)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return nil, 0, false, false
	}
	if t, ok = r.partTenant(s, kv.Value); !ok {
		return nil, 0, false, false
	}
	if t.stats.VisibleCount == 0 || t.stats.OldestVisibleAt != visibleAt || t.stats.OldestVisibleSeq != seq {
		r.err = fmt.Errorf("stream %d has an oldest visible event of a tenant at the sequence number %d that the counts of the tenant do not name", s.id, seq)
		return nil, 0, false, false
	}
	return t, visibleAt, true, true
}

// partTenant returns the tenant of s whose tenant part is part.
func (r *streamRun) partTenant(s *runStream, part []byte) (*runTenant, bool) {
	tenant, err := streamkey.DecodeStreamTenantPart(part)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return nil, false
	}
	return r.tenant(s, tenant)
}

// removeOldest deletes the oldest visible event of t, a tenant of s, and the
// state of each Consumer of s that is not in its DLQ. It returns false when
// the run does not have what it needs.
func (r *streamRun) removeOldest(s *runStream, t *runTenant) bool {
	kv, found, ok := r.kv.first(t.byVisible())
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount)
		return false
	}
	_, _, visibleAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	ev, err := streamkey.DecodeStreamByVisibleAtValue(kv.Value)
	if err != nil {
		r.err = err
		return false
	}
	if visibleAt != t.stats.OldestVisibleAt || seq != t.stats.OldestVisibleSeq {
		r.err = fmt.Errorf("stream %d has a tenant whose oldest visible event is not the first of its index by visible_at", s.id)
		return false
	}
	held, ok := r.purgeConsumers(s, t, kv.Key, ev)
	if !ok {
		return false
	}
	ce, err := consumerEvent(kv.Key, ev)
	if err != nil {
		r.err = err
		return false
	}
	return r.removeVisible(s, t, ce, !held)
}

// expire deletes the visible events of s that have been visible for maxAge
// or longer, from the oldest, at most limit of them, or all of them when
// limit is negative. When it stops at a visible event that stays, stays is
// true, and stay is the visible_at of that event. ok is false when the run
// does not have what it needs.
func (r *streamRun) expire(s *runStream, maxAge ids.DurationMicros, limit int) (stay ids.EpochMicros, stays, ok bool) {
	if !r.shardStats(s) {
		return 0, false, false
	}
	if r.now < ids.EpochMicros(math.MinInt64).Add(maxAge) {
		return 0, false, true
	}
	cutoff := r.now.Sub(maxAge)
	for removed := 0; removed != limit; removed++ {
		t, visibleAt, found, ok := r.oldestTenant(s)
		if !ok {
			return 0, false, false
		}
		if !found {
			return 0, false, true
		}
		if visibleAt > cutoff {
			return visibleAt, true, true
		}
		if !r.removeOldest(s, t) {
			return 0, false, false
		}
		r.str.expired = true
	}
	return 0, false, true
}

// due reports whether a scheduled event with the visible_at at becomes
// visible at the leader time of the run.
func (r *streamRun) due(at ids.EpochMicros) bool {
	return at <= r.now || defectOn(defectVisibleEarly)
}

// promote makes the scheduled events of s whose visible_at is at or before
// the leader time visible, from the earliest, at most limit of them. Their
// bytes stay at their positions. When it made limit of them visible, the
// run has more work: more of them can be due.
func (r *streamRun) promote(s *runStream, limit int) {
	for n := 0; n < limit; n++ {
		done, ok := r.promoteNext(s)
		if !ok {
			if r.kv.missing {
				r.prefetchPromotion(s, limit-n)
			}
			return
		}
		if done {
			return
		}
	}
	r.sched.More = true
}

// promoteNext makes the next scheduled event of s visible when its
// visible_at is at or before the leader time: the first in the order of
// visible_at and then of seq, across the tenants. done is true when s has
// no such event, and ok is false when the run does not have what it needs.
// When the next scheduled event is not due, the run leaves its visible_at.
func (r *streamRun) promoteNext(s *runStream) (done, ok bool) {
	kv, found, ok := r.kv.first(s.scheds)
	if !ok || !found {
		return true, ok
	}
	_, at, seq, err := streamkey.DecodeStreamShardSchedKey(kv.Key)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return false, false
	}
	if !r.due(at) {
		r.leave(DeadlineScheduled, at)
		return true, true
	}
	if !r.shardStats(s) {
		return false, false
	}
	t, ok := r.partTenant(s, kv.Value)
	if !ok {
		return false, false
	}
	if t.stats.ScheduledCount == 0 || t.stats.NextScheduledAt != at || t.stats.NextScheduledSeq != seq {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant that the counts of the tenant do not name", s.id)
		return false, false
	}
	first, found, ok := r.kv.first(t.schedByTime())
	if !ok {
		return false, false
	}
	var id [16]byte
	if found {
		var firstAt ids.EpochMicros
		var firstSeq uint64
		if _, _, firstAt, firstSeq, err = streamkey.DecodeStreamSchedByTimeKey(first.Key); err == nil {
			id, err = streamkey.DecodeStreamEventIDValue(first.Value)
		}
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return false, false
		}
		found = firstAt == at && firstSeq == seq
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant that is not the first of its index by visible_at", s.id)
		return false, false
	}
	ev, found, ok := r.scheduledEvent(s, t, id)
	if !ok {
		return false, false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant with no key by event ID", s.id)
		return false, false
	}
	if !r.unschedule(s, t, id, ev) {
		return false, false
	}
	byVisible := streamkey.StreamByVisibleAtValue{
		StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, EventID: id,
		OrderingKey: ev.OrderingKey,
	}
	if !r.becomeVisible(s, t, ev.Seq, ev.VisibleAt, byVisible) {
		return false, false
	}
	r.putStats(t)
	return false, true
}

// prefetchPromotion asks for what the next n promotions of s need, as far as
// the run knows it: the counts and the scheduled events by visible_at of the
// tenants of the next scheduled events, and the keys by event ID of the
// scheduled events of the tenants that the run has. So the promotion of
// many events reads them in a few rounds, and not in one round for each
// event.
func (r *streamRun) prefetchPromotion(s *runStream, n int) {
	for _, kv := range s.scheds.Peek(n) {
		_, at, _, err := streamkey.DecodeStreamShardSchedKey(kv.Key)
		if err != nil || !r.due(at) {
			return
		}
		tenant, err := streamkey.DecodeStreamTenantPart(kv.Value)
		if err != nil {
			return
		}
		st := s.id
		if key, err := streamkey.StreamTenantStatsKey(st, tenant); err == nil {
			r.kv.loads.wantPoint(key)
		}
		if span, err := streamkey.StreamSchedByTimeSpan(st, tenant); err == nil {
			r.kv.loads.wantWindow(span, streamWindow)
		}
		t, found := s.byPart[string(kv.Value)]
		if !found {
			continue
		}
		for _, e := range t.schedByTime().Peek(n) {
			_, _, eat, _, err := streamkey.DecodeStreamSchedByTimeKey(e.Key)
			if err != nil || !r.due(eat) {
				break
			}
			id, err := streamkey.DecodeStreamEventIDValue(e.Value)
			if err != nil {
				break
			}
			if key, err := streamkey.StreamSchedByIDKey(st, tenant, id); err == nil {
				r.kv.loads.wantPoint(key)
			}
		}
	}
}
