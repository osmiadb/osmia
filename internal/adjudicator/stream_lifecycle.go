package adjudicator

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

// oldestTenant returns the tenant of the oldest visible event of s, with
// the visible_at of the event. The returned Step[bool] is false when s has
// no visible event.
func (r *streamRun) oldestTenant(s *runStream) (*runTenant, ids.EpochMicros, Step[bool]) {
	fkv, ab, ok := r.kv.first(s.ages).Unwrap()
	if !ok {
		return nil, 0, ab.Into[bool]()
	}
	kv, found := fkv.Get()
	if !found {
		return nil, 0, Ready(false)
	}
	_, visibleAt, seq, err := streamkey.DecodeStreamShardAgeKey(kv.Key)
	if err != nil {
		return nil, 0, Fault[bool](fmt.Errorf("stream %d: %w", s.id, err))
	}
	t, ab, ok := r.partTenant(s, kv.Value).Unwrap()
	if !ok {
		return nil, 0, ab.Into[bool]()
	}
	if t.stats.VisibleCount == 0 || t.stats.OldestVisibleAt != visibleAt || t.stats.OldestVisibleSeq != seq {
		return nil, 0, Fault[bool](fmt.Errorf("stream %d has an oldest visible event of a tenant at the sequence number %d that the counts of the tenant do not name", s.id, seq))
	}
	return t, visibleAt, Ready(true)
}

// partTenant returns the tenant of s whose tenant part is part.
func (r *streamRun) partTenant(s *runStream, part []byte) Step[*runTenant] {
	tenant, err := streamkey.DecodeStreamTenantPart(part)
	if err != nil {
		return Fault[*runTenant](fmt.Errorf("stream %d: %w", s.id, err))
	}
	return r.tenant(s, tenant)
}

// removeOldest deletes the oldest visible event of t, a tenant of s, and the
// state of each Consumer of s that is not in its DLQ.
func (r *streamRun) removeOldest(s *runStream, t *runTenant) Step[struct{}] {
	fkv, ab, ok := r.kv.first(t.byVisible()).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	kv, found := fkv.Get()
	if !found {
		return Fault[struct{}](fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount))
	}
	_, _, visibleAt, seq, err := streamkey.DecodeStreamByVisibleAtKey(kv.Key)
	if err != nil {
		return Fault[struct{}](err)
	}
	ev, err := streamkey.DecodeStreamByVisibleAtValue(kv.Value)
	if err != nil {
		return Fault[struct{}](err)
	}
	if visibleAt != t.stats.OldestVisibleAt || seq != t.stats.OldestVisibleSeq {
		return Fault[struct{}](fmt.Errorf("stream %d has a tenant whose oldest visible event is not the first of its index by visible_at", s.id))
	}
	held, ab, ok := r.purgeConsumers(s, t, kv.Key, ev).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	ce, err := consumerEvent(kv.Key, ev)
	if err != nil {
		return Fault[struct{}](err)
	}
	return r.removeVisible(s, t, ce, !held)
}

// expire deletes the visible events of s that have been visible for maxAge
// or longer, from the oldest, at most limit of them, or all of them when
// limit is negative. When it stops at a visible event that stays, the
// returned opt.Val holds the visible_at of that event.
func (r *streamRun) expire(s *runStream, maxAge ids.DurationMicros, limit int) Step[opt.Val[ids.EpochMicros]] {
	if _, ab, ok := r.shardStats(s).Unwrap(); !ok {
		return ab.Into[opt.Val[ids.EpochMicros]]()
	}
	if r.now < ids.EpochMicros(math.MinInt64).Add(maxAge) {
		return Ready(opt.None[ids.EpochMicros]())
	}
	cutoff := r.now.Sub(maxAge)
	for removed := 0; removed != limit; removed++ {
		t, visibleAt, step := r.oldestTenant(s)
		found, ab, ok := step.Unwrap()
		if !ok {
			return ab.Into[opt.Val[ids.EpochMicros]]()
		}
		if !found {
			return Ready(opt.None[ids.EpochMicros]())
		}
		if visibleAt > cutoff {
			return Ready(opt.Some(visibleAt))
		}
		if _, ab, ok := r.removeOldest(s, t).Unwrap(); !ok {
			return ab.Into[opt.Val[ids.EpochMicros]]()
		}
		r.str.expired = true
	}
	return Ready(opt.None[ids.EpochMicros]())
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
func (r *streamRun) promote(s *runStream, limit int) Step[struct{}] {
	for n := range limit {
		done, ab, ok := r.promoteNext(s).Unwrap()
		if !ok {
			if !ab.IsFault() {
				r.prefetchPromotion(s, limit-n)
			}
			return ab.Into[struct{}]()
		}
		if done {
			return Ready(struct{}{})
		}
	}
	r.sched.More = true
	return Ready(struct{}{})
}

// promoteNext makes the next scheduled event of s visible when its
// visible_at is at or before the leader time: the first in the order of
// visible_at and then of seq, across the tenants. The returned Step[bool] is
// true when s has no such event. When the next scheduled event is not due,
// the run leaves its visible_at.
func (r *streamRun) promoteNext(s *runStream) Step[bool] {
	fkv, ab, ok := r.kv.first(s.scheds).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	kv, found := fkv.Get()
	if !found {
		return Ready(true)
	}
	_, at, seq, err := streamkey.DecodeStreamShardSchedKey(kv.Key)
	if err != nil {
		return Fault[bool](fmt.Errorf("stream %d: %w", s.id, err))
	}
	if !r.due(at) {
		r.leave(DeadlineScheduled, at)
		return Ready(true)
	}
	if _, ab, ok := r.shardStats(s).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	t, ab, ok := r.partTenant(s, kv.Value).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	if t.stats.ScheduledCount == 0 || t.stats.NextScheduledAt != at || t.stats.NextScheduledSeq != seq {
		return Fault[bool](fmt.Errorf("stream %d has a next scheduled event of a tenant that the counts of the tenant do not name", s.id))
	}
	ffirst, ab, ok := r.kv.first(t.schedByTime()).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	var id [16]byte
	first, found := ffirst.Get()
	if found {
		var firstAt ids.EpochMicros
		var firstSeq uint64
		if _, _, firstAt, firstSeq, err = streamkey.DecodeStreamSchedByTimeKey(first.Key); err == nil {
			id, err = streamkey.DecodeStreamEventIDValue(first.Value)
		}
		if err != nil {
			return Fault[bool](fmt.Errorf("stream %d: %w", s.id, err))
		}
		found = firstAt == at && firstSeq == seq
	}
	if !found {
		return Fault[bool](fmt.Errorf("stream %d has a next scheduled event of a tenant that is not the first of its index by visible_at", s.id))
	}
	sev, ab, ok := r.scheduledEvent(s, t, id).Unwrap()
	if !ok {
		return ab.Into[bool]()
	}
	ev, found := sev.Get()
	if !found {
		return Fault[bool](fmt.Errorf("stream %d has a next scheduled event of a tenant with no key by event ID", s.id))
	}
	if _, ab, ok := r.unschedule(s, t, id, ev).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	byVisible := streamkey.StreamByVisibleAtValue{
		StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, EventID: id,
		OrderingKey: ev.OrderingKey,
	}
	if _, ab, ok := r.becomeVisible(s, t, ev.Seq, ev.VisibleAt, byVisible).Unwrap(); !ok {
		return ab.Into[bool]()
	}
	r.putStats(t)
	return Ready(false)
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
