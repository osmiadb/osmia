package eventlog

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
)

// Bounds on one EventExpire commit and its per-round partition prefetch.
const (
	MaxEventExpireBatch         = 4096
	MaxEventExpireWriteBytes    = 4 << 20
	MaxExpirePrefetchPartitions = 256
)

// Decider implements kvstage.DomainExtension for commitrequest.DomainEvent.
type Decider struct{}

// NewDecider constructs a stateless Decider for EVENT commit-point operations.
func NewDecider() *Decider { return &Decider{} }

// Kind reports commitrequest.DomainEvent.
func (*Decider) Kind() commitrequest.DomainKind { return commitrequest.DomainEvent }

type seenEventLimits struct {
	event  ids.ObjectID
	limits commitrequest.EventLimits
}

// Check validates every DomainOp before preload or commit-point execution.
// Because commitrequest.DomainOp variants use value receivers, the default
// branch fails closed against unexpected types including typed-nil pointers.
func (*Decider) Check(ops []commitrequest.DomainOp, _, _ bool) error {
	var seen []seenEventLimits
	for i, op := range ops {
		if op == nil {
			return fmt.Errorf("event operation %d of %d is nil", i, len(ops))
		}
		switch v := op.(type) {
		case commitrequest.EventEmit:
			if v.Event == 0 {
				return fmt.Errorf("event operation %d of %d names event 0", i, len(ops))
			}
			if err := checkEventLimits(v.Limits); err != nil {
				return fmt.Errorf("event operation %d of %d emits to event %d: %w", i, len(ops), v.Event, err)
			}
			tn, err := checkEventPayload(v.Event, v.Payload)
			if err != nil {
				return fmt.Errorf("event operation %d of %d emits to event %d: %w", i, len(ops), v.Event, err)
			}
			if err := checkTenantKey(v.Event, tn); err != nil {
				return fmt.Errorf("event operation %d of %d emits to event %d: %w", i, len(ops), v.Event, err)
			}
			idx := slices.IndexFunc(seen, func(s seenEventLimits) bool { return s.event == v.Event })
			switch {
			case idx < 0:
				seen = append(seen, seenEventLimits{event: v.Event, limits: v.Limits})
			case seen[idx].limits != v.Limits:
				return fmt.Errorf("event operation %d of %d emits to event %d with limits that differ from an earlier emit to it", i, len(ops), v.Event)
			}
		case commitrequest.EventTruncate:
			if v.Event == 0 {
				return fmt.Errorf("event operation %d of %d names event 0", i, len(ops))
			}
			if err := checkTenantKey(v.Event, v.Tenant); err != nil {
				return fmt.Errorf("event operation %d of %d truncates event %d: %w", i, len(ops), v.Event, err)
			}
		case commitrequest.EventPurgeTenant:
			if v.Event == 0 {
				return fmt.Errorf("event operation %d of %d names event 0", i, len(ops))
			}
			if v.Tenant == "" {
				return fmt.Errorf("event operation %d of %d purges event %d with an empty tenant ID", i, len(ops), v.Event)
			}
			if err := checkTenantKey(v.Event, keyspace.ForTenant(v.TenantTypeID, v.Tenant)); err != nil {
				return fmt.Errorf("event operation %d of %d purges event %d: %w", i, len(ops), v.Event, err)
			}
		case commitrequest.EventExpire:
			if v.Event == 0 {
				return fmt.Errorf("event operation %d of %d names event 0", i, len(ops))
			}
			if v.MaxAgeMicros <= 0 {
				return fmt.Errorf("event operation %d of %d expires event %d with non-positive max_age %d", i, len(ops), v.Event, v.MaxAgeMicros)
			}
		default:
			return fmt.Errorf("event operation %d of %d has unsupported type %T", i, len(ops), op)
		}
	}
	return nil
}

func checkEventLimits(l commitrequest.EventLimits) error {
	if maxAge, ok := l.MaxAge.Get(); ok && maxAge <= 0 {
		return fmt.Errorf("max_age %d is not positive", maxAge)
	}
	if l.MaxSize == opt.Some[uint64](0) {
		return fmt.Errorf("max_bytes 0 is not positive")
	}
	if l.MaxSizePerTenant == opt.Some[uint64](0) {
		return fmt.Errorf("max_bytes_per_tenant 0 is not positive")
	}
	return nil
}

func checkEventPayload(eventID ids.ObjectID, ev logentry.StreamEvent) (keyspace.Tenant, error) {
	if ev.Size() > math.MaxUint32 {
		return keyspace.Tenant{}, fmt.Errorf("event payload size %d exceeds %d", ev.Size(), uint64(math.MaxUint32))
	}
	if ev.HasOrderingKey {
		return keyspace.Tenant{}, fmt.Errorf("event payload carries an ordering key")
	}
	if ev.HasName {
		return keyspace.Tenant{}, fmt.Errorf("event payload carries a name")
	}
	if ev.HasTick {
		return keyspace.Tenant{}, fmt.Errorf("event payload carries a schedule tick")
	}
	tn := tenantOf(ev.HasTenant, ev.TenantTypeID, ev.Tenant)
	if id, ok := tn.ID(); ok && id == "" {
		return keyspace.Tenant{}, fmt.Errorf("event payload has an empty tenant ID")
	}
	if _, err := eventkey.EventEntryPrefix(eventID, tn); err != nil {
		return keyspace.Tenant{}, err
	}
	return tn, nil
}

func checkTenantKey(eventID ids.ObjectID, tn keyspace.Tenant) error {
	if id, ok := tn.ID(); ok && id == "" {
		return fmt.Errorf("tenant ID is empty")
	}
	_, err := eventkey.EventTenantStatsKey(eventID, tn)
	return err
}

func tenantOf(has bool, typeID ids.TenantTypeID, id string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(typeID, id)
	}
	return keyspace.NoTenant()
}

// InitialWants registers the initial point and window preloads required by ops.
// EventEmit issues strictly 3 point lookups (shard stats, stream end, tenant
// stats) with zero window scans.
func (*Decider) InitialWants(loads *kvstage.Loads, ops []commitrequest.DomainOp) {
	for _, op := range ops {
		switch v := op.(type) {
		case commitrequest.EventEmit:
			tn := tenantOf(v.Payload.HasTenant, v.Payload.TenantTypeID, v.Payload.Tenant)
			loads.WantPoint(eventkey.EventShardStatsKey(v.Event))
			loads.WantPoint(streamkey.StreamEndKey(logentry.StreamID(v.Event)))
			if key, err := eventkey.EventTenantStatsKey(v.Event, tn); err == nil {
				loads.WantPoint(key)
			}
		case commitrequest.EventTruncate:
			loads.WantPoint(eventkey.EventShardStatsKey(v.Event))
			loads.WantPoint(streamkey.StreamEndKey(logentry.StreamID(v.Event)))
			if key, err := eventkey.EventTenantStatsKey(v.Event, v.Tenant); err == nil {
				loads.WantPoint(key)
			}
			loads.WantPoint(eventkey.EventDiffPendingKey(v.Event))
		case commitrequest.EventPurgeTenant:
			tn := keyspace.ForTenant(v.TenantTypeID, v.Tenant)
			loads.WantPoint(eventkey.EventShardStatsKey(v.Event))
			loads.WantPoint(streamkey.StreamEndKey(logentry.StreamID(v.Event)))
			if key, err := eventkey.EventTenantStatsKey(v.Event, tn); err == nil {
				loads.WantPoint(key)
			}
			loads.WantPoint(eventkey.EventDiffPendingKey(v.Event))
		case commitrequest.EventExpire:
			loads.WantPoint(eventkey.EventShardStatsKey(v.Event))
			loads.WantWindowFill(eventkey.EventShardAgeSpan(v.Event), 1, MaxExpirePrefetchPartitions)
		default:
			// Check rejects nil and unknown concrete types before InitialWants runs.
		}
	}
}

// Decide executes ops deterministically against stage and dctx.
func (*Decider) Decide(stage *kvstage.Stage, dctx kvstage.DecisionContext, ops []commitrequest.DomainOp) kvstage.Step[kvstage.DomainDecision] {
	r := &eventRun{
		stage: stage,
		dctx:  dctx,
		byID:  make(map[ids.ObjectID]*runEvent),
	}
	for i, op := range ops {
		if op == nil {
			return kvstage.Fault[kvstage.DomainDecision](fmt.Errorf("event operation %d of %d is nil", i, len(ops)))
		}
		var step kvstage.Step[struct{}]
		switch v := op.(type) {
		case commitrequest.EventEmit:
			step = r.emit(v)
		case commitrequest.EventTruncate:
			step = r.truncate(v.Event, v.Tenant)
		case commitrequest.EventPurgeTenant:
			step = r.truncate(v.Event, keyspace.ForTenant(v.TenantTypeID, v.Tenant))
		case commitrequest.EventExpire:
			step = r.expire(v)
		default:
			return kvstage.Fault[kvstage.DomainDecision](fmt.Errorf("event operation %d of %d has unsupported type %T", i, len(ops), op))
		}
		if _, ab, ok := step.Unwrap(); !ok {
			return ab.Into[kvstage.DomainDecision]()
		}
	}
	return kvstage.Ready(r.buildDecision())
}

type eventRun struct {
	stage   *kvstage.Stage
	dctx    kvstage.DecisionContext
	logs    []*runEvent
	byID    map[ids.ObjectID]*runEvent
	emits   []commitrequest.AssignedEmit
	more    bool
	nextDue commitrequest.NextDue
}

type runEvent struct {
	id          ids.ObjectID
	shard       eventkey.EventShardStats
	shardLoaded bool
	shardDirty  bool
	end         ids.StreamPos
	endLoaded   bool
	firstPos    ids.StreamPos
	events      [][]byte
	emitted     uint64
	deleted     []ids.StreamPos
	clearAllEnd opt.Val[ids.StreamPos]
	ages        *kvcache.Window
	minPos      *kvcache.Window
	tenants     []*runPartition
	byPart      map[string]*runPartition
}

type runPartition struct {
	tenant        keyspace.Tenant
	part          []byte
	statsKey      []byte
	stats         eventkey.EventTenantStats
	has           bool
	loaded        bool
	bySeqSpan     keyspace.Span
	byEmittedSpan keyspace.Span
	bySeqWin      *kvcache.Window
	byEmittedWin  *kvcache.Window
}

func (p *runPartition) bySeq() *kvcache.Window {
	if p.bySeqWin == nil {
		p.bySeqWin = kvcache.NewWindow(p.bySeqSpan)
	}
	return p.bySeqWin
}

func (p *runPartition) byEmittedAt() *kvcache.Window {
	if p.byEmittedWin == nil {
		p.byEmittedWin = kvcache.NewWindow(p.byEmittedSpan)
	}
	return p.byEmittedWin
}

func (r *eventRun) eventLog(id ids.ObjectID) *runEvent {
	if s, ok := r.byID[id]; ok {
		return s
	}
	s := &runEvent{
		id:     id,
		ages:   kvcache.NewWindow(eventkey.EventShardAgeSpan(id)),
		minPos: kvcache.NewWindow(eventkey.EventShardMinPosSpan(id)),
		byPart: make(map[string]*runPartition),
	}
	r.logs = append(r.logs, s)
	r.byID[id] = s
	return s
}

func (r *eventRun) shardStats(s *runEvent) kvstage.Step[eventkey.EventShardStats] {
	if s.shardLoaded {
		return kvstage.Ready(s.shard)
	}
	val, ab, ok := r.stage.Point(eventkey.EventShardStatsKey(s.id)).Unwrap()
	if !ok {
		return ab.Into[eventkey.EventShardStats]()
	}
	raw, found := val.Get()
	if !found {
		s.shard = eventkey.EventShardStats{NextSeq: 1}
		s.shardLoaded = true
		return kvstage.Ready(s.shard)
	}
	st, err := eventkey.DecodeEventShardStats(raw)
	if err != nil {
		return kvstage.Fault[eventkey.EventShardStats](fmt.Errorf("event %d: %w", s.id, err))
	}
	if st.NextSeq == 0 {
		return kvstage.Fault[eventkey.EventShardStats](fmt.Errorf("event %d has shard stats with next_seq 0", s.id))
	}
	s.shard = st
	s.shardLoaded = true
	return kvstage.Ready(st)
}

func (r *eventRun) streamEnd(s *runEvent) kvstage.Step[ids.StreamPos] {
	if s.endLoaded {
		return kvstage.Ready(s.end)
	}
	val, ab, ok := r.stage.Point(streamkey.StreamEndKey(logentry.StreamID(s.id))).Unwrap()
	if !ok {
		return ab.Into[ids.StreamPos]()
	}
	raw, found := val.Get()
	if !found {
		s.end = 0
		s.endLoaded = true
		return kvstage.Ready[ids.StreamPos](0)
	}
	if len(raw) < 8 {
		return kvstage.Fault[ids.StreamPos](fmt.Errorf("event %d stream end has %d bytes, want at least 8", s.id, len(raw)))
	}
	s.end = ids.StreamPos(binary.BigEndian.Uint64(raw))
	s.endLoaded = true
	return kvstage.Ready(s.end)
}

func (r *eventRun) partition(s *runEvent, tn keyspace.Tenant) kvstage.Step[*runPartition] {
	part, err := eventkey.EncodeEventTenantPart(tn)
	if err != nil {
		return kvstage.Fault[*runPartition](fmt.Errorf("event %d: %w", s.id, err))
	}
	p, ok := s.byPart[string(part)]
	if !ok {
		statsKey, err := eventkey.EventTenantStatsKey(s.id, tn)
		if err != nil {
			return kvstage.Fault[*runPartition](fmt.Errorf("event %d: %w", s.id, err))
		}
		bySeqSpan, err := eventkey.EventBySeqSpan(s.id, tn)
		if err != nil {
			return kvstage.Fault[*runPartition](fmt.Errorf("event %d: %w", s.id, err))
		}
		byEmittedSpan, err := eventkey.EventByEmittedAtSpan(s.id, tn)
		if err != nil {
			return kvstage.Fault[*runPartition](fmt.Errorf("event %d: %w", s.id, err))
		}
		p = &runPartition{
			tenant:        tn,
			part:          part,
			statsKey:      statsKey,
			bySeqSpan:     bySeqSpan,
			byEmittedSpan: byEmittedSpan,
		}
		s.tenants = append(s.tenants, p)
		s.byPart[string(part)] = p
	}
	if p.loaded {
		return kvstage.Ready(p)
	}
	val, ab, ok := r.stage.Lookup(p.statsKey).Unwrap()
	if !ok {
		return ab.Into[*runPartition]()
	}
	raw, found := val.Get()
	if found {
		st, err := eventkey.DecodeEventTenantStats(raw)
		if err != nil {
			return kvstage.Fault[*runPartition](fmt.Errorf("event %d: %w", s.id, err))
		}
		p.stats = st
		p.has = st.Count > 0
	} else {
		p.stats = eventkey.EventTenantStats{}
		p.has = false
	}
	p.loaded = true
	return kvstage.Ready(p)
}

func fits(used, size, limit uint64) bool { return size <= limit && used <= limit-size }

func (r *eventRun) emit(op commitrequest.EventEmit) kvstage.Step[struct{}] {
	s := r.eventLog(op.Event)
	tn := tenantOf(op.Payload.HasTenant, op.Payload.TenantTypeID, op.Payload.Tenant)
	var g kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&g, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&g, r.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := kvstage.Gather(&g, r.partition(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	size := op.Payload.Size()
	meta := []dberr.FieldValue{
		dberr.Field(reasons.MetadataObjectType, "EVENT"),
		dberr.FieldIdent(reasons.MetadataObjectName, op.Name),
	}
	_, tenantBytes := t.stats.Events()
	if most, ok := op.Limits.MaxSizePerTenant.Get(); ok && tn.HasTenant() && !fits(tenantBytes, size, most) {
		return kvstage.Fault[struct{}](dberr.NewMsg(reasons.TenantQuotaExceeded,
			dberr.Sprintf("the tenant has %d bytes of events in the event %s, and an event of %d bytes would pass the max_bytes_per_tenant of %d bytes", tenantBytes, op.Name, size, most),
			meta...))
	}
	_, shardBytes := s.shard.Events()
	if most, ok := op.Limits.MaxSize.Get(); ok && !fits(shardBytes, size, most) {
		return kvstage.Fault[struct{}](dberr.NewMsg(reasons.BufferFull,
			dberr.Sprintf("the event %s has %d bytes of events on the shard, and an event of %d bytes would pass its max_bytes of %d bytes", op.Name, shardBytes, size, most),
			meta...))
	}
	seq := s.shard.NextSeq
	if seq == math.MaxUint64 {
		return kvstage.Fault[struct{}](dberr.NewMsg(reasons.ValueOutOfRange,
			dberr.Sprintf("the event %s has given every sequence number up to the limit of %d on the shard, so it takes no more events", op.Name, uint64(math.MaxUint64)),
			meta...))
	}
	if s.end == math.MaxUint64 {
		return kvstage.Fault[struct{}](fmt.Errorf("event %d has given every position of the stream layer", s.id))
	}
	ev := op.Payload
	ev.Seq = seq
	ev.EmittedAt = r.dctx.CommitDate
	ev.VisibleAt = r.dctx.CommitDate
	record, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	pos := s.end
	if len(s.events) == 0 {
		s.firstPos = s.end
	}
	s.end++
	s.events = append(s.events, record)
	s.emitted++
	s.shard.NextSeq = seq + 1
	s.shard.Count++
	s.shard.Bytes += size
	s.shardDirty = true

	bySeqKey, err := eventkey.EventBySeqKey(s.id, tn, seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	bySeqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{
		Pos:       pos,
		Size:      uint32(size),
		Stamp:     r.dctx.CommitTime,
		EmittedAt: r.dctx.CommitDate,
	})
	byEmittedKey, err := eventkey.EventByEmittedAtKey(s.id, tn, r.dctx.CommitDate, seq)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	byEmittedVal := eventkey.EncodeEventByEmittedAtValue(eventkey.EventByEmittedAtValue{
		Pos:  pos,
		Size: uint32(size),
	})
	r.stage.PutConflict(bySeqKey, bySeqVal, true)
	r.stage.PutConflict(byEmittedKey, byEmittedVal, true)
	t.bySeq().Insert(bySeqKey, bySeqVal)
	t.byEmittedAt().Insert(byEmittedKey, byEmittedVal)

	if delay := r.dctx.CommitTime.DelaySince(r.dctx.CommitDate); delay > t.stats.MaxStampLead {
		t.stats.MaxStampLead = delay
	}
	if !t.has {
		t.has = true
		t.stats.OldestEmittedAt = r.dctx.CommitDate
		t.stats.OldestSeq = seq
		t.stats.MinLivePos = pos
		r.putAge(s, t)
		if err := r.putMinPos(s, t); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	}
	t.stats.Count++
	t.stats.Bytes += size
	r.putStats(t)
	if maxAge, ok := op.Limits.MaxAge.Get(); ok {
		r.leaveDeleteDue(t.stats.OldestEmittedAt, maxAge)
	}
	r.emits = append(r.emits, commitrequest.AssignedEmit{
		EventID:   ev.EventID,
		Seq:       seq,
		EmittedAt: r.dctx.At,
		VisibleAt: r.dctx.At,
	})
	return kvstage.Ready(struct{}{})
}

func (r *eventRun) truncate(id ids.ObjectID, tn keyspace.Tenant) kvstage.Step[struct{}] {
	s := r.eventLog(id)
	dpKey := eventkey.EventDiffPendingKey(id)
	var g kvstage.PreloadGather
	if _, ab, ok := kvstage.Gather(&g, r.shardStats(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := kvstage.Gather(&g, r.streamEnd(s)); !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	t, ab, ok := kvstage.Gather(&g, r.partition(s, tn))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	dpVal, dpAb, dpOK := kvstage.Gather(&g, r.stage.Lookup(dpKey))
	if !dpOK && dpAb.IsFault() {
		return dpAb.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	entrySpan, err := eventkey.EventEntrySpan(id, tn.Scope())
	if err != nil {
		return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", id, err))
	}
	if t.has {
		if s.shard.Count < t.stats.Count || s.shard.Bytes < t.stats.Bytes {
			return kvstage.Fault[struct{}](fmt.Errorf("event %d has fewer events on the shard than a tenant has", id))
		}
		s.shard.Count -= t.stats.Count
		s.shard.Bytes -= t.stats.Bytes
		s.shardDirty = true
		r.dropAge(s, t)
		if err := r.dropMinPos(s, t); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if s.shard.Count == 0 {
			if s.end > 0 {
				if cur, ok := s.clearAllEnd.Get(); !ok || s.end > cur {
					s.clearAllEnd = opt.Some(s.end)
				}
			}
			if dpVal.IsSome() {
				r.stage.DelConflict(dpKey)
			}
		} else {
			var existing opt.Val[eventkey.EventDiffPending]
			if raw, found := dpVal.Get(); found {
				dp, derr := eventkey.DecodeEventDiffPending(raw)
				if derr != nil {
					return kvstage.Fault[struct{}](fmt.Errorf("event %d: %w", id, derr))
				}
				existing = opt.Some(dp)
			}
			next := eventkey.NextEventDiffPending(existing)
			r.stage.PutConflict(dpKey, eventkey.EncodeEventDiffPending(next), false)
		}
	}
	t.bySeq().Truncate()
	t.byEmittedAt().Truncate()
	t.has = false
	t.stats = eventkey.EventTenantStats{}
	r.stage.ClearRange(entrySpan)
	return kvstage.Ready(struct{}{})
}

func (r *eventRun) putStats(t *runPartition) {
	r.stage.Put(t.statsKey, eventkey.EncodeEventTenantStats(t.stats), false)
}

func (r *eventRun) putAge(s *runEvent, t *runPartition) {
	key := eventkey.EventShardAgeKey(s.id, t.stats.OldestEmittedAt, t.stats.OldestSeq)
	s.ages.Insert(key, t.part)
	r.stage.Put(key, t.part, false)
}

func (r *eventRun) dropAge(s *runEvent, t *runPartition) {
	key := eventkey.EventShardAgeKey(s.id, t.stats.OldestEmittedAt, t.stats.OldestSeq)
	s.ages.Remove(key)
	r.stage.Del(key)
}

func (r *eventRun) putMinPos(s *runEvent, t *runPartition) error {
	key, err := eventkey.EventShardMinPosKey(s.id, t.stats.MinLivePos, t.tenant)
	if err != nil {
		return fmt.Errorf("event %d: %w", s.id, err)
	}
	s.minPos.Insert(key, nil)
	r.stage.Put(key, nil, false)
	return nil
}

func (r *eventRun) dropMinPos(s *runEvent, t *runPartition) error {
	key, err := eventkey.EventShardMinPosKey(s.id, t.stats.MinLivePos, t.tenant)
	if err != nil {
		return fmt.Errorf("event %d: %w", s.id, err)
	}
	s.minPos.Remove(key)
	r.stage.Del(key)
	return nil
}

func (r *eventRun) leaveDeleteDue(oldest ids.EpochMicros, maxAge ids.DurationMicros) {
	if oldest <= ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		r.nextDue = r.nextDue.Merge(commitrequest.NextDue{DeleteDate: opt.Some(oldest.Add(maxAge))})
	}
}

func (r *eventRun) buildDecision() kvstage.DomainDecision {
	for _, s := range r.logs {
		if s.shardDirty {
			r.stage.Put(eventkey.EventShardStatsKey(s.id), eventkey.EncodeEventShardStats(s.shard), false)
		}
	}
	kc := r.stage.Commit(0, nil)
	muts := r.stage.Mutations()
	var cacheWindows []*kvcache.Window
	var emitted []kvstage.EmittedCount
	cachePoints := kc.Points
	for _, s := range r.logs {
		if len(s.events) > 0 {
			muts = append(muts, logentry.StreamAppend{
				Stream:   logentry.StreamID(s.id),
				Position: logentry.StreamPos(s.firstPos),
				Events:   s.events,
			})
			cachePoints = append(cachePoints, kvcache.Point{
				Key:   streamkey.StreamEndKey(logentry.StreamID(s.id)),
				Value: opt.Some(binary.BigEndian.AppendUint64(nil, uint64(s.end))),
			})
		}
		if ranges := deletedPosRanges(s.clearAllEnd, s.deleted); len(ranges) > 0 {
			muts = append(muts, logentry.StreamDelete{
				Stream: logentry.StreamID(s.id),
				Ranges: ranges,
				Erase:  true,
			})
		}
		if s.emitted > 0 {
			emitted = append(emitted, kvstage.EmittedCount{ObjectID: s.id, Count: s.emitted})
		}
		cacheWindows = append(cacheWindows, s.ages, s.minPos)
		for _, t := range s.tenants {
			if t.bySeqWin != nil {
				cacheWindows = append(cacheWindows, t.bySeqWin)
			}
			if t.byEmittedWin != nil {
				cacheWindows = append(cacheWindows, t.byEmittedWin)
			}
		}
	}
	return kvstage.DomainDecision{
		Mutations:      muts,
		CachePoints:    cachePoints,
		CacheWindows:   cacheWindows,
		CacheRanges:    kc.Ranges,
		ConflictWrites: r.stage.Writes(),
		AssignedEmits:  r.emits,
		Emitted:        emitted,
		More:           r.more,
		NextDue:        r.nextDue,
	}
}

func deletedPosRanges(clearAllEnd opt.Val[ids.StreamPos], positions []ids.StreamPos) []logentry.StreamPosRange {
	clearEnd, hasClear := clearAllEnd.Get()
	if !hasClear && len(positions) == 0 {
		return nil
	}
	raw := make([]logentry.StreamPosRange, 0, len(positions)+1)
	if hasClear {
		raw = append(raw, logentry.StreamPosRange{Start: 0, End: logentry.StreamPos(clearEnd)})
	}
	for _, p := range positions {
		raw = append(raw, logentry.StreamPosRange{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)})
	}
	slices.SortFunc(raw, func(a, b logentry.StreamPosRange) int {
		return cmp.Or(cmp.Compare(a.Start, b.Start), cmp.Compare(a.End, b.End))
	})
	out := raw[:1]
	for _, cur := range raw[1:] {
		last := &out[len(out)-1]
		if cur.Start <= last.End {
			if cur.End > last.End {
				last.End = cur.End
			}
			continue
		}
		out = append(out, cur)
	}
	return out
}
