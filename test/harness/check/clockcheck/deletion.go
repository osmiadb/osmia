package clockcheck

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type streamVisEvent struct {
	stream    ids.ObjectID
	tenant    keyspace.Tenant
	visibleAt ids.EpochMicros
	size      uint64
}

type streamSchedEvent struct {
	stream ids.ObjectID
	tenant keyspace.Tenant
	size   uint64
}

type dlqEntry struct {
	consumer ids.ObjectID
	tenant   keyspace.Tenant
	deadAt   ids.EpochMicros
	size     uint64
}

type completedEntry struct {
	objID       ids.ObjectID
	completedAt ids.EpochMicros
	size        uint64
}

type idemRecord struct {
	lsn     logentry.LSN
	expires time.Time
	opIdx   int // -1 if unknown
}

type streamTenantKey struct {
	stream ids.ObjectID
	tenant keyspace.Tenant
}

type consumerTenantKey struct {
	consumer ids.ObjectID
	tenant   keyspace.Tenant
}

type shardDeletionState struct {
	streams         map[ids.ObjectID]streamConfig
	consumers       map[ids.ObjectID]consumerConfig
	streamVis       map[string]streamVisEvent
	streamSched     map[string]streamSchedEvent
	streamBytes     map[ids.ObjectID]uint64
	streamTenBytes  map[streamTenantKey]uint64
	eventSizeByPos  map[streamPosKey]uint64
	eventSizeByID   map[[16]byte]uint64
	dlq             map[string]dlqEntry
	dlqBytes        map[ids.ObjectID]uint64
	dlqTenBytes     map[consumerTenantKey]uint64
	dlqConvergedTen map[ids.ObjectID]uint64
	inflight        map[string]uint64
	completed       map[string]completedEntry
	completedBytes  map[ids.ObjectID]uint64
	activeIdem      map[string]idemRecord
	dropped         map[ids.ObjectID]bool
}

type streamPosKey struct {
	stream ids.ObjectID
	pos    ids.StreamPos
}

type streamConfig struct {
	maxAge           opt.Val[ids.DurationMicros]
	maxSize          opt.Val[uint64]
	maxSizePerTenant opt.Val[uint64]
}

type consumerConfig struct {
	deadLetterMaxAge           opt.Val[ids.DurationMicros]
	deadLetterMaxSize          opt.Val[uint64]
	deadLetterMaxSizePerTenant opt.Val[uint64]
	completedMaxAge            opt.Val[ids.DurationMicros]
	completedMaxSize           opt.Val[uint64]
}

type deletionChecker struct {
	sm       shardmap.Map
	layout   sqlmodel.TenantLayout
	model    *clockModel
	ops      []history.Op
	findings *checkcore.Findings

	streams   map[ids.ObjectID]streamConfig
	consumers map[ids.ObjectID]consumerConfig
	globalDrp map[ids.ObjectID]bool
	shards    map[ids.ShardID]*shardDeletionState
	// idemByShardKey tracks the latest committed unpurged record per (shard,
	// rawKey), and idemPurged marks keys cleared by a later range delete.
	idemByShardKey map[shardIdemKey]idemRecord
	idemPurged     map[shardIdemKey]bool
}

type shardIdemKey struct {
	shard ids.ShardID
	key   string
}

func newDeletionChecker(sm shardmap.Map, layout sqlmodel.TenantLayout, m *clockModel, ops []history.Op, f *checkcore.Findings) *deletionChecker {
	return &deletionChecker{
		sm:             sm,
		layout:         layout,
		model:          m,
		ops:            ops,
		findings:       f,
		streams:        map[ids.ObjectID]streamConfig{},
		consumers:      map[ids.ObjectID]consumerConfig{},
		globalDrp:      map[ids.ObjectID]bool{},
		shards:         map[ids.ShardID]*shardDeletionState{},
		idemByShardKey: map[shardIdemKey]idemRecord{},
		idemPurged:     map[shardIdemKey]bool{},
	}
}

func (d *deletionChecker) shardState(sid ids.ShardID) *shardDeletionState {
	st := d.shards[sid]
	if st == nil {
		st = &shardDeletionState{
			streams:         map[ids.ObjectID]streamConfig{},
			consumers:       map[ids.ObjectID]consumerConfig{},
			streamVis:       map[string]streamVisEvent{},
			streamSched:     map[string]streamSchedEvent{},
			streamBytes:     map[ids.ObjectID]uint64{},
			streamTenBytes:  map[streamTenantKey]uint64{},
			eventSizeByPos:  map[streamPosKey]uint64{},
			eventSizeByID:   map[[16]byte]uint64{},
			dlq:             map[string]dlqEntry{},
			dlqBytes:        map[ids.ObjectID]uint64{},
			dlqTenBytes:     map[consumerTenantKey]uint64{},
			dlqConvergedTen: map[ids.ObjectID]uint64{},
			inflight:        map[string]uint64{},
			completed:       map[string]completedEntry{},
			completedBytes:  map[ids.ObjectID]uint64{},
			activeIdem:      map[string]idemRecord{},
			dropped:         map[ids.ObjectID]bool{},
		}
		d.shards[sid] = st
	}
	return st
}

func (d *deletionChecker) observe(de decodedShardEntry) {
	sid := de.shard
	lsn := de.commit.LSN
	e := de.entry
	st := d.shardState(sid)
	dlMax, _, hasDL := d.model.maxDeletable(de.win)

	var ranges []logentry.TableDeleteRange
	appendedStreamBytes := map[ids.ObjectID]uint64{}
	appendedStreamTenBytes := map[streamTenantKey]uint64{}
	newDLQPutBytes := map[ids.ObjectID]uint64{}
	newDLQPutTenBytes := map[consumerTenantKey]uint64{}
	newCompletedBytes := map[ids.ObjectID]uint64{}
	replacedKeys := map[string]bool{}
	droppedNow := map[ids.ObjectID]bool{}
	inflightTransitioned := map[ids.ObjectID]bool{}

	for _, mut := range e.Mutations {
		switch mut := mut.(type) {
		case logentry.StreamAppend:
			for i, raw := range mut.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil {
					continue
				}
				sz := checkcore.EventSize(ev)
				pos := mut.Position + ids.StreamPos(i)
				st.eventSizeByPos[streamPosKey{stream: mut.Stream, pos: pos}] = sz
				st.eventSizeByID[ev.EventID] = sz
				appendedStreamBytes[mut.Stream] += sz
				tn := keyspace.NoTenant()
				if ev.HasTenant {
					tn = keyspace.ForTenant(ev.TenantTypeID, ev.Tenant)
				}
				appendedStreamTenBytes[streamTenantKey{stream: mut.Stream, tenant: tn}] += sz
			}
		case logentry.TableDeleteRange:
			ranges = append(ranges, mut)
		case logentry.TablePut:
			replacedKeys[string(mut.Key)] = true
			d.applyPutPreScan(st, mut.Key, mut.Value, newDLQPutBytes, newDLQPutTenBytes, newCompletedBytes)
		case logentry.TableDelete:
			if oid, ok := checkcore.DroppedObject(mut.Key); ok {
				droppedNow[oid] = true
			}
			if _, ok := st.inflight[string(mut.Key)]; ok {
				if cid, _, _, _, err := consumerkey.DecodeConsumerInflightKey(mut.Key); err == nil {
					inflightTransitioned[cid] = true
				}
			}
		case logentry.StreamDelete:
		}
	}

	batchDeletesDLQ := d.opDeletesOrRedrivesDLQ(de.opIdx)

	// Check stream max_age deletions before updating live stream state.
	streamPreBytes := maps.Clone(st.streamBytes)
	for oid, add := range appendedStreamBytes {
		streamPreBytes[oid] += add
	}
	streamPreTenBytes := maps.Clone(st.streamTenBytes)
	for tk, add := range appendedStreamTenBytes {
		streamPreTenBytes[tk] += add
	}

	dlqPreBytes := maps.Clone(st.dlqBytes)
	for cid, add := range newDLQPutBytes {
		dlqPreBytes[cid] += add
	}
	dlqPreTenBytes := maps.Clone(st.dlqTenBytes)
	for tk, add := range newDLQPutTenBytes {
		dlqPreTenBytes[tk] += add
	}

	compPreBytes := maps.Clone(st.completedBytes)
	for oid, add := range newCompletedBytes {
		compPreBytes[oid] += add
	}

	// Track mutations in order so intra-entry range deletes followed by puts
	// behave accurately (e.g., PURGE TENANT followed by fresh insert).
	var seenRanges []logentry.TableDeleteRange
	for _, mut := range e.Mutations {
		switch mut := mut.(type) {
		case logentry.TableDeleteRange:
			seenRanges = append(seenRanges, mut)
			d.applyRangeDelete(sid, st, mut)
		case logentry.TableDelete:
			ks := string(mut.Key)
			if replacedKeys[ks] {
				continue
			}
			if coveredByAny(ranges, mut.Key) {
				d.removeDeletedState(st, ks)
				continue
			}
			if oid, ok := checkcore.DroppedObject(mut.Key); ok {
				st.dropped[oid] = true
				if sid == shardmap.MetaID {
					d.globalDrp[oid] = true
				}
				continue
			}
			d.checkPointDelete(sid, lsn, st, mut.Key, hasDL, dlMax, droppedNow, batchDeletesDLQ, inflightTransitioned, streamPreBytes, streamPreTenBytes, dlqPreBytes, dlqPreTenBytes, compPreBytes)
			d.removeDeletedState(st, ks)
		case logentry.TablePut:
			d.applyPut(sid, lsn, de.opIdx, st, mut.Key, mut.Value, hasDL, dlMax, seenRanges)
		case logentry.StreamAppend, logentry.StreamDelete:
		}
	}
}

func (d *deletionChecker) applyPutPreScan(
	st *shardDeletionState,
	key, val []byte,
	newDLQPutBytes map[ids.ObjectID]uint64,
	newDLQPutTenBytes map[consumerTenantKey]uint64,
	newCompletedBytes map[ids.ObjectID]uint64,
) {
	switch {
	case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
		if cid, tn, _, evID, err := consumerkey.DecodeConsumerDLQKey(key); err == nil {
			if _, existed := st.dlq[string(key)]; !existed {
				sz := st.eventSizeByID[evID]
				newDLQPutBytes[cid] += sz
				newDLQPutTenBytes[consumerTenantKey{consumer: cid, tenant: tn}] += sz
			}
		}
	case bytes.HasPrefix(key, keys.CompletedEvent.Tag()):
		if oid, _, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
			if sz, err := consumerkey.CompletedRecordBytes(key, val); err == nil {
				oldSz := st.completed[string(key)].size
				if sz > oldSz {
					newCompletedBytes[oid] += sz - oldSz
				}
			}
		}
	}
}

func (d *deletionChecker) checkPointDelete(
	sid ids.ShardID,
	lsn logentry.LSN,
	st *shardDeletionState,
	key []byte,
	hasDL bool,
	dlMax ids.EpochMicros,
	droppedNow map[ids.ObjectID]bool,
	batchDeletesDLQ bool,
	inflightTransitioned map[ids.ObjectID]bool,
	streamPreBytes map[ids.ObjectID]uint64,
	streamPreTenBytes map[streamTenantKey]uint64,
	dlqPreBytes map[ids.ObjectID]uint64,
	dlqPreTenBytes map[consumerTenantKey]uint64,
	compPreBytes map[ids.ObjectID]uint64,
) {
	switch {
	case bytes.HasPrefix(key, keys.StreamEvent.Tag()):
		ev, ok := st.streamVis[string(key)]
		if !ok || !hasDL || st.dropped[ev.stream] || d.globalDrp[ev.stream] || droppedNow[ev.stream] {
			return
		}
		cfg, hasCfg := st.streams[ev.stream]
		if !hasCfg {
			cfg, hasCfg = d.streams[ev.stream]
		}
		if !hasCfg {
			return
		}
		maxAge, hasAge := cfg.maxAge.Get()
		if !hasAge || maxAge <= 0 {
			return
		}
		if ms, ok := cfg.maxSize.Get(); ok && streamPreBytes[ev.stream] > ms {
			streamPreBytes[ev.stream] -= ev.size
			return
		}
		tk := streamTenantKey{stream: ev.stream, tenant: ev.tenant}
		if mpt, ok := cfg.maxSizePerTenant.Get(); ok && streamPreTenBytes[tk] > mpt {
			streamPreTenBytes[tk] -= ev.size
			return
		}
		if !deadlineReached(dlMax, ev.visibleAt, maxAge) {
			d.findings.AddViolation("EV-9", "shard %q entry at LSN %d deletes event of stream %d (visible_at %d, max_age %d) before bounded deletion clock %d", sid, lsn, ev.stream, ev.visibleAt, maxAge, dlMax)
		}

	case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
		ev, ok := st.dlq[string(key)]
		if !ok || !hasDL || batchDeletesDLQ || st.dropped[ev.consumer] || d.globalDrp[ev.consumer] || droppedNow[ev.consumer] {
			return
		}
		cfg, hasCfg := st.consumers[ev.consumer]
		if !hasCfg {
			cfg, hasCfg = d.consumers[ev.consumer]
		}
		if !hasCfg {
			return
		}
		maxAge, hasAge := cfg.deadLetterMaxAge.Get()
		if !hasAge || maxAge <= 0 {
			return
		}
		// Coalesced delivery-to-DLQ + size eviction may omit the DLQ put.
		if inflightTransitioned[ev.consumer] {
			return
		}
		if ms, ok := cfg.deadLetterMaxSize.Get(); ok && dlqPreBytes[ev.consumer] > ms {
			dlqPreBytes[ev.consumer] -= ev.size
			return
		}
		tk := consumerTenantKey{consumer: ev.consumer, tenant: ev.tenant}
		if mpt, ok := cfg.deadLetterMaxSizePerTenant.Get(); ok && (dlqPreTenBytes[tk] > mpt || st.dlqConvergedTen[ev.consumer] > mpt) {
			dlqPreTenBytes[tk] -= ev.size
			return
		}
		if !deadlineReached(dlMax, ev.deadAt, maxAge) {
			d.findings.AddViolation("EV-2", "shard %q entry at LSN %d deletes DLQ event of consumer %d (dead_lettered_at %d, dead_letter_max_age %d) before bounded deletion clock %d", sid, lsn, ev.consumer, ev.deadAt, maxAge, dlMax)
		}

	case bytes.HasPrefix(key, keys.CompletedEvent.Tag()):
		rec, ok := st.completed[string(key)]
		if !ok || !hasDL || st.dropped[rec.objID] || d.globalDrp[rec.objID] || droppedNow[rec.objID] {
			return
		}
		cfg, hasCfg := st.consumers[rec.objID]
		if !hasCfg {
			cfg, hasCfg = d.consumers[rec.objID]
		}
		if !hasCfg {
			return
		}
		maxAge, hasAge := cfg.completedMaxAge.Get()
		if !hasAge || maxAge <= 0 {
			return
		}
		if ms, ok := cfg.completedMaxSize.Get(); ok && ms > 0 && compPreBytes[rec.objID] > ms {
			compPreBytes[rec.objID] -= rec.size
			return
		}
		if !deadlineReached(dlMax, rec.completedAt, maxAge) {
			d.findings.AddViolation("EV-12", "shard %q entry at LSN %d evicts completed event of object %d (completed_at %d, completed_max_age %d) before bounded deletion clock %d", sid, lsn, rec.objID, rec.completedAt, maxAge, dlMax)
		}

	case bytes.HasPrefix(key, keys.IdempotencyKey.Tag()):
		prev, ok := st.activeIdem[string(key)]
		if !ok || !hasDL {
			return
		}
		if dlMax.Time().Before(prev.expires) {
			d.findings.AddViolation("TX-6", "shard %q entry at LSN %d deletes idempotency record from LSN %d (expires %s) before bounded deletion clock %s", sid, lsn, prev.lsn, prev.expires.UTC().Format(time.RFC3339Nano), dlMax.Time().UTC().Format(time.RFC3339Nano))
		}
	}
}

func (d *deletionChecker) applyPut(
	sid ids.ShardID,
	lsn logentry.LSN,
	opIdx int,
	st *shardDeletionState,
	key, val []byte,
	hasDL bool,
	dlMax ids.EpochMicros,
	seenRanges []logentry.TableDeleteRange,
) {
	ks := string(key)
	switch {
	case checkcore.IsDescriptorKey(key):
		d.recordDescriptor(sid, st, key, val)
	case bytes.HasPrefix(key, keys.StreamEvent.Tag()):
		if sidObj, tn, _, visAt, _, err := streamkey.DecodeStreamByVisibleAtKey(key); err == nil {
			v, verr := streamkey.DecodeStreamByVisibleAtValue(val)
			var sz uint64
			if verr == nil {
				sz = st.eventSizeByPos[streamPosKey{stream: sidObj, pos: v.Pos}]
				if sz == 0 {
					sz = st.eventSizeByID[v.EventID]
				}
			}
			if old, existed := st.streamVis[ks]; existed {
				st.streamBytes[old.stream] -= old.size
				st.streamTenBytes[streamTenantKey{stream: old.stream, tenant: old.tenant}] -= old.size
			}
			st.streamVis[ks] = streamVisEvent{stream: sidObj, tenant: tn, visibleAt: visAt, size: sz}
			st.streamBytes[sidObj] += sz
			st.streamTenBytes[streamTenantKey{stream: sidObj, tenant: tn}] += sz
			return
		}
		if sidObj, tn, _, err := streamkey.DecodeStreamSchedByIDKey(key); err == nil {
			var sz uint64
			if s, serr := streamkey.DecodeStreamScheduled(val); serr == nil {
				sz = st.eventSizeByPos[streamPosKey{stream: sidObj, pos: s.Pos}]
			}
			if old, existed := st.streamSched[ks]; existed {
				st.streamBytes[old.stream] -= old.size
				st.streamTenBytes[streamTenantKey{stream: old.stream, tenant: old.tenant}] -= old.size
			}
			st.streamSched[ks] = streamSchedEvent{stream: sidObj, tenant: tn, size: sz}
			st.streamBytes[sidObj] += sz
			st.streamTenBytes[streamTenantKey{stream: sidObj, tenant: tn}] += sz
		}
	case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
		if cid, tn, deadAt, evID, err := consumerkey.DecodeConsumerDLQKey(key); err == nil {
			sz := st.eventSizeByID[evID]
			if old, existed := st.dlq[ks]; existed {
				st.dlqBytes[old.consumer] -= old.size
				st.dlqTenBytes[consumerTenantKey{consumer: old.consumer, tenant: old.tenant}] -= old.size
			}
			st.dlq[ks] = dlqEntry{consumer: cid, tenant: tn, deadAt: deadAt, size: sz}
			st.dlqBytes[cid] += sz
			st.dlqTenBytes[consumerTenantKey{consumer: cid, tenant: tn}] += sz
			return
		}
		if cid, err := consumerkey.DecodeConsumerShardMetaKey(key); err == nil {
			if meta, merr := consumerkey.DecodeConsumerShardMeta(val); merr == nil {
				st.dlqConvergedTen[cid] = meta.ConvergedPerTenantBytes
			}
			return
		}
		if _, _, _, _, err := consumerkey.DecodeConsumerInflightKey(key); err == nil {
			st.inflight[ks] = 1
		}
	case bytes.HasPrefix(key, keys.CompletedEvent.Tag()):
		if oid, _, _, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
			rec, rerr := consumerkey.DecodeCompletedRecord(val)
			sz, serr := consumerkey.CompletedRecordBytes(key, val)
			if rerr == nil && serr == nil {
				if old, existed := st.completed[ks]; existed {
					st.completedBytes[old.objID] -= old.size
				}
				st.completed[ks] = completedEntry{objID: oid, completedAt: rec.CompletedAt, size: sz}
				st.completedBytes[oid] += sz
			}
		}
	case bytes.HasPrefix(key, keys.IdempotencyKey.Tag()):
		expires, ok := decodeIdempotencyExpiry(val)
		if !ok {
			return
		}
		if prev, existed := st.activeIdem[ks]; existed && !coveredByAny(seenRanges, key) && hasDL {
			if dlMax.Time().Before(prev.expires) {
				d.findings.AddViolation("TX-6", "shard %q entry at LSN %d runs idempotency key again while record from LSN %d (expires %s) is still valid at bounded deletion clock %s", sid, lsn, prev.lsn, prev.expires.UTC().Format(time.RFC3339Nano), dlMax.Time().UTC().Format(time.RFC3339Nano))
			}
		}
		rec := idemRecord{lsn: lsn, expires: expires, opIdx: opIdx}
		st.activeIdem[ks] = rec
		sk := shardIdemKey{shard: sid, key: ks}
		d.idemByShardKey[sk] = rec
		delete(d.idemPurged, sk)
	}
}

func (d *deletionChecker) recordDescriptor(sid ids.ShardID, st *shardDeletionState, key, val []byte) {
	oid, err := catalog.DecodeDescriptorKey(key)
	if err != nil {
		return
	}
	obj, err := catalog.DecodeDescriptor(oid, val)
	if err != nil {
		return
	}
	switch x := obj.(type) {
	case *catalog.Stream:
		cfg := streamConfig{
			maxAge:           x.MaxAge,
			maxSize:          x.MaxSize,
			maxSizePerTenant: x.MaxSizePerTenant,
		}
		st.streams[oid] = cfg
		if sid == shardmap.MetaID {
			d.streams[oid] = cfg
		}
	case *catalog.Consumer:
		cfg := consumerConfig{
			deadLetterMaxAge:           x.DeadLetterMaxAge,
			deadLetterMaxSize:          x.DeadLetterMaxSize,
			deadLetterMaxSizePerTenant: x.DeadLetterMaxSizePerTenant,
			completedMaxAge:            opt.Some(x.EffectiveCompletedMaxAge()),
			completedMaxSize:           opt.Some(x.EffectiveCompletedMaxSize()),
		}
		st.consumers[oid] = cfg
		if sid == shardmap.MetaID {
			d.consumers[oid] = cfg
		}
	case *catalog.Queue:
		cfg := consumerConfig{
			deadLetterMaxAge:           x.DeadLetterMaxAge,
			deadLetterMaxSize:          x.DeadLetterMaxSize,
			deadLetterMaxSizePerTenant: x.DeadLetterMaxSizePerTenant,
			completedMaxAge:            opt.Some(x.EffectiveCompletedMaxAge()),
			completedMaxSize:           opt.Some(x.EffectiveCompletedMaxSize()),
		}
		st.consumers[oid] = cfg
		if sid == shardmap.MetaID {
			d.consumers[oid] = cfg
		}
	case *catalog.Schedule:
		cfg := consumerConfig{
			deadLetterMaxAge:  x.DeadLetterMaxAge,
			deadLetterMaxSize: x.DeadLetterMaxSize,
			completedMaxAge:   opt.Some(x.EffectiveCompletedMaxAge()),
			completedMaxSize:  opt.Some(x.EffectiveCompletedMaxSize()),
		}
		st.consumers[oid] = cfg
		if sid == shardmap.MetaID {
			d.consumers[oid] = cfg
		}
	case *catalog.Table, *catalog.Namespace, *catalog.NominalType:
	}
}

func (d *deletionChecker) applyRangeDelete(sid ids.ShardID, st *shardDeletionState, r logentry.TableDeleteRange) {
	for ks, ev := range st.streamVis {
		if inRange(r, []byte(ks)) {
			st.streamBytes[ev.stream] -= ev.size
			st.streamTenBytes[streamTenantKey{stream: ev.stream, tenant: ev.tenant}] -= ev.size
			delete(st.streamVis, ks)
		}
	}
	for ks, ev := range st.streamSched {
		if inRange(r, []byte(ks)) {
			st.streamBytes[ev.stream] -= ev.size
			st.streamTenBytes[streamTenantKey{stream: ev.stream, tenant: ev.tenant}] -= ev.size
			delete(st.streamSched, ks)
		}
	}
	for ks, ev := range st.dlq {
		if inRange(r, []byte(ks)) {
			st.dlqBytes[ev.consumer] -= ev.size
			st.dlqTenBytes[consumerTenantKey{consumer: ev.consumer, tenant: ev.tenant}] -= ev.size
			delete(st.dlq, ks)
		}
	}
	for ks, rec := range st.completed {
		if inRange(r, []byte(ks)) {
			st.completedBytes[rec.objID] -= rec.size
			delete(st.completed, ks)
		}
	}
	for ks := range st.activeIdem {
		if inRange(r, []byte(ks)) {
			delete(st.activeIdem, ks)
			d.idemPurged[shardIdemKey{shard: sid, key: ks}] = true
		}
	}
}

func (d *deletionChecker) removeDeletedState(st *shardDeletionState, ks string) {
	if ev, ok := st.streamVis[ks]; ok {
		st.streamBytes[ev.stream] -= ev.size
		st.streamTenBytes[streamTenantKey{stream: ev.stream, tenant: ev.tenant}] -= ev.size
		delete(st.streamVis, ks)
	}
	if ev, ok := st.streamSched[ks]; ok {
		st.streamBytes[ev.stream] -= ev.size
		st.streamTenBytes[streamTenantKey{stream: ev.stream, tenant: ev.tenant}] -= ev.size
		delete(st.streamSched, ks)
	}
	if ev, ok := st.dlq[ks]; ok {
		st.dlqBytes[ev.consumer] -= ev.size
		st.dlqTenBytes[consumerTenantKey{consumer: ev.consumer, tenant: ev.tenant}] -= ev.size
		delete(st.dlq, ks)
	}
	if rec, ok := st.completed[ks]; ok {
		st.completedBytes[rec.objID] -= rec.size
		delete(st.completed, ks)
	}
	delete(st.inflight, ks)
	delete(st.activeIdem, ks)
}

func (d *deletionChecker) checkNonCommittingSecondRuns() {
	if !d.model.enabled || len(d.ops) == 0 {
		return
	}
	for _, sk := range slices.SortedFunc(maps.Keys(d.idemByShardKey), func(a, b shardIdemKey) int {
		return cmp.Or(cmp.Compare(a.shard, b.shard), cmp.Compare(a.key, b.key))
	}) {
		prev := d.idemByShardKey[sk]
		if d.idemPurged[sk] {
			continue
		}
		if prev.opIdx < 0 || prev.opIdx >= len(d.ops) {
			continue
		}
		prevOp := d.ops[prev.opIdx]
		if prevOp.Request == nil {
			continue
		}
		for i, op := range d.ops {
			if i == prev.opIdx || op.Request == nil || checkcore.Replayed(op) {
				continue
			}
			if op.Outcome != history.Fail || op.Reason == "" || isPreKeyOrReuseReason(op.Reason) {
				continue
			}
			// Require proof that prevOp finished strictly before op started.
			if op.Request.Life < prevOp.Request.Life {
				continue
			}
			if op.Request.Life == prevOp.Request.Life && (prevOp.Ended < 0 || prevOp.Ended >= op.Invoked) {
				continue
			}
			key, ok := op.Request.Key().Get()
			if !ok {
				continue
			}
			kt := keyspace.NoTenant()
			if tn, hasTn := op.Request.Tenant.Get(); hasTn {
				kt = d.layout.Keyspace(tn)
			}
			prefix, err := keyspace.IdempotencyKeyPrefix(kt)
			if err != nil || string(append(prefix, key...)) != sk.key {
				continue
			}
			dlMax, _, hasDL := d.model.maxDeletableAtOpEnd(op)
			if hasDL && dlMax.Time().Before(prev.expires) {
				d.findings.AddViolation("TX-6", "operation %d ran idempotency key %q again while record from LSN %d on shard %q (expires %s) is still valid at bounded deletion clock %s", op.ID, key, prev.lsn, sk.shard, prev.expires.UTC().Format(time.RFC3339Nano), dlMax.Time().UTC().Format(time.RFC3339Nano))
			}
		}
	}
}

func (d *deletionChecker) checkTTLDeletions(ttls []TTLDeletion, entryWin map[checkcore.CommitRef]entryWindow) error {
	for _, td := range ttls {
		w, ok := entryWin[checkcore.CommitRef{Shard: td.Shard, LSN: td.LSN}]
		if !ok {
			return fmt.Errorf("clockcheck: TTL deletion references missing commit shard %q LSN %d", td.Shard, td.LSN)
		}
		dlMax, _, hasDL := d.model.maxDeletable(w)
		if !hasDL {
			continue
		}
		if td.Deadline > dlMax {
			d.findings.AddViolation("JB-5", "shard %q entry at LSN %d expires table TTL with deadline %d before deadline is reached at bounded deletion clock %d", td.Shard, td.LSN, td.Deadline, dlMax)
		}
	}
	return nil
}

func (d *deletionChecker) opDeletesOrRedrivesDLQ(opIdx int) bool {
	if opIdx < 0 || opIdx >= len(d.ops) || d.ops[opIdx].Request == nil {
		return false
	}
	for _, step := range d.ops[opIdx].Request.Steps() {
		p, err := syntax.Parse(step.SQL)
		if err != nil {
			continue
		}
		switch st := p.Statement.(type) {
		case *syntax.Delete:
			if st.DeadLetters != nil {
				return true
			}
		case *syntax.Redrive:
			return true
		}
	}
	return false
}

func isPreKeyOrReuseReason(reason string) bool {
	switch reason {
	case reasons.TxConflict.Reason(),
		reasons.LeaderUnavailable.Reason(),
		reasons.IdempotencyKeyReused.Reason(),
		reasons.InvalidRequest.Reason(),
		reasons.ServerBusy.Reason(),
		reasons.DiskFull.Reason(),
		reasons.IssuerKeysUnavailable.Reason(),
		reasons.CommitResultUnknown.Reason(),
		reasons.SnapshotExpired.Reason(),
		"CANCELLED",
		"DEADLINE_EXCEEDED":
		return true
	}
	return false
}

func deadlineReached(now, start ids.EpochMicros, dur ids.DurationMicros) bool {
	if dur <= 0 {
		return true
	}
	if now < start {
		return false
	}
	return uint64(now)-uint64(start) >= uint64(dur)
}

func inRange(r logentry.TableDeleteRange, key []byte) bool {
	return bytes.Compare(key, r.Lower) >= 0 && bytes.Compare(key, r.Upper) < 0
}

func coveredByAny(ranges []logentry.TableDeleteRange, key []byte) bool {
	for _, r := range ranges {
		if inRange(r, key) {
			return true
		}
	}
	return false
}

// decodeIdempotencyExpiry reads the expiry timestamp from an encoded
// idempotency record without importing internal/queryprocessor.
func decodeIdempotencyExpiry(value []byte) (time.Time, bool) {
	const (
		fencedBit    byte = 0x80
		hashBytes         = 32
		fenceBytes        = 32
		timeBytes         = 8
		minBaseBytes      = 1 + hashBytes + 2*timeBytes
	)
	if len(value) < minBaseBytes {
		return time.Time{}, false
	}
	off := 1
	if value[0]&fencedBit != 0 {
		if len(value) < minBaseBytes+fenceBytes {
			return time.Time{}, false
		}
		off += fenceBytes
	}
	off += hashBytes + timeBytes
	return time.Unix(0, int64(binary.BigEndian.Uint64(value[off:off+timeBytes]))), true
}
