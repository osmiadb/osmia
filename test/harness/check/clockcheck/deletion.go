package clockcheck

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/bits"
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
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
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

type idemActive struct {
	epochIdx int
	lsn      logentry.LSN
	expires  time.Time
}

type idemEpoch struct {
	commitLSN   logentry.LSN
	commitCands []int
	expires     time.Time
	endLSN      opt.Val[logentry.LSN]
	endCands    []int
	endWin      entryWindow
}

type consumerEventKey struct {
	consumer ids.ObjectID
	eventID  [16]byte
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
	dlqShardMeta    map[ids.ObjectID]consumerkey.ConsumerShardMeta
	dlqTenantStats  map[consumerTenantKey]consumerkey.ConsumerTenantStats
	dlqConvergedTen map[ids.ObjectID]uint64
	inflight        map[string]uint64
	completed       map[string]completedEntry
	completedBytes  map[ids.ObjectID]uint64
	activeIdem      map[string]idemActive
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
	shards    map[ids.ShardID]*shardDeletionState
	// idemEpochs tracks every committed idempotency epoch per (shard, rawKey)
	// along with its end commit/op/window when overwritten, deleted, or purged.
	idemEpochs map[shardIdemKey][]idemEpoch
}

type shardIdemKey struct {
	shard ids.ShardID
	key   string
}

func newDeletionChecker(sm shardmap.Map, layout sqlmodel.TenantLayout, m *clockModel, ops []history.Op, f *checkcore.Findings) *deletionChecker {
	return &deletionChecker{
		sm:         sm,
		layout:     layout,
		model:      m,
		ops:        ops,
		findings:   f,
		streams:    map[ids.ObjectID]streamConfig{},
		consumers:  map[ids.ObjectID]consumerConfig{},
		shards:     map[ids.ShardID]*shardDeletionState{},
		idemEpochs: map[shardIdemKey][]idemEpoch{},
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
			dlqShardMeta:    map[ids.ObjectID]consumerkey.ConsumerShardMeta{},
			dlqTenantStats:  map[consumerTenantKey]consumerkey.ConsumerTenantStats{},
			dlqConvergedTen: map[ids.ObjectID]uint64{},
			inflight:        map[string]uint64{},
			completed:       map[string]completedEntry{},
			completedBytes:  map[ids.ObjectID]uint64{},
			activeIdem:      map[string]idemActive{},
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
	dlMax, hasDL := d.model.maxDeletable(de.win)

	var ranges []logentry.TableDeleteRange
	appendedStreamBytes := map[ids.ObjectID]uint64{}
	appendedStreamTenBytes := map[streamTenantKey]uint64{}
	newDLQPutBytes := map[ids.ObjectID]uint64{}
	newDLQPutTenBytes := map[consumerTenantKey]uint64{}
	newCompletedBytes := map[ids.ObjectID]uint64{}
	putInDLQOrCompleted := map[consumerEventKey]bool{}
	replacedKeys := map[string]bool{}
	droppedNow := map[ids.ObjectID]bool{}
	inflightOmittedBytes := map[ids.ObjectID]uint64{}
	inflightOmittedTenBytes := map[consumerTenantKey]uint64{}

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
			d.applyPutPreScan(st, mut.Key, mut.Value, newDLQPutBytes, newDLQPutTenBytes, newCompletedBytes, putInDLQOrCompleted)
		case logentry.TableDelete:
			if oid, ok := checkcore.DroppedObject(mut.Key); ok {
				droppedNow[oid] = true
			}
		case logentry.StreamDelete:
		}
	}
	for _, mut := range e.Mutations {
		del, ok := mut.(logentry.TableDelete)
		if !ok {
			continue
		}
		sz, ok := st.inflight[string(del.Key)]
		if !ok || replacedKeys[string(del.Key)] {
			continue
		}
		cid, tn, _, evID, err := consumerkey.DecodeConsumerInflightKey(del.Key)
		if err != nil || putInDLQOrCompleted[consumerEventKey{consumer: cid, eventID: evID}] {
			continue
		}
		inflightOmittedBytes[cid] += sz
		inflightOmittedTenBytes[consumerTenantKey{consumer: cid, tenant: tn}] += sz
	}

	batchDeletesDLQ := d.opDeletesOrRedrivesDLQ(de.opCands)

	// Check stream max_age deletions before updating live stream state.
	streamPreBytes := maps.Clone(st.streamBytes)
	for oid, add := range appendedStreamBytes {
		streamPreBytes[oid] += add
	}
	streamPreTenBytes := maps.Clone(st.streamTenBytes)
	for tk, add := range appendedStreamTenBytes {
		streamPreTenBytes[tk] += add
	}

	dlqPreBytes := make(map[ids.ObjectID]uint64, len(st.dlqBytes)+len(st.dlqShardMeta)+len(newDLQPutBytes))
	for cid, b := range st.dlqBytes {
		dlqPreBytes[cid] = b
	}
	for cid, meta := range st.dlqShardMeta {
		dlqPreBytes[cid] = satAddUint64(dlqPreBytes[cid], satAddUint64(meta.ShardInStreamRedrivenBytes, meta.ShardOutOfStreamBytes))
	}
	for cid, add := range newDLQPutBytes {
		dlqPreBytes[cid] = satAddUint64(dlqPreBytes[cid], add)
	}
	dlqPreTenBytes := make(map[consumerTenantKey]uint64, len(st.dlqTenBytes)+len(st.dlqTenantStats)+len(newDLQPutTenBytes))
	for tk, b := range st.dlqTenBytes {
		dlqPreTenBytes[tk] = b
	}
	for tk, ts := range st.dlqTenantStats {
		dlqPreTenBytes[tk] = satAddUint64(dlqPreTenBytes[tk], satAddUint64(ts.InStreamRedrivenBytes, ts.OutOfStreamBytes))
	}
	for tk, add := range newDLQPutTenBytes {
		dlqPreTenBytes[tk] = satAddUint64(dlqPreTenBytes[tk], add)
	}
	dlqConvergedTen := maps.Clone(st.dlqConvergedTen)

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
			d.applyRangeDelete(sid, lsn, de.opCands, de.win, st, mut)
		case logentry.TableDelete:
			ks := string(mut.Key)
			if replacedKeys[ks] {
				continue
			}
			if coveredByAny(ranges, mut.Key) {
				d.removeDeletedState(sid, lsn, de.opCands, de.win, st, ks)
				continue
			}
			if oid, ok := checkcore.DroppedObject(mut.Key); ok {
				st.dropped[oid] = true
				continue
			}
			d.checkPointDelete(sid, lsn, st, mut.Key, hasDL, dlMax, droppedNow, batchDeletesDLQ, inflightOmittedBytes, inflightOmittedTenBytes, streamPreBytes, streamPreTenBytes, dlqPreBytes, dlqPreTenBytes, dlqConvergedTen, compPreBytes)
			d.removeDeletedState(sid, lsn, de.opCands, de.win, st, ks)
		case logentry.TablePut:
			d.applyPut(sid, lsn, de.opCands, de.win, st, mut.Key, mut.Value, hasDL, dlMax, seenRanges)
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
	putInDLQOrCompleted map[consumerEventKey]bool,
) {
	switch {
	case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
		if cid, tn, _, evID, err := consumerkey.DecodeConsumerDLQKey(key); err == nil {
			putInDLQOrCompleted[consumerEventKey{consumer: cid, eventID: evID}] = true
			if _, existed := st.dlq[string(key)]; !existed {
				sz := st.eventSizeByID[evID]
				newDLQPutBytes[cid] += sz
				newDLQPutTenBytes[consumerTenantKey{consumer: cid, tenant: tn}] += sz
			}
		}
	case bytes.HasPrefix(key, keys.CompletedEvent.Tag()):
		if oid, _, evID, err := consumerkey.DecodeCompletedRecordKey(key); err == nil {
			putInDLQOrCompleted[consumerEventKey{consumer: oid, eventID: evID}] = true
			if sz, err := consumerkey.CompletedRecordBytes(key, val); err == nil {
				oldSz := st.completed[string(key)].size
				if sz > oldSz {
					newCompletedBytes[oid] += sz - oldSz
				}
			}
		}
	}
}

func consumeBudget(primary, secondary *uint64, amount uint64) {
	if *primary >= amount {
		*primary -= amount
		return
	}
	rem := amount - *primary
	*primary = 0
	*secondary -= min(*secondary, rem)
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
	inflightOmittedBytes map[ids.ObjectID]uint64,
	inflightOmittedTenBytes map[consumerTenantKey]uint64,
	streamPreBytes map[ids.ObjectID]uint64,
	streamPreTenBytes map[streamTenantKey]uint64,
	dlqPreBytes map[ids.ObjectID]uint64,
	dlqPreTenBytes map[consumerTenantKey]uint64,
	dlqConvergedTen map[ids.ObjectID]uint64,
	compPreBytes map[ids.ObjectID]uint64,
) {
	switch {
	case bytes.HasPrefix(key, keys.StreamEvent.Tag()):
		ev, ok := st.streamVis[string(key)]
		if !ok || !hasDL || st.dropped[ev.stream] || droppedNow[ev.stream] {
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
		d.findings.RecordScene(SceneStreamMaxAgeChecked, 1)
		if !deadlineReached(dlMax, ev.visibleAt, maxAge) {
			d.findings.AddViolation("EV-9", "shard %q entry at LSN %d deletes event of stream %d (visible_at %d, max_age %d) before bounded deletion clock %d", sid, lsn, ev.stream, ev.visibleAt, maxAge, dlMax)
		}

	case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
		ev, ok := st.dlq[string(key)]
		if !ok || !hasDL || batchDeletesDLQ || st.dropped[ev.consumer] || droppedNow[ev.consumer] {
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
		tk := consumerTenantKey{consumer: ev.consumer, tenant: ev.tenant}
		if cfg.deadLetterMaxSize.IsSome() || cfg.deadLetterMaxSizePerTenant.IsSome() {
			if ms, ok := cfg.deadLetterMaxSize.Get(); ok {
				pre := dlqPreBytes[ev.consumer]
				om := inflightOmittedBytes[ev.consumer]
				if satAddUint64(pre, om) > ms {
					consumeBudget(&pre, &om, ev.size)
					dlqPreBytes[ev.consumer] = pre
					inflightOmittedBytes[ev.consumer] = om
					return
				}
			}
			if mpt, ok := cfg.deadLetterMaxSizePerTenant.Get(); ok {
				preTen := dlqPreTenBytes[tk]
				omTen := inflightOmittedTenBytes[tk]
				if satAddUint64(preTen, omTen) > mpt {
					consumeBudget(&preTen, &omTen, ev.size)
					dlqPreTenBytes[tk] = preTen
					inflightOmittedTenBytes[tk] = omTen
					return
				}
				convTen := dlqConvergedTen[ev.consumer]
				if satAddUint64(convTen, omTen) > mpt {
					consumeBudget(&convTen, &omTen, ev.size)
					dlqConvergedTen[ev.consumer] = convTen
					inflightOmittedTenBytes[tk] = omTen
					return
				}
			}
		}
		d.findings.RecordScene(SceneDLQAgeChecked, 1)
		if !deadlineReached(dlMax, ev.deadAt, maxAge) {
			d.findings.AddViolation("EV-2", "shard %q entry at LSN %d deletes DLQ event of consumer %d (dead_lettered_at %d, dead_letter_max_age %d) before bounded deletion clock %d", sid, lsn, ev.consumer, ev.deadAt, maxAge, dlMax)
		}

	case bytes.HasPrefix(key, keys.CompletedEvent.Tag()):
		rec, ok := st.completed[string(key)]
		if !ok || !hasDL || st.dropped[rec.objID] || droppedNow[rec.objID] {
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
		d.findings.RecordScene(SceneCompletedAgeChecked, 1)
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

func (d *deletionChecker) closeIdemEpoch(sid ids.ShardID, ks string, active idemActive, lsn logentry.LSN, opCands []int, win entryWindow) {
	sk := shardIdemKey{shard: sid, key: ks}
	list := d.idemEpochs[sk]
	if active.epochIdx < 0 || active.epochIdx >= len(list) {
		return
	}
	ep := &list[active.epochIdx]
	ep.endLSN = opt.Some(lsn)
	ep.endCands = opCands
	ep.endWin = win
}

func (d *deletionChecker) applyPut(
	sid ids.ShardID,
	lsn logentry.LSN,
	opCands []int,
	win entryWindow,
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
				st.dlqShardMeta[cid] = meta
				st.dlqConvergedTen[cid] = meta.ConvergedPerTenantBytes
			}
			return
		}
		if cid, tn, err := consumerkey.DecodeConsumerTenantStatsKey(key); err == nil {
			if ts, terr := consumerkey.DecodeConsumerTenantStats(val); terr == nil {
				st.dlqTenantStats[consumerTenantKey{consumer: cid, tenant: tn}] = ts
			}
			return
		}
		if _, _, _, evID, err := consumerkey.DecodeConsumerInflightKey(key); err == nil {
			sz := st.eventSizeByID[evID]
			if f, ferr := consumerkey.DecodeConsumerInflight(val); ferr == nil && sz == 0 {
				sz = uint64(f.Event.Size)
			}
			st.inflight[ks] = sz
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
		if prev, existed := st.activeIdem[ks]; existed && !coveredByAny(seenRanges, key) {
			if hasDL && dlMax.Time().Before(prev.expires) {
				d.findings.AddViolation("TX-6", "shard %q entry at LSN %d runs idempotency key again while record from LSN %d (expires %s) is still valid at bounded deletion clock %s", sid, lsn, prev.lsn, prev.expires.UTC().Format(time.RFC3339Nano), dlMax.Time().UTC().Format(time.RFC3339Nano))
			}
			d.closeIdemEpoch(sid, ks, prev, lsn, opCands, win)
		}
		sk := shardIdemKey{shard: sid, key: ks}
		idx := len(d.idemEpochs[sk])
		d.idemEpochs[sk] = append(d.idemEpochs[sk], idemEpoch{
			commitLSN:   lsn,
			commitCands: opCands,
			expires:     expires,
		})
		st.activeIdem[ks] = idemActive{epochIdx: idx, lsn: lsn, expires: expires}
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

func (d *deletionChecker) applyRangeDelete(sid ids.ShardID, lsn logentry.LSN, opCands []int, win entryWindow, st *shardDeletionState, r logentry.TableDeleteRange) {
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
	for cid := range st.dlqShardMeta {
		if inRange(r, consumerkey.ConsumerShardMetaKey(cid)) {
			delete(st.dlqShardMeta, cid)
			delete(st.dlqConvergedTen, cid)
		}
	}
	for tk := range st.dlqTenantStats {
		if tkBytes, err := consumerkey.ConsumerTenantStatsKey(tk.consumer, tk.tenant); err == nil && inRange(r, tkBytes) {
			delete(st.dlqTenantStats, tk)
		}
	}
	for ks, active := range st.activeIdem {
		if inRange(r, []byte(ks)) {
			d.closeIdemEpoch(sid, ks, active, lsn, opCands, win)
			delete(st.activeIdem, ks)
		}
	}
}

func (d *deletionChecker) removeDeletedState(sid ids.ShardID, lsn logentry.LSN, opCands []int, win entryWindow, st *shardDeletionState, ks string) {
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
	if cid, err := consumerkey.DecodeConsumerShardMetaKey([]byte(ks)); err == nil {
		delete(st.dlqShardMeta, cid)
		delete(st.dlqConvergedTen, cid)
	} else if cid, tn, err := consumerkey.DecodeConsumerTenantStatsKey([]byte(ks)); err == nil {
		delete(st.dlqTenantStats, consumerTenantKey{consumer: cid, tenant: tn})
	}
	if active, ok := st.activeIdem[ks]; ok {
		d.closeIdemEpoch(sid, ks, active, lsn, opCands, win)
		delete(st.activeIdem, ks)
	}
}

func (d *deletionChecker) targetShard(op history.Op, key string, kt keyspace.Tenant) ids.ShardID {
	if tnID, hasTn := kt.ID(); hasTn {
		return d.sm.ShardForTenant(kt.TypeID(), tnID)
	}
	if _, ok := workload.ParseDDLMarker(key); ok {
		return shardmap.MetaID
	}
	for _, step := range op.Request.Steps() {
		p, err := syntax.Parse(step.SQL)
		if err != nil {
			continue
		}
		if p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			return shardmap.MetaID
		}
	}
	return shardmap.GlobalID
}

func isNonCommittingSecondRun(op history.Op) bool {
	if op.Request == nil || checkcore.Replayed(op) {
		return false
	}
	switch op.Outcome {
	case history.Fail:
		return op.Reason != "" && !isPreKeyOrReuseReason(op.Reason)
	case history.OK:
		return op.Request.Method() == history.MethodTransaction && op.Finish == history.FinishRollback
	case history.Unknown:
		return op.Request.Method() == history.MethodTransaction && len(op.Request.Steps()) > 0
	default:
		return false
	}
}

// committedBefore reports whether the history proves that the commit of send,
// which may have committed, precedes the start of op: a kill ends the life of
// an earlier send, and in one life only an OK answer before the start of op
// bounds the commit. It is false when send is op.
func committedBefore(send, op history.Op) bool {
	if send.Request.Life != op.Request.Life {
		return send.Request.Life < op.Request.Life
	}
	return send.Outcome == history.OK && send.Ended >= 0 && send.Ended < op.Invoked
}

func (d *deletionChecker) epochLiveDuringOp(ep idemEpoch, op history.Op) bool {
	if !ep.endLSN.IsSome() {
		return true
	}
	if len(ep.endCands) > 0 {
		// Every send that may have ended the epoch must come after op, or
		// the history does not prove that the epoch was live during op.
		return !slices.ContainsFunc(ep.endCands, func(c int) bool {
			end := d.ops[c]
			if end.Request.Life != op.Request.Life {
				return end.Request.Life < op.Request.Life
			}
			return op.Ended < 0 || op.Ended >= end.Invoked
		})
	}
	if !ep.endWin.known {
		return false
	}
	if ep.endWin.lifeLo < op.Request.Life {
		return false
	}
	if ep.endWin.lifeLo > op.Request.Life {
		return true
	}
	if op.Ended < 0 || op.Request.Life < 0 || op.Request.Life >= len(d.model.lives) {
		return false
	}
	opEndMono := d.model.eventMono(op.Ended, op.Request.Life, d.model.lives[op.Request.Life].monoElapsed)
	sp, ok := ep.endWin.bounds[0].Get()
	if !ok {
		return false
	}
	return sp.monoLo > opEndMono
}

func (d *deletionChecker) checkNonCommittingSecondRuns() {
	if !d.model.enabled || len(d.ops) == 0 {
		return
	}
	for _, sk := range slices.SortedFunc(maps.Keys(d.idemEpochs), func(a, b shardIdemKey) int {
		return cmp.Or(cmp.Compare(a.shard, b.shard), cmp.Compare(a.key, b.key))
	}) {
		for _, ep := range d.idemEpochs[sk] {
			if len(ep.commitCands) == 0 {
				continue
			}
			for _, op := range d.ops {
				if !isNonCommittingSecondRun(op) {
					continue
				}
				// Every send that may have committed the epoch must be proven
				// to have committed before op started.
				if slices.ContainsFunc(ep.commitCands, func(c int) bool { return !committedBefore(d.ops[c], op) }) {
					continue
				}
				if !d.epochLiveDuringOp(ep, op) {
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
				if d.targetShard(op, key, kt) != sk.shard {
					continue
				}
				prefix, err := keyspace.IdempotencyKeyPrefix(kt)
				if err != nil || string(append(prefix, key...)) != sk.key {
					continue
				}
				dlMax, hasDL := d.model.maxDeletableAtOpEnd(op)
				if !hasDL {
					continue
				}
				d.findings.RecordScene(SceneIdemSecondRunChecked, 1)
				if dlMax.Time().Before(ep.expires) {
					d.findings.AddViolation("TX-6", "operation %d ran idempotency key %q again while record from LSN %d on shard %q (expires %s) is still valid at bounded deletion clock %s", op.ID, key, ep.commitLSN, sk.shard, ep.expires.UTC().Format(time.RFC3339Nano), dlMax.Time().UTC().Format(time.RFC3339Nano))
				}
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
		dlMax, hasDL := d.model.maxDeletable(w)
		if !hasDL {
			continue
		}
		d.findings.RecordScene(SceneTTLChecked, 1)
		if td.Deadline > dlMax {
			d.findings.AddViolation("JB-5", "shard %q entry at LSN %d expires table TTL with deadline %d before deadline is reached at bounded deletion clock %d", td.Shard, td.LSN, td.Deadline, dlMax)
		}
	}
	return nil
}

// opDeletesOrRedrivesDLQ reports whether a send of opCands deletes or
// redrives dead letters.
func (d *deletionChecker) opDeletesOrRedrivesDLQ(opCands []int) bool {
	return slices.ContainsFunc(opCands, func(c int) bool {
		return slices.ContainsFunc(d.ops[c].Request.Steps(), func(step history.Step) bool {
			p, err := syntax.Parse(step.SQL)
			if err != nil {
				return false
			}
			switch st := p.Statement.(type) {
			case *syntax.Delete:
				return st.DeadLetters != nil
			case *syntax.Redrive:
				return true
			}
			return false
		})
	})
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
		reasons.TenantFenced.Reason(),
		"PERMISSION_DENIED",
		"UNAUTHENTICATED",
		"CANCELLED",
		"DEADLINE_EXCEEDED":
		return true
	}
	return false
}

func satAddUint64(a, b uint64) uint64 {
	sum, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return sum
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
