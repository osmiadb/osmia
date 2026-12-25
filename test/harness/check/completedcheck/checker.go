// Package completedcheck independently validates EV-12 (exact 1-record
// completed_event presence under normal and DISK_FULL operation), extended EV-9
// (0x02 byte recomputation, 0x00/0x01/0x03/0x10/0x11 consistency, zero tenant
// bytes in 0x10/0x11, and SH-1 shard isolation), extended EV-11 (ordered
// deduplicated _caused_by across Stream, Queue, Schedule, Outbox, and DLQ
// including crash-truncated pre-EndRequestEvent histories), SE-8 (post-purge
// and post-compaction zero-tenant-byte erasure), and completed_events() read
// outputs and authorization transitions.
//
// Invariants:
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
//   - DISK_FULL never exempts a committed terminal settlement from recording
//     its 0x02+0x03 completed_event entry when completed_max_age > 0.
//   - Pre-send settlement and emit intents recorded on InvokeRequestEvent are
//     validated even when a crash truncates the history before EndRequestEvent.
package completedcheck

import (
	"bytes"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Scene names owned by completedcheck so root test/harness/check adds zero
// mutable package variables.
const (
	SceneCompletedEventRecorded    = testport.CompletedEventRecorded
	SceneCompletedEventEvictedSize = testport.CompletedEventEvictedSize
	SceneCompletedEventEvictedAge  = testport.CompletedEventEvictedAge
	SceneCompletedEventsReadOK     = "completed_events_read_ok"
)

// SceneNames lists the completed_event scenes tracked by completedcheck.
var SceneNames = []string{
	SceneCompletedEventRecorded,
	SceneCompletedEventEvictedSize,
	SceneCompletedEventEvictedAge,
	SceneCompletedEventsReadOK,
}

// consumer_state mark bytes for active inflight and DLQ entries used when
// deriving terminal settlements from committed WAL frames.
const (
	consumerMarkInStreamActive    byte = 0x03
	consumerMarkInStreamPending   byte = 0x02
	consumerMarkOutOfStreamActive byte = 0x11
	consumerMarkOutOfStreamPend   byte = 0x10
	consumerMarkDLQ               byte = 0x0A
)

// ObjectConfig supplies initial metadata for a Consumer, Queue, or Schedule
// when descriptor puts are absent from the inspected WAL prefix.
type ObjectConfig struct {
	ID                    ids.ObjectID
	Name                  string
	TenantType            ids.TenantTypeID
	CompletedMaxAgeMicros ids.DurationMicros
	CompletedMaxSizeBytes uint64
	Dropped               bool
}

// ExpectedOutcome states one terminal delivery outcome that must yield a
// completed_event record unless disabled, cleared, evicted, or replaced after
// REDRIVE.
type ExpectedOutcome struct {
	ObjectID  ids.ObjectID
	Tenant    keyspace.Tenant
	EventID   [16]byte
	Outcome   consumerkey.CompletedOutcome
	CommitLSN logentry.LSN
	ShardID   ids.ShardID
}

// PurgedTenantSpec identifies a purged tenant and the shard/LSN at which it was
// purged for SE-8 zero-tenant-byte verification.
type PurgedTenantSpec struct {
	Tenant   keyspace.Tenant
	TenantID string
	ShardID  ids.ShardID
	PurgeLSN logentry.LSN
}

// CompletedReadCheck pairs one completed_events() operation with its caller
// target, credential observation, and expected authorization decision.
type CompletedReadCheck struct {
	Op          history.Op
	ObjectID    ids.ObjectID
	Tenant      keyspace.Tenant
	CrossTenant bool
	Auth        checkcore.AuthObservation
	Allows      bool
	// Modelled is true only when the caller explicitly modeled the privilege
	// outcome; unmodelled completed_events() reads never credit verified
	// privilege scenes.
	Modelled bool
}

// Input configures one independent EV-12 / EV-9 / EV-11 / SE-8 verification.
type Input struct {
	ShardMap          shardmap.Map
	LayersByShard     map[ids.ShardID]history.Model
	CommitsByShard    map[ids.ShardID][]history.Commit
	Ops               []history.Op
	CommitOps         map[logentry.LSN]int
	Objects           []ObjectConfig
	Markers           map[int64]int
	ExpectedOutcomes  []ExpectedOutcome
	PurgedTenants     []PurgedTenantSpec
	CompactedRawBytes map[ids.ShardID][]byte
	SpaceWindows      []history.DiskSpaceWindow
	Findings          *checkcore.Findings
	Reads             []CompletedReadCheck
}

type recordKey struct {
	objID   ids.ObjectID
	tenant  keyspace.Tenant
	eventID [16]byte
}

type tenantKey struct {
	objID  ids.ObjectID
	tenant keyspace.Tenant
}

type bucketKey struct {
	objID  ids.ObjectID
	bucket uint16
}

type aggCounts struct {
	count  uint64
	bytes  uint64
	oldest opt.Val[ids.EpochMicros]
}

func (a *aggCounts) add(at ids.EpochMicros, sz uint64) {
	a.count++
	a.bytes += sz
	if cur, ok := a.oldest.Get(); !ok || at < cur {
		a.oldest = opt.Some(at)
	}
}

func (a aggCounts) matches(c consumerkey.CompletedCounts) bool {
	return a.count == c.Count && a.bytes == c.SizeBytes && a.oldest == c.OldestCompletedAt
}

// Check runs all completedcheck invariants and appends violations and scene
// counts to in.Findings.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("completedcheck: Findings is nil")
	}
	in.Findings.EnsureScenes(SceneNames...)
	sm := in.ShardMap
	if len(sm.Ranges) == 0 && len(sm.Pins) == 0 {
		sm = shardmap.Default()
	}

	liveRecs, liveByObj := checkLayers(sm, in.LayersByShard, in.Findings)
	objCfgs := collectObjectConfigs(in.Objects, in.CommitsByShard)
	checkWALAndEV12(sm, in, objCfgs, liveRecs, liveByObj)
	checkCausedBy(in)
	checkPurgedErasure(in.LayersByShard, in.PurgedTenants, in.CompactedRawBytes, in.Findings)
	checkCompletedReads(in.Reads, liveRecs, in.PurgedTenants, in.Findings)
	return nil
}

func checkLayers(
	sm shardmap.Map,
	layers map[ids.ShardID]history.Model,
	findings *checkcore.Findings,
) (map[recordKey]consumerkey.CompletedRecord, map[ids.ShardID]map[ids.ObjectID]map[recordKey]consumerkey.CompletedRecord) {
	liveRecs := map[recordKey]consumerkey.CompletedRecord{}
	liveByObj := map[ids.ShardID]map[ids.ObjectID]map[recordKey]consumerkey.CompletedRecord{}
	owner01 := map[tenantKey]ids.ShardID{}
	owner02 := map[recordKey]ids.ShardID{}
	owner03 := map[recordKey]ids.ShardID{}

	for _, sid := range slices.Sorted(maps.Keys(layers)) {
		m := layers[sid]
		shardCounts := map[ids.ObjectID]consumerkey.CompletedCounts{}
		tenantCounts := map[tenantKey]consumerkey.CompletedCounts{}
		recs := map[recordKey]consumerkey.CompletedRecord{}
		recSizes := map[recordKey]uint64{}
		byTime := map[recordKey][]ids.EpochMicros{}
		bucketAge := map[bucketKey][]ids.EpochMicros{}
		bucketByID := map[bucketKey]ids.EpochMicros{}

		for _, ks := range slices.Sorted(maps.Keys(m.Tables)) {
			k := []byte(ks)
			if !bytes.HasPrefix(k, keys.CompletedEvent.Tag()) {
				continue
			}
			v := []byte(m.Tables[ks])
			if sid == shardmap.MetaID {
				findings.AddViolation("SH-1", "completed_event key %x is present on Meta shard %q", k, sid)
				continue
			}
			if objID, err := consumerkey.DecodeCompletedShardCountsKey(k); err == nil {
				c, cerr := consumerkey.DecodeCompletedCounts(v)
				if cerr != nil {
					findings.AddViolation("EV-9", "shard %q object %d has invalid 0x00 completed_event counts: %v", sid, objID, cerr)
					continue
				}
				shardCounts[objID] = c
				continue
			}
			if objID, oldestAt, bucketID, err := consumerkey.DecodeCompletedBucketAgeKey(k); err == nil {
				canon, cerr := consumerkey.CompletedBucketAgeKey(objID, oldestAt, bucketID)
				if cerr != nil || !bytes.Equal(k, canon) {
					findings.AddViolation("EV-9", "shard %q object %d bucket %d 0x10 key %x is not canonical tenant-free bytes", sid, objID, bucketID, k)
					continue
				}
				if len(v) != 0 {
					findings.AddViolation("EV-9", "shard %q object %d bucket %d 0x10 key has %d value bytes, want 0", sid, objID, bucketID, len(v))
				}
				bk := bucketKey{objID: objID, bucket: bucketID}
				bucketAge[bk] = append(bucketAge[bk], oldestAt)
				continue
			}
			if objID, bucketID, err := consumerkey.DecodeCompletedBucketByIDKey(k); err == nil {
				canon, cerr := consumerkey.CompletedBucketByIDKey(objID, bucketID)
				if cerr != nil || !bytes.Equal(k, canon) {
					findings.AddViolation("EV-9", "shard %q object %d bucket %d 0x11 key %x is not canonical tenant-free bytes", sid, objID, bucketID, k)
					continue
				}
				at, verr := consumerkey.DecodeCompletedBucketOldestAt(v)
				if verr != nil {
					findings.AddViolation("EV-9", "shard %q object %d bucket %d has invalid 0x11 value: %v", sid, objID, bucketID, verr)
					continue
				}
				bucketByID[bucketKey{objID: objID, bucket: bucketID}] = at
				continue
			}
			if objID, tn, err := consumerkey.DecodeCompletedCountsKey(k); err == nil {
				checkCompletedShard(sm, sid, tn, k, "0x01", findings)
				tk := tenantKey{objID: objID, tenant: tn}
				if prev, dup := owner01[tk]; dup && prev != sid {
					findings.AddViolation("SH-1", "completed_event 0x01 key for object %d appears on both %q and %q", objID, prev, sid)
				} else {
					owner01[tk] = sid
				}
				c, cerr := consumerkey.DecodeCompletedCounts(v)
				if cerr != nil {
					findings.AddViolation("EV-9", "shard %q object %d has invalid 0x01 completed_event counts: %v", sid, objID, cerr)
					continue
				}
				tenantCounts[tk] = c
				continue
			}
			if objID, tn, evID, err := consumerkey.DecodeCompletedRecordKey(k); err == nil {
				checkCompletedShard(sm, sid, tn, k, "0x02", findings)
				rk := recordKey{objID: objID, tenant: tn, eventID: evID}
				if prev, dup := owner02[rk]; dup && prev != sid {
					findings.AddViolation("SH-1", "completed_event 0x02 record for object %d event %x appears on both %q and %q", objID, evID, prev, sid)
				} else {
					owner02[rk] = sid
				}
				rec, rerr := consumerkey.DecodeCompletedRecord(v)
				if rerr != nil {
					findings.AddViolation("EV-9", "shard %q object %d event %x has invalid 0x02 value: %v", sid, objID, evID, rerr)
					continue
				}
				sz, serr := consumerkey.CompletedRecordBytes(k, v)
				if serr != nil {
					findings.AddViolation("EV-9", "shard %q object %d event %x byte count failed: %v", sid, objID, evID, serr)
					continue
				}
				recs[rk] = rec
				recSizes[rk] = sz
				liveRecs[rk] = rec
				if liveByObj[sid] == nil {
					liveByObj[sid] = map[ids.ObjectID]map[recordKey]consumerkey.CompletedRecord{}
				}
				if liveByObj[sid][objID] == nil {
					liveByObj[sid][objID] = map[recordKey]consumerkey.CompletedRecord{}
				}
				liveByObj[sid][objID][rk] = rec
				continue
			}
			if objID, tn, at, evID, err := consumerkey.DecodeCompletedByTimeKey(k); err == nil {
				checkCompletedShard(sm, sid, tn, k, "0x03", findings)
				rk := recordKey{objID: objID, tenant: tn, eventID: evID}
				if prev, dup := owner03[rk]; dup && prev != sid {
					findings.AddViolation("SH-1", "completed_event 0x03 key for object %d event %x appears on both %q and %q", objID, evID, prev, sid)
				} else {
					owner03[rk] = sid
				}
				if len(v) != 0 {
					findings.AddViolation("EV-9", "shard %q object %d event %x 0x03 key has %d value bytes, want 0", sid, objID, evID, len(v))
				}
				byTime[rk] = append(byTime[rk], at)
				continue
			}
			findings.AddViolation("EV-9", "shard %q has malformed completed_event key %x", sid, k)
		}

		// Reconcile 0x02 <-> 0x03 and reject duplicate 0x03 entries.
		for _, rk := range slices.SortedFunc(maps.Keys(recs), compareRecordKey) {
			rec := recs[rk]
			times := byTime[rk]
			switch len(times) {
			case 0:
				findings.AddViolation("EV-9", "shard %q object %d event %x has 0x02 record without matching 0x03 key", sid, rk.objID, rk.eventID)
			case 1:
				if times[0] != rec.CompletedAt {
					findings.AddViolation("EV-9", "shard %q object %d event %x has 0x03 completed_at %d, want 0x02 value %d", sid, rk.objID, rk.eventID, times[0], rec.CompletedAt)
				}
			default:
				findings.AddViolation("EV-12", "shard %q object %d event %x has %d 0x03 keys, want exact 1", sid, rk.objID, rk.eventID, len(times))
				findings.AddViolation("EV-9", "shard %q object %d event %x has stale duplicate 0x03 keys (%d)", sid, rk.objID, rk.eventID, len(times))
			}
		}
		for _, rk := range slices.SortedFunc(maps.Keys(byTime), compareRecordKey) {
			if _, ok := recs[rk]; !ok {
				findings.AddViolation("EV-9", "shard %q object %d event %x has stale 0x03 key without 0x02 record", sid, rk.objID, rk.eventID)
			}
		}

		// Recompute 0x01, 0x00, 0x10, and 0x11 independently from 0x02 entries.
		wantTenant := map[tenantKey]aggCounts{}
		wantShard := map[ids.ObjectID]aggCounts{}
		wantBucket := map[bucketKey]ids.EpochMicros{}
		for _, rk := range slices.SortedFunc(maps.Keys(recs), compareRecordKey) {
			rec := recs[rk]
			sz := recSizes[rk]
			tk := tenantKey{objID: rk.objID, tenant: rk.tenant}
			wt := wantTenant[tk]
			wt.add(rec.CompletedAt, sz)
			wantTenant[tk] = wt

			ws := wantShard[rk.objID]
			ws.add(rec.CompletedAt, sz)
			wantShard[rk.objID] = ws

			bk := bucketKey{objID: rk.objID, bucket: rk.tenant.Bucket()}
			if prev, ok := wantBucket[bk]; !ok || rec.CompletedAt < prev {
				wantBucket[bk] = rec.CompletedAt
			}
		}

		for _, tk := range slices.SortedFunc(maps.Keys(wantTenant), compareTenantKey) {
			wt := wantTenant[tk]
			got, ok := tenantCounts[tk]
			if !ok {
				findings.AddViolation("EV-9", "shard %q object %d is missing 0x01 counts for %d live 0x02 records (%d bytes)", sid, tk.objID, wt.count, wt.bytes)
				continue
			}
			if !wt.matches(got) {
				findings.AddViolation("EV-9", "shard %q object %d 0x01 counts mismatch: got (count=%d bytes=%d oldest=%v), recomputed (count=%d bytes=%d oldest=%v)", sid, tk.objID, got.Count, got.SizeBytes, got.OldestCompletedAt, wt.count, wt.bytes, wt.oldest)
			}
		}
		for _, tk := range slices.SortedFunc(maps.Keys(tenantCounts), compareTenantKey) {
			if _, ok := wantTenant[tk]; !ok {
				findings.AddViolation("EV-9", "shard %q object %d has stale 0x01 counts (count=%d bytes=%d) with zero live 0x02 records", sid, tk.objID, tenantCounts[tk].Count, tenantCounts[tk].SizeBytes)
			}
		}

		for _, objID := range slices.Sorted(maps.Keys(wantShard)) {
			ws := wantShard[objID]
			got, ok := shardCounts[objID]
			if !ok {
				findings.AddViolation("EV-9", "shard %q object %d is missing 0x00 counts for %d live 0x02 records (%d bytes)", sid, objID, ws.count, ws.bytes)
				continue
			}
			if !ws.matches(got) {
				findings.AddViolation("EV-9", "shard %q object %d 0x00 counts mismatch: got (count=%d bytes=%d oldest=%v), recomputed (count=%d bytes=%d oldest=%v)", sid, objID, got.Count, got.SizeBytes, got.OldestCompletedAt, ws.count, ws.bytes, ws.oldest)
			}
		}
		for _, objID := range slices.Sorted(maps.Keys(shardCounts)) {
			if _, ok := wantShard[objID]; !ok {
				findings.AddViolation("EV-9", "shard %q object %d has stale 0x00 counts (count=%d bytes=%d) with zero live 0x02 records", sid, objID, shardCounts[objID].Count, shardCounts[objID].SizeBytes)
			}
		}

		for _, bk := range slices.SortedFunc(maps.Keys(wantBucket), compareBucketKey) {
			wantAt := wantBucket[bk]
			ages := bucketAge[bk]
			if len(ages) != 1 || ages[0] != wantAt {
				findings.AddViolation("EV-9", "shard %q object %d bucket %d 0x10 index = %v, want single entry [%d]", sid, bk.objID, bk.bucket, ages, wantAt)
			}
			gotAt, ok := bucketByID[bk]
			if !ok || gotAt != wantAt {
				findings.AddViolation("EV-9", "shard %q object %d bucket %d 0x11 index = (%d, %t), want (%d, true)", sid, bk.objID, bk.bucket, gotAt, ok, wantAt)
			}
		}
		for _, bk := range slices.SortedFunc(maps.Keys(bucketAge), compareBucketKey) {
			if _, ok := wantBucket[bk]; !ok {
				findings.AddViolation("EV-9", "shard %q object %d bucket %d has stale 0x10 entry %v with zero live 0x02 records", sid, bk.objID, bk.bucket, bucketAge[bk])
			}
		}
		for _, bk := range slices.SortedFunc(maps.Keys(bucketByID), compareBucketKey) {
			if _, ok := wantBucket[bk]; !ok {
				findings.AddViolation("EV-9", "shard %q object %d bucket %d has stale 0x11 entry %d with zero live 0x02 records", sid, bk.objID, bk.bucket, bucketByID[bk])
			}
		}
	}
	return liveRecs, liveByObj
}

func checkCompletedShard(sm shardmap.Map, sid ids.ShardID, tn keyspace.Tenant, key []byte, mark string, findings *checkcore.Findings) {
	want := shardmap.GlobalID
	tenantID, hasTenant := tn.ID()
	if hasTenant {
		want = sm.ShardForTenant(tn.TypeID(), tenantID)
	}
	if sid != want {
		findings.AddViolation("SH-1", "completed_event %s key %x %s is on shard %q, want %q", mark, key, checkcore.DescribeTenant(hasTenant, tenantID), sid, want)
	}
}

func collectObjectConfigs(initial []ObjectConfig, commitsByShard map[ids.ShardID][]history.Commit) map[ids.ObjectID]ObjectConfig {
	out := make(map[ids.ObjectID]ObjectConfig, len(initial))
	for _, cfg := range initial {
		out[cfg.ID] = cfg
	}
	applyShard := func(commits []history.Commit) {
		for _, cm := range commits {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					id, derr := catalog.DecodeDescriptorKey(mut.Key)
					if derr != nil {
						continue
					}
					d, derr := catalog.DecodeDescriptor(id, mut.Value)
					if derr != nil {
						continue
					}
					switch def := d.(type) {
					case *catalog.Consumer:
						prev := out[ids.ObjectID(id)]
						out[ids.ObjectID(id)] = ObjectConfig{
							ID:                    ids.ObjectID(id),
							Name:                  prev.Name,
							TenantType:            prev.TenantType,
							CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
							CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
						}
					case *catalog.Queue:
						prev := out[ids.ObjectID(id)]
						out[ids.ObjectID(id)] = ObjectConfig{
							ID:                    ids.ObjectID(id),
							Name:                  prev.Name,
							TenantType:            def.Schema.TenantTypeID(),
							CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
							CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
						}
					case *catalog.Schedule:
						prev := out[ids.ObjectID(id)]
						out[ids.ObjectID(id)] = ObjectConfig{
							ID:                    ids.ObjectID(id),
							Name:                  prev.Name,
							CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
							CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
						}
					}
				case logentry.TableDelete:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					id, derr := catalog.DecodeDescriptorKey(mut.Key)
					if derr != nil {
						continue
					}
					if prev, ok := out[ids.ObjectID(id)]; ok {
						prev.Dropped = true
						out[ids.ObjectID(id)] = prev
					}
				}
			}
		}
	}
	if meta, ok := commitsByShard[shardmap.MetaID]; ok {
		applyShard(meta)
	}
	for _, sid := range slices.Sorted(maps.Keys(commitsByShard)) {
		if sid != shardmap.MetaID {
			applyShard(commitsByShard[sid])
		}
	}
	return out
}

type expectedState struct {
	outcome consumerkey.CompletedOutcome
	lsn     logentry.LSN
	shard   ids.ShardID
	evicted bool
	cleared bool
}

func checkWALAndEV12(
	sm shardmap.Map,
	in Input,
	initialCfgs map[ids.ObjectID]ObjectConfig,
	liveRecs map[recordKey]consumerkey.CompletedRecord,
	_ map[ids.ShardID]map[ids.ObjectID]map[recordKey]consumerkey.CompletedRecord,
) {
	expected := map[recordKey]expectedState{}
	for _, exp := range in.ExpectedOutcomes {
		sid := exp.ShardID
		if sid == "" {
			sid = shardmap.GlobalID
			if id, has := exp.Tenant.ID(); has {
				sid = sm.ShardForTenant(exp.Tenant.TypeID(), id)
			}
		}
		rk := recordKey{objID: exp.ObjectID, tenant: exp.Tenant, eventID: exp.EventID}
		expected[rk] = expectedState{outcome: exp.Outcome, lsn: exp.CommitLSN, shard: sid}
	}

	// Track per-shard config evolution across Meta and Data Shard commits so
	// ALTER completed_max_age = 0 takes effect at the exact commit LSN.
	cfgs := maps.Clone(initialCfgs)
	if cfgs == nil {
		cfgs = map[ids.ObjectID]ObjectConfig{}
	}
	var recordedCount, evictAgeCount, evictSizeCount uint64

	for _, sid := range slices.Sorted(maps.Keys(in.CommitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		state := map[recordKey]consumerkey.CompletedRecord{}
		commits := in.CommitsByShard[sid]
		for _, cm := range commits {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				in.Findings.AddViolation("EV-9", "shard %q commit LSN %d failed to decode: %v", sid, cm.LSN, err)
				continue
			}
			// Apply descriptor updates embedded in catalog sync entries first.
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					if id, derr := catalog.DecodeDescriptorKey(mut.Key); derr == nil {
						if d, derr := catalog.DecodeDescriptor(id, mut.Value); derr == nil {
							updateObjCfg(cfgs, ids.ObjectID(id), d)
						}
					}
				case logentry.TableDelete:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					if id, derr := catalog.DecodeDescriptorKey(mut.Key); derr == nil {
						if prev, ok := cfgs[ids.ObjectID(id)]; ok {
							prev.Dropped = true
							cfgs[ids.ObjectID(id)] = prev
						}
					}
				}
			}

			var (
				compRanges   []logentry.TableDeleteRange
				cstateRanges []logentry.TableDeleteRange
				puts02       = map[recordKey]consumerkey.CompletedRecord{}
				dels02       = map[recordKey]bool{}
				activeDels   = map[recordKey]bool{}
				activePuts   = map[recordKey]bool{}
				pendingPuts  = map[recordKey]bool{}
				dlqPuts      = map[recordKey]consumerkey.DeadLetterReason{}
				putSizes02   = map[recordKey]uint64{}
			)

			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.TableDeleteRange:
					if checkcore.IsCompletedRange(mut) {
						compRanges = append(compRanges, mut)
					}
					if checkcore.IsConsumerRange(mut) {
						cstateRanges = append(cstateRanges, mut)
					}
				case logentry.TablePut:
					switch {
					case bytes.HasPrefix(mut.Key, keys.CompletedEvent.Tag()):
						if objID, tn, evID, derr := consumerkey.DecodeCompletedRecordKey(mut.Key); derr == nil {
							rec, rerr := consumerkey.DecodeCompletedRecord(mut.Value)
							if rerr == nil {
								rk := recordKey{objID: objID, tenant: tn, eventID: evID}
								puts02[rk] = rec
								if sz, serr := consumerkey.CompletedRecordBytes(mut.Key, mut.Value); serr == nil {
									putSizes02[rk] = sz
								}
								recordedCount++
							}
						}
					case bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()):
						if objID, tn, rest, derr := consumerkey.DecodeConsumerStatePrefix(mut.Key); derr == nil && len(rest) > 0 {
							switch rest[0] {
							case consumerMarkInStreamActive, consumerMarkOutOfStreamActive:
								if len(rest) == 1+16 {
									activePuts[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[1:])}] = true
								}
							case consumerMarkInStreamPending, consumerMarkOutOfStreamPend:
								if len(rest) == 1+16+16 {
									pendingPuts[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[17:])}] = true
								}
							case consumerMarkDLQ:
								if len(rest) == 1+8+16 {
									if dlq, rerr := consumerkey.DecodeConsumerDeadLetter(mut.Value); rerr == nil {
										dlqPuts[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[9:])}] = dlq.Reason
									}
								}
							}
						}
					}
				case logentry.TableDelete:
					switch {
					case bytes.HasPrefix(mut.Key, keys.CompletedEvent.Tag()):
						if objID, tn, evID, derr := consumerkey.DecodeCompletedRecordKey(mut.Key); derr == nil {
							dels02[recordKey{objID: objID, tenant: tn, eventID: evID}] = true
						}
					case bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()):
						if objID, tn, rest, derr := consumerkey.DecodeConsumerStatePrefix(mut.Key); derr == nil && len(rest) > 0 {
							switch rest[0] {
							case consumerMarkInStreamActive, consumerMarkOutOfStreamActive:
								if len(rest) == 1+16 {
									activeDels[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[1:])}] = true
								}
							}
						}
					}
				}
			}

			// Detect terminal settlements directly from committed WAL frames so
			// crash-truncated histories and DISK_FULL settlements are checked
			// without relying on EndRequestEvent.
			for _, rk := range slices.SortedFunc(maps.Keys(activeDels), compareRecordKey) {
				if activePuts[rk] || pendingPuts[rk] {
					continue
				}
				if rangeCoversRecord(cstateRanges, rk) {
					continue
				}
				var outcome consumerkey.CompletedOutcome
				if reason, isDLQ := dlqPuts[rk]; isDLQ {
					switch reason {
					case consumerkey.DeadLetterTerm:
						outcome = consumerkey.CompletedOutcomeTerm
					case consumerkey.DeadLetterMaxDeliver:
						outcome = consumerkey.CompletedOutcomeMaxDeliver
					case consumerkey.DeadLetterMaxDefer:
						outcome = consumerkey.CompletedOutcomeMaxDefer
					default:
						continue
					}
				} else {
					outcome = consumerkey.CompletedOutcomeAck
				}
				cfg, hasCfg := cfgs[rk.objID]
				if hasCfg && cfg.CompletedMaxAgeMicros == 0 {
					continue
				}
				expected[rk] = expectedState{outcome: outcome, lsn: cm.LSN, shard: sid}
				// The settlement commit itself must write 0x02 with the exact
				// outcome unless disabled (completed_max_age == 0).
				rec, wrote := puts02[rk]
				if !wrote {
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d settled object %d event %x (%s) without writing a 0x02 completed_event record", sid, cm.LSN, rk.objID, rk.eventID, outcome)
				} else if rec.Outcome != outcome {
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d wrote completed_event outcome %s for object %d event %x, want %s", sid, cm.LSN, rec.Outcome, rk.objID, rk.eventID, outcome)
				}
			}

			// Validate strict oldest _completed_at eviction order against the
			// commit's pre-state.
			preState := maps.Clone(state)
			for _, rk := range slices.SortedFunc(maps.Keys(dels02), compareRecordKey) {
				if _, replaced := puts02[rk]; replaced {
					continue
				}
				if rangeCoversCompleted(compRanges, rk) {
					continue
				}
				delRec, existed := preState[rk]
				if !existed {
					continue
				}
				cfg, hasCfg := cfgs[rk.objID]
				if hasCfg && (cfg.CompletedMaxAgeMicros == 0 || cfg.Dropped) {
					evictAgeCount++
					if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
						es.evicted = true
						expected[rk] = es
					}
					continue
				}
				for _, otherRK := range slices.SortedFunc(maps.Keys(preState), compareRecordKey) {
					otherRec := preState[otherRK]
					if otherRK.objID != rk.objID || otherRK == rk || dels02[otherRK] {
						continue
					}
					if _, replacedOther := puts02[otherRK]; replacedOther {
						continue
					}
					if otherRec.CompletedAt < delRec.CompletedAt {
						in.Findings.AddViolation("EV-12", "shard %q commit LSN %d evicted object %d event %x (completed_at %d) while older event %x (completed_at %d) survived", sid, cm.LSN, rk.objID, rk.eventID, delRec.CompletedAt, otherRK.eventID, otherRec.CompletedAt)
					}
				}
				if len(puts02) > 0 || (hasCfg && cfg.CompletedMaxSizeBytes > 0 && sumBytes(state, rk.objID, putSizes02) > cfg.CompletedMaxSizeBytes) {
					evictSizeCount++
				} else {
					evictAgeCount++
				}
				if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
					es.evicted = true
					expected[rk] = es
				}
			}

			// Apply range deletes, point deletes, and point puts to state.
			for _, r := range compRanges {
				for _, rk := range slices.SortedFunc(maps.Keys(state), compareRecordKey) {
					if rangeCoversCompleted([]logentry.TableDeleteRange{r}, rk) {
						delete(state, rk)
						if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
							es.cleared = true
							expected[rk] = es
						}
					}
				}
			}
			for _, rk := range slices.SortedFunc(maps.Keys(dels02), compareRecordKey) {
				delete(state, rk)
			}
			for _, rk := range slices.SortedFunc(maps.Keys(puts02), compareRecordKey) {
				state[rk] = puts02[rk]
				if es, ok := expected[rk]; ok && es.lsn == cm.LSN {
					es.evicted = false
					expected[rk] = es
				}
			}
			// A REDRIVE or re-queue putting an event back into active/pending
			// means any prior settlement is superseded once re-settled.
			for _, rk := range slices.SortedFunc(maps.Keys(activePuts), compareRecordKey) {
				if es, ok := expected[rk]; ok && es.lsn < cm.LSN {
					delete(expected, rk)
				}
			}
			for _, rk := range slices.SortedFunc(maps.Keys(pendingPuts), compareRecordKey) {
				if es, ok := expected[rk]; ok && es.lsn < cm.LSN {
					delete(expected, rk)
				}
			}
		}
	}

	// Enforce exact 1-record live presence for every enabled, un-evicted,
	// un-cleared expected terminal settlement.
	for _, rk := range slices.SortedFunc(maps.Keys(expected), compareRecordKey) {
		es := expected[rk]
		if es.evicted || es.cleared {
			continue
		}
		if cfg, ok := cfgs[rk.objID]; ok && (cfg.Dropped || cfg.CompletedMaxAgeMicros == 0) {
			continue
		}
		rec, present := liveRecs[rk]
		if !present {
			in.Findings.AddViolation("EV-12", "object %d event %x settled (%s at LSN %d on %q) is missing from live 0x26 completed_event records", rk.objID, rk.eventID, es.outcome, es.lsn, es.shard)
			continue
		}
		if rec.Outcome != es.outcome {
			in.Findings.AddViolation("EV-12", "object %d event %x live completed_event outcome is %s, want %s", rk.objID, rk.eventID, rec.Outcome, es.outcome)
		}
	}

	in.Findings.RecordScene(SceneCompletedEventRecorded, recordedCount)
	in.Findings.RecordScene(SceneCompletedEventEvictedSize, evictSizeCount)
	in.Findings.RecordScene(SceneCompletedEventEvictedAge, evictAgeCount)
}

func updateObjCfg(cfgs map[ids.ObjectID]ObjectConfig, id ids.ObjectID, d catalog.Descriptor) {
	prev := cfgs[id]
	switch def := d.(type) {
	case *catalog.Consumer:
		cfgs[id] = ObjectConfig{ID: id, Name: prev.Name, TenantType: prev.TenantType, CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(), CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize()}
	case *catalog.Queue:
		cfgs[id] = ObjectConfig{ID: id, Name: prev.Name, TenantType: def.Schema.TenantTypeID(), CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(), CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize()}
	case *catalog.Schedule:
		cfgs[id] = ObjectConfig{ID: id, Name: prev.Name, CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(), CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize()}
	}
}

func sumBytes(state map[recordKey]consumerkey.CompletedRecord, objID ids.ObjectID, known map[recordKey]uint64) uint64 {
	var total uint64
	for _, rk := range slices.SortedFunc(maps.Keys(state), compareRecordKey) {
		if rk.objID != objID {
			continue
		}
		total += known[rk]
	}
	return total
}

func rangeCoversCompleted(ranges []logentry.TableDeleteRange, rk recordKey) bool {
	if len(ranges) == 0 {
		return false
	}
	k, err := consumerkey.CompletedRecordKey(rk.objID, rk.tenant, rk.eventID)
	if err != nil {
		return false
	}
	for _, r := range ranges {
		if bytes.Compare(r.Lower, k) <= 0 && bytes.Compare(k, r.Upper) < 0 {
			return true
		}
	}
	return false
}

func rangeCoversRecord(ranges []logentry.TableDeleteRange, rk recordKey) bool {
	if len(ranges) == 0 {
		return false
	}
	prefix, err := consumerkey.ConsumerStatePrefix(rk.objID, rk.tenant)
	if err != nil {
		return false
	}
	for _, mark := range []byte{consumerMarkInStreamActive, consumerMarkOutOfStreamActive} {
		probe := append(bytes.Clone(prefix), mark)
		probe = append(probe, rk.eventID[:]...)
		for _, r := range ranges {
			if bytes.Compare(r.Lower, probe) <= 0 && bytes.Compare(probe, r.Upper) < 0 {
				return true
			}
		}
	}
	return false
}

func checkCausedBy(in Input) {
	if len(in.Ops) == 0 || (len(in.Markers) == 0 && len(in.CommitOps) == 0) {
		return
	}
	// Resolve commit -> op index; crash-truncated ops (Outcome == Unknown,
	// Ended == -1) are included because InvokeRequestEvent holds pre-send
	// CausalSettlements before RPC dispatch.
	for _, sid := range slices.Sorted(maps.Keys(in.CommitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		for _, cm := range in.CommitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			opIdx, matched := -1, false
			if in.CommitOps != nil {
				opIdx, matched = in.CommitOps[cm.LSN]
			}
			if !matched && len(in.Markers) > 0 {
				opIdx, matched = matchCommitOp(e, in.Markers)
			}
			if !matched || opIdx < 0 || opIdx >= len(in.Ops) {
				continue
			}
			op := in.Ops[opIdx]
			if op.Request == nil {
				continue
			}
			execReq, ok := op.Request.ExecuteTx()
			if !ok {
				continue
			}
			want, werr := expectedCausedBy(execReq.CausalSettlements)
			if werr != nil {
				in.Findings.AddViolation("EV-11", "op %d has invalid pre-send causal settlement: %v", op.ID, werr)
				continue
			}
			if len(execReq.CausalSettlements) == 0 {
				continue
			}
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.StreamAppend:
					for j, raw := range mut.Events {
						ev, derr := logentry.DecodeStreamEvent(raw)
						if derr != nil {
							in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d failed to decode: %v", sid, cm.LSN, op.ID, mut.Stream, j, derr)
							continue
						}
						if !slices.Equal(ev.CausedBy, want) {
							in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d has _caused_by %x, want %x", sid, cm.LSN, op.ID, mut.Stream, j, ev.CausedBy, want)
						}
					}
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.OutboxPayload.Tag()) {
						continue
					}
					p, derr := outboxkey.DecodeOutboxPayload(mut.Value)
					if derr != nil {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d outbox payload failed to decode: %v", sid, cm.LSN, op.ID, derr)
						continue
					}
					if !slices.Equal(p.CausedBy, want) {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d outbox event %x has _caused_by %x, want %x", sid, cm.LSN, op.ID, p.EventID, p.CausedBy, want)
					}
				}
			}
		}
	}
}

func matchCommitOp(e logentry.Entry, markers map[int64]int) (int, bool) {
	// Callers supply exact marker table puts by matching encoded marker IDs.
	for _, m := range e.Mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.TableRow.Tag()) {
			continue
		}
		if len(put.Key) < 8 {
			continue
		}
		tail := put.Key[len(put.Key)-8:]
		// TableRow integer primary keys flip the sign bit for big-endian sort order.
		raw := uint64(tail[0])<<56 | uint64(tail[1])<<48 | uint64(tail[2])<<40 | uint64(tail[3])<<32 |
			uint64(tail[4])<<24 | uint64(tail[5])<<16 | uint64(tail[6])<<8 | uint64(tail[7])
		mk := int64(raw ^ (1 << 63))
		if opIdx, found := markers[mk]; found {
			return opIdx, true
		}
	}
	return -1, false
}

func expectedCausedBy(settlements []history.CausalSettlement) ([][16]byte, error) {
	seen := make(map[[16]byte]struct{}, len(settlements))
	var out [][16]byte
	for _, s := range settlements {
		switch s.Action {
		case history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm:
		case history.SettleExtend, history.SettleExtendScheduled:
			continue
		default:
			continue
		}
		id, err := parseUUID16(s.EventID)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

func parseUUID16(s string) ([16]byte, error) {
	compact := strings.ReplaceAll(s, "-", "")
	if len(compact) != 32 {
		return [16]byte{}, errors.New("invalid UUID length: " + s)
	}
	b, err := hex.DecodeString(compact)
	if err != nil {
		return [16]byte{}, err
	}
	return [16]byte(b), nil
}

func checkPurgedErasure(
	layers map[ids.ShardID]history.Model,
	purged []PurgedTenantSpec,
	compacted map[ids.ShardID][]byte,
	findings *checkcore.Findings,
) {
	for _, p := range purged {
		for _, sid := range slices.Sorted(maps.Keys(layers)) {
			if sid == shardmap.MetaID {
				continue
			}
			for _, ks := range slices.Sorted(maps.Keys(layers[sid].Tables)) {
				k := []byte(ks)
				if !bytes.HasPrefix(k, keys.CompletedEvent.Tag()) {
					continue
				}
				info, ok := checkcore.DecodeCompletedKey(k)
				if ok && info.Tenant == p.Tenant {
					findings.AddViolation("SE-8", "purged tenant %q still has live completed_event key %x on shard %q after purge LSN %d", p.TenantID, k, sid, p.PurgeLSN)
				}
			}
		}
		if p.TenantID == "" {
			continue
		}
		if blob, ok := compacted[p.ShardID]; ok && bytes.Contains(blob, []byte(p.TenantID)) {
			findings.AddViolation("SE-8", "compacted storage on shard %q still contains raw bytes of purged tenant %q after purge LSN %d", p.ShardID, p.TenantID, p.PurgeLSN)
		}
	}
}

var completedFixedColumns = []string{
	"_event_id",
	"_seq",
	"_completed_at",
	"_outcome",
	"_deliver_count",
	"_defer_count",
	"_redrive_count",
	"_last_error",
}

func valueText(v history.Value) (string, bool) {
	switch {
	case v.String != nil:
		return *v.String, true
	case v.UUID != nil:
		return *v.UUID, true
	default:
		return "", false
	}
}

func checkCompletedReads(
	reads []CompletedReadCheck,
	liveRecs map[recordKey]consumerkey.CompletedRecord,
	purged []PurgedTenantSpec,
	findings *checkcore.Findings,
) {
	purgedSet := make(map[keyspace.Tenant]bool, len(purged))
	for _, p := range purged {
		purgedSet[p.Tenant] = true
	}
	for _, r := range reads {
		if r.Op.Outcome == history.Fail && r.Op.Reason == "PERMISSION_DENIED" {
			// Unmodelled completed_events() reads never credit verified denials.
			if r.Modelled && r.Allows {
				findings.AddViolation("AU-1", "authorized completed_events() read operation %d was denied with PERMISSION_DENIED", r.Op.ID)
			}
			continue
		}
		if r.Op.Outcome != history.OK || r.Op.Response == nil {
			continue
		}
		if r.Modelled && !r.Allows {
			findings.AddViolation("TN-3", "unauthorized completed_events() read operation %d succeeded", r.Op.ID)
		}
		if r.Op.Request != nil && r.Op.Request.HasJWT() {
			if bt, bound := r.Auth.Credential.BoundTenant.Get(); bound && r.CrossTenant {
				findings.AddViolation("TN-3", "tenant-bound JWT %q ran CROSS TENANT completed_events() in operation %d", bt.ID, r.Op.ID)
			}
		}
		if len(r.Op.Response.Results) == 0 {
			continue
		}
		sr := r.Op.Response.Results[0]
		colIdx := make(map[string]int, len(sr.Columns))
		for i, c := range sr.Columns {
			colIdx[c.Name] = i
		}
		if len(sr.Columns) == len(completedFixedColumns) || len(sr.Columns) == len(completedFixedColumns)+1 {
			for i, want := range completedFixedColumns {
				if sr.Columns[i].Name != want {
					findings.AddViolation("EV-12", "completed_events() operation %d column %d is %q, want %q", r.Op.ID, i, sr.Columns[i].Name, want)
				}
			}
		}
		outIdx, hasOut := colIdx["_outcome"]
		idIdx, hasID := colIdx["_event_id"]
		for rowNum, row := range sr.Rows {
			if hasOut && outIdx < len(row) {
				if s, ok := valueText(row[outIdx]); ok {
					switch s {
					case "ACK", "TERM", "MAX_DELIVER", "MAX_DEFER":
					default:
						findings.AddViolation("EV-12", "completed_events() operation %d row %d has invalid _outcome %q", r.Op.ID, rowNum, s)
					}
				}
			}
			if hasID && idIdx < len(row) {
				if idStr, ok := valueText(row[idIdx]); ok {
					evID, err := parseUUID16(idStr)
					if err != nil {
						findings.AddViolation("EV-12", "completed_events() operation %d row %d has invalid _event_id %q", r.Op.ID, rowNum, idStr)
						continue
					}
					rk := recordKey{objID: r.ObjectID, tenant: r.Tenant, eventID: evID}
					if purgedSet[r.Tenant] {
						findings.AddViolation("SE-8", "completed_events() operation %d returned purged tenant event %x", r.Op.ID, evID)
					}
					if !r.CrossTenant && r.ObjectID != 0 && len(liveRecs) > 0 {
						if _, ok := liveRecs[rk]; !ok {
							// Check if the event belongs to a foreign tenant.
							for _, other := range slices.SortedFunc(maps.Keys(liveRecs), compareRecordKey) {
								if other.objID == r.ObjectID && other.eventID == evID && other.tenant != r.Tenant {
									findings.AddViolation("TN-1", "completed_events() operation %d leaked foreign tenant event %x", r.Op.ID, evID)
									break
								}
							}
						}
					}
				}
			}
		}
		findings.RecordScene(SceneCompletedEventsReadOK, 1)
	}
}

func compareRecordKey(a, b recordKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	if a.tenant != b.tenant {
		return compareTenant(a.tenant, b.tenant)
	}
	return bytes.Compare(a.eventID[:], b.eventID[:])
}

func compareTenantKey(a, b tenantKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	return compareTenant(a.tenant, b.tenant)
}

func compareBucketKey(a, b bucketKey) int {
	if a.objID != b.objID {
		if a.objID < b.objID {
			return -1
		}
		return 1
	}
	if a.bucket < b.bucket {
		return -1
	}
	if a.bucket > b.bucket {
		return 1
	}
	return 0
}

func compareTenant(a, b keyspace.Tenant) int {
	if a.TypeID() != b.TypeID() {
		if a.TypeID() < b.TypeID() {
			return -1
		}
		return 1
	}
	ai, _ := a.ID()
	bi, _ := b.ID()
	return strings.Compare(ai, bi)
}
