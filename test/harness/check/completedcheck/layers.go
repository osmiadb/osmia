package completedcheck

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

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

func checkLayers(
	sm shardmap.Map,
	layers map[ids.ShardID]history.Model,
	initialCfgs map[ids.ObjectID]ObjectConfig,
	finalCfgs map[shardObjKey]ObjectConfig,
	sizeExempt map[shardObjKey]bool,
	findings *checkcore.Findings,
) map[recordKey]consumerkey.CompletedRecord {
	liveRecs := map[recordKey]consumerkey.CompletedRecord{}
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
			so := shardObjKey{sid: sid, objID: objID}
			cfg, hasCfg := finalCfgs[so]
			if !hasCfg {
				cfg, hasCfg = initialCfgs[objID]
			}
			if hasCfg && !cfg.Dropped && cfg.CompletedMaxAgeMicros > 0 && cfg.CompletedMaxSizeBytes > 0 {
				if ws.bytes > cfg.CompletedMaxSizeBytes && !sizeExempt[so] {
					findings.AddViolation("EV-9", "shard %q object %d live completed_event bytes %d exceed completed_max_bytes %d", sid, objID, ws.bytes, cfg.CompletedMaxSizeBytes)
				}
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
	return liveRecs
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
