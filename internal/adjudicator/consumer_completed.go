package adjudicator

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// maxCompletedEvictPerExpire bounds the number of 0x26 completed_event
	// records that one ConsumerExpire commit deletes.
	maxCompletedEvictPerExpire = 256
	// maxCompletedSkipPerBucket caps the 0x01 tenant-head skip-scan entries
	// requested per bucket in one preload round.
	maxCompletedSkipPerBucket = 1024
	// maxCompletedSkipPerRound caps the total 0x01 tenant-head skip-scan
	// entries requested across all candidate buckets in one preload round.
	maxCompletedSkipPerRound = 4096
)

// completedEvictCause distinguishes size-limit eviction from age/disabled
// eviction for scene reporting.
type completedEvictCause uint8

const (
	completedEvictSize completedEvictCause = iota + 1
	completedEvictAge
)

type evictMode uint8

const (
	evictModeExpire evictMode = iota + 1
	evictModeSizeOnly
)

type evictSingleTenant struct {
	tenant    keyspace.Tenant
	counts    consumerkey.CompletedCounts
	countsKey []byte
}

// consumerCompleted is the stateless helper that maintains 0x26 completed_event
// records and their tenant-ID-free bucketed age index (0x10/0x11) inside a
// single run's kvstage.Stage.
//
// Invariants:
//   - 0x00 stores the shard-wide Count, 0x02-only SizeBytes, and minimum
//     OldestCompletedAt across all live records of one object.
//   - 0x01 stores per-tenant (or global NoTenant) Count, 0x02-only SizeBytes,
//     and minimum OldestCompletedAt. A tenant has 0x02/0x03 keys iff its 0x01
//     key exists with Count > 0.
//   - 0x10 and 0x11 live under NoTenant and encode only (oldestAt, bucketID)
//     with zero tenant_id bytes. A bucket has entries in 0x10 and 0x11 iff at
//     least one tenant in that bucket has Count > 0.
//   - At most one 0x02 record exists per (objectID, tenant, eventID) across
//     REDRIVE cycles.
//   - Recording never skips under DISK_FULL and never modifies CatalogVersion.
//
//exhaustruct:enforce
type consumerCompleted struct {
	core     *consumerDecider
	diskFull func() bool
}

// completedOutcomeOf maps a DLQ move reason to its CompletedOutcome.
func completedOutcomeOf(reason consumerkey.DeadLetterReason) (consumerkey.CompletedOutcome, error) {
	switch reason {
	case consumerkey.DeadLetterTerm:
		return consumerkey.CompletedOutcomeTerm, nil
	case consumerkey.DeadLetterMaxDeliver:
		return consumerkey.CompletedOutcomeMaxDeliver, nil
	case consumerkey.DeadLetterMaxDefer:
		return consumerkey.CompletedOutcomeMaxDefer, nil
	}
	return 0, fmt.Errorf("completed_event: unknown dead-letter reason %d", reason)
}

type completedPrefetch struct {
	t  *runCTenant
	id [16]byte
}

// wantShardCounts registers the shard-level 0x00 counts key in the current
// run's preload set without interrupting control flow, so expire avoids an
// extra round at the end of expireConsumer when no 0x26 keys exist.
func (cc *consumerCompleted) wantShardCounts(c *runConsumer) {
	cc.core.kv.WantPoint(consumerkey.CompletedShardCountsKey(c.id))
}

// wantAgeIfOverSize checks the shard's 0x00 counts key when already loaded
// and queues the 0x10 bucket age span if the shard already exceeds
// CompletedMaxSizeBytes, overlapping eviction discovery with settlement reads.
func (cc *consumerCompleted) wantAgeIfOverSize(def Consumer, limit int) {
	if def.CompletedMaxAgeMicros == 0 {
		return
	}
	val, _, ok := cc.core.kv.Lookup(consumerkey.CompletedShardCountsKey(def.ID)).Unwrap()
	if !ok {
		return
	}
	sCounts, err := decodeCountsOpt(def.ID, "shard", val)
	if err != nil || sCounts.Count == 0 || sCounts.SizeBytes <= def.CompletedMaxSizeBytes {
		return
	}
	cc.core.kv.WantLoose(consumerkey.CompletedBucketAgeSpan(def.ID), max(kvstage.DefaultWindow, limit+1))
}

// wantRecordKeys registers the 0x26 keys read by record for (tenant, id) in
// the current run's preload set without interrupting control flow.
func (cc *consumerCompleted) wantRecordKeys(c *runConsumer, tenant keyspace.Tenant, id [16]byte) {
	if recKey, err := consumerkey.CompletedRecordKey(c.id, tenant, id); err == nil {
		cc.core.kv.WantPoint(recKey)
	}
	if c.def.CompletedMaxAgeMicros == 0 {
		return
	}
	cc.core.kv.WantPoint(consumerkey.CompletedShardCountsKey(c.id))
	if countsKey, err := consumerkey.CompletedCountsKey(c.id, tenant); err == nil {
		cc.core.kv.WantPoint(countsKey)
	}
	if byIDKey, err := consumerkey.CompletedBucketByIDKey(c.id, tenant.Bucket()); err == nil {
		cc.core.kv.WantPoint(byIDKey)
	}
}

// prefetch queues the 0x26 keys read by record for items into a small constant
// number of preload rounds so batch paths (such as expireDeliveries) decide
// in O(1) rounds even when replacing old records across many tenants.
func (cc *consumerCompleted) prefetch(c *runConsumer, items []completedPrefetch) kvstage.Step[struct{}] {
	if len(items) == 0 {
		return kvstage.Ready(struct{}{})
	}
	var g kvstage.PreloadGather
	var (
		sCounts    consumerkey.CompletedCounts
		haveShard  bool
		seenTenant map[string]bool
		tCountsMap map[string]consumerkey.CompletedCounts
		seenBucket map[uint16]bool
		bOldestMap map[uint16]opt.Val[ids.EpochMicros]
		oldRecs    []opt.Val[[]byte]
	)
	if c.def.CompletedMaxAgeMicros > 0 {
		val, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(consumerkey.CompletedShardCountsKey(c.id)))
		if !ok {
			if ab.IsFault() {
				return ab.Into[struct{}]()
			}
		} else {
			sc, err := decodeCountsOpt(c.id, "shard", val)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			sCounts, haveShard = sc, true
		}
		seenTenant = map[string]bool{}
		tCountsMap = map[string]consumerkey.CompletedCounts{}
		seenBucket = map[uint16]bool{}
		bOldestMap = map[uint16]opt.Val[ids.EpochMicros]{}
		oldRecs = make([]opt.Val[[]byte], len(items))
	}
	for i, it := range items {
		recKey, err := consumerkey.CompletedRecordKey(c.id, it.t.tenant, it.id)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		val, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(recKey))
		if !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
		if c.def.CompletedMaxAgeMicros == 0 {
			continue
		}
		if ok {
			oldRecs[i] = val
		}
		part := string(it.t.part)
		if !seenTenant[part] {
			seenTenant[part] = true
			countsKey, err := consumerkey.CompletedCountsKey(c.id, it.t.tenant)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			tv, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(countsKey))
			if !ok {
				if ab.IsFault() {
					return ab.Into[struct{}]()
				}
			} else {
				tc, err := decodeCountsOpt(c.id, "tenant", tv)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				tCountsMap[part] = tc
			}
		}
		bucketID := it.t.tenant.Bucket()
		if !seenBucket[bucketID] {
			seenBucket[bucketID] = true
			byIDKey, err := consumerkey.CompletedBucketByIDKey(c.id, bucketID)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			bv, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(byIDKey))
			if !ok {
				if ab.IsFault() {
					return ab.Into[struct{}]()
				}
			} else {
				bo, err := decodeBucketOldestOpt(c.id, bucketID, bv)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				bOldestMap[bucketID] = bo
			}
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	if c.def.CompletedMaxAgeMicros == 0 || !haveShard || sCounts.Count == 0 {
		return kvstage.Ready(struct{}{})
	}
	// Round 2: preload 0x03 windows for tenants whose oldest completed record
	// is replaced, plus 0x10 and bucket spans when a bucket/shard oldest time
	// may advance.
	tenantOldHit := map[string]bool{}
	tenantOlderCount := map[string]int{}
	tenantObj := map[string]keyspace.Tenant{}
	bucketNeed := map[uint16]bool{}
	shardNeed := false
	oldSOldest, hadSOldest := sCounts.OldestCompletedAt.Get()
	for i, it := range items {
		raw, hadOld := oldRecs[i].Get()
		if !hadOld {
			continue
		}
		oldRec, err := consumerkey.DecodeCompletedRecord(raw)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		part := string(it.t.part)
		tc := tCountsMap[part]
		if oldTOld, ok := tc.OldestCompletedAt.Get(); ok && cc.core.now > oldRec.CompletedAt {
			tenantOlderCount[part]++
			tenantObj[part] = it.t.tenant
			if oldRec.CompletedAt == oldTOld {
				tenantOldHit[part] = true
			}
		}
		bucketID := it.t.tenant.Bucket()
		if oldBOld, ok := bOldestMap[bucketID].Get(); ok && oldRec.CompletedAt == oldBOld {
			bucketNeed[bucketID] = true
		}
		if hadSOldest && oldRec.CompletedAt == oldSOldest {
			shardNeed = true
		}
	}
	tenantNeed := make(map[string]int, len(tenantOldHit))
	for part := range tenantOldHit {
		tenantNeed[part] = tenantOlderCount[part]
	}
	for _, part := range slices.Sorted(maps.Keys(tenantNeed)) {
		n := tenantNeed[part]
		span, err := consumerkey.CompletedByTimeSpan(c.id, tenantObj[part])
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		want := max(kvstage.DefaultWindow, n+1)
		cc.core.kv.WantLoose(span, want)
		if _, ab, ok := kvstage.Gather(&g, cc.core.kv.Load(kvcache.NewWindow(span))); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	var knownCount uint64
	for _, part := range slices.Sorted(maps.Keys(tCountsMap)) {
		knownCount += tCountsMap[part].Count
	}
	singleTenantShard := len(tCountsMap) == 1 && knownCount == sCounts.Count
	if !singleTenantShard && (len(bucketNeed) > 0 || shardNeed) {
		ageSpan := consumerkey.CompletedBucketAgeSpan(c.id)
		cc.core.kv.WantLoose(ageSpan, max(kvstage.DefaultWindow, len(bucketNeed)+1))
		if _, ab, ok := kvstage.Gather(&g, cc.core.kv.Load(kvcache.NewWindow(ageSpan))); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if !singleTenantShard && c.def.TenantType != ids.NoTenantType && len(bucketNeed) > 0 {
		type bucketCursor struct {
			pos []byte
			end []byte
		}
		cursors := make([]bucketCursor, 0, len(bucketNeed))
		for _, b := range slices.Sorted(maps.Keys(bucketNeed)) {
			span, err := consumerkey.CompletedEventSpan(c.id, keyspace.BucketsForType(c.def.TenantType, b, b+1))
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			cursors = append(cursors, bucketCursor{pos: span.Start, end: span.End})
		}
		// Walk all needing buckets in lockstep alongside tenantNeed and ageSpan
		// so the first bucket step shares the same preload round and colliding
		// tenants finish in parallel.
		firstRound := true
		for len(cursors) > 0 {
			var wg kvstage.PreloadGather
			ws := make([]*kvcache.Window, len(cursors))
			for i, cur := range cursors {
				sub := keyspace.Span{Start: cur.pos, End: cur.end}
				w := kvcache.NewWindow(sub)
				ws[i] = w
				cc.core.kv.WantLoose(sub, 1)
				if firstRound {
					if _, ab, ok := kvstage.Gather(&g, cc.core.kv.Load(w)); !ok && ab.IsFault() {
						return ab.Into[struct{}]()
					}
				} else {
					if _, ab, ok := kvstage.Gather(&wg, cc.core.kv.Load(w)); !ok && ab.IsFault() {
						return ab.Into[struct{}]()
					}
				}
			}
			if firstRound {
				firstRound = false
				if _, ab, ok := g.Done().Unwrap(); !ok {
					return ab.Into[struct{}]()
				}
			} else if _, ab, ok := wg.Done().Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			var next []bucketCursor
			var cg kvstage.PreloadGather
			for i, cur := range cursors {
				base := ws[i].Base()
				if len(base) == 0 {
					continue
				}
				_, tn, _, err := consumerkey.DecodeCompletedEventPrefix(base[0].Key)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				part, err := streamkey.EncodeStreamTenantPart(tn)
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				if !seenTenant[string(part)] {
					countsKey, err := consumerkey.CompletedCountsKey(c.id, tn)
					if err != nil {
						return kvstage.Fault[struct{}](err)
					}
					if _, ab, ok := kvstage.Gather(&cg, cc.core.kv.Lookup(countsKey)); !ok && ab.IsFault() {
						return ab.Into[struct{}]()
					}
				}
				tnSpan, err := consumerkey.CompletedEventSpan(c.id, tn.Scope())
				if err != nil {
					return kvstage.Fault[struct{}](err)
				}
				if bytes.Compare(tnSpan.End, cur.end) < 0 {
					next = append(next, bucketCursor{pos: tnSpan.End, end: cur.end})
				}
			}
			if _, ab, ok := cg.Done().Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
			cursors = next
		}
	}
	return g.Done()
}

// record writes (or replaces across REDRIVE) the 0x26 terminal record for
// eventID of t on c, then enforces completed_max_bytes inline up to
// commitrequest.MaxCompletedEvictPerSettle records. When
// CompletedMaxAgeMicros == 0, it writes no new record and deletes any older
// pre-ALTER record for eventID.
func (cc *consumerCompleted) record(c *runConsumer, t *runCTenant, eventID [16]byte, f consumerkey.ConsumerInflight, outcome consumerkey.CompletedOutcome) kvstage.Step[struct{}] {
	if c.def.TenantType != t.tenant.TypeID() {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d (tenant type %d) records completed_event for tenant type %d", c.id, c.def.TenantType, t.tenant.TypeID()))
	}
	if defectOn(defectCompletedSkipsUnderDiskFull) && cc.diskFull != nil && cc.diskFull() {
		return kvstage.Ready(struct{}{})
	}
	recKey, err := consumerkey.CompletedRecordKey(c.id, t.tenant, eventID)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if c.def.CompletedMaxAgeMicros == 0 {
		oldRecVal, ab, ok := cc.core.kv.Lookup(recKey).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		if !oldRecVal.IsSome() {
			return kvstage.Ready(struct{}{})
		}
	}
	countsKey, err := consumerkey.CompletedCountsKey(c.id, t.tenant)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	shardCountsKey := consumerkey.CompletedShardCountsKey(c.id)
	bucketID := t.tenant.Bucket()
	bucketByIDKey, err := consumerkey.CompletedBucketByIDKey(c.id, bucketID)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var g kvstage.PreloadGather
	oldRecVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(recKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	tCountsVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(countsKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	sCountsVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(shardCountsKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	bOldestVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(bucketByIDKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	oldRecRaw, hadOld := oldRecVal.Get()
	if c.def.CompletedMaxAgeMicros == 0 && !hadOld {
		return kvstage.Ready(struct{}{})
	}
	tCounts, err := decodeCountsOpt(c.id, "tenant", tCountsVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	sCounts, err := decodeCountsOpt(c.id, "shard", sCountsVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	bOldest, err := decodeBucketOldestOpt(c.id, bucketID, bOldestVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var oldRec consumerkey.CompletedRecord
	var oldBytes uint64
	var oldByTimeKey []byte
	oldTOldest, hadTOldest := tCounts.OldestCompletedAt.Get()
	oldSOldest, hadSOldest := sCounts.OldestCompletedAt.Get()
	oldBOldest, hadBOldest := bOldest.Get()
	if hadOld {
		oldRec, err = consumerkey.DecodeCompletedRecord(oldRecRaw)
		if err != nil {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d: %w", c.id, err))
		}
		oldBytes, err = consumerkey.CompletedRecordBytes(recKey, oldRecRaw)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		oldByTimeKey, err = consumerkey.CompletedByTimeKey(c.id, t.tenant, oldRec.CompletedAt, eventID)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if tCounts.Count == 0 || tCounts.SizeBytes < oldBytes || sCounts.Count == 0 || sCounts.SizeBytes < oldBytes {
			return kvstage.Fault[struct{}](fmt.Errorf("consumer %d replaces completed_event record of %d bytes, and its counts do not hold it", c.id, oldBytes))
		}
		tCounts.Count--
		tCounts.SizeBytes -= oldBytes
		sCounts.Count--
		sCounts.SizeBytes -= oldBytes
	}
	if c.def.CompletedMaxAgeMicros == 0 {
		cc.core.kv.DelConflict(recKey)
		cc.core.kv.DelConflict(oldByTimeKey)
		if tCounts.Count == 0 {
			tCounts.OldestCompletedAt = opt.None[ids.EpochMicros]()
		} else if !hadTOldest || oldRec.CompletedAt == oldTOldest {
			nextOldest, ab, ok := cc.earliestTenantTime(c.id, t.tenant, kvstage.DefaultWindow).Unwrap()
			if !ok {
				return ab.Into[struct{}]()
			}
			tCounts.OldestCompletedAt = opt.Some(nextOldest)
		}
		if err := cc.writeCounts(countsKey, tCounts); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		if hadBOldest && oldRec.CompletedAt == oldBOldest {
			newTOldest, hasNewT := tCounts.OldestCompletedAt.Get()
			if !hasNewT || newTOldest > oldBOldest {
				if _, ab, ok := cc.refreshBucket(c, bucketID, bOldest).Unwrap(); !ok {
					return ab.Into[struct{}]()
				}
			}
		}
		if sCounts.Count == 0 {
			sCounts.OldestCompletedAt = opt.None[ids.EpochMicros]()
		} else if !hadSOldest || oldRec.CompletedAt == oldSOldest {
			if _, ab, ok := cc.refreshShardOldest(c.id, &sCounts, kvstage.DefaultWindow).Unwrap(); !ok {
				return ab.Into[struct{}]()
			}
		}
		if err := cc.writeCounts(shardCountsKey, sCounts); err != nil {
			return kvstage.Fault[struct{}](err)
		}
		return kvstage.Ready(struct{}{})
	}
	now := cc.core.now
	rec := consumerkey.CompletedRecord{
		Seq:          f.Event.Seq,
		CompletedAt:  now,
		Outcome:      outcome,
		DeliverCount: f.DeliverCount,
		DeferCount:   f.DeferCount,
		RedriveCount: f.RedriveCount,
		LastError:    f.LastError,
	}
	recVal, err := consumerkey.EncodeCompletedRecord(rec)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	recBytes, err := consumerkey.CompletedRecordBytes(recKey, recVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if defectOn(defectCompletedWrongSizeBytes) {
		recBytes++
	}
	newByTimeKey, err := consumerkey.CompletedByTimeKey(c.id, t.tenant, now, eventID)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if hadOld && !bytes.Equal(oldByTimeKey, newByTimeKey) {
		cc.core.kv.DelConflict(oldByTimeKey)
	}
	cc.core.kv.PutConflict(recKey, recVal, false)
	cc.core.kv.PutConflict(newByTimeKey, []byte{}, false)
	tCounts.Count++
	tCounts.SizeBytes += recBytes
	sCounts.Count++
	sCounts.SizeBytes += recBytes
	switch {
	case hadOld && hadTOldest && oldRec.CompletedAt == oldTOldest && now > oldRec.CompletedAt:
		nextOldest, ab, ok := cc.earliestTenantTime(c.id, t.tenant, kvstage.DefaultWindow).Unwrap()
		if !ok {
			return ab.Into[struct{}]()
		}
		tCounts.OldestCompletedAt = opt.Some(nextOldest)
	case tCounts.Count == 1 || !hadTOldest || now < oldTOldest:
		tCounts.OldestCompletedAt = opt.Some(now)
	}
	if err := cc.writeCounts(countsKey, tCounts); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	newTOldest, _ := tCounts.OldestCompletedAt.Get()
	switch {
	case !hadBOldest || newTOldest < oldBOldest:
		if err := cc.writeBucketAge(c.id, bucketID, bOldest, opt.Some(newTOldest)); err != nil {
			return kvstage.Fault[struct{}](err)
		}
	case hadOld && oldRec.CompletedAt == oldBOldest && newTOldest > oldBOldest:
		if tCounts.Count == sCounts.Count {
			if err := cc.writeBucketAge(c.id, bucketID, bOldest, opt.Some(newTOldest)); err != nil {
				return kvstage.Fault[struct{}](err)
			}
		} else if _, ab, ok := cc.refreshBucket(c, bucketID, bOldest).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	switch {
	case sCounts.Count == 1 || !hadSOldest || now < oldSOldest:
		sCounts.OldestCompletedAt = opt.Some(now)
	case hadOld && oldRec.CompletedAt == oldSOldest:
		if tCounts.Count == sCounts.Count {
			sCounts.OldestCompletedAt = opt.Some(newTOldest)
		} else if _, ab, ok := cc.refreshShardOldest(c.id, &sCounts, kvstage.DefaultWindow).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if err := cc.writeCounts(shardCountsKey, sCounts); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	c.completedRecorded++
	if sCounts.SizeBytes > c.def.CompletedMaxSizeBytes {
		only := opt.None[evictSingleTenant]()
		if tCounts.Count == sCounts.Count {
			only = opt.Some(evictSingleTenant{tenant: t.tenant, counts: tCounts, countsKey: countsKey})
		}
		if _, ab, ok := cc.enforceSize(c, &sCounts, commitrequest.MaxCompletedEvictPerSettle, only).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if oldest, ok := sCounts.OldestCompletedAt.Get(); ok && c.def.CompletedMaxAgeMicros > 0 && oldest <= ids.EpochMicros(math.MaxInt64).Sub(c.def.CompletedMaxAgeMicros) {
		cc.core.leave(DeadlineCompletedAge, oldest.Add(c.def.CompletedMaxAgeMicros))
	}
	return kvstage.Ready(struct{}{})
}

// expire drains disabled (completed_max_age == 0), age-expired, and
// excess-size 0x26 completed_event records for c, deleting at most limit
// records per call and setting More=true when additional work remains.
func (cc *consumerCompleted) expire(c *runConsumer, limit int) kvstage.Step[struct{}] {
	shardCountsKey := consumerkey.CompletedShardCountsKey(c.id)
	sCountsVal, ab, ok := cc.core.kv.Lookup(shardCountsKey).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	sCounts, err := decodeCountsOpt(c.id, "shard", sCountsVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	if sCounts.Count == 0 {
		return kvstage.Ready(struct{}{})
	}
	if _, ab, ok := cc.evictBatch(c, &sCounts, limit, evictModeExpire, opt.None[evictSingleTenant]()).Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	return kvstage.Ready(struct{}{})
}

// enforceSize deletes oldest 0x26 records until sCounts.SizeBytes <=
// CompletedMaxSizeBytes or sCounts.Count == 0, deleting at most limit records.
// When excess bytes remain after hitting limit, it sets More=true and leaves a
// due deadline at now so consumerupkeep wakes ConsumerExpire immediately.
func (cc *consumerCompleted) enforceSize(c *runConsumer, sCounts *consumerkey.CompletedCounts, limit int, only opt.Val[evictSingleTenant]) kvstage.Step[int] {
	return cc.evictBatch(c, sCounts, limit, evictModeSizeOnly, only)
}

// clearTenant erases every 0x26 key belonging to tn for c (via ClearRange on
// CompletedEventSpan) and keeps shard-level 0x00 and bucket-level 0x10/0x11
// metadata consistent. For a global object, ClearRange on NoTenant's
// CompletedEventSpan removes 0x00, 0x01..0x03, 0x10, and 0x11 together.
func (cc *consumerCompleted) clearTenant(c *runConsumer, tn keyspace.Tenant) kvstage.Step[struct{}] {
	if !tn.HasTenant() {
		if c.def.TenantType != ids.NoTenantType {
			return kvstage.Ready(struct{}{})
		}
		span, err := consumerkey.CompletedEventSpan(c.id, tn.Scope())
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		cc.core.kv.ClearRange(span)
		return kvstage.Ready(struct{}{})
	}
	span, err := consumerkey.CompletedEventSpan(c.id, tn.Scope())
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	countsKey, err := consumerkey.CompletedCountsKey(c.id, tn)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	shardCountsKey := consumerkey.CompletedShardCountsKey(c.id)
	bucketID := tn.Bucket()
	bucketByIDKey, err := consumerkey.CompletedBucketByIDKey(c.id, bucketID)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	var g kvstage.PreloadGather
	tCountsVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(countsKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	sCountsVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(shardCountsKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	bOldestVal, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(bucketByIDKey))
	if !ok && ab.IsFault() {
		return ab.Into[struct{}]()
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	tCounts, err := decodeCountsOpt(c.id, "tenant", tCountsVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	sCounts, err := decodeCountsOpt(c.id, "shard", sCountsVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	bOldest, err := decodeBucketOldestOpt(c.id, bucketID, bOldestVal)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	cc.core.kv.ClearRange(span)
	if tCounts.Count == 0 {
		return kvstage.Ready(struct{}{})
	}
	if sCounts.Count < tCounts.Count || sCounts.SizeBytes < tCounts.SizeBytes {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d clears %d completed_event records (%d bytes), exceeding shard counts (%d records, %d bytes)", c.id, tCounts.Count, tCounts.SizeBytes, sCounts.Count, sCounts.SizeBytes))
	}
	tOldest, _ := tCounts.OldestCompletedAt.Get()
	sOldest, hadSOldest := sCounts.OldestCompletedAt.Get()
	sCounts.Count -= tCounts.Count
	sCounts.SizeBytes -= tCounts.SizeBytes
	if bOldestAt, ok := bOldest.Get(); ok && tOldest <= bOldestAt {
		if _, ab, ok := cc.refreshBucket(c, bucketID, bOldest).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if sCounts.Count == 0 {
		sCounts.OldestCompletedAt = opt.None[ids.EpochMicros]()
	} else if !hadSOldest || tOldest <= sOldest {
		if _, ab, ok := cc.refreshShardOldest(c.id, &sCounts, kvstage.DefaultWindow).Unwrap(); !ok {
			return ab.Into[struct{}]()
		}
	}
	if err := cc.writeCounts(shardCountsKey, sCounts); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

type bucketOldestInfo struct {
	found      bool
	bestOldest ids.EpochMicros
}

// bucketOldestTenant scans the tenants of c in bucketID by jumping across each
// tenant's CompletedEventSpan after reading its 0x01 key. For global objects
// only bucket 0 is checked via NoTenant.
func (cc *consumerCompleted) bucketOldestTenant(c *runConsumer, bucketID uint16) kvstage.Step[bucketOldestInfo] {
	var info bucketOldestInfo
	if c.def.TenantType == ids.NoTenantType {
		if bucketID != 0 {
			return kvstage.Ready(info)
		}
		countsKey, err := consumerkey.CompletedCountsKey(c.id, keyspace.NoTenant())
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		val, ab, ok := cc.core.kv.Lookup(countsKey).Unwrap()
		if !ok {
			return ab.Into[bucketOldestInfo]()
		}
		counts, err := decodeCountsOpt(c.id, "tenant", val)
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		if counts.Count > 0 {
			oldest, _ := counts.OldestCompletedAt.Get()
			info = bucketOldestInfo{found: true, bestOldest: oldest}
		}
		return kvstage.Ready(info)
	}
	bucketSpan, err := consumerkey.CompletedEventSpan(c.id, keyspace.BucketsForType(c.def.TenantType, bucketID, bucketID+1))
	if err != nil {
		return kvstage.Fault[bucketOldestInfo](err)
	}
	pos := bucketSpan.Start
	for bytes.Compare(pos, bucketSpan.End) < 0 {
		sub := keyspace.Span{Start: pos, End: bucketSpan.End}
		w := kvcache.NewWindow(sub)
		cc.core.kv.WantLoose(sub, 1)
		if _, ab, ok := cc.core.kv.Load(w).Unwrap(); !ok {
			return ab.Into[bucketOldestInfo]()
		}
		base := w.Base()
		live := cc.core.kv.Overlay(sub, base, !w.Complete())
		var sample []byte
		switch {
		case len(live) > 0:
			sample = live[0].Key
		case w.Complete() || len(base) == 0:
			return kvstage.Ready(info)
		default:
			sample = base[0].Key
		}
		_, tn, _, err := consumerkey.DecodeCompletedEventPrefix(sample)
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		countsKey, err := consumerkey.CompletedCountsKey(c.id, tn)
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		val, ab, ok := cc.core.kv.Lookup(countsKey).Unwrap()
		if !ok {
			return ab.Into[bucketOldestInfo]()
		}
		counts, err := decodeCountsOpt(c.id, "tenant", val)
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		if len(live) > 0 && counts.Count == 0 {
			return kvstage.Fault[bucketOldestInfo](fmt.Errorf("consumer %d has a completed_event key for a tenant with count 0", c.id))
		}
		if counts.Count > 0 {
			oldest, _ := counts.OldestCompletedAt.Get()
			if !info.found || oldest < info.bestOldest {
				info.found, info.bestOldest = true, oldest
			}
		}
		tnSpan, err := consumerkey.CompletedEventSpan(c.id, tn.Scope())
		if err != nil {
			return kvstage.Fault[bucketOldestInfo](err)
		}
		pos = tnSpan.End
	}
	return kvstage.Ready(info)
}

func (cc *consumerCompleted) refreshBucket(c *runConsumer, bucketID uint16, oldAt opt.Val[ids.EpochMicros]) kvstage.Step[struct{}] {
	info, ab, ok := cc.bucketOldestTenant(c, bucketID).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	nextAt := opt.None[ids.EpochMicros]()
	if info.found {
		nextAt = opt.Some(info.bestOldest)
	}
	if err := cc.writeBucketAge(c.id, bucketID, oldAt, nextAt); err != nil {
		return kvstage.Fault[struct{}](err)
	}
	return kvstage.Ready(struct{}{})
}

func (cc *consumerCompleted) refreshShardOldest(objectID ids.ObjectID, sCounts *consumerkey.CompletedCounts, hint int) kvstage.Step[struct{}] {
	if sCounts.Count == 0 {
		sCounts.OldestCompletedAt = opt.None[ids.EpochMicros]()
		return kvstage.Ready(struct{}{})
	}
	ageOpt, ab, ok := cc.firstLive(consumerkey.CompletedBucketAgeSpan(objectID), hint).Unwrap()
	if !ok {
		return ab.Into[struct{}]()
	}
	ageKV, found := ageOpt.Get()
	if !found {
		return kvstage.Fault[struct{}](fmt.Errorf("consumer %d has %d completed_event records on the shard and no 0x10 bucket age entry", objectID, sCounts.Count))
	}
	_, oldestAt, _, err := consumerkey.DecodeCompletedBucketAgeKey(ageKV.Key)
	if err != nil {
		return kvstage.Fault[struct{}](err)
	}
	sCounts.OldestCompletedAt = opt.Some(oldestAt)
	return kvstage.Ready(struct{}{})
}

func (cc *consumerCompleted) earliestTenantTime(objectID ids.ObjectID, tn keyspace.Tenant, hint int) kvstage.Step[ids.EpochMicros] {
	span, err := consumerkey.CompletedByTimeSpan(objectID, tn)
	if err != nil {
		return kvstage.Fault[ids.EpochMicros](err)
	}
	firstOpt, ab, ok := cc.firstLive(span, hint).Unwrap()
	if !ok {
		return ab.Into[ids.EpochMicros]()
	}
	kv, found := firstOpt.Get()
	if !found {
		return kvstage.Fault[ids.EpochMicros](fmt.Errorf("consumer %d has non-empty completed_event counts and no 0x03 key", objectID))
	}
	_, _, at, _, err := consumerkey.DecodeCompletedByTimeKey(kv.Key)
	if err != nil {
		return kvstage.Fault[ids.EpochMicros](err)
	}
	return kvstage.Ready(at)
}

func (cc *consumerCompleted) firstLive(span keyspace.Span, hint int) kvstage.Step[opt.Val[commitrequest.KeyValue]] {
	pos := span.Start
	for bytes.Compare(pos, span.End) < 0 {
		sub := keyspace.Span{Start: pos, End: span.End}
		w := kvcache.NewWindow(sub)
		cc.core.kv.WantLoose(sub, hint)
		if _, ab, ok := cc.core.kv.Load(w).Unwrap(); !ok {
			return ab.Into[opt.Val[commitrequest.KeyValue]]()
		}
		base := w.Base()
		live := cc.core.kv.Overlay(sub, base, !w.Complete())
		if len(live) > 0 {
			return kvstage.Ready(opt.Some(live[0]))
		}
		if w.Complete() || len(base) == 0 {
			return kvstage.Ready(opt.None[commitrequest.KeyValue]())
		}
		pos = append(bytes.Clone(base[len(base)-1].Key), 0)
	}
	return kvstage.Ready(opt.None[commitrequest.KeyValue]())
}

func (cc *consumerCompleted) writeCounts(key []byte, c consumerkey.CompletedCounts) error {
	if c.Count == 0 {
		cc.core.kv.DelConflict(key)
		return nil
	}
	val, err := consumerkey.EncodeCompletedCounts(c)
	if err != nil {
		return err
	}
	cc.core.kv.PutConflict(key, val, false)
	return nil
}

func (cc *consumerCompleted) writeBucketAge(objectID ids.ObjectID, bucketID uint16, oldAt, newAt opt.Val[ids.EpochMicros]) error {
	if oldAt == newAt {
		return nil
	}
	if old, ok := oldAt.Get(); ok {
		oldKey, err := consumerkey.CompletedBucketAgeKey(objectID, old, bucketID)
		if err != nil {
			return err
		}
		cc.core.kv.DelConflict(oldKey)
	}
	byIDKey, err := consumerkey.CompletedBucketByIDKey(objectID, bucketID)
	if err != nil {
		return err
	}
	next, ok := newAt.Get()
	if !ok {
		cc.core.kv.DelConflict(byIDKey)
		return nil
	}
	newKey, err := consumerkey.CompletedBucketAgeKey(objectID, next, bucketID)
	if err != nil {
		return err
	}
	cc.core.kv.PutConflict(newKey, []byte{}, false)
	cc.core.kv.PutConflict(byIDKey, consumerkey.EncodeCompletedBucketOldestAt(next), false)
	return nil
}

func decodeCountsOpt(objectID ids.ObjectID, scope string, v opt.Val[[]byte]) (consumerkey.CompletedCounts, error) {
	raw, ok := v.Get()
	if !ok {
		return consumerkey.CompletedCounts{}, nil
	}
	c, err := consumerkey.DecodeCompletedCounts(raw)
	if err != nil {
		return consumerkey.CompletedCounts{}, fmt.Errorf("consumer %d completed_event %s counts: %w", objectID, scope, err)
	}
	return c, nil
}

func decodeBucketOldestOpt(objectID ids.ObjectID, bucketID uint16, v opt.Val[[]byte]) (opt.Val[ids.EpochMicros], error) {
	raw, ok := v.Get()
	if !ok {
		return opt.None[ids.EpochMicros](), nil
	}
	at, err := consumerkey.DecodeCompletedBucketOldestAt(raw)
	if err != nil {
		return opt.None[ids.EpochMicros](), fmt.Errorf("consumer %d completed_event bucket %d oldest time: %w", objectID, bucketID, err)
	}
	return opt.Some(at), nil
}
