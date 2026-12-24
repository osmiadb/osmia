package adjudicator

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
)

type evictBucketEntry struct {
	oldestAt ids.EpochMicros
	bucketID uint16
}

type evictTimeEntry struct {
	completedAt ids.EpochMicros
	eventID     [16]byte
	timeKey     []byte
}

type evictRecordEntry struct {
	eventID [16]byte
	raw     []byte
}

type evictTenant struct {
	tenant       keyspace.Tenant
	bucketID     uint16
	part         string
	hasCounts    bool
	counts       consumerkey.CompletedCounts
	remCounts    consumerkey.CompletedCounts
	countsKey    []byte
	oldest       ids.EpochMicros
	tnComplete   bool
	timeComplete bool
	timeBaseLen  int
	timeEntries  []evictTimeEntry
	// records holds 0x02 raw values seen during bucket scanning in sorted
	// eventID order.
	records      []evictRecordEntry
	evictedCount int
}

func (et *evictTenant) cachedRecord(eventID [16]byte) ([]byte, bool) {
	i, found := slices.BinarySearchFunc(et.records, eventID, func(e evictRecordEntry, id [16]byte) int {
		return bytes.Compare(e.eventID[:], id[:])
	})
	if !found {
		return nil, false
	}
	return et.records[i].raw, true
}

type evictCursor struct {
	tenant *evictTenant
	idx    int
}

func (ec *evictCursor) entry() evictTimeEntry { return ec.tenant.timeEntries[ec.idx] }

type evictPick struct {
	tenant  *evictTenant
	recKey  []byte
	timeKey []byte
	cause   completedEvictCause
}

type evictBucketState struct {
	bucketID uint16
	oldAt    ids.EpochMicros
	tenants  []*evictTenant
}

type evictBucketSet struct {
	buckets    []evictBucketState
	allTenants []*evictTenant
}

type evictTenantSet struct {
	allBuckets []evictBucketEntry
	buckets    []evictBucketState
	allTenants []*evictTenant
}

func countBoundOf(n uint64) int {
	return int(min(n, uint64(maxCompletedBucketScan)))
}

// evictBatch gathers and deletes up to limit oldest 0x26 completed_event
// records in a constant number of batched preload rounds (0x10 bucket ages ->
// bucket spans & 0x01 counts -> 0x03 windows -> 0x02 records) using a single
// sorted Stage.OverlayView snapshot, then writes each modified 0x01, 0x10/0x11,
// and 0x00 key once.
func (cc *consumerCompleted) evictBatch(c *runConsumer, sCounts *consumerkey.CompletedCounts, limit int, mode evictMode, only opt.Val[evictSingleTenant]) kvstage.Step[int] {
	if sCounts.Count == 0 {
		return kvstage.Ready(0)
	}
	var (
		drainAll   bool
		cutoff     ids.EpochMicros
		hasCutoff  bool
		maxSize    uint64
		hasMaxSize bool
	)
	if mode == evictModeExpire && c.def.CompletedMaxAgeMicros == 0 {
		drainAll = true
	} else {
		maxSize, hasMaxSize = c.def.CompletedMaxSizeBytes, true
		if mode == evictModeExpire {
			maxAge := c.def.CompletedMaxAgeMicros
			if cc.core.now >= ids.EpochMicros(math.MinInt64).Add(maxAge) {
				cutoff, hasCutoff = cc.core.now.Sub(maxAge), true
			}
		}
	}
	sizeOver := hasMaxSize && sCounts.SizeBytes > maxSize
	needWork := drainAll || sizeOver
	if !needWork && hasCutoff {
		oldest, ok := sCounts.OldestCompletedAt.Get()
		if !ok {
			return kvstage.Fault[int](fmt.Errorf("consumer %d has %d completed_event records and no oldest timestamp", c.id, sCounts.Count))
		}
		if oldest <= cutoff {
			needWork = true
		}
	}
	if !needWork {
		if mode == evictModeExpire && c.def.CompletedMaxAgeMicros > 0 {
			if oldest, ok := sCounts.OldestCompletedAt.Get(); ok && oldest <= ids.EpochMicros(math.MaxInt64).Sub(c.def.CompletedMaxAgeMicros) {
				cc.core.leave(DeadlineCompletedAge, oldest.Add(c.def.CompletedMaxAgeMicros))
			}
		}
		return kvstage.Ready(0)
	}
	if limit <= 0 {
		cc.core.setMore(true)
		if mode == evictModeSizeOnly {
			cc.core.leave(DeadlineCompletedAge, cc.core.now)
		}
		return kvstage.Ready(0)
	}
	ov := cc.core.kv.OverlayView()
	ts, ab, ok := cc.gatherEvictTenants(c, sCounts, ov, limit, drainAll || sizeOver, cutoff, hasCutoff, only).Unwrap()
	if !ok {
		return ab.Into[int]()
	}
	allBuckets, buckets, allTenants := ts.allBuckets, ts.buckets, ts.allTenants
	slices.SortFunc(allTenants, func(a, b *evictTenant) int {
		if d := cmp.Compare(a.oldest, b.oldest); d != 0 {
			return d
		}
		if d := cmp.Compare(a.bucketID, b.bucketID); d != 0 {
			return d
		}
		return cmp.Compare(a.part, b.part)
	})
	var candidates []*evictTenant
	for _, t := range allTenants {
		if len(candidates) == limit {
			break
		}
		if !drainAll && !sizeOver && hasCutoff && t.oldest > cutoff {
			break
		}
		candidates = append(candidates, t)
	}
	if _, ab, ok := cc.loadCandidateTimeWindows(c, ov, candidates, limit).Unwrap(); !ok {
		return ab.Into[int]()
	}
	h := heapx.New(func(a, b *evictCursor) bool {
		ae, be := a.entry(), b.entry()
		if ae.completedAt != be.completedAt {
			return ae.completedAt < be.completedAt
		}
		if a.tenant.bucketID != b.tenant.bucketID {
			return a.tenant.bucketID < b.tenant.bucketID
		}
		if a.tenant.part != b.tenant.part {
			return a.tenant.part < b.tenant.part
		}
		return bytes.Compare(ae.eventID[:], be.eventID[:]) < 0
	})
	for _, t := range candidates {
		if len(t.timeEntries) == 0 {
			return kvstage.Fault[int](fmt.Errorf("consumer %d has tenant with %d completed_event records and no 0x03 key", c.id, t.counts.Count))
		}
		if t.timeEntries[0].completedAt != t.oldest {
			return kvstage.Fault[int](fmt.Errorf("consumer %d tenant oldest 0x03 time %d does not match 0x01 oldest time %d", c.id, t.timeEntries[0].completedAt, t.oldest))
		}
		h.Push(&evictCursor{tenant: t})
	}
	remCount, remBytes := sCounts.Count, sCounts.SizeBytes
	evicted := 0
	hitLimit := false
	missingRecs := false
	var (
		picked         []evictPick
		growTime       []*evictTenant
		touchedTenants = map[string]*evictTenant{}
		touchedBuckets = map[uint16]bool{}
		g              kvstage.PreloadGather
	)
pickLoop:
	for h.Len() > 0 {
		top, _ := h.Peek()
		te := top.entry()
		var cause completedEvictCause
		switch {
		case drainAll:
			cause = completedEvictAge
		case hasCutoff && te.completedAt <= cutoff:
			cause = completedEvictAge
		case hasMaxSize && remBytes > maxSize:
			cause = completedEvictSize
		default:
			break pickLoop
		}
		if evicted == limit {
			hitLimit = true
			break
		}
		cur, _ := h.Pop()
		recKey, err := consumerkey.CompletedRecordKey(c.id, cur.tenant.tenant, te.eventID)
		if err != nil {
			return kvstage.Fault[int](err)
		}
		var (
			recRaw  []byte
			haveRec bool
		)
		if raw, ok := cur.tenant.cachedRecord(te.eventID); ok {
			recRaw, haveRec = raw, true
		} else {
			recValOpt, ab, ok := kvstage.Gather(&g, cc.core.kv.Lookup(recKey))
			if !ok {
				if ab.IsFault() {
					return ab.Into[int]()
				}
				missingRecs = true
			} else {
				var found bool
				recRaw, found = recValOpt.Get()
				if !found {
					return kvstage.Fault[int](fmt.Errorf("consumer %d has 0x03 index entry with no 0x02 record", c.id))
				}
				haveRec = true
			}
		}
		if haveRec {
			recBytes, err := consumerkey.CompletedRecordBytes(recKey, recRaw)
			if err != nil {
				return kvstage.Fault[int](err)
			}
			if cur.tenant.remCounts.SizeBytes < recBytes || remCount == 0 || remBytes < recBytes {
				return kvstage.Fault[int](fmt.Errorf("consumer %d evicts completed_event record of %d bytes, and its counts do not hold it", c.id, recBytes))
			}
			cur.tenant.remCounts.Count--
			cur.tenant.remCounts.SizeBytes -= recBytes
			remCount--
			remBytes -= recBytes
		}
		picked = append(picked, evictPick{tenant: cur.tenant, recKey: recKey, timeKey: te.timeKey, cause: cause})
		cur.tenant.evictedCount++
		evicted++
		touchedTenants[cur.tenant.part] = cur.tenant
		touchedBuckets[cur.tenant.bucketID] = true
		cur.idx++
		if cur.idx < len(cur.tenant.timeEntries) {
			h.Push(cur)
		} else if !cur.tenant.timeComplete && uint64(cur.tenant.evictedCount) < cur.tenant.counts.Count {
			growTime = append(growTime, cur.tenant)
		}
	}
	if missingRecs || len(growTime) > 0 {
		for _, t := range growTime {
			span, err := consumerkey.CompletedByTimeSpan(c.id, t.tenant)
			if err != nil {
				return kvstage.Fault[int](err)
			}
			nextWant := max(kvstage.DefaultWindow, 2*t.timeBaseLen, t.evictedCount+1)
			cc.core.kv.WantLoose(span, nextWant)
			kvstage.Gather(&g, kvstage.Missing[struct{}]())
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[int]()
		}
		return kvstage.Missing[int]()
	}
	for _, p := range picked {
		cc.core.kv.DelConflict(p.recKey)
		cc.core.kv.DelConflict(p.timeKey)
		if p.cause == completedEvictSize {
			c.completedEvictedSize++
		} else {
			c.completedEvictedAge++
		}
	}
	for _, part := range slices.Sorted(maps.Keys(touchedTenants)) {
		t := touchedTenants[part]
		if t.remCounts.Count == 0 {
			t.remCounts.OldestCompletedAt = opt.None[ids.EpochMicros]()
		} else {
			if t.evictedCount >= len(t.timeEntries) {
				return kvstage.Fault[int](fmt.Errorf("consumer %d has non-empty completed_event counts and no 0x03 key", c.id))
			}
			t.remCounts.OldestCompletedAt = opt.Some(t.timeEntries[t.evictedCount].completedAt)
		}
		if err := cc.writeCounts(t.countsKey, t.remCounts); err != nil {
			return kvstage.Fault[int](err)
		}
	}
	updatedBucketOldest := map[uint16]opt.Val[ids.EpochMicros]{}
	for _, bs := range buckets {
		if !touchedBuckets[bs.bucketID] {
			continue
		}
		var newBucketOldest opt.Val[ids.EpochMicros]
		for _, t := range bs.tenants {
			if tOld, ok := t.remCounts.OldestCompletedAt.Get(); ok {
				if prev, has := newBucketOldest.Get(); !has || tOld < prev {
					newBucketOldest = opt.Some(tOld)
				}
			}
		}
		if err := cc.writeBucketAge(c.id, bs.bucketID, opt.Some(bs.oldAt), newBucketOldest); err != nil {
			return kvstage.Fault[int](err)
		}
		updatedBucketOldest[bs.bucketID] = newBucketOldest
	}
	var newShardOldest opt.Val[ids.EpochMicros]
	if remCount > 0 {
		for _, be := range allBuckets {
			cand := opt.Some(be.oldestAt)
			if touchedBuckets[be.bucketID] {
				cand = updatedBucketOldest[be.bucketID]
			}
			if at, ok := cand.Get(); ok {
				if prev, has := newShardOldest.Get(); !has || at < prev {
					newShardOldest = opt.Some(at)
				}
			}
		}
		if !newShardOldest.IsSome() {
			return kvstage.Fault[int](fmt.Errorf("consumer %d has %d completed_event records on the shard and no 0x10 bucket age entry", c.id, remCount))
		}
	}
	*sCounts = consumerkey.CompletedCounts{
		Count:             remCount,
		SizeBytes:         remBytes,
		OldestCompletedAt: newShardOldest,
	}
	if err := cc.writeCounts(consumerkey.CompletedShardCountsKey(c.id), *sCounts); err != nil {
		return kvstage.Fault[int](err)
	}
	moreRemains := hitLimit
	if !moreRemains && remCount > 0 {
		switch {
		case drainAll:
			moreRemains = true
		case hasMaxSize && remBytes > maxSize:
			moreRemains = true
		case hasCutoff:
			if oldest, ok := newShardOldest.Get(); ok && oldest <= cutoff {
				moreRemains = true
			}
		}
	}
	if moreRemains {
		cc.core.setMore(true)
		if mode == evictModeSizeOnly {
			cc.core.leave(DeadlineCompletedAge, cc.core.now)
		}
	} else if remCount > 0 && mode == evictModeExpire && c.def.CompletedMaxAgeMicros > 0 {
		if oldest, ok := newShardOldest.Get(); ok && oldest <= ids.EpochMicros(math.MaxInt64).Sub(c.def.CompletedMaxAgeMicros) {
			cc.core.leave(DeadlineCompletedAge, oldest.Add(c.def.CompletedMaxAgeMicros))
		}
	}
	return kvstage.Ready(evicted)
}

func (cc *consumerCompleted) gatherEvictTenants(
	c *runConsumer,
	sCounts *consumerkey.CompletedCounts,
	ov kvstage.OverlayView,
	limit int,
	scanAll bool,
	cutoff ids.EpochMicros,
	hasCutoff bool,
	only opt.Val[evictSingleTenant],
) kvstage.Step[evictTenantSet] {
	if st, hasOnly := only.Get(); hasOnly {
		oldest, okOld := st.counts.OldestCompletedAt.Get()
		if !okOld {
			return kvstage.Fault[evictTenantSet](fmt.Errorf("consumer %d has %d completed_event records and no oldest timestamp", c.id, st.counts.Count))
		}
		partBytes, err := streamkey.EncodeStreamTenantPart(st.tenant)
		if err != nil {
			return kvstage.Fault[evictTenantSet](err)
		}
		b := st.tenant.Bucket()
		et := &evictTenant{
			tenant:    st.tenant,
			bucketID:  b,
			part:      string(partBytes),
			hasCounts: true,
			counts:    st.counts,
			remCounts: st.counts,
			countsKey: st.countsKey,
			oldest:    oldest,
		}
		return kvstage.Ready(evictTenantSet{
			allBuckets: []evictBucketEntry{{oldestAt: oldest, bucketID: b}},
			buckets:    []evictBucketState{{bucketID: b, oldAt: oldest, tenants: []*evictTenant{et}}},
			allTenants: []*evictTenant{et},
		})
	}
	allBuckets, ab, ok := cc.loadEvictAgeEntries(c.id, sCounts.Count, ov, limit, scanAll, cutoff, hasCutoff).Unwrap()
	if !ok {
		return ab.Into[evictTenantSet]()
	}
	var needBuckets []evictBucketEntry
	for _, be := range allBuckets {
		if len(needBuckets) == limit {
			break
		}
		if !scanAll && hasCutoff && be.oldestAt > cutoff {
			break
		}
		needBuckets = append(needBuckets, be)
	}
	if len(needBuckets) == 0 {
		return kvstage.Fault[evictTenantSet](fmt.Errorf("consumer %d has %d completed_event records and no eligible 0x10 bucket entry", c.id, sCounts.Count))
	}
	if c.def.TenantType == ids.NoTenantType {
		if len(needBuckets) != 1 || needBuckets[0].bucketID != 0 {
			return kvstage.Fault[evictTenantSet](fmt.Errorf("consumer %d global object has unexpected 0x10 bucket entries", c.id))
		}
		tn := keyspace.NoTenant()
		countsKey, err := consumerkey.CompletedCountsKey(c.id, tn)
		if err != nil {
			return kvstage.Fault[evictTenantSet](err)
		}
		val, ab, ok := cc.core.kv.Lookup(countsKey).Unwrap()
		if !ok {
			return ab.Into[evictTenantSet]()
		}
		counts, err := decodeCountsOpt(c.id, "tenant", val)
		if err != nil {
			return kvstage.Fault[evictTenantSet](err)
		}
		if counts.Count == 0 {
			return kvstage.Fault[evictTenantSet](fmt.Errorf("consumer %d has 0x10 entry for bucket 0 with no tenant records", c.id))
		}
		oldest, okOld := counts.OldestCompletedAt.Get()
		if !okOld || oldest != needBuckets[0].oldestAt {
			return kvstage.Fault[evictTenantSet](fmt.Errorf("consumer %d bucket 0 0x10 oldest time %d does not match tenant oldest time %d", c.id, needBuckets[0].oldestAt, oldest))
		}
		partBytes, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			return kvstage.Fault[evictTenantSet](err)
		}
		et := &evictTenant{
			tenant:    tn,
			bucketID:  0,
			part:      string(partBytes),
			hasCounts: true,
			counts:    counts,
			remCounts: counts,
			countsKey: countsKey,
			oldest:    oldest,
		}
		return kvstage.Ready(evictTenantSet{
			allBuckets: allBuckets,
			buckets:    []evictBucketState{{bucketID: 0, oldAt: needBuckets[0].oldestAt, tenants: []*evictTenant{et}}},
			allTenants: []*evictTenant{et},
		})
	}
	bs, ab, ok := cc.scanEvictBuckets(c, sCounts.Count, ov, needBuckets, limit, len(allBuckets) == 1).Unwrap()
	if !ok {
		return ab.Into[evictTenantSet]()
	}
	return kvstage.Ready(evictTenantSet{
		allBuckets: allBuckets,
		buckets:    bs.buckets,
		allTenants: bs.allTenants,
	})
}

func (cc *consumerCompleted) loadEvictAgeEntries(
	objectID ids.ObjectID,
	shardCount uint64,
	ov kvstage.OverlayView,
	limit int,
	scanAll bool,
	cutoff ids.EpochMicros,
	hasCutoff bool,
) kvstage.Step[[]evictBucketEntry] {
	ageSpan := consumerkey.CompletedBucketAgeSpan(objectID)
	want := max(kvstage.DefaultWindow, limit+1)
	pos := ageSpan.Start
	var out []evictBucketEntry
	for len(out) < limit+1 && bytes.Compare(pos, ageSpan.End) < 0 {
		sub := keyspace.Span{Start: pos, End: ageSpan.End}
		w := kvcache.NewWindow(sub)
		cc.core.kv.WantLoose(sub, want)
		if _, ab, ok := cc.core.kv.Load(w).Unwrap(); !ok {
			return ab.Into[[]evictBucketEntry]()
		}
		base := w.Base()
		live := ov.Overlay(sub, base, !w.Complete())
		for _, kv := range live {
			_, oldestAt, bucketID, err := consumerkey.DecodeCompletedBucketAgeKey(kv.Key)
			if err != nil {
				return kvstage.Fault[[]evictBucketEntry](err)
			}
			out = append(out, evictBucketEntry{oldestAt: oldestAt, bucketID: bucketID})
			if len(out) == limit+1 || (!scanAll && hasCutoff && oldestAt > cutoff) {
				return kvstage.Ready(out)
			}
		}
		if w.Complete() || len(base) == 0 {
			break
		}
		pos = append(bytes.Clone(base[len(base)-1].Key), 0)
	}
	if len(out) == 0 {
		return kvstage.Fault[[]evictBucketEntry](fmt.Errorf("consumer %d has %d completed_event records on the shard and no 0x10 bucket age entry", objectID, shardCount))
	}
	return kvstage.Ready(out)
}

func (cc *consumerCompleted) scanEvictBuckets(
	c *runConsumer,
	shardCount uint64,
	ov kvstage.OverlayView,
	needBuckets []evictBucketEntry,
	limit int,
	singleBucketShard bool,
) kvstage.Step[evictBucketSet] {
	type bucketCursor struct {
		bucketIdx int
		bucketID  uint16
		pos       []byte
		end       []byte
		want      int
	}
	countBound := countBoundOf(shardCount)
	var initWant int
	if singleBucketShard {
		initWant = min(maxCompletedBucketScanInitial, max(kvstage.DefaultWindow, 3*countBound+1))
	} else {
		perBucket := max(3*limit, min(3*countBound, maxCompletedBucketScanInitial))
		initWant = max(16, min(maxCompletedBucketScanInitial, perBucket/len(needBuckets)+1))
	}
	buckets := make([]evictBucketState, len(needBuckets))
	cursors := make([]bucketCursor, 0, len(needBuckets))
	for i, be := range needBuckets {
		span, err := consumerkey.CompletedEventSpan(c.id, keyspace.BucketsForType(c.def.TenantType, be.bucketID, be.bucketID+1))
		if err != nil {
			return kvstage.Fault[evictBucketSet](err)
		}
		buckets[i] = evictBucketState{bucketID: be.bucketID, oldAt: be.oldestAt}
		cursors = append(cursors, bucketCursor{bucketIdx: i, bucketID: be.bucketID, pos: span.Start, end: span.End, want: initWant})
	}
	tenantByPart := map[string]*evictTenant{}
	var totalSeenCount uint64
	for len(cursors) > 0 {
		var g kvstage.PreloadGather
		ws := make([]*kvcache.Window, len(cursors))
		subs := make([]keyspace.Span, len(cursors))
		for i, cur := range cursors {
			sub := keyspace.Span{Start: cur.pos, End: cur.end}
			w := kvcache.NewWindow(sub)
			ws[i], subs[i] = w, sub
			cc.core.kv.WantLoose(sub, cur.want)
			if _, ab, ok := kvstage.Gather(&g, cc.core.kv.Load(w)); !ok && ab.IsFault() {
				return ab.Into[evictBucketSet]()
			}
		}
		if _, ab, ok := g.Done().Unwrap(); !ok {
			return ab.Into[evictBucketSet]()
		}
		var next []bucketCursor
		for i, cur := range cursors {
			base := ws[i].Base()
			more := !ws[i].Complete()
			live := ov.Overlay(subs[i], base, more)
			var lastBaseKey []byte
			if len(base) > 0 {
				lastBaseKey = base[len(base)-1].Key
			}
			inThisWindow := 0
			for _, kv := range live {
				_, tn, rest, err := consumerkey.DecodeCompletedEventPrefix(kv.Key)
				if err != nil {
					return kvstage.Fault[evictBucketSet](err)
				}
				if len(rest) == 0 {
					return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d completed_event key missing mark byte", c.id))
				}
				partBytes, err := streamkey.EncodeStreamTenantPart(tn)
				if err != nil {
					return kvstage.Fault[evictBucketSet](err)
				}
				part := string(partBytes)
				et := tenantByPart[part]
				if et == nil {
					tnSpan, err := consumerkey.CompletedEventSpan(c.id, tn.Scope())
					if err != nil {
						return kvstage.Fault[evictBucketSet](err)
					}
					et = &evictTenant{
						tenant:     tn,
						bucketID:   cur.bucketID,
						part:       part,
						tnComplete: !more || bytes.Compare(tnSpan.End, lastBaseKey) <= 0,
					}
					tenantByPart[part] = et
					buckets[cur.bucketIdx].tenants = append(buckets[cur.bucketIdx].tenants, et)
					inThisWindow++
				}
				switch rest[0] {
				case 0x01:
					if et.hasCounts {
						return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has duplicate completed_event 0x01 key", c.id))
					}
					tc, err := consumerkey.DecodeCompletedCounts(kv.Value)
					if err != nil {
						return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d completed_event tenant counts: %w", c.id, err))
					}
					et.hasCounts = true
					et.counts = tc
					et.remCounts = tc
					et.countsKey = kv.Key
					if tc.Count > 0 {
						old, okOld := tc.OldestCompletedAt.Get()
						if !okOld {
							return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has tenant with %d completed_event records and no oldest timestamp", c.id, tc.Count))
						}
						et.oldest = old
						if tc.Count > shardCount-totalSeenCount {
							return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d completed_event tenant counts exceed shard count %d", c.id, shardCount))
						}
						totalSeenCount += tc.Count
					}
				case 0x02:
					if len(rest) != 1+16 {
						return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has malformed completed_event 0x02 key", c.id))
					}
					et.records = append(et.records, evictRecordEntry{
						eventID: [16]byte(rest[1:]),
						raw:     kv.Value,
					})
				case 0x03:
					_, _, completedAt, evID, err := consumerkey.DecodeCompletedByTimeKey(kv.Key)
					if err != nil {
						return kvstage.Fault[evictBucketSet](err)
					}
					et.timeEntries = append(et.timeEntries, evictTimeEntry{
						completedAt: completedAt,
						eventID:     evID,
						timeKey:     kv.Key,
					})
				default:
					return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has unexpected completed_event mark %#02x", c.id, rest[0]))
				}
			}
			if !more || len(base) == 0 {
				continue
			}
			_, lastTn, _, err := consumerkey.DecodeCompletedEventPrefix(lastBaseKey)
			if err != nil {
				return kvstage.Fault[evictBucketSet](err)
			}
			lastTnSpan, err := consumerkey.CompletedEventSpan(c.id, lastTn.Scope())
			if err != nil {
				return kvstage.Fault[evictBucketSet](err)
			}
			if bytes.Compare(lastTnSpan.End, cur.end) >= 0 {
				continue
			}
			nextWant := min(maxCompletedBucketScanInitial, max(kvstage.DefaultWindow, 3*limit+1))
			if inThisWindow >= 2 {
				nextWant = min(maxCompletedBucketScan, cur.want*2)
			}
			next = append(next, bucketCursor{bucketIdx: cur.bucketIdx, bucketID: cur.bucketID, pos: lastTnSpan.End, end: cur.end, want: nextWant})
		}
		if totalSeenCount == shardCount {
			break
		}
		cursors = next
	}
	var allTenants []*evictTenant
	for i := range buckets {
		bs := &buckets[i]
		var (
			active    []*evictTenant
			minOldest ids.EpochMicros
			found     bool
		)
		for _, et := range bs.tenants {
			if !et.hasCounts || (et.counts.Count == 0 && (len(et.records) > 0 || len(et.timeEntries) > 0)) {
				return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has a completed_event key for a tenant with count 0", c.id))
			}
			if et.counts.Count == 0 {
				continue
			}
			active = append(active, et)
			allTenants = append(allTenants, et)
			if !found || et.oldest < minOldest {
				found, minOldest = true, et.oldest
			}
		}
		if !found {
			return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d has 0x10 entry for bucket %d with no tenant records", c.id, bs.bucketID))
		}
		if minOldest != bs.oldAt {
			return kvstage.Fault[evictBucketSet](fmt.Errorf("consumer %d bucket %d 0x10 oldest time %d does not match tenant oldest time %d", c.id, bs.bucketID, bs.oldAt, minOldest))
		}
		bs.tenants = active
	}
	return kvstage.Ready(evictBucketSet{buckets: buckets, allTenants: allTenants})
}

func (cc *consumerCompleted) loadCandidateTimeWindows(
	c *runConsumer,
	ov kvstage.OverlayView,
	candidates []*evictTenant,
	limit int,
) kvstage.Step[struct{}] {
	var needTime []*evictTenant
	for _, t := range candidates {
		if t.tnComplete {
			t.timeComplete = true
		} else {
			needTime = append(needTime, t)
		}
	}
	if len(needTime) == 0 {
		return kvstage.Ready(struct{}{})
	}
	perTenant := max(1, (limit+len(needTime)-1)/len(needTime))
	ws := make([]*kvcache.Window, len(needTime))
	spans := make([]keyspace.Span, len(needTime))
	var g kvstage.PreloadGather
	for i, t := range needTime {
		span, err := consumerkey.CompletedByTimeSpan(c.id, t.tenant)
		if err != nil {
			return kvstage.Fault[struct{}](err)
		}
		capN := int(min(t.counts.Count, uint64(math.MaxInt)))
		want := min(capN, max(2, perTenant+1))
		if len(needTime) == 1 {
			want = min(capN, limit+1)
		}
		w := kvcache.NewWindow(span)
		ws[i], spans[i] = w, span
		cc.core.kv.WantLoose(span, want)
		if _, ab, ok := kvstage.Gather(&g, cc.core.kv.Load(w)); !ok && ab.IsFault() {
			return ab.Into[struct{}]()
		}
	}
	if _, ab, ok := g.Done().Unwrap(); !ok {
		return ab.Into[struct{}]()
	}
	var retryG kvstage.PreloadGather
	for i, t := range needTime {
		base := ws[i].Base()
		live := ov.Overlay(spans[i], base, !ws[i].Complete())
		t.timeEntries = t.timeEntries[:0]
		t.timeBaseLen = len(base)
		t.timeComplete = ws[i].Complete()
		for _, kv := range live {
			_, _, completedAt, evID, err := consumerkey.DecodeCompletedByTimeKey(kv.Key)
			if err != nil {
				return kvstage.Fault[struct{}](err)
			}
			t.timeEntries = append(t.timeEntries, evictTimeEntry{
				completedAt: completedAt,
				eventID:     evID,
				timeKey:     kv.Key,
			})
		}
		if len(t.timeEntries) == 0 && !t.timeComplete {
			cc.core.kv.WantLoose(spans[i], max(kvstage.DefaultWindow, 2*t.timeBaseLen))
			kvstage.Gather(&retryG, kvstage.Missing[struct{}]())
		}
	}
	return retryG.Done()
}
