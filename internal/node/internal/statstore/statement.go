package statstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type pairKey struct {
	hasTag      bool
	tag         ids.Tag
	fingerprint ids.StatementFingerprint
}

type bucketKey struct {
	period      ids.StatsPeriodStart
	other       bool
	hasTag      bool
	tag         ids.Tag
	fingerprint ids.StatementFingerprint
	grpcCode    uint32
	hasReason   bool
	reason      string
}

func (k bucketKey) toKeyspace() keyspace.StatementStatsKey {
	var row keyspace.StatementStatsRow
	if k.other {
		row = keyspace.StatementStatsOther{}
	} else {
		var tag opt.Val[ids.Tag]
		if k.hasTag {
			tag = opt.Some(k.tag)
		}
		row = keyspace.StatementStatsShape{Tag: tag, Fingerprint: k.fingerprint}
	}
	var reason opt.Val[string]
	if k.grpcCode != 0 && k.hasReason && k.reason != "" {
		reason = opt.Some(k.reason)
	}
	return keyspace.StatementStatsKey{
		PeriodStart: k.period,
		Row:         row,
		GRPCCode:    k.grpcCode,
		Reason:      reason,
	}
}

func (k bucketKey) pair() pairKey {
	return pairKey{hasTag: k.hasTag, tag: k.tag, fingerprint: k.fingerprint}
}

func (k bucketKey) otherKey() bucketKey {
	return bucketKey{
		period:    k.period,
		other:     true,
		grpcCode:  k.grpcCode,
		hasReason: k.hasReason,
		reason:    k.reason,
	}
}

type deltaItem struct {
	key    bucketKey
	rawKey []byte
	val    keyspace.StatementStatsValue
}

type inFlightFlush struct {
	id     uint64
	deltas map[bucketKey]keyspace.StatementStatsValue
	puts   map[string][]byte
}

type retiredFlush struct {
	appliedLSN logentry.LSN
	deltas     map[bucketKey]keyspace.StatementStatsValue
}

type readerPin struct {
	id       uint64
	floorLSN logentry.LSN
}

type shardState struct {
	cfg      ShardConfig
	clk      clock.Clock
	diskFull func() bool

	mu             sync.Mutex
	leading        bool
	nextFlushID    uint64
	nextPinID      uint64
	pending        map[bucketKey]keyspace.StatementStatsValue
	pendingBytes   int64
	swapped        []deltaItem
	inFlight       *inFlightFlush
	retired        []retiredFlush
	readers        []readerPin
	knownPairs     map[ids.StatsPeriodStart]map[pairKey]struct{}
	persistedPairs map[ids.StatsPeriodStart]map[pairKey]struct{}
	periodBytes    map[ids.StatsPeriodStart]int64
	persistedBytes int64
	hasMinVisible  bool
	minVisible     ids.StatsPeriodStart
	loaded         bool
	needEvict      bool
}

func newShardState(cfg ShardConfig, clk clock.Clock, diskFull func() bool) *shardState {
	return &shardState{
		cfg:            cfg,
		clk:            clk,
		diskFull:       diskFull,
		pending:        make(map[bucketKey]keyspace.StatementStatsValue),
		knownPairs:     make(map[ids.StatsPeriodStart]map[pairKey]struct{}),
		persistedPairs: make(map[ids.StatsPeriodStart]map[pairKey]struct{}),
		periodBytes:    make(map[ids.StatsPeriodStart]int64),
	}
}

func (s *shardState) now() time.Time {
	if s.cfg.LeaderTime != nil {
		if t := s.cfg.LeaderTime(); !t.IsZero() {
			return t
		}
	}
	return s.clk.Now()
}

func (s *shardState) onBecameLeader() {
	s.mu.Lock()
	s.leading = true
	s.mu.Unlock()
}

func (s *shardState) onSteppedDown() {
	s.mu.Lock()
	s.leading = false
	clear(s.pending)
	s.pendingBytes = 0
	s.swapped = nil
	s.inFlight = nil
	clear(s.knownPairs)
	clear(s.persistedPairs)
	clear(s.periodBytes)
	s.persistedBytes = 0
	s.hasMinVisible = false
	s.minVisible = 0
	s.loaded = false
	s.needEvict = false
	s.mu.Unlock()
}

func (s *shardState) isLeading() bool {
	s.mu.Lock()
	ok := s.leading
	s.mu.Unlock()
	return ok
}

func (s *shardState) hasInFlight() bool {
	s.mu.Lock()
	ok := s.inFlight != nil
	s.mu.Unlock()
	return ok
}

func (s *shardState) RecordStatement(sample queryprocessor.StatementSample) {
	isDiskFull := s.diskFull()
	curTime := s.now()
	curPeriod := ids.StatsPeriodStartOf(ids.EpochMicrosOf(curTime))
	period := sample.PeriodStart
	if !period.IsAligned() {
		period = ids.StatsPeriodStartOf(period.EpochMicros())
	}

	bk := bucketKey{
		period:      period,
		fingerprint: sample.Fingerprint,
		grpcCode:    sample.GRPCCode,
	}
	if tg, ok := sample.Tag.Get(); ok {
		bk.hasTag = true
		bk.tag = tg
	}
	if sample.GRPCCode != 0 {
		if rs, ok := sample.Reason.Get(); ok && rs != "" {
			bk.hasReason = true
			bk.reason = rs
		}
	}
	val := keyspace.StatementStatsValue{
		StatementTruncated:   sample.StatementTruncated,
		ExecutionCount:       1,
		TotalTimeUs:          sample.DurationUs,
		MaxTimeUs:            sample.DurationUs,
		MaxTimeTraceID:       sample.TraceID,
		TotalMatchedCount:    sample.MatchedCount,
		TotalChangedCount:    sample.ChangedCount,
		RowErrorCount:        sample.RowErrorCount,
		MaxValueBytes:        sample.MaxValueBytes,
		MaxMemoryBytes:       sample.MaxMemoryBytes,
		MaxScanBytes:         sample.MaxScanBytes,
		MaxPageOrderKeyBytes: sample.MaxPageOrderKeyBytes,
		MaxWriteBytes:        sample.MaxWriteBytes,
		MaxReadRecordBytes:   sample.MaxReadRecordBytes,
	}
	if sample.Statement != "" {
		val.Statement = opt.Some(sample.Statement)
	}

	var overflow bool
	s.mu.Lock()
	if !s.leading {
		s.mu.Unlock()
		return
	}
	if isDiskFull {
		s.discardFinishedLocked(curPeriod)
		if period < curPeriod {
			s.mu.Unlock()
			return
		}
	}
	if s.hasMinVisible && period < s.minVisible {
		s.mu.Unlock()
		return
	}
	set := s.knownPairs[period]
	if set == nil {
		set = make(map[pairKey]struct{})
		s.knownPairs[period] = set
	}
	pk := bk.pair()
	if _, known := set[pk]; !known {
		if len(set) >= MaxPairsPerPeriod {
			bk = bk.otherKey()
			val.Statement = opt.None[string]()
			val.StatementTruncated = false
			overflow = true
		} else {
			set[pk] = struct{}{}
		}
	}
	s.addPendingLocked(bk, val)
	s.pruneKnownPairsLocked(curPeriod)
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.StatementStatsOverflowOther)
	}
}

func (s *shardState) addPendingLocked(bk bucketKey, delta keyspace.StatementStatsValue) {
	if prev, ok := s.pending[bk]; ok {
		merged := sysview.MergeStatementStatsValue(prev, delta)
		s.pendingBytes += approxValBytes(merged) - approxValBytes(prev)
		s.pending[bk] = merged
		return
	}
	s.pending[bk] = delta
	s.pendingBytes += approxKeyBytes(bk) + approxValBytes(delta)
}

func approxKeyBytes(bk bucketKey) int64 {
	n := int64(16)
	if bk.hasTag {
		n += int64(len(bk.tag.String()))
	}
	if !bk.other {
		n += ids.StatementFingerprintSize
	}
	if bk.hasReason {
		n += int64(len(bk.reason))
	}
	return n
}

func approxValBytes(v keyspace.StatementStatsValue) int64 {
	n := int64(1 + 12*8 + len(v.MaxTimeTraceID))
	if st, ok := v.Statement.Get(); ok {
		n += int64(len(st))
	}
	return n
}

func (s *shardState) discardFinishedLocked(curPeriod ids.StatsPeriodStart) {
	for bk, v := range s.pending {
		if bk.period < curPeriod {
			s.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(s.pending, bk)
		}
	}
	if s.pendingBytes < 0 {
		s.pendingBytes = 0
	}
	if len(s.swapped) > 0 {
		s.swapped = slices.DeleteFunc(s.swapped, func(it deltaItem) bool {
			return it.key.period < curPeriod
		})
	}
	for p := range s.knownPairs {
		if p < curPeriod {
			delete(s.knownPairs, p)
		}
	}
}

func (s *shardState) discardBeforeLocked(minVis ids.StatsPeriodStart) {
	for bk, v := range s.pending {
		if bk.period < minVis {
			s.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(s.pending, bk)
		}
	}
	if s.pendingBytes < 0 {
		s.pendingBytes = 0
	}
	if len(s.swapped) > 0 {
		s.swapped = slices.DeleteFunc(s.swapped, func(it deltaItem) bool {
			return it.key.period < minVis
		})
	}
	for p := range s.knownPairs {
		if p < minVis {
			delete(s.knownPairs, p)
		}
	}
	for p := range s.persistedPairs {
		if p < minVis {
			delete(s.persistedPairs, p)
		}
	}
}

func (s *shardState) pruneKnownPairsLocked(curPeriod ids.StatsPeriodStart) {
	cutoff := curPeriod - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	if len(s.knownPairs) <= 2 {
		return
	}
	var active map[ids.StatsPeriodStart]bool
	for p := range s.knownPairs {
		if p >= cutoff {
			continue
		}
		if active == nil {
			active = make(map[ids.StatsPeriodStart]bool)
			for bk := range s.pending {
				active[bk.period] = true
			}
			for _, it := range s.swapped {
				active[it.key.period] = true
			}
			if s.inFlight != nil {
				for bk := range s.inFlight.deltas {
					active[bk.period] = true
				}
			}
		}
		if !active[p] {
			delete(s.knownPairs, p)
		}
	}
}

func (s *shardState) preApplyEntry(lsn logentry.LSN, muts []logentry.Mutation) {
	applied, err := s.cfg.AppliedLSN()
	if err != nil {
		applied = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if f := s.inFlight; f != nil && matchesFlushMutations(f.puts, muts) {
		s.retired = append(s.retired, retiredFlush{
			appliedLSN: lsn,
			deltas:     f.deltas,
		})
		s.inFlight = nil
	}
	s.pruneRetiredLocked(applied)
}

func matchesFlushMutations(puts map[string][]byte, muts []logentry.Mutation) bool {
	if len(puts) == 0 || len(muts) != len(puts) {
		return false
	}
	var seen map[string]struct{}
	for _, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			return false
		}
		k := string(put.Key)
		want, ok := puts[k]
		if !ok || !bytes.Equal(put.Value, want) {
			return false
		}
		if seen == nil {
			seen = make(map[string]struct{}, len(muts))
		}
		if _, dup := seen[k]; dup {
			return false
		}
		seen[k] = struct{}{}
	}
	return len(seen) == len(puts)
}

func (s *shardState) pruneRetiredLocked(applied logentry.LSN) {
	if len(s.retired) == 0 {
		return
	}
	minFloor := applied
	for _, pin := range s.readers {
		if pin.floorLSN < minFloor {
			minFloor = pin.floorLSN
		}
	}
	s.retired = slices.DeleteFunc(s.retired, func(r retiredFlush) bool {
		return r.appliedLSN <= minFloor
	})
}

func (s *shardState) metricsSnapshot() (metrics.StatementStats, bool) {
	curPeriod := ids.StatsPeriodStartOf(ids.EpochMicrosOf(s.now()))
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.leading {
		return metrics.StatementStats{}, false
	}
	var pairs uint64
	if set := s.knownPairs[curPeriod]; set != nil {
		pairs = min(uint64(len(set)), MaxPairsPerPeriod)
	}
	total := s.persistedBytes + s.pendingBytes
	for _, it := range s.swapped {
		total += int64(len(it.rawKey)) + approxValBytes(it.val)
	}
	return metrics.StatementStats{
		ShardID:     s.cfg.ID,
		PeriodPairs: pairs,
		Bytes:       uint64(max(0, total)),
	}, true
}

func (s *shardState) flushStep(ctx context.Context) (background.Next, error) {
	now := s.clk.Now()
	nextTick := background.Next{At: now.Add(FlushInterval)}
	if !s.isLeading() {
		return nextTick, nil
	}
	curPeriod := ids.StatsPeriodStartOf(ids.EpochMicrosOf(s.now()))
	if s.diskFull() {
		s.mu.Lock()
		s.discardFinishedLocked(curPeriod)
		s.mu.Unlock()
		return nextTick, nil
	}
	s.mu.Lock()
	hasWork := len(s.swapped) > 0 || len(s.pending) > 0 || s.needEvict
	if !hasWork {
		s.mu.Unlock()
		return nextTick, nil
	}
	if len(s.swapped) == 0 && len(s.pending) > 0 {
		items := make([]deltaItem, 0, len(s.pending))
		for bk, val := range s.pending {
			enc, err := keyspace.EncodeStatementStatsKey(bk.toKeyspace())
			if err != nil {
				s.mu.Unlock()
				return nextTick, err
			}
			items = append(items, deltaItem{key: bk, rawKey: enc, val: val})
		}
		clear(s.pending)
		s.pendingBytes = 0
		slices.SortFunc(items, func(a, b deltaItem) int {
			return bytes.Compare(a.rawKey, b.rawKey)
		})
		s.swapped = items
	}
	doFlush := len(s.swapped) > 0
	s.mu.Unlock()

	if doFlush {
		return s.flushOneChunk(ctx, curPeriod, nextTick)
	}
	return s.evictStep(ctx, curPeriod, nextTick)
}

func (s *shardState) flushOneChunk(ctx context.Context, curPeriod ids.StatsPeriodStart, nextTick background.Next) (background.Next, error) {
	view, err := s.cfg.OpenView()
	if err != nil {
		return nextTick, err
	}
	if err := s.ensureLoadedFromView(view, curPeriod); err != nil {
		return nextTick, errors.Join(err, view.Close())
	}
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, err := view.Get(minVisKey)
	if err != nil {
		return nextTick, errors.Join(err, view.Close())
	}
	var minVis ids.StatsPeriodStart
	if hasMinVis {
		minVis, err = keyspace.DecodeStatsPeriodValue(minVisRaw)
		if err != nil {
			return nextTick, errors.Join(err, view.Close())
		}
	}

	s.mu.Lock()
	s.minVisible = minVis
	s.hasMinVisible = hasMinVis
	takeN := min(len(s.swapped), FlushMaxKeys)
	batch := slices.Clone(s.swapped[:takeN])
	s.swapped = slices.Delete(slices.Clone(s.swapped), 0, takeN)
	s.mu.Unlock()

	mergedDeltas := make(map[bucketKey]keyspace.StatementStatsValue, len(batch))
	rawKeys := make(map[bucketKey][]byte, len(batch))
	persistedCache := make(map[string][]byte, len(batch))
	putByKey := make(map[string][]byte, len(batch))
	deltaBytes := make(map[ids.StatsPeriodStart]int64)
	addedPairs := make(map[ids.StatsPeriodStart][]pairKey)
	var overflowed bool

	s.mu.Lock()
	persistedPairsSnap := make(map[ids.StatsPeriodStart]map[pairKey]struct{}, 2)
	for _, it := range batch {
		if _, ok := persistedPairsSnap[it.key.period]; !ok {
			persistedPairsSnap[it.key.period] = maps.Clone(s.persistedPairs[it.key.period])
		}
	}
	s.mu.Unlock()

	var chunkBytes int
	var excess []deltaItem
	for i, it := range batch {
		if hasMinVis && it.key.period < minVis {
			continue
		}
		targetKey := it.key
		targetRaw := it.rawKey
		targetVal := it.val

		oldRaw, cached := persistedCache[string(targetRaw)]
		var hasOld bool
		if cached {
			hasOld = oldRaw != nil
		} else {
			v, found, gerr := view.Get(targetRaw)
			if gerr != nil {
				err = errors.Join(gerr, view.Close())
				s.restoreChunk(batch[i:], mergedDeltas, curPeriod)
				return nextTick, err
			}
			if found {
				oldRaw = bytes.Clone(v)
				hasOld = true
			}
			persistedCache[string(targetRaw)] = oldRaw
		}

		var newPair pairKey
		var hasNewPair bool
		var pset map[pairKey]struct{}
		if !targetKey.other && !hasOld {
			pset = persistedPairsSnap[targetKey.period]
			if pset == nil {
				pset = make(map[pairKey]struct{})
				persistedPairsSnap[targetKey.period] = pset
			}
			pk := targetKey.pair()
			if _, ok := pset[pk]; !ok {
				if len(pset) >= MaxPairsPerPeriod {
					targetKey = targetKey.otherKey()
					var eerr error
					targetRaw, eerr = keyspace.EncodeStatementStatsKey(targetKey.toKeyspace())
					if eerr != nil {
						err = errors.Join(eerr, view.Close())
						s.restoreChunk(batch[i:], mergedDeltas, curPeriod)
						return nextTick, err
					}
					targetVal.Statement = opt.None[string]()
					targetVal.StatementTruncated = false
					overflowed = true
					if prevRaw, ok2 := persistedCache[string(targetRaw)]; ok2 {
						oldRaw = prevRaw
						hasOld = prevRaw != nil
					} else {
						v, found, gerr := view.Get(targetRaw)
						if gerr != nil {
							err = errors.Join(gerr, view.Close())
							s.restoreChunk(batch[i:], mergedDeltas, curPeriod)
							return nextTick, err
						}
						if found {
							oldRaw = bytes.Clone(v)
							hasOld = true
						} else {
							oldRaw = nil
							hasOld = false
						}
						persistedCache[string(targetRaw)] = oldRaw
					}
				} else {
					newPair = pk
					hasNewPair = true
				}
			}
		}

		var base keyspace.StatementStatsValue
		if hasOld {
			base, err = keyspace.DecodeStatementStatsValue(oldRaw)
			if err != nil {
				err = errors.Join(err, view.Close())
				s.restoreChunk(batch[i:], mergedDeltas, curPeriod)
				return nextTick, err
			}
		}
		curDelta := sysview.MergeStatementStatsValue(mergedDeltas[targetKey], targetVal)
		mergedVal := sysview.MergeStatementStatsValue(base, curDelta)
		encVal, eerr := keyspace.EncodeStatementStatsValue(mergedVal)
		if eerr != nil {
			err = errors.Join(eerr, view.Close())
			s.restoreChunk(batch[i:], mergedDeltas, curPeriod)
			return nextTick, err
		}
		kStr := string(targetRaw)
		oldPutLen := 0
		if prevPut, exists := putByKey[kStr]; exists {
			oldPutLen = len(targetRaw) + len(prevPut)
		}
		entryBytes := len(targetRaw) + len(encVal)
		if len(putByKey) > 0 && chunkBytes-oldPutLen+entryBytes > FlushMaxBytes {
			excess = batch[i:]
			break
		}
		if hasNewPair {
			pset[newPair] = struct{}{}
			addedPairs[targetKey.period] = append(addedPairs[targetKey.period], newPair)
		}
		chunkBytes = chunkBytes - oldPutLen + entryBytes
		mergedDeltas[targetKey] = curDelta
		rawKeys[targetKey] = targetRaw
		putByKey[kStr] = encVal
	}
	if cerr := view.Close(); cerr != nil {
		s.restoreChunk(excess, mergedDeltas, curPeriod)
		return nextTick, cerr
	}
	if overflowed && testport.Enabled {
		testport.Scene(testport.StatementStatsOverflowOther)
	}
	if len(excess) > 0 {
		s.mu.Lock()
		s.swapped = append(slices.Clone(excess), s.swapped...)
		s.mu.Unlock()
	}
	if len(putByKey) == 0 {
		return s.nextAfterFlush(curPeriod, nextTick), nil
	}

	sortedKeys := make([]bucketKey, 0, len(mergedDeltas))
	for bk := range mergedDeltas {
		sortedKeys = append(sortedKeys, bk)
	}
	slices.SortFunc(sortedKeys, func(a, b bucketKey) int {
		return bytes.Compare(rawKeys[a], rawKeys[b])
	})
	reads := make([]commitrequest.Range, 0, len(sortedKeys)+1)
	reads = append(reads, commitrequest.Point(minVisKey))
	writes := make([]commitrequest.Range, 0, len(sortedKeys))
	muts := make([]logentry.Mutation, 0, len(sortedKeys))
	for _, bk := range sortedKeys {
		raw := rawKeys[bk]
		encVal := putByKey[string(raw)]
		oldLen := int64(0)
		if prev := persistedCache[string(raw)]; prev != nil {
			oldLen = int64(len(raw) + len(prev))
		}
		deltaBytes[bk.period] += int64(len(raw)+len(encVal)) - oldLen
		reads = append(reads, commitrequest.Point(raw))
		writes = append(writes, commitrequest.Point(raw))
		muts = append(muts, logentry.TablePut{Key: raw, Value: encVal})
	}

	s.mu.Lock()
	if !s.leading {
		s.mu.Unlock()
		return nextTick, nil
	}
	s.nextFlushID++
	flushID := s.nextFlushID
	s.inFlight = &inFlightFlush{
		id:     flushID,
		deltas: mergedDeltas,
		puts:   putByKey,
	}
	s.mu.Unlock()

	var aborted bool
	_, err = (shardcommit.Committer{
		Leading: s.cfg.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           snapLSN,
				Reads:              reads,
				Writes:             writes,
				Mutations:          muts,
				BaseCatalogVersion: ids.CatalogVersion(catVer),
				DiskFullPolicy:     commitrequest.DiskFullRejectClient,
			}, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			return s.waitApplied(ctx, ans.LSN)
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: s.cfg.BeforeCommit,
	}).CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted: func(commitrequest.Answer) error {
			aborted = true
			return nil
		},
		OnBuildAgain: func(context.Context, commitrequest.Answer) error {
			aborted = true
			return nil
		},
	})
	if aborted || err != nil {
		s.handleFlushFailure(flushID, curPeriod, err)
		if err != nil {
			if ctx.Err() != nil {
				return nextTick, ctx.Err()
			}
			// Non-leading or disk-full refusal retries on next tick.
			return nextTick, nil
		}
		if s.diskFull() {
			return nextTick, nil
		}
		return background.Next{More: true}, nil
	}

	s.mu.Lock()
	if !s.leading {
		s.mu.Unlock()
		return nextTick, nil
	}
	for p, d := range deltaBytes {
		s.periodBytes[p] += d
		s.persistedBytes += d
	}
	for p, pks := range addedPairs {
		set := s.persistedPairs[p]
		if set == nil {
			set = make(map[pairKey]struct{}, len(pks))
			s.persistedPairs[p] = set
		}
		for _, pk := range pks {
			set[pk] = struct{}{}
		}
	}
	if s.hasEvictableLocked(curPeriod) {
		s.needEvict = true
	}
	s.mu.Unlock()
	if testport.Enabled {
		testport.Scene(testport.StatementStatsFlushed)
	}
	return s.nextAfterFlush(curPeriod, nextTick), nil
}

func (s *shardState) restoreChunk(excess []deltaItem, merged map[bucketKey]keyspace.StatementStatsValue, curPeriod ids.StatsPeriodStart) {
	isDiskFull := s.diskFull()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.leading {
		return
	}
	if len(excess) > 0 {
		s.swapped = append(slices.Clone(excess), s.swapped...)
	}
	for bk, val := range merged {
		if isDiskFull && bk.period < curPeriod {
			continue
		}
		if s.hasMinVisible && bk.period < s.minVisible {
			continue
		}
		if cur, ok := s.pending[bk]; ok {
			combined := sysview.MergeStatementStatsValue(val, cur)
			s.pendingBytes += approxValBytes(combined) - approxValBytes(cur)
			s.pending[bk] = combined
		} else {
			s.pending[bk] = val
			s.pendingBytes += approxKeyBytes(bk) + approxValBytes(val)
		}
	}
}

func (s *shardState) handleFlushFailure(flushID uint64, curPeriod ids.StatsPeriodStart, _ error) {
	isDiskFull := s.diskFull()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight == nil || s.inFlight.id != flushID {
		return
	}
	deltas := s.inFlight.deltas
	s.inFlight = nil
	if !s.leading {
		return
	}
	if isDiskFull {
		s.discardFinishedLocked(curPeriod)
	}
	for bk, val := range deltas {
		if isDiskFull && bk.period < curPeriod {
			continue
		}
		if s.hasMinVisible && bk.period < s.minVisible {
			continue
		}
		if cur, ok := s.pending[bk]; ok {
			combined := sysview.MergeStatementStatsValue(val, cur)
			s.pendingBytes += approxValBytes(combined) - approxValBytes(cur)
			s.pending[bk] = combined
		} else {
			s.pending[bk] = val
			s.pendingBytes += approxKeyBytes(bk) + approxValBytes(val)
		}
	}
}

func (s *shardState) nextAfterFlush(_ ids.StatsPeriodStart, nextTick background.Next) background.Next {
	s.mu.Lock()
	more := len(s.swapped) > 0 || s.needEvict
	s.mu.Unlock()
	if more {
		return background.Next{More: true}
	}
	return nextTick
}

func (s *shardState) waitApplied(ctx context.Context, lsn logentry.LSN) error {
	var stopped <-chan struct{}
	if s.cfg.Stopped != nil {
		stopped = s.cfg.Stopped()
	}
	select {
	case <-s.cfg.WaitApplied(lsn):
		return nil
	case <-stopped:
		return fmt.Errorf("shard %q stopped while waiting for statement_stats commit at LSN %d", s.cfg.ID, lsn)
	case <-ctx.Done():
		return ctx.Err()
	}
}
