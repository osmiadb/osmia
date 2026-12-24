package statstore

import (
	"bytes"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type termID uint64
type flushID uint64
type pinID uint64

type pairKey struct {
	hasTag      bool
	tag         ids.Tag
	fingerprint ids.StatementFingerprint
}

type periodPairs struct {
	known     map[pairKey]struct{}
	persisted map[pairKey]struct{}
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

// chunkState is the sealed lifecycle of a shard's single active flush chunk.
// Moving swapped -> chunkBuilding -> chunkInFlight happens atomically under
// s.mu so readers never observe a gap while a chunk is being prepared.
type chunkState interface{ chunkState() }

type chunkIdle struct{}

type chunkBuilding struct {
	id    flushID
	items []deltaItem
}

type chunkInFlight struct {
	id     flushID
	deltas map[bucketKey]keyspace.StatementStatsValue
	puts   map[string][]byte
}

func (chunkIdle) chunkState()     {}
func (chunkBuilding) chunkState() {}
func (chunkInFlight) chunkState() {}

type retiredFlush struct {
	appliedLSN logentry.LSN
	deltas     map[bucketKey]keyspace.StatementStatsValue
}

type readerPin struct {
	id       pinID
	floorLSN logentry.LSN
}

type leaderTerm struct {
	id             termID
	loaded         bool
	nextFlush      time.Time
	pending        map[bucketKey]keyspace.StatementStatsValue
	pendingBytes   int64
	swapped        []deltaItem
	chunk          chunkState
	pairs          map[ids.StatsPeriodStart]*periodPairs
	periodBytes    map[ids.StatsPeriodStart]int64
	persistedBytes int64
	minVisible     opt.Val[ids.StatsPeriodStart]
	needEvict      bool
	diskFullPeriod opt.Val[ids.StatsPeriodStart]
	diskFullCut    ids.StatsPeriodStart
}

func (t *leaderTerm) periodPairsOf(p ids.StatsPeriodStart) *periodPairs {
	pp := t.pairs[p]
	if pp == nil {
		pp = &periodPairs{
			known:     make(map[pairKey]struct{}),
			persisted: make(map[pairKey]struct{}),
		}
		t.pairs[p] = pp
	}
	return pp
}

func (t *leaderTerm) addPendingLocked(bk bucketKey, delta keyspace.StatementStatsValue) {
	if prev, ok := t.pending[bk]; ok {
		merged := sysview.MergeStatementStatsValue(prev, delta)
		t.pendingBytes += approxValBytes(merged) - approxValBytes(prev)
		t.pending[bk] = merged
		return
	}
	t.pending[bk] = delta
	t.pendingBytes += approxKeyBytes(bk) + approxValBytes(delta)
}

func (t *leaderTerm) noteDiskFullLocked(curPeriod ids.StatsPeriodStart) {
	if dfp, ok := t.diskFullPeriod.Get(); !ok || curPeriod < dfp {
		t.diskFullPeriod = opt.Some(curPeriod)
	}
}

func (t *leaderTerm) discardFinishedLocked(curPeriod ids.StatsPeriodStart) {
	if curPeriod > t.diskFullCut {
		t.diskFullCut = curPeriod
	}
	for bk, v := range t.pending {
		if bk.period < curPeriod {
			t.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(t.pending, bk)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it deltaItem) bool {
			return it.key.period < curPeriod
		})
	}
	for p := range t.pairs {
		if p < curPeriod {
			delete(t.pairs, p)
		}
	}
}

func (t *leaderTerm) discardBeforeLocked(minVis ids.StatsPeriodStart) {
	for bk, v := range t.pending {
		if bk.period < minVis {
			t.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(t.pending, bk)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it deltaItem) bool {
			return it.key.period < minVis
		})
	}
	for p := range t.pairs {
		if p < minVis {
			delete(t.pairs, p)
		}
	}
}

func (t *leaderTerm) advanceMinVisibleLocked(minVis opt.Val[ids.StatsPeriodStart]) {
	mv, ok := minVis.Get()
	if !ok {
		return
	}
	if cur, hasCur := t.minVisible.Get(); !hasCur || mv > cur {
		t.minVisible = opt.Some(mv)
		t.discardBeforeLocked(mv)
	}
}

func (t *leaderTerm) isHiddenLocked(p ids.StatsPeriodStart) bool {
	if mv, ok := t.minVisible.Get(); ok && p < mv {
		return true
	}
	return p < t.diskFullCut
}

func (t *leaderTerm) activePeriodsLocked() map[ids.StatsPeriodStart]bool {
	active := make(map[ids.StatsPeriodStart]bool)
	for bk := range t.pending {
		active[bk.period] = true
	}
	for _, it := range t.swapped {
		active[it.key.period] = true
	}
	switch c := t.chunk.(type) {
	case chunkIdle:
	case chunkBuilding:
		for _, it := range c.items {
			active[it.key.period] = true
		}
	case chunkInFlight:
		for bk := range c.deltas {
			active[bk.period] = true
		}
	}
	return active
}

func (t *leaderTerm) prunePairsLocked(curPeriod ids.StatsPeriodStart) {
	cutoff := curPeriod - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	if len(t.pairs) <= 2 {
		return
	}
	var active map[ids.StatsPeriodStart]bool
	for p := range t.pairs {
		if p >= cutoff {
			continue
		}
		if active == nil {
			active = t.activePeriodsLocked()
		}
		if !active[p] {
			delete(t.pairs, p)
		}
	}
}

func (t *leaderTerm) mergeDeltasBackLocked(deltas map[bucketKey]keyspace.StatementStatsValue, curPeriod ids.StatsPeriodStart, isDiskFull bool) {
	for bk, val := range deltas {
		if isDiskFull && bk.period < curPeriod {
			continue
		}
		if t.isHiddenLocked(bk.period) {
			continue
		}
		if cur, ok := t.pending[bk]; ok {
			combined := sysview.MergeStatementStatsValue(val, cur)
			t.pendingBytes += approxValBytes(combined) - approxValBytes(cur)
			t.pending[bk] = combined
		} else {
			t.pending[bk] = val
			t.pendingBytes += approxKeyBytes(bk) + approxValBytes(val)
		}
	}
}

func (t *leaderTerm) unsavedBytesLocked() int64 {
	total := t.pendingBytes
	for _, it := range t.swapped {
		total += int64(len(it.rawKey)) + approxValBytes(it.val)
	}
	switch c := t.chunk.(type) {
	case chunkIdle:
	case chunkBuilding:
		for _, it := range c.items {
			total += int64(len(it.rawKey)) + approxValBytes(it.val)
		}
	case chunkInFlight:
		for bk, v := range c.deltas {
			total += approxKeyBytes(bk) + approxValBytes(v)
		}
	}
	return total
}

type shardState struct {
	cfg      ShardConfig
	clk      clock.Clock
	diskFull func() bool

	mu          sync.Mutex
	nextTermID  termID
	nextFlushID flushID
	nextPinID   pinID
	term        opt.Val[leaderTerm]
	retired     []retiredFlush
	readers     []readerPin
}

func newShardState(cfg ShardConfig, clk clock.Clock, diskFull func() bool) *shardState {
	return &shardState{
		cfg:      cfg,
		clk:      clk,
		diskFull: diskFull,
	}
}

func (s *shardState) withTerm(fn func(*leaderTerm)) bool {
	t, ok := s.term.Get()
	if !ok {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *shardState) withTermID(tid termID, fn func(*leaderTerm)) bool {
	t, ok := s.term.Get()
	if !ok || t.id != tid {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *shardState) isCurrentTerm(tid termID) bool {
	s.mu.Lock()
	t, ok := s.term.Get()
	s.mu.Unlock()
	return ok && t.id == tid
}

func (s *shardState) now() time.Time {
	if s.cfg.LeaderTime != nil {
		if t := s.cfg.LeaderTime(); !t.IsZero() {
			return t
		}
	}
	return s.clk.Now()
}

func (s *shardState) currentPeriod() ids.StatsPeriodStart {
	return ids.StatsPeriodStartOf(ids.EpochMicrosOf(s.now()))
}

func (s *shardState) onBecameLeader() {
	isDiskFull := s.diskFull()
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.nextTermID++
	t := leaderTerm{
		id:          s.nextTermID,
		pending:     make(map[bucketKey]keyspace.StatementStatsValue),
		chunk:       chunkIdle{},
		pairs:       make(map[ids.StatsPeriodStart]*periodPairs),
		periodBytes: make(map[ids.StatsPeriodStart]int64),
	}
	if isDiskFull {
		t.diskFullPeriod = opt.Some(curPeriod)
	}
	s.term = opt.Some(t)
	s.mu.Unlock()
}

func (s *shardState) onSteppedDown() {
	s.mu.Lock()
	s.term = opt.None[leaderTerm]()
	s.mu.Unlock()
}

func (s *shardState) onDiskFullEntered() {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTerm(func(t *leaderTerm) {
		t.noteDiskFullLocked(curPeriod)
		t.discardFinishedLocked(curPeriod)
	})
	s.mu.Unlock()
}

func (s *shardState) onDiskFullRecovered() {
	isDiskFull := s.diskFull()
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTerm(func(t *leaderTerm) {
		if dfp, ok := t.diskFullPeriod.Get(); ok && curPeriod > dfp {
			t.discardFinishedLocked(curPeriod)
		} else if isDiskFull {
			t.discardFinishedLocked(curPeriod)
		}
		if isDiskFull {
			t.noteDiskFullLocked(curPeriod)
		} else {
			t.diskFullPeriod = opt.None[ids.StatsPeriodStart]()
		}
	})
	s.mu.Unlock()
}

func (s *shardState) hasInFlight() bool {
	s.mu.Lock()
	t, ok := s.term.Get()
	var inFlight bool
	if ok {
		_, inFlight = t.chunk.(chunkInFlight)
	}
	s.mu.Unlock()
	return inFlight
}

func (s *shardState) RecordStatement(sample queryprocessor.StatementSample) {
	isDiskFull := s.diskFull()
	curPeriod := s.currentPeriod()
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
	s.withTerm(func(t *leaderTerm) {
		if isDiskFull {
			t.noteDiskFullLocked(curPeriod)
			t.discardFinishedLocked(curPeriod)
			if period < curPeriod {
				return
			}
		}
		if t.isHiddenLocked(period) {
			return
		}
		pp := t.periodPairsOf(period)
		pk := bk.pair()
		if _, known := pp.known[pk]; !known {
			if len(pp.known) >= MaxPairsPerPeriod {
				bk = bk.otherKey()
				val.Statement = opt.None[string]()
				val.StatementTruncated = false
				overflow = true
			} else {
				pp.known[pk] = struct{}{}
			}
		}
		t.addPendingLocked(bk, val)
		t.prunePairsLocked(curPeriod)
	})
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.StatementStatsOverflowOther)
	}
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

func (s *shardState) preApplyEntry(lsn logentry.LSN, muts []logentry.Mutation) {
	applied, err := s.cfg.AppliedLSN()
	if err != nil {
		applied = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.withTerm(func(t *leaderTerm) {
		if f, ok := t.chunk.(chunkInFlight); ok && matchesFlushMutations(f.puts, muts) {
			s.retired = append(s.retired, retiredFlush{
				appliedLSN: lsn,
				deltas:     f.deltas,
			})
			t.chunk = chunkIdle{}
		}
	})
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
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.term.Get()
	if !ok {
		return metrics.StatementStats{}, false
	}
	var pairs uint64
	if pp := t.pairs[curPeriod]; pp != nil {
		pairs = min(uint64(len(pp.known)), MaxPairsPerPeriod)
	}
	total := t.persistedBytes + t.unsavedBytesLocked()
	return metrics.StatementStats{
		ShardID:     s.cfg.ID,
		PeriodPairs: pairs,
		Bytes:       uint64(max(0, total)),
	}, true
}
