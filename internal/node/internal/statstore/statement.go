package statstore

import (
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type pairKey struct {
	tag         opt.Val[ids.Tag]
	fingerprint ids.StatementFingerprint
}

type periodPairs struct {
	known     map[pairKey]struct{}
	persisted map[pairKey]struct{}
}

func pairKeyOf(sh keyspace.StatementStatsShape) pairKey {
	return pairKey{tag: sh.Tag, fingerprint: sh.Fingerprint}
}

func otherKeyOf(k keyspace.StatementStatsKey) keyspace.StatementStatsKey {
	return keyspace.StatementStatsKey{
		PeriodStart: k.PeriodStart,
		Row:         keyspace.StatementStatsOther{},
		GRPCCode:    k.GRPCCode,
		Reason:      k.Reason,
	}
}

type deltaItem struct {
	key    keyspace.StatementStatsKey
	rawKey []byte
	val    keyspace.StatementStatsValue
}

// chunkState is the sealed lifecycle of a shard's single active flush chunk.
// Moving swapped -> chunkBuilding -> chunkInFlight happens atomically under
// s.mu so readers never observe a gap while a chunk is being prepared.
//
//sumtype:decl
type chunkState interface{ chunkState() }

type chunkIdle struct{}

type chunkBuilding struct {
	id    flushID
	items []deltaItem
}

type chunkInFlight struct {
	id     flushID
	deltas map[keyspace.StatementStatsKey]keyspace.StatementStatsValue
	puts   map[string][]byte
}

func (chunkIdle) chunkState()     {}
func (chunkBuilding) chunkState() {}
func (chunkInFlight) chunkState() {}

type leaderTerm struct {
	termBase
	pending map[keyspace.StatementStatsKey]keyspace.StatementStatsValue
	swapped []deltaItem
	chunk   chunkState
	pairs   map[ids.StatsPeriodStart]*periodPairs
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

func (t *leaderTerm) addPendingLocked(bk keyspace.StatementStatsKey, delta keyspace.StatementStatsValue) {
	if prev, ok := t.pending[bk]; ok {
		merged := sysview.MergeStatementStatsValue(prev, delta)
		t.pendingBytes += approxValBytes(merged) - approxValBytes(prev)
		t.pending[bk] = merged
		return
	}
	t.pending[bk] = delta
	t.pendingBytes += approxKeyBytes(bk) + approxValBytes(delta)
}

func (t *leaderTerm) discardFinishedLocked(curPeriod ids.StatsPeriodStart) {
	t.diskFullCut = curPeriod
	for bk, v := range t.pending {
		if bk.PeriodStart < curPeriod {
			t.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(t.pending, bk)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it deltaItem) bool {
			return it.key.PeriodStart < curPeriod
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
		if bk.PeriodStart < minVis {
			t.pendingBytes -= approxKeyBytes(bk) + approxValBytes(v)
			delete(t.pending, bk)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it deltaItem) bool {
			return it.key.PeriodStart < minVis
		})
	}
	for p := range t.pairs {
		if p < minVis {
			delete(t.pairs, p)
		}
	}
}

func (t *leaderTerm) activePeriodsLocked() map[ids.StatsPeriodStart]bool {
	active := make(map[ids.StatsPeriodStart]bool)
	for bk := range t.pending {
		active[bk.PeriodStart] = true
	}
	for _, it := range t.swapped {
		active[it.key.PeriodStart] = true
	}
	switch c := t.chunk.(type) {
	case chunkIdle:
	case chunkBuilding:
		for _, it := range c.items {
			active[it.key.PeriodStart] = true
		}
	case chunkInFlight:
		for bk := range c.deltas {
			active[bk.PeriodStart] = true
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

func (t *leaderTerm) mergeDeltasBackLocked(deltas map[keyspace.StatementStatsKey]keyspace.StatementStatsValue, curPeriod ids.StatsPeriodStart, isDiskFull bool) {
	for bk, val := range deltas {
		if isDiskFull && bk.PeriodStart < curPeriod {
			continue
		}
		if t.isHiddenLocked(bk.PeriodStart) {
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
	shardCore[leaderTerm, keyspace.StatementStatsKey, keyspace.StatementStatsValue]
	maxPairs int
	tenant   *tenantShardState
}

func newShardState(cfg ShardConfig, clk clock.Clock, executor *background.Executor, deletableUpTo func() ids.EpochMicros, diskState func() diskmon.TransitionGen) *shardState {
	var ts *tenantShardState
	if cfg.EnableTenantStats {
		ts = newTenantShardState(cfg, clk, executor, deletableUpTo, diskState)
	}
	return &shardState{
		shardCore: shardCore[leaderTerm, keyspace.StatementStatsKey, keyspace.StatementStatsValue]{
			cfg:           cfg,
			clk:           clk,
			executor:      executor,
			deletableUpTo: deletableUpTo,
			diskState:     diskState,
			errApplyStopped: func() error {
				return dberr.New(reasons.CommitResultUnknown, "the shard stopped while waiting for a statement_stats commit to apply")
			},
			errTermEnded: func() error {
				return dberr.New(reasons.LeaderUnavailable, "the statement_stats leadership term ended")
			},
			baseOf: func(t *leaderTerm) *termBase { return &t.termBase },
		},
		maxPairs: maxPairsPerPeriod(),
		tenant:   ts,
	}
}

func (s *shardState) onBecameLeader() {
	gen := s.diskState()
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.observeDiskLocked(gen)
	s.nextTermID++
	// The first flush waits a full interval, so that becoming leader adds no
	// commit to the Journal by itself.
	t := leaderTerm{
		termBase: newTermBase(s.nextTermID, s.executor.Elapsed()+FlushInterval, s.disk.Full(), curPeriod),
		pending:  make(map[keyspace.StatementStatsKey]keyspace.StatementStatsValue),
		chunk:    chunkIdle{},
		pairs:    make(map[ids.StatsPeriodStart]*periodPairs),
	}
	s.term = opt.Some(t)
	s.mu.Unlock()
}

func (s *shardState) onDiskTransition(gen diskmon.TransitionGen) {
	s.shardCore.onDiskTransition(gen, func(t *leaderTerm, curPeriod ids.StatsPeriodStart) {
		t.discardFinishedLocked(curPeriod)
	})
}

func (s *shardState) RecordStatement(sample queryprocessor.StatementSample) {
	curPeriod := s.currentPeriod()
	period := sample.PeriodStart
	if !period.IsAligned() {
		period = ids.StatsPeriodStartOf(period.EpochMicros())
	}

	var reason opt.Val[string]
	if sample.GRPCCode != 0 {
		if rs, ok := sample.Reason.Get(); ok && rs != "" {
			reason = opt.Some(rs)
		}
	}
	bk := keyspace.StatementStatsKey{
		PeriodStart: period,
		Row: keyspace.StatementStatsShape{
			Tag:         sample.Tag,
			Fingerprint: sample.Fingerprint,
		},
		GRPCCode: sample.GRPCCode,
		Reason:   reason,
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
		if s.disk.Full() {
			if curPeriod != t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
			if period < curPeriod {
				return
			}
		} else if curPeriod < t.diskFullCut {
			t.diskFullCut = curPeriod
		}
		if t.isHiddenLocked(period) {
			return
		}
		if sh, ok := bk.Row.(keyspace.StatementStatsShape); ok {
			pp := t.periodPairsOf(period)
			pk := pairKeyOf(sh)
			if _, known := pp.known[pk]; !known {
				if len(pp.known) >= s.maxPairs {
					bk = otherKeyOf(bk)
					val.Statement = opt.None[string]()
					val.StatementTruncated = false
					overflow = true
				} else {
					pp.known[pk] = struct{}{}
				}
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

func (s *shardState) RecordTenantQuery(sample queryprocessor.TenantQuerySample) {
	if s.tenant != nil {
		s.tenant.recordQuery(sample)
	}
}

func (s *shardState) RecordTenantTx(sample queryprocessor.TenantTxSample) {
	if s.tenant != nil {
		s.tenant.recordTxSample(sample)
	}
}

func (s *shardState) RecordWatchPhase1Tenant(sample queryprocessor.WatchPhase1TenantSample) {
	if s.tenant != nil {
		s.tenant.recordWatchPhase1(sample.Origin, sample.Tenant, sample.PeriodStart, sample.ExecutionTimeUs, sample.ScanBytes)
	}
}

func approxKeyBytes(bk keyspace.StatementStatsKey) int64 {
	n := int64(16)
	switch row := bk.Row.(type) {
	case keyspace.StatementStatsShape:
		if tg, ok := row.Tag.Get(); ok {
			n += int64(len(tg.String()))
		}
		n += ids.StatementFingerprintSize
	case keyspace.StatementStatsOther:
	}
	if rs, ok := bk.Reason.Get(); ok {
		n += int64(len(rs))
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
			s.retired = append(s.retired, retiredFlush[keyspace.StatementStatsKey, keyspace.StatementStatsValue]{
				appliedLSN: lsn,
				deltas:     f.deltas,
			})
			t.chunk = chunkIdle{}
		}
	})
	s.pruneRetiredLocked(applied)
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
		pairs = min(uint64(len(pp.known)), uint64(s.maxPairs))
	}
	total := t.persistedBytes + t.unsavedBytesLocked()
	return metrics.StatementStats{
		ShardID:     s.cfg.ID,
		PeriodPairs: pairs,
		Bytes:       uint64(max(0, total)),
	}, true
}
