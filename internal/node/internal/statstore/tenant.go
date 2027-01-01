package statstore

import (
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// MaxTenantsPerPeriod bounds distinct tenants tracked per Tenant Shard per
	// 10-minute period before overflowing into the "other" row.
	MaxTenantsPerPeriod      = 5000
	smallMaxTenantsPerPeriod = 16
	purgeGuardTTL            = 15 * time.Minute
	maxPurgedAtEntries       = 10000
	tenantValueBytes         = 10 * 8
)

func maxTenantsPerPeriod() int {
	return int(testport.Threshold(MaxTenantsPerPeriod, smallMaxTenantsPerPeriod))
}

// TenantTxEntry carries the tenant_stats delta of one completed transaction or
// DML job chunk attempt. IsJobChunk marks DML job chunk attribution.
type TenantTxEntry struct {
	Origin            queryprocessor.SnapshotOrigin
	Tenant            keyspace.Tenant
	PeriodStart       ids.StatsPeriodStart
	Outcome           queryprocessor.TenantTxOutcome
	ConflictCount     uint64
	ExecutionTimeUs   uint64
	ScanBytes         uint64
	WriteBytes        uint64
	EmittedEventCount uint64
	SettledEventCount uint64
	IsJobChunk        bool
}

type tenantDeltaKey struct {
	tenant  keyspace.Tenant
	isOther bool
	period  ids.StatsPeriodStart
}

func (k tenantDeltaKey) toRow() keyspace.TenantStatsRow {
	if k.isOther {
		return keyspace.TenantStatsOtherRow{PeriodStart: k.period}
	}
	if k.tenant.HasTenant() {
		return keyspace.TenantStatsTenantRow{Tenant: k.tenant, PeriodStart: k.period}
	}
	return keyspace.TenantStatsTenantlessRow{PeriodStart: k.period}
}

func tenantDeltaKeyOf(row keyspace.TenantStatsRow) tenantDeltaKey {
	switch r := row.(type) {
	case keyspace.TenantStatsTenantRow:
		return tenantDeltaKey{tenant: r.Tenant, period: r.PeriodStart}
	case keyspace.TenantStatsOtherRow:
		return tenantDeltaKey{isOther: true, period: r.PeriodStart}
	case keyspace.TenantStatsTenantlessRow:
		return tenantDeltaKey{period: r.PeriodStart}
	default:
		panic("unexpected TenantStatsRow variant")
	}
}

type tenantDeltaItem struct {
	key    tenantDeltaKey
	rawKey []byte
	val    keyspace.TenantStatsValue
}

//sumtype:decl
type tenantChunkState interface{ tenantChunkState() }

type tenantChunkIdle struct{}

type tenantChunkBuilding struct {
	id    flushID
	items []tenantDeltaItem
}

type tenantChunkInFlight struct {
	id      flushID
	snapLSN logentry.LSN
	deltas  map[tenantDeltaKey]keyspace.TenantStatsValue
	puts    map[string][]byte
}

func (tenantChunkIdle) tenantChunkState()     {}
func (tenantChunkBuilding) tenantChunkState() {}
func (tenantChunkInFlight) tenantChunkState() {}

type tenantPeriodSet struct {
	known     map[keyspace.Tenant]struct{}
	persisted map[keyspace.Tenant]struct{}
}

type purgeRecord struct {
	lsn logentry.LSN
	at  time.Duration
}

type tenantLeaderTerm struct {
	termBase
	pending           map[tenantDeltaKey]keyspace.TenantStatsValue
	swapped           []tenantDeltaItem
	chunk             tenantChunkState
	tenants           map[ids.StatsPeriodStart]*tenantPeriodSet
	purgedAt          map[keyspace.Tenant]purgeRecord
	leaderFloorLSN    logentry.LSN
	loadLSN           logentry.LSN
	lastStatsEntryLSN logentry.LSN
}

func (t *tenantLeaderTerm) periodSetOf(p ids.StatsPeriodStart) *tenantPeriodSet {
	ps := t.tenants[p]
	if ps == nil {
		ps = &tenantPeriodSet{
			known:     make(map[keyspace.Tenant]struct{}),
			persisted: make(map[keyspace.Tenant]struct{}),
		}
		t.tenants[p] = ps
	}
	return ps
}

func approxTenantKeyBytes(k tenantDeltaKey) int64 {
	id, _ := k.tenant.ID()
	return int64(16 + len(id))
}

func (t *tenantLeaderTerm) addPendingLocked(k tenantDeltaKey, delta keyspace.TenantStatsValue) {
	if prev, ok := t.pending[k]; ok {
		t.pending[k] = sysview.MergeTenantStatsValue(prev, delta)
		return
	}
	t.pending[k] = delta
	t.pendingBytes += approxTenantKeyBytes(k) + tenantValueBytes
}

func (t *tenantLeaderTerm) discardFinishedLocked(curPeriod ids.StatsPeriodStart) {
	t.diskFullCut = curPeriod
	for k := range t.pending {
		if k.period < curPeriod {
			t.pendingBytes -= approxTenantKeyBytes(k) + tenantValueBytes
			delete(t.pending, k)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it tenantDeltaItem) bool {
			return it.key.period < curPeriod
		})
	}
	for p := range t.tenants {
		if p < curPeriod {
			delete(t.tenants, p)
		}
	}
}

func (t *tenantLeaderTerm) discardBeforeLocked(minVis ids.StatsPeriodStart) {
	for k := range t.pending {
		if k.period < minVis {
			t.pendingBytes -= approxTenantKeyBytes(k) + tenantValueBytes
			delete(t.pending, k)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it tenantDeltaItem) bool {
			return it.key.period < minVis
		})
	}
	for p := range t.tenants {
		if p < minVis {
			delete(t.tenants, p)
		}
	}
}

func (t *tenantLeaderTerm) activePeriodsLocked() map[ids.StatsPeriodStart]bool {
	active := make(map[ids.StatsPeriodStart]bool)
	for k := range t.pending {
		active[k.period] = true
	}
	for _, it := range t.swapped {
		active[it.key.period] = true
	}
	switch c := t.chunk.(type) {
	case tenantChunkIdle:
	case tenantChunkBuilding:
		for _, it := range c.items {
			active[it.key.period] = true
		}
	case tenantChunkInFlight:
		for k := range c.deltas {
			active[k.period] = true
		}
	}
	return active
}

func (t *tenantLeaderTerm) pruneTenantsLocked(curPeriod ids.StatsPeriodStart) {
	cutoff := curPeriod - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	if len(t.tenants) <= 2 {
		return
	}
	var active map[ids.StatsPeriodStart]bool
	for p := range t.tenants {
		if p >= cutoff {
			continue
		}
		if active == nil {
			active = t.activePeriodsLocked()
		}
		if !active[p] {
			delete(t.tenants, p)
		}
	}
}

func (t *tenantLeaderTerm) prunePurgedLocked(now time.Duration) {
	if len(t.purgedAt) == 0 {
		return
	}
	for tn, rec := range t.purgedAt {
		if now-rec.at > purgeGuardTTL {
			delete(t.purgedAt, tn)
		}
	}
	if len(t.purgedAt) <= maxPurgedAtEntries {
		return
	}
	type purgeEntry struct {
		tn  keyspace.Tenant
		rec purgeRecord
	}
	all := make([]purgeEntry, 0, len(t.purgedAt))
	for tn, rec := range t.purgedAt {
		all = append(all, purgeEntry{tn: tn, rec: rec})
	}
	slices.SortFunc(all, func(a, b purgeEntry) int {
		if c := cmp.Compare(a.rec.at, b.rec.at); c != 0 {
			return c
		}
		if a.rec.lsn < b.rec.lsn {
			return -1
		}
		if a.rec.lsn > b.rec.lsn {
			return 1
		}
		return 0
	})
	drop := len(all) - maxPurgedAtEntries
	for _, e := range all[:drop] {
		if e.rec.lsn > t.leaderFloorLSN {
			t.leaderFloorLSN = e.rec.lsn
		}
		delete(t.purgedAt, e.tn)
	}
}

func (t *tenantLeaderTerm) isPurgedSnapshotLocked(tn keyspace.Tenant, origin queryprocessor.SnapshotOrigin) bool {
	if !tn.HasTenant() {
		return false
	}
	if origin.LSN < t.leaderFloorLSN {
		return true
	}
	rec, ok := t.purgedAt[tn]
	return ok && origin.LSN < rec.lsn
}

func (t *tenantLeaderTerm) isPurgedCommitLocked(tn keyspace.Tenant, origin queryprocessor.CommitOrigin) bool {
	if !tn.HasTenant() {
		return false
	}
	if origin.LSN < t.leaderFloorLSN {
		return true
	}
	rec, ok := t.purgedAt[tn]
	return ok && origin.LSN <= rec.lsn
}

func (t *tenantLeaderTerm) recordPurgeLocked(tn keyspace.Tenant, purgeLSN logentry.LSN, now time.Duration) {
	if testport.Enabled && testport.Defect(testport.TenantStatsRevivesAfterPurge) {
		return
	}
	prev := t.purgedAt[tn]
	if purgeLSN >= prev.lsn {
		t.purgedAt[tn] = purgeRecord{lsn: purgeLSN, at: now}
	}
	t.prunePurgedLocked(now)
	for k := range t.pending {
		if k.tenant == tn {
			t.pendingBytes -= approxTenantKeyBytes(k) + tenantValueBytes
			delete(t.pending, k)
		}
	}
	if t.pendingBytes < 0 {
		t.pendingBytes = 0
	}
	if len(t.swapped) > 0 {
		t.swapped = slices.DeleteFunc(t.swapped, func(it tenantDeltaItem) bool {
			return it.key.tenant == tn
		})
	}
	if cb, ok := t.chunk.(tenantChunkBuilding); ok {
		cb.items = slices.DeleteFunc(cb.items, func(it tenantDeltaItem) bool {
			return it.key.tenant == tn
		})
		t.chunk = cb
	}
	for _, ps := range t.tenants {
		delete(ps.known, tn)
		delete(ps.persisted, tn)
	}
}

func (t *tenantLeaderTerm) mergeDeltasBackLocked(snapLSN logentry.LSN, deltas map[tenantDeltaKey]keyspace.TenantStatsValue, curPeriod ids.StatsPeriodStart, isDiskFull bool) {
	for k, val := range deltas {
		if isDiskFull && k.period < curPeriod {
			continue
		}
		if t.isHiddenLocked(k.period) {
			continue
		}
		if k.tenant.HasTenant() && t.isPurgedSnapshotLocked(k.tenant, queryprocessor.SnapshotOrigin{LSN: snapLSN}) {
			continue
		}
		t.addPendingLocked(k, val)
	}
}

func (t *tenantLeaderTerm) unsavedBytesLocked() int64 {
	total := t.pendingBytes
	for _, it := range t.swapped {
		total += int64(len(it.rawKey)) + tenantValueBytes
	}
	switch c := t.chunk.(type) {
	case tenantChunkIdle:
	case tenantChunkBuilding:
		for _, it := range c.items {
			total += int64(len(it.rawKey)) + tenantValueBytes
		}
	case tenantChunkInFlight:
		for k := range c.deltas {
			if k.tenant.HasTenant() && t.isPurgedSnapshotLocked(k.tenant, queryprocessor.SnapshotOrigin{LSN: c.snapLSN}) {
				continue
			}
			total += approxTenantKeyBytes(k) + tenantValueBytes
		}
	}
	return total
}

type tenantShardState struct {
	shardCore[tenantLeaderTerm, tenantDeltaKey, keyspace.TenantStatsValue]
	maxTenants int
	// lastPreAppliedLSN is the LSN of the last entry given to preApplyEntry,
	// with or without a term. It is guarded by mu.
	lastPreAppliedLSN logentry.LSN
}

func newTenantShardState(cfg ShardConfig, clk clock.Clock, executor *background.Executor, deletableUpTo func() ids.EpochMicros, diskState func() diskmon.TransitionGen) *tenantShardState {
	return &tenantShardState{
		shardCore: shardCore[tenantLeaderTerm, tenantDeltaKey, keyspace.TenantStatsValue]{
			cfg:           cfg,
			clk:           clk,
			executor:      executor,
			deletableUpTo: deletableUpTo,
			diskState:     diskState,
			errApplyStopped: func() error {
				return dberr.New(reasons.CommitResultUnknown, "the shard stopped while waiting for a tenant_stats commit to apply")
			},
			errTermEnded: func() error {
				return dberr.New(reasons.LeaderUnavailable, "the tenant_stats leadership term ended")
			},
			baseOf: func(t *tenantLeaderTerm) *termBase { return &t.termBase },
		},
		maxTenants: maxTenantsPerPeriod(),
	}
}

func (s *tenantShardState) onBecameLeader() {
	var floor logentry.LSN
	if s.cfg.AppliedLSN != nil {
		var err error
		floor, err = s.cfg.AppliedLSN()
		if err != nil {
			return
		}
	}
	gen := s.diskState()
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.observeDiskLocked(gen)
	s.nextTermID++
	// An entry can pass preApplyEntry after AppliedLSN was read and before
	// the term exists, so it left no purge record in the term. The floor
	// covers it, and a view from before it is too old to load the term.
	floor = max(floor, s.lastPreAppliedLSN)
	// The first flush waits a full interval, so becoming leader adds no commit
	// to the Journal by itself.
	t := tenantLeaderTerm{
		termBase:          newTermBase(s.nextTermID, s.executor.Elapsed()+FlushInterval, s.disk.Full(), curPeriod),
		pending:           make(map[tenantDeltaKey]keyspace.TenantStatsValue),
		chunk:             tenantChunkIdle{},
		tenants:           make(map[ids.StatsPeriodStart]*tenantPeriodSet),
		purgedAt:          make(map[keyspace.Tenant]purgeRecord),
		leaderFloorLSN:    floor,
		lastStatsEntryLSN: s.lastPreAppliedLSN,
	}
	s.term = opt.Some(t)
	s.mu.Unlock()
}

func (s *tenantShardState) onDiskTransition(gen diskmon.TransitionGen) {
	s.shardCore.onDiskTransition(gen, func(t *tenantLeaderTerm, curPeriod ids.StatsPeriodStart) {
		t.discardFinishedLocked(curPeriod)
	})
}

func (s *tenantShardState) normalizeTenant(tn keyspace.Tenant) keyspace.Tenant {
	if s.cfg.IsGlobal {
		return keyspace.NoTenant()
	}
	return tn
}

func (s *tenantShardState) recordLocked(t *tenantLeaderTerm, curPeriod, period ids.StatsPeriodStart, tn keyspace.Tenant, delta keyspace.TenantStatsValue) bool {
	if s.disk.Full() {
		if curPeriod != t.diskFullCut {
			t.discardFinishedLocked(curPeriod)
		}
		if period < curPeriod {
			return false
		}
	} else if curPeriod < t.diskFullCut {
		t.diskFullCut = curPeriod
	}
	if t.isHiddenLocked(period) {
		return false
	}
	k := tenantDeltaKey{tenant: tn, period: period}
	overflow := false
	if s.cfg.IsGlobal {
		k.tenant = keyspace.NoTenant()
		k.isOther = false
		ps := t.periodSetOf(period)
		ps.known[keyspace.NoTenant()] = struct{}{}
	} else if tn.HasTenant() {
		ps := t.periodSetOf(period)
		if _, known := ps.known[tn]; !known {
			if len(ps.known) >= s.maxTenants {
				k = tenantDeltaKey{tenant: keyspace.NoTenant(), isOther: true, period: period}
				overflow = true
			} else {
				ps.known[tn] = struct{}{}
			}
		}
	}
	t.addPendingLocked(k, delta)
	t.pruneTenantsLocked(curPeriod)
	return overflow
}

func (s *tenantShardState) recordQuery(sample queryprocessor.TenantQuerySample) {
	tn := s.normalizeTenant(sample.Tenant)
	period := sample.PeriodStart
	if !period.IsAligned() {
		period = ids.StatsPeriodStartOf(period.EpochMicros())
	}
	curPeriod := s.currentPeriod()
	delta := keyspace.TenantStatsValue{
		QueryCount:      1,
		ExecutionTimeUs: sample.ExecutionTimeUs,
		ScanBytes:       sample.ScanBytes,
	}
	var overflow bool
	s.mu.Lock()
	s.withTerm(func(t *tenantLeaderTerm) {
		if t.isPurgedSnapshotLocked(tn, sample.Origin) {
			return
		}
		overflow = s.recordLocked(t, curPeriod, period, tn, delta)
	})
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.TenantStatsOverflowOther)
	}
}

func (s *tenantShardState) recordTxSample(sample queryprocessor.TenantTxSample) {
	s.recordTx(TenantTxEntry{
		Origin:            sample.Origin,
		Tenant:            sample.Tenant,
		PeriodStart:       sample.PeriodStart,
		Outcome:           sample.Outcome,
		ConflictCount:     sample.ConflictCount,
		ExecutionTimeUs:   sample.ExecutionTimeUs,
		ScanBytes:         sample.ScanBytes,
		WriteBytes:        sample.WriteBytes,
		EmittedEventCount: sample.EmittedEventCount,
		SettledEventCount: sample.SettledEventCount,
	})
}

func (s *tenantShardState) recordTx(entry TenantTxEntry) {
	tn := s.normalizeTenant(entry.Tenant)
	period := entry.PeriodStart
	if !period.IsAligned() {
		period = ids.StatsPeriodStartOf(period.EpochMicros())
	}
	curPeriod := s.currentPeriod()
	delta := keyspace.TenantStatsValue{
		TxConflictCount:   entry.ConflictCount,
		ExecutionTimeUs:   entry.ExecutionTimeUs,
		ScanBytes:         entry.ScanBytes,
		WriteBytes:        entry.WriteBytes,
		EmittedEventCount: entry.EmittedEventCount,
		SettledEventCount: entry.SettledEventCount,
	}
	switch entry.Outcome {
	case queryprocessor.TenantTxCommitted:
		delta.TxCommitCount = 1
	case queryprocessor.TenantTxAborted:
		delta.TxAbortCount = 1
	case queryprocessor.TenantTxRetry:
	}
	var overflow bool
	s.mu.Lock()
	s.withTerm(func(t *tenantLeaderTerm) {
		if t.isPurgedSnapshotLocked(tn, entry.Origin) {
			return
		}
		overflow = s.recordLocked(t, curPeriod, period, tn, delta)
	})
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.TenantStatsOverflowOther)
	}
}

func (s *tenantShardState) recordWatchPhase1(origin queryprocessor.SnapshotOrigin, tn keyspace.Tenant, period ids.StatsPeriodStart, elapsedUs, scanBytes uint64) {
	tn = s.normalizeTenant(tn)
	if !period.IsAligned() {
		period = ids.StatsPeriodStartOf(period.EpochMicros())
	}
	curPeriod := s.currentPeriod()
	delta := keyspace.TenantStatsValue{
		ExecutionTimeUs: elapsedUs,
		ScanBytes:       scanBytes,
	}
	var overflow bool
	s.mu.Lock()
	s.withTerm(func(t *tenantLeaderTerm) {
		if t.isPurgedSnapshotLocked(tn, origin) {
			return
		}
		overflow = s.recordLocked(t, curPeriod, period, tn, delta)
	})
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.TenantStatsOverflowOther)
	}
}

func (s *tenantShardState) recordDelivery(origin queryprocessor.CommitOrigin, commitTime time.Time, tn keyspace.Tenant, count uint64) {
	if count == 0 {
		return
	}
	tn = s.normalizeTenant(tn)
	if commitTime.IsZero() {
		commitTime = s.now()
	}
	period := ids.StatsPeriodStartOf(ids.EpochMicrosOf(commitTime))
	curPeriod := s.currentPeriod()
	delta := keyspace.TenantStatsValue{DeliveredEventCount: count}
	var overflow bool
	s.mu.Lock()
	s.withTerm(func(t *tenantLeaderTerm) {
		if t.isPurgedCommitLocked(tn, origin) {
			return
		}
		overflow = s.recordLocked(t, curPeriod, period, tn, delta)
	})
	s.mu.Unlock()
	if overflow && testport.Enabled {
		testport.Scene(testport.TenantStatsOverflowOther)
	}
}

func (s *tenantShardState) recordScheduleFire(origin queryprocessor.CommitOrigin, commitTime time.Time, count uint64) {
	if count == 0 {
		return
	}
	if commitTime.IsZero() {
		commitTime = s.now()
	}
	period := ids.StatsPeriodStartOf(ids.EpochMicrosOf(commitTime))
	curPeriod := s.currentPeriod()
	delta := keyspace.TenantStatsValue{EmittedEventCount: count}
	s.mu.Lock()
	s.withTerm(func(t *tenantLeaderTerm) {
		_ = s.recordLocked(t, curPeriod, period, keyspace.NoTenant(), delta)
	})
	s.mu.Unlock()
}

func purgedTenantOfRange(m logentry.TableDeleteRange) (keyspace.Tenant, bool) {
	tag := keys.TenantStats.Tag()
	if len(m.Lower) < len(tag) || !bytes.Equal(m.Lower[:len(tag)], tag) {
		return keyspace.Tenant{}, false
	}
	tn, rest, err := keyspace.DecodeTenantStatsPrefix(m.Lower)
	if err != nil || len(rest) != 0 || !tn.HasTenant() {
		return keyspace.Tenant{}, false
	}
	want, err := keyspace.TenantStatsSpan(tn.Scope())
	if err != nil {
		return keyspace.Tenant{}, false
	}
	if !bytes.Equal(m.Lower, want.Start) || !bytes.Equal(m.Upper, want.End) {
		return keyspace.Tenant{}, false
	}
	return tn, true
}

func (s *tenantShardState) preApplyEntry(lsn logentry.LSN, muts []logentry.Mutation) {
	applied, err := s.cfg.AppliedLSN()
	if err != nil {
		applied = 0
	}
	tag := keys.TenantStats.Tag()
	minVisKey := keyspace.TenantStatsMinVisiblePeriodKey()
	var (
		purged    []keyspace.Tenant
		seenPurge map[keyspace.Tenant]struct{}
		puts      []logentry.TablePut
		dels      [][]byte
		minVisPut opt.Val[ids.StatsPeriodStart]
		minVisBad bool
	)
	for _, m := range muts {
		switch op := m.(type) {
		case logentry.TableDeleteRange:
			if tn, matched := purgedTenantOfRange(op); matched {
				if seenPurge == nil {
					seenPurge = make(map[keyspace.Tenant]struct{}, 1)
				}
				if _, dup := seenPurge[tn]; !dup {
					seenPurge[tn] = struct{}{}
					purged = append(purged, tn)
				}
			}
		case logentry.TablePut:
			if !bytes.HasPrefix(op.Key, tag) {
				continue
			}
			if bytes.Equal(op.Key, minVisKey) {
				if mv, derr := keyspace.DecodeStatsPeriodValue(op.Value); derr == nil {
					minVisPut = opt.Some(mv)
				} else {
					minVisBad = true
				}
				continue
			}
			puts = append(puts, op)
		case logentry.TableDelete:
			if !bytes.HasPrefix(op.Key, tag) || bytes.Equal(op.Key, minVisKey) {
				continue
			}
			dels = append(dels, op.Key)
		}
	}

	hasStatsMut := len(purged) > 0 || len(puts) > 0 || len(dels) > 0 || minVisPut.IsSome() || minVisBad
	var (
		needView     bool
		viewFailed   bool
		deltaBytes   map[ids.StatsPeriodStart]int64
		addedTenants map[ids.StatsPeriodStart][]keyspace.Tenant
	)
	if len(purged) > 0 || len(puts) > 0 || len(dels) > 0 {
		s.mu.Lock()
		if t, ok := s.term.Get(); ok && t.loaded {
			needView = true
		}
		s.mu.Unlock()
	}
	if needView {
		deltaBytes, addedTenants, viewFailed = s.computePreApplyDeltas(purged, puts, dels)
	}

	elapsed := s.executor.Elapsed()
	curPeriod := s.currentPeriod()
	deletablePeriod := s.deletablePeriod()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastPreAppliedLSN = max(s.lastPreAppliedLSN, lsn)
	s.withTerm(func(t *tenantLeaderTerm) {
		if hasStatsMut && lsn > t.lastStatsEntryLSN {
			t.lastStatsEntryLSN = lsn
		}
		for _, tn := range purged {
			t.recordPurgeLocked(tn, lsn, elapsed)
		}
		if minVisPut.IsSome() {
			t.advanceMinVisibleLocked(minVisPut, t.discardBeforeLocked)
		}
		if t.loaded && (len(purged) > 0 || len(puts) > 0 || len(dels) > 0 || minVisBad) {
			if needView && !viewFailed && !minVisBad {
				for p, d := range deltaBytes {
					t.addPeriodBytesLocked(p, d)
				}
				if !s.disk.Full() && curPeriod < t.diskFullCut {
					t.diskFullCut = curPeriod
				}
				for p, tns := range addedTenants {
					if t.isHiddenLocked(p) {
						continue
					}
					ps := t.periodSetOf(p)
					for _, tn := range tns {
						ps.persisted[tn] = struct{}{}
						ps.known[tn] = struct{}{}
					}
				}
				t.pruneTenantsLocked(curPeriod)
				if lsn > t.loadLSN {
					t.loadLSN = lsn
				}
				if t.hasEvictableLocked(curPeriod, deletablePeriod) {
					t.needEvict = true
				}
			} else if viewFailed || minVisBad || t.loadLSN < lsn {
				t.loaded = false
			}
		}
		if f, ok := t.chunk.(tenantChunkInFlight); ok && matchesFlushMutations(f.puts, muts) {
			s.retired = append(s.retired, retiredFlush[tenantDeltaKey, keyspace.TenantStatsValue]{
				appliedLSN: lsn,
				deltas:     f.deltas,
			})
			t.chunk = tenantChunkIdle{}
		}
	})
	s.pruneRetiredLocked(applied)
}

func (s *tenantShardState) computePreApplyDeltas(purged []keyspace.Tenant, puts []logentry.TablePut, dels [][]byte) (map[ids.StatsPeriodStart]int64, map[ids.StatsPeriodStart][]keyspace.Tenant, bool) {
	view, err := s.cfg.OpenView()
	if err != nil {
		return nil, nil, true
	}
	deltaBytes := make(map[ids.StatsPeriodStart]int64)
	var addedTenants map[ids.StatsPeriodStart][]keyspace.Tenant
	scanErr := func() error {
		for _, tn := range purged {
			sp, serr := keyspace.TenantStatsSpan(tn.Scope())
			if serr != nil {
				return serr
			}
			if serr := view.Scan(sp.Start, sp.End, func(k, v []byte) error {
				row, derr := keyspace.DecodeTenantStatsRowKey(k)
				if derr != nil {
					return derr
				}
				deltaBytes[tenantDeltaKeyOf(row).period] -= int64(len(k) + len(v))
				return nil
			}); serr != nil {
				return serr
			}
		}
		for _, put := range puts {
			row, derr := keyspace.DecodeTenantStatsRowKey(put.Key)
			if derr != nil {
				return derr
			}
			dk := tenantDeltaKeyOf(row)
			oldVal, found, gerr := view.Get(put.Key)
			if gerr != nil {
				return gerr
			}
			var oldLen int64
			if found {
				oldLen = int64(len(put.Key) + len(oldVal))
			}
			deltaBytes[dk.period] += int64(len(put.Key)+len(put.Value)) - oldLen
			if !s.cfg.IsGlobal && dk.tenant.HasTenant() {
				if addedTenants == nil {
					addedTenants = make(map[ids.StatsPeriodStart][]keyspace.Tenant)
				}
				addedTenants[dk.period] = append(addedTenants[dk.period], dk.tenant)
			}
		}
		for _, delKey := range dels {
			oldVal, found, gerr := view.Get(delKey)
			if gerr != nil {
				return gerr
			}
			if !found {
				continue
			}
			row, derr := keyspace.DecodeTenantStatsRowKey(delKey)
			if derr != nil {
				return derr
			}
			deltaBytes[tenantDeltaKeyOf(row).period] -= int64(len(delKey) + len(oldVal))
		}
		return nil
	}()
	if cerr := view.Close(); cerr != nil || scanErr != nil {
		return nil, nil, true
	}
	return deltaBytes, addedTenants, false
}

func (s *tenantShardState) metricsSnapshot() (metrics.TenantStats, bool) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.term.Get()
	if !ok {
		return metrics.TenantStats{}, false
	}
	var count uint64
	if ps := t.tenants[curPeriod]; ps != nil {
		count = min(uint64(len(ps.known)), uint64(s.maxTenants))
	}
	total := t.persistedBytes + t.unsavedBytesLocked()
	return metrics.TenantStats{
		ShardID:       s.cfg.ID,
		PeriodTenants: count,
		Bytes:         uint64(max(0, total)),
	}, true
}
