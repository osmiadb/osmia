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
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
	MaxTenantsPerPeriod = 5000
	purgeGuardTTL       = 15 * time.Minute
	maxPurgedAtEntries  = 10000
	tenantValueBytes    = 10 * 8
)

// TenantTxEntry carries the tenant_stats delta of one completed transaction or
// DML job chunk. IsJobChunk marks DML job chunk attribution for #1058.
type TenantTxEntry struct {
	Origin            queryprocessor.SnapshotOrigin
	Tenant            keyspace.Tenant
	PeriodStart       ids.StatsPeriodStart
	Committed         bool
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

type tenantRetiredFlush struct {
	appliedLSN logentry.LSN
	deltas     map[tenantDeltaKey]keyspace.TenantStatsValue
}

type tenantPeriodSet struct {
	known     map[keyspace.Tenant]struct{}
	persisted map[keyspace.Tenant]struct{}
}

type purgeRecord struct {
	lsn logentry.LSN
	at  time.Time
}

type tenantLeaderTerm struct {
	id             termID
	loaded         bool
	nextFlush      time.Time
	pending        map[tenantDeltaKey]keyspace.TenantStatsValue
	pendingBytes   int64
	swapped        []tenantDeltaItem
	chunk          tenantChunkState
	tenants        map[ids.StatsPeriodStart]*tenantPeriodSet
	periodBytes    map[ids.StatsPeriodStart]int64
	persistedBytes int64
	minVisible     opt.Val[ids.StatsPeriodStart]
	needEvict      bool
	diskFullPeriod opt.Val[ids.StatsPeriodStart]
	diskFullCut    ids.StatsPeriodStart
	purgedAt       map[keyspace.Tenant]purgeRecord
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

func (t *tenantLeaderTerm) noteDiskFullLocked(curPeriod ids.StatsPeriodStart) {
	if dfp, ok := t.diskFullPeriod.Get(); !ok || curPeriod < dfp {
		t.diskFullPeriod = opt.Some(curPeriod)
	}
}

func (t *tenantLeaderTerm) discardFinishedLocked(curPeriod ids.StatsPeriodStart) {
	if curPeriod > t.diskFullCut {
		t.diskFullCut = curPeriod
	}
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

func (t *tenantLeaderTerm) advanceMinVisibleLocked(minVis opt.Val[ids.StatsPeriodStart]) {
	mv, ok := minVis.Get()
	if !ok {
		return
	}
	if cur, hasCur := t.minVisible.Get(); !hasCur || mv > cur {
		t.minVisible = opt.Some(mv)
		t.discardBeforeLocked(mv)
	}
}

func (t *tenantLeaderTerm) isHiddenLocked(p ids.StatsPeriodStart) bool {
	if mv, ok := t.minVisible.Get(); ok && p < mv {
		return true
	}
	return p < t.diskFullCut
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

func (t *tenantLeaderTerm) prunePurgedLocked(now time.Time) {
	if len(t.purgedAt) == 0 {
		return
	}
	for tn, rec := range t.purgedAt {
		if now.Sub(rec.at) > purgeGuardTTL {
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
		if c := a.rec.at.Compare(b.rec.at); c != 0 {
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
		delete(t.purgedAt, e.tn)
	}
}

func (t *tenantLeaderTerm) isPurgedSnapshotLocked(tn keyspace.Tenant, origin queryprocessor.SnapshotOrigin) bool {
	if !tn.HasTenant() {
		return false
	}
	rec, ok := t.purgedAt[tn]
	return ok && origin.LSN < rec.lsn
}

func (t *tenantLeaderTerm) isPurgedCommitLocked(tn keyspace.Tenant, origin queryprocessor.CommitOrigin) bool {
	if !tn.HasTenant() {
		return false
	}
	rec, ok := t.purgedAt[tn]
	return ok && origin.LSN <= rec.lsn
}

func (t *tenantLeaderTerm) recordPurgeLocked(tn keyspace.Tenant, purgeLSN logentry.LSN, now time.Time) {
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
		if k.tenant.HasTenant() {
			if rec, ok := t.purgedAt[k.tenant]; ok && snapLSN < rec.lsn {
				continue
			}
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
			total += approxTenantKeyBytes(k) + tenantValueBytes
		}
	}
	return total
}

type tenantShardState struct {
	cfg       ShardConfig
	clk       clock.Clock
	diskState func() diskmon.TransitionGen

	mu          sync.Mutex
	disk        diskmon.TransitionGen
	nextTermID  termID
	nextFlushID flushID
	nextPinID   pinID
	term        opt.Val[tenantLeaderTerm]
	retired     []tenantRetiredFlush
	readers     []readerPin
}

func newTenantShardState(cfg ShardConfig, clk clock.Clock, diskState func() diskmon.TransitionGen) *tenantShardState {
	return &tenantShardState{
		cfg:       cfg,
		clk:       clk,
		diskState: diskState,
	}
}

func (s *tenantShardState) observeDiskLocked(gen diskmon.TransitionGen) bool {
	if gen <= s.disk {
		return false
	}
	s.disk = gen
	return true
}

func (s *tenantShardState) withTerm(fn func(*tenantLeaderTerm)) bool {
	t, ok := s.term.Get()
	if !ok {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *tenantShardState) withTermID(tid termID, fn func(*tenantLeaderTerm)) bool {
	t, ok := s.term.Get()
	if !ok || t.id != tid {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *tenantShardState) isCurrentTerm(tid termID) bool {
	s.mu.Lock()
	t, ok := s.term.Get()
	s.mu.Unlock()
	return ok && t.id == tid
}

func (s *tenantShardState) now() time.Time {
	if s.cfg.LeaderTime != nil {
		if t := s.cfg.LeaderTime(); !t.IsZero() {
			return t
		}
	}
	return s.clk.Now()
}

func (s *tenantShardState) currentPeriod() ids.StatsPeriodStart {
	return ids.StatsPeriodStartOf(ids.EpochMicrosOf(s.now()))
}

func (s *tenantShardState) onBecameLeader() {
	gen := s.diskState()
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.observeDiskLocked(gen)
	s.nextTermID++
	// The first flush waits a full interval, so becoming leader adds no commit
	// to the Journal by itself.
	t := tenantLeaderTerm{
		id:          s.nextTermID,
		nextFlush:   s.clk.Now().Add(FlushInterval),
		pending:     make(map[tenantDeltaKey]keyspace.TenantStatsValue),
		chunk:       tenantChunkIdle{},
		tenants:     make(map[ids.StatsPeriodStart]*tenantPeriodSet),
		periodBytes: make(map[ids.StatsPeriodStart]int64),
		purgedAt:    make(map[keyspace.Tenant]purgeRecord),
	}
	if s.disk.Full() {
		t.diskFullPeriod = opt.Some(curPeriod)
		t.diskFullCut = curPeriod
	}
	s.term = opt.Some(t)
	s.mu.Unlock()
}

func (s *tenantShardState) onSteppedDown() {
	s.mu.Lock()
	s.term = opt.None[tenantLeaderTerm]()
	s.mu.Unlock()
}

func (s *tenantShardState) onDiskTransition(gen diskmon.TransitionGen) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.observeDiskLocked(gen) {
		return
	}
	s.withTerm(func(t *tenantLeaderTerm) {
		if gen.Full() {
			t.noteDiskFullLocked(curPeriod)
			t.discardFinishedLocked(curPeriod)
			return
		}
		if dfp, ok := t.diskFullPeriod.Get(); ok && curPeriod > dfp {
			t.discardFinishedLocked(curPeriod)
		}
		t.diskFullPeriod = opt.None[ids.StatsPeriodStart]()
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
		if curPeriod > t.diskFullCut {
			t.discardFinishedLocked(curPeriod)
		}
		if period < curPeriod {
			return false
		}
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
			if len(ps.known) >= MaxTenantsPerPeriod {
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
		Committed:         sample.Committed,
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
	if entry.Committed {
		delta.TxCommitCount = 1
	} else {
		delta.TxAbortCount = 1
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
	var purged []keyspace.Tenant
	for _, m := range muts {
		dr, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		if tn, matched := purgedTenantOfRange(dr); matched {
			purged = append(purged, tn)
		}
	}
	now := s.clk.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.withTerm(func(t *tenantLeaderTerm) {
		for _, tn := range purged {
			t.recordPurgeLocked(tn, lsn, now)
		}
		if f, ok := t.chunk.(tenantChunkInFlight); ok && matchesFlushMutations(f.puts, muts) {
			s.retired = append(s.retired, tenantRetiredFlush{
				appliedLSN: lsn,
				deltas:     f.deltas,
			})
			t.chunk = tenantChunkIdle{}
		}
	})
	s.pruneRetiredLocked(applied)
}

func (s *tenantShardState) pruneRetiredLocked(applied logentry.LSN) {
	if len(s.retired) == 0 {
		return
	}
	minFloor := applied
	for _, pin := range s.readers {
		if pin.floorLSN < minFloor {
			minFloor = pin.floorLSN
		}
	}
	s.retired = slices.DeleteFunc(s.retired, func(r tenantRetiredFlush) bool {
		return r.appliedLSN <= minFloor
	})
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
		count = min(uint64(len(ps.known)), MaxTenantsPerPeriod)
	}
	total := t.persistedBytes + t.unsavedBytesLocked()
	return metrics.TenantStats{
		ShardID:       s.cfg.ID,
		PeriodTenants: count,
		Bytes:         uint64(max(0, total)),
	}, true
}
