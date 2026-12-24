package statstore

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (s *tenantShardState) flushStep(ctx context.Context) (background.Next, error) {
	now := s.clk.Now()
	defaultTick := background.Next{At: now.Add(FlushInterval)}
	s.mu.Lock()
	t, ok := s.term.Get()
	if !ok {
		s.mu.Unlock()
		return defaultTick, nil
	}
	tid := t.id
	loaded := t.loaded
	s.mu.Unlock()

	curPeriod := s.currentPeriod()
	if !loaded {
		view, err := s.cfg.OpenView()
		if err != nil {
			return defaultTick, err
		}
		stale, lerr := s.ensureLoadedFromView(tid, view, curPeriod)
		lerr = errors.Join(lerr, view.Close())
		if lerr != nil {
			return defaultTick, lerr
		}
		if stale {
			return background.Next{More: true}, nil
		}
	}

	var (
		batch    []tenantDeltaItem
		fid      opt.Val[flushID]
		doEvict  bool
		skipTick bool
		nextTick = defaultTick
		encErr   error
	)
	s.mu.Lock()
	valid := s.withTermID(tid, func(t *tenantLeaderTerm) {
		if s.disk.Full() {
			if curPeriod > t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
			skipTick = true
			return
		}
		if _, idle := t.chunk.(tenantChunkIdle); !idle {
			nextTick = nextIdleTick(now, t.nextFlush)
			skipTick = true
			return
		}
		if len(t.swapped) == 0 && !now.Before(t.nextFlush) {
			if len(t.pending) > 0 {
				items := make([]tenantDeltaItem, 0, len(t.pending))
				for k, val := range t.pending {
					enc, err := keyspace.EncodeTenantStatsRowKey(k.toRow())
					if err != nil {
						encErr = err
						return
					}
					items = append(items, tenantDeltaItem{key: k, rawKey: enc, val: val})
				}
				clear(t.pending)
				t.pendingBytes = 0
				slices.SortFunc(items, func(a, b tenantDeltaItem) int {
					return bytes.Compare(a.rawKey, b.rawKey)
				})
				t.swapped = items
			}
			t.nextFlush = now.Add(FlushInterval)
			t.prunePurgedLocked(now)
		}
		if t.hasEvictableLocked(curPeriod) {
			t.needEvict = true
		}
		nextTick = nextIdleTick(now, t.nextFlush)
		if len(t.swapped) > 0 {
			takeN := min(len(t.swapped), FlushMaxKeys)
			batch = slices.Clone(t.swapped[:takeN])
			if takeN == len(t.swapped) {
				t.swapped = nil
			} else {
				t.swapped = slices.Clone(t.swapped[takeN:])
			}
			s.nextFlushID++
			id := s.nextFlushID
			fid = opt.Some(id)
			t.chunk = tenantChunkBuilding{id: id, items: batch}
			return
		}
		if t.needEvict {
			doEvict = true
		}
	})
	s.mu.Unlock()

	if encErr != nil {
		return nextTick, encErr
	}
	if !valid || skipTick {
		return nextTick, nil
	}
	if id, ok := fid.Get(); ok {
		return s.flushOneChunk(ctx, tid, id, batch, nextTick)
	}
	if doEvict {
		return s.evictStep(ctx, tid, nextTick)
	}
	return nextTick, nil
}

type tenantFlushPlan struct {
	snapLSN        logentry.LSN
	catVer         logentry.LSN
	waitPurgeLSN   logentry.LSN
	minVisKey      []byte
	minVis         opt.Val[ids.StatsPeriodStart]
	excess         []tenantDeltaItem
	mergedDeltas   map[tenantDeltaKey]keyspace.TenantStatsValue
	rawKeys        map[tenantDeltaKey][]byte
	putByKey       map[string][]byte
	persistedCache map[string][]byte
	deltaBytes     map[ids.StatsPeriodStart]int64
	addedTenants   map[ids.StatsPeriodStart][]keyspace.Tenant
	overflowed     bool
}

func (s *tenantShardState) flushOneChunk(ctx context.Context, tid termID, fid flushID, batch []tenantDeltaItem, nextTick background.Next) (background.Next, error) {
	view, err := s.cfg.OpenView()
	if err != nil {
		s.restoreBuildingToSwapped(tid, fid, batch)
		return nextTick, err
	}
	plan, perr := s.planFlushChunk(tid, fid, view, batch)
	perr = errors.Join(perr, view.Close())
	if perr != nil {
		s.restoreBuildingToSwapped(tid, fid, batch)
		return nextTick, perr
	}
	if plan.waitPurgeLSN > 0 {
		s.restoreBuildingToSwapped(tid, fid, batch)
		if werr := s.waitApplied(ctx, plan.waitPurgeLSN); werr != nil {
			return nextTick, werr
		}
		return background.Next{More: true}, nil
	}
	if plan.overflowed && testport.Enabled {
		testport.Scene(testport.TenantStatsOverflowOther)
	}
	if len(plan.putByKey) == 0 {
		s.finishEmptyFlush(tid, fid, plan)
		return s.nextAfterFlush(tid, nextTick), nil
	}

	switch s.transitionBuildingToInFlight(tid, fid, batch, plan) {
	case buildTransitionProceed:
	case buildTransitionDiskFullActive, buildTransitionSkipped:
		return nextTick, nil
	case buildTransitionDiskFullCleared:
		return background.Next{More: true}, nil
	}

	reads, writes, muts := buildTenantFlushCommitOps(plan)
	aborted, err := s.commitOps(ctx, tid, plan.snapLSN, plan.catVer, reads, writes, muts)
	if aborted || err != nil {
		return s.handleFlushFailure(ctx, tid, fid, aborted, err, nextTick)
	}

	s.applyFlushSuccess(tid, plan)
	if testport.Enabled {
		testport.Scene(testport.TenantStatsFlushed)
	}
	return s.nextAfterFlush(tid, nextTick), nil
}

func (s *tenantShardState) planFlushChunk(tid termID, fid flushID, view View, batch []tenantDeltaItem) (tenantFlushPlan, error) {
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.TenantStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, err := view.Get(minVisKey)
	if err != nil {
		return tenantFlushPlan{}, err
	}
	var minVis opt.Val[ids.StatsPeriodStart]
	if hasMinVis {
		mv, derr := keyspace.DecodeStatsPeriodValue(minVisRaw)
		if derr != nil {
			return tenantFlushPlan{}, derr
		}
		minVis = opt.Some(mv)
	}

	s.mu.Lock()
	persistedSnap := make(map[ids.StatsPeriodStart]map[keyspace.Tenant]struct{}, 2)
	var purgedSnap map[keyspace.Tenant]purgeRecord
	var liveInBuilding map[tenantDeltaKey]struct{}
	var waitPurgeLSN logentry.LSN
	if t, ok := s.term.Get(); ok && t.id == tid {
		if cb, isB := t.chunk.(tenantChunkBuilding); isB && cb.id == fid && len(t.purgedAt) > 0 {
			liveInBuilding = make(map[tenantDeltaKey]struct{}, len(cb.items))
			for _, it := range cb.items {
				liveInBuilding[it.key] = struct{}{}
			}
		}
		for _, it := range batch {
			if _, seen := persistedSnap[it.key.period]; !seen {
				if ps := t.tenants[it.key.period]; ps != nil {
					persistedSnap[it.key.period] = maps.Clone(ps.persisted)
				} else {
					persistedSnap[it.key.period] = nil
				}
			}
			if it.key.tenant.HasTenant() {
				if rec, p := t.purgedAt[it.key.tenant]; p {
					if purgedSnap == nil {
						purgedSnap = make(map[keyspace.Tenant]purgeRecord)
					}
					purgedSnap[it.key.tenant] = rec
					if _, stillLive := liveInBuilding[it.key]; stillLive && snapLSN < rec.lsn {
						waitPurgeLSN = max(waitPurgeLSN, rec.lsn)
					}
				}
			}
		}
	}
	s.mu.Unlock()
	if waitPurgeLSN > 0 {
		return tenantFlushPlan{waitPurgeLSN: waitPurgeLSN}, nil
	}

	plan := tenantFlushPlan{
		snapLSN:        snapLSN,
		catVer:         catVer,
		minVisKey:      minVisKey,
		minVis:         minVis,
		mergedDeltas:   make(map[tenantDeltaKey]keyspace.TenantStatsValue, len(batch)),
		rawKeys:        make(map[tenantDeltaKey][]byte, len(batch)),
		putByKey:       make(map[string][]byte, len(batch)),
		persistedCache: make(map[string][]byte, len(batch)),
		deltaBytes:     make(map[ids.StatsPeriodStart]int64),
		addedTenants:   make(map[ids.StatsPeriodStart][]keyspace.Tenant),
	}

	loadPersisted := func(raw []byte) ([]byte, bool, error) {
		kStr := string(raw)
		if cached, ok := plan.persistedCache[kStr]; ok {
			return cached, cached != nil, nil
		}
		v, found, gerr := view.Get(raw)
		if gerr != nil {
			return nil, false, gerr
		}
		var cloned []byte
		if found {
			cloned = bytes.Clone(v)
		}
		plan.persistedCache[kStr] = cloned
		return cloned, found, nil
	}

	mv, hasMV := minVis.Get()
	var chunkBytes int
	for i, it := range batch {
		if hasMV && it.key.period < mv {
			continue
		}
		if it.key.tenant.HasTenant() {
			if rec, ok := purgedSnap[it.key.tenant]; ok && snapLSN < rec.lsn {
				continue
			}
		}
		targetKey := it.key
		targetRaw := it.rawKey
		targetVal := it.val

		oldRaw, hasOld, gerr := loadPersisted(targetRaw)
		if gerr != nil {
			return tenantFlushPlan{}, gerr
		}
		var (
			newTenant    keyspace.Tenant
			hasNewTenant bool
			pset         map[keyspace.Tenant]struct{}
		)
		if !s.cfg.IsGlobal && targetKey.tenant.HasTenant() && !hasOld {
			pset = persistedSnap[targetKey.period]
			if pset == nil {
				pset = make(map[keyspace.Tenant]struct{})
				persistedSnap[targetKey.period] = pset
			}
			if _, ok := pset[targetKey.tenant]; !ok {
				if len(pset) >= MaxTenantsPerPeriod {
					targetKey = tenantDeltaKey{tenant: keyspace.NoTenant(), isOther: true, period: targetKey.period}
					targetRaw, err = keyspace.EncodeTenantStatsRowKey(targetKey.toRow())
					if err != nil {
						return tenantFlushPlan{}, err
					}
					plan.overflowed = true
					oldRaw, hasOld, gerr = loadPersisted(targetRaw)
					if gerr != nil {
						return tenantFlushPlan{}, gerr
					}
				} else {
					newTenant = targetKey.tenant
					hasNewTenant = true
				}
			}
		}

		var base keyspace.TenantStatsValue
		if hasOld {
			base, err = keyspace.DecodeTenantStatsValue(oldRaw)
			if err != nil {
				return tenantFlushPlan{}, err
			}
		}
		curDelta := sysview.MergeTenantStatsValue(plan.mergedDeltas[targetKey], targetVal)
		mergedVal := sysview.MergeTenantStatsValue(base, curDelta)
		encVal := keyspace.EncodeTenantStatsValue(mergedVal)
		kStr := string(targetRaw)
		oldPutLen := 0
		if prevPut, exists := plan.putByKey[kStr]; exists {
			oldPutLen = len(targetRaw) + len(prevPut)
		}
		entryBytes := len(targetRaw) + len(encVal)
		if len(plan.putByKey) > 0 && chunkBytes-oldPutLen+entryBytes > FlushMaxBytes {
			plan.excess = batch[i:]
			break
		}
		if hasNewTenant {
			pset[newTenant] = struct{}{}
			plan.addedTenants[targetKey.period] = append(plan.addedTenants[targetKey.period], newTenant)
		}
		chunkBytes = chunkBytes - oldPutLen + entryBytes
		plan.mergedDeltas[targetKey] = curDelta
		plan.rawKeys[targetKey] = targetRaw
		plan.putByKey[kStr] = encVal
	}
	return plan, nil
}

func buildTenantFlushCommitOps(plan tenantFlushPlan) (reads, writes []commitrequest.Range, muts []logentry.Mutation) {
	sortedKeys := make([]tenantDeltaKey, 0, len(plan.mergedDeltas))
	for k := range plan.mergedDeltas {
		sortedKeys = append(sortedKeys, k)
	}
	slices.SortFunc(sortedKeys, func(a, b tenantDeltaKey) int {
		return bytes.Compare(plan.rawKeys[a], plan.rawKeys[b])
	})
	reads = make([]commitrequest.Range, 0, len(sortedKeys)+1)
	reads = append(reads, commitrequest.Point(plan.minVisKey))
	writes = make([]commitrequest.Range, 0, len(sortedKeys))
	muts = make([]logentry.Mutation, 0, len(sortedKeys))
	for _, k := range sortedKeys {
		raw := plan.rawKeys[k]
		encVal := plan.putByKey[string(raw)]
		oldLen := int64(0)
		if prev := plan.persistedCache[string(raw)]; prev != nil {
			oldLen = int64(len(raw) + len(prev))
		}
		plan.deltaBytes[k.period] += int64(len(raw)+len(encVal)) - oldLen
		reads = append(reads, commitrequest.Point(raw))
		writes = append(writes, commitrequest.Point(raw))
		muts = append(muts, logentry.TablePut{Key: raw, Value: encVal})
	}
	return reads, writes, muts
}

func filterLiveFromBuilding(t *tenantLeaderTerm, cb tenantChunkBuilding, items []tenantDeltaItem) []tenantDeltaItem {
	if len(t.purgedAt) == 0 || len(items) == 0 {
		return items
	}
	live := make(map[tenantDeltaKey]struct{}, len(cb.items))
	for _, it := range cb.items {
		live[it.key] = struct{}{}
	}
	out := make([]tenantDeltaItem, 0, len(items))
	for _, it := range items {
		if _, ok := live[it.key]; ok {
			out = append(out, it)
		}
	}
	return out
}

func (s *tenantShardState) restoreBuildingToSwapped(tid termID, fid flushID, batch []tenantDeltaItem) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		cb, ok := t.chunk.(tenantChunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		live := filterLiveFromBuilding(t, cb, batch)
		t.chunk = tenantChunkIdle{}
		isDiskFull := s.disk.Full()
		if isDiskFull && curPeriod > t.diskFullCut {
			t.discardFinishedLocked(curPeriod)
		}
		kept := make([]tenantDeltaItem, 0, len(live))
		for _, it := range live {
			if isDiskFull && it.key.period < curPeriod {
				continue
			}
			if t.isHiddenLocked(it.key.period) {
				continue
			}
			kept = append(kept, it)
		}
		if len(kept) > 0 {
			t.swapped = append(kept, t.swapped...)
		}
		t.pruneTenantsLocked(curPeriod)
	})
	s.mu.Unlock()
}

func (s *tenantShardState) finishEmptyFlush(tid termID, fid flushID, plan tenantFlushPlan) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		cb, ok := t.chunk.(tenantChunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		t.advanceMinVisibleLocked(plan.minVis)
		if excess := filterLiveFromBuilding(t, cb, plan.excess); len(excess) > 0 {
			t.swapped = append(slices.Clone(excess), t.swapped...)
		}
		t.chunk = tenantChunkIdle{}
		t.pruneTenantsLocked(curPeriod)
	})
	s.mu.Unlock()
}

func (s *tenantShardState) transitionBuildingToInFlight(tid termID, fid flushID, batch []tenantDeltaItem, plan tenantFlushPlan) buildTransition {
	curPeriod := s.currentPeriod()
	outcome := buildTransitionSkipped
	s.mu.Lock()
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		cb, ok := t.chunk.(tenantChunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		live := filterLiveFromBuilding(t, cb, batch)
		t.advanceMinVisibleLocked(plan.minVis)
		if s.disk.Full() {
			if curPeriod > t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
			for _, it := range live {
				if it.key.period < curPeriod || t.isHiddenLocked(it.key.period) {
					continue
				}
				t.addPendingLocked(it.key, it.val)
			}
			t.chunk = tenantChunkIdle{}
			t.pruneTenantsLocked(curPeriod)
			outcome = buildTransitionDiskFullActive
			return
		}
		for _, it := range live {
			if it.key.period < t.diskFullCut {
				for _, b := range live {
					if t.isHiddenLocked(b.key.period) {
						continue
					}
					t.addPendingLocked(b.key, b.val)
				}
				t.chunk = tenantChunkIdle{}
				t.pruneTenantsLocked(curPeriod)
				outcome = buildTransitionDiskFullCleared
				return
			}
		}
		if excess := filterLiveFromBuilding(t, cb, plan.excess); len(excess) > 0 {
			t.swapped = append(slices.Clone(excess), t.swapped...)
		}
		t.chunk = tenantChunkInFlight{
			id:      fid,
			snapLSN: plan.snapLSN,
			deltas:  plan.mergedDeltas,
			puts:    plan.putByKey,
		}
		outcome = buildTransitionProceed
	})
	s.mu.Unlock()
	return outcome
}

func (s *tenantShardState) applyFlushSuccess(tid termID, plan tenantFlushPlan) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		for p, d := range plan.deltaBytes {
			t.periodBytes[p] += d
			t.persistedBytes += d
		}
		for p, tns := range plan.addedTenants {
			ps := t.periodSetOf(p)
			for _, tn := range tns {
				ps.persisted[tn] = struct{}{}
			}
		}
		t.pruneTenantsLocked(curPeriod)
		if t.hasEvictableLocked(curPeriod) {
			t.needEvict = true
		}
	})
	s.mu.Unlock()
}

func (s *tenantShardState) commitOps(ctx context.Context, tid termID, snapLSN, catVer logentry.LSN, reads, writes []commitrequest.Range, muts []logentry.Mutation) (aborted bool, err error) {
	_, err = (shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) {
			if !s.isCurrentTerm(tid) {
				return nil, dberr.New(reasons.LeaderUnavailable, "the tenant_stats leadership term ended")
			}
			return s.cfg.Leading()
		},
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
	return aborted, err
}

func (s *tenantShardState) handleFlushFailure(ctx context.Context, tid termID, fid flushID, aborted bool, err error, nextTick background.Next) (background.Next, error) {
	curPeriod := s.currentPeriod()
	errIsDiskFull := false
	if !aborted {
		switch classifyCommitErr(ctx, err) {
		case commitErrDiskFull:
			errIsDiskFull = true
		case commitErrLeaderUnavailable:
			s.mergeInFlightBack(tid, fid, curPeriod, false)
			return nextTick, nil
		case commitErrUnknown:
			return nextTick, nil
		case commitErrCanceled:
			return nextTick, ctx.Err()
		case commitErrFatal:
			return nextTick, err
		}
	}
	isDiskFull := s.mergeInFlightBack(tid, fid, curPeriod, errIsDiskFull)
	if isDiskFull {
		return nextTick, nil
	}
	return background.Next{More: true}, nil
}

func (s *tenantShardState) mergeInFlightBack(tid termID, fid flushID, curPeriod ids.StatsPeriodStart, errIsDiskFull bool) bool {
	var isDiskFull bool
	s.mu.Lock()
	isDiskFull = s.disk.Full() || errIsDiskFull
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		f, ok := t.chunk.(tenantChunkInFlight)
		if !ok || f.id != fid {
			return
		}
		t.chunk = tenantChunkIdle{}
		if isDiskFull && curPeriod > t.diskFullCut {
			t.discardFinishedLocked(curPeriod)
		}
		t.mergeDeltasBackLocked(f.snapLSN, f.deltas, curPeriod, isDiskFull)
		t.pruneTenantsLocked(curPeriod)
	})
	s.mu.Unlock()
	return isDiskFull
}

func (s *tenantShardState) nextAfterFlush(tid termID, nextTick background.Next) background.Next {
	s.mu.Lock()
	var more bool
	if t, ok := s.term.Get(); ok && t.id == tid {
		more = len(t.swapped) > 0 || t.needEvict
	}
	s.mu.Unlock()
	if more {
		return background.Next{More: true}
	}
	return nextTick
}

func (s *tenantShardState) waitApplied(ctx context.Context, lsn logentry.LSN) error {
	var stopped <-chan struct{}
	if s.cfg.Stopped != nil {
		stopped = s.cfg.Stopped()
	}
	select {
	case <-s.cfg.WaitApplied(lsn):
		return nil
	case <-stopped:
		return dberr.New(reasons.CommitResultUnknown, "the shard stopped while waiting for a tenant_stats commit to apply")
	case <-ctx.Done():
		return ctx.Err()
	}
}
