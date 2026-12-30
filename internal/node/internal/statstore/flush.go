package statstore

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func (s *shardState) flushStep(ctx context.Context) (background.Next, error) {
	var batch []deltaItem
	return s.runFlushStep(ctx, flushStepHooks[leaderTerm]{
		load: s.ensureLoadedFromView,
		discardOld: func(t *leaderTerm, curPeriod ids.StatsPeriodStart) {
			t.discardFinishedLocked(curPeriod)
		},
		trySwapAndTake: func(t *leaderTerm, now time.Duration, doSwap bool) (opt.Val[flushID], bool, error) {
			if _, idle := t.chunk.(chunkIdle); !idle {
				return opt.None[flushID](), false, nil
			}
			if len(t.swapped) == 0 && doSwap {
				if len(t.pending) > 0 {
					items := make([]deltaItem, 0, len(t.pending))
					for bk, val := range t.pending {
						enc, err := keyspace.EncodeStatementStatsKey(bk)
						if err != nil {
							return opt.None[flushID](), true, err
						}
						items = append(items, deltaItem{key: bk, rawKey: enc, val: val})
					}
					clear(t.pending)
					t.pendingBytes = 0
					slices.SortFunc(items, func(a, b deltaItem) int {
						return bytes.Compare(a.rawKey, b.rawKey)
					})
					t.swapped = items
				}
				t.nextFlush = now + FlushInterval
			}
			if len(t.swapped) == 0 {
				return opt.None[flushID](), true, nil
			}
			takeN := min(len(t.swapped), FlushMaxKeys)
			batch = slices.Clone(t.swapped[:takeN])
			if takeN == len(t.swapped) {
				t.swapped = nil
			} else {
				t.swapped = slices.Clone(t.swapped[takeN:])
			}
			s.nextFlushID++
			id := s.nextFlushID
			t.chunk = chunkBuilding{id: id, items: batch}
			return opt.Some(id), true, nil
		},
		flushChunk: func(ctx context.Context, tid termID, fid flushID, nextTick background.Next) (background.Next, error) {
			return s.flushOneChunk(ctx, tid, fid, batch, nextTick)
		},
		evict: s.evictStep,
	})
}

type flushPlan struct {
	snapLSN        logentry.LSN
	catVer         logentry.LSN
	minVisKey      []byte
	minVis         opt.Val[ids.StatsPeriodStart]
	excess         []deltaItem
	mergedDeltas   map[keyspace.StatementStatsKey]keyspace.StatementStatsValue
	rawKeys        map[keyspace.StatementStatsKey][]byte
	putByKey       map[string][]byte
	persistedCache map[string][]byte
	deltaBytes     map[ids.StatsPeriodStart]int64
	addedPairs     map[ids.StatsPeriodStart][]pairKey
	overflowed     bool
}

func (s *shardState) flushOneChunk(ctx context.Context, tid termID, fid flushID, batch []deltaItem, nextTick background.Next) (background.Next, error) {
	view, err := s.cfg.OpenView()
	if err != nil {
		s.restoreBuildingToSwapped(tid, fid, batch)
		return nextTick, err
	}
	plan, perr := s.planFlushChunk(tid, view, batch)
	perr = errors.Join(perr, view.Close())
	if perr != nil {
		s.restoreBuildingToSwapped(tid, fid, batch)
		return nextTick, perr
	}
	if plan.overflowed && testport.Enabled {
		testport.Scene(testport.StatementStatsOverflowOther)
	}
	if len(plan.putByKey) == 0 {
		s.finishEmptyFlush(tid, fid, plan)
		return s.nextAfterFlush(tid, nextTick, func(t *leaderTerm) bool { return len(t.swapped) > 0 }), nil
	}

	switch s.transitionBuildingToInFlight(tid, fid, batch, plan) {
	case buildTransitionProceed:
	case buildTransitionDiskFullActive, buildTransitionSkipped:
		return nextTick, nil
	case buildTransitionDiskFullCleared:
		return background.Next{More: true}, nil
	}

	reads, writes, muts := buildFlushCommitOps(plan)
	aborted, err := s.commitOps(ctx, tid, plan.snapLSN, plan.catVer, reads, writes, muts)
	if aborted || err != nil {
		return s.handleFlushFailure(ctx, tid, fid, aborted, err, nextTick, s.mergeInFlightBack)
	}

	s.applyFlushSuccess(tid, plan)
	if testport.Enabled {
		testport.Scene(testport.StatementStatsFlushed)
	}
	return s.nextAfterFlush(tid, nextTick, func(t *leaderTerm) bool { return len(t.swapped) > 0 }), nil
}

func (s *shardState) planFlushChunk(tid termID, view View, batch []deltaItem) (flushPlan, error) {
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVis, err := loadMinVisible(view, minVisKey)
	if err != nil {
		return flushPlan{}, err
	}

	s.mu.Lock()
	persistedSnap := make(map[ids.StatsPeriodStart]map[pairKey]struct{}, 2)
	if t, ok := s.term.Get(); ok && t.id == tid {
		for _, it := range batch {
			if _, seen := persistedSnap[it.key.PeriodStart]; !seen {
				if pp := t.pairs[it.key.PeriodStart]; pp != nil {
					persistedSnap[it.key.PeriodStart] = maps.Clone(pp.persisted)
				} else {
					persistedSnap[it.key.PeriodStart] = nil
				}
			}
		}
	}
	s.mu.Unlock()

	plan := flushPlan{
		snapLSN:        snapLSN,
		catVer:         catVer,
		minVisKey:      minVisKey,
		minVis:         minVis,
		mergedDeltas:   make(map[keyspace.StatementStatsKey]keyspace.StatementStatsValue, len(batch)),
		rawKeys:        make(map[keyspace.StatementStatsKey][]byte, len(batch)),
		putByKey:       make(map[string][]byte, len(batch)),
		persistedCache: make(map[string][]byte, len(batch)),
		deltaBytes:     make(map[ids.StatsPeriodStart]int64),
		addedPairs:     make(map[ids.StatsPeriodStart][]pairKey),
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
		if hasMV && it.key.PeriodStart < mv {
			continue
		}
		targetKey := it.key
		targetRaw := it.rawKey
		targetVal := it.val

		oldRaw, hasOld, gerr := loadPersisted(targetRaw)
		if gerr != nil {
			return flushPlan{}, gerr
		}
		var (
			newPair    pairKey
			hasNewPair bool
			pset       map[pairKey]struct{}
		)
		if sh, isShape := targetKey.Row.(keyspace.StatementStatsShape); isShape && !hasOld {
			pset = persistedSnap[targetKey.PeriodStart]
			if pset == nil {
				pset = make(map[pairKey]struct{})
				persistedSnap[targetKey.PeriodStart] = pset
			}
			pk := pairKeyOf(sh)
			if _, ok := pset[pk]; !ok {
				if len(pset) >= s.maxPairs {
					targetKey = otherKeyOf(targetKey)
					targetRaw, err = keyspace.EncodeStatementStatsKey(targetKey)
					if err != nil {
						return flushPlan{}, err
					}
					targetVal.Statement = opt.None[string]()
					targetVal.StatementTruncated = false
					plan.overflowed = true
					oldRaw, hasOld, gerr = loadPersisted(targetRaw)
					if gerr != nil {
						return flushPlan{}, gerr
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
				return flushPlan{}, err
			}
		}
		curDelta := sysview.MergeStatementStatsValue(plan.mergedDeltas[targetKey], targetVal)
		mergedVal := sysview.MergeStatementStatsValue(base, curDelta)
		encVal, eerr := keyspace.EncodeStatementStatsValue(mergedVal)
		if eerr != nil {
			return flushPlan{}, eerr
		}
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
		if hasNewPair {
			pset[newPair] = struct{}{}
			plan.addedPairs[targetKey.PeriodStart] = append(plan.addedPairs[targetKey.PeriodStart], newPair)
		}
		chunkBytes = chunkBytes - oldPutLen + entryBytes
		plan.mergedDeltas[targetKey] = curDelta
		plan.rawKeys[targetKey] = targetRaw
		plan.putByKey[kStr] = encVal
	}
	return plan, nil
}

func buildFlushCommitOps(plan flushPlan) (reads, writes []commitrequest.Range, muts []logentry.Mutation) {
	sortedKeys := make([]keyspace.StatementStatsKey, 0, len(plan.mergedDeltas))
	for bk := range plan.mergedDeltas {
		sortedKeys = append(sortedKeys, bk)
	}
	slices.SortFunc(sortedKeys, func(a, b keyspace.StatementStatsKey) int {
		return bytes.Compare(plan.rawKeys[a], plan.rawKeys[b])
	})
	reads = make([]commitrequest.Range, 0, len(sortedKeys)+1)
	reads = append(reads, commitrequest.Point(plan.minVisKey))
	writes = make([]commitrequest.Range, 0, len(sortedKeys))
	muts = make([]logentry.Mutation, 0, len(sortedKeys))
	for _, bk := range sortedKeys {
		raw := plan.rawKeys[bk]
		encVal := plan.putByKey[string(raw)]
		oldLen := int64(0)
		if prev := plan.persistedCache[string(raw)]; prev != nil {
			oldLen = int64(len(raw) + len(prev))
		}
		plan.deltaBytes[bk.PeriodStart] += int64(len(raw)+len(encVal)) - oldLen
		reads = append(reads, commitrequest.Point(raw))
		writes = append(writes, commitrequest.Point(raw))
		muts = append(muts, logentry.TablePut{Key: raw, Value: encVal})
	}
	return reads, writes, muts
}

func (s *shardState) restoreBuildingToSwapped(tid termID, fid flushID, batch []deltaItem) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *leaderTerm) {
		cb, ok := t.chunk.(chunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		t.chunk = chunkIdle{}
		isDiskFull := s.disk.Full()
		if isDiskFull {
			if curPeriod != t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
		} else if curPeriod < t.diskFullCut {
			t.diskFullCut = curPeriod
		}
		kept := make([]deltaItem, 0, len(batch))
		for _, it := range batch {
			if isDiskFull && it.key.PeriodStart < curPeriod {
				continue
			}
			if t.isHiddenLocked(it.key.PeriodStart) {
				continue
			}
			kept = append(kept, it)
		}
		if len(kept) > 0 {
			t.swapped = append(kept, t.swapped...)
		}
		t.prunePairsLocked(curPeriod)
	})
	s.mu.Unlock()
}

func (s *shardState) finishEmptyFlush(tid termID, fid flushID, plan flushPlan) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *leaderTerm) {
		cb, ok := t.chunk.(chunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		t.advanceMinVisibleLocked(plan.minVis, t.discardBeforeLocked)
		if len(plan.excess) > 0 {
			t.swapped = append(slices.Clone(plan.excess), t.swapped...)
		}
		t.chunk = chunkIdle{}
		t.prunePairsLocked(curPeriod)
	})
	s.mu.Unlock()
}

func (s *shardState) transitionBuildingToInFlight(tid termID, fid flushID, batch []deltaItem, plan flushPlan) buildTransition {
	curPeriod := s.currentPeriod()
	outcome := buildTransitionSkipped
	s.mu.Lock()
	s.withTermID(tid, func(t *leaderTerm) {
		cb, ok := t.chunk.(chunkBuilding)
		if !ok || cb.id != fid {
			return
		}
		t.advanceMinVisibleLocked(plan.minVis, t.discardBeforeLocked)
		if s.disk.Full() {
			if curPeriod != t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
			for _, it := range batch {
				if it.key.PeriodStart < curPeriod || t.isHiddenLocked(it.key.PeriodStart) {
					continue
				}
				t.addPendingLocked(it.key, it.val)
			}
			t.chunk = chunkIdle{}
			t.prunePairsLocked(curPeriod)
			outcome = buildTransitionDiskFullActive
			return
		}
		if curPeriod < t.diskFullCut {
			t.diskFullCut = curPeriod
		}
		hasCutItem := false
		for _, it := range batch {
			if it.key.PeriodStart < t.diskFullCut {
				hasCutItem = true
				break
			}
		}
		if hasCutItem {
			for _, it := range batch {
				if t.isHiddenLocked(it.key.PeriodStart) {
					continue
				}
				t.addPendingLocked(it.key, it.val)
			}
			t.chunk = chunkIdle{}
			t.prunePairsLocked(curPeriod)
			outcome = buildTransitionDiskFullCleared
			return
		}
		if len(plan.excess) > 0 {
			t.swapped = append(slices.Clone(plan.excess), t.swapped...)
		}
		t.chunk = chunkInFlight{
			id:     fid,
			deltas: plan.mergedDeltas,
			puts:   plan.putByKey,
		}
		outcome = buildTransitionProceed
	})
	s.mu.Unlock()
	return outcome
}

func (s *shardState) applyFlushSuccess(tid termID, plan flushPlan) {
	curPeriod := s.currentPeriod()
	deletablePeriod := s.deletablePeriod()
	s.mu.Lock()
	s.withTermID(tid, func(t *leaderTerm) {
		for p, d := range plan.deltaBytes {
			t.addPeriodBytesLocked(p, d)
		}
		for p, pks := range plan.addedPairs {
			pp := t.periodPairsOf(p)
			for _, pk := range pks {
				pp.persisted[pk] = struct{}{}
			}
		}
		t.prunePairsLocked(curPeriod)
		if t.hasEvictableLocked(curPeriod, deletablePeriod) {
			t.needEvict = true
		}
	})
	s.mu.Unlock()
}

func (s *shardState) mergeInFlightBack(tid termID, fid flushID, curPeriod ids.StatsPeriodStart, errIsDiskFull bool) bool {
	var isDiskFull bool
	s.mu.Lock()
	isDiskFull = s.disk.Full() || errIsDiskFull
	s.withTermID(tid, func(t *leaderTerm) {
		f, ok := t.chunk.(chunkInFlight)
		if !ok || f.id != fid {
			return
		}
		t.chunk = chunkIdle{}
		if isDiskFull {
			if curPeriod != t.diskFullCut {
				t.discardFinishedLocked(curPeriod)
			}
		} else if curPeriod < t.diskFullCut {
			t.diskFullCut = curPeriod
		}
		t.mergeDeltasBackLocked(f.deltas, curPeriod, isDiskFull)
		t.prunePairsLocked(curPeriod)
	})
	s.mu.Unlock()
	return isDiskFull
}
