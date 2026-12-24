package statstore

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func (s *shardState) ensureLoadedFromView(tid termID, view View, curPeriod ids.StatsPeriodStart) (stale bool, err error) {
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, err := view.Get(minVisKey)
	if err != nil {
		return false, err
	}
	var minVis opt.Val[ids.StatsPeriodStart]
	if hasMinVis {
		mv, derr := keyspace.DecodeStatsPeriodValue(minVisRaw)
		if derr != nil {
			return false, derr
		}
		minVis = opt.Some(mv)
	}
	mv, hasMV := minVis.Get()
	periodBytes := make(map[ids.StatsPeriodStart]int64)
	persistedPairs := make(map[ids.StatsPeriodStart]map[pairKey]struct{})
	var totalBytes int64
	needDelete := false
	span := keyspace.StatementStatsSpan()
	pairCutoff := curPeriod - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	err = view.Scan(span.Start, minVisKey, func(key, value []byte) error {
		k, derr := keyspace.DecodeStatementStatsKey(key)
		if derr != nil {
			return derr
		}
		if hasMV && k.PeriodStart < mv {
			needDelete = true
			return nil
		}
		sz := int64(len(key) + len(value))
		periodBytes[k.PeriodStart] += sz
		totalBytes += sz
		if k.PeriodStart >= pairCutoff {
			if sh, ok := k.Row.(keyspace.StatementStatsShape); ok {
				set := persistedPairs[k.PeriodStart]
				if set == nil {
					set = make(map[pairKey]struct{})
					persistedPairs[k.PeriodStart] = set
				}
				var pk pairKey
				if tg, ok := sh.Tag.Get(); ok {
					pk.hasTag = true
					pk.tag = tg
				}
				pk.fingerprint = sh.Fingerprint
				set[pk] = struct{}{}
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	matched := s.withTermID(tid, func(t *leaderTerm) {
		t.minVisible = minVis
		if hasMV {
			t.discardBeforeLocked(mv)
		}
		t.periodBytes = periodBytes
		t.persistedBytes = totalBytes
		for p, pset := range persistedPairs {
			pp := t.periodPairsOf(p)
			maps.Copy(pp.persisted, pset)
			maps.Copy(pp.known, pset)
		}
		t.prunePairsLocked(curPeriod)
		t.loaded = true
		if needDelete || t.hasEvictableLocked(curPeriod) {
			t.needEvict = true
		}
	})
	s.mu.Unlock()
	return !matched, nil
}

func (t *leaderTerm) computeEvictionTargetLocked(curPeriod ids.StatsPeriodStart) opt.Val[ids.StatsPeriodStart] {
	if len(t.periodBytes) == 0 {
		return opt.None[ids.StatsPeriodStart]()
	}
	periods := make([]ids.StatsPeriodStart, 0, len(t.periodBytes))
	newest := curPeriod
	for p := range t.periodBytes {
		periods = append(periods, p)
		if p > newest {
			newest = p
		}
	}
	slices.Sort(periods)

	target := t.minVisible
	remaining := t.persistedBytes
	retMicros := RetentionPeriod.Microseconds()

	for _, p := range periods {
		if p >= curPeriod {
			break
		}
		if cur, hasCur := target.Get(); hasCur && p < cur {
			remaining -= t.periodBytes[p]
			continue
		}
		ageExpired := int64(newest-p) > retMicros
		overCap := remaining > MaxBytesPerShard
		if !ageExpired && !overCap {
			continue
		}
		target = opt.Some(p + ids.StatsPeriodStart(ids.StatsPeriodMicros))
		remaining -= t.periodBytes[p]
	}
	cand, hasTarget := target.Get()
	if !hasTarget {
		return opt.None[ids.StatsPeriodStart]()
	}
	if cur, hasCur := t.minVisible.Get(); hasCur && cand <= cur {
		return opt.None[ids.StatsPeriodStart]()
	}
	return opt.Some(cand)
}

func (t *leaderTerm) hasEvictableLocked(curPeriod ids.StatsPeriodStart) bool {
	return t.computeEvictionTargetLocked(curPeriod).IsSome()
}

func (s *shardState) handleEvictErr(ctx context.Context, aborted bool, err error, nextTick background.Next) (background.Next, error) {
	if aborted {
		return background.Next{More: true}, nil
	}
	switch classifyCommitErr(ctx, err) {
	case commitErrDidNotRun, commitErrUnknown:
		return nextTick, nil
	case commitErrCanceled:
		return nextTick, ctx.Err()
	case commitErrFatal:
		return nextTick, err
	}
	return nextTick, err
}

func (s *shardState) evictStep(ctx context.Context, tid termID, nextTick background.Next) (background.Next, error) {
	curPeriod := s.currentPeriod()
	view, err := s.cfg.OpenView()
	if err != nil {
		return nextTick, err
	}
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, err := view.Get(minVisKey)
	if err != nil {
		return nextTick, errors.Join(err, view.Close())
	}
	var viewMinVis opt.Val[ids.StatsPeriodStart]
	if hasMinVis {
		mv, derr := keyspace.DecodeStatsPeriodValue(minVisRaw)
		if derr != nil {
			return nextTick, errors.Join(derr, view.Close())
		}
		viewMinVis = opt.Some(mv)
	}

	s.mu.Lock()
	var (
		targetMinVis opt.Val[ids.StatsPeriodStart]
		curMinVis    opt.Val[ids.StatsPeriodStart]
	)
	matched := s.withTermID(tid, func(t *leaderTerm) {
		t.advanceMinVisibleLocked(viewMinVis)
		targetMinVis = t.computeEvictionTargetLocked(curPeriod)
		curMinVis = t.minVisible
	})
	s.mu.Unlock()
	if !matched {
		return nextTick, view.Close()
	}

	// Phase E1: advance and commit minVisiblePeriod BEFORE deleting any row keys.
	if target, shouldAdvance := targetMinVis.Get(); shouldAdvance {
		if cerr := view.Close(); cerr != nil {
			return nextTick, cerr
		}
		encMinVis, eerr := keyspace.EncodeStatsPeriodValue(target)
		if eerr != nil {
			return nextTick, eerr
		}
		aborted, cerr := s.commitOps(
			ctx, tid, snapLSN, catVer,
			[]commitrequest.Range{commitrequest.Point(minVisKey)},
			[]commitrequest.Range{commitrequest.Point(minVisKey)},
			[]logentry.Mutation{logentry.TablePut{Key: minVisKey, Value: encMinVis}},
		)
		if aborted || cerr != nil {
			return s.handleEvictErr(ctx, aborted, cerr, nextTick)
		}
		afterPeriod := s.currentPeriod()
		s.mu.Lock()
		s.withTermID(tid, func(t *leaderTerm) {
			t.advanceMinVisibleLocked(opt.Some(target))
			t.needEvict = true
			t.prunePairsLocked(afterPeriod)
		})
		s.mu.Unlock()
		return background.Next{More: true}, nil
	}

	mv, hasMV := curMinVis.Get()
	if !hasMV {
		if cerr := view.Close(); cerr != nil {
			return nextTick, cerr
		}
		s.mu.Lock()
		s.withTermID(tid, func(t *leaderTerm) {
			t.needEvict = false
		})
		s.mu.Unlock()
		return nextTick, nil
	}

	// Phase E2: delete row keys strictly below mv in <= EvictMaxKeys chunks.
	cutoffSpan, serr := keyspace.StatementStatsPeriodSpan(mv)
	if serr != nil {
		return nextTick, errors.Join(serr, view.Close())
	}
	baseSpan := keyspace.StatementStatsSpan()
	type delEntry struct {
		key    []byte
		period ids.StatsPeriodStart
		bytes  int64
	}
	var dels []delEntry
	errStop := errors.New("reached eviction chunk limit")
	scanErr := view.Scan(baseSpan.Start, cutoffSpan.Start, func(key, value []byte) error {
		k, derr := keyspace.DecodeStatementStatsKey(key)
		if derr != nil {
			return derr
		}
		dels = append(dels, delEntry{
			key:    bytes.Clone(key),
			period: k.PeriodStart,
			bytes:  int64(len(key) + len(value)),
		})
		if len(dels) == EvictMaxKeys {
			return errStop
		}
		return nil
	})
	if scanErr != nil && !errors.Is(scanErr, errStop) {
		return nextTick, errors.Join(scanErr, view.Close())
	}
	if cerr := view.Close(); cerr != nil {
		return nextTick, cerr
	}
	if len(dels) == 0 {
		afterPeriod := s.currentPeriod()
		s.mu.Lock()
		var more bool
		s.withTermID(tid, func(t *leaderTerm) {
			t.needEvict = t.hasEvictableLocked(afterPeriod)
			more = t.needEvict
		})
		s.mu.Unlock()
		if more {
			return background.Next{More: true}, nil
		}
		return nextTick, nil
	}

	writes := make([]commitrequest.Range, len(dels))
	muts := make([]logentry.Mutation, len(dels))
	for i, d := range dels {
		writes[i] = commitrequest.Point(d.key)
		muts[i] = logentry.TableDelete{Key: d.key}
	}
	aborted, cerr := s.commitOps(
		ctx, tid, snapLSN, catVer,
		[]commitrequest.Range{commitrequest.Point(minVisKey)},
		writes,
		muts,
	)
	if aborted || cerr != nil {
		return s.handleEvictErr(ctx, aborted, cerr, nextTick)
	}

	afterPeriod := s.currentPeriod()
	s.mu.Lock()
	var more bool
	s.withTermID(tid, func(t *leaderTerm) {
		for _, d := range dels {
			if cur, ok := t.periodBytes[d.period]; ok {
				next := cur - d.bytes
				if next <= 0 {
					delete(t.periodBytes, d.period)
					t.persistedBytes -= cur
				} else {
					t.periodBytes[d.period] = next
					t.persistedBytes -= d.bytes
				}
			}
		}
		if t.persistedBytes < 0 {
			t.persistedBytes = 0
		}
		more = len(dels) == EvictMaxKeys || t.hasEvictableLocked(afterPeriod)
		t.needEvict = more
	})
	s.mu.Unlock()
	if more {
		return background.Next{More: true}, nil
	}
	return nextTick, nil
}
