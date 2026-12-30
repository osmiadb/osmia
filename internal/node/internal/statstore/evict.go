package statstore

import (
	"bytes"
	"context"
	"errors"
	"maps"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

func (s *shardState) ensureLoadedFromView(tid termID, view View, curPeriod ids.StatsPeriodStart) (stale bool, err error) {
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVis, err := loadMinVisible(view, minVisKey)
	if err != nil {
		return false, err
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
				set[pairKeyOf(sh)] = struct{}{}
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}

	deletablePeriod := s.deletablePeriod()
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
		if needDelete || t.hasEvictableLocked(curPeriod, deletablePeriod) {
			t.needEvict = true
		}
	})
	s.mu.Unlock()
	return !matched, nil
}

func (s *shardState) evictStep(ctx context.Context, tid termID, nextTick background.Next) (background.Next, error) {
	curPeriod := s.currentPeriod()
	deletablePeriod := s.deletablePeriod()
	view, err := s.cfg.OpenView()
	if err != nil {
		return nextTick, err
	}
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	viewMinVis, err := loadMinVisible(view, minVisKey)
	if err != nil {
		return nextTick, errors.Join(err, view.Close())
	}

	s.mu.Lock()
	var (
		targetMinVis opt.Val[ids.StatsPeriodStart]
		curMinVis    opt.Val[ids.StatsPeriodStart]
	)
	matched := s.withTermID(tid, func(t *leaderTerm) {
		t.advanceMinVisibleLocked(viewMinVis, t.discardBeforeLocked)
		targetMinVis = t.computeEvictionTargetLocked(curPeriod, deletablePeriod)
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
			t.advanceMinVisibleLocked(opt.Some(target), t.discardBeforeLocked)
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
		afterDeletable := s.deletablePeriod()
		s.mu.Lock()
		var more bool
		s.withTermID(tid, func(t *leaderTerm) {
			t.needEvict = t.hasEvictableLocked(afterPeriod, afterDeletable)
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
	afterDeletable := s.deletablePeriod()
	s.mu.Lock()
	var more bool
	s.withTermID(tid, func(t *leaderTerm) {
		for _, d := range dels {
			t.addPeriodBytesLocked(d.period, -d.bytes)
		}
		more = len(dels) == EvictMaxKeys || t.hasEvictableLocked(afterPeriod, afterDeletable)
		t.needEvict = more
	})
	s.mu.Unlock()
	if more {
		return background.Next{More: true}, nil
	}
	return nextTick, nil
}
