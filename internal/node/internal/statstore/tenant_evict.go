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
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

func (s *tenantShardState) ensureLoadedFromView(tid termID, view View, curPeriod ids.StatsPeriodStart) (stale bool, err error) {
	minVisKey := keyspace.TenantStatsMinVisiblePeriodKey()
	minVis, err := loadMinVisible(view, minVisKey)
	if err != nil {
		return false, err
	}
	mv, hasMV := minVis.Get()
	periodBytes := make(map[ids.StatsPeriodStart]int64)
	persistedTenants := make(map[ids.StatsPeriodStart]map[keyspace.Tenant]struct{})
	var totalBytes int64
	needDelete := false
	pairCutoff := curPeriod - ids.StatsPeriodStart(ids.StatsPeriodMicros)
	err = view.Scan(keys.TenantStats.Tag(), minVisKey, func(key, value []byte) error {
		row, derr := keyspace.DecodeTenantStatsRowKey(key)
		if derr != nil {
			return derr
		}
		k := tenantDeltaKeyOf(row)
		if hasMV && k.period < mv {
			needDelete = true
			return nil
		}
		sz := int64(len(key) + len(value))
		periodBytes[k.period] += sz
		totalBytes += sz
		if k.period >= pairCutoff && (s.cfg.IsGlobal || k.tenant.HasTenant()) {
			set := persistedTenants[k.period]
			if set == nil {
				set = make(map[keyspace.Tenant]struct{})
				persistedTenants[k.period] = set
			}
			set[k.tenant] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return false, err
	}

	viewLSN := view.LSN()
	deletablePeriod := s.deletablePeriod()
	s.mu.Lock()
	reloaded := false
	matched := s.withTermID(tid, func(t *tenantLeaderTerm) {
		if t.lastStatsEntryLSN > viewLSN {
			reloaded = true
			return
		}
		t.loadLSN = viewLSN
		t.minVisible = minVis
		if hasMV {
			t.discardBeforeLocked(mv)
		}
		t.periodBytes = periodBytes
		t.persistedBytes = totalBytes
		for p, tset := range persistedTenants {
			ps := t.periodSetOf(p)
			maps.Copy(ps.persisted, tset)
			maps.Copy(ps.known, tset)
		}
		t.pruneTenantsLocked(curPeriod)
		t.loaded = true
		if needDelete || t.hasEvictableLocked(curPeriod, deletablePeriod) {
			t.needEvict = true
		}
	})
	s.mu.Unlock()
	return !matched || reloaded, nil
}

var (
	errTenantSeekJump  = errors.New("seek jump past tenant stats mark")
	errTenantEvictFull = errors.New("reached tenant eviction chunk limit")
)

func (s *tenantShardState) evictStep(ctx context.Context, tid termID, nextTick background.Next) (background.Next, error) {
	curPeriod := s.currentPeriod()
	deletablePeriod := s.deletablePeriod()
	view, err := s.cfg.OpenView()
	if err != nil {
		return nextTick, err
	}
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()
	minVisKey := keyspace.TenantStatsMinVisiblePeriodKey()
	viewMinVis, err := loadMinVisible(view, minVisKey)
	if err != nil {
		return nextTick, errors.Join(err, view.Close())
	}

	s.mu.Lock()
	var (
		targetMinVis opt.Val[ids.StatsPeriodStart]
		curMinVis    opt.Val[ids.StatsPeriodStart]
	)
	matched := s.withTermID(tid, func(t *tenantLeaderTerm) {
		t.advanceMinVisibleLocked(viewMinVis, t.discardBeforeLocked)
		targetMinVis = t.computeEvictionTargetLocked(curPeriod, deletablePeriod)
		curMinVis = t.minVisible
	})
	s.mu.Unlock()
	if !matched {
		return nextTick, view.Close()
	}

	// Phase E1: advance and commit minVisiblePeriod alone before deleting rows.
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
		s.withTermID(tid, func(t *tenantLeaderTerm) {
			t.advanceMinVisibleLocked(opt.Some(target), t.discardBeforeLocked)
			t.needEvict = true
			t.pruneTenantsLocked(afterPeriod)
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
		s.withTermID(tid, func(t *tenantLeaderTerm) {
			t.needEvict = false
		})
		s.mu.Unlock()
		return nextTick, nil
	}

	// Phase E2: cursor seek-jump over (tenant, mark, period_start) groups so
	// live periods (>= mv) are jumped over in O(1) seek per (tenant, mark).
	cur, err := view.Cursor()
	if err != nil {
		return nextTick, errors.Join(err, view.Close())
	}
	var dels [][]byte
	lower := bytes.Clone(keys.TenantStats.Tag())
	var scanErr error
	for bytes.Compare(lower, minVisKey) < 0 {
		var nextLower []byte
		scanErr = cur.Scan(lower, minVisKey, func(key, _ []byte) error {
			row, derr := keyspace.DecodeTenantStatsRowKey(key)
			if derr != nil {
				return derr
			}
			k := tenantDeltaKeyOf(row)
			if k.period < mv {
				dels = append(dels, bytes.Clone(key))
				if len(dels) == EvictMaxKeys {
					return errTenantEvictFull
				}
				return nil
			}
			_, rest, perr := keyspace.DecodeTenantStatsPrefix(key)
			if perr != nil {
				return perr
			}
			if len(rest) == 0 {
				return errors.New("decode tenant_stats prefix during eviction: key ends before mark")
			}
			if rest[0] == 0xff {
				return errors.New("decode tenant_stats prefix during eviction: unexpected mark byte 0xff")
			}
			prefixLen := len(key) - len(rest)
			nextLower = append(bytes.Clone(key[:prefixLen]), rest[0]+1)
			return errTenantSeekJump
		})
		if errors.Is(scanErr, errTenantSeekJump) {
			lower = nextLower
			scanErr = nil
			continue
		}
		break
	}
	if scanErr != nil && !errors.Is(scanErr, errTenantEvictFull) {
		return nextTick, errors.Join(scanErr, cur.Close(), view.Close())
	}
	if cerr := errors.Join(cur.Close(), view.Close()); cerr != nil {
		return nextTick, cerr
	}
	if len(dels) == 0 {
		afterPeriod := s.currentPeriod()
		afterDeletable := s.deletablePeriod()
		s.mu.Lock()
		var more bool
		s.withTermID(tid, func(t *tenantLeaderTerm) {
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
	for i, key := range dels {
		writes[i] = commitrequest.Point(key)
		muts[i] = logentry.TableDelete{Key: key}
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
	s.withTermID(tid, func(t *tenantLeaderTerm) {
		more = len(dels) == EvictMaxKeys || t.hasEvictableLocked(afterPeriod, afterDeletable)
		t.needEvict = more
	})
	s.mu.Unlock()
	if more {
		return background.Next{More: true}, nil
	}
	return nextTick, nil
}
