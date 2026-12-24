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
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
)

func (s *shardState) ensureLoadedFromView(view View, curPeriod ids.StatsPeriodStart) error {
	s.mu.Lock()
	loaded := s.loaded
	s.mu.Unlock()
	if loaded {
		return nil
	}
	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()
	minVisRaw, hasMinVis, err := view.Get(minVisKey)
	if err != nil {
		return err
	}
	var minVis ids.StatsPeriodStart
	if hasMinVis {
		minVis, err = keyspace.DecodeStatsPeriodValue(minVisRaw)
		if err != nil {
			return err
		}
	}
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
		if hasMinVis && k.PeriodStart < minVis {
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
		return err
	}

	s.mu.Lock()
	s.hasMinVisible = hasMinVis
	s.minVisible = minVis
	s.periodBytes = periodBytes
	s.persistedBytes = totalBytes
	s.persistedPairs = persistedPairs
	for p, pset := range persistedPairs {
		kset := s.knownPairs[p]
		if kset == nil {
			kset = make(map[pairKey]struct{}, len(pset))
			s.knownPairs[p] = kset
		}
		maps.Copy(kset, pset)
	}
	s.loaded = true
	if needDelete || s.hasEvictableLocked(curPeriod) {
		s.needEvict = true
	}
	s.mu.Unlock()
	return nil
}

func (s *shardState) computeEvictionTargetLocked(curPeriod ids.StatsPeriodStart) (ids.StatsPeriodStart, bool) {
	if len(s.periodBytes) == 0 {
		return 0, false
	}
	periods := make([]ids.StatsPeriodStart, 0, len(s.periodBytes))
	newest := curPeriod
	for p := range s.periodBytes {
		periods = append(periods, p)
		if p > newest {
			newest = p
		}
	}
	slices.Sort(periods)

	target := s.minVisible
	hasTarget := s.hasMinVisible
	remaining := s.persistedBytes
	retMicros := RetentionPeriod.Microseconds()

	for _, p := range periods {
		if p >= curPeriod {
			break
		}
		if hasTarget && p < target {
			remaining -= s.periodBytes[p]
			continue
		}
		ageExpired := int64(newest-p) > retMicros
		overCap := remaining > MaxBytesPerShard
		if !ageExpired && !overCap {
			continue
		}
		target = p + ids.StatsPeriodStart(ids.StatsPeriodMicros)
		hasTarget = true
		remaining -= s.periodBytes[p]
	}
	if !hasTarget {
		return 0, false
	}
	if s.hasMinVisible && target <= s.minVisible {
		return 0, false
	}
	return target, true
}

func (s *shardState) hasEvictableLocked(curPeriod ids.StatsPeriodStart) bool {
	_, advance := s.computeEvictionTargetLocked(curPeriod)
	return advance
}

func (s *shardState) evictStep(ctx context.Context, curPeriod ids.StatsPeriodStart, nextTick background.Next) (background.Next, error) {
	view, err := s.cfg.OpenView()
	if err != nil {
		return nextTick, err
	}
	if err := s.ensureLoadedFromView(view, curPeriod); err != nil {
		return nextTick, errors.Join(err, view.Close())
	}
	snapLSN := view.LSN()
	catVer := view.CatalogVersion()

	s.mu.Lock()
	targetMinVis, shouldAdvance := s.computeEvictionTargetLocked(curPeriod)
	hasMinVis := s.hasMinVisible
	curMinVis := s.minVisible
	s.mu.Unlock()

	minVisKey := keyspace.StatementStatsMinVisiblePeriodKey()

	// Phase E1: advance and commit minVisiblePeriod BEFORE deleting any row keys.
	if shouldAdvance {
		if cerr := view.Close(); cerr != nil {
			return nextTick, cerr
		}
		encMinVis, eerr := keyspace.EncodeStatsPeriodValue(targetMinVis)
		if eerr != nil {
			return nextTick, eerr
		}
		var aborted bool
		_, err = (shardcommit.Committer{
			Leading: s.cfg.Leading,
			Build: func(context.Context) (commitrequest.Request, error) {
				return commitrequest.Request{
					Snapshot:           snapLSN,
					Reads:              []commitrequest.Range{commitrequest.Point(minVisKey)},
					Writes:             []commitrequest.Range{commitrequest.Point(minVisKey)},
					Mutations:          []logentry.Mutation{logentry.TablePut{Key: minVisKey, Value: encMinVis}},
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
		if err != nil {
			if ctx.Err() != nil {
				return nextTick, ctx.Err()
			}
			return nextTick, nil
		}
		if aborted {
			return background.Next{More: true}, nil
		}
		s.mu.Lock()
		if !s.leading {
			s.mu.Unlock()
			return nextTick, nil
		}
		s.hasMinVisible = true
		s.minVisible = targetMinVis
		s.discardBeforeLocked(targetMinVis)
		s.needEvict = true
		s.mu.Unlock()
		return background.Next{More: true}, nil
	}

	if !hasMinVis {
		if cerr := view.Close(); cerr != nil {
			return nextTick, cerr
		}
		s.mu.Lock()
		s.needEvict = false
		s.mu.Unlock()
		return nextTick, nil
	}

	// Phase E2: delete row keys strictly below curMinVis in <= EvictMaxKeys chunks.
	cutoffSpan, serr := keyspace.StatementStatsPeriodSpan(curMinVis)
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
		s.mu.Lock()
		s.needEvict = s.hasEvictableLocked(curPeriod)
		more := s.needEvict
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
	var aborted bool
	_, err = (shardcommit.Committer{
		Leading: s.cfg.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           snapLSN,
				Reads:              []commitrequest.Range{commitrequest.Point(minVisKey)},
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
	if err != nil {
		if ctx.Err() != nil {
			return nextTick, ctx.Err()
		}
		return nextTick, nil
	}
	if aborted {
		return background.Next{More: true}, nil
	}

	s.mu.Lock()
	if !s.leading {
		s.mu.Unlock()
		return nextTick, nil
	}
	for _, d := range dels {
		if cur, ok := s.periodBytes[d.period]; ok {
			next := cur - d.bytes
			if next <= 0 {
				delete(s.periodBytes, d.period)
				s.persistedBytes -= cur
			} else {
				s.periodBytes[d.period] = next
				s.persistedBytes -= d.bytes
			}
		}
	}
	if s.persistedBytes < 0 {
		s.persistedBytes = 0
	}
	more := len(dels) == EvictMaxKeys || s.hasEvictableLocked(curPeriod)
	s.needEvict = more
	s.mu.Unlock()
	if more {
		return background.Next{More: true}, nil
	}
	return nextTick, nil
}
