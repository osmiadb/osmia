package jobrunner

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node/internal/chunkrunner"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	backoffBase = retryInterval
	backoffMax  = time.Minute
)

//sumtype:decl
type backoffKey interface{ backoffKey() }

type listKind uint8

const (
	listMetaDDL listKind = iota + 1
	listMetaDML
	listShardActiveDML
	listShardCrossDML
	listShardPendingDDL
)

type pauseBackoff struct{}               // gates the whole step until BackgroundPaused is confirmed false
type listBackoff struct{ kind listKind } // one per discovery list
type sweepBackoff struct{}               // SweepOrphanProgress on Data Shards
type catSyncBackoff struct{}             // SyncAllTo, paired with pendingCatSyncVer
type settlementBackoff struct{}          // table job lease settlement on Data Shards
type jobBackoff struct {                 // per-job stage, progress, or chunk
	kind listKind // the list that discovers the job; pruning selects by it
	ID   ids.JobID
}

func (pauseBackoff) backoffKey()      {}
func (listBackoff) backoffKey()       {}
func (sweepBackoff) backoffKey()      {}
func (catSyncBackoff) backoffKey()    {}
func (settlementBackoff) backoffKey() {}
func (jobBackoff) backoffKey()        {}

type chunkErrAction uint8

const (
	chunkErrReturn chunkErrAction = iota
	chunkErrStop
	chunkErrRetry
)

type errAction uint8

const (
	errStop errAction = iota
	errJob
	errDiskFull
	errRetry
)

// retryScope owns the backoff state, term generation fence, pending catalog
// sync version, and mutex for either the Meta coordinator or one Data Shard
// worker, so error handling and catalog-sync pacing follow a single contract
// across all drivers.
type retryScope struct {
	shardID  ids.ShardID
	executor *background.Executor

	mu                sync.Mutex
	backoff           chunkrunner.KeyedBackoff[backoffKey]
	pendingCatSyncVer logentry.LSN
}

func newRetryScope(shardID ids.ShardID, executor *background.Executor) retryScope {
	return retryScope{
		shardID:  shardID,
		executor: executor,
		backoff:  chunkrunner.NewKeyedBackoff[backoffKey](backoffBase, backoffMax),
	}
}

func (s *retryScope) isLeading(cfg *Config) bool {
	if s.shardID == shardmap.MetaID {
		return cfg.MetaLeading()
	}
	return cfg.ShardLeading(s.shardID)
}

func (s *retryScope) gen() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff.Gen()
}

func (s *retryScope) due(key backoffKey, now time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff.Due(key, now)
}

func (s *retryScope) clear(gen uint64, key backoffKey) {
	s.mu.Lock()
	s.backoff.Clear(gen, key)
	s.mu.Unlock()
}

func (s *retryScope) pruneJobs(gen uint64, kind listKind, keep map[ids.JobID]struct{}) {
	s.mu.Lock()
	s.backoff.Clear(gen, listBackoff{kind: kind})
	s.backoff.DeleteFunc(gen, func(k backoffKey) bool {
		switch k := k.(type) {
		case pauseBackoff, listBackoff, sweepBackoff, catSyncBackoff, settlementBackoff:
			return false
		case jobBackoff:
			if k.kind != kind {
				return false
			}
			_, found := keep[k.ID]
			return !found
		default:
			return false
		}
	})
	s.mu.Unlock()
}

func (s *retryScope) resetTerm() uint64 {
	s.mu.Lock()
	gen := s.backoff.ResetTerm()
	// Keep pendingCatSyncVer: it is a committed Meta LSN and the only trigger
	// left to sync the catalog after a terminal job leaves active lists.
	s.mu.Unlock()
	return gen
}

func (s *retryScope) raiseCatSyncIfGen(gen uint64, ver logentry.LSN) {
	s.mu.Lock()
	if s.backoff.Gen() == gen {
		s.pendingCatSyncVer = max(s.pendingCatSyncVer, ver)
	}
	s.mu.Unlock()
}

func (s *retryScope) nextAfter(d, now time.Duration) background.Next {
	curElapsed := s.executor.Elapsed()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff.NextAfter(d, now, curElapsed)
}

func (s *retryScope) nextIdle(now time.Duration) background.Next {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff.NextIdle(now)
}

func (s *retryScope) checkYieldGate(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	now time.Duration,
	gate chunkrunner.YieldGate,
) (proceed bool, next background.Next, stopErr error) {
	out := gate.Check(ctx, chunkrunner.PauseGate{
		Due: func() (bool, background.Next) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if !s.backoff.Due(pauseBackoff{}, now) {
				return false, s.backoff.NextIdle(now)
			}
			return true, background.Next{}
		},
		Clear: func() {
			s.clear(gen, pauseBackoff{})
		},
	})
	switch out := out.(type) {
	case chunkrunner.YieldProceed:
		return true, background.Next{}, nil
	case chunkrunner.YieldHold:
		return false, out.Next, nil
	case chunkrunner.YieldPauseError:
		_, action, holdNext, sErr := s.handleErr(ctx, cfg, gen, pauseBackoff{}, "IsBackgroundPaused", opt.None[ids.JobID](), out.Err, false, true)
		if action == errStop {
			return false, holdNext, sErr
		}
		return false, s.nextIdle(now), nil
	default:
		return false, background.Idle(), nil
	}
}

func (s *retryScope) recordExp(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	key backoffKey,
	scope dberr.ConstMsg,
	jobID opt.Val[ids.JobID],
	err error,
	reportChunk bool,
) bool {
	at := s.executor.Elapsed()
	s.mu.Lock()
	delay, applied := s.backoff.RecordExp(gen, key, at)
	s.mu.Unlock()
	if !applied {
		return false
	}
	if reportChunk {
		if jid, ok := jobID.Get(); ok {
			cfg.ReportChunkError(ctx, s.shardID, jid, err)
		}
		return true
	}
	cfg.ReportRetryError(ctx, s.shardID, scope, jobID, delay, err)
	return true
}

func (s *retryScope) recordFixed(gen uint64, key backoffKey, delay time.Duration) bool {
	at := s.executor.Elapsed()
	s.mu.Lock()
	applied := s.backoff.RecordFixed(gen, key, at, delay)
	s.mu.Unlock()
	return applied
}

func (s *retryScope) handleErr(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	key backoffKey,
	scope dberr.ConstMsg,
	jobID opt.Val[ids.JobID],
	err error,
	allowJobFail bool,
	record bool,
) (cl classifiedErr, action errAction, next background.Next, stopErr error) {
	cl = classifyError(err, allowJobFail)
	if cl.sev >= sevDefect {
		return cl, errStop, background.Idle(), attachJobID(cl, jobID)
	}
	if ctx.Err() != nil || !s.isLeading(cfg) {
		return cl, errStop, background.Idle(), nil
	}
	if cl.sev == sevJob {
		return cl, errJob, background.Next{}, nil
	}
	if cl.sev == sevDiskFull {
		if !s.recordFixed(gen, key, diskFullWaitInterval) {
			return cl, errStop, background.Now(), nil
		}
		return cl, errDiskFull, background.Next{}, nil
	}
	if record {
		if !s.recordExp(ctx, cfg, gen, key, scope, jobID, cl.err, false) {
			return cl, errStop, background.Now(), nil
		}
	}
	return cl, errRetry, background.Next{}, nil
}

func (s *retryScope) handleChunkErr(
	ctx context.Context,
	chunkCtx context.Context,
	cfg *Config,
	gen uint64,
	key backoffKey,
	scope dberr.ConstMsg,
	jobID ids.JobID,
	err error,
) (action chunkErrAction, next background.Next, stopErr error) {
	jidOpt := opt.Some(jobID)
	cl := classifyError(err, false)
	if cl.sev >= sevDefect {
		return chunkErrReturn, background.Idle(), attachJobID(cl, jidOpt)
	}
	if errors.Is(context.Cause(chunkCtx), errChunkStopped) {
		return chunkErrStop, background.Now(), nil
	}
	if ctx.Err() != nil || !s.isLeading(cfg) {
		return chunkErrReturn, background.Idle(), nil
	}
	if cl.sev == sevDiskFull {
		if !s.recordFixed(gen, key, diskFullWaitInterval) {
			return chunkErrReturn, background.Now(), nil
		}
		return chunkErrRetry, background.Next{}, nil
	}
	if !s.recordExp(ctx, cfg, gen, key, scope, jidOpt, cl.err, true) {
		return chunkErrReturn, background.Now(), nil
	}
	return chunkErrRetry, background.Next{}, nil
}

func (s *retryScope) syncCat(
	ctx context.Context,
	cfg *Config,
	gen uint64,
	ver logentry.LSN,
	jobID opt.Val[ids.JobID],
	catSyncBlocked *bool,
	stepSyncedVer *logentry.LSN,
	now time.Duration,
) (ok bool, next background.Next, stopErr error, done bool) {
	if ver > 0 && ver <= *stepSyncedVer {
		return true, background.Next{}, nil, false
	}
	s.mu.Lock()
	if ver > 0 {
		s.pendingCatSyncVer = max(s.pendingCatSyncVer, ver)
	}
	target := s.pendingCatSyncVer
	stale := s.backoff.Gen() != gen
	due := s.backoff.Due(catSyncBackoff{}, now)
	s.mu.Unlock()
	if stale {
		return false, background.Now(), nil, true
	}
	if target == 0 || target <= *stepSyncedVer {
		return true, background.Next{}, nil, false
	}
	if *catSyncBlocked || !due {
		return false, background.Next{}, nil, false
	}
	if err := cfg.SyncAllTo(ctx, target); err != nil {
		_, action, next, stopErr := s.handleErr(ctx, cfg, gen, catSyncBackoff{}, "SyncAllTo", jobID, err, false, true)
		if action == errStop {
			return false, next, stopErr, true
		}
		*catSyncBlocked = true
		return false, background.Next{}, nil, false
	}
	s.mu.Lock()
	if s.pendingCatSyncVer <= target {
		s.pendingCatSyncVer = 0
	}
	s.backoff.Clear(gen, catSyncBackoff{})
	s.mu.Unlock()
	*stepSyncedVer = max(*stepSyncedVer, target)
	return true, background.Next{}, nil, false
}
