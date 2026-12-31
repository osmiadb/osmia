package jobrunner

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	backoffBase = retryInterval
	backoffMax  = time.Minute
)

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

type backoffEntry struct {
	streak    int
	notBefore time.Duration
}

type backoffState struct {
	gen               uint64
	entries           map[backoffKey]backoffEntry
	pendingCatSyncVer logentry.LSN
}

func newBackoffState() backoffState {
	return backoffState{
		entries: map[backoffKey]backoffEntry{},
	}
}

func backoffDelay(streak int) time.Duration {
	delay := backoffBase
	for i := 1; i < streak && delay < backoffMax; i++ {
		delay *= 2
	}
	return min(delay, backoffMax)
}

func (b *backoffState) due(key backoffKey, now time.Duration) bool {
	e, ok := b.entries[key]
	if !ok {
		return true
	}
	return now >= e.notBefore
}

func (b *backoffState) recordExp(gen uint64, key backoffKey, at time.Duration) (delay time.Duration, applied bool) {
	if b.gen != gen {
		return 0, false
	}
	e := b.entries[key]
	e.streak++
	delay = backoffDelay(e.streak)
	e.notBefore = at + delay
	b.entries[key] = e
	return delay, true
}

func (b *backoffState) recordFixed(gen uint64, key backoffKey, at, delay time.Duration) bool {
	if b.gen != gen {
		return false
	}
	e := b.entries[key]
	e.streak = 0
	e.notBefore = at + delay
	b.entries[key] = e
	return true
}

func (b *backoffState) clear(gen uint64, key backoffKey) {
	if b.gen != gen {
		return
	}
	delete(b.entries, key)
}

func (b *backoffState) pruneJobs(gen uint64, kind listKind, keep map[ids.JobID]struct{}) {
	if b.gen != gen {
		return
	}
	maps.DeleteFunc(b.entries, func(k backoffKey, _ backoffEntry) bool {
		jb, ok := k.(jobBackoff)
		if !ok || jb.kind != kind {
			return false
		}
		_, found := keep[jb.ID]
		return !found
	})
}

func (b *backoffState) raiseCatSync(ver logentry.LSN) logentry.LSN {
	b.pendingCatSyncVer = max(b.pendingCatSyncVer, ver)
	return b.pendingCatSyncVer
}

func (b *backoffState) clearCatSyncIfReached(gen uint64, synced logentry.LSN) {
	if b.pendingCatSyncVer <= synced {
		b.pendingCatSyncVer = 0
	}
	if b.gen == gen {
		delete(b.entries, catSyncBackoff{})
	}
}

func (b *backoffState) resetTerm() {
	b.gen++
	clear(b.entries)
	// Keep pendingCatSyncVer: it is a committed Meta LSN and the only trigger
	// left to sync the catalog after a terminal job leaves active lists.
}

func (b *backoffState) earliestAfter(now time.Duration) (time.Duration, bool) {
	var (
		minAt time.Duration
		found bool
	)
	for _, e := range b.entries {
		if e.notBefore <= now {
			continue
		}
		if !found || e.notBefore < minAt {
			minAt = e.notBefore
			found = true
		}
	}
	return minAt, found
}

func (b *backoffState) jobEntries() int {
	n := 0
	for k := range b.entries {
		if _, ok := k.(jobBackoff); ok {
			n++
		}
	}
	return n
}

type errAction uint8

const (
	errStop errAction = iota
	errJob
	errDiskFull
	errRetry
)

// retryScope owns the backoff state, term generation fence, and mutex for
// either the Meta coordinator or one Data Shard worker, so error handling and
// catalog-sync pacing follow a single contract across all drivers.
type retryScope struct {
	shardID  ids.ShardID
	executor *background.Executor

	mu      sync.Mutex
	backoff backoffState
}

func newRetryScope(shardID ids.ShardID, executor *background.Executor) retryScope {
	return retryScope{
		shardID:  shardID,
		executor: executor,
		backoff:  newBackoffState(),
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
	return s.backoff.gen
}

func (s *retryScope) due(key backoffKey, now time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff.due(key, now)
}

func (s *retryScope) clear(gen uint64, key backoffKey) {
	s.mu.Lock()
	s.backoff.clear(gen, key)
	s.mu.Unlock()
}

func (s *retryScope) pruneJobs(gen uint64, kind listKind, keep map[ids.JobID]struct{}) {
	s.mu.Lock()
	s.backoff.clear(gen, listBackoff{kind: kind})
	s.backoff.pruneJobs(gen, kind, keep)
	s.mu.Unlock()
}

func (s *retryScope) resetTerm() uint64 {
	s.mu.Lock()
	s.backoff.resetTerm()
	gen := s.backoff.gen
	s.mu.Unlock()
	return gen
}

func (s *retryScope) raiseCatSyncIfGen(gen uint64, ver logentry.LSN) {
	s.mu.Lock()
	if s.backoff.gen == gen {
		s.backoff.raiseCatSync(ver)
	}
	s.mu.Unlock()
}

func (s *retryScope) nextAfter(d, now time.Duration) background.Next {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at, ok := s.backoff.earliestAfter(now); ok && at-s.executor.Elapsed() < d {
		return background.Until(at)
	}
	return background.After(d)
}

func (s *retryScope) nextIdle(now time.Duration) background.Next {
	s.mu.Lock()
	defer s.mu.Unlock()
	if at, ok := s.backoff.earliestAfter(now); ok {
		return background.Until(at)
	}
	return background.Idle()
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
	delay, applied := s.backoff.recordExp(gen, key, at)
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
	applied := s.backoff.recordFixed(gen, key, at, delay)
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
) (next background.Next, stopped bool, done bool, stopErr error) {
	jidOpt := opt.Some(jobID)
	cl := classifyError(err, false)
	if cl.sev >= sevDefect {
		return background.Idle(), false, true, attachJobID(cl, jidOpt)
	}
	if errors.Is(context.Cause(chunkCtx), errChunkStopped) {
		return background.Now(), true, true, nil
	}
	if ctx.Err() != nil || !s.isLeading(cfg) {
		return background.Idle(), false, true, nil
	}
	if cl.sev == sevDiskFull {
		if !s.recordFixed(gen, key, diskFullWaitInterval) {
			return background.Now(), false, true, nil
		}
		return background.Next{}, false, false, nil
	}
	if !s.recordExp(ctx, cfg, gen, key, scope, jidOpt, cl.err, true) {
		return background.Now(), false, true, nil
	}
	return background.Next{}, false, false, nil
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
		s.backoff.raiseCatSync(ver)
	}
	target := s.backoff.pendingCatSyncVer
	stale := s.backoff.gen != gen
	due := s.backoff.due(catSyncBackoff{}, now)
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
	s.backoff.clearCatSyncIfReached(gen, target)
	s.mu.Unlock()
	*stepSyncedVer = max(*stepSyncedVer, target)
	return true, background.Next{}, nil, false
}
