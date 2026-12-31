package jobrunner

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

const (
	// DefaultRetentionMaxAge is the maximum wall-clock duration finished job
	// records (0x06 and 0x28) are kept after FinishedAt.
	DefaultRetentionMaxAge = 14 * 24 * time.Hour
	// DefaultRetentionMaxBytes is the maximum encoded key+value bytes of
	// finished job records (0x06 or 0x28, plus each DML job's 0x2b(0x03)
	// statement) retained per shard.
	DefaultRetentionMaxBytes = int64(128 << 20)
	// DefaultRetentionMaxDelete bounds the number of finished job records
	// deleted in a single retention transaction.
	DefaultRetentionMaxDelete = 1024

	retentionMinWait        = time.Second
	retentionMaxWait        = time.Hour
	retentionErrBackoffBase = retryInterval
	retentionErrBackoffMax  = time.Minute
)

type retentionPolicy struct {
	maxAge    time.Duration
	maxBytes  int64
	maxDelete int
	scanChunk int
}

func defaultRetentionPolicy() retentionPolicy {
	return retentionPolicy{
		maxAge:    DefaultRetentionMaxAge,
		maxBytes:  DefaultRetentionMaxBytes,
		maxDelete: DefaultRetentionMaxDelete,
		scanChunk: queryprocessor.JobScanChunk,
	}
}

// RetentionPlan holds the eviction decisions produced by PlanRetention.
type RetentionPlan struct {
	Evict           []queryprocessor.FinishedJobRef
	More            bool
	OldestRemaining opt.Val[ids.EpochMicros]
}

// PlanRetention selects finished job records for eviction using deletableUpTo
// (min(W, D)) against each record's FinishedAt: every record strictly older
// than maxAge is evicted first, then remaining records are evicted in ascending
// (FinishedAt, ID) order until total finished bytes are at or below maxBytes.
// At most maxDelete refs are returned in Evict; More reports whether
// additional evictions remain.
func PlanRetention(finished []queryprocessor.FinishedJobInfo, deletableUpTo ids.EpochMicros, maxAge time.Duration, maxBytes int64, maxDelete int) RetentionPlan {
	if len(finished) == 0 {
		return RetentionPlan{}
	}
	sorted := slices.Clone(finished)
	slices.SortFunc(sorted, func(a, b queryprocessor.FinishedJobInfo) int {
		if c := cmp.Compare(a.FinishedAt, b.FinishedAt); c != 0 {
			return c
		}
		return a.ID.Compare(b.ID)
	})
	cutoff := ids.EpochMicrosOf(time.UnixMicro(int64(deletableUpTo)).Add(-maxAge))
	var totalBytes int64
	for _, r := range sorted {
		totalBytes += r.Bytes
	}
	var evict []queryprocessor.FinishedJobRef
	oldest := opt.None[ids.EpochMicros]()
	for _, r := range sorted {
		expired := r.FinishedAt < cutoff
		overCap := totalBytes > maxBytes
		if expired || overCap {
			evict = append(evict, queryprocessor.FinishedJobRef{ID: r.ID, Tenant: r.Tenant})
			totalBytes -= r.Bytes
			continue
		}
		if !oldest.IsSome() {
			oldest = opt.Some(r.FinishedAt)
		}
	}
	if maxDelete > 0 && len(evict) > maxDelete {
		return RetentionPlan{
			Evict:           evict[:maxDelete],
			More:            true,
			OldestRemaining: oldest,
		}
	}
	return RetentionPlan{
		Evict:           evict,
		More:            false,
		OldestRemaining: oldest,
	}
}

type retentionScan struct {
	gen           uint64
	metricsGen    uint64
	cursor        opt.Val[queryprocessor.JobScanCursor]
	counts        queryprocessor.JobShardCounts
	finished      []queryprocessor.FinishedJobInfo
	deletableUpTo ids.EpochMicros
}

type retentionWorker struct {
	shardID         ids.ShardID
	task            atomic.Pointer[background.Task]
	dirtyGen        atomic.Uint64
	metricsDirtyGen atomic.Uint64

	mu               sync.Mutex
	metricsValid     bool
	cachedGen        uint64
	cachedMetricsGen uint64
	metrics          queryprocessor.JobShardCounts
	scan             opt.Val[retentionScan]
	waitExpiresAt    opt.Val[ids.EpochMicros]
	waitGen          uint64
	errStreak        int
}

func newRetentionWorker(shardID ids.ShardID) *retentionWorker {
	return &retentionWorker{shardID: shardID}
}

func (rw *retentionWorker) invalidate() {
	rw.dirtyGen.Add(1)
	rw.metricsDirtyGen.Add(1)
	if t := rw.task.Load(); t != nil {
		t.Wake()
	}
}

func (rw *retentionWorker) invalidateMetrics() {
	rw.metricsDirtyGen.Add(1)
}

func (rw *retentionWorker) clearMetrics() {
	rw.mu.Lock()
	rw.metricsValid = false
	rw.metrics = queryprocessor.JobShardCounts{}
	rw.scan = opt.None[retentionScan]()
	rw.waitExpiresAt = opt.None[ids.EpochMicros]()
	rw.errStreak = 0
	rw.mu.Unlock()
}

func (rw *retentionWorker) clearWait() {
	rw.mu.Lock()
	rw.waitExpiresAt = opt.None[ids.EpochMicros]()
	rw.mu.Unlock()
}

func (rw *retentionWorker) storeWait(gen uint64, expiresAt ids.EpochMicros) {
	rw.mu.Lock()
	if rw.dirtyGen.Load() == gen {
		rw.waitExpiresAt = opt.Some(expiresAt)
		rw.waitGen = gen
	}
	rw.mu.Unlock()
}

func (rw *retentionWorker) clearScan() {
	rw.mu.Lock()
	rw.scan = opt.None[retentionScan]()
	rw.mu.Unlock()
}

func (rw *retentionWorker) takeScan() (retentionScan, bool) {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	cur, ok := rw.scan.Get()
	rw.scan = opt.None[retentionScan]()
	return cur, ok
}

func (rw *retentionWorker) storeScan(s retentionScan) {
	rw.mu.Lock()
	rw.scan = opt.Some(s)
	rw.mu.Unlock()
}

func (rw *retentionWorker) recordError() time.Duration {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	rw.errStreak++
	delay := retentionErrBackoffBase
	for i := 1; i < rw.errStreak && delay < retentionErrBackoffMax; i++ {
		delay *= 2
	}
	return min(delay, retentionErrBackoffMax)
}

func (rw *retentionWorker) resetErrors() {
	rw.mu.Lock()
	rw.errStreak = 0
	rw.mu.Unlock()
}

func (rw *retentionWorker) storeMetrics(gen, metricsGen uint64, counts queryprocessor.JobShardCounts) {
	rw.mu.Lock()
	if rw.dirtyGen.Load() == gen &&
		rw.metricsDirtyGen.Load() == metricsGen &&
		(!rw.metricsValid || gen > rw.cachedGen || (gen == rw.cachedGen && metricsGen >= rw.cachedMetricsGen)) {
		rw.metrics = counts
		rw.metricsValid = true
		rw.cachedGen = gen
		rw.cachedMetricsGen = metricsGen
	}
	rw.mu.Unlock()
}

func (rw *retentionWorker) cachedIfFresh() (queryprocessor.JobShardCounts, bool) {
	gen := rw.dirtyGen.Load()
	metricsGen := rw.metricsDirtyGen.Load()
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if !rw.metricsValid || rw.cachedGen != gen || rw.cachedMetricsGen != metricsGen {
		return queryprocessor.JobShardCounts{}, false
	}
	return rw.metrics, true
}

func (r *Runner) retentionFor(shardID ids.ShardID) *retentionWorker {
	if shardID == shardmap.MetaID {
		return r.metaRetention
	}
	if w, ok := r.byID[shardID]; ok {
		return w.retention
	}
	return nil
}

func (r *Runner) isLeading(cfg *Config, shardID ids.ShardID) bool {
	if shardID == shardmap.MetaID {
		return cfg.MetaLeading()
	}
	return cfg.ShardLeading(shardID)
}

func (r *Runner) retentionError(ctx context.Context, cfg *Config, rw *retentionWorker, err error) (background.Next, error) {
	cl := classifyError(err, false)
	if cl.sev >= sevDefect {
		return background.Idle(), cl.err
	}
	if ctx.Err() != nil || !r.isLeading(cfg, rw.shardID) {
		rw.clearMetrics()
		return background.Idle(), nil
	}
	cfg.ReportRetentionError(ctx, rw.shardID, cl.err)
	return background.After(rw.recordError()), nil
}

func (r *Runner) retentionStep(ctx context.Context, rw *retentionWorker) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !r.isLeading(cfg, rw.shardID) {
		rw.clearMetrics()
		return background.Idle(), nil
	}
	paused, err := cfg.IsBackgroundPaused(ctx)
	if err == nil && !paused && rw.shardID != shardmap.MetaID {
		paused, err = cfg.IsShardBackgroundPaused(ctx, rw.shardID)
	}
	if err != nil {
		rw.clearScan()
		rw.clearWait()
		return r.retentionError(ctx, cfg, rw, err)
	}
	if paused {
		rw.clearScan()
		rw.clearWait()
		rw.resetErrors()
		return background.Idle(), nil
	}
	cur, hasScan := rw.takeScan()
	if !hasScan {
		rw.mu.Lock()
		waitExp, hasWait := rw.waitExpiresAt.Get()
		waitGen := rw.waitGen
		rw.mu.Unlock()
		if hasWait && rw.dirtyGen.Load() == waitGen {
			if wait := cfg.WaitFor(waitExp); wait > 0 {
				return background.After(min(max(wait, retentionMinWait), retentionMaxWait)), nil
			}
		}
		rw.clearWait()
		cur = retentionScan{
			gen:        rw.dirtyGen.Load(),
			metricsGen: rw.metricsDirtyGen.Load(),
			counts:     queryprocessor.JobShardCounts{ShardID: rw.shardID},
		}
	}
	chunk, err := cfg.ReadShardJobSnapshotChunk(ctx, rw.shardID, cur.cursor, r.policy.scanChunk)
	if err != nil {
		return r.retentionError(ctx, cfg, rw, err)
	}
	cur.counts.Running += chunk.Counts.Running
	cur.counts.Paused += chunk.Counts.Paused
	cur.counts.Succeeded += chunk.Counts.Succeeded
	cur.counts.Failed += chunk.Counts.Failed
	cur.counts.Killed += chunk.Counts.Killed
	cur.counts.RecordBytes += chunk.Counts.RecordBytes
	cur.finished = append(cur.finished, chunk.Finished...)
	cur.deletableUpTo = chunk.DeletableUpTo
	if nextID, more := chunk.Next.Get(); more {
		cur.cursor = opt.Some(nextID)
		rw.storeScan(cur)
		return background.Now(), nil
	}
	rw.storeMetrics(cur.gen, cur.metricsGen, cur.counts)

	plan := PlanRetention(cur.finished, cur.deletableUpTo, r.policy.maxAge, r.policy.maxBytes, r.policy.maxDelete)
	if len(plan.Evict) > 0 {
		deleted, bgOff, derr := cfg.DeleteShardJobs(ctx, rw.shardID, plan.Evict)
		if derr != nil {
			rw.dirtyGen.Add(1)
			return r.retentionError(ctx, cfg, rw, derr)
		}
		if bgOff {
			rw.resetErrors()
			return background.Idle(), nil
		}
		rw.resetErrors()
		if deleted > 0 {
			rw.dirtyGen.Add(1)
			return background.Now(), nil
		}
		if plan.More {
			return background.Now(), nil
		}
	}
	rw.resetErrors()
	if rw.dirtyGen.Load() != cur.gen {
		return background.Now(), nil
	}
	next, waitExp := nextRetentionWait(plan, r.policy.maxAge, cfg.WaitFor)
	if exp, ok := waitExp.Get(); ok {
		rw.storeWait(cur.gen, exp)
	}
	return next, nil
}

func nextRetentionWait(plan RetentionPlan, maxAge time.Duration, waitFor func(ids.EpochMicros) time.Duration) (background.Next, opt.Val[ids.EpochMicros]) {
	oldest, ok := plan.OldestRemaining.Get()
	if !ok {
		return background.Idle(), opt.None[ids.EpochMicros]()
	}
	age := ids.DurationMicrosOf(maxAge)
	if oldest > ids.EpochMicros(math.MaxInt64).Sub(age)-1 {
		return background.After(retentionMaxWait), opt.None[ids.EpochMicros]()
	}
	expiresAt := oldest.Add(age) + 1
	wait := waitFor(expiresAt)
	var waitExp opt.Val[ids.EpochMicros]
	if wait > 0 {
		waitExp = opt.Some(expiresAt)
	}
	return background.After(min(max(wait, retentionMinWait), retentionMaxWait)), waitExp
}

// JobMetrics returns osmia_jobs and osmia_job_records_bytes values for every
// shard currently led by this node. Non-led shards are omitted.
func (r *Runner) JobMetrics() ([]queryprocessor.JobShardCounts, error) {
	if r == nil {
		return nil, nil
	}
	cfg := r.cfg.Load()
	if cfg == nil {
		return nil, nil
	}
	out := make([]queryprocessor.JobShardCounts, 0, 1+len(r.workers))
	collect := func(rw *retentionWorker) error {
		if !r.isLeading(cfg, rw.shardID) {
			rw.clearMetrics()
			return nil
		}
		if counts, ok := rw.cachedIfFresh(); ok {
			out = append(out, counts)
			return nil
		}
		gen := rw.dirtyGen.Load()
		metricsGen := rw.metricsDirtyGen.Load()
		snap, err := cfg.ReadShardJobSnapshot(context.Background(), rw.shardID)
		if err != nil {
			if classifyError(err, false).sev == sevLeader {
				rw.clearMetrics()
				return nil
			}
			return err
		}
		rw.storeMetrics(gen, metricsGen, snap.Counts)
		out = append(out, snap.Counts)
		return nil
	}
	if err := collect(r.metaRetention); err != nil {
		return nil, err
	}
	for _, w := range r.workers {
		if err := collect(w.retention); err != nil {
			return nil, err
		}
	}
	return out, nil
}
