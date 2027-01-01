// Package tablettl drives background row TTL expiration per Data Shard and
// owns all osmia_table_ttl_* metric counters, oldest-overdue state, and
// episode-deduplicated skip reporting.
//
// Invariants:
//   - Each Data Shard runs at most one chunk at a time on its own Autonomous
//     background.Task.
//   - Deadlines are evaluated exclusively against the DeletableUpTo cutoff
//     returned by ExecuteTTLChunk, never Machine.LeaderTime(). Wake waits
//     delegate to Config.WaitFor while metrics overdue stays on Config.Now.
//   - Pre-step leadership, pause backoff and pause state, and disk-full gating
//     run through chunkrunner.YieldGate. While BackgroundPaused or DISK_FULL
//     holds, no chunk commits, no skip is counted or logged, and the last
//     known oldest overdue deadline stays preserved so
//     osmia_table_ttl_oldest_overdue_seconds keeps growing with the clock.
//   - Backoff is isolated across pauseBackoff, listBackoff, tableBackoff, and
//     tenantListBackoff inside a chunkrunner.KeyedBackoff using monotonic
//     background.Executor.Elapsed timestamps and absolute background.Until(at)
//     wakeups. ResetTerm increments the generation fence and clears backoff
//     deadlines while preserving per-table metrics and skip episodes; stale
//     in-flight completions drop their backoff update and return
//     background.Now().
//   - Fenced tenants are held before scanning and on FenceRejected without
//     counting skips, logging table_ttl_row_skipped, or contributing to
//     oldest_overdue_seconds.
//   - table_ttl_row_skipped is reported once per
//     (shard_id, schema_name, table_name, reason) episode until a completed
//     table pass observes no skip for that reason.
//   - On conflict, a partition retries up to maxChunkConflicts times and then
//     records a table conflict while continuing to the remaining partitions
//     so one conflicting tenant cannot starve others; the table then backs off
//     by conflictBackoffInterval on Executor.Elapsed and table rotation
//     advances via nextTableID.
//   - Data-only wakes coalesce within dataWakeCoalesceInterval on
//     Executor.Elapsed unless a backoff or knownNextDeadline is due; urgent
//     wakes (catalog changes, control state, snapshot installs) bypass
//     coalescing immediately.
//   - On TTLChunkTooLarge, scan-phase failures and first-row Phase 2 failures
//     shrink via chunkrunner.ScanCap down to one row. A single oversized row
//     reports an error and advances past its FailedPK without ending the
//     partition.
//   - When a committed chunk reports PeekIncomplete or PeekErr, its committed
//     counters are still folded, PeekErr is reported when non-nil, and the pass
//     is marked incomplete so it retries after retryInterval without clearing
//     knownNextDeadline.
//   - knownNextDeadline holds the earliest future deadline observed for rows
//     left in the table (never rows deleted by row TTL). It folds during a
//     pass on committed outcomes, replaces the prior value when a table pass
//     completes cleanly, and combines with oldestDeadline to drive wake
//     scheduling and osmia_table_ttl_oldest_overdue_seconds (0 when none is
//     overdue).
package tablettl

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/chunkrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	conflictBackoffInterval  = 10 * time.Millisecond
	dataWakeCoalesceInterval = 100 * time.Millisecond
	retryInterval            = 100 * time.Millisecond
	backoffBase              = retryInterval
	backoffMax               = time.Minute
	maxChunkConflicts        = 2
)

//sumtype:decl
type ttlBackoffKey interface{ ttlBackoffKey() }

type pauseBackoff struct{}
type listBackoff struct{}
type tableBackoff struct{ ID ids.ObjectID }
type tenantListBackoff struct{ ID ids.ObjectID }

func (pauseBackoff) ttlBackoffKey()      {}
func (listBackoff) ttlBackoffKey()       {}
func (tableBackoff) ttlBackoffKey()      {}
func (tenantListBackoff) ttlBackoffKey() {}

// Config supplies narrow shard and queryprocessor callbacks for Runner.
// Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Now                     func() ids.EpochMicros
	WaitFor                 func(ids.EpochMicros) time.Duration
	ShardLeading            func(shardID ids.ShardID) bool
	IsBackgroundPaused      func(ctx context.Context) (bool, error)
	IsShardBackgroundPaused func(ctx context.Context, shardID ids.ShardID) (bool, error)
	IsDiskFull              func() bool
	ListShardTTLTables      func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.TTLTableTarget, error)
	ListTTLTableTenants     func(ctx context.Context, shardID ids.ShardID, tableID ids.ObjectID, tenantTypeID ids.TenantTypeID) ([]keyspace.Tenant, error)
	IsTTLTenantFenced       func(ctx context.Context, shardID ids.ShardID, kt keyspace.Tenant) (bool, error)
	ExecuteTTLChunk         func(ctx context.Context, shardID ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error)
	ReportRowSkipped        func(ctx context.Context, shardID ids.ShardID, schemaIdent, tableIdent dberr.Ident, reason metrics.TableTTLSkipReason)
	ReportError             func(ctx context.Context, shardID ids.ShardID, tableID ids.ObjectID, err error)
}

type tableState struct {
	schemaName        string
	tableName         string
	deletedRows       uint64
	skippedRows       map[metrics.TableTTLSkipReason]uint64
	activeSkips       map[metrics.TableTTLSkipReason]struct{}
	oldestDeadline    opt.Val[time.Time]
	knownNextDeadline opt.Val[time.Time]
}

type shardWorker struct {
	shardID      ids.ShardID
	task         atomic.Pointer[background.Task]
	catalogDirty atomic.Bool
	hasTables    atomic.Bool
	urgentWake   atomic.Bool

	mu                       sync.Mutex
	backoff                  chunkrunner.KeyedBackoff[ttlBackoffKey]
	tables                   map[ids.ObjectID]*tableState
	nextTableID              opt.Val[ids.ObjectID]
	lastDataElapsed          opt.Val[time.Duration]
	dataWakePending          bool
	dataDeferredUntilElapsed opt.Val[time.Duration]
	idleWaitDeadline         opt.Val[time.Time]
}

// Runner owns one autonomous TTL expiration task per Data Shard and the
// in-memory metric and skip-episode state for every table it manages.
type Runner struct {
	executor      *background.Executor
	stopOnFailure func(error)
	cfg           atomic.Pointer[Config]
	workers       []*shardWorker
	byID          map[ids.ShardID]*shardWorker
}

// New constructs a Runner shell without registering background tasks.
// WakeShard, WakeAll, ResetTerm, Metrics, and Close are safe no-ops before
// Start.
func New(executor *background.Executor, dataShardIDs []ids.ShardID, stopOnFailure func(error)) *Runner {
	idsCopy := slices.Clone(dataShardIDs)
	workers := make([]*shardWorker, len(idsCopy))
	byID := make(map[ids.ShardID]*shardWorker, len(idsCopy))
	for i, sid := range idsCopy {
		w := &shardWorker{
			shardID: sid,
			backoff: chunkrunner.NewKeyedBackoff[ttlBackoffKey](backoffBase, backoffMax),
			tables:  map[ids.ObjectID]*tableState{},
		}
		w.catalogDirty.Store(true)
		workers[i] = w
		byID[sid] = w
	}
	return &Runner{
		executor:      executor,
		stopOnFailure: stopOnFailure,
		workers:       workers,
		byID:          byID,
	}
}

// Start binds cfg, registers one Autonomous task per Data Shard, and wakes all
// shard workers for initial discovery.
func (r *Runner) Start(cfg Config) {
	r.cfg.Store(&cfg)
	for _, w := range r.workers {
		w.task.Store(r.executor.Register("table ttl "+string(w.shardID), background.Autonomous, func(ctx context.Context) (background.Next, error) {
			return r.shardStep(ctx, w)
		}, r.stopOnFailure))
	}
	r.WakeAll()
}

// ResetTerm increments the backoff generation and clears backoff deadlines for
// shardID (every Data Shard worker for shardmap.MetaID, or that Data Shard
// worker alone) while preserving per-table metrics and skip episodes. It is a
// no-op on a nil Runner.
func (r *Runner) ResetTerm(shardID ids.ShardID) {
	if r == nil {
		return
	}
	if shardID == shardmap.MetaID {
		for _, w := range r.workers {
			w.resetTerm()
		}
		return
	}
	if w, ok := r.byID[shardID]; ok {
		w.resetTerm()
	}
}

func (w *shardWorker) resetTerm() {
	w.mu.Lock()
	w.backoff.ResetTerm()
	w.dataDeferredUntilElapsed = opt.None[time.Duration]()
	w.mu.Unlock()
}

func (w *shardWorker) recordExpNext(gen uint64, key ttlBackoffKey, at, now time.Duration) background.Next {
	w.mu.Lock()
	_, applied := w.backoff.RecordExp(gen, key, at)
	next := w.backoff.NextIdle(now)
	w.mu.Unlock()
	if !applied {
		return background.Now()
	}
	return next
}

// WakeShard wakes the TTL worker of shardID if known. When catalogChanged is
// true, the worker re-scans the shard's descriptors immediately even if it
// previously saw no TTL tables. Data-only wakes coalesce within
// dataWakeCoalesceInterval after the previous data run.
func (r *Runner) WakeShard(shardID ids.ShardID, catalogChanged bool) {
	if r == nil {
		return
	}
	w, ok := r.byID[shardID]
	if !ok {
		return
	}
	if catalogChanged {
		w.catalogDirty.Store(true)
		r.wakeWorkerUrgent(w)
		return
	}
	r.wakeWorkerData(w)
}

// WakeAll marks every Data Shard for descriptor discovery and wakes all workers
// immediately.
func (r *Runner) WakeAll() {
	if r == nil {
		return
	}
	for _, w := range r.workers {
		w.catalogDirty.Store(true)
		r.wakeWorkerUrgent(w)
	}
}

// WakeAllData wakes every Data Shard worker that has pending discovery or known
// TTL tables without forcing descriptor re-scans on shards without TTL tables.
// When coalesce is true, consecutive wakes within dataWakeCoalesceInterval are
// coalesced into a single pass.
func (r *Runner) WakeAllData(coalesce bool) {
	if r == nil {
		return
	}
	for _, w := range r.workers {
		if !w.catalogDirty.Load() && !w.hasTables.Load() {
			continue
		}
		if coalesce {
			r.wakeWorkerData(w)
		} else {
			r.wakeWorkerUrgent(w)
		}
	}
}

func (r *Runner) wakeWorkerUrgent(w *shardWorker) {
	w.urgentWake.Store(true)
	w.mu.Lock()
	w.dataDeferredUntilElapsed = opt.None[time.Duration]()
	w.idleWaitDeadline = opt.None[time.Time]()
	w.mu.Unlock()
	if t := w.task.Load(); t != nil {
		t.Wake()
	}
}

func (r *Runner) wakeWorkerData(w *shardWorker) {
	if !w.catalogDirty.Load() && !w.hasTables.Load() {
		return
	}
	if r.executor != nil {
		el := r.executor.Elapsed()
		w.mu.Lock()
		w.idleWaitDeadline = opt.None[time.Time]()
		if until, ok := w.dataDeferredUntilElapsed.Get(); ok && el < until && until-el <= dataWakeCoalesceInterval {
			w.dataWakePending = true
			w.mu.Unlock()
			return
		}
		w.dataWakePending = true
		w.mu.Unlock()
	}
	if t := w.task.Load(); t != nil {
		t.Wake()
	}
}

// Close stops every Data Shard TTL worker and waits for in-flight steps.
func (r *Runner) Close() error {
	if r == nil {
		return nil
	}
	var err error
	for _, w := range r.workers {
		t := w.task.Load()
		if t == nil {
			continue
		}
		if terr := t.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = errors.Join(err, terr)
		}
	}
	return err
}

// Metrics returns leader-only osmia_table_ttl_* snapshots for every table on
// every Data Shard currently led by this node.
func (r *Runner) Metrics() []metrics.TableTTLStats {
	if r == nil {
		return nil
	}
	cfg := r.cfg.Load()
	if cfg == nil {
		return nil
	}
	now := cfg.Now()
	var out []metrics.TableTTLStats
	for _, w := range r.workers {
		if !cfg.ShardLeading(w.shardID) {
			continue
		}
		w.mu.Lock()
		for _, ts := range w.tables {
			var overdue time.Duration
			effective := mergeMinTime(ts.oldestDeadline, ts.knownNextDeadline)
			if d, ok := effective.Get(); ok {
				if diff := now.DelaySince(ids.EpochMicrosOf(d)); diff > 0 {
					var ok bool
					if overdue, ok = diff.Duration(); !ok {
						overdue = time.Duration(math.MaxInt64)
					}
				}
			}
			out = append(out, metrics.TableTTLStats{
				ShardID:       w.shardID,
				SchemaName:    ts.schemaName,
				TableName:     ts.tableName,
				DeletedRows:   ts.deletedRows,
				SkippedRows:   maps.Clone(ts.skippedRows),
				OldestOverdue: overdue,
			})
		}
		w.mu.Unlock()
	}
	return out
}

func minTime(cur opt.Val[time.Time], next time.Time) opt.Val[time.Time] {
	if prev, ok := cur.Get(); ok && !next.Before(prev) {
		return cur
	}
	return opt.Some(next)
}

func mergeMinTime(cur, other opt.Val[time.Time]) opt.Val[time.Time] {
	t, ok := other.Get()
	if !ok {
		return cur
	}
	return minTime(cur, t)
}

func (r *Runner) ensureTable(w *shardWorker, tbl queryprocessor.TTLTableTarget) *tableState {
	w.mu.Lock()
	defer w.mu.Unlock()
	ts, ok := w.tables[tbl.TableID]
	if !ok {
		ts = &tableState{
			schemaName:  tbl.SchemaName,
			tableName:   tbl.TableName,
			skippedRows: map[metrics.TableTTLSkipReason]uint64{},
			activeSkips: map[metrics.TableTTLSkipReason]struct{}{},
		}
		w.tables[tbl.TableID] = ts
		return ts
	}
	ts.schemaName = tbl.SchemaName
	ts.tableName = tbl.TableName
	return ts
}

func (r *Runner) pruneTables(w *shardWorker, gen uint64, live []queryprocessor.TTLTableTarget) {
	keep := make(map[ids.ObjectID]struct{}, len(live))
	for _, t := range live {
		keep[t.TableID] = struct{}{}
	}
	w.mu.Lock()
	w.backoff.Clear(gen, listBackoff{})
	maps.DeleteFunc(w.tables, func(id ids.ObjectID, _ *tableState) bool {
		_, ok := keep[id]
		return !ok
	})
	w.backoff.DeleteFunc(gen, func(k ttlBackoffKey) bool {
		switch k := k.(type) {
		case pauseBackoff, listBackoff:
			return false
		case tableBackoff:
			_, ok := keep[k.ID]
			return !ok
		case tenantListBackoff:
			_, ok := keep[k.ID]
			return !ok
		default:
			return false
		}
	})
	w.mu.Unlock()
}

func (r *Runner) deleteTable(w *shardWorker, gen uint64, tableID ids.ObjectID) {
	w.mu.Lock()
	delete(w.tables, tableID)
	w.backoff.Clear(gen, tableBackoff{ID: tableID})
	w.backoff.Clear(gen, tenantListBackoff{ID: tableID})
	w.mu.Unlock()
}

func (r *Runner) recordSkip(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget, reason metrics.TableTTLSkipReason, seen map[metrics.TableTTLSkipReason]struct{}) {
	seen[reason] = struct{}{}
	w.mu.Lock()
	ts := w.tables[tbl.TableID]
	if ts == nil {
		w.mu.Unlock()
		return
	}
	ts.skippedRows[reason]++
	_, alreadyActive := ts.activeSkips[reason]
	if !alreadyActive {
		ts.activeSkips[reason] = struct{}{}
	}
	w.mu.Unlock()
	if !alreadyActive && cfg.ReportRowSkipped != nil {
		cfg.ReportRowSkipped(ctx, w.shardID, tbl.SchemaIdent, tbl.TableIdent, reason)
	}
}

func (r *Runner) recordCommitted(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget, out queryprocessor.TTLChunkCommitted, seen map[metrics.TableTTLSkipReason]struct{}) {
	w.mu.Lock()
	ts := w.tables[tbl.TableID]
	if ts != nil {
		ts.deletedRows += out.DeletedRows
		ts.oldestDeadline = mergeMinTime(ts.oldestDeadline, out.OldestOverdue)
		ts.knownNextDeadline = mergeMinTime(ts.knownNextDeadline, out.NextFutureDeadline)
	}
	w.mu.Unlock()
	for _, sk := range out.Skipped {
		r.recordSkip(ctx, cfg, w, tbl, sk.Reason, seen)
	}
}

func (r *Runner) finishTablePass(w *shardWorker, tableID ids.ObjectID, oldest, nextFuture opt.Val[time.Time], seen map[metrics.TableTTLSkipReason]struct{}) {
	w.mu.Lock()
	ts := w.tables[tableID]
	if ts != nil {
		ts.oldestDeadline = oldest
		ts.knownNextDeadline = nextFuture
		ts.activeSkips = seen
	}
	w.mu.Unlock()
}

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Idle(), nil
	}
	if !w.catalogDirty.Load() && !w.hasTables.Load() {
		return background.Idle(), nil
	}
	el := r.executor.Elapsed()
	w.mu.Lock()
	gen := w.backoff.Gen()
	w.mu.Unlock()

	gate := chunkrunner.YieldGate{
		Leading:       func() bool { return cfg.ShardLeading(w.shardID) },
		IsPaused:      cfg.IsBackgroundPaused,
		IsShardPaused: func(ctx context.Context) (bool, error) { return cfg.IsShardBackgroundPaused(ctx, w.shardID) },
		IsDiskFull:    cfg.IsDiskFull,
		IgnorePause:   testport.Enabled && testport.Defect(testport.DefectTableTTLIgnoreBackgroundPaused),
	}
	gateOut := gate.Check(ctx,
		func() (bool, background.Next) {
			w.mu.Lock()
			defer w.mu.Unlock()
			if !w.backoff.Due(pauseBackoff{}, el) {
				return false, w.backoff.NextIdle(el)
			}
			return true, background.Next{}
		},
		func() {
			w.mu.Lock()
			w.backoff.Clear(gen, pauseBackoff{})
			w.mu.Unlock()
		},
	)
	switch out := gateOut.(type) {
	case chunkrunner.YieldProceed:
	case chunkrunner.YieldHold:
		return out.Next, nil
	case chunkrunner.YieldPauseError:
		if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		cfg.ReportError(ctx, w.shardID, 0, out.Err)
		return w.recordExpNext(gen, pauseBackoff{}, r.executor.Elapsed(), el), nil
	default:
		return background.Idle(), nil
	}

	urgent := w.urgentWake.Swap(false)
	w.mu.Lock()
	idleDeadline := opt.None[time.Time]()
	if !urgent && !w.catalogDirty.Load() {
		idleDeadline = w.idleWaitDeadline
	}
	w.mu.Unlock()
	if at, ok := idleDeadline.Get(); ok {
		if rem := cfg.WaitFor(ids.EpochMicrosOf(at)); rem > 0 {
			return background.After(rem), nil
		}
	}
	w.mu.Lock()
	w.idleWaitDeadline = opt.None[time.Time]()
	if lastData, ok := w.lastDataElapsed.Get(); !urgent && w.dataWakePending && ok {
		since := el - lastData
		if since >= 0 && since < dataWakeCoalesceInterval {
			hasDue := w.backoff.HasDue(el)
			deferUntil := lastData + dataWakeCoalesceInterval
			if !hasDue {
				if bu, has := w.backoff.EarliestAfter(el); has && bu < deferUntil {
					deferUntil = bu
				}
				for _, ts := range w.tables {
					if d, ok := ts.knownNextDeadline.Get(); ok {
						rem := cfg.WaitFor(ids.EpochMicrosOf(d))
						if rem <= 0 {
							hasDue = true
							break
						}
						if rem < deferUntil-el {
							deferUntil = el + rem
						}
					}
				}
			}
			if !hasDue {
				w.dataDeferredUntilElapsed = opt.Some(deferUntil)
				w.mu.Unlock()
				return background.Until(deferUntil), nil
			}
		}
	}
	w.dataWakePending = false
	w.dataDeferredUntilElapsed = opt.None[time.Duration]()
	if !urgent {
		w.lastDataElapsed = opt.Some(el)
	}
	startAfterID := w.nextTableID
	listDue := w.backoff.Due(listBackoff{}, el)
	listNext := w.backoff.NextIdle(el)
	w.mu.Unlock()
	if !listDue {
		return listNext, nil
	}

	w.catalogDirty.Store(false)
	tables, err := cfg.ListShardTTLTables(ctx, w.shardID)
	if err != nil {
		w.catalogDirty.Store(true)
		if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
			return background.Idle(), nil
		}
		cfg.ReportError(ctx, w.shardID, 0, err)
		return w.recordExpNext(gen, listBackoff{}, r.executor.Elapsed(), el), nil
	}
	w.hasTables.Store(len(tables) > 0)
	r.pruneTables(w, gen, tables)
	if len(tables) == 0 {
		return background.Idle(), nil
	}

	startIdx := 0
	if startID, ok := startAfterID.Get(); ok {
		for i, tbl := range tables {
			if tbl.TableID >= startID {
				startIdx = i
				break
			}
		}
	}

	var (
		shardNextWake   opt.Val[time.Time]
		shardNeedsRetry bool
		nextStartID     opt.Val[ids.ObjectID]
	)
	for offset := range len(tables) {
		if ctx.Err() != nil {
			return background.Idle(), nil
		}
		idx := (startIdx + offset) % len(tables)
		tbl := tables[idx]
		r.ensureTable(w, tbl)
		w.mu.Lock()
		tableDue := w.backoff.Due(tableBackoff{ID: tbl.TableID}, el) && w.backoff.Due(tenantListBackoff{ID: tbl.TableID}, el)
		w.mu.Unlock()
		if !tableDue {
			continue
		}
		tRes := r.runTablePass(ctx, cfg, w, gen, tbl)
		shardNextWake = mergeMinTime(shardNextWake, tRes.nextFuture)
		if tRes.held {
			return tRes.holdNext, nil
		}
		if tRes.conflict {
			if !tRes.errBackedOff {
				curEl := r.executor.Elapsed()
				w.mu.Lock()
				applied := w.backoff.RecordFixed(gen, tableBackoff{ID: tbl.TableID}, curEl, conflictBackoffInterval)
				w.mu.Unlock()
				if !applied {
					return background.Now(), nil
				}
			}
			if !nextStartID.IsSome() {
				nextStartID = opt.Some(tables[(idx+1)%len(tables)].TableID)
			}
			continue
		}
		if !tRes.incomplete {
			w.mu.Lock()
			w.backoff.Clear(gen, tableBackoff{ID: tbl.TableID})
			w.mu.Unlock()
		}
		if tRes.needsRetry {
			shardNeedsRetry = true
		}
	}
	curEl := r.executor.Elapsed()
	w.mu.Lock()
	w.nextTableID = nextStartID
	until, hasUntil := w.backoff.EarliestAfter(el)
	w.mu.Unlock()
	if shardNeedsRetry {
		retryAt := curEl + retryInterval
		if !hasUntil || retryAt < until {
			until = retryAt
			hasUntil = true
		}
	}
	if hasUntil {
		if at, hasAt := shardNextWake.Get(); hasAt {
			rem := cfg.WaitFor(ids.EpochMicrosOf(at))
			if rem <= 0 {
				rem = retryInterval
			}
			if rem < until-curEl {
				return background.After(rem), nil
			}
		}
		return background.Until(until), nil
	}
	if at, has := shardNextWake.Get(); has {
		rem := cfg.WaitFor(ids.EpochMicrosOf(at))
		if rem <= 0 {
			rem = retryInterval
		} else {
			w.mu.Lock()
			if !w.catalogDirty.Load() && !w.urgentWake.Load() && !w.dataWakePending {
				w.idleWaitDeadline = opt.Some(at)
			}
			w.mu.Unlock()
		}
		return background.After(rem), nil
	}
	return background.Idle(), nil
}

type tablePassResult struct {
	holdNext     background.Next
	held         bool
	conflict     bool
	incomplete   bool
	needsRetry   bool
	errBackedOff bool
	nextFuture   opt.Val[time.Time]
}

func (r *Runner) runTablePass(ctx context.Context, cfg *Config, w *shardWorker, gen uint64, tbl queryprocessor.TTLTableTarget) tablePassResult {
	var partitions []opt.Val[keyspace.Tenant]
	if !tbl.HasTenant {
		partitions = []opt.Val[keyspace.Tenant]{opt.None[keyspace.Tenant]()}
	} else {
		tenants, err := cfg.ListTTLTableTenants(ctx, w.shardID, tbl.TableID, tbl.TenantTypeID)
		if err != nil {
			if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
				return tablePassResult{holdNext: background.Idle(), held: true, incomplete: true}
			}
			cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
			curEl := r.executor.Elapsed()
			w.mu.Lock()
			_, applied := w.backoff.RecordExp(gen, tenantListBackoff{ID: tbl.TableID}, curEl)
			w.mu.Unlock()
			if !applied {
				return tablePassResult{holdNext: background.Now(), held: true, incomplete: true}
			}
			return tablePassResult{incomplete: true}
		}
		w.mu.Lock()
		w.backoff.Clear(gen, tenantListBackoff{ID: tbl.TableID})
		w.mu.Unlock()
		partitions = make([]opt.Val[keyspace.Tenant], len(tenants))
		for i, kt := range tenants {
			partitions[i] = opt.Some(kt)
		}
	}

	var out tablePassResult
	passOldest := opt.None[time.Time]()
	passSkips := map[metrics.TableTTLSkipReason]struct{}{}
	skipFenceDefect := testport.Enabled && testport.Defect(testport.DefectTableTTLSkipFenceCheck)

	for _, tnOpt := range partitions {
		if ctx.Err() != nil {
			out.holdNext = background.Idle()
			out.held = true
			out.incomplete = true
			return out
		}
		if kt, has := tnOpt.Get(); has && !skipFenceDefect {
			fenced, err := cfg.IsTTLTenantFenced(ctx, w.shardID, kt)
			if err != nil {
				if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
					out.holdNext = background.Idle()
					out.held = true
					out.incomplete = true
					return out
				}
				cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
				curEl := r.executor.Elapsed()
				w.mu.Lock()
				_, applied := w.backoff.RecordExp(gen, tableBackoff{ID: tbl.TableID}, curEl)
				w.mu.Unlock()
				if !applied {
					out.holdNext = background.Now()
					out.held = true
					out.incomplete = true
					return out
				}
				out.incomplete = true
				out.errBackedOff = true
				return out
			}
			if fenced {
				continue
			}
		}
		pRes := r.runPartitionPass(ctx, cfg, w, gen, tbl, tnOpt, passSkips)
		passOldest = mergeMinTime(passOldest, pRes.oldestOverdue)
		out.nextFuture = mergeMinTime(out.nextFuture, pRes.nextFuture)
		switch pRes.status {
		case partDone, partFenced:
		case partTableGone:
			r.deleteTable(w, gen, tbl.TableID)
			return tablePassResult{nextFuture: out.nextFuture}
		case partHeld:
			out.holdNext = pRes.holdNext
			out.held = true
			out.incomplete = true
			return out
		case partConflict:
			out.conflict = true
			out.incomplete = true
		case partError:
			out.incomplete = true
			out.needsRetry = out.needsRetry || pRes.needsRetry
			out.errBackedOff = out.errBackedOff || pRes.errBackedOff
		}
	}
	if !out.incomplete {
		r.finishTablePass(w, tbl.TableID, passOldest, out.nextFuture, passSkips)
	}
	return out
}

type partStatus uint8

const (
	partDone partStatus = iota
	partFenced
	partTableGone
	partHeld
	partConflict
	partError
)

type partitionPassResult struct {
	status        partStatus
	holdNext      background.Next
	needsRetry    bool
	errBackedOff  bool
	oldestOverdue opt.Val[time.Time]
	nextFuture    opt.Val[time.Time]
}

func (r *Runner) runPartitionPass(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	gen uint64,
	tbl queryprocessor.TTLTableTarget,
	tnOpt opt.Val[keyspace.Tenant],
	passSkips map[metrics.TableTTLSkipReason]struct{},
) partitionPassResult {
	var (
		res            partitionPassResult
		afterPK        opt.Val[[]byte]
		scanCap        chunkrunner.ScanCap
		partIncomplete bool
		conflicts      int
	)
	completeStatus := func() partStatus {
		if partIncomplete {
			return partError
		}
		return partDone
	}
	for {
		if ctx.Err() != nil {
			res.status = partHeld
			res.holdNext = background.Idle()
			return res
		}
		req := queryprocessor.TTLChunkRequest{
			TableID:     tbl.TableID,
			Tenant:      tnOpt,
			AfterPK:     afterPK,
			MaxScanRows: scanCap.Current(),
		}
		outcome, err := cfg.ExecuteTTLChunk(ctx, w.shardID, req)
		if err != nil {
			if ctx.Err() != nil || !cfg.ShardLeading(w.shardID) {
				res.status = partHeld
				res.holdNext = background.Idle()
				return res
			}
			cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
			curEl := r.executor.Elapsed()
			w.mu.Lock()
			_, applied := w.backoff.RecordExp(gen, tableBackoff{ID: tbl.TableID}, curEl)
			w.mu.Unlock()
			if !applied {
				res.status = partHeld
				res.holdNext = background.Now()
				return res
			}
			res.status = partError
			res.errBackedOff = true
			return res
		}
		switch out := outcome.(type) {
		case queryprocessor.TTLChunkCommitted:
			conflicts = 0
			r.recordCommitted(ctx, cfg, w, tbl, out, passSkips)
			res.oldestOverdue = mergeMinTime(res.oldestOverdue, out.OldestOverdue)
			res.nextFuture = mergeMinTime(res.nextFuture, out.NextFutureDeadline)
			if out.PeekErr != nil {
				cfg.ReportError(ctx, w.shardID, tbl.TableID, out.PeekErr)
			}
			if out.PeekIncomplete || out.PeekErr != nil {
				partIncomplete = true
				res.needsRetry = true
			}
			scanCap.Reset()
			if !out.ReachedEnd && out.LastPK.IsSome() {
				afterPK = out.LastPK
				continue
			}
			res.status = completeStatus()
			return res

		case queryprocessor.TTLChunkTooLarge:
			conflicts = 0
			if scanCap.ShrinkOnTooLarge(out.ScannedRows) {
				continue
			}
			cfg.ReportError(ctx, w.shardID, tbl.TableID, errors.New("table TTL single row exceeds transaction size or statement memory limit"))
			res.needsRetry = true
			if out.FailedPK.IsSome() {
				partIncomplete = true
				afterPK = out.FailedPK
				scanCap.Reset()
				continue
			}
			res.status = partError
			return res

		case queryprocessor.TTLChunkConflict:
			conflicts++
			if conflicts >= maxChunkConflicts {
				res.status = partConflict
				return res
			}
			continue

		case queryprocessor.TTLChunkFenced:
			res.status = partFenced
			return res

		case queryprocessor.TTLChunkHeld:
			res.status = partHeld
			res.holdNext = background.Idle()
			return res

		case queryprocessor.TTLChunkTableGone:
			res.status = partTableGone
			return res

		case queryprocessor.TTLChunkNotLeader:
			res.status = partHeld
			res.holdNext = background.Idle()
			return res

		default:
			res.status = partError
			res.needsRetry = true
			return res
		}
	}
}
