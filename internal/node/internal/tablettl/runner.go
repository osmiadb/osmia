// Package tablettl drives background row and column TTL expiration per Data
// Shard and owns all osmia_table_ttl_* metric counters, oldest-overdue state,
// and episode-deduplicated skip reporting.
//
// Invariants:
//   - Each Data Shard runs at most one chunk at a time on its own Autonomous
//     background.Task.
//   - Deadlines are evaluated exclusively against the DeletableUpTo cutoff
//     returned by ExecuteTTLChunk, never Machine.LeaderTime(). Wake waits
//     delegate to Config.WaitFor while metrics overdue stays on Config.Now.
//   - While BackgroundPaused or DISK_FULL holds, no chunk commits, no skip is
//     counted or logged, and the last known oldest overdue deadline stays
//     preserved so osmia_table_ttl_oldest_overdue_seconds keeps growing with
//     the clock.
//   - Fenced tenants are held before scanning and on FenceRejected without
//     counting skips, logging table_ttl_row_skipped, or contributing to
//     oldest_overdue_seconds.
//   - table_ttl_row_skipped is reported once per
//     (shard_id, schema_name, table_name, reason) episode until a completed
//     table pass observes no skip for that reason.
//   - On shared_data_size rejection, non-growing rows (EstDelta <= 0) are
//     retried first, then growing rows in halved groups down to one row, and
//     a single row that still fails is skipped as shared_data_size.
//   - On BUFFER_FULL / TENANT_QUOTA_EXCEEDED, multi-row chunks split in half
//     via OnlyPKs down to one row before the blocked (target, tenant) pair is
//     recorded in a pass-local set and the chunk is rebuilt; every distinct
//     blocked target is retried without an arbitrary cap. Splitting folds the
//     rejected chunk's Skipped, OldestOverdue, and NextFutureDeadline because
//     the retry groups cover only AppliedPKs; the single-row branch omits that
//     fold because it rebuilds the same range. A completed table pass that
//     observed buffer_full skips still updates oldestOverdue and skip-episode
//     state, and schedules a retry wake after retryInterval (bounded by any
//     nearer deadline) so rows drain once space returns.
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
//     shrink via MaxScanRows down to one row (or halve the retry group when
//     retrying OnlyPKs). A single oversized row reports an error and advances
//     past its FailedPK without ending the partition; retry groups that stop
//     with ReachedEnd=false keep their remaining keys.
//   - When a committed chunk reports PeekIncomplete or PeekErr, its committed
//     counters are still folded, PeekErr is reported when non-nil, and the pass
//     is marked incomplete so it retries after retryInterval without clearing
//     knownNextDeadline.
//   - knownNextDeadline holds the earliest future deadline observed for rows
//     left in the table (never rows deleted by row TTL). It folds during a
//     pass on committed, shared_data_size, and split buffer_full outcomes,
//     replaces the prior value when a table pass completes cleanly, and
//     combines with oldestDeadline to drive wake scheduling and
//     osmia_table_ttl_oldest_overdue_seconds (0 when none is overdue).
package tablettl

import (
	"bytes"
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
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	conflictBackoffInterval  = 10 * time.Millisecond
	dataWakeCoalesceInterval = 100 * time.Millisecond
	retryInterval            = 100 * time.Millisecond
	maxChunkConflicts        = 2
)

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
	schemaName          string
	tableName           string
	deletedRows         uint64
	clearedColumns      map[string]uint64
	skippedRows         map[metrics.TableTTLSkipReason]uint64
	activeSkips         map[metrics.TableTTLSkipReason]struct{}
	oldestDeadline      opt.Val[time.Time]
	knownNextDeadline   opt.Val[time.Time]
	backoffUntilElapsed opt.Val[time.Duration]
}

type shardWorker struct {
	shardID      ids.ShardID
	task         atomic.Pointer[background.Task]
	catalogDirty atomic.Bool
	hasTables    atomic.Bool
	urgentWake   atomic.Bool

	mu                       sync.Mutex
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
// WakeShard, WakeAll, Metrics, and Close are safe no-ops before Start.
func New(executor *background.Executor, dataShardIDs []ids.ShardID, stopOnFailure func(error)) *Runner {
	idsCopy := slices.Clone(dataShardIDs)
	workers := make([]*shardWorker, len(idsCopy))
	byID := make(map[ids.ShardID]*shardWorker, len(idsCopy))
	for i, sid := range idsCopy {
		w := &shardWorker{
			shardID: sid,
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
				ShardID:        w.shardID,
				SchemaName:     ts.schemaName,
				TableName:      ts.tableName,
				DeletedRows:    ts.deletedRows,
				ClearedColumns: maps.Clone(ts.clearedColumns),
				SkippedRows:    maps.Clone(ts.skippedRows),
				OldestOverdue:  overdue,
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
			schemaName:     tbl.SchemaName,
			tableName:      tbl.TableName,
			clearedColumns: map[string]uint64{},
			skippedRows:    map[metrics.TableTTLSkipReason]uint64{},
			activeSkips:    map[metrics.TableTTLSkipReason]struct{}{},
		}
		w.tables[tbl.TableID] = ts
		return ts
	}
	ts.schemaName = tbl.SchemaName
	ts.tableName = tbl.TableName
	return ts
}

func (r *Runner) pruneTables(w *shardWorker, live []queryprocessor.TTLTableTarget) {
	keep := make(map[ids.ObjectID]struct{}, len(live))
	for _, t := range live {
		keep[t.TableID] = struct{}{}
	}
	w.mu.Lock()
	maps.DeleteFunc(w.tables, func(id ids.ObjectID, _ *tableState) bool {
		_, ok := keep[id]
		return !ok
	})
	w.mu.Unlock()
}

func (r *Runner) deleteTable(w *shardWorker, tableID ids.ObjectID) {
	w.mu.Lock()
	delete(w.tables, tableID)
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

func (r *Runner) recordOverdue(w *shardWorker, tableID ids.ObjectID, oldest opt.Val[time.Time]) {
	d, ok := oldest.Get()
	if !ok {
		return
	}
	w.mu.Lock()
	if ts := w.tables[tableID]; ts != nil {
		ts.oldestDeadline = minTime(ts.oldestDeadline, d)
	}
	w.mu.Unlock()
}

func (r *Runner) recordNextFuture(w *shardWorker, tableID ids.ObjectID, next opt.Val[time.Time]) {
	d, ok := next.Get()
	if !ok {
		return
	}
	w.mu.Lock()
	if ts := w.tables[tableID]; ts != nil {
		ts.knownNextDeadline = minTime(ts.knownNextDeadline, d)
	}
	w.mu.Unlock()
}

func (r *Runner) setTableBackoff(w *shardWorker, tableID ids.ObjectID, until opt.Val[time.Duration]) {
	w.mu.Lock()
	if ts := w.tables[tableID]; ts != nil {
		ts.backoffUntilElapsed = until
	}
	w.mu.Unlock()
}

func (r *Runner) tableBackoff(w *shardWorker, tableID ids.ObjectID) (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ts := w.tables[tableID]; ts != nil {
		return ts.backoffUntilElapsed.Get()
	}
	return 0, false
}

func (r *Runner) recordCommitted(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget, out queryprocessor.TTLChunkCommitted, seen map[metrics.TableTTLSkipReason]struct{}) {
	w.mu.Lock()
	ts := w.tables[tbl.TableID]
	if ts != nil {
		ts.deletedRows += out.DeletedRows
		for _, col := range out.ClearedColumns {
			ts.clearedColumns[col.Name] += col.Count
		}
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
	if !testport.Enabled || !testport.Defect(testport.DefectTableTTLIgnoreBackgroundPaused) {
		paused, err := cfg.IsBackgroundPaused(ctx)
		if err == nil && !paused {
			paused, err = cfg.IsShardBackgroundPaused(ctx, w.shardID)
		}
		if err != nil {
			if ctx.Err() != nil {
				return background.Idle(), nil
			}
			cfg.ReportError(ctx, w.shardID, 0, err)
			return background.After(retryInterval), nil
		}
		if paused {
			return background.Idle(), nil
		}
	}
	if cfg.IsDiskFull() {
		return background.Idle(), nil
	}

	el := r.executor.Elapsed()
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
			hasDue := false
			deferUntil := lastData + dataWakeCoalesceInterval
			for _, ts := range w.tables {
				if bu, has := ts.backoffUntilElapsed.Get(); has {
					if bu <= el {
						hasDue = true
						break
					}
					if bu < deferUntil {
						deferUntil = bu
					}
				}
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
	w.mu.Unlock()

	w.catalogDirty.Store(false)
	tables, err := cfg.ListShardTTLTables(ctx, w.shardID)
	if err != nil {
		w.catalogDirty.Store(true)
		if ctx.Err() != nil {
			return background.Idle(), nil
		}
		cfg.ReportError(ctx, w.shardID, 0, err)
		return background.After(retryInterval), nil
	}
	w.hasTables.Store(len(tables) > 0)
	r.pruneTables(w, tables)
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
		shardNextWake     opt.Val[time.Time]
		shardBackoffUntil opt.Val[time.Duration]
		shardIncomplete   bool
		nextStartID       opt.Val[ids.ObjectID]
	)
	minDur := func(cur opt.Val[time.Duration], next time.Duration) opt.Val[time.Duration] {
		if prev, ok := cur.Get(); ok && prev <= next {
			return cur
		}
		return opt.Some(next)
	}
	for offset := range len(tables) {
		if ctx.Err() != nil {
			return background.Idle(), nil
		}
		idx := (startIdx + offset) % len(tables)
		tbl := tables[idx]
		r.ensureTable(w, tbl)
		if bu, has := r.tableBackoff(w, tbl.TableID); has && el < bu && bu-el <= conflictBackoffInterval {
			shardBackoffUntil = minDur(shardBackoffUntil, bu)
			continue
		}
		next, held, conflict, incomplete, nextFuture := r.runTablePass(ctx, cfg, w, tbl)
		shardNextWake = mergeMinTime(shardNextWake, nextFuture)
		if held {
			return next, nil
		}
		if conflict {
			until := r.executor.Elapsed() + conflictBackoffInterval
			r.setTableBackoff(w, tbl.TableID, opt.Some(until))
			shardBackoffUntil = minDur(shardBackoffUntil, until)
			if !nextStartID.IsSome() {
				nextStartID = opt.Some(tables[(idx+1)%len(tables)].TableID)
			}
			continue
		}
		r.setTableBackoff(w, tbl.TableID, opt.None[time.Duration]())
		if incomplete {
			shardIncomplete = true
		}
	}
	w.mu.Lock()
	w.nextTableID = nextStartID
	w.mu.Unlock()
	if shardIncomplete {
		shardBackoffUntil = minDur(shardBackoffUntil, r.executor.Elapsed()+retryInterval)
	}
	if until, has := shardBackoffUntil.Get(); has {
		if at, hasAt := shardNextWake.Get(); hasAt {
			rem := cfg.WaitFor(ids.EpochMicrosOf(at))
			if rem <= 0 {
				rem = retryInterval
			}
			if rem < until-r.executor.Elapsed() {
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

func (r *Runner) runTablePass(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget) (holdNext background.Next, held bool, conflict bool, incomplete bool, nextFuture opt.Val[time.Time]) {
	var partitions []opt.Val[keyspace.Tenant]
	if !tbl.HasTenant {
		partitions = []opt.Val[keyspace.Tenant]{opt.None[keyspace.Tenant]()}
	} else {
		tenants, err := cfg.ListTTLTableTenants(ctx, w.shardID, tbl.TableID, tbl.TenantTypeID)
		if err != nil {
			if ctx.Err() == nil {
				cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
			}
			return background.After(retryInterval), true, false, true, opt.None[time.Time]()
		}
		partitions = make([]opt.Val[keyspace.Tenant], len(tenants))
		for i, kt := range tenants {
			partitions[i] = opt.Some(kt)
		}
	}

	passOldest := opt.None[time.Time]()
	passSkips := map[metrics.TableTTLSkipReason]struct{}{}
	blockedTargets := map[queryprocessor.TTLBlockedTarget]struct{}{}
	skipFenceDefect := testport.Enabled && testport.Defect(testport.DefectTableTTLSkipFenceCheck)
	passIncomplete := false
	passConflict := false

	for _, tnOpt := range partitions {
		if ctx.Err() != nil {
			return background.Idle(), true, false, true, nextFuture
		}
		if kt, has := tnOpt.Get(); has && !skipFenceDefect {
			fenced, err := cfg.IsTTLTenantFenced(ctx, w.shardID, kt)
			if err != nil {
				if ctx.Err() == nil {
					cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
				}
				return background.After(retryInterval), true, false, true, nextFuture
			}
			if fenced {
				continue
			}
		}
		pRes := r.runPartitionPass(ctx, cfg, w, tbl, tnOpt, blockedTargets, passSkips)
		passOldest = mergeMinTime(passOldest, pRes.oldestOverdue)
		nextFuture = mergeMinTime(nextFuture, pRes.nextFuture)
		switch pRes.status {
		case partDone, partFenced:
		case partTableGone:
			r.deleteTable(w, tbl.TableID)
			return background.Idle(), false, false, false, nextFuture
		case partHeld:
			return pRes.holdNext, true, false, true, nextFuture
		case partConflict:
			passConflict = true
			passIncomplete = true
		case partError:
			passIncomplete = true
		}
	}
	if !passIncomplete {
		r.finishTablePass(w, tbl.TableID, passOldest, nextFuture, passSkips)
	}
	if passConflict {
		return background.After(conflictBackoffInterval), false, true, true, nextFuture
	}
	_, hasBufferFull := passSkips[metrics.TableTTLSkipBufferFull]
	return background.Idle(), false, false, passIncomplete || hasBufferFull, nextFuture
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
	oldestOverdue opt.Val[time.Time]
	nextFuture    opt.Val[time.Time]
}

type retryGroup struct {
	pks [][]byte
}

func remainingPKsAfter(pks [][]byte, last []byte) [][]byte {
	var rest [][]byte
	for _, pk := range pks {
		if bytes.Compare(pk, last) > 0 {
			rest = append(rest, pk)
		}
	}
	return rest
}

func (r *Runner) runPartitionPass(
	ctx context.Context,
	cfg *Config,
	w *shardWorker,
	tbl queryprocessor.TTLTableTarget,
	tnOpt opt.Val[keyspace.Tenant],
	blockedTargets map[queryprocessor.TTLBlockedTarget]struct{},
	passSkips map[metrics.TableTTLSkipReason]struct{},
) partitionPassResult {
	var (
		res            partitionPassResult
		afterPK        opt.Val[[]byte]
		scanRowCap     opt.Val[int]
		retryQueue     []retryGroup
		resumeAfterPK  opt.Val[[]byte]
		partIncomplete bool
		conflicts      int
	)
	finishRetryOrResume := func() bool {
		if len(retryQueue) > 0 {
			return false
		}
		if resumeAfterPK.IsSome() {
			afterPK = resumeAfterPK
			resumeAfterPK = opt.None[[]byte]()
			scanRowCap = opt.None[int]()
			return false
		}
		return true
	}
	completeStatus := func() partStatus {
		if partIncomplete {
			return partError
		}
		return partDone
	}
	for {
		if ctx.Err() != nil {
			res.status = partHeld
			return res
		}
		var onlyPKs [][]byte
		reqAfterPK := afterPK
		reqMaxScan := scanRowCap
		inRetry := len(retryQueue) > 0
		if inRetry {
			onlyPKs = retryQueue[0].pks
			reqAfterPK = opt.None[[]byte]()
			reqMaxScan = opt.None[int]()
		}
		var blockedSlice []queryprocessor.TTLBlockedTarget
		if len(blockedTargets) > 0 {
			blockedSlice = make([]queryprocessor.TTLBlockedTarget, 0, len(blockedTargets))
			for b := range blockedTargets {
				blockedSlice = append(blockedSlice, b)
			}
		}
		req := queryprocessor.TTLChunkRequest{
			TableID:        tbl.TableID,
			Tenant:         tnOpt,
			AfterPK:        reqAfterPK,
			OnlyPKs:        onlyPKs,
			MaxScanRows:    reqMaxScan,
			BlockedTargets: blockedSlice,
		}
		outcome, err := cfg.ExecuteTTLChunk(ctx, w.shardID, req)
		if err != nil {
			if ctx.Err() != nil {
				res.status = partHeld
				return res
			}
			cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
			res.status = partError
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
			}
			if inRetry {
				if !out.ReachedEnd {
					last, hasLast := out.LastPK.Get()
					if !hasLast {
						cfg.ReportError(ctx, w.shardID, tbl.TableID, errors.New("table TTL retry chunk stopped without a resume key"))
						res.status = partError
						return res
					}
					if rest := remainingPKsAfter(retryQueue[0].pks, last); len(rest) > 0 {
						retryQueue[0].pks = rest
						continue
					}
				}
				retryQueue = retryQueue[1:]
				if finishRetryOrResume() {
					res.status = completeStatus()
					return res
				}
				continue
			}
			scanRowCap = opt.None[int]()
			if !out.ReachedEnd && out.LastPK.IsSome() {
				afterPK = out.LastPK
				continue
			}
			res.status = completeStatus()
			return res

		case queryprocessor.TTLChunkSharedDataSize:
			conflicts = 0
			for _, sk := range out.Skipped {
				r.recordSkip(ctx, cfg, w, tbl, sk.Reason, passSkips)
			}
			res.oldestOverdue = mergeMinTime(res.oldestOverdue, out.OldestOverdue)
			res.nextFuture = mergeMinTime(res.nextFuture, out.NextFutureDeadline)
			r.recordOverdue(w, tbl.TableID, out.OldestOverdue)
			r.recordNextFuture(w, tbl.TableID, out.NextFutureDeadline)
			var curOnly [][]byte
			var tail [][]byte
			if inRetry {
				curOnly = retryQueue[0].pks
				retryQueue = retryQueue[1:]
				if !out.ReachedEnd {
					if last, hasLast := out.LastPK.Get(); hasLast {
						tail = remainingPKsAfter(curOnly, last)
					}
				}
			} else if !out.ReachedEnd && out.LastPK.IsSome() {
				resumeAfterPK = out.LastPK
				scanRowCap = opt.None[int]()
			}
			if len(out.Applied) == 0 {
				if len(tail) > 0 {
					retryQueue = append([]retryGroup{{pks: tail}}, retryQueue...)
					continue
				}
				res.status = partError
				return res
			}
			if len(out.Applied) == 1 {
				row := out.Applied[0]
				r.recordSkip(ctx, cfg, w, tbl, metrics.TableTTLSkipSharedDataSize, passSkips)
				res.oldestOverdue = mergeMinTime(res.oldestOverdue, row.Deadline)
				r.recordOverdue(w, tbl.TableID, row.Deadline)
				if len(tail) > 0 {
					retryQueue = append([]retryGroup{{pks: tail}}, retryQueue...)
				}
				if finishRetryOrResume() {
					res.status = completeStatus()
					return res
				}
				continue
			}
			var nonGrowing, growing [][]byte
			for _, row := range out.Applied {
				if row.EstDelta <= 0 {
					nonGrowing = append(nonGrowing, row.PK)
				} else {
					growing = append(growing, row.PK)
				}
			}
			var next []retryGroup
			if len(nonGrowing) > 0 && len(growing) > 0 {
				next = append(next, retryGroup{pks: nonGrowing}, retryGroup{pks: growing})
			} else {
				mid := len(out.Applied) / 2
				left := make([][]byte, mid)
				right := make([][]byte, len(out.Applied)-mid)
				for i, row := range out.Applied[:mid] {
					left[i] = row.PK
				}
				for i, row := range out.Applied[mid:] {
					right[i] = row.PK
				}
				next = append(next, retryGroup{pks: left}, retryGroup{pks: right})
			}
			if len(tail) > 0 {
				next = append(next, retryGroup{pks: tail})
			}
			retryQueue = append(next, retryQueue...)

		case queryprocessor.TTLChunkTooLarge:
			conflicts = 0
			if inRetry {
				curOnly := retryQueue[0].pks
				retryQueue = retryQueue[1:]
				if len(curOnly) >= 2 {
					mid := len(curOnly) / 2
					retryQueue = append([]retryGroup{{pks: curOnly[:mid]}, {pks: curOnly[mid:]}}, retryQueue...)
					continue
				}
				cfg.ReportError(ctx, w.shardID, tbl.TableID, errors.New("table TTL single row exceeds transaction size or statement memory limit"))
				partIncomplete = true
				if finishRetryOrResume() {
					res.status = completeStatus()
					return res
				}
				continue
			}
			curCap, hasCap := scanRowCap.Get()
			if out.ScannedRows >= 2 && (!hasCap || curCap > 1) {
				nextCap := max(1, out.ScannedRows/2)
				if hasCap && curCap <= nextCap {
					nextCap = max(1, curCap/2)
				}
				scanRowCap = opt.Some(nextCap)
				continue
			}
			if hasCap && curCap > 1 {
				scanRowCap = opt.Some(max(1, curCap/2))
				continue
			}
			if !hasCap {
				scanRowCap = opt.Some(1)
				continue
			}
			cfg.ReportError(ctx, w.shardID, tbl.TableID, errors.New("table TTL single row exceeds transaction size or statement memory limit"))
			if out.FailedPK.IsSome() {
				partIncomplete = true
				afterPK = out.FailedPK
				scanRowCap = opt.None[int]()
				continue
			}
			res.status = partError
			return res

		case queryprocessor.TTLChunkBufferFull:
			conflicts = 0
			if len(out.AppliedPKs) >= 2 {
				for _, sk := range out.Skipped {
					r.recordSkip(ctx, cfg, w, tbl, sk.Reason, passSkips)
				}
				res.oldestOverdue = mergeMinTime(res.oldestOverdue, out.OldestOverdue)
				res.nextFuture = mergeMinTime(res.nextFuture, out.NextFutureDeadline)
				r.recordOverdue(w, tbl.TableID, out.OldestOverdue)
				r.recordNextFuture(w, tbl.TableID, out.NextFutureDeadline)
				var tail [][]byte
				if inRetry {
					curOnly := retryQueue[0].pks
					retryQueue = retryQueue[1:]
					if !out.ReachedEnd {
						if last, hasLast := out.LastPK.Get(); hasLast {
							tail = remainingPKsAfter(curOnly, last)
						}
					}
				} else if !out.ReachedEnd && out.LastPK.IsSome() {
					resumeAfterPK = out.LastPK
					scanRowCap = opt.None[int]()
				}
				mid := len(out.AppliedPKs) / 2
				next := []retryGroup{
					{pks: slices.Clone(out.AppliedPKs[:mid])},
					{pks: slices.Clone(out.AppliedPKs[mid:])},
				}
				if len(tail) > 0 {
					next = append(next, retryGroup{pks: tail})
				}
				retryQueue = append(next, retryQueue...)
				continue
			}
			if _, seen := blockedTargets[out.Blocked]; !seen {
				blockedTargets[out.Blocked] = struct{}{}
				continue
			}
			r.recordSkip(ctx, cfg, w, tbl, metrics.TableTTLSkipBufferFull, passSkips)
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
			return res
		}
	}
}
