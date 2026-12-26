// Package tablettl drives background row and column TTL expiration per Data
// Shard and owns all osmia_table_ttl_* metric counters, oldest-overdue state,
// and episode-deduplicated skip reporting.
//
// Invariants:
//   - Each Data Shard runs at most one chunk at a time on its own Autonomous
//     background.Task.
//   - Deadlines are evaluated exclusively against the snapshot Taken() time
//     returned by ExecuteTTLChunk, never Machine.LeaderTime().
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
//   - On BUFFER_FULL / TENANT_QUOTA_EXCEEDED, the blocked (target, tenant)
//     pair is recorded in a pass-local set and the chunk is rebuilt.
package tablettl

import (
	"context"
	"errors"
	"maps"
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
	conflictBackoffInterval = 10 * time.Millisecond
	retryInterval           = 100 * time.Millisecond
	maxBufferFullRetries    = 16
	maxChunkConflicts       = 32
)

// Config supplies narrow shard and queryprocessor callbacks for Runner.
// Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Now                 func() time.Time
	ShardLeading        func(shardID ids.ShardID) bool
	IsBackgroundPaused  func(ctx context.Context) (bool, error)
	IsDiskFull          func() bool
	ListShardTTLTables  func(ctx context.Context, shardID ids.ShardID) ([]queryprocessor.TTLTableTarget, error)
	ListTTLTableTenants func(ctx context.Context, shardID ids.ShardID, tableID ids.ObjectID, tenantTypeID ids.TenantTypeID) ([]keyspace.Tenant, error)
	IsTTLTenantFenced   func(ctx context.Context, shardID ids.ShardID, kt keyspace.Tenant) (bool, error)
	ExecuteTTLChunk     func(ctx context.Context, shardID ids.ShardID, req queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error)
	ReportRowSkipped    func(ctx context.Context, shardID ids.ShardID, schemaIdent, tableIdent dberr.Ident, reason metrics.TableTTLSkipReason)
	ReportError         func(ctx context.Context, shardID ids.ShardID, tableID ids.ObjectID, err error)
}

type tableState struct {
	schemaName     string
	tableName      string
	deletedRows    uint64
	clearedColumns map[string]uint64
	skippedRows    map[metrics.TableTTLSkipReason]uint64
	activeSkips    map[metrics.TableTTLSkipReason]struct{}
	oldestDeadline opt.Val[time.Time]
}

type shardWorker struct {
	shardID      ids.ShardID
	task         atomic.Pointer[background.Task]
	catalogDirty atomic.Bool
	hasTables    atomic.Bool

	mu     sync.Mutex
	tables map[ids.ObjectID]*tableState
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
// true, the worker re-scans the shard's descriptors even if it previously saw
// no TTL tables.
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
	}
	if t := w.task.Load(); t != nil {
		t.Wake()
	}
}

// WakeAll marks every Data Shard for descriptor discovery and wakes all workers.
func (r *Runner) WakeAll() {
	if r == nil {
		return
	}
	for _, w := range r.workers {
		w.catalogDirty.Store(true)
		if t := w.task.Load(); t != nil {
			t.Wake()
		}
	}
}

// WakeAllData wakes every Data Shard worker without forcing descriptor
// re-scans on shards that currently have no TTL tables.
func (r *Runner) WakeAllData() {
	if r == nil {
		return
	}
	for _, w := range r.workers {
		if !w.catalogDirty.Load() && !w.hasTables.Load() {
			continue
		}
		if t := w.task.Load(); t != nil {
			t.Wake()
		}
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
			if d, ok := ts.oldestDeadline.Get(); ok {
				if diff := now.Sub(d); diff > 0 {
					overdue = diff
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

func (r *Runner) recordCommitted(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget, out queryprocessor.TTLChunkCommitted, skipPKs map[string]bool, seen map[metrics.TableTTLSkipReason]struct{}) {
	w.mu.Lock()
	ts := w.tables[tbl.TableID]
	if ts != nil {
		ts.deletedRows += out.DeletedRows
		for _, col := range out.ClearedColumns {
			ts.clearedColumns[col.Name] += col.Count
		}
	}
	w.mu.Unlock()
	for _, sk := range out.Skipped {
		skipPKs[string(sk.PK)] = true
		r.recordSkip(ctx, cfg, w, tbl, sk.Reason, seen)
	}
}

func (r *Runner) finishTablePass(w *shardWorker, tableID ids.ObjectID, oldest opt.Val[time.Time], seen map[metrics.TableTTLSkipReason]struct{}) {
	w.mu.Lock()
	ts := w.tables[tableID]
	if ts != nil {
		ts.oldestDeadline = oldest
		ts.activeSkips = seen
	}
	w.mu.Unlock()
}

func (r *Runner) shardStep(ctx context.Context, w *shardWorker) (background.Next, error) {
	cfg := r.cfg.Load()
	if cfg == nil || !cfg.ShardLeading(w.shardID) {
		return background.Next{}, nil
	}
	if !w.catalogDirty.Load() && !w.hasTables.Load() {
		return background.Next{}, nil
	}
	if !testport.Enabled || !testport.Defect(testport.DefectTableTTLIgnoreBackgroundPaused) {
		paused, err := cfg.IsBackgroundPaused(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return background.Next{}, nil
			}
			cfg.ReportError(ctx, w.shardID, 0, err)
			return background.Next{After: retryInterval}, nil
		}
		if paused {
			return background.Next{}, nil
		}
	}
	if cfg.IsDiskFull() {
		return background.Next{}, nil
	}

	w.catalogDirty.Store(false)
	tables, err := cfg.ListShardTTLTables(ctx, w.shardID)
	if err != nil {
		w.catalogDirty.Store(true)
		if ctx.Err() != nil {
			return background.Next{}, nil
		}
		cfg.ReportError(ctx, w.shardID, 0, err)
		return background.Next{After: retryInterval}, nil
	}
	w.hasTables.Store(len(tables) > 0)
	r.pruneTables(w, tables)
	if len(tables) == 0 {
		return background.Next{}, nil
	}

	var shardNextFuture opt.Val[time.Time]
	for _, tbl := range tables {
		if ctx.Err() != nil {
			return background.Next{}, nil
		}
		r.ensureTable(w, tbl)
		next, held, conflict, nextFuture := r.runTablePass(ctx, cfg, w, tbl)
		shardNextFuture = mergeMinTime(shardNextFuture, nextFuture)
		if held {
			return next, nil
		}
		if conflict {
			return background.Next{After: conflictBackoffInterval}, nil
		}
	}
	if at, has := shardNextFuture.Get(); has {
		return background.Next{At: at}, nil
	}
	return background.Next{}, nil
}

func (r *Runner) runTablePass(ctx context.Context, cfg *Config, w *shardWorker, tbl queryprocessor.TTLTableTarget) (holdNext background.Next, held bool, conflict bool, nextFuture opt.Val[time.Time]) {
	var partitions []opt.Val[keyspace.Tenant]
	if !tbl.HasTenant {
		partitions = []opt.Val[keyspace.Tenant]{opt.None[keyspace.Tenant]()}
	} else {
		tenants, err := cfg.ListTTLTableTenants(ctx, w.shardID, tbl.TableID, tbl.TenantTypeID)
		if err != nil {
			if ctx.Err() == nil {
				cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
			}
			return background.Next{After: retryInterval}, true, false, opt.None[time.Time]()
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

	for _, tnOpt := range partitions {
		if ctx.Err() != nil {
			return background.Next{}, true, false, nextFuture
		}
		if kt, has := tnOpt.Get(); has && !skipFenceDefect {
			fenced, err := cfg.IsTTLTenantFenced(ctx, w.shardID, kt)
			if err != nil {
				if ctx.Err() == nil {
					cfg.ReportError(ctx, w.shardID, tbl.TableID, err)
				}
				return background.Next{After: retryInterval}, true, false, nextFuture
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
			return background.Next{}, false, false, nextFuture
		case partHeld:
			return pRes.holdNext, true, false, nextFuture
		case partConflict:
			return background.Next{After: conflictBackoffInterval}, false, true, nextFuture
		case partError:
			passIncomplete = true
		}
	}
	if !passIncomplete {
		r.finishTablePass(w, tbl.TableID, passOldest, passSkips)
	}
	return background.Next{}, false, false, nextFuture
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
		res           partitionPassResult
		afterPK       opt.Val[[]byte]
		skipPKs       = map[string]bool{}
		retryQueue    []retryGroup
		resumeAfterPK opt.Val[[]byte]
		resumePending bool
		conflicts     int
		bufferRetries int
	)
	for {
		if ctx.Err() != nil {
			res.status = partHeld
			return res
		}
		var onlyPKs [][]byte
		inRetry := len(retryQueue) > 0
		if inRetry {
			onlyPKs = retryQueue[0].pks
		}
		var skipSlice [][]byte
		if len(skipPKs) > 0 {
			skipSlice = make([][]byte, 0, len(skipPKs))
			for pk := range skipPKs {
				skipSlice = append(skipSlice, []byte(pk))
			}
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
			AfterPK:        afterPK,
			SkipPKs:        skipSlice,
			OnlyPKs:        onlyPKs,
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
			bufferRetries = 0
			r.recordCommitted(ctx, cfg, w, tbl, out, skipPKs, passSkips)
			res.oldestOverdue = mergeMinTime(res.oldestOverdue, out.OldestOverdue)
			res.nextFuture = mergeMinTime(res.nextFuture, out.NextFutureDeadline)
			if inRetry {
				retryQueue = retryQueue[1:]
				if len(retryQueue) == 0 {
					if !resumePending {
						res.status = partDone
						return res
					}
					afterPK = resumeAfterPK
					resumePending = false
				}
				continue
			}
			if !out.ReachedEnd && out.LastPK.IsSome() {
				afterPK = out.LastPK
				continue
			}
			res.status = partDone
			return res

		case queryprocessor.TTLChunkSharedDataSize:
			if !inRetry && !out.ReachedEnd && out.LastPK.IsSome() {
				resumeAfterPK = out.LastPK
				resumePending = true
			}
			if inRetry {
				retryQueue = retryQueue[1:]
			}
			if len(out.Applied) == 0 {
				res.status = partError
				return res
			}
			if len(out.Applied) == 1 {
				row := out.Applied[0]
				skipPKs[string(row.PK)] = true
				r.recordSkip(ctx, cfg, w, tbl, metrics.TableTTLSkipSharedDataSize, passSkips)
				res.oldestOverdue = mergeMinTime(res.oldestOverdue, row.Deadline)
				if len(retryQueue) == 0 && !resumePending {
					res.status = partDone
					return res
				}
				if len(retryQueue) == 0 && resumePending {
					afterPK = resumeAfterPK
					resumePending = false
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
			retryQueue = append(next, retryQueue...)

		case queryprocessor.TTLChunkBufferFull:
			if _, seen := blockedTargets[out.Blocked]; !seen {
				blockedTargets[out.Blocked] = struct{}{}
				bufferRetries++
				if bufferRetries <= maxBufferFullRetries {
					continue
				}
			}
			r.recordSkip(ctx, cfg, w, tbl, metrics.TableTTLSkipBufferFull, passSkips)
			res.status = partError
			return res

		case queryprocessor.TTLChunkConflict:
			conflicts++
			if conflicts > maxChunkConflicts {
				res.status = partConflict
				return res
			}
			continue

		case queryprocessor.TTLChunkFenced:
			res.status = partFenced
			return res

		case queryprocessor.TTLChunkHeld:
			res.status = partHeld
			res.holdNext = background.Next{}
			return res

		case queryprocessor.TTLChunkTableGone:
			res.status = partTableGone
			return res

		case queryprocessor.TTLChunkNotLeader:
			res.status = partHeld
			res.holdNext = background.Next{}
			return res

		default:
			res.status = partError
			return res
		}
	}
}
