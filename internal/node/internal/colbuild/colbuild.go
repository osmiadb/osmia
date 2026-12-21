// Package colbuild runs background Columnar Store maintenance (.cpart seals
// and rewrites) across a node's Data Shards.
//
// Invariants:
//   - At most one .cpart build runs at a time across the node, serialized by
//     the Executor task and paced by a kv.Turn from the shared KV Pool.
//   - Each shard owns a single-slot turn channel inside Runner that orders
//     maintenance builds (which hold a View across build and install) with
//     snapshot installs (which wait for Views to close under the apply lock).
//   - A rewrite runs even while the disk is full and triggers an immediate
//     checkpoint when retiring a file on a full disk so disk space is freed.
//   - Stale projection builds (statemachine.ErrProjectionStale) are ignored so
//     the next pass re-reads the updated catalog.
//   - Applied coalesces wakes through armed so bursts of applies do not
//     re-wake the task repeatedly.
package colbuild

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// MarkRewriteAge is the age of the oldest mark in a .cpart file at which a
// rewrite removes stale copies.
const MarkRewriteAge = 72 * time.Hour

// SealRoomBytes is the free disk space threshold below which seals pause while
// rewrites continue.
const SealRoomBytes = 64<<20 + 256<<20 + columnar.DefaultTargetFileBytes

// PassInterval and SmallPassInterval bound the pause between idle passes over
// the Data Shards under normal and small-threshold configurations.
const (
	PassInterval      = 10 * time.Second
	SmallPassInterval = 100 * time.Millisecond
)

// Shard exposes the per-shard state needed by Runner.
//
//exhaustruct:enforce
type Shard struct {
	ID        ids.ShardID
	Dir       string
	Machine   *statemachine.Machine
	LockApply func() func()
}

// Config configures a Runner. Every field is required except FS when InMemory
// is true.
//
//exhaustruct:enforce
type Config struct {
	FS            vfs.FS
	InMemory      bool
	Clock         clock.Clock
	Executor      *background.Executor
	Pool          *kv.Pool
	Cache         *columnar.ChunkCache
	AllMachines   []*statemachine.Machine
	DataShards    []Shard
	Checkpoint    func() error
	SetDue        func()
	StopOnFailure func(error)
}

// Runner owns the maintenance task, per-shard build/snapshot turns, and byte
// counters for Columnar Store seals and rewrites.
type Runner struct {
	fsys          vfs.FS
	inMemory      bool
	clock         clock.Clock
	executor      *background.Executor
	pool          *kv.Pool
	cache         *columnar.ChunkCache
	allMachines   []*statemachine.Machine
	dataShards    []Shard
	byID          map[ids.ShardID]Shard
	turns         map[ids.ShardID]chan struct{}
	checkpoint    func() error
	setDue        func()
	stopOnFailure func(error)

	task  *background.Task
	turn  *kv.Turn
	armed atomic.Bool

	// Only Step accesses the pass cursor fields below.
	shard    int
	inPass   bool
	busy     bool
	lastPass time.Time
	due      time.Time

	sealBytes, rewriteBytes atomic.Uint64
	sealRows                int64
	passInterval            time.Duration
	hooks                   faultHooks
}

// New constructs a Runner without yet registering its background task.
func New(cfg Config) *Runner {
	byID := make(map[ids.ShardID]Shard, len(cfg.DataShards))
	turns := make(map[ids.ShardID]chan struct{}, len(cfg.DataShards))
	for _, sh := range cfg.DataShards {
		byID[sh.ID] = sh
		turns[sh.ID] = make(chan struct{}, 1)
	}
	return &Runner{
		fsys:          cfg.FS,
		inMemory:      cfg.InMemory,
		clock:         cfg.Clock,
		executor:      cfg.Executor,
		pool:          cfg.Pool,
		cache:         cfg.Cache,
		allMachines:   slices.Clone(cfg.AllMachines),
		dataShards:    slices.Clone(cfg.DataShards),
		byID:          byID,
		turns:         turns,
		checkpoint:    cfg.Checkpoint,
		setDue:        cfg.SetDue,
		stopOnFailure: cfg.StopOnFailure,
		sealRows:      testport.Threshold(colpart.RowGroupRows, 64),
		passInterval:  time.Duration(testport.Threshold(int64(PassInterval), int64(SmallPassInterval))),
	}
}

// Start registers the background maintenance task and KV Pool turn.
func (r *Runner) Start() {
	r.turn = r.pool.Turn(func() {
		if t := r.task; t != nil {
			t.Wake()
		}
	})
	r.task = r.executor.Register("columnar steps", background.Maintenance, r.Step, r.stopOnFailure)
}

// Applied wakes the task after a Data Shard apply unless a wake is already armed.
func (r *Runner) Applied() {
	if r.task != nil && r.armed.CompareAndSwap(false, true) {
		r.task.Wake()
	}
}

// Wake wakes the maintenance task unconditionally if started.
func (r *Runner) Wake() {
	if r.task != nil {
		r.task.Wake()
	}
}

// AcquireShard acquires the per-shard build/snapshot turn for id when id is a
// Data Shard and returns its release function. Non-data shards return a no-op.
func (r *Runner) AcquireShard(id ids.ShardID) func() {
	ch, ok := r.turns[id]
	if !ok {
		return func() {}
	}
	ch <- struct{}{}
	return func() { <-ch }
}

// SealRows returns the unsealed live row threshold that triggers a seal.
func (r *Runner) SealRows() int64 { return r.sealRows }

// SetSealRows overrides the unsealed live row threshold for tests.
func (r *Runner) SetSealRows(n int64) { r.sealRows = n }

// PassIntervalDuration returns the configured interval between idle passes.
func (r *Runner) PassIntervalDuration() time.Duration { return r.passInterval }

// SealBytes returns total bytes written by seals.
func (r *Runner) SealBytes() uint64 { return r.sealBytes.Load() }

// RewriteBytes returns total bytes written by rewrites.
func (r *Runner) RewriteBytes() uint64 { return r.rewriteBytes.Load() }

// Close stops the maintenance task and leaves its KV Pool turn.
func (r *Runner) Close() error {
	if r.task == nil {
		return nil
	}
	var err error
	if cerr := r.task.Close(); cerr != nil && !errors.Is(cerr, context.Canceled) {
		err = fmt.Errorf("close the background task columnar steps: %w", cerr)
	}
	r.turn.Leave()
	return err
}

// Step runs one maintenance step on the current shard of the pass.
func (r *Runner) Step(ctx context.Context) (background.Next, error) {
	if !r.inPass {
		if next := r.lastPass.Add(r.passInterval); !r.lastPass.IsZero() && r.clock.Now().Before(next) {
			return background.Next{At: next}, nil
		}
		r.inPass, r.due = true, time.Time{}
		r.armed.Store(false)
	}
	ok, rest := r.turn.Claim(r.executor.Elapsed())
	if !ok {
		return background.Next{After: rest}, nil
	}
	sh := r.dataShards[r.shard]
	written, did, err := r.work(ctx, sh)
	r.turn.Done(r.executor.Elapsed(), written)
	if err != nil {
		return background.Next{}, err
	}
	if did {
		r.busy = true
		return background.Next{More: true}, nil
	}
	r.shard++
	if r.shard < len(r.dataShards) {
		return background.Next{More: true}, nil
	}
	r.shard, r.inPass = 0, false
	if r.busy {
		r.busy = false
		return background.Next{More: true}, nil
	}
	r.lastPass = r.clock.Now()
	if r.armed.Swap(false) {
		// An apply during the pass found the task awake and did not re-wake it.
		r.armed.Store(true)
		return background.Next{At: r.lastPass.Add(r.passInterval)}, nil
	}
	switch {
	case r.due.IsZero():
		return background.Next{}, nil
	case r.due.After(r.lastPass):
		return background.Next{At: r.due}, nil
	}
	// A mark became due during the pass, after the step that inspected it.
	return background.Next{More: true}, nil
}

// Work runs one maintenance step directly on shard id.
func (r *Runner) Work(ctx context.Context, id ids.ShardID) (written uint64, did bool, err error) {
	sh, ok := r.byID[id]
	if !ok {
		return 0, false, fmt.Errorf("shard %q is not a columnar data shard", id)
	}
	return r.work(ctx, sh)
}

func (r *Runner) work(ctx context.Context, sh Shard) (written uint64, did bool, err error) {
	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}
	release := r.AcquireShard(sh.ID)
	defer release()

	unlock := sh.LockApply()
	parts := sh.Machine.ColumnarParts()
	unlock()
	for _, p := range parts {
		if p.OldestMarkMicros > 0 {
			due := time.UnixMicro(int64(p.OldestMarkMicros)).Add(MarkRewriteAge)
			if r.due.IsZero() || due.Before(r.due) {
				r.due = due
			}
		}
	}
	if p, ok := rewriteCandidate(parts, r.clock.Now()); ok {
		written, err = r.rewrite(sh, p.TableID, p.Hash)
		r.rewriteBytes.Add(written)
		return written, true, ignoreStale(err)
	}
	full, err := r.diskFull(sh)
	if err != nil || full {
		return 0, false, err
	}
	written, did, err = r.sealNext(sh)
	r.sealBytes.Add(written)
	return written, did, ignoreStale(err)
}

func ignoreStale(err error) error {
	if errors.Is(err, statemachine.ErrProjectionStale) {
		return nil
	}
	return err
}

func (r *Runner) install(sh Shard, v *statemachine.View, b *statemachine.ProjectionBuild) error {
	r.hooks.onAfterBuild(sh.ID)
	unlock := sh.LockApply()
	retired, err := sh.Machine.InstallProjection(b)
	unlock()
	err = errors.Join(err, v.Close())
	if err != nil || !retired {
		return err
	}
	full, err := r.diskFull(sh)
	if err != nil || full {
		return errors.Join(err, r.checkpoint())
	}
	r.setDue()
	return nil
}

func rewriteCandidate(parts []statemachine.ColumnarPart, now time.Time) (statemachine.ColumnarPart, bool) {
	if i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool { return p.Meta.GetOldestDeletedAtMicros() > 0 }); i >= 0 {
		return parts[i], true
	}
	due := ids.EpochMicrosOf(now.Add(-MarkRewriteAge))
	i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool {
		marked := p.Meta.GetMarkedRows()
		return marked > 0 && (marked*5 >= p.Meta.GetRowCount() || p.OldestMarkMicros <= due)
	})
	if i < 0 {
		return statemachine.ColumnarPart{}, false
	}
	return parts[i], true
}

func (r *Runner) diskFull(sh Shard) (bool, error) {
	if r.inMemory {
		return false, nil
	}
	space, err := r.fsys.Statfs(sh.Dir)
	if errors.Is(err, errors.ErrUnsupported) {
		return false, nil
	}
	if err != nil {
		return false, diskerr.Corrupted(fmt.Errorf("read the free space of the disk of shard %q: %w", sh.ID, err))
	}
	return space.Avail < SealRoomBytes, nil
}

func (r *Runner) sealNext(sh Shard) (uint64, bool, error) {
	m := sh.Machine
	chosen, found, err := r.sealable(m)
	if err != nil || !found {
		return 0, false, err
	}
	r.hooks.onBeforeView(sh.ID)
	id, typeID := chosen.ID, chosen.TenantTypeID()
	unlock := sh.LockApply()
	tracked, err := m.TrackProjection(id, typeID)
	unlock()
	if err != nil || !tracked {
		return 0, false, err
	}
	v, err := m.Views().View()
	if err != nil {
		return 0, false, err
	}
	def, err := stepTableDef(v, id)
	if err != nil {
		return 0, false, errors.Join(err, v.Close())
	}
	tenants, err := colproj.Sealable(v, def, r.sealRows)
	if err != nil || len(tenants) == 0 {
		return 0, false, errors.Join(err, v.Close())
	}
	targets := make([]statemachine.SealTarget, len(tenants))
	for i, tn := range tenants {
		targets[i] = statemachine.SealTarget{Tenant: tn.Tenant, RowID: tn.UpTo}
	}
	p := colproj.New(def)
	b, err := v.BuildSeal(id, typeID, targets, p.Columns(), sealFill(p))
	if err != nil {
		return 0, true, errors.Join(err, v.Close())
	}
	var written uint64
	for _, part := range b.Parts() {
		written += part.SizeBytes
	}
	return written, true, r.install(sh, v, b)
}

func (r *Runner) sealable(m *statemachine.Machine) (def *catalog.Table, found bool, err error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, false, err
	}
	def, found, err = colproj.FirstSealable(v, r.sealRows)
	return def, found, errors.Join(err, v.Close())
}

func sealFill(p *colproj.Projection) statemachine.RowFill {
	return sealDefects(p.Fill)
}

func (r *Runner) rewrite(sh Shard, tableID ids.ObjectID, hash [sha256.Size]byte) (uint64, error) {
	r.hooks.onBeforeView(sh.ID)
	v, err := sh.Machine.Views().View()
	if err != nil {
		return 0, err
	}
	def, err := stepTableDef(v, tableID)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	p := colproj.New(def)
	b, err := v.BuildRewrite(tableID, def.TenantTypeID(), hash, p.Columns(), p.Fill)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	var written uint64
	for _, part := range b.Parts() {
		written += part.SizeBytes
	}
	return written, r.install(sh, v, b)
}

func stepTableDef(v *statemachine.View, tableID ids.ObjectID) (*catalog.Table, error) {
	def, found, err := colproj.TableDef(v, tableID)
	if err == nil && !found {
		err = fmt.Errorf("the table %d has no descriptor: %w", tableID, statemachine.ErrProjectionStale)
	}
	return def, err
}

// OnCorrupt returns the corruption handler for shard Columnar Stores.
func OnCorrupt(stop func(error)) func(error) {
	return func(err error) {
		if defectOn(defectReadSkipsChecksums) {
			return
		}
		stop(err)
	}
}

// Metrics aggregates osmia_columnar_* across all configured shards.
func (r *Runner) Metrics() (metrics.Columnar, error) {
	var out metrics.Columnar
	var oldest int64
	for _, m := range r.allMachines {
		s := m.ColumnarStats()
		out.SizeBytes += s.SizeBytes
		out.Parts += s.Parts
		out.PinnedBytes += s.PinnedBytes
		out.DeletedDataParts += s.DeletedDataParts
		if at := int64(s.DeletedDataOldestMicros); at > 0 && (oldest == 0 || at < oldest) {
			oldest = at
		}
	}
	out.CacheBytes = r.cache.Bytes()
	out.SealBytes, out.RewriteBytes = r.sealBytes.Load(), r.rewriteBytes.Load()
	if oldest > 0 {
		out.DeletedDataOldestAge = max(r.clock.Now().Sub(time.UnixMicro(oldest)), 0)
	}
	return out, nil
}
