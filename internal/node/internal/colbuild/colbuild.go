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
//   - A pass that does no work and finds no room for a rewrite starts a
//     cooldown: no wake, including the wake of a disk recovery, starts a pass
//     before storagefixed.RoomRetryInterval of the Executor's elapsed time
//     ends, also when the clock stops or goes back.
//   - Stale projection builds (statemachine.ErrProjectionStale) are ignored so
//     the next pass re-reads the updated catalog.
//   - Callers holding a shard's apply lock call ApplyChanges after applies and
//     installs using the retired and transitioned parts returned by
//     Machine.TakeColumnarChanges, and StampPending once at startup across
//     all Data Shards. That prunes retired stamps immediately and starts
//     cumulative-uptime erasure timers without waiting for a maintenance pass
//     or KV Pool turn.
//   - work holds the shard's apply lock across ColumnarParts and
//     syncAndCandidate so maintenance cleanup cannot race with StampPending,
//     ApplyChanges, or install. Lock order is AcquireShard -> apply lock -> uptime.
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
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// MarkRewriteAge is the cumulative-uptime age of the oldest mark in a .cpart
// file at which a rewrite removes stale copies.
const MarkRewriteAge = 72 * time.Hour

// PassInterval and SmallPassInterval bound the pause between idle passes over
// the Data Shards under normal and small-threshold configurations.
const (
	PassInterval      = 10 * time.Second
	SmallPassInterval = 100 * time.Millisecond
	// frozenWaitBackoff bounds how often step re-checks a monotonic deadline
	// while clock.MonoNow makes zero progress (for example under a frozen
	// clock.Virtual).
	frozenWaitBackoff = 10 * time.Millisecond
)

// Shard exposes the per-shard state needed by Runner.
//
//exhaustruct:enforce
type Shard struct {
	ID        ids.ShardID
	Machine   *statemachine.Machine
	LockApply func() func()
}

// Config configures a Runner. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Clock         clock.Clock
	Executor      *background.Executor
	Pool          *kv.Pool
	Cache         *columnar.ChunkCache
	Uptime        *uptime.Tracker
	AllMachines   []*statemachine.Machine
	DataShards    []Shard
	DiskFull      func() bool
	FreeBytes     func() opt.Val[vfs.DiskBytes]
	WakeDisk      func()
	Checkpoint    func() error
	SetDue        func()
	StopOnFailure func(error)
}

// Runner owns the maintenance task, per-shard build/snapshot turns, and byte
// counters for Columnar Store seals and rewrites.
type Runner struct {
	clock         clock.Clock
	executor      *background.Executor
	pool          *kv.Pool
	cache         *columnar.ChunkCache
	uptime        *uptime.Tracker
	allMachines   []*statemachine.Machine
	dataShards    []Shard
	byID          map[ids.ShardID]Shard
	turns         map[ids.ShardID]chan struct{}
	diskFull      func() bool
	freeBytes     func() opt.Val[vfs.DiskBytes]
	wakeDisk      func()
	checkpoint    func() error
	setDue        func()
	stopOnFailure func(error)

	task  *background.Task
	turn  *kv.Turn
	armed atomic.Bool

	// Only step accesses the pass cursor fields below.
	shard        int
	inPass       bool
	busy         bool
	retryRoom    bool
	retryUntil   opt.Val[time.Duration] // a reading of executor.Elapsed
	lastPass     clock.Mono
	due          clock.Mono
	lastWaitMono opt.Val[clock.Mono]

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
		clock:         cfg.Clock,
		executor:      cfg.Executor,
		pool:          cfg.Pool,
		cache:         cfg.Cache,
		uptime:        cfg.Uptime,
		allMachines:   slices.Clone(cfg.AllMachines),
		dataShards:    slices.Clone(cfg.DataShards),
		byID:          byID,
		turns:         turns,
		diskFull:      cfg.DiskFull,
		freeBytes:     cfg.FreeBytes,
		wakeDisk:      cfg.WakeDisk,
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
	r.task = r.executor.Register("columnar steps", background.Maintenance, r.step, r.stopOnFailure)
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

// SyncUptime replaces tracked .cpart uptime stamps for shardID after a
// snapshot install, stamping every dirty or deleted part with uptime.Now().
// It returns true if any part has deleted or marked rows.
func (r *Runner) SyncUptime(shardID ids.ShardID, parts []statemachine.ColumnarPart) bool {
	now := r.uptime.Now()
	for _, e := range r.uptime.Cparts() {
		if e.Key.Shard == shardID {
			r.uptime.DeleteCpart(shardID, e.Key.Digest)
		}
	}
	pending := false
	for _, p := range parts {
		hasDel := p.Meta.GetOldestDeletedAtMicros() > 0
		hasMark := p.Meta.GetMarkedRows() > 0
		if !hasDel && !hasMark {
			continue
		}
		pending = true
		st := uptime.CpartStamp{MarkedAt: now}
		if hasDel {
			st.DeletedAt = opt.Some(now)
		}
		r.uptime.SetCpart(shardID, uptime.PartDigest(p.Hash), st)
	}
	return pending
}

func (r *Runner) lazyUptime() func() time.Duration {
	var now opt.Val[time.Duration]
	return func() time.Duration {
		if v, ok := now.Get(); ok {
			return v
		}
		v := r.uptime.Now()
		now = opt.Some(v)
		return v
	}
}

// ApplyChanges prunes retired .cpart uptime stamps and then records missing
// cumulative-uptime stamps for dirty or deleted .cpart files returned by
// Machine.TakeColumnarChanges, without touching pass cursor state. Callers
// must hold shardID's apply lock. Pruning runs first so a same-hash rewrite
// drops its old stamp before stamping the new dirty state. It returns true if
// changes.Dirty is non-empty.
func (r *Runner) ApplyChanges(shardID ids.ShardID, changes statemachine.ColumnarChanges) bool {
	for _, h := range changes.Retired {
		r.uptime.DeleteCpart(shardID, uptime.PartDigest(h))
	}
	return r.StampParts(shardID, changes.Dirty)
}

// StampParts records missing cumulative-uptime stamps for the dirty or deleted
// .cpart files without deleting existing stamps or touching pass cursor state.
// Callers must hold shardID's apply lock. It returns true if parts is non-empty.
func (r *Runner) StampParts(shardID ids.ShardID, parts []statemachine.ColumnarDirtyPart) bool {
	if len(parts) == 0 {
		return false
	}
	readNow := r.lazyUptime()
	for _, p := range parts {
		r.ensurePartStamp(shardID, uptime.PartDigest(p.Hash), p.HasDeleted, readNow)
	}
	return true
}

// StampPending records missing cumulative-uptime stamps for dirty or deleted
// .cpart files on shardID without deleting existing stamps or touching pass
// cursor state. Callers must hold shardID's apply lock. It returns true if any
// part has deleted or marked rows.
func (r *Runner) StampPending(shardID ids.ShardID, parts []statemachine.ColumnarPart) bool {
	readNow := r.lazyUptime()
	pending := false
	for _, p := range parts {
		hasDel := p.Meta.GetOldestDeletedAtMicros() > 0
		hasMark := p.Meta.GetMarkedRows() > 0
		if !hasDel && !hasMark {
			continue
		}
		pending = true
		r.ensurePartStamp(shardID, uptime.PartDigest(p.Hash), hasDel, readNow)
	}
	return pending
}

func (r *Runner) ensurePartStamp(shardID ids.ShardID, digest uptime.PartDigest, hasDel bool, readNow func() time.Duration) uptime.CpartStamp {
	st, found := r.uptime.Cpart(shardID, digest)
	changed := false
	if !found {
		st = uptime.CpartStamp{MarkedAt: readNow()}
		changed = true
	}
	if hasDel && !st.DeletedAt.IsSome() {
		st.DeletedAt = opt.Some(readNow())
		changed = true
	}
	if changed {
		r.uptime.SetCpart(shardID, digest, st)
	}
	return st
}

func (r *Runner) monoWaitAfter(now clock.Mono, wait time.Duration) time.Duration {
	if prev, ok := r.lastWaitMono.Get(); ok && now == prev {
		return max(wait, frozenWaitBackoff)
	}
	r.lastWaitMono = opt.Some(now)
	return wait
}

// step runs one maintenance step on the current shard of the pass.
func (r *Runner) step(ctx context.Context) (background.Next, error) {
	if !r.inPass {
		if until, ok := r.retryUntil.Get(); ok {
			if rest := until - r.executor.Elapsed(); rest > 0 {
				r.lastWaitMono = opt.None[clock.Mono]()
				return background.Next{After: rest}, nil
			}
			r.retryUntil = opt.None[time.Duration]()
		} else if !r.lastPass.IsZero() {
			now := r.clock.MonoNow()
			if due := r.lastPass.Add(r.passInterval); now.Before(due) {
				return background.Next{After: r.monoWaitAfter(now, due.Sub(now))}, nil
			}
		}
		r.inPass, r.due, r.retryRoom = true, clock.Mono{}, false
		r.lastWaitMono = opt.None[clock.Mono]()
		r.armed.Store(false)
	}
	ok, rest := r.turn.Claim(r.executor.Elapsed())
	if !ok {
		r.lastWaitMono = opt.None[clock.Mono]()
		return background.Next{After: rest}, nil
	}
	sh := r.dataShards[r.shard]
	written, did, retryAfter, err := r.work(ctx, sh)
	r.turn.Done(r.executor.Elapsed(), written)
	if err != nil {
		return background.Next{}, err
	}
	if retryAfter > 0 {
		r.retryRoom = true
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
		r.busy, r.retryRoom = false, false
		return background.Next{More: true}, nil
	}
	if r.retryRoom {
		r.retryRoom = false
		r.retryUntil = opt.Some(r.executor.Elapsed() + storagefixed.RoomRetryInterval)
		r.lastPass = clock.Mono{}
		r.lastWaitMono = opt.None[clock.Mono]()
		return background.Next{After: storagefixed.RoomRetryInterval}, nil
	}
	now := r.clock.MonoNow()
	r.lastPass = now
	if r.armed.Swap(false) {
		// An apply during the pass found the task awake and did not re-wake it.
		r.armed.Store(true)
		return background.Next{After: r.monoWaitAfter(now, r.passInterval)}, nil
	}
	switch {
	case r.due.IsZero():
		r.lastWaitMono = opt.None[clock.Mono]()
		return background.Next{}, nil
	case now.Before(r.due):
		return background.Next{After: r.monoWaitAfter(now, r.due.Sub(now))}, nil
	}
	// A mark became due during the pass, after the step that inspected it.
	r.lastWaitMono = opt.None[clock.Mono]()
	return background.Next{More: true}, nil
}

func (r *Runner) work(ctx context.Context, sh Shard) (written uint64, did bool, retryAfter time.Duration, err error) {
	if ctx.Err() != nil {
		return 0, false, 0, ctx.Err()
	}
	release := r.AcquireShard(sh.ID)
	defer release()

	unlock := sh.LockApply()
	parts := sh.Machine.ColumnarParts()
	p, ok := r.syncAndCandidate(sh.ID, parts)
	unlock()
	if ok {
		if !r.hasRewriteRoom(p.Meta.GetSizeBytes()) {
			return 0, false, storagefixed.RoomRetryInterval, nil
		}
		written, err = r.rewrite(sh, p.TableID, p.Hash)
		r.rewriteBytes.Add(written)
		return written, true, 0, ignoreStale(err)
	}
	if r.diskFull() {
		return 0, false, 0, nil
	}
	written, did, err = r.sealNext(sh)
	r.sealBytes.Add(written)
	return written, did, 0, ignoreStale(err)
}

func (r *Runner) syncAndCandidate(shardID ids.ShardID, parts []statemachine.ColumnarPart) (statemachine.ColumnarPart, bool) {
	uptimeNow := r.uptime.Now()
	readNow := func() time.Duration { return uptimeNow }
	live := make(map[uptime.PartDigest]struct{}, len(parts))
	var delCand, markCand statemachine.ColumnarPart
	var hasDelCand, hasMarkCand bool
	for _, p := range parts {
		digest := uptime.PartDigest(p.Hash)
		live[digest] = struct{}{}
		hasDel := p.Meta.GetOldestDeletedAtMicros() > 0
		hasMark := p.Meta.GetMarkedRows() > 0
		if !hasDel && !hasMark {
			r.uptime.DeleteCpart(shardID, digest)
			continue
		}
		st := r.ensurePartStamp(shardID, digest, hasDel, readNow)
		if hasMark {
			remaining := MarkRewriteAge - max(0, uptimeNow-st.MarkedAt)
			due := r.clock.MonoNow().Add(max(0, remaining))
			if r.due.IsZero() || due.Before(r.due) {
				r.due = due
			}
		}
		if hasDel && !hasDelCand {
			delCand, hasDelCand = p, true
		}
		if hasMark && !hasMarkCand && (markedAtRewriteRatio(p.Meta.GetMarkedRows(), p.Meta.GetRowCount()) || uptimeNow-st.MarkedAt >= MarkRewriteAge) {
			markCand, hasMarkCand = p, true
		}
	}
	for _, e := range r.uptime.Cparts() {
		if e.Key.Shard == shardID {
			if _, ok := live[e.Key.Digest]; !ok {
				r.uptime.DeleteCpart(shardID, e.Key.Digest)
			}
		}
	}
	if hasDelCand {
		return delCand, true
	}
	if hasMarkCand {
		return markCand, true
	}
	return statemachine.ColumnarPart{}, false
}

func (r *Runner) hasRewriteRoom(sizeBytes uint64) bool {
	avail, ok := r.freeBytes().Get()
	if !ok {
		return true
	}
	need := uint64(columnar.FrameOverheadBytes)
	return uint64(avail) >= need && uint64(avail)-need >= sizeBytes
}

func markedAtRewriteRatio(marked, rowCount uint64) bool {
	return marked > 0 && (marked >= (rowCount+4)/5)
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
	if err == nil {
		if changes := sh.Machine.TakeColumnarChanges(); !changes.Empty() {
			r.ApplyChanges(sh.ID, changes)
		}
	}
	unlock()
	err = errors.Join(err, v.Close())
	if err != nil {
		return err
	}
	if !retired {
		r.wakeDisk()
		return nil
	}
	if r.diskFull() {
		cerr := r.checkpoint()
		r.wakeDisk()
		return cerr
	}
	r.wakeDisk()
	r.setDue()
	return nil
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
	for _, m := range r.allMachines {
		s := m.ColumnarStats()
		out.SizeBytes += s.SizeBytes
		out.Parts += s.Parts
		out.PinnedBytes += s.PinnedBytes
		out.DeletedDataParts += s.DeletedDataParts
	}
	out.CacheBytes = r.cache.Bytes()
	out.SealBytes, out.RewriteBytes = r.sealBytes.Load(), r.rewriteBytes.Load()
	if out.DeletedDataParts > 0 {
		var oldest opt.Val[time.Duration]
		for _, e := range r.uptime.Cparts() {
			del, ok := e.Stamp.DeletedAt.Get()
			if !ok {
				continue
			}
			if cur, has := oldest.Get(); !has || del < cur {
				oldest = opt.Some(del)
			}
		}
		if del, ok := oldest.Get(); ok {
			out.DeletedDataOldestAge = max(r.uptime.Now()-del, 0)
		}
	}
	return out, nil
}
