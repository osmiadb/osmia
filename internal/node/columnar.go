package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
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

// The steps of the Columnar Store run as one task of the executor, which
// goes over the Data Shards of the node. So the node builds at most one
// .cpart file at a time. A step builds its files from a View, with no lock
// of the shard, and installs them under the lock of the apply of the shard,
// so the goroutine that applies the entries is the one that changes the
// State Machine. A rewrite that retires a file makes the checkpoint due, or
// makes it at once while the disk is full, so that the flush of the Table /
// State layer lets the file go, also when the shard applies no entry. Each
// step takes the turn of the KV Pool, as a step of the storage engine that
// is not urgent does, so a step waits for the pace of the bytes of the steps
// before it, and the flushes and the merges of level 0 of the KV Stores go
// before it. On a shard, a step does one of
// these, in this order:
//
//   - A rewrite of a .cpart file that holds rows that a purge or a truncate
//     deleted, or whose marked rows are a fifth of its rows or more, or
//     whose oldest mark is older than markRewriteAge. A rewrite runs also
//     while the disk is full: it is the physical removal of deleted data.
//   - A seal of a table that is not SHARED, when the unsealed live rows of
//     the table on the shard are sealRows or more, and the disk has the
//     room of sealRoomBytes.
//
// A step that finds no work on a shard moves to the next shard. The apply of
// an entry to a Data Shard wakes the task, and a pass over the shards starts
// at most once in columnarPassInterval (smallPassInterval with the small
// thresholds of the test-only build), unless the pass before it did work.
// After a pass with no work, the task waits for the next wake, or for the
// time at which the oldest mark of a file becomes due.

// markRewriteAge is the age of the oldest mark of a row of a .cpart file at
// which a rewrite removes the stale copies, well within the time for which
// deleted data stays.
const markRewriteAge = 72 * time.Hour

// sealRoomBytes is the free space below which a seal does not run: the
// working space of the steps of the stores, the largest transaction, and a
// margin for the writes that go on while the disk is full.
const sealRoomBytes = 64<<20 + 256<<20 + columnar.DefaultTargetFileBytes

// columnarPassInterval is the time between two passes with no work, and
// smallPassInterval that time with the small thresholds, with which a test
// that runs for seconds sees the steps.
const (
	columnarPassInterval = 10 * time.Second
	smallPassInterval    = 100 * time.Millisecond
)

// columnarSteps is the task of the steps of the Columnar Store.
type columnarSteps struct {
	task *background.Task
	turn *kv.Turn
	// armed is true when a wake of an apply is pending or a pass runs, so
	// that the next applies do not wake the task again.
	armed atomic.Bool
	// Only the steps use the fields below. shard is the index of the Data
	// Shard of the next step, inPass is true during a pass, busy is true
	// when a step of the pass did work, lastPass is the end of the last
	// pass, and due the earliest time at which a mark of a file becomes due,
	// or the zero time.
	shard    int
	inPass   bool
	busy     bool
	lastPass time.Time
	due      time.Time
	// sealBytes and rewriteBytes count the bytes of the files that the
	// steps wrote.
	sealBytes, rewriteBytes atomic.Uint64
	// sealRows is the number of unsealed live rows of a table on a shard
	// from which a seal copies them: one Row Group.
	sealRows int64
	// passInterval is the time between two passes with no work.
	passInterval time.Duration
}

// startColumnar registers the task of the steps of the Columnar Store.
func (n *Node) startColumnar() {
	c := &n.columnar
	c.sealRows = testport.Threshold(colpart.RowGroupRows, 64)
	c.passInterval = time.Duration(testport.Threshold(int64(columnarPassInterval), int64(smallPassInterval)))
	c.turn = n.pool.Turn(func() {
		if t := c.task; t != nil {
			t.Wake()
		}
	})
	c.task = n.o.Executor.Register("columnar steps", background.Maintenance, n.columnarStep, n.stopOnFailure)
}

// columnarApplied wakes the task of the steps after the apply of an entry to
// a Data Shard, unless a wake is pending.
func (n *Node) columnarApplied() {
	c := &n.columnar
	if c.task != nil && c.armed.CompareAndSwap(false, true) {
		c.task.Wake()
	}
}

// closeColumnar closes the task of the steps of the Columnar Store.
func (n *Node) closeColumnar() error {
	c := &n.columnar
	if c.task == nil {
		return nil
	}
	err := closeTask("columnar steps", c.task)
	c.turn.Leave()
	return err
}

// columnarStep is the step of the task: one step on the shard of the pass.
func (n *Node) columnarStep(ctx context.Context) (background.Next, error) {
	c := &n.columnar
	if !c.inPass {
		if next := c.lastPass.Add(c.passInterval); !c.lastPass.IsZero() && n.o.Clock.Now().Before(next) {
			return background.Next{At: next}, nil
		}
		c.inPass, c.due = true, time.Time{}
		c.armed.Store(false)
	}
	ok, rest := c.turn.Claim(n.o.Executor.Elapsed())
	if !ok {
		return background.Next{After: rest}, nil
	}
	sh := n.dataShards[c.shard]
	written, did, err := n.columnarWork(ctx, sh)
	c.turn.Done(n.o.Executor.Elapsed(), written)
	if err != nil {
		return background.Next{}, err
	}
	if did {
		c.busy = true
		return background.Next{More: true}, nil
	}
	c.shard++
	if c.shard < len(n.dataShards) {
		return background.Next{More: true}, nil
	}
	c.shard, c.inPass = 0, false
	if c.busy {
		c.busy = false
		return background.Next{More: true}, nil
	}
	c.lastPass = n.o.Clock.Now()
	if c.armed.Swap(false) {
		// An apply during the pass found the task awake, and did not
		// wake it: the next pass sees its writes.
		c.armed.Store(true)
		return background.Next{At: c.lastPass.Add(c.passInterval)}, nil
	}
	switch {
	case c.due.IsZero():
		return background.Next{}, nil
	case c.due.After(c.lastPass):
		return background.Next{At: c.due}, nil
	}
	// A mark became due during the pass, after the step that read it.
	return background.Next{More: true}, nil
}

// columnarWork runs one step of the Columnar Store on the shard sh, when it
// has work, and returns the bytes that it wrote. A step that a change of the
// table made stale does nothing, and the next pass tries again.
func (n *Node) columnarWork(ctx context.Context, sh *shardUnit) (written uint64, did bool, err error) {
	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}
	sh.colTurn <- struct{}{}
	defer func() { <-sh.colTurn }()
	sh.applyMu.Lock()
	parts := sh.machine.ColumnarParts()
	sh.applyMu.Unlock()
	for _, p := range parts {
		if p.OldestMarkMicros > 0 {
			due := time.UnixMicro(int64(p.OldestMarkMicros)).Add(markRewriteAge)
			if n.columnar.due.IsZero() || due.Before(n.columnar.due) {
				n.columnar.due = due
			}
		}
	}
	if p, ok := rewriteCandidate(parts, n.o.Clock.Now()); ok {
		written, err = n.rewrite(sh, p.TableID, p.Hash)
		n.columnar.rewriteBytes.Add(written)
		return written, true, ignoreStale(err)
	}
	full, err := n.diskFull(sh)
	if err != nil || full {
		return 0, false, err
	}
	written, did, err = n.sealNext(sh)
	n.columnar.sealBytes.Add(written)
	return written, did, ignoreStale(err)
}

// ignoreStale returns nil for an error of a step that a change of its table
// made stale, and err otherwise.
func ignoreStale(err error) error {
	if errors.Is(err, statemachine.ErrProjectionStale) {
		return nil
	}
	return err
}

// install installs the files of the build b on the shard sh, under the lock
// of the apply of the shard, and closes the View of b, v. A rewrite that
// retired a file makes the checkpoint due, and makes it at once while the
// disk is full, so that the rewrite frees its space.
func (n *Node) install(sh *shardUnit, v *statemachine.View, b *statemachine.ProjectionBuild) error {
	if fn := n.afterBuild.Load(); fn != nil {
		(*fn)(sh)
	}
	sh.applyMu.Lock()
	retired, err := sh.machine.InstallProjection(b)
	sh.applyMu.Unlock()
	err = errors.Join(err, v.Close())
	if err != nil || !retired {
		return err
	}
	full, err := n.diskFull(sh)
	if err != nil || full {
		return errors.Join(err, n.checkpoint())
	}
	n.setDue()
	return nil
}

// rewriteCandidate returns the first file of parts that needs a rewrite at
// the time now: one that holds deleted rows first, and then one with many
// marked rows or an old mark.
func rewriteCandidate(parts []statemachine.ColumnarPart, now time.Time) (statemachine.ColumnarPart, bool) {
	if i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool { return p.Meta.GetOldestDeletedAtMicros() > 0 }); i >= 0 {
		return parts[i], true
	}
	due := ids.EpochMicrosOf(now.Add(-markRewriteAge))
	i := slices.IndexFunc(parts, func(p statemachine.ColumnarPart) bool {
		marked := p.Meta.GetMarkedRows()
		return marked > 0 && (marked*5 >= p.Meta.GetRowCount() || p.OldestMarkMicros <= due)
	})
	if i < 0 {
		return statemachine.ColumnarPart{}, false
	}
	return parts[i], true
}

// diskFull reports whether the disk of the shard sh has less free space than
// a seal needs.
func (n *Node) diskFull(sh *shardUnit) (bool, error) {
	if n.o.InMemory {
		return false, nil
	}
	space, err := n.o.FS.Statfs(ShardDir(n.o.Dir, sh.id))
	if errors.Is(err, errors.ErrUnsupported) {
		return false, nil
	}
	if err != nil {
		return false, diskerr.Corrupted(fmt.Errorf("read the free space of the disk of shard %q: %w", sh.id, err))
	}
	return space.Avail < sealRoomBytes, nil
}

// sealNext seals the first table of the shard sh that has enough unsealed
// live rows, and returns the bytes of its files. It tracks the projection of
// the table before the View of the seal, so that the install reads only the
// rows that changed after the View. The entries can change the table between
// the View that chose it and the View of the seal, so the seal reads the
// definition of the table from its own View.
func (n *Node) sealNext(sh *shardUnit) (uint64, bool, error) {
	m := sh.machine
	chosen, found, err := n.sealable(m)
	if err != nil || !found {
		return 0, false, err
	}
	n.beforeStepView(sh)
	id, typeID := chosen.ID, ids.TenantTypeID(chosen.TenantTypeID())
	sh.applyMu.Lock()
	tracked, err := m.TrackProjection(id, typeID)
	sh.applyMu.Unlock()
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
	tenants, err := colproj.Sealable(v, def, n.columnar.sealRows)
	if err != nil || len(tenants) == 0 {
		return 0, false, errors.Join(err, v.Close())
	}
	targets := make([]statemachine.SealTarget, len(tenants))
	for i, tn := range tenants {
		targets[i] = statemachine.SealTarget{Tenant: tn.Tenant, RowID: uint64(tn.UpTo)}
	}
	p := colproj.New(def)
	b, err := v.BuildSeal(id, typeID, targets, p.Columns(), sealFill(p))
	if err != nil {
		return 0, true, errors.Join(err, v.Close())
	}
	var written uint64
	for _, p := range b.Parts() {
		written += p.SizeBytes
	}
	return written, true, n.install(sh, v, b)
}

// sealable returns the first table of the shard of m that has enough
// unsealed live rows. found is false when no table has.
func (n *Node) sealable(m *statemachine.Machine) (def *catalog.Table, found bool, err error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, false, err
	}
	def, found, err = colproj.FirstSealable(v, n.columnar.sealRows)
	return def, found, errors.Join(err, v.Close())
}

// sealFill returns the fill of a seal of the projection p: its fill with
// the defect switches of a seal.
func sealFill(p *colproj.Projection) statemachine.RowFill {
	return sealDefects(p.Fill)
}

// rewrite rewrites the file hash of the table tableID on the shard sh, and
// returns the bytes of its new files.
func (n *Node) rewrite(sh *shardUnit, tableID ids.ObjectID, hash [sha256.Size]byte) (uint64, error) {
	n.beforeStepView(sh)
	v, err := sh.machine.Views().View()
	if err != nil {
		return 0, err
	}
	def, err := stepTableDef(v, tableID)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	p := colproj.New(def)
	b, err := v.BuildRewrite(tableID, ids.TenantTypeID(def.TenantTypeID()), hash, p.Columns(), p.Fill)
	if err != nil {
		return 0, errors.Join(err, v.Close())
	}
	var written uint64
	for _, p := range b.Parts() {
		written += p.SizeBytes
	}
	return written, n.install(sh, v, b)
}

// beforeStepView runs the hook beforeView of n, when a test set it.
func (n *Node) beforeStepView(sh *shardUnit) {
	if fn := n.beforeView.Load(); fn != nil {
		(*fn)(sh)
	}
}

// stepTableDef returns the definition of the table tableID in the state of
// v, for a step of the Columnar Store. It fails with
// statemachine.ErrProjectionStale when the state has no table tableID: a
// DROP TABLE came after the step chose its work.
func stepTableDef(v *statemachine.View, tableID ids.ObjectID) (*catalog.Table, error) {
	def, found, err := colproj.TableDef(v, tableID)
	if err == nil && !found {
		err = fmt.Errorf("the table %d has no descriptor: %w", tableID, statemachine.ErrProjectionStale)
	}
	return def, err
}

// onColumnarCorrupt returns the function that the Columnar Stores of the
// node call with a read of corrupted data: it stops the process with stop.
func onColumnarCorrupt(stop func(error)) func(error) {
	return func(err error) {
		if defectOn(defectReadSkipsChecksums) {
			return
		}
		stop(err)
	}
}

// columnarMetrics returns the numbers of the metrics osmia_columnar_* of
// the node.
func (n *Node) columnarMetrics() (metrics.Columnar, error) {
	var out metrics.Columnar
	var oldest int64
	for _, sh := range n.shards {
		s := sh.machine.ColumnarStats()
		out.SizeBytes += s.SizeBytes
		out.Parts += s.Parts
		out.PinnedBytes += s.PinnedBytes
		out.DeletedDataParts += s.DeletedDataParts
		if at := s.DeletedDataOldestMicros; at > 0 && (oldest == 0 || at < oldest) {
			oldest = at
		}
	}
	out.CacheBytes = n.colCache.Bytes()
	out.SealBytes, out.RewriteBytes = n.columnar.sealBytes.Load(), n.columnar.rewriteBytes.Load()
	if oldest > 0 {
		out.DeletedDataOldestAge = max(n.o.Clock.Now().Sub(time.UnixMicro(oldest)), 0)
	}
	return out, nil
}
