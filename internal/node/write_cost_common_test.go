//go:build osmiatest || !race

package node

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

const (
	writeCostCheckpointAmount = int64(64 << 20)
	writeCostSegmentSize      = int64(64 << 20)
	writeCostDiskRate         = int64(125 << 20) // 125 MiB/s
)

type walFileState struct {
	renamed atomic.Bool
}

// kvFlushHold blocks the first Sync on a target shard's KV directory until
// releaseHold is called. releaseHold may be called more than once.
type kvFlushHold struct {
	prefix      string
	claimed     atomic.Bool
	started     chan struct{}
	release     chan struct{}
	releaseHold func()
}

func (h *kvFlushHold) block() {
	if !h.claimed.CompareAndSwap(false, true) {
		return
	}
	close(h.started)
	<-h.release
}

func (h *kvFlushHold) isStarted() bool {
	return h.claimed.Load()
}

// writeCostFS counts CommitLog segment creations, rotations, renames, syncs,
// removals, frame writes, and KV file operations run on an apply goroutine
// without recording every write buffer in memory. Pre-rename header syncs are
// separated from post-rename frame syncs using the actual Rename call. When
// diskRate > 0 it models a shared single-disk write queue advancing on virtual
// time inside testing/synctest.
type writeCostFS struct {
	base        vfs.FS
	dir         string
	walDir      string
	walPrefix   string
	segmentSize int64
	diskRate    int64
	clk         clock.Clock
	sleep       func(time.Duration)

	diskMu     sync.Mutex
	nextFree   time.Time
	onWrite    atomic.Pointer[func()]
	kvSyncHold atomic.Pointer[kvFlushHold]

	walMu          sync.Mutex
	tmpFiles       map[string]*walFileState
	activeSegEnd   int64
	segCreates     int64
	segSizeRot     int64
	segCutRot      int64
	segRenames     int64
	segRemoves     int64
	segHdrSyncs    int64
	segFrameSyncs  int64
	segSyncs       int64
	walDirSyncs    int64
	walFrameWrites int64
	walBytes       int64

	applyFlushes atomic.Int64
}

func newWriteCostFS(base vfs.FS, dir string, segmentSize, diskRate int64, clk clock.Clock, sleep func(time.Duration)) *writeCostFS {
	walDir := filepath.ToSlash(filepath.Clean(filepath.Join(dir, WALDir)))
	return &writeCostFS{
		base:        base,
		dir:         dir,
		walDir:      walDir,
		walPrefix:   walDir + "/",
		segmentSize: segmentSize,
		diskRate:    diskRate,
		clk:         clk,
		sleep:       sleep,
		tmpFiles:    make(map[string]*walFileState),
	}
}

func (c *writeCostFS) holdKVFlush(shardID ids.ShardID) *kvFlushHold {
	prefix := filepath.ToSlash(filepath.Clean(filepath.Join(ShardDir(c.dir, shardID), "kv"))) + "/"
	h := &kvFlushHold{
		prefix:  prefix,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	h.releaseHold = sync.OnceFunc(func() { close(h.release) })
	c.kvSyncHold.Store(h)
	return h
}

func (c *writeCostFS) clearKVFlushHold(h *kvFlushHold) {
	if h == nil {
		return
	}
	c.kvSyncHold.CompareAndSwap(h, nil)
	h.releaseHold()
}

func (c *writeCostFS) fs() vfs.FS {
	return &vfstest.HookFS{
		Base:            c.base,
		OnCreate:        c.onCreate,
		OnOpenReadWrite: c.onOpenReadWrite,
		OnOpenDir:       c.onOpenDir,
		OnRename:        c.onRename,
		OnRemove:        c.onRemove,
	}
}

func (c *writeCostFS) isWALPath(name string) bool {
	return strings.HasPrefix(filepath.ToSlash(filepath.Clean(name)), c.walPrefix)
}

func isKVPath(name string) bool {
	s := "/" + filepath.ToSlash(filepath.Clean(name)) + "/"
	return strings.Contains(s, "/kv/") || strings.Contains(s, "/refkv/")
}

func calledFromApply() bool {
	var pcs [32]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, "(*shardApplier).apply") ||
			strings.HasSuffix(f.Function, "(*journalRun).Apply") ||
			strings.HasSuffix(f.Function, "(*Machine).Apply") {
			return true
		}
		if !more {
			return false
		}
	}
}

func (c *writeCostFS) paceDisk(n int) {
	if c.diskRate <= 0 || c.clk == nil || c.sleep == nil || n <= 0 {
		return
	}
	d := time.Duration(n) * time.Second / time.Duration(c.diskRate)
	if d <= 0 {
		return
	}
	now := c.clk.WallNow().Time()
	c.diskMu.Lock()
	start := now
	if c.nextFree.After(start) {
		start = c.nextFree
	}
	c.nextFree = start.Add(d)
	wait := c.nextFree.Sub(now)
	c.diskMu.Unlock()
	if wait > 0 {
		c.sleep(wait)
	}
}

func (c *writeCostFS) wrapFile(f vfs.File, name string, isWAL bool, walSt *walFileState) vfs.File {
	cleanName := filepath.ToSlash(filepath.Clean(name))
	return &vfstest.HookFile{
		Base: f,
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			if fn := c.onWrite.Load(); fn != nil {
				(*fn)()
			}
			c.paceDisk(len(p))
			n, err := base.Write(p)
			if isWAL && n > 0 {
				c.walMu.Lock()
				c.walBytes += int64(n)
				if walSt != nil && walSt.renamed.Load() {
					c.walFrameWrites++
				}
				c.walMu.Unlock()
			}
			return n, err
		},
		OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
			if fn := c.onWrite.Load(); fn != nil {
				(*fn)()
			}
			c.paceDisk(len(p))
			n, err := base.WriteAt(p, off)
			if isWAL && n > 0 {
				c.walMu.Lock()
				c.walBytes += int64(n)
				if walSt != nil && walSt.renamed.Load() {
					c.walFrameWrites++
				}
				if end := off + int64(n); end > c.activeSegEnd {
					c.activeSegEnd = end
				}
				c.walMu.Unlock()
			}
			return n, err
		},
		OnSync: func(base vfs.File) error {
			if isKVPath(cleanName) && calledFromApply() {
				c.applyFlushes.Add(1)
			}
			if h := c.kvSyncHold.Load(); h != nil && strings.HasPrefix(cleanName, h.prefix) {
				h.block()
			}
			if isWAL {
				c.walMu.Lock()
				c.segSyncs++
				if walSt != nil && !walSt.renamed.Load() {
					c.segHdrSyncs++
				} else {
					c.segFrameSyncs++
				}
				c.walMu.Unlock()
			}
			return base.Sync()
		},
	}
}

func (c *writeCostFS) onCreate(base vfs.FS, name string) (vfs.File, error) {
	cleanName := filepath.ToSlash(filepath.Clean(name))
	if isKVPath(cleanName) && calledFromApply() {
		c.applyFlushes.Add(1)
	}
	f, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	isWAL := c.isWALPath(cleanName)
	var walSt *walFileState
	if isWAL && strings.HasSuffix(cleanName, ".tmp") {
		walSt = &walFileState{}
		c.walMu.Lock()
		c.tmpFiles[cleanName] = walSt
		c.segCreates++
		if c.segCreates > 1 {
			if c.segmentSize > 0 && c.activeSegEnd >= c.segmentSize {
				c.segSizeRot++
			} else {
				c.segCutRot++
			}
		}
		c.activeSegEnd = 0
		c.walMu.Unlock()
	} else if isWAL {
		walSt = &walFileState{}
		walSt.renamed.Store(true)
	}
	return c.wrapFile(f, cleanName, isWAL, walSt), nil
}

func (c *writeCostFS) onOpenReadWrite(base vfs.FS, name string) (vfs.File, error) {
	cleanName := filepath.ToSlash(filepath.Clean(name))
	f, err := base.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	isWAL := c.isWALPath(cleanName)
	var walSt *walFileState
	if isWAL {
		walSt = &walFileState{}
		walSt.renamed.Store(true)
	}
	return c.wrapFile(f, cleanName, isWAL, walSt), nil
}

func (c *writeCostFS) onOpenDir(base vfs.FS, name string) (vfs.Dir, error) {
	d, err := base.OpenDir(name)
	if err != nil {
		return nil, err
	}
	if filepath.ToSlash(filepath.Clean(name)) != c.walDir {
		return d, nil
	}
	return &vfstest.HookDir{
		Base: d,
		OnSync: func(base vfs.Dir) error {
			c.walMu.Lock()
			c.walDirSyncs++
			c.walMu.Unlock()
			return base.Sync()
		},
	}, nil
}

func (c *writeCostFS) onRename(base vfs.FS, oldname, newname string) error {
	cleanOld := filepath.ToSlash(filepath.Clean(oldname))
	cleanNew := filepath.ToSlash(filepath.Clean(newname))
	if (isKVPath(cleanOld) || isKVPath(cleanNew)) && calledFromApply() {
		c.applyFlushes.Add(1)
	}
	if err := base.Rename(oldname, newname); err != nil {
		return err
	}
	if c.isWALPath(cleanOld) && strings.HasSuffix(cleanOld, ".tmp") {
		c.walMu.Lock()
		c.segRenames++
		if st, ok := c.tmpFiles[cleanOld]; ok {
			st.renamed.Store(true)
			delete(c.tmpFiles, cleanOld)
		}
		c.walMu.Unlock()
	}
	return nil
}

func (c *writeCostFS) onRemove(base vfs.FS, name string) error {
	cleanName := filepath.ToSlash(filepath.Clean(name))
	if err := base.Remove(name); err != nil {
		return err
	}
	if c.isWALPath(cleanName) && !strings.HasSuffix(cleanName, ".tmp") && !strings.HasSuffix(cleanName, "/LOCK") {
		c.walMu.Lock()
		c.segRemoves++
		c.walMu.Unlock()
	}
	return nil
}

type walCostSnapshot struct {
	segCreates     int64
	segSizeRot     int64
	segCutRot      int64
	segRenames     int64
	segRemoves     int64
	segHdrSyncs    int64
	segFrameSyncs  int64
	segSyncs       int64
	walDirSyncs    int64
	walFrameWrites int64
	walBytes       int64
}

func (s walCostSnapshot) sub(before walCostSnapshot) walCostSnapshot {
	return walCostSnapshot{
		segCreates:     s.segCreates - before.segCreates,
		segSizeRot:     s.segSizeRot - before.segSizeRot,
		segCutRot:      s.segCutRot - before.segCutRot,
		segRenames:     s.segRenames - before.segRenames,
		segRemoves:     s.segRemoves - before.segRemoves,
		segHdrSyncs:    s.segHdrSyncs - before.segHdrSyncs,
		segFrameSyncs:  s.segFrameSyncs - before.segFrameSyncs,
		segSyncs:       s.segSyncs - before.segSyncs,
		walDirSyncs:    s.walDirSyncs - before.walDirSyncs,
		walFrameWrites: s.walFrameWrites - before.walFrameWrites,
		walBytes:       s.walBytes - before.walBytes,
	}
}

func (c *writeCostFS) snapshot() walCostSnapshot {
	c.walMu.Lock()
	defer c.walMu.Unlock()
	return walCostSnapshot{
		segCreates:     c.segCreates,
		segSizeRot:     c.segSizeRot,
		segCutRot:      c.segCutRot,
		segRenames:     c.segRenames,
		segRemoves:     c.segRemoves,
		segHdrSyncs:    c.segHdrSyncs,
		segFrameSyncs:  c.segFrameSyncs,
		segSyncs:       c.segSyncs,
		walDirSyncs:    c.walDirSyncs,
		walFrameWrites: c.walFrameWrites,
		walBytes:       c.walBytes,
	}
}

func assertWALSyncCounts(t *testing.T, label string, d walCostSnapshot) {
	t.Helper()
	if d.segHdrSyncs != d.segCreates {
		t.Errorf("%s: WAL header fsyncs = %d, want == segCreates (%d)", label, d.segHdrSyncs, d.segCreates)
	}
	if d.segFrameSyncs != d.walFrameWrites {
		t.Errorf("%s: WAL frame fsyncs = %d, want == walFrameWrites (%d)", label, d.segFrameSyncs, d.walFrameWrites)
	}
	wantTotalSyncs := d.segCreates + d.walFrameWrites
	if d.segSyncs != wantTotalSyncs {
		t.Errorf("%s: WAL total segment fsyncs = %d, want segCreates(%d) + walFrameWrites(%d) = %d",
			label, d.segSyncs, d.segCreates, d.walFrameWrites, wantTotalSyncs)
	}
	if d.walDirSyncs != d.segCreates+d.segRemoves {
		t.Errorf("%s: WAL dir fsyncs = %d, want segCreates(%d) + segRemoves(%d) = %d",
			label, d.walDirSyncs, d.segCreates, d.segRemoves, d.segCreates+d.segRemoves)
	}
}

// assertWALFrameWrites checks the frame writes against a number that the test
// knows from what it sent. assertWALSyncCounts compares the frame fsyncs only
// with the frame writes, and both grow together when a write path splits or
// repeats a frame.
func assertWALFrameWrites(t *testing.T, label string, d walCostSnapshot, want int64) {
	t.Helper()
	if d.walFrameWrites != want {
		t.Errorf("%s: WAL frame writes = %d, want exact %d", label, d.walFrameWrites, want)
	}
}

func synctestSleep(clk clock.Clock) func(time.Duration) {
	return func(d time.Duration) {
		tm := clock.NewTimer(clk, d)
		<-tm.C()
		tm.Stop()
	}
}

func kvStepTotals(t *testing.T, n *Node) (flushed, l0Merge uint64, all [len(kv.StepKindNames)]uint64, maxL0 int) {
	t.Helper()
	flushIdx := slices.Index(kv.StepKindNames[:], "flush")
	l0Idx := slices.Index(kv.StepKindNames[:], "level0_merge")
	if flushIdx < 0 || l0Idx < 0 {
		t.Fatalf("missing KV step names in %v", kv.StepKindNames)
	}
	for _, sh := range n.shards {
		store, _ := sh.machine.Layers()
		if store == nil {
			continue
		}
		st, err := store.Stats()
		if err != nil {
			t.Fatalf("Stats(%s): %v", sh.id, err)
		}
		flushed += st.StepBytes[flushIdx]
		l0Merge += st.StepBytes[l0Idx]
		maxL0 = max(maxL0, st.Level0Runs)
		for i := range all {
			all[i] += st.StepBytes[i]
		}
	}
	return flushed, l0Merge, all, maxL0
}

func tenantDataShards(n *Node) []*shardUnit {
	out := make([]*shardUnit, 0, len(n.dataShards)-1)
	for _, sh := range n.dataShards {
		if sh != n.global {
			out = append(out, sh)
		}
	}
	return out
}

func openWriteCostNode(t *testing.T, cost *writeCostFS, memoryBudget int64) (*Node, *queryprocessor.Processor, *[]int) {
	t.Helper()
	h, _, codes := testHalter()
	n, err := Open(Options{
		FS:               cost.fs(),
		Dir:              "data",
		Clock:            clock.Real{},
		Stop:             h.Stop,
		MemoryBudget:     memoryBudget,
		CheckpointAmount: writeCostCheckpointAmount,
		SegmentSize:      writeCostSegmentSize,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}
	return n, lead, codes
}

func closeWriteCostNode(t *testing.T, n *Node, codes *[]int, checkpoint bool) {
	t.Helper()
	if err := n.Close(context.Background(), checkpoint); err != nil {
		t.Errorf("Close: %v", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected halt codes: %v", *codes)
	}
}

func waitDataShardsApplied(n *Node, last []logentry.LSN) {
	shards := tenantDataShards(n)
	for i, sh := range shards {
		if last[i] > 0 {
			<-sh.run.waitPassed(last[i])
		}
	}
}

func mixKey(prefix string, seed uint64) []byte {
	x := seed + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	return fmt.Appendf(nil, "%s/%016x", prefix, x)
}

func insertLargeRows(ctx context.Context, lead *queryprocessor.Processor, startID, count int, body string) error {
	for i := range count {
		id := startID + i
		if _, err := executeTx(lead, ctx, tenant.Key{}, []queryprocessor.Step{{
			SQL:    "INSERT INTO large_cost (id, body) VALUES ($p1, $p2)",
			Params: paramsOf(types.Int64Value(int64(id)), types.StringValue(body)),
		}}, nil, nil); err != nil {
			return fmt.Errorf("INSERT %d: %w", id, err)
		}
	}
	return nil
}

// runWriteCostLargeInsert inserts 1 MiB rows in waves strictly below the 64 MiB
// segment size so every rotation is a deterministic checkpoint cut. While the
// first stage checkpoint's KV flush is held at Sync, it inserts one row into
// the new active segment so a single extra post-flush cut or an apply that
// waits on the held flush fails immediately.
func runWriteCostLargeInsert(t *testing.T, firstWave int, laterWaves []int, minWALBytes int64, hookAfterCut func(*Node) *atomic.Int64, sceneSizeRot func() int64) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget = int64(512 << 20)
			rowBytes  = 1 << 20
			// The inserts are serial, so each row has a frame of its own. One
			// more frame comes before the first row: the copy of the large_cost
			// definition that catalog synchronization writes to the log of the
			// global Data Shard. The CREATE TABLE commit itself is not in the
			// counts, because it is written before the first snapshot.
			catalogCopyFrames = int64(1)
		)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, 0, nil, nil)
		n, lead, codes := openWriteCostNode(t, cost, memBudget)
		var cleanClose bool
		defer func() {
			closeWriteCostNode(t, n, codes, cleanClose)
		}()

		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
			SQL: "CREATE TABLE large_cost (id INT64, body STRING, PRIMARY KEY (id))",
		}}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("initial Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		var cuts *atomic.Int64
		if hookAfterCut != nil {
			cuts = hookAfterCut(n)
		}
		sizeRotBefore := int64(0)
		if sceneSizeRot != nil {
			sizeRotBefore = sceneSizeRot()
		}
		before := cost.snapshot()
		body := strings.Repeat("m", rowBytes)
		nextID := 1

		if err := insertLargeRows(t.Context(), lead, nextID, firstWave, body); err != nil {
			t.Fatal(err)
		}
		nextID += firstWave
		<-n.global.run.waitPassed(n.global.log.CommittedLSN())
		n.o.Executor.RunUntilQuiet()

		if pre := cost.snapshot().sub(before); pre.segCreates != 0 || pre.segSizeRot != 0 {
			t.Fatalf("unexpected rotation before first checkpoint: %+v", pre)
		}

		// Hold the first stage checkpoint's KV flush at Sync, then insert one
		// row into the freshly rotated active segment before releasing it.
		hold := cost.holdKVFlush(n.global.id)
		defer cost.clearKVFlushHold(hold)
		n.checkpointer.TriggerNow()

		var duringFlushDone atomic.Bool
		w := testworkers.Start(1, func(int) error {
			<-hold.started
			if err := insertLargeRows(t.Context(), lead, nextID, 1, body); err != nil {
				return err
			}
			duringFlushDone.Store(true)
			return nil
		})
		synctest.Wait()
		if !hold.isStarted() {
			cost.clearKVFlushHold(hold)
			_ = w.Wait()
			t.Fatal("first checkpoint KV flush never reached Sync")
		}
		if !duringFlushDone.Load() {
			t.Errorf("INSERT during held checkpoint flush did not finish Apply while flush was held")
		}
		cost.clearKVFlushHold(hold)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		nextID++
		n.o.Executor.RunUntilQuiet()

		d1 := cost.snapshot().sub(before)
		if d1.segCreates != 1 || d1.segCutRot != 1 || d1.segSizeRot != 0 {
			t.Errorf("after checkpoint 1: segCreates=%d segCutRot=%d segSizeRot=%d, want 1, 1, 0",
				d1.segCreates, d1.segCutRot, d1.segSizeRot)
		}
		assertWALSyncCounts(t, "after checkpoint 1", d1)
		assertWALFrameWrites(t, "after checkpoint 1", d1, int64(nextID-1)+catalogCopyFrames)
		if cuts != nil && cuts.Load() != 1 {
			t.Errorf("after checkpoint 1: cuts=%d, want 1", cuts.Load())
		}

		for _, wave := range laterWaves {
			if err := insertLargeRows(t.Context(), lead, nextID, wave, body); err != nil {
				t.Fatal(err)
			}
			nextID += wave
			<-n.global.run.waitPassed(n.global.log.CommittedLSN())
			n.checkpointer.TriggerNow()
			n.o.Executor.RunUntilQuiet()
		}

		expectedCuts := int64(1 + len(laterWaves))
		d := cost.snapshot().sub(before)
		sizeRot := int64(0)
		if sceneSizeRot != nil {
			sizeRot = sceneSizeRot() - sizeRotBefore
		}
		applyFlushes := cost.applyFlushes.Load()
		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		cleanClose = true

		t.Logf("walBytes=%d (%.1f MiB) expectedCuts=%d segCreates=%d segCutRot=%d segSizeRot=%d sizeRotScene=%d segHdrSyncs=%d segFrameSyncs=%d segSyncs=%d walFrameWrites=%d segRemoves=%d walDirSyncs=%d flushed=%d l0Merge=%d steps=%v maxL0=%d applyFlushes=%d",
			d.walBytes, float64(d.walBytes)/(1<<20), expectedCuts, d.segCreates, d.segCutRot, d.segSizeRot, sizeRot,
			d.segHdrSyncs, d.segFrameSyncs, d.segSyncs, d.walFrameWrites, d.segRemoves, d.walDirSyncs,
			flushed, l0Merge, allSteps, maxL0, applyFlushes)

		if applyFlushes != 0 {
			t.Errorf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if d.walBytes < minWALBytes {
			t.Errorf("walBytes = %d, want >= %d", d.walBytes, minWALBytes)
		}
		if cuts != nil && cuts.Load() != expectedCuts {
			t.Errorf("cuts = %d, want %d", cuts.Load(), expectedCuts)
		}
		if sizeRot != 0 {
			t.Errorf("WAL size rotations (scene) = %d, want 0", sizeRot)
		}
		if d.segSizeRot != 0 {
			t.Errorf("WAL size rotations = %d, want 0", d.segSizeRot)
		}
		if d.segCutRot != expectedCuts {
			t.Errorf("WAL cut rotations = %d, want %d", d.segCutRot, expectedCuts)
		}
		if d.segCreates != expectedCuts {
			t.Errorf("WAL segments created = %d, want exact %d", d.segCreates, expectedCuts)
		}
		if d.segRemoves != expectedCuts {
			t.Errorf("WAL segments removed = %d, want exact %d", d.segRemoves, expectedCuts)
		}
		assertWALSyncCounts(t, "final", d)
		assertWALFrameWrites(t, "final", d, int64(nextID-1)+catalogCopyFrames)
	})
}

func commitHotChunk(ctx context.Context, hot *shardUnit, val []byte, baseTime time.Time, start, end int) (logentry.LSN, error) {
	adj := hot.currentAdj()
	var last logentry.LSN
	for j := start; j < end; j++ {
		ans, err := adj.Commit(ctx, commitrequest.Request{
			Snapshot:           hot.log.CommittedLSN(),
			BaseCatalogVersion: ids.CatalogVersion(hot.catalogVersion()),
			MinCommitTime:      opt.Some(ids.StampOf(baseTime.Add(time.Duration(j)))),
			Mutations: []logentry.Mutation{
				logentry.TablePut{
					Key:   mixKey("hot", uint64(j)),
					Value: val,
				},
			},
			DiskFullPolicy: commitrequest.DiskFullRejectClient,
		})
		if err != nil {
			return 0, fmt.Errorf("hot commit %d: %w", j, err)
		}
		if ans.Kind != commitrequest.Committed {
			return 0, fmt.Errorf("hot commit %d refused: %+v", j, ans)
		}
		last = ans.LSN
	}
	return last, nil
}

// runWriteCostSkewedHotShard holds the first KV flush of the hot shard at
// Sync, commits at least one full memtable of additional rows while that flush
// is held, checks that Apply completes and the active memtable grows past
// storagefixed.MemtableSize with no refused commit, then releases the flush
// and completes the remaining writes and checkpoint drain.
func runWriteCostSkewedHotShard(t *testing.T, totalCommits, valueBytes, chunkCommits, phase2Commits int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget       = int64(512 << 20)
			phase1MaxChunks = 20
		)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, 0, nil, nil)
		n, _, codes := openWriteCostNode(t, cost, memBudget)
		var cleanClose bool
		defer func() {
			closeWriteCostNode(t, n, codes, cleanClose)
		}()

		hot := tenantDataShards(n)[0]
		val := bytes.Repeat([]byte("h"), valueBytes)
		baseTime := time.Unix(1_700_000_000, 0)
		hold := cost.holdKVFlush(hot.id)
		defer cost.clearKVFlushHold(hold)

		// Phase 1: advance in ~1 MiB chunks until the first KV flush hits Sync
		// so heldAtStart reflects the actual single-memtable flush threshold.
		j := 0
		for range phase1MaxChunks {
			end := min(j+chunkCommits, totalCommits)
			var done atomic.Bool
			w := testworkers.Start(1, func(int) error {
				lsn, err := commitHotChunk(t.Context(), hot, val, baseTime, j, end)
				if err != nil {
					return err
				}
				<-hot.run.waitPassed(lsn)
				done.Store(true)
				return nil
			})
			synctest.Wait()
			if !done.Load() {
				cost.clearKVFlushHold(hold)
				_ = w.Wait()
				t.Fatalf("hot apply blocked while KV flush was held during phase 1 (commits %d..%d)", j, end)
			}
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			j = end
			if hold.isStarted() {
				break
			}
		}
		if !hold.isStarted() {
			t.Fatalf("expected hot shard KV flush to start within %d commits", j)
		}
		heldAtStart := n.pool.Stats().MemtableBytes

		// Phase 2: commit ~20 MiB more while the first KV flush stays held.
		p2End := min(j+phase2Commits, totalCommits)
		var p2Done atomic.Bool
		w2 := testworkers.Start(1, func(int) error {
			lsn, err := commitHotChunk(t.Context(), hot, val, baseTime, j, p2End)
			if err != nil {
				return err
			}
			<-hot.run.waitPassed(lsn)
			p2Done.Store(true)
			return nil
		})
		synctest.Wait()
		heldPeak := n.pool.Stats().MemtableBytes
		p2CompletedWhileHeld := p2Done.Load()
		cost.clearKVFlushHold(hold)
		if err := w2.Wait(); err != nil {
			t.Fatal(err)
		}
		j = p2End

		// Phase 3: finish remaining commits and drain via checkpoint.
		if j < totalCommits {
			lastLSN, err := commitHotChunk(t.Context(), hot, val, baseTime, j, totalCommits)
			if err != nil {
				t.Fatal(err)
			}
			<-hot.run.waitPassed(lastLSN)
		}
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("final Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		poolStats := n.pool.Stats()
		applyFlushes := cost.applyFlushes.Load()
		cleanClose = true

		t.Logf("hotShard=%s heldAtStart=%d (%.1f MiB) heldPeak=%d (%.1f MiB) growth=%d (%.1f MiB) p2CompletedWhileHeld=%t flushed=%d (%.1f MiB) l0Merge=%d (%.1f MiB) steps=%v maxL0=%d memBytes=%d memLimit=%d applyFlushes=%d",
			hot.id, heldAtStart, float64(heldAtStart)/(1<<20), heldPeak, float64(heldPeak)/(1<<20),
			heldPeak-heldAtStart, float64(heldPeak-heldAtStart)/(1<<20), p2CompletedWhileHeld,
			flushed, float64(flushed)/(1<<20), l0Merge, float64(l0Merge)/(1<<20),
			allSteps, maxL0, poolStats.MemtableBytes, poolStats.MemtableLimit, applyFlushes)

		if !p2CompletedWhileHeld {
			t.Errorf("phase 2 commits did not complete Apply while KV flush was held")
		}
		if heldAtStart < storagefixed.MemtableSize {
			t.Errorf("memtable bytes when first flush held = %d (%.1f MiB), want >= %d (%.1f MiB)",
				heldAtStart, float64(heldAtStart)/(1<<20), storagefixed.MemtableSize, float64(storagefixed.MemtableSize)/(1<<20))
		}
		if heldPeak <= 2*storagefixed.MemtableSize {
			t.Errorf("memtable peak while flush held = %d (%.1f MiB), want > %d (%.1f MiB)",
				heldPeak, float64(heldPeak)/(1<<20), 2*storagefixed.MemtableSize, float64(2*storagefixed.MemtableSize)/(1<<20))
		}
		if heldPeak-heldAtStart < storagefixed.MemtableSize {
			t.Errorf("active memtable growth while flush held = %d (%.1f MiB), want >= %d (%.1f MiB)",
				heldPeak-heldAtStart, float64(heldPeak-heldAtStart)/(1<<20), storagefixed.MemtableSize, float64(storagefixed.MemtableSize)/(1<<20))
		}
		if applyFlushes != 0 {
			t.Errorf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if flushed == 0 {
			t.Errorf("expected hot shard to flush at least once")
		}
		if poolStats.MemtableBytes > poolStats.MemtableLimit {
			t.Errorf("memtable bytes after drain = %d, want <= %d", poolStats.MemtableBytes, poolStats.MemtableLimit)
		}
	})
}

func seedMemWAL(t *testing.T, base vfs.FS, dir string, targetBytes int64) (lastLSN logentry.LSN, maxEntry int64, segs []uint64) {
	t.Helper()
	walDir := filepath.Join(dir, WALDir)
	if err := base.Mkdir(dir); err != nil {
		t.Fatalf("seed Mkdir(%s): %v", dir, err)
	}
	cl, err := commitlog.Open(base, walDir, commitlog.Options{
		SegmentSize: writeCostSegmentSize,
		Clock:       clock.Real{},
		Gate:        gate.New(gate.Config{}),
	})
	if err != nil {
		t.Fatalf("seed commitlog.Open: %v", err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		t.Fatalf("seed Shard: %v", err)
	}
	val4K := bytes.Repeat([]byte("r"), 4<<10)
	var written int64
	var lastTicket logentry.Ticket
	for i := 0; written < targetBytes; i++ {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(1_700_000_000+int64(i), 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%08d", i), Value: val4K}},
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := sh.Append(t.Context(), data)
		if err != nil {
			t.Fatalf("seed Append %d: %v", i, err)
		}
		acc := res.(logentry.Accepted)
		lastTicket = acc.Ticket
		lastLSN = acc.Ticket.LSN()
		written += int64(len(data))
		maxEntry = max(maxEntry, int64(len(data)))
	}
	if err := sh.WaitCommitted(t.Context(), lastTicket); err != nil {
		t.Fatalf("seed WaitCommitted: %v", err)
	}
	if err := sh.Close(); err != nil {
		t.Fatalf("seed sh.Close: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("seed cl.Close: %v", err)
	}
	return lastLSN, maxEntry, listWALSeqs(t, base, walDir)
}

func listWALSeqs(t *testing.T, fsys vfs.FS, walDir string) []uint64 {
	t.Helper()
	names, err := fsys.List(walDir)
	if err != nil {
		t.Fatalf("List(%s): %v", walDir, err)
	}
	var seqs []uint64
	for _, name := range names {
		base, ok := strings.CutSuffix(name, ".wal")
		if !ok {
			continue
		}
		v, err := strconv.ParseUint(base, 10, 64)
		if err != nil {
			continue
		}
		seqs = append(seqs, v)
	}
	slices.Sort(seqs)
	return seqs
}

func runWriteCostReplay(t *testing.T, walBytes int64, minSegs int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget = int64(256 << 20)
			wantLimit = int64(64 << 20)
		)
		mem := vfs.NewMem()
		lastLSN, maxEntry, before := seedMemWAL(t, mem, "data", walBytes)
		if len(before) < minSegs {
			t.Fatalf("seeded WAL segments = %v, want >= %d", before, minSegs)
		}
		clk := clock.Real{}
		sleep := synctestSleep(clk)
		cost := newWriteCostFS(mem, "data", writeCostSegmentSize, writeCostDiskRate, clk, sleep)
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:               cost.fs(),
			Dir:              "data",
			Clock:            clk,
			Stop:             h.Stop,
			MemoryBudget:     memBudget,
			CheckpointAmount: writeCostCheckpointAmount,
			SegmentSize:      writeCostSegmentSize,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer closeWriteCostNode(t, n, codes, false)
		if got := n.pool.Stats().MemtableLimit; got != wantLimit {
			t.Fatalf("MemtableLimit = %d, want %d", got, wantLimit)
		}

		slack := int64(len(n.shards)) * (maxEntry + 64<<10)
		var peak atomic.Int64
		recordPeak := func() {
			used := n.pool.Stats().MemtableBytes
			for {
				cur := peak.Load()
				if used <= cur || peak.CompareAndSwap(cur, used) {
					break
				}
			}
		}
		n.pool.OnFreed(recordPeak)
		cost.onWrite.Store(&recordPeak)
		defer cost.onWrite.Store(nil)
		<-n.global.machine.Views().Wait(lastLSN)
		<-n.global.run.waitPassed(lastLSN)
		recordPeak()
		walDir := filepath.Join("data", WALDir)
		n.checkpointer.TriggerNow()
		var after []uint64
		for range 1000 {
			after = listWALSeqs(t, mem, walDir)
			if n.checkpointer.Pending() == 0 && len(after) == 1 && after[0] > before[len(before)-1] {
				break
			}
			sleep(10 * time.Millisecond)
		}
		applyFlushes := cost.applyFlushes.Load()

		t.Logf("peak=%d (%.1f MiB) limit=%d (%.1f MiB) slack=%d applyFlushes=%d before=%v after=%v",
			peak.Load(), float64(peak.Load())/(1<<20), wantLimit, float64(wantLimit)/(1<<20),
			slack, applyFlushes, before, after)

		if applyFlushes != 0 {
			t.Errorf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if got := peak.Load(); got > wantLimit+slack {
			t.Errorf("peak memtable bytes = %d (%.1f MiB), want <= %d (limit %d + slack %d)",
				got, float64(got)/(1<<20), wantLimit+slack, wantLimit, slack)
		}
		if len(after) != 1 || after[0] <= before[len(before)-1] {
			t.Errorf("WAL segments after post-replay checkpoint = %v, want single segment > %d", after, before[len(before)-1])
		}
	})
}
