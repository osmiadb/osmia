//go:build !osmiatest && !race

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
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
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

// writeCostFS counts CommitLog segment creations, syncs, removals, and KV
// file operations run on an apply goroutine without recording every write
// buffer in memory. When diskRate > 0 it models a shared single-disk write
// queue advancing on virtual time inside testing/synctest.
type writeCostFS struct {
	base        vfs.FS
	walDir      string
	walPrefix   string
	segmentSize int64
	diskRate    int64
	clk         clock.Clock
	sleep       func(time.Duration)

	diskMu   sync.Mutex
	nextFree time.Time
	onWrite  atomic.Pointer[func()]

	walMu        sync.Mutex
	activeSegEnd int64
	segCreates   int64
	segSizeRot   int64
	segCutRot    int64
	segRenames   int64
	segRemoves   int64
	segHdrSyncs  int64
	segSyncs     int64
	walDirSyncs  int64
	walBytes     int64

	applyFlushes atomic.Int64
}

func newWriteCostFS(base vfs.FS, dir string, segmentSize, diskRate int64, clk clock.Clock, sleep func(time.Duration)) *writeCostFS {
	walDir := filepath.ToSlash(filepath.Clean(filepath.Join(dir, WALDir)))
	return &writeCostFS{
		base:        base,
		walDir:      walDir,
		walPrefix:   walDir + "/",
		segmentSize: segmentSize,
		diskRate:    diskRate,
		clk:         clk,
		sleep:       sleep,
	}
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
	now := c.clk.Now()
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

func (c *writeCostFS) wrapFile(f vfs.File, name string, isWAL, isTmp bool) vfs.File {
	var renamed atomic.Bool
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
				if end := off + int64(n); end > c.activeSegEnd {
					c.activeSegEnd = end
				}
				c.walMu.Unlock()
			}
			return n, err
		},
		OnSync: func(base vfs.File) error {
			if isKVPath(name) && calledFromApply() {
				c.applyFlushes.Add(1)
			}
			if isWAL {
				c.walMu.Lock()
				c.segSyncs++
				if isTmp && !renamed.Load() {
					c.segHdrSyncs++
					renamed.Store(true)
				}
				c.walMu.Unlock()
			}
			return base.Sync()
		},
	}
}

func (c *writeCostFS) onCreate(base vfs.FS, name string) (vfs.File, error) {
	if isKVPath(name) && calledFromApply() {
		c.applyFlushes.Add(1)
	}
	f, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	isWAL := c.isWALPath(name)
	isTmp := isWAL && strings.HasSuffix(name, ".tmp")
	if isTmp {
		c.walMu.Lock()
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
	}
	return c.wrapFile(f, name, isWAL, isTmp), nil
}

func (c *writeCostFS) onOpenReadWrite(base vfs.FS, name string) (vfs.File, error) {
	f, err := base.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return c.wrapFile(f, name, c.isWALPath(name), false), nil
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
	if (isKVPath(oldname) || isKVPath(newname)) && calledFromApply() {
		c.applyFlushes.Add(1)
	}
	if err := base.Rename(oldname, newname); err != nil {
		return err
	}
	if c.isWALPath(oldname) && strings.HasSuffix(oldname, ".tmp") {
		c.walMu.Lock()
		c.segRenames++
		c.walMu.Unlock()
	}
	return nil
}

func (c *writeCostFS) onRemove(base vfs.FS, name string) error {
	if err := base.Remove(name); err != nil {
		return err
	}
	if c.isWALPath(name) && !strings.HasSuffix(name, ".tmp") && !strings.HasSuffix(name, "/LOCK") {
		c.walMu.Lock()
		c.segRemoves++
		c.walMu.Unlock()
	}
	return nil
}

type walCostSnapshot struct {
	segCreates  int64
	segSizeRot  int64
	segCutRot   int64
	segRenames  int64
	segRemoves  int64
	segHdrSyncs int64
	segSyncs    int64
	walDirSyncs int64
	walBytes    int64
}

func (c *writeCostFS) snapshot() walCostSnapshot {
	c.walMu.Lock()
	defer c.walMu.Unlock()
	return walCostSnapshot{
		segCreates:  c.segCreates,
		segSizeRot:  c.segSizeRot,
		segCutRot:   c.segCutRot,
		segRenames:  c.segRenames,
		segRemoves:  c.segRemoves,
		segHdrSyncs: c.segHdrSyncs,
		segSyncs:    c.segSyncs,
		walDirSyncs: c.walDirSyncs,
		walBytes:    c.walBytes,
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

func TestWriteCostSmallRowEightShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget      = int64(512 << 20)
			maxReserved    = int64(64 << 20)
			minMemLim      = int64(92_913_803) // 128 MiB - 128 MiB * 64/208 (~88.6 MiB)
			numShards      = 8
			totalCommits   = 125_000
			commitsPerSec  = 5_000
			perShard       = totalCommits / numShards
			valueBytes     = 4 << 10
			maxL0MergeByte = uint64(700 << 20)
			maxClosings    = uint64(100)
		)
		clk := clock.Real{}
		sleep := func(d time.Duration) {
			tm := clock.NewTimer(clk, d)
			<-tm.C()
			tm.Stop()
		}
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, writeCostDiskRate, clk, sleep)
		n, _, codes := openWriteCostNode(t, cost, memBudget)
		shards := tenantDataShards(n)
		if len(shards) != numShards {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("tenant data shards = %d, want %d", len(shards), numShards)
		}

		val := bytes.Repeat([]byte("v"), valueBytes)
		start := clk.Now()
		lastLSN := make([]logentry.LSN, numShards)
		err := testworkers.Start(numShards, func(id int) error {
			sh := shards[id]
			adj := sh.currentAdj()
			baseTime := time.Unix(1_700_000_000, 0)
			for j := range perShard {
				target := start.Add(time.Duration(j) * numShards * time.Second / commitsPerSec)
				if wait := target.Sub(clk.Now()); wait > 0 {
					sleep(wait)
				}
				ans, err := adj.Commit(t.Context(), commitrequest.Request{
					Snapshot:           sh.log.CommittedLSN(),
					BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
					MinCommitTime:      baseTime.Add(time.Duration(j)),
					Mutations: []logentry.Mutation{
						logentry.TablePut{
							Key:   mixKey(fmt.Sprintf("s%d", id), uint64(id)<<32|uint64(j)),
							Value: val,
						},
					},
					DiskFullPolicy: commitrequest.DiskFullRejectClient,
				})
				if err != nil {
					return fmt.Errorf("shard %s commit %d: %w", sh.id, j, err)
				}
				if ans.Kind != commitrequest.Committed {
					return fmt.Errorf("shard %s commit %d refused: %+v", sh.id, j, ans)
				}
				lastLSN[id] = ans.LSN
			}
			return nil
		}).Wait()
		if err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatal(err)
		}
		waitDataShardsApplied(n, lastLSN)
		if err := n.checkpointer.Checkpoint(); err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("final Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		reserved := n.memory.Reserved()
		memLimit := n.pool.Stats().MemtableLimit
		closings := n.global.run.gate.walGate.Closings()
		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		snap := cost.snapshot()
		applyFlushes := cost.applyFlushes.Load()
		closeWriteCostNode(t, n, codes, true)

		t.Logf("reserved=%d (%d MiB) memLimit=%d (%.1f MiB) flushed=%d (%.1f MiB) l0Merge=%d (%.1f MiB) steps=%v maxL0=%d closings=%d applyFlushes=%d wal=%+v elapsed=%s",
			reserved, reserved>>20, memLimit, float64(memLimit)/(1<<20),
			flushed, float64(flushed)/(1<<20), l0Merge, float64(l0Merge)/(1<<20),
			allSteps, maxL0, closings, applyFlushes, snap, clk.Now().Sub(start))

		if reserved > maxReserved {
			t.Errorf("Budget.Reserved() = %d, want <= %d", reserved, maxReserved)
		}
		if memLimit < minMemLim {
			t.Errorf("MemtableLimit = %d, want >= %d", memLimit, minMemLim)
		}
		if applyFlushes != 0 {
			t.Errorf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if l0Merge > maxL0MergeByte {
			t.Errorf("level-0 merge bytes = %d (%.1f MiB), want <= %d (%.1f MiB)",
				l0Merge, float64(l0Merge)/(1<<20), maxL0MergeByte, float64(maxL0MergeByte)/(1<<20))
		}
		if closings > maxClosings {
			t.Errorf("Gate.Closings() = %d, want <= %d", closings, maxClosings)
		}
	})
}

func TestWriteCostLargeInsert256MiB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget  = int64(512 << 20)
			numInserts = 256
			rowBytes   = 1 << 20
		)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, 0, nil, nil)
		n, lead, codes := openWriteCostNode(t, cost, memBudget)
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
			SQL: "CREATE TABLE large_cost (id INT64, body STRING, PRIMARY KEY (id))",
		}}, nil, nil); err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if err := n.checkpointer.Checkpoint(); err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("initial Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		before := cost.snapshot()
		body := strings.Repeat("m", rowBytes)
		for i := range numInserts {
			if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{{
				SQL:    "INSERT INTO large_cost (id, body) VALUES ($p1, $p2)",
				Params: paramsOf(types.Int64Value(int64(i+1)), types.StringValue(body)),
			}}, nil, nil); err != nil {
				closeWriteCostNode(t, n, codes, false)
				t.Fatalf("INSERT %d: %v", i+1, err)
			}
		}
		<-n.global.run.waitPassed(n.global.log.CommittedLSN())
		if err := n.checkpointer.Checkpoint(); err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("final Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		after := cost.snapshot()
		applyFlushes := cost.applyFlushes.Load()
		segCreates := after.segCreates - before.segCreates
		segCutRot := after.segCutRot - before.segCutRot
		segSizeRot := after.segSizeRot - before.segSizeRot
		segHdrSyncs := after.segHdrSyncs - before.segHdrSyncs
		segRemoves := after.segRemoves - before.segRemoves
		walDirSyncs := after.walDirSyncs - before.walDirSyncs
		walBytes := after.walBytes - before.walBytes
		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		closeWriteCostNode(t, n, codes, true)

		t.Logf("walBytes=%d (%.1f MiB) segCreates=%d segCutRot=%d segSizeRot=%d segHdrSyncs=%d segRemoves=%d walDirSyncs=%d flushed=%d l0Merge=%d steps=%v maxL0=%d applyFlushes=%d",
			walBytes, float64(walBytes)/(1<<20), segCreates, segCutRot, segSizeRot, segHdrSyncs, segRemoves, walDirSyncs, flushed, l0Merge, allSteps, maxL0, applyFlushes)

		if applyFlushes != 0 {
			t.Fatalf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if walBytes < 256<<20 {
			t.Fatalf("walBytes = %d, want >= 256 MiB", walBytes)
		}
		// 256 MiB at 64 MiB CheckpointAmount and 64 MiB SegmentSize creates at
		// most 5 segments (4 auto checkpoints + 1 final checkpoint), with 0
		// extra post-flush header rotations.
		const maxSegCreates = int64(5)
		if segCreates > maxSegCreates {
			t.Errorf("WAL segments created = %d, want <= %d (extra post-flush rotation?)", segCreates, maxSegCreates)
		}
		if segHdrSyncs != segCreates {
			t.Errorf("WAL header fsyncs = %d, want == segCreates (%d)", segHdrSyncs, segCreates)
		}
		if walDirSyncs != segCreates+segRemoves {
			t.Errorf("WAL dir fsyncs = %d, want segCreates(%d) + segRemoves(%d) = %d",
				walDirSyncs, segCreates, segRemoves, segCreates+segRemoves)
		}
	})
}

func TestWriteCostSkewedHotShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget  = int64(512 << 20)
			commits    = 32_768 // 128 MiB of 4 KiB values on 1 hot shard
			valueBytes = 4 << 10
		)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, 0, nil, nil)
		n, _, codes := openWriteCostNode(t, cost, memBudget)
		shards := tenantDataShards(n)
		hot := shards[0]
		adj := hot.currentAdj()
		val := bytes.Repeat([]byte("h"), valueBytes)
		baseTime := time.Unix(1_700_000_000, 0)
		var lastLSN logentry.LSN
		for j := range commits {
			ans, err := adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           hot.log.CommittedLSN(),
				BaseCatalogVersion: ids.CatalogVersion(hot.catalogVersion()),
				MinCommitTime:      baseTime.Add(time.Duration(j)),
				Mutations: []logentry.Mutation{
					logentry.TablePut{
						Key:   mixKey("hot", uint64(j)),
						Value: val,
					},
				},
				DiskFullPolicy: commitrequest.DiskFullRejectClient,
			})
			if err != nil {
				closeWriteCostNode(t, n, codes, false)
				t.Fatalf("hot commit %d: %v", j, err)
			}
			if ans.Kind != commitrequest.Committed {
				closeWriteCostNode(t, n, codes, false)
				t.Fatalf("hot commit %d refused: %+v", j, ans)
			}
			lastLSN = ans.LSN
		}
		<-hot.run.waitPassed(lastLSN)
		if err := n.checkpointer.Checkpoint(); err != nil {
			closeWriteCostNode(t, n, codes, false)
			t.Fatalf("final Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		poolStats := n.pool.Stats()
		applyFlushes := cost.applyFlushes.Load()
		closeWriteCostNode(t, n, codes, true)

		t.Logf("hotShard=%s flushed=%d (%.1f MiB) l0Merge=%d (%.1f MiB) steps=%v maxL0=%d memBytes=%d memLimit=%d applyFlushes=%d",
			hot.id, flushed, float64(flushed)/(1<<20), l0Merge, float64(l0Merge)/(1<<20),
			allSteps, maxL0, poolStats.MemtableBytes, poolStats.MemtableLimit, applyFlushes)

		if applyFlushes != 0 {
			t.Fatalf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if flushed == 0 {
			t.Fatal("expected hot shard to flush at least once")
		}
		if poolStats.MemtableBytes > poolStats.MemtableLimit {
			t.Fatalf("memtable bytes after drain = %d, want <= %d", poolStats.MemtableBytes, poolStats.MemtableLimit)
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
			LeaderTime: time.Unix(1_700_000_000+int64(i), 0),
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
		if !strings.HasSuffix(name, ".wal") {
			continue
		}
		base := strings.TrimSuffix(name, ".wal")
		v, err := strconv.ParseUint(base, 10, 64)
		if err != nil {
			continue
		}
		seqs = append(seqs, v)
	}
	slices.Sort(seqs)
	return seqs
}

func TestWriteCostReplay180MiB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget = int64(256 << 20)
			wantLimit = int64(64 << 20)
			walBytes  = int64(180 << 20)
		)
		mem := vfs.NewMem()
		lastLSN, maxEntry, before := seedMemWAL(t, mem, "data", walBytes)
		if len(before) < 3 {
			t.Fatalf("seeded WAL segments = %v, want >= 3", before)
		}
		clk := clock.Real{}
		sleep := func(d time.Duration) {
			tm := clock.NewTimer(clk, d)
			<-tm.C()
			tm.Stop()
		}
		cost := newWriteCostFS(mem, "data", writeCostSegmentSize, writeCostDiskRate, clk, sleep)
		h, _, codes := testHalter()
		n, err := Open(Options{
			FS:               cost.fs(),
			Dir:              "data",
			Clock:            clock.Real{},
			Stop:             h.Stop,
			MemoryBudget:     memBudget,
			CheckpointAmount: writeCostCheckpointAmount,
			SegmentSize:      writeCostSegmentSize,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if got := n.pool.Stats().MemtableLimit; got != wantLimit {
			closeWriteCostNode(t, n, codes, false)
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
		closeWriteCostNode(t, n, codes, false)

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
