//go:build osmiatest

package node

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func useProductThresholds(t *testing.T) {
	t.Helper()
	testport.SetSmallThresholds(false)
	t.Cleanup(func() { testport.SetSmallThresholds(false) })
}

func attachAfterCutCounter(t *testing.T, n *Node) *atomic.Int64 {
	t.Helper()
	var cuts atomic.Int64
	n.checkpointer.SetAfterCutHook(func() { cuts.Add(1) })
	t.Cleanup(func() { n.checkpointer.SetAfterCutHook(nil) })
	return &cuts
}

func TestWriteCostSmallRowEightShardsBounded(t *testing.T) {
	useProductThresholds(t)
	synctest.Test(t, func(t *testing.T) {
		const (
			memBudget   = int64(512 << 20)
			maxReserved = int64(64 << 20)
			minMemLim   = int64(92_913_803) // 128 MiB - 128 MiB * 64/208 (~88.6 MiB)
			numShards   = 8
			perShard    = 512 // 8 * 512 * 12 KiB = 48 MiB (< 64 MiB checkpoint and segment thresholds)
			valueBytes  = 12 << 10
		)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, 0, nil, nil)
		n, _, codes := openWriteCostNode(t, cost, memBudget)
		var cleanClose bool
		defer func() {
			closeWriteCostNode(t, n, codes, cleanClose)
		}()
		shards := tenantDataShards(n)
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("initial Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		cuts := attachAfterCutCounter(t, n)
		before := cost.snapshot()
		sizeRotBefore := testport.SceneCount(testport.WalSegmentStarted)
		val := bytes.Repeat([]byte("v"), valueBytes)
		lastLSN := make([]logentry.LSN, numShards)
		err := testworkers.Start(numShards, func(id int) error {
			sh := shards[id]
			adj := sh.currentAdj()
			baseTime := time.Unix(1_700_000_000, 0)
			for j := range perShard {
				ans, err := adj.Commit(t.Context(), commitrequest.Request{
					Snapshot:           sh.log.CommittedLSN(),
					BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()),
					MinCommitTime:      opt.Some(ids.StampOf(baseTime.Add(time.Duration(j)))),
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
			t.Fatal(err)
		}
		waitDataShardsApplied(n, lastLSN)
		n.o.Executor.RunUntilQuiet()

		pre := cost.snapshot().sub(before)
		preSizeRot := int64(testport.SceneCount(testport.WalSegmentStarted) - sizeRotBefore)
		if pre.walBytes >= writeCostSegmentSize {
			t.Fatalf("walBytes before checkpoint = %d, want < %d to avoid size-rotation race", pre.walBytes, writeCostSegmentSize)
		}
		if cuts.Load() != 0 || preSizeRot != 0 || pre.segCreates != 0 {
			t.Fatalf("unexpected rotation before explicit checkpoint: cuts=%d sizeRot=%d segCreates=%d",
				cuts.Load(), preSizeRot, pre.segCreates)
		}

		// Trigger one explicit background stage checkpoint on the single non-empty segment.
		n.checkpointer.TriggerNow()
		n.o.Executor.RunUntilQuiet()

		d := cost.snapshot().sub(before)
		sizeRot := int64(testport.SceneCount(testport.WalSegmentStarted) - sizeRotBefore)
		reserved := n.memory.Reserved()
		memLimit := n.pool.Stats().MemtableLimit
		applyFlushes := cost.applyFlushes.Load()
		cleanClose = true

		t.Logf("reserved=%d memLimit=%d walBytes=%d cuts=%d sizeRot=%d segCreates=%d segCutRot=%d segSizeRot=%d segHdrSyncs=%d segFrameSyncs=%d segSyncs=%d walFrameWrites=%d segRemoves=%d walDirSyncs=%d applyFlushes=%d",
			reserved, memLimit, d.walBytes, cuts.Load(), sizeRot, d.segCreates, d.segCutRot, d.segSizeRot,
			d.segHdrSyncs, d.segFrameSyncs, d.segSyncs, d.walFrameWrites, d.segRemoves, d.walDirSyncs, applyFlushes)

		if reserved > maxReserved {
			t.Errorf("Budget.Reserved() = %d, want <= %d", reserved, maxReserved)
		}
		if memLimit < minMemLim {
			t.Errorf("MemtableLimit = %d, want >= %d", memLimit, minMemLim)
		}
		if applyFlushes != 0 {
			t.Errorf("apply-goroutine flushes = %d, want 0", applyFlushes)
		}
		if sizeRot != 0 || d.segSizeRot != 0 {
			t.Errorf("size rotations = scene:%d fs:%d, want 0, 0", sizeRot, d.segSizeRot)
		}
		if cuts.Load() != 1 {
			t.Errorf("cuts = %d, want 1", cuts.Load())
		}
		if d.segCreates != cuts.Load() {
			t.Errorf("WAL segments created = %d, want exact cuts (%d)", d.segCreates, cuts.Load())
		}
		assertWALSyncCounts(t, "bounded load 1", d)
		// Group commit makes the exact number vary. Each frame holds at least
		// one entry, and only the commits of this test append entries.
		if maxFrames := int64(numShards * perShard); d.walFrameWrites > maxFrames {
			t.Errorf("WAL frame writes = %d, want <= %d (one per commit)", d.walFrameWrites, maxFrames)
		}
	})
}

// TestWriteCostLargeInsertBounded writes 72 1 MiB INSERTs in waves strictly
// below the 64 MiB segment size (60 + 1 + 11 = 72, <= 100 MiB) with 2 explicit
// background stage checkpoints so every rotation is a checkpoint cut.
func TestWriteCostLargeInsertBounded(t *testing.T) {
	useProductThresholds(t)
	runWriteCostLargeInsert(
		t,
		60,
		[]int{11},
		72<<20,
		func(n *Node) *atomic.Int64 { return attachAfterCutCounter(t, n) },
		func() int64 { return int64(testport.SceneCount(testport.WalSegmentStarted)) },
	)
}

func TestWriteCostSkewedHotShardBounded(t *testing.T) {
	useProductThresholds(t)
	// 48 MiB of 12 KiB values (~1 MiB chunks, ~20 MiB committed while held).
	runWriteCostSkewedHotShard(t, 4_096, 12<<10, 86, 1_720)
}

func TestWriteCostReplayBounded(t *testing.T) {
	useProductThresholds(t)
	runWriteCostReplay(t, 80<<20, 2)
}
