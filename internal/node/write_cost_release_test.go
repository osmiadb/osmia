//go:build !osmiatest && !race

package node

import (
	"bytes"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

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
			maxClosings    = uint64(10)
		)
		clk := clock.Real{}
		sleep := synctestSleep(clk)
		cost := newWriteCostFS(vfs.NewMem(), "data", writeCostSegmentSize, writeCostDiskRate, clk, sleep)
		n, _, codes := openWriteCostNode(t, cost, memBudget)
		var cleanClose bool
		defer func() {
			closeWriteCostNode(t, n, codes, cleanClose)
		}()
		shards := tenantDataShards(n)
		if len(shards) != numShards {
			t.Fatalf("tenant data shards = %d, want %d", len(shards), numShards)
		}

		val := bytes.Repeat([]byte("v"), valueBytes)
		start := clk.WallNow().Time()
		lastLSN := make([]logentry.LSN, numShards)
		err := testworkers.Start(numShards, func(id int) error {
			sh := shards[id]
			adj := sh.currentAdj()
			baseTime := time.Unix(1_700_000_000, 0)
			for j := range perShard {
				target := start.Add(time.Duration(j) * numShards * time.Second / commitsPerSec)
				if wait := target.Sub(clk.WallNow().Time()); wait > 0 {
					sleep(wait)
				}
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
		if err := n.checkpointer.Checkpoint(); err != nil {
			t.Fatalf("final Checkpoint: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		reserved := n.memory.Reserved()
		memLimit := n.pool.Stats().MemtableLimit
		closings := n.global.run.gate.walGate.Closings()
		flushed, l0Merge, allSteps, maxL0 := kvStepTotals(t, n)
		snap := cost.snapshot()
		applyFlushes := cost.applyFlushes.Load()
		cleanClose = true

		t.Logf("reserved=%d (%d MiB) memLimit=%d (%.1f MiB) flushed=%d (%.1f MiB) l0Merge=%d (%.1f MiB) steps=%v maxL0=%d closings=%d applyFlushes=%d wal=%+v elapsed=%s",
			reserved, reserved>>20, memLimit, float64(memLimit)/(1<<20),
			flushed, float64(flushed)/(1<<20), l0Merge, float64(l0Merge)/(1<<20),
			allSteps, maxL0, closings, applyFlushes, snap, clk.WallNow().Time().Sub(start))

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

// TestWriteCostLargeInsert256MiB writes 256 1 MiB INSERTs in waves strictly
// below the 64 MiB segment size (60 + 1 + 59 + 60 + 60 + 16 = 256) with 5
// explicit background stage checkpoints so every rotation is a checkpoint cut.
func TestWriteCostLargeInsert256MiB(t *testing.T) {
	runWriteCostLargeInsert(t, 60, []int{59, 60, 60, 16}, 256<<20, nil, nil)
}

func TestWriteCostSkewedHotShard(t *testing.T) {
	// 128 MiB of 4 KiB values (1 MiB chunks, 20 MiB committed while held).
	runWriteCostSkewedHotShard(t, 32_768, 4<<10, 256, 5_120)
}

func TestWriteCostReplay180MiB(t *testing.T) {
	runWriteCostReplay(t, 180<<20, 3)
}
