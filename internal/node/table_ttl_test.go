package node

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/tablettl"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func installSpyTableTTL(t *testing.T, n *Node) (listCalls, chunkCalls *atomic.Int32) {
	t.Helper()
	listCalls = &atomic.Int32{}
	chunkCalls = &atomic.Int32{}
	// Applies read n.tableTTL from their own goroutines.
	synctest.Wait()
	if err := n.tableTTL.Close(); err != nil {
		t.Fatal(err)
	}
	dataIDs := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		dataIDs[i] = sh.id
	}
	r := tablettl.New(n.o.Executor, dataIDs, n.stopOnFailure)
	n.tableTTL = r
	tbl := queryprocessor.TTLTableTarget{TableID: 999, SchemaName: "public", TableName: "spy"}
	r.Start(tablettl.Config{
		Now:                     func() ids.EpochMicros { return n.o.Clock.WallNow().EpochMicros() },
		WaitFor:                 n.uptime.WaitFor,
		ShardLeading:            func(shardID ids.ShardID) bool { return true },
		IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
		IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
		IsDiskFull:              func() bool { return false },
		ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
			listCalls.Add(1)
			return []queryprocessor.TTLTableTarget{tbl}, nil
		},
		ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
			return nil, nil
		},
		IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
		ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
			chunkCalls.Add(1)
			return queryprocessor.TTLChunkCommitted{DeletableUpTo: n.o.Clock.WallNow().Time(), ReachedEnd: true}, nil
		},
		ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
		ReportError:      func(context.Context, ids.ShardID, ids.ObjectID, error) {},
	})
	n.o.Executor.RunUntilQuiet()
	return listCalls, chunkCalls
}

func TestWakeTableTTLForApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "mem", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := n.Close(t.Context(), false); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatal(err)
		}
		listCalls, chunkCalls := installSpyTableTTL(t, n)
		baseList := listCalls.Load()
		baseChunk := chunkCalls.Load()
		wantShards := int32(len(n.dataShards))

		// Meta control state wakes all data shards urgently (no catalog rescan).
		wakeTableTTLForApply(n, n.meta, logentry.Entry{
			Mutations: []logentry.Mutation{logentry.TablePut{Key: append([]byte(nil), keys.ControlState.Tag()...)}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != wantShards {
			t.Fatalf("meta control wake chunk delta = %d, want %d", got, wantShards)
		}

		// Catalog sync applying control_state on a data shard wakes that shard.
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.dataShards[1], logentry.Entry{
			Mutations: []logentry.Mutation{logentry.TablePut{Key: append([]byte(nil), keys.ControlState.Tag()...)}},
		}, true)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != 1 {
			t.Fatalf("data shard control_state catalog sync wake chunk delta = %d, want 1", got)
		}

		// Delete-only TTLOrigin does NOT wake.
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.global, logentry.Entry{
			TTLOrigin: true,
			Mutations: []logentry.Mutation{logentry.TableDelete{Key: tableRowKeyTagOnly()}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != 0 {
			t.Fatalf("delete-only TTLOrigin woke %d shards, want 0", got)
		}

		// Tenant fence mutation wakes the shard.
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.dataShards[0], logentry.Entry{
			Mutations: []logentry.Mutation{logentry.TableDelete{Key: tenantFenceKeyTagOnly(t)}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got == 0 {
			t.Fatal("tenant fence mutation did not wake TTL worker")
		}

		// Non-TTL Global TablePut wakes all data shards (without forcing catalog rescan if none).
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.global, logentry.Entry{
			Mutations: []logentry.Mutation{logentry.TablePut{Key: tableRowKeyTagOnly()}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != wantShards {
			t.Fatalf("global TablePut woke %d shards, want %d", got, wantShards)
		}
		_ = baseList
	})
}

func tableRowKeyTagOnly() []byte {
	return append([]byte(nil), keys.TableRow.Tag()...)
}

func tenantFenceKeyTagOnly(t *testing.T) []byte {
	t.Helper()
	k, err := keyspace.TenantFenceKey(keyspace.ForTenant(1, "t"))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestSnapshotInstallWakesTableTTLAfterPublish(t *testing.T) {
	openPair := func(t *testing.T, clk clock.Clock) (src *Node, pSrc *queryprocessor.Processor, dst *Node) {
		t.Helper()
		h1, _, codes1 := testHalter()
		var err error
		src, err = Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "src", Clock: clk, Stop: h1.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cerr := src.Close(t.Context(), false); cerr != nil {
				t.Errorf("src Close: %v", cerr)
			}
			if len(*codes1) != 0 {
				t.Errorf("src halt codes: %v", *codes1)
			}
		})
		pSrc, err = src.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		h2, _, codes2 := testHalter()
		dst, err = Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "dst", Clock: clk, Stop: h2.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cerr := dst.Close(t.Context(), false); cerr != nil {
				t.Errorf("dst Close: %v", cerr)
			}
			if len(*codes2) != 0 {
				t.Errorf("dst halt codes: %v", *codes2)
			}
		})
		if _, err := dst.Lead(t.Context()); err != nil {
			t.Fatal(err)
		}
		return src, pSrc, dst
	}

	t.Run("global", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			src, pSrc, dst := openPair(t, clk)
			mustRun(t, pSrc, tenant.Key{},
				"CREATE TABLE sh (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SHARED SET ttl = exp",
				"INSERT INTO sh (id, exp) VALUES (1, TIMESTAMP '2026-06-01T12:00:00Z')",
			)
			snap, err := (shardApplier{n: src, sh: src.global}).TakeSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			listCalls, _ := installSpyTableTTL(t, dst)
			before := listCalls.Load()
			if err := (shardApplier{n: dst, sh: dst.global}).InstallSnapshot(snap); err != nil {
				t.Fatal(err)
			}
			dst.o.Executor.RunUntilQuiet()
			if got := listCalls.Load() - before; got != int32(len(dst.dataShards)) {
				t.Fatalf("Global snapshot install woke %d data shards, want %d", got, len(dst.dataShards))
			}
		})
	})

	t.Run("meta", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			src, pSrc, dst := openPair(t, clk)
			if _, err := pSrc.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
				t.Fatal(err)
			}
			if _, err := pSrc.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
				t.Fatal(err)
			}
			metaSnap, err := (shardApplier{n: src, sh: src.meta}).TakeSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			_, chunkCalls := installSpyTableTTL(t, dst)
			dst.endTerm(dst.meta)
			for _, sh := range dst.dataShards {
				dst.endTerm(sh)
			}
			before := chunkCalls.Load()
			if err := (shardApplier{n: dst, sh: dst.meta}).InstallSnapshot(metaSnap); err != nil {
				t.Fatal(err)
			}
			dst.o.Executor.RunUntilQuiet()
			if got := chunkCalls.Load() - before; got != int32(len(dst.dataShards)) {
				t.Fatalf("Meta snapshot install woke %d data shards, want %d", got, len(dst.dataShards))
			}
		})
	})

	t.Run("data_shard", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			src, pSrc, dst := openPair(t, clk)
			if len(src.dataShards) < 2 || src.dataShards[1].id == shardmap.GlobalID {
				t.Fatalf("expected non-Global data shard at index 1, got %v", src.dataShards[1].id)
			}
			mustRun(t, pSrc, tenant.Key{},
				"CREATE TENANT TYPE tk AS STRING",
				"CREATE TABLE ds (tn tk, id INT64, exp TIMESTAMP, PRIMARY KEY (id)) TENANT KEY (tn) SET ttl = exp",
			)
			for i := 0; i < 64 && src.dataShards[1].machine.AppliedLSN() <= dst.dataShards[1].machine.AppliedLSN(); i++ {
				id := fmt.Sprintf("t%d", i)
				tn, err := tenant.Parse(1, id, "test tenant")
				if err != nil {
					t.Fatal(err)
				}
				mustRun(t, pSrc, tn, fmt.Sprintf("INSERT INTO ds (tn, id, exp) VALUES ('%s', 1, TIMESTAMP '2026-06-01T12:00:00Z')", id))
			}
			if src.dataShards[1].machine.AppliedLSN() <= dst.dataShards[1].machine.AppliedLSN() {
				t.Fatalf("could not advance %s LSN past dst", src.dataShards[1].id)
			}
			dataSnap, err := (shardApplier{n: src, sh: src.dataShards[1]}).TakeSnapshot()
			if err != nil {
				t.Fatal(err)
			}
			listCalls, _ := installSpyTableTTL(t, dst)
			before := listCalls.Load()
			if err := (shardApplier{n: dst, sh: dst.dataShards[1]}).InstallSnapshot(dataSnap); err != nil {
				t.Fatal(err)
			}
			dst.o.Executor.RunUntilQuiet()
			if got := listCalls.Load() - before; got != 1 {
				t.Fatalf("%s snapshot install woke %d catalog scans, want 1", dst.dataShards[1].id, got)
			}
		})
	})
}

func TestTermStartWakesTableTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "mem", Clock: clk, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := n.Close(t.Context(), false); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		}()
		if _, err := n.Lead(t.Context()); err != nil {
			t.Fatal(err)
		}
		listCalls, _ := installSpyTableTTL(t, n)
		before := listCalls.Load()
		n.endTerm(n.global)
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = n.watchLeadership(ctx, n.global)
		})
		synctest.Wait()
		n.o.Executor.RunUntilQuiet()
		cancel()
		wg.Wait()
		if got := listCalls.Load() - before; got != 1 {
			t.Fatalf("term start woke global TTL catalog scan %d times, want 1", got)
		}
	})
}

func TestTermTransitionsResetTableTTLBackoff(t *testing.T) {
	setup := func(t *testing.T) (*Node, *clock.Virtual, *atomic.Int64) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		h, _, codes := testHalter()
		ex := backgroundtest.New(t, clk)
		n, err := Open(Options{FS: vfs.NewMem(), Dir: "mem", Clock: clk, Executor: ex, Stop: h.Stop})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatal(err)
		}
		synctest.Wait()
		if err := n.tableTTL.Close(); err != nil {
			t.Fatal(err)
		}
		var failList atomic.Bool
		failList.Store(true)
		var listCalls atomic.Int64
		cfg := tableTTLConfig(n, p)
		cfg.ListShardTTLTables = func(_ context.Context, sid ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
			if sid != shardmap.GlobalID {
				return nil, nil
			}
			listCalls.Add(1)
			if failList.Load() {
				return nil, queryprocessorErrorBusy()
			}
			return nil, nil
		}
		n.tableTTL = newTableTTLShell(n)
		n.tableTTL.Start(cfg)
		// Drive exponential backoff past 10s (100ms, 200ms, ..., 12.8s).
		backgroundtest.RunFor(t, ex, clk, 20*time.Second)
		failList.Store(false)
		before := listCalls.Load()
		n.tableTTL.WakeShard(shardmap.GlobalID, true)
		backgroundtest.RunFor(t, ex, clk, 100*time.Millisecond)
		if got := listCalls.Load(); got != before {
			t.Fatalf("backoff was not armed before term change: calls before=%d after 100ms=%d", before, got)
		}
		return n, clk, &listCalls
	}

	t.Run("endTerm_resets_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, clk, listCalls := setup(t)
			defer func() { _ = n.Close(context.Background(), false) }()
			before := listCalls.Load()
			saved := n.global.state.Load()
			n.endTerm(n.global)
			// Restore state directly so only endTerm's ResetTerm is exercised.
			n.global.state.Store(saved)
			n.tableTTL.WakeShard(shardmap.GlobalID, true)
			backgroundtest.RunFor(t, n.o.Executor, clk, 100*time.Millisecond)
			if listCalls.Load() == before {
				t.Fatalf("endTerm did not call n.tableTTL.ResetTerm: ListShardTTLTables stayed blocked at %d", before)
			}
		})
	})

	t.Run("startTerm_resets_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, clk, listCalls := setup(t)
			defer func() { _ = n.Close(context.Background(), false) }()
			before := listCalls.Load()
			st, _ := n.global.log.LeaderState()
			// Clear state directly so only startTerm's ResetTerm is exercised.
			n.global.state.Store(nil)
			if err := n.startTerm(n.global, st); err != nil {
				t.Fatal(err)
			}
			n.tableTTL.WakeShard(shardmap.GlobalID, true)
			backgroundtest.RunFor(t, n.o.Executor, clk, 100*time.Millisecond)
			if listCalls.Load() == before {
				t.Fatalf("startTerm did not call n.tableTTL.ResetTerm: ListShardTTLTables stayed blocked at %d", before)
			}
		})
	})
}
