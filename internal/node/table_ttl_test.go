package node

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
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
)

func installSpyTableTTL(t *testing.T, n *Node) (listCalls, chunkCalls *atomic.Int32) {
	t.Helper()
	listCalls = &atomic.Int32{}
	chunkCalls = &atomic.Int32{}
	if err := n.tableTTL.Close(); err != nil {
		t.Fatal(err)
	}
	dataIDs := make([]ids.ShardID, len(n.dataShards))
	for i, sh := range n.dataShards {
		dataIDs[i] = sh.id
	}
	r := tablettl.New(n.o.Executor, dataIDs, n.stopOnFailure)
	n.tableTTL = r
	tbl := queryprocessor.TTLTableTarget{TableID: 999, SchemaName: "public", TableName: "spy", HasRowTTL: true}
	r.Start(tablettl.Config{
		Now:                n.o.Clock.Now,
		ShardLeading:       func(shardID ids.ShardID) bool { return true },
		IsBackgroundPaused: func(context.Context) (bool, error) { return false, nil },
		IsDiskFull:         func() bool { return false },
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
			return queryprocessor.TTLChunkCommitted{LeaderNow: n.o.Clock.Now(), ReachedEnd: true}, nil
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

		// Update TTLOrigin (TablePut) on Global wakes all data shards.
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.global, logentry.Entry{
			TTLOrigin: true,
			Mutations: []logentry.Mutation{logentry.TablePut{Key: tableRowKeyTagOnly()}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != wantShards {
			t.Fatalf("update TTLOrigin on Global woke %d shards, want %d", got, wantShards)
		}

		// Update TTLOrigin (TablePut) on a non-Global data shard wakes that shard.
		if len(n.dataShards) < 2 || n.dataShards[1].id == shardmap.GlobalID {
			t.Fatalf("expected non-Global data shard at index 1, got %v", n.dataShards[1].id)
		}
		_, chunkCalls = installSpyTableTTL(t, n)
		baseChunk = chunkCalls.Load()
		wakeTableTTLForApply(n, n.dataShards[1], logentry.Entry{
			TTLOrigin: true,
			Mutations: []logentry.Mutation{logentry.TablePut{Key: tableRowKeyTagOnly()}},
		}, false)
		n.o.Executor.RunUntilQuiet()
		if got := chunkCalls.Load() - baseChunk; got != 1 {
			t.Fatalf("update TTLOrigin on %s woke %d shards, want 1", n.dataShards[1].id, got)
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
				"CREATE TABLE sh (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp)) SHARED",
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
				"CREATE TABLE ds (tn tk, id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp)) TENANT KEY (tn)",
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

func TestTableTTLSharedDataSizeEndToEnd(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	base := clock.Real{}.Now().UTC().Truncate(time.Microsecond)
	mustRun(t, p, tenant.Key{},
		"CREATE TABLE shared_ttl (id INT64, exp TIMESTAMP, body STRING TTL (exp) SET '"+strings.Repeat("g", 2048)+"', PRIMARY KEY (id)) SHARED",
		fmt.Sprintf("INSERT INTO shared_ttl (id, exp, body) VALUES (1, TIMESTAMP '%s', 'a')", base.Add(time.Hour).Format(time.RFC3339Nano)),
	)
	size := n.ref.Root().Bytes
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	clk := clock.NewVirtual(clock.Real{})
	if _, err := clk.Advance(2 * time.Hour); err != nil {
		t.Fatal(err)
	}
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h.Stop, MaxSharedDataBytes: size + 16}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if cerr := n.Close(t.Context(), true); cerr != nil {
			t.Errorf("Close: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	}()
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("Lead: %v", err)
	}
	n.tableTTL.WakeAll()
	n.o.Executor.RunUntilQuiet()

	ms := n.tableTTL.Metrics()
	var gotSkip uint64
	for _, m := range ms {
		if m.TableName == "shared_ttl" {
			gotSkip += m.SkippedRows[metrics.TableTTLSkipSharedDataSize]
		}
	}
	if gotSkip < 1 {
		t.Fatalf("shared_ttl metrics = %+v, want shared_data_size skip >= 1", ms)
	}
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

func tableTTLCounts(n *Node, tbl string) (deleted, full uint64, overdue time.Duration) {
	for _, m := range n.tableTTL.Metrics() {
		if m.TableName == tbl {
			deleted += m.DeletedRows
			full += m.SkippedRows[metrics.TableTTLSkipBufferFull]
			if m.OldestOverdue > overdue {
				overdue = m.OldestOverdue
			}
		}
	}
	return deleted, full, overdue
}

func TestTableTTLBufferFullRecoversAfterQueueACK(t *testing.T) {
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
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		pad := strings.Repeat("p", 700<<10)
		mustRun(t, p, tenant.Key{},
			"CREATE QUEUE jobs (id INT64, pad STRING) WITH (max_size = '1 MiB')",
			"CREATE TABLE a (id INT64, at TIMESTAMP, pad STRING, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO jobs (id, pad) VALUES (id, pad))",
			"EMIT INTO jobs (id, pad) VALUES (99, '"+pad+"')",
			"INSERT INTO a (id, at, pad) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z', '"+pad+"')",
		)
		n.o.Executor.RunUntilQuiet()
		d, f, ov := tableTTLCounts(n, "a")
		if d != 0 || f < 1 || ov == 0 {
			t.Fatalf("queue full: deleted=%d buffer_full=%d overdue=%v, want deleted=0 buffer_full>=1 overdue>0", d, f, ov)
		}
		w, err := n.Delivery().Subscribe(t.Context(), "jobs", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		dl, err := w.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := settleSQL(t, n, "ACK ON jobs $p1", dl.Receipt, tenant.Key{}); err != nil {
			t.Fatal(err)
		}
		w.Close()
		if _, err := clk.Advance(250 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, _, ov = tableTTLCounts(n, "a")
		if d != 1 || ov != 0 {
			t.Fatalf("after Queue ACK retry: deleted=%d overdue=%v, want deleted=1 overdue=0", d, ov)
		}
	})
}

func TestTableTTLDrainsChunkLargerThanEmptyQueue(t *testing.T) {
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
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		resume := pauseBackgroundTasks(n.o.Executor)
		pad := strings.Repeat("p", 400<<10)
		mustRun(t, p, tenant.Key{},
			"CREATE QUEUE jobs (id INT64, pad STRING) WITH (max_size = '1 MiB')",
			"CREATE TABLE a (id INT64, at TIMESTAMP, pad STRING, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO jobs (id, pad) VALUES (id, pad))",
			"INSERT INTO a (id, at, pad) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z', '"+pad+"')",
			"INSERT INTO a (id, at, pad) VALUES (2, TIMESTAMP '1999-01-01T00:00:00Z', '"+pad+"')",
			"INSERT INTO a (id, at, pad) VALUES (3, TIMESTAMP '1999-01-01T00:00:00Z', '"+pad+"')",
		)
		resume()
		n.tableTTL.WakeAll()
		n.o.Executor.RunUntilQuiet()
		d, f, ov := tableTTLCounts(n, "a")
		if d != 2 || f < 1 || ov == 0 {
			t.Fatalf("empty 1 MiB queue with 3x400 KiB rows: deleted=%d buffer_full=%d overdue=%v, want deleted=2 buffer_full>=1 overdue>0", d, f, ov)
		}
		w, err := n.Delivery().Subscribe(t.Context(), "jobs", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		for range 2 {
			dl, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := settleSQL(t, n, "ACK ON jobs $p1", dl.Receipt, tenant.Key{}); err != nil {
				t.Fatal(err)
			}
		}
		w.Close()
		if _, err := clk.Advance(250 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		d, _, ov = tableTTLCounts(n, "a")
		if d != 3 || ov != 0 {
			t.Fatalf("after Queue ACK drained 2 events: deleted=%d overdue=%v, want deleted=3 overdue=0", d, ov)
		}
	})
}

func TestTableTTLTenantQuotaSkipsOnlyFullTenant(t *testing.T) {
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
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		registerTestTenantType(t, n)
		mustRun(t, p, tenant.Key{},
			"CREATE QUEUE qt (tn tk, id INT64, pad STRING) TENANT KEY (tn) WITH (max_size_per_tenant = '1 MiB')",
			"CREATE TABLE tt (tn tk, id INT64, at TIMESTAMP, pad STRING, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO qt (id, pad) VALUES (id, pad)) TENANT KEY (tn)",
		)
		sm := n.router.currentMap()
		t1ID := "t1"
		t1Shard := sm.ShardForTenant(testTenantType, t1ID)
		t2ID := ""
		for i := range 1000 {
			cand := fmt.Sprintf("u%d", i)
			if sm.ShardForTenant(testTenantType, cand) == t1Shard {
				t2ID = cand
				break
			}
		}
		if t2ID == "" {
			t.Fatal("could not find second tenant on the same shard as t1")
		}
		t1, err := tenant.Parse(testTenantType, t1ID, "tenant t1")
		if err != nil {
			t.Fatal(err)
		}
		t2, err := tenant.Parse(testTenantType, t2ID, "tenant t2")
		if err != nil {
			t.Fatal(err)
		}
		resume := pauseBackgroundTasks(n.o.Executor)
		pad := strings.Repeat("q", 700<<10)
		mustRun(t, p, t1,
			"EMIT INTO qt (id, pad) VALUES (99, '"+pad+"')",
			"INSERT INTO tt (id, at, pad) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z', '"+pad+"')",
		)
		mustRun(t, p, t2,
			"INSERT INTO tt (id, at, pad) VALUES (1, TIMESTAMP '1999-01-01T00:00:00Z', 'ok')",
		)
		resume()
		n.tableTTL.WakeAll()
		n.o.Executor.RunUntilQuiet()
		d, f, _ := tableTTLCounts(n, "tt")
		if d != 1 || f < 1 {
			t.Fatalf("tenant quota pass: deleted=%d buffer_full=%d, want deleted=1 (t2) buffer_full>=1 (t1)", d, f)
		}
	})
}
