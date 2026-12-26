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
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/tablettl"
	"github.com/osmiadb/osmia/internal/queryprocessor"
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
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		h1, _, codes1 := testHalter()
		src, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "src", Clock: clk, Stop: h1.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := src.Close(t.Context(), false); cerr != nil {
				t.Errorf("src Close: %v", cerr)
			}
			if len(*codes1) != 0 {
				t.Errorf("src halt codes: %v", *codes1)
			}
		}()
		pSrc, err := src.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		mustRun(t, pSrc, tenant.Key{},
			"CREATE TABLE sh (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp)) SHARED",
			"INSERT INTO sh (id, exp) VALUES (1, TIMESTAMP '2026-06-01T12:00:00Z')",
		)
		snap, err := (shardApplier{n: src, sh: src.global}).TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}

		h2, _, codes2 := testHalter()
		dst, err := Open(withExecutor(t, Options{FS: vfs.NewMem(), Dir: "dst", Clock: clk, Stop: h2.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := dst.Close(t.Context(), false); cerr != nil {
				t.Errorf("dst Close: %v", cerr)
			}
			if len(*codes2) != 0 {
				t.Errorf("dst halt codes: %v", *codes2)
			}
		}()
		if _, err := dst.Lead(t.Context()); err != nil {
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
