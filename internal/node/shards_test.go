package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// tkTenant returns the tenant of the tenant ID id of the tenant type
// tk_string in the catalog of p, which it creates when it does not exist.
func tkTenant(t testing.TB, p *queryprocessor.Processor, id string) tenant.Key {
	t.Helper()
	if tn, err := p.ResolveTenant(t.Context(), "tk_string", id, dberr.Sprintf("the tenant of the test")); err == nil {
		return tn
	}
	if _, err := executeTx(p, t.Context(), tenant.Key{}, []queryprocessor.Step{{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"}}, nil, nil); err != nil {
		t.Fatalf("create the tenant type tk_string: %v", err)
	}
	tn, err := p.ResolveTenant(t.Context(), "tk_string", id, dberr.Sprintf("the tenant of the test"))
	if err != nil {
		t.Fatalf("resolve the tenant %q: %v", id, err)
	}
	return tn
}

// distinctShardTenants returns two tenants of the tenant type tk_string of
// the catalog of p on two Data Shards, and the shards.
func distinctShardTenants(t testing.TB, p *queryprocessor.Processor) (tenantA, tenantB tenant.Key, shardA, shardB string) {
	t.Helper()
	sm := shardmap.Default()
	typeID := tkTenant(t, p, "x").TypeID()
	for i := range 200 {
		raw := fmt.Sprintf("tenant-%03d", i)
		cand, err := tenant.Parse(typeID, raw, "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		sid := sm.ShardForTenant(typeID, raw)
		if shardA == "" {
			tenantA, shardA = cand, string(sid)
			continue
		}
		if sid != ids.ShardID(shardA) {
			tenantB, shardB = cand, string(sid)
			return tenantA, tenantB, shardA, shardB
		}
	}
	t.Fatal("failed to find two tenants mapped to distinct data shards")
	return tenant.Key{}, tenant.Key{}, "", ""
}

func scrapeMetricLines(t *testing.T, reg *metrics.Registry) map[string]string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	lines := make(map[string]string)
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, _, ok := strings.Cut(line, " ")
		if ok {
			lines[name] = line
		}
	}
	return lines
}

// Open creates the canonical 10-shard directory layout under <DataDir>/shards/<shard_id>
// alongside the single node-wide WAL directory <DataDir>/wal.
func TestTenShardTopologyAndDiskLayout(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})

	wantIDs := []ids.ShardID{
		"meta", "global",
		"shard_1", "shard_2", "shard_3", "shard_4",
		"shard_5", "shard_6", "shard_7", "shard_8",
	}
	if got := AllShardIDs(); !slices.Equal(got, wantIDs) {
		t.Fatalf("AllShardIDs() = %v, want %v", got, wantIDs)
	}
	if len(n.shards) != 10 || len(n.dataShards) != 9 {
		t.Fatalf("shard counts = (%d total, %d data), want (10, 9)", len(n.shards), len(n.dataShards))
	}
	if _, err := (vfs.OS{}).Stat(filepath.Join(dir, WALDir)); err != nil {
		t.Fatalf("stat wal dir: %v", err)
	}
	for _, id := range wantIDs {
		sdir := ShardDir(dir, id)
		subs := []string{"kv", "streams", "columnar"}
		if id == shardmap.MetaID {
			subs = []string{"kv"}
			for _, sub := range []string{"streams", "columnar"} {
				if _, err := (vfs.OS{}).Stat(filepath.Join(sdir, sub)); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("the catalog shard has the directory %s: err=%v, want none", filepath.Join(sdir, sub), err)
				}
			}
		}
		for _, sub := range subs {
			if info, err := (vfs.OS{}).Stat(filepath.Join(sdir, sub)); err != nil || !info.IsDir() {
				t.Fatalf("expected dir %s: err=%v", filepath.Join(sdir, sub), err)
			}
		}
	}

	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	if lead != n.meta.proc {
		t.Fatalf("Lead returned non-meta processor")
	}

	// The catalog shard has no Stream layer and no Columnar Store, and the
	// metrics, the layers, the digest, and a snapshot of the shard read it.
	if tables, streams := n.meta.machine.Layers(); tables == nil || streams != nil {
		t.Fatalf("the layers of the catalog shard are (%v, %v), want a Table / State layer alone", tables, streams)
	}
	if st := n.meta.machine.ColumnarStats(); st.Parts != 0 || st.DeletedDataParts != 0 {
		t.Fatalf("the Columnar Store of the catalog shard has %+v, want nothing", st)
	}
	if _, err := n.aggregateStorageStats(); err != nil {
		t.Fatalf("the metrics of the storage: %v", err)
	}
	if _, err := n.meta.machine.Digest(); err != nil {
		t.Fatalf("the digest of the catalog shard: %v", err)
	}
	n.meta.applyMu.Lock()
	snap, err := n.meta.machine.TakeSnapshot()
	n.meta.applyMu.Unlock()
	if err != nil {
		t.Fatalf("a snapshot of the catalog shard: %v", err)
	}
	for _, f := range snap.Files() {
		if !strings.HasPrefix(f.Path, "kv/") {
			t.Errorf("the snapshot of the catalog shard has the file %s, want files of kv alone", f.Path)
		}
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("close the snapshot: %v", err)
	}
}

// ShardMap is persisted in meta across restarts, and a corrupted ShardMap
// record in meta fails Lead with diskerr.ErrDataCorrupted.
func TestShardMapPersistsAcrossRestartAndRejectsCorruption(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")

	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("lead: %v", err)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close node: %v", err)
	}

	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("reopen node: %v", err)
	}
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatalf("reopen lead: %v", err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: n2.meta.machine.Views().LeaderTime().Add(time.Second),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: keyspace.ShardMapKey(), Value: []byte("corrupt-shard-map")},
		},
	})
	if err != nil {
		t.Fatalf("encode corrupt shard map entry: %v", err)
	}
	ticket, err := n2.meta.log.Append(t.Context(), data)
	if err != nil {
		t.Fatalf("append corrupt shard map: %v", err)
	}
	if err := n2.meta.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatalf("wait corrupt shard map commit: %v", err)
	}
	if err := n2.Close(t.Context(), true); err != nil {
		t.Fatalf("close before corruption check: %v", err)
	}

	n3, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open corrupted node: %v", err)
	}
	defer func() {
		if err := n3.Close(t.Context(), false); err != nil {
			t.Errorf("close corrupted node: %v", err)
		}
	}()
	_, err = n3.Lead(t.Context())
	if !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("Lead with corrupted ShardMap = %v, want errors.Is(_, ErrDataCorrupted)", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

// Normal DDL commits with one CommitLog fsync without waiting for Data Shards.
func TestDDLCommitsWithSingleCommitLogFsync(t *testing.T) {
	h, _, codes := testHalter()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("new metrics registry: %v", err)
	}
	dir := filepath.Join(t.TempDir(), "data")
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Metrics: reg, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}

	before := scrapeMetricLines(t, reg)["osmia_commitlog_fsync_duration_seconds_count"]
	_, meta1, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE t1 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("CREATE TABLE t1: %v", err)
	}
	after := scrapeMetricLines(t, reg)["osmia_commitlog_fsync_duration_seconds_count"]
	if !meta1.DDL {
		t.Fatalf("expected DDL=true in TxMeta")
	}
	var prevCount, curCount int
	if _, err := fmt.Sscanf(strings.TrimPrefix(before, "osmia_commitlog_fsync_duration_seconds_count "), "%d", &prevCount); err != nil {
		t.Fatalf("parse before fsync count %q: %v", before, err)
	}
	if _, err := fmt.Sscanf(strings.TrimPrefix(after, "osmia_commitlog_fsync_duration_seconds_count "), "%d", &curCount); err != nil {
		t.Fatalf("parse after fsync count %q: %v", after, err)
	}
	if curCount-prevCount != 1 {
		t.Fatalf("DDL waited for %d CommitLog fsyncs, want 1", curCount-prevCount)
	}
}

// Before Meta commits catalog version V_{k+1}, every Data Shard must have
// applied at least V_k.
func TestSchemaLeaseWaitsForAllDataShardsBeforeNextDDL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}

		_, meta1, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE t1 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil)
		if err != nil {
			t.Fatalf("CREATE TABLE t1: %v", err)
		}
		if !meta1.DDL {
			t.Fatalf("expected DDL=true in TxMeta")
		}

		v1 := n.meta.catalogVersion()
		for _, sh := range n.dataShards {
			if got := sh.catalogVersion(); got >= v1 {
				t.Fatalf("data shard %q unexpectedly synced eagerly to %d >= %d right after DDL V_1", sh.id, got, v1)
			}
		}

		// Acquire syncGate on one Data Shard to force deterministic ordering:
		// DDL V_2 must block until syncGate is released so every Data Shard applies V_1.
		blockedShard := n.byID["shard_3"]
		blockedShard.syncGate <- struct{}{}

		calls := testworkers.Start(1, func(int) error {
			_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
				{SQL: "CREATE TABLE t2 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
			}, nil, nil)
			return err
		})
		synctest.Wait()

		if got := n.meta.catalogVersion(); got != v1 {
			<-blockedShard.syncGate
			_ = calls.Wait()
			t.Fatalf("meta advanced to %d while shard_3 was held below %d", got, v1)
		}

		<-blockedShard.syncGate
		if err := calls.Wait(); err != nil {
			t.Fatalf("CREATE TABLE t2: %v", err)
		}
		for _, sh := range n.dataShards {
			if got := sh.catalogVersion(); got < v1 {
				t.Fatalf("after V_2 commit, data shard %q catalog = %d < v1 (%d)", sh.id, got, v1)
			}
		}
	})
}

// Stalling writes on one tenant shard does not block writes on another tenant shard.
func TestDistinctShardsCommitConcurrentlyWithoutBlockingEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE items (id INT64, tn tk_string, v STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE items: %v", err)
		}

		tenantA, tenantB, shardA, shardB := distinctShardTenants(t, lead)

		// Catch up both shards first, then lock Alone on shard A to stall commits on shard A.
		if err := n.router.CatchUpCatalog(t.Context(), 0, ids.ShardID(shardA), ids.ShardID(shardB)); err != nil {
			t.Fatalf("catch up shards: %v", err)
		}
		alone, err := n.byID[ids.ShardID(shardA)].adj.Load().Alone(t.Context())
		if err != nil {
			t.Fatalf("acquire Alone on %s: %v", shardA, err)
		}

		// Start a concurrent write on tenant A (must block on shardA.adj).
		callsA := testworkers.Start(1, func(int) error {
			_, err := executeTx(lead, t.Context(), tenantA, []queryprocessor.Step{
				{SQL: "INSERT INTO items (id, v) VALUES (1, 'a')"},
			}, nil, nil)
			return err
		})
		synctest.Wait()

		// Write on tenant B must commit cleanly while tenant A is blocked on shard A.
		if _, err := executeTx(lead, t.Context(), tenantB, []queryprocessor.Step{
			{SQL: "INSERT INTO items (id, v) VALUES (2, 'b')"},
		}, nil, nil); err != nil {
			alone.End()
			_ = callsA.Wait()
			t.Fatalf("ExecuteTx on tenant B (%s) while %s was stalled: %v", shardB, shardA, err)
		}

		alone.End()
		if err := callsA.Wait(); err != nil {
			t.Fatalf("ExecuteTx on tenant A (%s) after Alone released: %v", shardA, err)
		}
	})
}

// Multi-shard checkpoint flushes dirty shards, advances Checkpointed on every
// ShardLog, reclaims old WAL segments, and resets pending WAL bytes to 0.
func TestMultiShardCheckpointReclaimsWALAndResetsPendingBytes(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	n, err := Open(withExecutor(t, Options{
		FS:               vfs.OS{},
		Dir:              dir,
		Clock:            clock.Real{},
		SegmentSize:      4 << 10,
		CheckpointAmount: 2 << 10,
		Stop:             h.Stop,
	}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE shared_log (id INT64, body STRING, PRIMARY KEY (id))"},
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE items (id INT64, tn tk_string, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	tenantA, tenantB, shardA, shardB := distinctShardTenants(t, lead)
	payload := strings.Repeat("x", 600)
	for i := range 6 {
		idVal := int64(i + 1)
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO shared_log (id, body) VALUES ($p1, $p2)", Params: paramsOf(types.Int64Value(idVal), types.StringValue(payload))},
		}, nil, nil); err != nil {
			t.Fatalf("insert the Global Shard #%d: %v", i, err)
		}
		if _, err := executeTx(lead, t.Context(), tenantA, []queryprocessor.Step{
			{SQL: "INSERT INTO items (id, body) VALUES ($p1, $p2)", Params: paramsOf(types.Int64Value(idVal), types.StringValue(payload))},
		}, nil, nil); err != nil {
			t.Fatalf("insert %s #%d: %v", shardA, i, err)
		}
		if _, err := executeTx(lead, t.Context(), tenantB, []queryprocessor.Step{
			{SQL: "INSERT INTO items (id, body) VALUES ($p1, $p2)", Params: paramsOf(types.Int64Value(idVal), types.StringValue(payload))},
		}, nil, nil); err != nil {
			t.Fatalf("insert %s #%d: %v", shardB, i, err)
		}
	}
	if err := n.checkpoint(); err != nil {
		t.Fatalf("explicit checkpoint: %v", err)
	}
	if got := n.pending(); got != 0 {
		t.Fatalf("PendingBytes after checkpoint = %d, want 0", got)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close node: %v", err)
	}

	// Verify checkpointed LSNs on CommitLog and recovery across reopen.
	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, WALDir), commitlog.Options{SegmentSize: 4 << 10})
	if err != nil {
		t.Fatalf("open CommitLog after close: %v", err)
	}
	for _, sid := range []string{string(shardmap.MetaID), string(shardmap.GlobalID), shardA, shardB} {
		sl, err := cl.Shard(ids.ShardID(sid))
		if err != nil {
			_ = cl.Close()
			t.Fatalf("Shard(%q): %v", sid, err)
		}
		if sl.CommittedLSN() == 0 {
			_ = sl.Close()
			_ = cl.Close()
			t.Fatalf("expected non-zero CommittedLSN on %q", sid)
		}
		if err := sl.Close(); err != nil {
			_ = cl.Close()
			t.Fatalf("close shard log %q: %v", sid, err)
		}
	}
	if got := cl.PendingBytes(); got != 0 {
		_ = cl.Close()
		t.Fatalf("reopened CommitLog PendingBytes = %d, want 0", got)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close CommitLog: %v", err)
	}
	if len(*codes) != 0 {
		t.Errorf("unexpected exit codes: %v", *codes)
	}
}

// Expired idempotency_key records are swept across meta, the Global Shard, and all
// tenant shards within the retention bound.
func TestExpiredIdempotencySweepCleansAllShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatalf("new metrics registry: %v", err)
		}
		vclock := clock.NewVirtual(clock.Real{})
		n, err := Open(withExecutor(t, Options{InMemory: true, Clock: vclock, Metrics: reg, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}
		// The first removal ends here, before the records exist, so the
		// removal after the clock moves is the one at its time.
		n.o.Executor.RunUntilQuiet()

		// Record one keyed DDL (meta), one keyed tenantless write (the Global Shard),
		// and two keyed tenant writes (shardA and shardB) with 1s TTL.
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "CREATE TABLE g (id INT64, PRIMARY KEY (id))"},
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE u (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, &queryprocessor.Idempotency{
			Key:      "k-meta",
			TTL:      time.Second,
			Hash:     sha256.Sum256([]byte("meta")),
			Response: func() ([]byte, error) { return []byte("m"), nil },
		}); err != nil {
			t.Fatalf("keyed DDL: %v", err)
		}
		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "INSERT INTO g (id) VALUES (1)"},
		}, nil, &queryprocessor.Idempotency{
			Key:      "k-global",
			TTL:      time.Second,
			Hash:     sha256.Sum256([]byte("global")),
			Response: func() ([]byte, error) { return []byte("g"), nil },
		}); err != nil {
			t.Fatalf("keyed global write: %v", err)
		}
		tenantA, tenantB, shardA, shardB := distinctShardTenants(t, lead)
		for _, tc := range []struct {
			tn  tenant.Key
			key string
		}{
			{tenantA, "k-ta"},
			{tenantB, "k-tb"},
		} {
			if _, err := executeTx(lead, t.Context(), tc.tn, []queryprocessor.Step{
				{SQL: "INSERT INTO u (id) VALUES (1)"},
			}, nil, &queryprocessor.Idempotency{
				Key:      tc.key,
				TTL:      time.Second,
				Hash:     sha256.Sum256([]byte(tc.key)),
				Response: func() ([]byte, error) { return []byte(tc.key), nil },
			}); err != nil {
				t.Fatalf("keyed write %q: %v", tc.key, err)
			}
		}

		countIdem := func(sh *shardUnit) int {
			view, err := sh.machine.Views().View()
			if err != nil {
				t.Fatalf("view %q: %v", sh.id, err)
			}
			defer func() { _ = view.Close() }()
			count := 0
			if err := view.Scan(keys.IdempotencyKey.Tag(), keys.IdempotencyKey.End(), func(_, _ []byte) error {
				count++
				return nil
			}); err != nil {
				t.Fatalf("scan idempotency on %q: %v", sh.id, err)
			}
			return count
		}
		for _, sid := range []string{string(shardmap.MetaID), string(shardmap.GlobalID), shardA, shardB} {
			if got := countIdem(n.byID[ids.ShardID(sid)]); got != 1 {
				t.Fatalf("initial idempotency count on %q = %d, want 1", sid, got)
			}
		}

		if _, err := vclock.Advance(time.Hour); err != nil {
			t.Fatalf("advance clock: %v", err)
		}
		n.o.Executor.RunUntilQuiet()

		for _, sid := range []string{string(shardmap.MetaID), string(shardmap.GlobalID), shardA, shardB} {
			if got := countIdem(n.byID[ids.ShardID(sid)]); got != 0 {
				t.Fatalf("post-expiry idempotency count on %q = %d, want 0", sid, got)
			}
		}
	})
}

// Shard and catalog metrics report accurate counts, epochs, catalog versions,
// per-shard sync lag, single-pool KV gauges, and cross-shard maxima/sums.
func TestShardMetricsAndAggregationAcrossTenShards(t *testing.T) {
	h, _, codes := testHalter()
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("new metrics registry: %v", err)
	}
	n, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Metrics: reg, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open node: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("close node: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("lead: %v", err)
	}
	// Stop background expired-record sweeps so shared KV pool metrics stay
	// quiescent between scraping /metrics and reading n.pool.Stats(), and
	// let the first passes of the other tasks of the leader end.
	if err := closeTask("idempotency removal", n.removal); err != nil {
		t.Fatal(err)
	}
	n.o.Executor.RunUntilQuiet()

	// Perform a DDL on Meta without hitting any Data Shard yet, so Data Shards
	// show lag = 1 and local catalog version stays behind meta.
	_, ddlMeta, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE m (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("CREATE TABLE m: %v", err)
	}
	if !ddlMeta.DDL || ddlMeta.CatalogVersion == 0 {
		t.Fatalf("unexpected DDL TxMeta: %+v", ddlMeta)
	}
	if got := n.meta.catalogVersion(); got != ddlMeta.CatalogVersion {
		t.Fatalf("meta catalogVersion = %d, want %d from TxMeta", got, ddlMeta.CatalogVersion)
	}

	metaVer := ddlMeta.CatalogVersion
	lines := scrapeMetricLines(t, reg)
	if got := lines[`osmia_shards{role="leader"}`]; got != `osmia_shards{role="leader"} 10` {
		t.Errorf("got %q, want 10 leader shards", got)
	}
	if got := lines[`osmia_shards{role="follower"}`]; got != `osmia_shards{role="follower"} 0` {
		t.Errorf("got %q, want 0 follower shards", got)
	}
	if got := lines[`osmia_shards{role="learner"}`]; got != `osmia_shards{role="learner"} 0` {
		t.Errorf("got %q, want 0 learner shards", got)
	}
	if got := lines["osmia_shard_split_in_progress"]; got != "osmia_shard_split_in_progress 0" {
		t.Errorf("got %q, want 0", got)
	}
	if got, want := lines[`osmia_catalog_version{role="meta"}`], fmt.Sprintf(`osmia_catalog_version{role="meta"} %d`, metaVer); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, id := range AllShardIDs() {
		key := fmt.Sprintf(`osmia_shard_epoch{shard_id="%s"}`, id)
		if got, want := lines[key], fmt.Sprintf(`osmia_shard_epoch{shard_id="%s"} 1`, id); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	for _, sh := range n.dataShards {
		key := fmt.Sprintf(`osmia_catalog_sync_lag_versions{shard_id="%s"}`, sh.id)
		if got, want := lines[key], fmt.Sprintf(`osmia_catalog_sync_lag_versions{shard_id="%s"} 1`, sh.id); got != want {
			t.Errorf("before sync got %q, want %q", got, want)
		}
	}

	// Write on tenantA to catch up shardA cleanly to lag 0 while other shards remain at lag 1.
	tenantA, _, shardA, _ := distinctShardTenants(t, lead)
	if _, err := executeTx(lead, t.Context(), tenantA, []queryprocessor.Step{
		{SQL: "INSERT INTO m (id) VALUES (42)"},
	}, nil, nil); err != nil {
		t.Fatalf("insert m: %v", err)
	}
	lines = scrapeMetricLines(t, reg)
	if got, want := lines[fmt.Sprintf(`osmia_catalog_sync_lag_versions{shard_id="%s"}`, shardA)], fmt.Sprintf(`osmia_catalog_sync_lag_versions{shard_id="%s"} 0`, shardA); got != want {
		t.Errorf("after write on %s got %q, want %q", shardA, got, want)
	}

	// Flush shard data to SSTables and read back so the shared KV pool reports non-zero cache and open files.
	if err := n.checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if _, err := executeTx(lead, t.Context(), tenantA, []queryprocessor.Step{
		{SQL: "SELECT id FROM m WHERE id = 42"},
	}, nil, nil); err != nil {
		t.Fatalf("select m: %v", err)
	}
	// Warm every shard's flushed data files into the shared KV pool before
	// scraping /metrics so post-flush invariant scans in test-only builds do
	// not open a new file or cache a new block between /metrics and Pool.Stats().
	for _, sh := range n.shards {
		tables, _ := sh.machine.Layers()
		if err := tables.Scan(nil, nil, func(_, _ []byte) error { return nil }); err != nil {
			t.Fatalf("scan shard %q tables: %v", sh.id, err)
		}
	}
	lines = scrapeMetricLines(t, reg)

	// Verify single-pool KV metrics match Pool.Stats() directly rather than
	// multiplying across the 10 shard stores.
	poolStats := n.pool.Stats()
	if poolStats.CacheBytes == 0 || poolStats.OpenFiles == 0 {
		t.Fatalf("expected non-zero shared pool stats after checkpoint+read, got cache=%d open_files=%d", poolStats.CacheBytes, poolStats.OpenFiles)
	}
	if got, want := lines["osmia_storage_cache_bytes"], fmt.Sprintf("osmia_storage_cache_bytes %d", poolStats.CacheBytes); got != want {
		t.Errorf("cache_bytes = %q, want %q (single shared pool)", got, want)
	}
	if got, want := lines["osmia_storage_open_files"], fmt.Sprintf("osmia_storage_open_files %d", poolStats.OpenFiles); got != want {
		t.Errorf("open_files = %q, want %q (single shared pool)", got, want)
	}
	if got, want := lines[`osmia_storage_pinned_bytes{kind="memory"}`], fmt.Sprintf(`osmia_storage_pinned_bytes{kind="memory"} %d`, poolStats.PinnedMemoryBytes); got != want {
		t.Errorf("pinned_memory_bytes = %q, want %q (single shared pool)", got, want)
	}

	// Verify max aggregation for tx_history_bytes and snapshot_oldest_age_seconds
	// plus sum aggregation for in-progress counters.
	n.metricsAgg.forShard("shard_1").TxHistorySize(1024)
	n.metricsAgg.forShard("shard_2").TxHistorySize(4096)
	n.metricsAgg.forShard("shard_3").TxHistorySize(512)
	n.metricsAgg.forShard("shard_1").InProgress("batch", 2)
	n.metricsAgg.forShard("shard_2").InProgress("batch", 3)
	lines = scrapeMetricLines(t, reg)
	if got := lines["osmia_tx_history_bytes"]; got != "osmia_tx_history_bytes 4096" {
		t.Errorf("osmia_tx_history_bytes = %q, want max 4096", got)
	}
	if got := lines[`osmia_queries_active{kind="batch"}`]; got != `osmia_queries_active{kind="batch"} 5` {
		t.Errorf("osmia_queries_active = %q, want sum 5", got)
	}

	// Non-catalog entries on Meta do not inflate osmia_catalog_sync_lag_versions.
	lagBefore := n.syncer.LagVersions(n.byID["global"].catalogVersion(), n.meta.catalogVersion())
	snap := n.meta.log.CommittedLSN()
	smKey := keyspace.ShardMapKey()
	ans, err := n.meta.adj.Load().Commit(t.Context(), commitrequest.Request{
		Snapshot:           snap,
		Writes:             []commitrequest.Range{commitrequest.Point(smKey)},
		Mutations:          []logentry.Mutation{logentry.TablePut{Key: bytes.Clone(smKey), Value: mustMarshalDefaultMap(t)}},
		BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
	})
	if err != nil {
		t.Fatalf("commit non-catalog meta entry: %v", err)
	}
	if ans.Kind != commitrequest.Committed {
		t.Fatalf("commit non-catalog meta entry kind = %d, want Committed", ans.Kind)
	}
	n.meta.adj.Load().Release(ans.Ticket)
	if err := n.waitShardApplied(t.Context(), n.meta); err != nil {
		t.Fatalf("wait meta apply: %v", err)
	}
	lagAfterNonCatalog := n.syncer.LagVersions(n.byID["global"].catalogVersion(), n.meta.catalogVersion())
	if lagAfterNonCatalog != lagBefore {
		t.Errorf("LagVersions changed after non-catalog Meta write: got %d, want %d", lagAfterNonCatalog, lagBefore)
	}
	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
		{SQL: "CREATE TABLE m2 (id INT64, tn tk_string, PRIMARY KEY (id)) TENANT KEY (tn)"},
	}, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE m2: %v", err)
	}
	// After DDL #2 finishes, every Data Shard was caught up to V1 by the schema
	// lease, so lag relative to V2 is 1 (not raw Meta LSN delta >= 2).
	if got := n.syncer.LagVersions(n.byID["global"].catalogVersion(), n.meta.catalogVersion()); got != 1 {
		t.Errorf("LagVersions after DDL #2 = %d, want 1", got)
	}
}

func mustMarshalDefaultMap(t *testing.T) []byte {
	t.Helper()
	b, err := shardmap.Marshal(shardmap.Default())
	if err != nil {
		t.Fatalf("marshal default shard map: %v", err)
	}
	return b
}

func TestCatalogSyncerDoesNotCommitDuplicateCatalogVersionAfterCanceledWait(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})

	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatalf("Lead: %v", err)
	}

	if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
		{SQL: "CREATE TABLE items (id INT64, PRIMARY KEY (id))"},
	}, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}

	v1 := n.meta.catalogVersion()
	if v1 == 0 {
		t.Fatal("meta catalogVersion = 0 after DDL, want > 0")
	}

	if err := n.syncer.SyncShardsTo(t.Context(), v1, "global"); err != nil {
		t.Fatalf("first SyncShardsTo: %v", err)
	}

	sh := n.byID["global"]
	// Invoking syncFromDiff, Adjudicator.Commit, or applyDelta for the
	// already-committed version (even with stale or equal req.Catalog) must not
	// append a second CatalogVersion v1 frame to the Global Shard.
	if err := n.syncer.syncFromDiff(t.Context(), sh, v1); err != nil {
		t.Fatalf("syncFromDiff after already synced: %v", err)
	}
	muts := n.syncer.deltas[len(n.syncer.deltas)-1].mutations
	writes := make([]commitrequest.Range, 0, len(muts))
	for _, m := range muts {
		if p, ok := m.(logentry.TablePut); ok {
			writes = append(writes, commitrequest.Point(p.Key))
		}
	}
	ans, err := sh.adj.Load().Commit(t.Context(), commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		Writes:             writes,
		Mutations:          muts,
		BaseCatalogVersion: ids.CatalogVersion(v1),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(v1))}),
	})
	if err != nil {
		t.Fatalf("Adjudicator.Commit duplicate CatalogVersion: %v", err)
	}
	if ans.Kind != commitrequest.BuildAgain {
		t.Fatalf("duplicate CatalogVersion Commit kind = %d, want BuildAgain", ans.Kind)
	}
	if err := n.syncer.applyDelta(t.Context(), sh, v1, muts); err != nil {
		t.Fatalf("applyDelta after already-committed version: %v", err)
	}

	var count int
	if err := diskCommitLog(t, n).ScanFrames(t.Context(), func(frames []commitlog.FrameEntry) error {
		for _, f := range frames {
			if f.ShardID != "global" {
				continue
			}
			e, derr := logentry.DecodeEntry(f.LSN, f.Data)
			if derr != nil {
				return derr
			}
			if e.CatalogVersion == v1 {
				count++
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanFrames: %v", err)
	}
	if count != 1 {
		t.Fatalf("the Global Shard committed CatalogVersion %d %d times, want 1", v1, count)
	}
}

func TestNodeMetricsAggConcurrentUpdatesMatchFinalState(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("new metrics registry: %v", err)
	}
	agg := newNodeMetricsAgg(reg)
	ids := AllShardIDs()
	if err := testworkers.Each(len(ids), func(i int) error {
		sm := agg.forShard(ids[i])
		for iter := range 200 {
			sm.TxHistorySize(int64((iter%5 + 1) * (i + 1) * 100))
			sm.InProgress("QUERY", iter%4+1)
			sm.InProgress("BATCH", iter%3+1)
			sm.IdempotencyRecords(int64(iter%7+1), int64((iter%7+1)*64))
		}
		sm.TxHistorySize(int64((i + 1) * 1000))
		sm.InProgress("QUERY", 0)
		sm.InProgress("BATCH", i)
		sm.IdempotencyRecords(int64(i+1), int64((i+1)*128))
		return nil
	}); err != nil {
		t.Fatalf("concurrent metric updates: %v", err)
	}

	lines := scrapeMetricLines(t, reg)
	if got, want := lines["osmia_tx_history_bytes"], "osmia_tx_history_bytes 10000"; got != want {
		t.Errorf("osmia_tx_history_bytes = %q, want %q", got, want)
	}
	if got, want := lines[`osmia_queries_active{kind="QUERY"}`], `osmia_queries_active{kind="QUERY"} 0`; got != want {
		t.Errorf(`osmia_queries_active{kind="QUERY"} = %q, want %q`, got, want)
	}
	if got, want := lines[`osmia_queries_active{kind="BATCH"}`], `osmia_queries_active{kind="BATCH"} 45`; got != want {
		t.Errorf(`osmia_queries_active{kind="BATCH"} = %q, want %q`, got, want)
	}
	if got, want := lines["osmia_idempotency_records"], "osmia_idempotency_records 55"; got != want {
		t.Errorf("osmia_idempotency_records = %q, want %q", got, want)
	}
	if got, want := lines["osmia_idempotency_record_bytes"], "osmia_idempotency_record_bytes 7040"; got != want {
		t.Errorf("osmia_idempotency_record_bytes = %q, want %q", got, want)
	}
}

// walSyncGateFS wraps a vfs.FS and pauses the next Sync on a CommitLog segment
// file once armed, signaling hit and blocking until release closes.
type walSyncGateFS struct {
	vfstest.HookFS
	mu      sync.Mutex
	armed   bool
	hit     chan struct{}
	release chan struct{}
}

func (f *walSyncGateFS) arm() (hit <-chan struct{}, release func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := make(chan struct{})
	r := make(chan struct{})
	f.armed = true
	f.hit = h
	f.release = r
	var once sync.Once
	return h, func() { once.Do(func() { close(r) }) }
}

func newWALSyncGateFS() *walSyncGateFS {
	f := &walSyncGateFS{}
	f.HookFS = vfstest.HookFS{
		Base: vfs.NewMem(),
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			file, err := base.Create(name)
			return f.wrap(name, file, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			file, err := base.OpenReadWrite(name)
			return f.wrap(name, file, err)
		},
	}
	return f
}

func (f *walSyncGateFS) wrap(name string, file vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	if !strings.HasSuffix(name, ".wal") && !strings.HasSuffix(name, ".wal.tmp") {
		return file, nil
	}
	return &vfstest.HookFile{Base: file, OnSync: f.sync}, nil
}

func (f *walSyncGateFS) sync(base vfs.File) error {
	f.mu.Lock()
	var hit, release chan struct{}
	if f.armed {
		f.armed = false
		hit = f.hit
		release = f.release
	}
	f.mu.Unlock()
	if hit != nil {
		close(hit)
		<-release
	}
	return base.Sync()
}

// assertCatalogSyncOrder scans CommitLog frames and checks that before Meta
// commits catalog version V_{k+1}, every Data Shard already committed >= V_k.
// diskCommitLog returns the CommitLog of n, which the test opened on a disk.
func diskCommitLog(t *testing.T, n *Node) *commitlog.CommitLog {
	t.Helper()
	cl, ok := n.cluster.(*commitlog.CommitLog)
	if !ok {
		t.Fatalf("the journals of the node are %T, want a CommitLog on a disk", n.cluster)
	}
	return cl
}

func assertCatalogSyncOrder(t *testing.T, cl *commitlog.CommitLog) []logentry.LSN {
	t.Helper()
	var metaVersions []logentry.LSN
	var metaVer logentry.LSN
	dataVer := make(map[string]logentry.LSN)
	var dataShardIDs []string
	for _, id := range AllShardIDs() {
		if id != shardmap.MetaID {
			dataShardIDs = append(dataShardIDs, string(id))
		}
	}
	if err := cl.ScanFrames(t.Context(), func(frames []commitlog.FrameEntry) error {
		for _, fe := range frames {
			e, err := logentry.DecodeEntry(fe.LSN, fe.Data)
			if err != nil {
				return err
			}
			if ids.ShardID(fe.ShardID) == shardmap.MetaID {
				if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
					if metaVer > 0 {
						for _, sid := range dataShardIDs {
							if got := dataVer[sid]; got < metaVer {
								t.Errorf("meta committed catalog version %d while data shard %q had committed only %d", fe.LSN, sid, got)
							}
						}
					}
					metaVer = fe.LSN
					metaVersions = append(metaVersions, fe.LSN)
				}
				continue
			}
			if e.CatalogVersion > 0 {
				if prev := dataVer[string(fe.ShardID)]; e.CatalogVersion <= prev {
					t.Errorf("data shard %q committed non-increasing catalog version %d after %d", fe.ShardID, e.CatalogVersion, prev)
				}
				if e.CatalogVersion > metaVer {
					t.Errorf("data shard %q committed catalog version %d ahead of meta catalog version %d", fe.ShardID, e.CatalogVersion, metaVer)
				}
				dataVer[string(fe.ShardID)] = e.CatalogVersion
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanFrames: %v", err)
	}
	return metaVersions
}

// When a DDL caller cancels after Journal.Append before CommittedLSN advances,
// ddlGate is released while the catalog entry is still in flight in the WAL.
// The next catalog change (whether via Alone or Commit) must still wait for
// that appended entry to commit, apply to Meta, and sync to every Data Shard
// before committing its own catalog change.
func TestSchemaLeaseWaitsForUncommittedDDLAfterCallerCancels(t *testing.T) {
	for _, mode := range []string{"alone", "commit", "stop_waiting"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gateFS := newWALSyncGateFS()
				h, _, codes := testHalter()
				n, err := Open(withExecutor(t, Options{FS: gateFS, Dir: "/data", Clock: clock.Real{}, Stop: h.Stop}))
				if err != nil {
					t.Fatalf("open node: %v", err)
				}
				t.Cleanup(func() {
					if err := n.Close(context.Background(), true); err != nil {
						t.Errorf("close node: %v", err)
					}
					if len(*codes) != 0 {
						t.Errorf("unexpected exit codes: %v", *codes)
					}
				})
				lead, err := n.Lead(t.Context())
				if err != nil {
					t.Fatalf("lead: %v", err)
				}

				if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
					{SQL: "CREATE TABLE d0 (id INT64, PRIMARY KEY (id))"},
				}, nil, nil); err != nil {
					t.Fatalf("CREATE TABLE d0: %v", err)
				}
				v1 := n.meta.catalogVersion()
				if err := n.syncer.SyncAllTo(t.Context(), v1); err != nil {
					t.Fatalf("SyncAllTo(%d): %v", v1, err)
				}

				// Pause the WAL sync of DDL #1 so it appends to Meta's Journal
				// without advancing CommittedLSN.
				hit, release := gateFS.arm()
				defer release()

				ctx1, cancel1 := context.WithCancel(t.Context())
				defer cancel1()
				w1 := testworkers.Start(1, func(int) error {
					_, err := executeTx(lead, ctx1, tenant.Key{}, []queryprocessor.Step{
						{SQL: "CREATE TABLE d1 (id INT64, PRIMARY KEY (id))"},
					}, nil, nil)
					return err
				})
				<-hit

				if got := n.meta.log.CommittedLSN(); got != v1 {
					t.Fatalf("CommittedLSN = %d while WAL sync is paused, want %d", got, v1)
				}

				// Cancel DDL #1 during await: it returns context.Canceled and
				// releases ddlGate while its appended catalog entry is still
				// uncommitted in the CommitLog.
				cancel1()
				if err := w1.Wait(); !errors.Is(err, context.Canceled) {
					t.Fatalf("DDL #1 error = %v, want context.Canceled", err)
				}
				if got := n.meta.log.CommittedLSN(); got != v1 {
					t.Fatalf("CommittedLSN = %d after DDL #1 canceled, want %d", got, v1)
				}

				// Immediately issue DDL #2 via Alone or Commit while DDL #1 is
				// still uncommitted.
				var aloneEntered atomic.Bool
				var ddl2LSN atomic.Uint64
				w2 := testworkers.Start(1, func(int) error {
					catKey := append(bytes.Clone(keys.Name.Tag()), []byte("\x00public\x00probe_ddl2")...)
					muts := []logentry.Mutation{logentry.TablePut{Key: catKey, Value: []byte("v")}}
					writes := []commitrequest.Range{commitrequest.Point(catKey)}
					if mode == "alone" || mode == "stop_waiting" {
						alone, err := n.metaAdj.Alone(t.Context())
						if err != nil {
							return err
						}
						defer alone.End()
						aloneEntered.Store(true)
						<-n.meta.machine.Views().Wait(alone.LSN())
						ans, err := alone.Commit(t.Context(), commitrequest.Request{
							Snapshot:           alone.LSN(),
							Writes:             writes,
							Mutations:          muts,
							BaseCatalogVersion: ids.CatalogVersion(n.meta.catalogVersion()),
							CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
						})
						if err != nil {
							return err
						}
						if ans.Kind != commitrequest.Committed {
							return fmt.Errorf("alone commit kind = %d: %w", ans.Kind, ans.Err)
						}
						ddl2LSN.Store(uint64(ans.LSN))
						n.metaAdj.Release(ans.Ticket)
						<-n.meta.machine.Views().Wait(ans.LSN)
						return nil
					}
					ans, err := n.metaAdj.Commit(t.Context(), commitrequest.Request{
						Snapshot:           v1 + 1,
						Writes:             writes,
						Mutations:          muts,
						BaseCatalogVersion: ids.CatalogVersion(v1 + 1),
						CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
					})
					if err != nil {
						return err
					}
					if ans.Kind != commitrequest.Committed {
						return fmt.Errorf("commit kind = %d: %w", ans.Kind, ans.Err)
					}
					ddl2LSN.Store(uint64(ans.LSN))
					n.metaAdj.Release(ans.Ticket)
					<-n.meta.machine.Views().Wait(ans.LSN)
					return nil
				})

				synctest.Wait()
				if (mode == "alone" || mode == "stop_waiting") && aloneEntered.Load() {
					release()
					_ = w2.Wait()
					t.Fatal("metaAdjudicator.Alone acquired before uncommitted DDL #1 committed, applied, and synced")
				}

				if mode == "stop_waiting" {
					n.metaAdj.StopWaiting()
					err := w2.Wait()
					if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
						release()
						t.Fatalf("DDL #2 after StopWaiting = %v, want LEADER_UNAVAILABLE", err)
					}
					release()
					return
				}

				release()
				if err := w2.Wait(); err != nil {
					t.Fatalf("DDL #2 (%s): %v", mode, err)
				}

				v3 := logentry.LSN(ddl2LSN.Load())
				if v3 <= v1+1 {
					t.Fatalf("DDL #2 committed at LSN %d, want > %d (after DDL #1 at %d)", v3, v1+1, v1+1)
				}
				metaVersions := assertCatalogSyncOrder(t, diskCommitLog(t, n))
				if !slices.Contains(metaVersions, v1+1) || !slices.Contains(metaVersions, v3) {
					t.Fatalf("meta catalog versions = %v, want both %d and %d", metaVersions, v1+1, v3)
				}
			})
		})
	}
}

// When a Data Shard catalog sync caller cancels after Journal.Append before
// CommittedLSN advances, a subsequent sync caller for the same shard must wait
// cleanly for the in-flight sync entry to commit and apply rather than spinning
// or committing a duplicate catalog version.
func TestCatalogSyncerWaitsForUncommittedDataShardSyncAfterCallerCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gateFS := newWALSyncGateFS()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: gateFS, Dir: "/data", Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open node: %v", err)
		}
		t.Cleanup(func() {
			if err := n.Close(context.Background(), true); err != nil {
				t.Errorf("close node: %v", err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes: %v", *codes)
			}
		})
		lead, err := n.Lead(t.Context())
		if err != nil {
			t.Fatalf("lead: %v", err)
		}

		if _, err := executeTx(lead, t.Context(), tenant.Key{}, []queryprocessor.Step{
			{SQL: "CREATE TABLE d0 (id INT64, PRIMARY KEY (id))"},
		}, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE d0: %v", err)
		}
		v1 := n.meta.catalogVersion()

		hit, release := gateFS.arm()
		defer release()

		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		w1 := testworkers.Start(1, func(int) error {
			return n.syncer.SyncShardsTo(ctx1, v1, "global")
		})
		<-hit

		cancel1()
		if err := w1.Wait(); !errors.Is(err, context.Canceled) {
			t.Fatalf("first SyncShardsTo error = %v, want context.Canceled", err)
		}

		w2 := testworkers.Start(1, func(int) error {
			return n.syncer.SyncShardsTo(t.Context(), v1, "global")
		})
		synctest.Wait()

		release()
		if err := w2.Wait(); err != nil {
			t.Fatalf("second SyncShardsTo: %v", err)
		}

		var count int
		if err := diskCommitLog(t, n).ScanFrames(t.Context(), func(frames []commitlog.FrameEntry) error {
			for _, f := range frames {
				if f.ShardID != "global" {
					continue
				}
				e, derr := logentry.DecodeEntry(f.LSN, f.Data)
				if derr != nil {
					return derr
				}
				if e.CatalogVersion == v1 {
					count++
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ScanFrames: %v", err)
		}
		if count != 1 {
			t.Fatalf("the Global Shard committed CatalogVersion %d %d times, want 1", v1, count)
		}
	})
}
