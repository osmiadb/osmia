package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func conformanceDistinctTenants(t *testing.T, want int) []string {
	t.Helper()
	sm := shardmap.Default()
	seen := make(map[string]bool, want)
	out := make([]string, 0, want)
	for i := range 500 {
		cand := fmt.Sprintf("conf-tenant-%03d", i)
		sid := sm.ShardForTenant(cand)
		if seen[sid] {
			continue
		}
		seen[sid] = true
		out = append(out, cand)
		if len(out) == want {
			return out
		}
	}
	t.Fatalf("could not find %d tenants mapped to distinct data shards", want)
	return nil
}

// TestImmediateDDLToInsertVisibilityAcrossShards verifies that a Data Shard
// request immediately following a DDL sees the committed schema cleanly on both
// shared tables and tenanted tables across distinct Data Shards.
func TestImmediateDDLToInsertVisibilityAcrossShards(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 2)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep("CREATE TABLE sh_plans (id INT64, name STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE sh_items (tn STRING, id INT64, val INT64, TENANT KEY (tn), PRIMARY KEY (id))"),
			)

			// Immediately insert into shard_0 (shared table) and two distinct
			// tenant Data Shards without any intermediate wait.
			if got := cl.executeTx(t, sqlBatch("INSERT INTO sh_plans (id, name) VALUES (1, 'starter')")); got.code != 0 {
				t.Fatalf("INSERT INTO sh_plans = %v", got)
			}
			for i, tn := range tenants {
				req := inTenant(tn, sqlStep("INSERT INTO sh_items (id, val) VALUES (?, ?)", int64Value(int64(i+1)), int64Value(int64((i+1)*10))))
				if got := cl.executeTx(t, req); got.code != 0 {
					t.Fatalf("INSERT INTO sh_items for %q = %v", tn, got)
				}
			}

			// Verify immediate visibility via both Query and transaction read.
			if got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, name FROM sh_plans"}); got.code != 0 || len(rows.GetRows()) != 1 {
				t.Fatalf("Query sh_plans = %v rows=%d, want 1", got, len(rows.GetRows()))
			}
			for i, tn := range tenants {
				got, rows := cl.query(t, &osmiav1.QueryRequest{
					Tenant: tn,
					Sql:    "SELECT id, val FROM sh_items",
				})
				if got.code != 0 || len(rows.GetRows()) != 1 {
					t.Fatalf("Query sh_items for %q = %v rows=%d, want 1 (i=%d)", tn, got, len(rows.GetRows()), i)
				}
			}
		},
	})
}

// TestMinCatalogVersionCatchUpAcrossShards verifies that x-osmia-min-catalog-version
// triggers catalog catch-up on Data Shards for ExecuteTx and Query, and rejects
// versions higher than Meta's committed catalog version with INVALID_VALUE.
func TestMinCatalogVersionCatchUpAcrossShards(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 2)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("request header checks use ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			got, _, hdrs := cl.execTxWithHeaders(t, sqlBatch(
				"CREATE TABLE sh_mv_items (tn STRING, id INT64, v STRING, TENANT KEY (tn), PRIMARY KEY (id))",
			))
			if got.code != 0 {
				t.Fatalf("DDL = %v", got)
			}
			v1 := parseCatalogVersionHeader(t, "CREATE TABLE sh_mv_items", hdrs)
			vStr := strconv.FormatUint(v1, 10)

			got, _, _ = cl.execTxWithHeaders(t, inTenant(tenants[0],
				sqlStep("INSERT INTO sh_mv_items (id, v) VALUES (1, 'first')"),
			), vStr)
			if got.code != 0 {
				t.Fatalf("ExecuteTx with %s=%s: %v", minCatalogVersionHeader, vStr, got)
			}

			got, res := cl.queryWithHeaders(t, &osmiav1.QueryRequest{
				Tenant: tenants[1],
				Sql:    "SELECT id, v FROM sh_mv_items",
			}, vStr)
			if got.code != 0 || len(res.GetRows()) != 0 {
				t.Fatalf("Query on second shard with %s=%s = %v rows=%d, want 0", minCatalogVersionHeader, vStr, got, len(res.GetRows()))
			}

			tooHigh := strconv.FormatUint(v1+100, 10)
			got, _ = cl.queryWithHeaders(t, &osmiav1.QueryRequest{
				Tenant: tenants[0],
				Sql:    "SELECT id FROM sh_mv_items",
			}, tooHigh)
			wantError(t, "Query with too-high min catalog version", got, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
		},
	})
}

// TestDistinctTenantShardsCommitConcurrentlyWhileSiblingShardIsHeld verifies
// via deterministic batch_hold synchronization that stalling one tenant shard's
// commit path does not block commits on another tenant shard.
func TestDistinctTenantShardsCommitConcurrentlyWhileSiblingShardIsHeld(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 2)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE sh_conc (tn STRING, id INT64, val INT64, TENANT KEY (tn), PRIMARY KEY (id))"))

			// Warm up both tenant shards before enabling batch_hold so only
			// tenant[0]'s write stalls at the hold point.
			for _, tn := range tenants {
				if got := cl.executeTx(t, inTenant(tn, sqlStep("INSERT INTO sh_conc (id, val) VALUES (0, 0)"))); got.code != 0 {
					t.Fatalf("warmup insert %q = %v", tn, got)
				}
			}

			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":true}`)
			heldClient := newClient(t, s, entryGRPC)
			var heldRes *osmiav1.ExecuteTxResponse
			var heldErr error
			calls := testworkers.Start(1, func(int) error {
				heldRes, heldErr = heldClient.db.ExecuteTx(t.Context(), inTenant(tenants[0],
					sqlStep("INSERT INTO sh_conc (id, val) VALUES (1, 10)"),
				))
				return nil
			})
			control(`{"op":"stalled","kind":"disk","name":"` + faultBatchHold + `"}`)

			// While tenant[0] is held before commit, tenant[1] on another shard
			// must commit cleanly in the active send mode without waiting.
			if got := cl.executeTx(t, inTenant(tenants[1], sqlStep("INSERT INTO sh_conc (id, val) VALUES (2, 20)"))); got.code != 0 {
				control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":false}`)
				_ = calls.Wait()
				t.Fatalf("write to sibling shard (%q) while %q was held = %v", tenants[1], tenants[0], got)
			}

			control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":false}`)
			if err := calls.Wait(); err != nil {
				t.Fatalf("wait held batch: %v", err)
			}
			if got := outcomeOf(t, "ExecuteTx", heldRes, heldErr); got.code != 0 {
				t.Fatalf("held batch = %v, want success", got)
			}

			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT COUNT(*) FROM sh_conc"})
			if got.code != 0 || len(rows.GetRows()) != 1 || rows.GetRows()[0].GetValues()[0].GetInt64Value() != 4 {
				t.Fatalf("total rows after release = %v rows=%v, want 4", got, rows.GetRows())
			}
		},
	})
}

// TestMultiShardCrossTenantQueries exercises CROSS TENANT queries reading a
// shared table (shard_0) and TENANT KEY tables populated across multiple Data
// Shards, including joins, aggregates, ORDER BY / LIMIT, and system.table_tenants.
func TestMultiShardCrossTenantQueries(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 3)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE ct_tiers (id INT64, name STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE ct_usage (tn STRING, id INT64, tier_id INT64, units INT64, TENANT KEY (tn), PRIMARY KEY (id))"),
			)

			if got := cl.executeTx(t, sqlBatch(
				"INSERT INTO ct_tiers (id, name) VALUES (1, 'pro'), (2, 'team')",
			)); got.code != 0 {
				t.Fatalf("insert ct_tiers = %v", got)
			}
			for i, tn := range tenants {
				tierID := int64((i % 2) + 1)
				units := int64((i + 1) * 100)
				if got := cl.executeTx(t, inTenant(tn,
					sqlStep("INSERT INTO ct_usage (id, tier_id, units) VALUES (?, ?, ?)",
						int64Value(int64(i+1)), int64Value(tierID), int64Value(units)),
				)); got.code != 0 {
					t.Fatalf("insert ct_usage for %q = %v", tn, got)
				}
			}

			// 1. Multi-shard scan + ORDER BY + LIMIT.
			c.checkQuery(t, cl, "SELECT id, units FROM ct_usage ORDER BY units DESC LIMIT 2",
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "units", Type: "INT64"}},
				[]*osmiav1.Row{
					{Values: []*osmiav1.Value{int64Value(3), int64Value(300)}},
					{Values: []*osmiav1.Value{int64Value(2), int64Value(200)}},
				}, true)

			// 2. Cross-shard subquery correlating TENANT KEY table across shards with shared table (shard_0).
			c.checkQuery(t, cl, "SELECT t.name, (SELECT SUM(u.units) FROM ct_usage AS u WHERE u.tier_id = t.id) AS total FROM ct_tiers AS t ORDER BY t.name",
				[]*osmiav1.Column{{Name: "name", Type: "STRING"}, {Name: "total", Type: "Nullable(INT64)"}},
				[]*osmiav1.Row{
					{Values: []*osmiav1.Value{stringValue("pro"), int64Value(400)}},
					{Values: []*osmiav1.Value{stringValue("team"), int64Value(200)}},
				}, true)

			// 3. system.table_tenants reports all 3 distinct tenants across shards.
			got, res := cl.query(t, &osmiav1.QueryRequest{
				Sql: "SELECT tenant FROM system.table_tenants WHERE table_name = 'ct_usage' ORDER BY tenant",
			})
			if got.code != 0 || len(res.GetRows()) != len(tenants) {
				t.Fatalf("system.table_tenants = %v rows=%v, want %d tenants", got, res.GetRows(), len(tenants))
			}
			var gotTenants []string
			for _, row := range res.GetRows() {
				gotTenants = append(gotTenants, row.GetValues()[0].GetStringValue())
			}
			wantTenants := slices.Clone(tenants)
			slices.Sort(wantTenants)
			if !slices.Equal(gotTenants, wantTenants) {
				t.Errorf("system.table_tenants = %v, want %v", gotTenants, wantTenants)
			}
		},
	})
}

func (c combination) checkQuery(t *testing.T, cl *client, sql string, cols []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	cl.checkQueryIn(t, "", sql, cols, want, ordered)
}

// TestMultiShardCheckpointAndDiskRecovery writes across meta (DDL), shard_0
// (shared table), and multiple tenant shards, verifies checkpoint triggers
// reclaim WAL segments, and confirms recovery on disk restart.
func TestMultiShardCheckpointAndDiskRecovery(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 2)
	runScenario(t, scenario{
		entryPoints:         entryPoints,
		configurations:      []configuration{configSingleNode},
		configurationReason: "WAL segment reclamation and disk restart recovery require --data-dir",
		sends:               eachSendMode,
		run: func(t *testing.T, c combination) {
			s, checkpoints := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE rec_global (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE rec_items (tn STRING, id INT64, body STRING, TENANT KEY (tn), PRIMARY KEY (id))"),
			)
			before := walSegments(t, s.dataDir)
			payload := strings.Repeat("r", 900)
			for i := range 6 {
				if got := cl.executeTx(t, inTenant("", sqlStep("INSERT INTO rec_global (id, body) VALUES (?, ?)", int64Value(int64(i)), stringValue(payload)))); got.code != 0 {
					t.Fatalf("insert rec_global #%d = %v", i, got)
				}
				for _, tn := range tenants {
					if got := cl.executeTx(t, inTenant(tn, sqlStep("INSERT INTO rec_items (id, body) VALUES (?, ?)", int64Value(int64(i)), stringValue(payload)))); got.code != 0 {
						t.Fatalf("insert rec_items %q #%d = %v", tn, i, got)
					}
				}
			}
			if n := checkpoints(); n < 1 {
				t.Fatalf("checkpoints = %v, want >= 1", n)
			}
			if code := s.stop(t); code != 0 {
				t.Fatalf("stop exited with %d, want 0", code)
			}
			after := walSegments(t, s.dataDir)
			if len(after) == 0 || after[0] <= before[0] {
				t.Errorf("WAL segments = %v after stop (before %v), want old segments reclaimed", after, before)
			}

			restarted := startDiskServer(t, []string{"--data-dir", s.dataDir}, nil)
			rcl := newClient(t, restarted, c.entryPoint)
			if got := gauge(t, restarted, "osmia_checkpoint_pending_wal_bytes"); got != 0 {
				t.Errorf("pending WAL bytes on restart after clean checkpoint stop = %v, want 0", got)
			}
			got, rows := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT COUNT(*) FROM rec_global"})
			if got.code != 0 || rows.GetRows()[0].GetValues()[0].GetInt64Value() != 6 {
				t.Fatalf("rec_global count after restart = %v %v, want 6", got, rows.GetRows())
			}
			for _, tn := range tenants {
				got, rows := rcl.query(t, &osmiav1.QueryRequest{Tenant: tn, Sql: "SELECT COUNT(*) FROM rec_items"})
				if got.code != 0 || rows.GetRows()[0].GetValues()[0].GetInt64Value() != 6 {
					t.Fatalf("rec_items count for %q after restart = %v %v, want 6", tn, got, rows.GetRows())
				}
			}
		},
	})
}

// TestShardAndCommitLogMetricsAreExported verifies that /metrics exposes
// osmia_shards, osmia_shard_epoch, osmia_shard_split_in_progress,
// osmia_catalog_version, osmia_catalog_sync_lag_versions,
// osmia_commitlog_fsync_duration_seconds, and osmia_commitlog_group_size.
func TestShardAndCommitLogMetricsAreExported(t *testing.T) {
	parallel(t)
	tenants := conformanceDistinctTenants(t, 2)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("metrics scrape test"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE met_items (tn STRING, id INT64, TENANT KEY (tn), PRIMARY KEY (id))"),
			)
			for _, tn := range tenants {
				if got := cl.executeTx(t, inTenant(tn, sqlStep("INSERT INTO met_items (id) VALUES (1)"))); got.code != 0 {
					t.Fatalf("insert for %q = %v", tn, got)
				}
			}

			families := endpointsScrape(t, s)
			seriesVal := func(name string, wantLabels map[string]string) float64 {
				for _, m := range families[name].GetMetric() {
					lbls := endpointsLabels(m)
					match := true
					for k, v := range wantLabels {
						if lbls[k] != v {
							match = false
							break
						}
					}
					if match {
						if g := m.GetGauge(); g != nil {
							return g.GetValue()
						}
					}
				}
				t.Fatalf("missing metric %s with labels %v", name, wantLabels)
				return 0
			}

			if got := seriesVal("osmia_shards", map[string]string{"role": "leader"}); got != 10 {
				t.Errorf("osmia_shards{role=leader} = %v, want 10", got)
			}
			if got := seriesVal("osmia_shards", map[string]string{"role": "follower"}); got != 0 {
				t.Errorf("osmia_shards{role=follower} = %v, want 0", got)
			}
			if got := seriesVal("osmia_shards", map[string]string{"role": "learner"}); got != 0 {
				t.Errorf("osmia_shards{role=learner} = %v, want 0", got)
			}
			if got := seriesVal("osmia_shard_split_in_progress", nil); got != 0 {
				t.Errorf("osmia_shard_split_in_progress = %v, want 0", got)
			}
			for _, id := range node.AllShardIDs() {
				if got := seriesVal("osmia_shard_epoch", map[string]string{"shard_id": id}); got != 1 {
					t.Errorf("osmia_shard_epoch{shard_id=%s} = %v, want 1", id, got)
				}
			}
			metaVer := seriesVal("osmia_catalog_version", map[string]string{"role": "meta"})
			localVer := seriesVal("osmia_catalog_version", map[string]string{"role": "local"})
			if metaVer <= 0 || localVer > metaVer {
				t.Errorf("catalog versions meta=%v local=%v, want meta>0 and local<=meta", metaVer, localVer)
			}
			sm := shardmap.Default()
			touched := map[string]bool{
				sm.ShardForTenant(tenants[0]): true,
				sm.ShardForTenant(tenants[1]): true,
			}
			for _, id := range node.AllShardIDs() {
				if id == shardmap.MetaID {
					continue
				}
				lag := seriesVal("osmia_catalog_sync_lag_versions", map[string]string{"shard_id": id})
				if touched[id] && lag != 0 {
					t.Errorf("touched shard %s lag = %v, want 0", id, lag)
				}
			}

			if c.configuration == configSingleNode {
				for _, histName := range []string{"osmia_commitlog_fsync_duration_seconds", "osmia_commitlog_group_size"} {
					ms := families[histName].GetMetric()
					if len(ms) != 1 || ms[0].GetHistogram() == nil || ms[0].GetHistogram().GetSampleCount() == 0 {
						t.Errorf("expected non-empty histogram for %s, got %v", histName, ms)
					}
				}
			}
		},
	})
}
