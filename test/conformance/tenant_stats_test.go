package conformance

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func sumTenantStatsRow(rows []map[string]*osmiav1.Value, match func(map[string]*osmiav1.Value) bool) (map[string]uint64, int) {
	out := map[string]uint64{}
	n := 0
	for _, r := range rows {
		if !match(r) {
			continue
		}
		n++
		for _, col := range []string{
			"query_count", "tx_commit_count", "tx_abort_count", "tx_conflict_count",
			"execution_time_us", "scan_bytes", "write_bytes",
			"emitted_event_count", "delivered_event_count", "settled_event_count",
		} {
			out[col] += r[col].GetUint64Value()
		}
	}
	return out, n
}

func TestTenantStatsAuthModesAndAll14Columns(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema", execCatalogErr(t, e.admin,
		"CREATE SCHEMA ts",
		"CREATE TENANT TYPE ts.org_id AS STRING",
		"CREATE TABLE ts.items (org ts.org_id, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (org)",
		"CREATE STREAM ts.ev (org ts.org_id, kind STRING) TENANT KEY (org)",
		"CREATE CONSUMER ts.ev_c ON ts.ev SET max_deliver = 3, ack_wait = 1s, retry_delay_min = 1ms, retry_delay_max = 1ms",
		"CREATE QUEUE ts.jobs (org ts.org_id, kind STRING) TENANT KEY (org) SET max_deliver = 3, ack_wait = 1s",
		"CREATE STREAM ts.global_ev (kind STRING)",
		"CREATE QUEUE ts.g_q (kind STRING) SET max_deliver = 2",
	))

	key, jwk := makeSigningJWK("ts-kid")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk))
	assertOK(t, "create tenant-bound issuer", execCatalogErr(t, e.admin,
		fmt.Sprintf("CREATE TOKEN ISSUER ts_iss FOR 'https://ts.example.invalid' SET jwks_url = '%s', audience = 'osmia', roles = ARRAY['admin'], tenant_type = 'ts.org_id', tenant_claim = 'tenant_id'", jwksSrv.URL())))
	boundJWT := mustSignJWT(t, key, "ES256", "ts-kid", map[string]any{
		"iss":       "https://ts.example.invalid",
		"aud":       "osmia",
		"sub":       "tenant-admin",
		"tenant_id": "org-1",
		"exp":       (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
	})
	boundAdmin := newBearerClient(t, e.s, boundJWT)

	readAll := e.newRoleClient(t, "ts_ra", "GRANT read_all TO %s")
	monitor := e.newRoleClient(t, "ts_mon", "GRANT monitor TO %s")
	invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}

	// Category 3B authorization & execution modes.
	assertPermDenied(t, "read_all CROSS TENANT tenant_stats", drainQueryErr(t, readAll, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.tenant_stats"}))
	assertPermDenied(t, "tenant-bound JWT CROSS TENANT tenant_stats", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.tenant_stats"}))
	assertPermDenied(t, "monitor mode1 tenant_stats", drainQueryErr(t, monitor, &osmiav1.QueryRequest{Tenant: &osmiav1.TenantKey{Type: "ts.org_id", Id: "org-1"}, Sql: "SELECT * FROM system.tenant_stats"}))
	monitor.queryFailsIn(t, "", "SELECT * FROM system.tenant_stats", invalid)
	e.admin.queryFailsIn(t, ofType("ts.org_id", "org-mode1"), "SELECT * FROM system.tenant_stats", invalid)
	monitor.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED SELECT * FROM system.tenant_stats", invalid)
	badTx := e.admin.begin(t, &osmiav1.BeginTx{})
	badTxErr, _ := badTx.execute(t, sqlStep("SELECT * FROM system.tenant_stats"))
	if badTxErr.code != connect.CodeInvalidArgument || badTxErr.reason != "INVALID_REQUEST" {
		t.Errorf("in-tx system.tenant_stats = %v, want INVALID_ARGUMENT/INVALID_REQUEST", badTxErr)
	}
	badTx.call(t, "RollbackTx", rollbackMessage)

	wantCols := viewColumns(systemviews.TenantStats)
	if len(wantCols) != 14 {
		t.Fatalf("system.tenant_stats column count = %d, want 14", len(wantCols))
	}
	for label, cl := range map[string]*client{"monitor": monitor, "admin": e.admin} {
		cols, _ := queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
		if len(cols) != 14 {
			t.Fatalf("%s got %d columns, want 14", label, len(cols))
		}
		for i := range cols {
			if cols[i].GetName() != wantCols[i].GetName() || cols[i].GetType() != wantCols[i].GetType() {
				t.Errorf("%s col %d = (%s, %s), want (%s, %s)", label, i, cols[i].GetName(), cols[i].GetType(), wantCols[i].GetName(), wantCols[i].GetType())
			}
		}
	}

	// Tenant org-1 workload: Query, committed tx (with idempotency replay), EMIT, EMIT ASYNC,
	// Consume deliveries (including redelivery), and ACK/NAK/DEFER/TERM settlements.
	tk1 := &osmiav1.TenantKey{Type: "ts.org_id", Id: "org-1"}
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         tk1,
		IdempotencyKey: "ts-idem-1",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO ts.items (id, note) VALUES (1, 'one'), (2, 'two')"),
			sqlStep("EMIT INTO ts.ev (kind) VALUES ('a'), ('b'), ('c'), ('d')"),
			sqlStep("EMIT ASYNC INTO ts.global_ev (kind) VALUES ('async-1')"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Idempotency replay must not double-count tx_commit_count / write_bytes / emitted_event_count.
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         tk1,
		IdempotencyKey: "ts-idem-1",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps: []*osmiav1.SqlStep{
			sqlStep("INSERT INTO ts.items (id, note) VALUES (1, 'one'), (2, 'two')"),
			sqlStep("EMIT INTO ts.ev (kind) VALUES ('a'), ('b'), ('c'), ('d')"),
			sqlStep("EMIT ASYNC INTO ts.global_ev (kind) VALUES ('async-1')"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Paginated read-only Query for org-1.
	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{Tenant: tk1, Sql: "SELECT id, note FROM ts.items ORDER BY id", PageSize: 1}); got.code != 0 {
		t.Fatalf("org-1 query failed: %v", got)
	}
	// Consume 4 events and settle with ACK, NAK, DEFER, TERM.
	cs := e.admin.consumeFor(t, "ts.ev_c", ofType("ts.org_id", "org-1"))
	cs.credit(t, 4)
	ev := cs.take(t, 4)
	for i, stmt := range []string{
		fmt.Sprintf("ACK ON ts.ev_c '%s'", ev[0].GetReceipt()),
		fmt.Sprintf("NAK ON ts.ev_c '%s' DELAY 0s", ev[1].GetReceipt()),
		fmt.Sprintf("DEFER ON ts.ev_c '%s' DELAY 60s", ev[2].GetReceipt()),
		fmt.Sprintf("TERM ON ts.ev_c '%s'", ev[3].GetReceipt()),
	} {
		if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant: tk1,
			Steps:  []*osmiav1.SqlStep{sqlStep(stmt)},
		}); err != nil {
			t.Fatalf("settle %d (%s) failed: %v", i, stmt, err)
		}
	}
	// Receive the NAK redelivery so delivered_event_count is exact (6).
	cs.credit(t, 1)
	redel := cs.take(t, 1)
	if redel[0].GetEventId() != ev[1].GetEventId() {
		t.Fatalf("redelivered event = %x, want %x", redel[0].GetEventId(), ev[1].GetEventId())
	}
	cs.close(t)

	// Queue emit + deliver + ACK on org-1.
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk1,
		Steps:  []*osmiav1.SqlStep{sqlStep("EMIT INTO ts.jobs (kind) VALUES ('job-1')")},
	}); err != nil {
		t.Fatal(err)
	}
	qcs := e.admin.consumeFor(t, "ts.jobs", ofType("ts.org_id", "org-1"))
	qcs.credit(t, 1)
	qev := qcs.take(t, 1)
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk1,
		Steps:  []*osmiav1.SqlStep{sqlStep(fmt.Sprintf("ACK ON ts.jobs '%s'", qev[0].GetReceipt()))},
	}); err != nil {
		t.Fatal(err)
	}
	qcs.close(t)

	// Aborted tx on org-1 via duplicate PK.
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk1,
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO ts.items (id, note) VALUES (1, 'dup')")},
	}); err == nil {
		t.Fatal("expected duplicate PK error")
	}

	// TRUNCATE TABLE on org-trunc records write_bytes = 0.
	tkTrunc := &osmiav1.TenantKey{Type: "ts.org_id", Id: "org-trunc"}
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkTrunc,
		Steps:  []*osmiav1.SqlStep{sqlStep("TRUNCATE TABLE ts.items")},
	}); err != nil {
		t.Fatal(err)
	}

	// Final TX_CONFLICT on org-conflict counts both tx_conflict_count and tx_abort_count.
	tkConflict := &osmiav1.TenantKey{Type: "ts.org_id", Id: "org-conflict"}
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkConflict,
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO ts.items (id, note) VALUES (1, 'init')")},
	}); err != nil {
		t.Fatal(err)
	}
	itx1 := e.admin.begin(t, &osmiav1.BeginTx{Tenant: tkConflict})
	itx1.run(t, sqlStep("SELECT id FROM ts.items WHERE id = 1"))
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkConflict,
		Steps:  []*osmiav1.SqlStep{sqlStep("UPDATE ts.items SET note = 'winner' WHERE id = 1")},
	}); err != nil {
		t.Fatal(err)
	}
	itx1.run(t, sqlStep("UPDATE ts.items SET note = 'loser' WHERE id = 1"))
	commitErr := itx1.commit(t)
	if commitErr.code != connect.CodeAborted || commitErr.reason != "TX_CONFLICT" {
		t.Fatalf("expected TX_CONFLICT on interactive commit, got %v", commitErr)
	}

	// Global workload: queue EMIT/Consume/ACK + CROSS TENANT query attribution to Global (NULL, NULL, FALSE).
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO ts.g_q (kind) VALUES ('g1')")},
	}); err != nil {
		t.Fatal(err)
	}
	scs := e.admin.consume(t, "ts.g_q")
	scs.credit(t, 1)
	sev := scs.take(t, 1)
	if _, err := e.admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep(fmt.Sprintf("ACK ON ts.g_q '%s'", sev[0].GetReceipt()))},
	}); err != nil {
		t.Fatal(err)
	}
	scs.close(t)

	if got, _ := e.admin.query(t, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT id FROM ts.items"}); got.code != 0 {
		t.Fatalf("CROSS TENANT query failed: %v", got)
	}

	_, rows := queryRowsMap(t, monitor, "CROSS TENANT SELECT * FROM system.tenant_stats")
	org1, nOrg1 := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant_type"].GetStringValue() == "ts.org_id" && r["tenant"].GetStringValue() == "org-1" && !r["is_other"].GetBoolValue()
	})
	if nOrg1 == 0 {
		t.Fatalf("missing org-1 row in system.tenant_stats: %v", rows)
	}
	if org1["query_count"] != 1 {
		t.Errorf("org-1 query_count = %d, want 1", org1["query_count"])
	}
	// 1 seed tx (replayed ignored) + 4 settles + 1 queue emit + 1 queue ack = 7 commits.
	if org1["tx_commit_count"] != 7 {
		t.Errorf("org-1 tx_commit_count = %d, want 7", org1["tx_commit_count"])
	}
	if org1["tx_abort_count"] != 1 {
		t.Errorf("org-1 tx_abort_count = %d, want 1", org1["tx_abort_count"])
	}
	if org1["emitted_event_count"] != 6 {
		t.Errorf("org-1 emitted_event_count = %d, want 6 (4 ev + 1 async + 1 queue)", org1["emitted_event_count"])
	}
	if org1["delivered_event_count"] != 6 {
		t.Errorf("org-1 delivered_event_count = %d, want 6 (4 ev + 1 NAK redelivery + 1 queue)", org1["delivered_event_count"])
	}
	if org1["settled_event_count"] != 5 {
		t.Errorf("org-1 settled_event_count = %d, want 5 (ACK+NAK+DEFER+TERM+queue ACK)", org1["settled_event_count"])
	}
	if org1["scan_bytes"] == 0 || org1["write_bytes"] == 0 {
		t.Errorf("org-1 scan/write bytes = (%d, %d), want both > 0", org1["scan_bytes"], org1["write_bytes"])
	}
	if _, nMode1 := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant"].GetStringValue() == "org-mode1"
	}); nMode1 != 0 {
		t.Errorf("rejected Mode-1 tenant_stats query created %d row(s) for org-mode1, want 0", nMode1)
	}

	truncRow, nTrunc := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant_type"].GetStringValue() == "ts.org_id" && r["tenant"].GetStringValue() == "org-trunc" && !r["is_other"].GetBoolValue()
	})
	if nTrunc == 0 || truncRow["tx_commit_count"] != 1 || truncRow["write_bytes"] != 0 {
		t.Errorf("org-trunc row = %+v (n=%d), want commit=1 write_bytes=0", truncRow, nTrunc)
	}

	conflictRow, nConflict := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant_type"].GetStringValue() == "ts.org_id" && r["tenant"].GetStringValue() == "org-conflict" && !r["is_other"].GetBoolValue()
	})
	if nConflict == 0 || conflictRow["tx_abort_count"] != 1 || conflictRow["tx_conflict_count"] < 1 {
		t.Errorf("org-conflict row = %+v (n=%d), want abort=1 conflict>=1", conflictRow, nConflict)
	}

	global, nGlobal := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
	})
	if nGlobal == 0 {
		t.Fatalf("missing Global tenantless row: %v", rows)
	}
	if global["emitted_event_count"] < 1 || global["delivered_event_count"] < 1 || global["settled_event_count"] < 1 || global["query_count"] < 1 {
		t.Errorf("global row = %+v, want emitted/delivered/settled/query all >= 1", global)
	}

	// Verify /metrics exposes osmia_tenant_stats_* for data shards and NOT meta.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.adminTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = HTTP %d: %s", resp.StatusCode, string(body))
	}
	metricsText := string(body)
	if !strings.Contains(metricsText, `osmia_tenant_stats_period_tenants{shard_id="global"}`) ||
		!strings.Contains(metricsText, `osmia_tenant_stats_bytes{shard_id="global"}`) {
		t.Errorf("/metrics missing global osmia_tenant_stats_* gauges")
	}
	if strings.Contains(metricsText, `osmia_tenant_stats_period_tenants{shard_id="meta"}`) {
		t.Errorf("/metrics unexpectedly exposed meta osmia_tenant_stats_* gauge")
	}
}

func TestTenantStatsPurgeNonRevivalAndRestartRetention(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, ask := startStatsControlledServer(t, dir)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE pt AS STRING"),
		sqlStep("CREATE TABLE pt_items (tn pt, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE QUEUE due_q (kind STRING)"),
	)
	tkPurge := &osmiav1.TenantKey{Type: "public.pt", Id: "gone"}
	tkKeep := &osmiav1.TenantKey{Type: "public.pt", Id: "keep"}

	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkPurge,
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO pt_items (id) VALUES (1)")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkKeep,
		Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO pt_items (id) VALUES (1)")},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO due_q (kind) VALUES ('due') VISIBLE AFTER 1m")},
	}); err != nil {
		t.Fatal(err)
	}

	// Advance clock until due_q promotes and tenant_stats flushes.
	if !procrunner.Until(processLimit, func() bool {
		ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (30 * time.Second).String() + `"}`)
		n, _ := ask(`{"op":"scene","name":"tenant_stats_flushed"}`)["count"].(float64)
		return n >= 1
	}) {
		t.Fatal("tenant_stats_flushed scene did not fire")
	}
	if !procrunner.Until(consumePatience, func() bool {
		ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (30 * time.Second).String() + `"}`)
		rows := cl.queryNotRecorded(t, "", "SELECT pending_count FROM system.queue_stats WHERE queue_name = 'due_q'")
		return len(rows) == 1 && rows[0].GetValues()[0].GetUint64Value() == 1
	}) {
		t.Fatal("due_q scheduled event did not become visible")
	}

	// Open an interactive tx on a PRE-PURGE snapshot, run PURGE TENANT, then finish
	// the pre-purge interactive tx -> purged tenant MUST NOT revive!
	itx := cl.begin(t, &osmiav1.BeginTx{Tenant: tkPurge})
	itx.run(t, sqlStep("SELECT id FROM pt_items"))

	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tkPurge,
		Steps:  []*osmiav1.SqlStep{sqlStep("PURGE TENANT FORCE")},
	}); err != nil {
		t.Fatal(err)
	}
	itx.call(t, "RollbackTx", rollbackMessage)

	_, rows := queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	for _, r := range rows {
		if r["tenant"].GetStringValue() == "gone" {
			t.Fatalf("purged tenant 'gone' revived before restart: %+v", r)
		}
	}
	global, nGlobal := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
	})
	if nGlobal == 0 || global["emitted_event_count"] < 1 {
		t.Fatalf("global queue emit did not increment Global emitted_event_count: %+v (n=%d)", global, nGlobal)
	}

	// Fresh post-purge operation MUST record normally!
	if got, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: tkPurge, Sql: "SELECT id FROM pt_items"}); got.code != 0 {
		t.Fatalf("post-purge query failed: %v", got)
	}
	_, rows = queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	fresh, nFresh := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant"].GetStringValue() == "gone"
	})
	if nFresh == 0 || fresh["query_count"] != 1 || fresh["tx_commit_count"] != 0 || fresh["tx_abort_count"] != 0 {
		t.Fatalf("post-purge 'gone' row = %+v (n=%d), want query=1 commit=0 abort=0", fresh, nFresh)
	}

	// Verify system.tenant_stats CROSS TENANT query reports scan_bytes = 0 (query #1 added 0 scan_bytes).
	gBefore := global["scan_bytes"]
	if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.tenant_stats"}); got.code != 0 {
		t.Fatalf("second tenant_stats query failed: %v", got)
	}
	_, rows = queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	gAfter, _ := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
	})
	if gAfter["scan_bytes"] != gBefore {
		t.Errorf("system.tenant_stats query added scan_bytes: before=%d after=%d", gBefore, gAfter["scan_bytes"])
	}

	// Restart and verify persisted 'keep' row survives and purged pre-purge rows stay gone.
	stopDiskServer(t, s)
	s2, _ := startStatsControlledServer(t, dir)
	cl2 := newClient(t, s2, entryGRPC)
	_, rows = queryRowsMap(t, cl2, "CROSS TENANT SELECT * FROM system.tenant_stats")
	keep, nKeep := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return r["tenant"].GetStringValue() == "keep"
	})
	if nKeep == 0 || keep["tx_commit_count"] != 1 {
		t.Fatalf("persisted 'keep' row missing after restart: %+v (rows=%v)", keep, rows)
	}
}

func TestTenantStatsOverflowOther(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, ask := startStatsControlledServer(t, dir)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE ov_t AS STRING"),
		sqlStep("CREATE TABLE ov_items (tn ov_t, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	// Query distinct tenants in parallel batches until at least one of the Data
	// Shards exceeds its 5,000-tenant per-period cap and overflows into
	// (NULL, NULL, TRUE).
	const (
		batch      = 4000
		maxBatches = 15
	)
	tkType := "public.ov_t"
	overflowed := false
	for b := range maxBatches {
		base := b * batch
		if err := testworkers.EachOn(8, batch, func(i int) error {
			stream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{
				Tenant: &osmiav1.TenantKey{Type: tkType, Id: fmt.Sprintf("t%d", base+i)},
				Sql:    "SELECT id FROM ov_items LIMIT 0",
			})
			if err != nil {
				return fmt.Errorf("tenant query %d: %w", base+i, err)
			}
			for {
				_, rerr := stream.Receive()
				if errors.Is(rerr, io.EOF) {
					break
				}
				if rerr != nil {
					_ = stream.Close()
					return fmt.Errorf("tenant query %d stream: %w", base+i, rerr)
				}
			}
			return stream.Close()
		}); err != nil {
			t.Fatal(err)
		}
		if n, _ := ask(`{"op":"scene","name":"tenant_stats_overflow_other"}`)["count"].(float64); n >= 1 {
			overflowed = true
			break
		}
	}
	if !overflowed {
		t.Fatalf("tenant_stats_overflow_other did not fire after %d distinct tenants", batch*maxBatches)
	}
	_, rows := queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	other, nOther := sumTenantStatsRow(rows, func(r map[string]*osmiav1.Value) bool {
		return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && r["is_other"].GetBoolValue()
	})
	if nOther == 0 || other["query_count"] < 1 {
		t.Fatalf("overflow other row = %+v (n=%d), want query_count >= 1", other, nOther)
	}
}
