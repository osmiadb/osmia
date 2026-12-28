package conformance

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func m33TenantStatsPeriodTenants(t *testing.T, s *osmiaServer, bearer string) map[string]float64 {
	t.Helper()
	fam := scrapeCloneMetrics(t, s, bearer)["osmia_tenant_stats_period_tenants"]
	out := map[string]float64{}
	if fam == nil {
		return out
	}
	for _, m := range fam.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "shard_id" {
				out[lp.GetValue()] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

func m33DiscoverShardedTenants(t *testing.T, s *osmiaServer, cl *client, bearer string) (keepA, purgeA, keepB, shardA, shardB string) {
	t.Helper()
	diffShard := func(before, after map[string]float64) string {
		for sid, v := range after {
			if v > before[sid] && sid != "meta" && sid != "global" {
				return sid
			}
		}
		return ""
	}
	queryOne := func(tn string) string {
		before := m33TenantStatsPeriodTenants(t, s, bearer)
		if got, _ := cl.query(t, &osmiav1.QueryRequest{
			Tenant: &osmiav1.TenantKey{Type: "public.m33_org", Id: tn},
			Sql:    "SELECT id FROM m33_items LIMIT 0",
		}); got.code != 0 {
			t.Fatalf("tenant probe query %s failed: %s", tn, got)
		}
		return diffShard(before, m33TenantStatsPeriodTenants(t, s, bearer))
	}
	keepA = "m33-keep-a"
	shardA = queryOne(keepA)
	if shardA == "" {
		t.Fatalf("could not determine tenant shard for %s", keepA)
	}
	for i := range 500 {
		cand := fmt.Sprintf("m33-cand-%d", i)
		sid := queryOne(cand)
		if sid == shardA && purgeA == "" {
			purgeA = cand
		} else if sid != "" && sid != shardA && keepB == "" {
			keepB = cand
			shardB = sid
		}
		if purgeA != "" && keepB != "" {
			return keepA, purgeA, keepB, shardA, shardB
		}
	}
	t.Fatalf("failed to find purgeA (same shard %s) and keepB (other shard); got purgeA=%q keepB=%q", shardA, purgeA, keepB)
	return
}

func m33EmitAndAck(t *testing.T, cl *client, consumer, stream, tenant, kind string) string {
	t.Helper()
	var tk *osmiav1.TenantKey
	if tenant != "" {
		tk = &osmiav1.TenantKey{Type: "public.m33_org", Id: tenant}
	}
	resp, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk,
		Tag:    "m33.bkp.emit." + kind,
		Steps: []*osmiav1.SqlStep{{
			Sql: "EMIT INTO " + stream + " (kind) VALUES ($k) RETURNING _event_id",
			Params: map[string]*osmiav1.Value{
				"k": stringValue(kind),
			},
		}},
	})
	if err != nil {
		t.Fatalf("emit %s on %s (tenant=%q): %v", kind, stream, tenant, err)
	}
	evID := resp.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
	if evID == "" {
		t.Fatalf("emit %s returned empty _event_id", kind)
	}
	cs := cl.consume(t, consumer)
	cs.credit(t, 1)
	var msg *osmiav1.DeliveredMessage
	for {
		cand := cs.next(t)
		if cand.GetEventId() == evID {
			msg = cand
			break
		}
		if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant: tk,
			Steps:  []*osmiav1.SqlStep{sqlStep("ACK ON "+consumer+" $p1", stringValue(cand.GetReceipt()))},
		}); err != nil {
			t.Fatalf("drain ack on %s: %v", consumer, err)
		}
		cs.credit(t, 1)
	}
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: tk,
		Steps:  []*osmiav1.SqlStep{sqlStep("ACK ON "+consumer+" $p1", stringValue(msg.GetReceipt()))},
	}); err != nil {
		t.Fatalf("ack %s on %s (tenant=%q): %v", evID, consumer, tenant, err)
	}
	return evID
}

func m33ShardGaugeMap(t *testing.T, s *osmiaServer, bearer, metric string) map[string]float64 {
	t.Helper()
	fam := scrapeCloneMetrics(t, s, bearer)[metric]
	got := map[string]float64{}
	if fam != nil {
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "shard_id" {
					got[lp.GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
	}
	return got
}

func m33ShardGaugePositive(t *testing.T, s *osmiaServer, bearer, metric string, wantShards ...string) {
	t.Helper()
	var got map[string]float64
	if !procrunner.Until(processLimit, func() bool {
		got = m33ShardGaugeMap(t, s, bearer, metric)
		for _, sid := range wantShards {
			if got[sid] <= 0 {
				<-clock.NewTimer(clock.Real{}, 10*time.Millisecond).C()
				return false
			}
		}
		return true
	}) {
		for _, sid := range wantShards {
			if got[sid] <= 0 {
				t.Errorf("%s{shard_id=%q} = %v, want > 0 (all=%v)", metric, sid, got[sid], got)
			}
		}
	}
}

func m33VerifyRetained(
	t *testing.T,
	label string,
	s *osmiaServer,
	bearer string,
	cl *client,
	wantPeriodStart time.Time,
	shardA, shardB string,
	keepA, purgeA, keepB string,
	evGlobal, evKeepA, evKeepB, evPurgeA string,
	wantStmtTags []string,
) {
	t.Helper()
	m33ShardGaugePositive(t, s, bearer, "osmia_statement_stats_bytes", "meta", "global", shardA, shardB)
	m33ShardGaugePositive(t, s, bearer, "osmia_tenant_stats_bytes", "global", shardA, shardB)
	// 1. system.statement_stats (0x07) retains Meta, Global, and Tenant Shard tags.
	_, stmtRows := queryRowsMap(t, cl, "SELECT * FROM system.statement_stats")
	seenTags := map[string]bool{}
	for _, r := range stmtRows {
		if !isValNull(r["tag"]) {
			seenTags[r["tag"].GetStringValue()] = true
		}
	}
	for _, tag := range wantStmtTags {
		if !seenTags[tag] {
			t.Errorf("%s: system.statement_stats missing flushed tag %q (seen=%v)", label, tag, seenTags)
		}
	}

	// 2. system.tenant_stats (0x25) retains Global (from the flushed source
	//    period with persisted tx_commit_count and emitted_event_count > 0),
	//    keepA, and keepB, and omits purgeA.
	_, tnRows := queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	var hasGlobal, hasKeepA, hasKeepB bool
	for _, r := range tnRows {
		if isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue() {
			ps := r["period_start"].GetTimestampValue().AsTime().UTC()
			if ps.Equal(wantPeriodStart) && r["tx_commit_count"].GetUint64Value() > 0 && r["emitted_event_count"].GetUint64Value() > 0 {
				hasGlobal = true
			}
			continue
		}
		tn := r["tenant"].GetStringValue()
		switch tn {
		case keepA:
			hasKeepA = true
		case keepB:
			hasKeepB = true
		case purgeA:
			t.Errorf("%s: purged tenant %q revived in system.tenant_stats: %+v", label, purgeA, r)
		}
	}
	if !hasGlobal || !hasKeepA || !hasKeepB {
		t.Errorf("%s: system.tenant_stats missing expected rows (global=%t keepA=%t keepB=%t wantPeriod=%s)", label, hasGlobal, hasKeepA, hasKeepB, wantPeriodStart)
	}

	// 3. completed_events() (0x26) retains Global, keepA, keepB and omits purgeA.
	hasEvent := func(consumer, tenant, wantID string) bool {
		req := &osmiav1.QueryRequest{Sql: "SELECT _event_id FROM completed_events(" + consumer + ")"}
		if tenant != "" {
			req.Tenant = &osmiav1.TenantKey{Type: "public.m33_org", Id: tenant}
		}
		got, rows := cl.query(t, req)
		if got.code != 0 {
			t.Fatalf("%s: completed_events(%s) tenant=%q failed: %s", label, consumer, tenant, got)
		}
		for _, r := range rows.GetRows() {
			if r.GetValues()[0].GetUuidValue() == wantID {
				return true
			}
		}
		return false
	}
	if !hasEvent("m33_gc", "", evGlobal) {
		t.Errorf("%s: global completed_events(m33_gc) missing %s", label, evGlobal)
	}
	if !hasEvent("m33_c", keepA, evKeepA) {
		t.Errorf("%s: tenant %s completed_events(m33_c) missing %s", label, keepA, evKeepA)
	}
	if !hasEvent("m33_c", keepB, evKeepB) {
		t.Errorf("%s: tenant %s completed_events(m33_c) missing %s", label, keepB, evKeepB)
	}
	if hasEvent("m33_c", purgeA, evPurgeA) {
		t.Errorf("%s: purged tenant %s completed_events(m33_c) retained %s", label, purgeA, evPurgeA)
	}

	// 4. system.queries starts empty (only the self-tagged probe row may appear).
	const probeTag = "m33.bkp.queries_probe"
	qOut, qRows := cl.query(t, &osmiav1.QueryRequest{
		Tag: probeTag,
		Sql: "SELECT id, tag, statement FROM system.queries",
	})
	if qOut.code != 0 {
		t.Fatalf("%s: system.queries probe failed: %s", label, qOut)
	}
	sawSelf := false
	for _, r := range qRows.GetRows() {
		tag := r.GetValues()[1].GetStringValue()
		if !sawSelf && tag == probeTag {
			sawSelf = true
			continue
		}
		t.Errorf("%s: system.queries leaked non-probe row: %+v", label, r.GetValues())
	}
}

func TestM33BackupRestoreAndCloneRetention(t *testing.T) {
	parallel(t)
	bdir := t.TempDir()
	srcDir := filepath.Join(t.TempDir(), "src")
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
	rawSrcAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	srcAdmin := string(rawSrcAdmin)
	cl := newBearerClient(t, s, srcAdmin)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}

	// Create schema with a tagged ExecuteCatalogTx so Meta records 0x07.
	const metaTag = "m33.bkp.meta"
	if _, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Tag: metaTag,
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE m33_org AS STRING"),
			sqlStep("CREATE TABLE m33_items (g m33_org, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (g)"),
			sqlStep("CREATE TABLE m33_g_items (id INT64, note STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE STREAM m33_ev (g m33_org, kind STRING) TENANT KEY (g)"),
			sqlStep("CREATE CONSUMER m33_c ON m33_ev WITH (completed_max_age = '1 day', completed_max_size = '1 MiB')"),
			sqlStep("CREATE STREAM m33_gev (kind STRING)"),
			sqlStep("CREATE CONSUMER m33_gc ON m33_gev WITH (completed_max_age = '1 day', completed_max_size = '1 MiB')"),
		},
	}); err != nil {
		t.Fatalf("source DDL: %v", err)
	}

	keepA, purgeA, keepB, shardA, shardB := m33DiscoverShardedTenants(t, s, cl, srcAdmin)
	t.Logf("selected keepA=%s purgeA=%s (shard %s), keepB=%s (shard %s)", keepA, purgeA, shardA, keepB, shardB)

	// Record tagged DML (0x07 + 0x25) on Global, keepA, keepB, and purgeA.
	const (
		globalTag = "m33.bkp.global"
		keepATag  = "m33.bkp.keep_a"
		keepBTag  = "m33.bkp.keep_b"
	)
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tag:   globalTag,
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO m33_g_items (id, note) VALUES (1, 'glob')")},
	}); err != nil {
		t.Fatalf("global insert: %v", err)
	}
	for _, tc := range []struct{ tn, tag string }{
		{keepA, keepATag},
		{keepB, keepBTag},
		{purgeA, "m33.bkp.purge_a"},
	} {
		if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant: &osmiav1.TenantKey{Type: "public.m33_org", Id: tc.tn},
			Tag:    tc.tag,
			Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO m33_items (id, note) VALUES (1, 'val')")},
		}); err != nil {
			t.Fatalf("tenant %s insert: %v", tc.tn, err)
		}
	}

	// Write 0x26 completed_event records on Global, keepA, keepB, and purgeA.
	evGlobal := m33EmitAndAck(t, cl, "m33_gc", "m33_gev", "", "glob")
	evKeepA := m33EmitAndAck(t, cl, "m33_c", "m33_ev", keepA, "keep-a")
	evKeepB := m33EmitAndAck(t, cl, "m33_c", "m33_ev", keepB, "keep-b")
	evPurgeA := m33EmitAndAck(t, cl, "m33_c", "m33_ev", purgeA, "purge-a")

	// Flush 0x07 on Meta, Global, and every touched tenant shard, and 0x25 on
	// Global and every touched tenant shard BEFORE purging purgeA so purgeA has
	// persisted 0x25 and 0x26 state that PURGE TENANT FORCE must delete.
	touchedTenantShards := 0
	for sid, count := range m33TenantStatsPeriodTenants(t, s, srcAdmin) {
		if sid != "meta" && sid != "global" && count > 0 {
			touchedTenantShards++
		}
	}
	wantStmtFlushes := float64(2 + touchedTenantShards)
	wantTenantFlushes := float64(1 + touchedTenantShards)
	stmtBefore, _ := ask(`{"op":"scene","name":"statement_stats_flushed"}`)["count"].(float64)
	tnBefore, _ := ask(`{"op":"scene","name":"tenant_stats_flushed"}`)["count"].(float64)
	clk.step(65 * time.Second)
	polls := 0
	if !procrunner.Until(processLimit, func() bool {
		sf, _ := ask(`{"op":"scene","name":"statement_stats_flushed"}`)["count"].(float64)
		tf, _ := ask(`{"op":"scene","name":"tenant_stats_flushed"}`)["count"].(float64)
		if sf >= stmtBefore+wantStmtFlushes && tf >= tnBefore+wantTenantFlushes {
			return true
		}
		polls++
		if polls%50 == 0 {
			clk.step(30 * time.Second)
		}
		<-clock.NewTimer(clock.Real{}, 10*time.Millisecond).C()
		return false
	}) {
		sf, _ := ask(`{"op":"scene","name":"statement_stats_flushed"}`)["count"].(float64)
		tf, _ := ask(`{"op":"scene","name":"tenant_stats_flushed"}`)["count"].(float64)
		t.Fatalf("stats flush did not complete across all shards: stmt=%v/%v tenant=%v/%v", sf, stmtBefore+wantStmtFlushes, tf, tnBefore+wantTenantFlushes)
	}
	m33ShardGaugePositive(t, s, srcAdmin, "osmia_statement_stats_bytes", "meta", "global", shardA, shardB)
	m33ShardGaugePositive(t, s, srcAdmin, "osmia_tenant_stats_bytes", "global", shardA, shardB)

	// Positive pre-purge control: confirm purgeA's flushed 0x25 row and 0x26
	// record are visible before PURGE TENANT FORCE removes them.
	_, preTnRows := queryRowsMap(t, cl, "CROSS TENANT SELECT * FROM system.tenant_stats")
	sawPrePurgeTn := false
	for _, r := range preTnRows {
		if r["tenant"].GetStringValue() == purgeA {
			sawPrePurgeTn = true
			break
		}
	}
	if !sawPrePurgeTn {
		t.Fatalf("pre-purge control: purgeA %q missing from system.tenant_stats after flush", purgeA)
	}
	preEvOut, preEvRows := cl.query(t, &osmiav1.QueryRequest{
		Tenant: &osmiav1.TenantKey{Type: "public.m33_org", Id: purgeA},
		Sql:    "SELECT _event_id FROM completed_events(m33_c)",
	})
	if preEvOut.code != 0 {
		t.Fatalf("pre-purge control completed_events(m33_c) failed: %s", preEvOut)
	}
	sawPrePurgeEv := false
	for _, r := range preEvRows.GetRows() {
		if r.GetValues()[0].GetUuidValue() == evPurgeA {
			sawPrePurgeEv = true
			break
		}
	}
	if !sawPrePurgeEv {
		t.Fatalf("pre-purge control: purgeA event %s missing from completed_events(m33_c)", evPurgeA)
	}

	// Purge purgeA on the same shard as keepA after its 0x25/0x26 rows are persisted.
	if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: &osmiav1.TenantKey{Type: "public.m33_org", Id: purgeA},
		Steps:  []*osmiav1.SqlStep{sqlStep("PURGE TENANT FORCE")},
	}); err != nil {
		t.Fatalf("PURGE TENANT FORCE %s: %v", purgeA, err)
	}

	waitBackupReady(t, cl)
	purgeDone := clk.now
	clk.step(time.Minute + time.Second)
	waitRestorablePast(t, cl, purgeDone)

	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	wantTags := slices.Clone([]string{metaTag, globalTag, keepATag, keepBTag})
	wantPeriodStart := t0.UTC().Truncate(10 * time.Minute)

	// 1. PITR osmia restore from untouched bdir preserves flushed 0x07, 0x25, 0x26 and keeps purgeA absent.
	t.Run("pitr_restore", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("osmia restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), []string{"--auth"}, nil, false)
		rcl := newBearerClient(t, rs, srcAdmin)
		m33VerifyRetained(t, "pitr_restore", rs, srcAdmin, rcl, wantPeriodStart, shardA, shardB, keepA, purgeA, keepB, evGlobal, evKeepA, evKeepB, evPurgeA, wantTags)
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	})

	// 2. Offline osmia clone from untouched srcDir clears source credentials,
	//    pauses background work, preserves flushed 0x07, 0x25, 0x26, and keeps purgeA absent.
	t.Run("clone", func(t *testing.T) {
		cloneDir := filepath.Join(t.TempDir(), "clone")
		r := runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", cloneDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("osmia clone exit = %d, stderr = %q", r.code, r.stderr)
		}
		cs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir, "--auth"}, nil))
		rawCloneAdmin, err := os.ReadFile(filepath.Join(cloneDir, "admin-token"))
		if err != nil {
			t.Fatalf("clone admin-token missing: %v", err)
		}
		cloneAdmin := string(rawCloneAdmin)
		if cloneAdmin == srcAdmin {
			t.Fatal("clone reused source admin token")
		}
		// Source static admin token must be rejected by the clone.
		staleCl := newBearerClient(t, cs, srcAdmin)
		if got, _ := staleCl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.queries"}); got.code != connect.CodeUnauthenticated {
			t.Fatalf("source token on clone = %s, want UNAUTHENTICATED", got)
		}
		ccl := newBearerClient(t, cs, cloneAdmin)
		paused := consumerSeries(scrapeCloneMetrics(t, cs, cloneAdmin), "osmia_background_paused", nil)
		if paused[""] != 1 {
			t.Fatalf("clone osmia_background_paused = %v, want 1", paused)
		}
		m33VerifyRetained(t, "clone", cs, cloneAdmin, ccl, wantPeriodStart, shardA, shardB, keepA, purgeA, keepB, evGlobal, evKeepA, evKeepB, evPurgeA, wantTags)
		if code := cs.stop(t); code != 0 {
			t.Fatalf("cloned server exit = %d, want 0", code)
		}
	})

	// 3. Checkpoint / restart retention on source data dir with a fresh backup URL.
	t.Run("checkpoint_restart", func(t *testing.T) {
		rs, _ := startBackupServer(t, srcDir, "file://"+t.TempDir(), []string{"--auth"}, nil, false)
		rcl := newBearerClient(t, rs, srcAdmin)
		m33VerifyRetained(t, "checkpoint_restart", rs, srcAdmin, rcl, wantPeriodStart, shardA, shardB, keepA, purgeA, keepB, evGlobal, evKeepA, evKeepB, evPurgeA, wantTags)
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restarted server exit = %d, want 0", code)
		}
	})
}
