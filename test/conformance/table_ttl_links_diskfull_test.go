package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestTableTTLLinksSharedAndMissingTarget(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
		sqlStep("CREATE TABLE plans (plan_code STRING, history_for Nullable(INTERVAL), PRIMARY KEY (plan_code)) SHARED"),
		sqlStep(`CREATE TABLE workspaces (
			ws ws_id,
			plan_code STRING,
			history_overridden BOOL DEFAULT FALSE,
			custom_history_for Nullable(INTERVAL),
			PRIMARY KEY (ws),
			LINK plan (plan_code) TO plans
		) TENANT KEY (ws)`),
		sqlStep(`CREATE TABLE usage_details (
			ws ws_id,
			charge_id INT64,
			received_at TIMESTAMP,
			PRIMARY KEY (charge_id),
			LINK workspace (ws) TO workspaces,
			INDEX (received_at),
			TTL (
				received_at + CASE
					WHEN workspace.history_overridden THEN workspace.custom_history_for
					ELSE workspace.plan.history_for
				END
			)
		) TENANT KEY (ws)`),
		// Per-row ENFORCED link target table (no row TTL on parent).
		sqlStep(`CREATE TABLE policies (
			ws ws_id,
			policy_id INT64,
			keep_for Nullable(INTERVAL),
			PRIMARY KEY (policy_id)
		) TENANT KEY (ws)`),
		sqlStep(`CREATE TABLE per_row_enf (
			ws ws_id,
			id INT64,
			policy_id INT64,
			created_at TIMESTAMP,
			PRIMARY KEY (id),
			INDEX (policy_id),
			LINK policy (policy_id) TO policies ENFORCED,
			TTL (created_at + policy.keep_for)
		) TENANT KEY (ws)`),
		// Per-row non-ENFORCED link target table (missing target must never expire).
		sqlStep(`CREATE TABLE per_row_soft (
			ws ws_id,
			id INT64,
			policy_id INT64,
			created_at TIMESTAMP,
			PRIMARY KEY (id),
			LINK policy (policy_id) TO policies,
			TTL (created_at + policy.keep_for)
		) TENANT KEY (ws)`),
	)

	// SHARED plans: 'pro' initially keeps rows for 30 days.
	cl.batch(t, sqlStep("INSERT INTO plans (plan_code, history_for) VALUES ('pro', INTERVAL '30 days')"))

	tA, tB, tMissing := ofType("ws_id", "ws_a"), ofType("ws_id", "ws_b"), ofType("ws_id", "ws_miss")
	tAStamp := base.Add(-2 * 24 * time.Hour).Format(time.RFC3339)

	// ws_a uses SHARED plan 'pro'; ws_b overrides custom_history_for = 10 days; ws_miss has NO workspace row.
	cl.batchIn(t, tA,
		sqlStep("INSERT INTO workspaces (ws, plan_code) VALUES ('ws_a', 'pro')"),
		sqlStep(fmt.Sprintf("INSERT INTO usage_details (ws, charge_id, received_at) VALUES ('ws_a', 1, TIMESTAMP '%s')", tAStamp)),
		sqlStep("INSERT INTO policies (ws, policy_id, keep_for) VALUES ('ws_a', 10, INTERVAL '30 days')"),
		sqlStep(fmt.Sprintf("INSERT INTO per_row_enf (ws, id, policy_id, created_at) VALUES ('ws_a', 1, 10, TIMESTAMP '%s')", tAStamp)),
		sqlStep(fmt.Sprintf("INSERT INTO per_row_soft (ws, id, policy_id, created_at) VALUES ('ws_a', 1, 10, TIMESTAMP '%s'), ('ws_a', 2, 999, TIMESTAMP '%s')", tAStamp, tAStamp)),
	)
	cl.batchIn(t, tB,
		sqlStep("INSERT INTO workspaces (ws, plan_code, history_overridden, custom_history_for) VALUES ('ws_b', 'pro', TRUE, INTERVAL '10 days')"),
		sqlStep(fmt.Sprintf("INSERT INTO usage_details (ws, charge_id, received_at) VALUES ('ws_b', 1, TIMESTAMP '%s')", tAStamp)),
	)
	cl.batchIn(t, tMissing,
		sqlStep(fmt.Sprintf("INSERT INTO usage_details (ws, charge_id, received_at) VALUES ('ws_miss', 1, TIMESTAMP '%s')", tAStamp)),
	)

	// Initially nothing is expired (age=2d < 10d < 30d).
	setTTLClock(control, base)
	countIn := func(tn, tbl string) int {
		got, res := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tn), Sql: "SELECT charge_id FROM " + tbl})
		if got.code != 0 {
			got, res = cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tn), Sql: "SELECT id FROM " + tbl})
		}
		if got.code != 0 {
			t.Fatalf("query %s/%s: %v", tn, tbl, got)
		}
		return len(res.GetRows())
	}
	if countIn(tA, "usage_details") != 1 || countIn(tB, "usage_details") != 1 || countIn(tMissing, "usage_details") != 1 {
		t.Fatal("rows expired prematurely before link update")
	}

	// Capture tenant_stats baseline for ws_a before TTL deletes run.
	statsBefore := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT tx_commit_count FROM system.tenant_stats WHERE tenant = 'ws_a'")
	var txBefore uint64
	for _, r := range statsBefore {
		txBefore += r.GetValues()[0].GetUint64Value()
	}

	// 1. One UPDATE on SHARED plans shrinks history_for from 30d to 1d -> ws_a usage_details expires!
	//    ws_b (override=10d) and ws_miss (missing workspace row) stay alive!
	cl.batch(t, sqlStep("UPDATE plans SET history_for = INTERVAL '1 day' WHERE plan_code = 'pro'"))
	if !procrunner.Until(consumePatience, func() bool {
		return countIn(tA, "usage_details") == 0
	}) {
		t.Fatal("ws_a usage_details did not expire after SHARED plans update")
	}
	if countIn(tB, "usage_details") != 1 {
		t.Fatal("ws_b usage_details expired despite tenant override")
	}
	if countIn(tMissing, "usage_details") != 1 {
		t.Fatal("ws_miss usage_details expired despite missing tenant-constant target")
	}

	// Verify tenant_stats recorded zero commits for table TTL on ws_a.
	statsAfter := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT tx_commit_count FROM system.tenant_stats WHERE tenant = 'ws_a'")
	var txAfter uint64
	for _, r := range statsAfter {
		txAfter += r.GetValues()[0].GetUint64Value()
	}
	if txAfter != txBefore {
		t.Fatalf("ws_a tenant_stats tx_commit_count changed from %d to %d across table TTL", txBefore, txAfter)
	}

	// 2. One UPDATE on tenant-constant workspaces row shrinks ws_b custom_history_for to 1d -> ws_b expires!
	cl.batchIn(t, tB, sqlStep("UPDATE workspaces SET custom_history_for = INTERVAL '1 day' WHERE ws = 'ws_b'"))
	if !procrunner.Until(consumePatience, func() bool {
		return countIn(tB, "usage_details") == 0
	}) {
		t.Fatal("ws_b usage_details did not expire after workspace override update")
	}

	// 3. One UPDATE on per-row link target policies.keep_for shrinks to 1d:
	//    - per_row_enf row 1 expires.
	//    - per_row_soft row 1 expires; row 2 (missing policy 999) NEVER expires!
	cl.batchIn(t, tA, sqlStep("UPDATE policies SET keep_for = INTERVAL '1 day' WHERE policy_id = 10"))
	if !procrunner.Until(consumePatience, func() bool {
		return countIn(tA, "per_row_enf") == 0 && countIn(tA, "per_row_soft") == 1
	}) {
		t.Fatalf("per-row link expiry mismatch: enf=%d soft=%d", countIn(tA, "per_row_enf"), countIn(tA, "per_row_soft"))
	}
	if got := ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "usage_details"); got != 2 {
		t.Fatalf("usage_details deleted_rows_total = %v, want 2", got)
	}
}

func TestTableTTLFencePauseAndDiskFullHolds(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE t_id AS STRING"),
		sqlStep(`CREATE TABLE t_items (
			tn t_id,
			id INT64,
			at TIMESTAMP,
			PRIMARY KEY (id),
			INDEX (at),
			TTL (at)
		) TENANT KEY (tn)`),
		sqlStep(`CREATE TABLE hold_skip (
			id INT64,
			at TIMESTAMP,
			a INT64 TTL (at) SET 0,
			b INT64,
			PRIMARY KEY (id),
			CHECK (a > b)
		)`),
		sqlStep(`CREATE TABLE hold_live (
			id INT64,
			at TIMESTAMP,
			PRIMARY KEY (id),
			INDEX (at),
			TTL (at)
		)`),
	)

	tFenced, tOpen := ofType("t_id", "fenced"), ofType("t_id", "open")
	past := base.Add(-10 * time.Second).Format(time.RFC3339)
	soon := base.Add(15 * time.Second).Format(time.RFC3339)

	// Fence tenant 'fenced' before inserting overdue rows (or insert then fence).
	cl.batchIn(t, tFenced, sqlStep(fmt.Sprintf("INSERT INTO t_items (tn, id, at) VALUES ('fenced', 1, TIMESTAMP '%s')", past)))
	cl.batchIn(t, tOpen, sqlStep(fmt.Sprintf("INSERT INTO t_items (tn, id, at) VALUES ('open', 1, TIMESTAMP '%s')", past)))
	tok := fenceToken("fenced")
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(tFenced),
		FenceToken: tok,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("FENCE TENANT: %s", out)
	}
	// Open tenant expires; fenced tenant stays held with 0 skips and oldest_overdue == 0.
	if !procrunner.Until(consumePatience, func() bool {
		_, res := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tOpen), Sql: "SELECT id FROM t_items"})
		return len(res.GetRows()) == 0
	}) {
		t.Fatal("open tenant did not expire")
	}
	if got := ttlMetricSum(t, s, "osmia_table_ttl_skipped_rows_total", "t_items"); got != 0 {
		t.Fatalf("fenced tenant caused skip count = %v, want 0", got)
	}
	if got := ttlOldestOverdue(t, s, "t_items"); got != 0 {
		t.Fatalf("fenced tenant contributed oldest_overdue_seconds = %v, want 0", got)
	}

	// Unfence tenant -> its overdue row expires promptly.
	if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(tFenced),
		FenceToken: tok,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("UNFENCE TENANT: %s", out)
	}
	if !procrunner.Until(consumePatience, func() bool {
		_, res := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tFenced), Sql: "SELECT id FROM t_items"})
		return len(res.GetRows()) == 0
	}) {
		t.Fatal("un-fenced tenant did not expire")
	}

	// Seed a skipped row (known overdue deadline = base-10s) and a live row expiring at base+15s.
	cl.batch(t,
		sqlStep(fmt.Sprintf("INSERT INTO hold_skip (id, at, a, b) VALUES (1, TIMESTAMP '%s', 10, 5)", past)),
		sqlStep(fmt.Sprintf("INSERT INTO hold_live (id, at) VALUES (1, TIMESTAMP '%s')", soon)),
	)
	if !procrunner.Until(consumePatience, func() bool {
		return ttlSkipMetric(t, s, "hold_skip", "check_violation") >= 1 && ttlOldestOverdue(t, s, "hold_skip") >= 10
	}) {
		t.Fatalf("hold_skip not yet observed: skip=%v overdue=%v", ttlSkipMetric(t, s, "hold_skip", "check_violation"), ttlOldestOverdue(t, s, "hold_skip"))
	}
	skipsAtHold := ttlSkipMetric(t, s, "hold_skip", "check_violation")
	overdueAtHold := ttlOldestOverdue(t, s, "hold_skip")

	// PAUSE BACKGROUND hold: advance clock past soon (base+30s).
	// hold_live must NOT expire; skip count must NOT grow; oldest_overdue MUST keep growing.
	controlled(t, cl, "PAUSE BACKGROUND", true)
	setTTLClock(control, base.Add(30*time.Second))
	if n := len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()); n != 1 {
		t.Fatalf("hold_live rows while paused = %d, want 1", n)
	}
	if got := ttlSkipMetric(t, s, "hold_skip", "check_violation"); got != skipsAtHold {
		t.Fatalf("hold_skip count changed while paused: %v -> %v", skipsAtHold, got)
	}
	if got := ttlOldestOverdue(t, s, "hold_skip"); got < overdueAtHold+25 {
		t.Fatalf("oldest_overdue_seconds did not grow while paused: before=%v after=%v", overdueAtHold, got)
	}

	// RESUME BACKGROUND -> hold_live expires promptly.
	controlled(t, cl, "RESUME BACKGROUND", true)
	if !procrunner.Until(consumePatience, func() bool {
		return len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()) == 0
	}) {
		t.Fatal("hold_live did not expire after RESUME BACKGROUND")
	}

	// DISK_FULL hold: insert another live row, enter DISK_FULL, advance clock past its deadline.
	later := base.Add(45 * time.Second).Format(time.RFC3339)
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO hold_live (id, at) VALUES (2, TIMESTAMP '%s')", later)))
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0")
	}
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes/2))
	if !procrunner.Until(consumePatience, func() bool {
		return gauge(t, s, "osmia_disk_free_bytes") < float64(stopBytes)
	}) {
		t.Fatal("disk_free_bytes did not drop below stopBytes")
	}
	skipsBeforeDF := ttlSkipMetric(t, s, "hold_skip", "check_violation")
	overdueBeforeDF := ttlOldestOverdue(t, s, "hold_skip")
	setTTLClock(control, base.Add(60*time.Second))
	if n := len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()); n != 1 {
		t.Fatalf("hold_live rows during DISK_FULL = %d, want 1", n)
	}
	if got := ttlSkipMetric(t, s, "hold_skip", "check_violation"); got != skipsBeforeDF {
		t.Fatalf("hold_skip count changed during DISK_FULL: %v -> %v", skipsBeforeDF, got)
	}
	if got := ttlOldestOverdue(t, s, "hold_skip"); got < overdueBeforeDF+25 {
		t.Fatalf("oldest_overdue_seconds did not grow during DISK_FULL: before=%v after=%v", overdueBeforeDF, got)
	}

	// Recover disk space -> hold_live row 2 expires promptly.
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, stopBytes*10))
	if !procrunner.Until(consumePatience, func() bool {
		return len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()) == 0
	}) {
		t.Fatal("hold_live row 2 did not expire after disk space recovery")
	}
}

func TestTableTTLDependentsExistAndEnforcedRowTTLRejected(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, p, control, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep(`CREATE TABLE par_col (id INT64, at TIMESTAMP, code Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id), UNIQUE (code))`),
		sqlStep(`CREATE TABLE chi_col (id INT64, code Nullable(STRING), PRIMARY KEY (id), INDEX (code), LINK p (code) TO par_col (code) ENFORCED)`),
		sqlStep(`CREATE TABLE par_row (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))`),
		sqlStep(`CREATE TABLE par_enf (id INT64, at TIMESTAMP, PRIMARY KEY (id))`),
		sqlStep(`CREATE TABLE chi_enf (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par_enf ENFORCED)`),
	)
	cl.execDDLFails(t, invalidRequest, sqlStep(`CREATE TABLE chi_row (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par_row ENFORCED)`))
	cl.execDDLFails(t, dependentsExist("LINK", "public.chi_enf.p"), sqlStep(`ALTER TABLE par_enf SET TTL (at)`))
	past := base.Add(-time.Hour).Format(time.RFC3339)
	cl.batch(t,
		sqlStep(fmt.Sprintf(`INSERT INTO par_col (id, at, code) VALUES (1, TIMESTAMP '%s', 'a'), (2, TIMESTAMP '%s', 'b')`, past, past)),
		sqlStep(`INSERT INTO chi_col (id, code) VALUES (1, 'a')`),
	)
	setTTLClock(control, base)
	if !procrunner.Until(consumePatience, func() bool {
		return ttlSkipMetric(t, s, "par_col", "dependents_exist") >= 1
	}) {
		t.Fatalf("dependents_exist metric: par_col=%v", ttlSkipMetric(t, s, "par_col", "dependents_exist"))
	}
	colRows := queryOK(t, cl, "SELECT id, code FROM par_col ORDER BY id").GetRows()
	_, row2Null := colRows[1].GetValues()[1].GetKind().(*osmiav1.Value_Null)
	if len(colRows) != 2 || colRows[0].GetValues()[1].GetStringValue() != "a" || !row2Null {
		t.Fatalf("par_col rows = %v, want (1,'a') and (2,NULL)", colRows)
	}
	cl.batch(t, sqlStep("INSERT INTO chi_col (id, code) VALUES (2, 'a')"))
	logs := awaitLogLines(t, p, 1, eventLine("table_ttl_row_skipped"))
	if logs[0].fields["reason"] != "dependents_exist" || logs[0].fields["table_name"] != "par_col" {
		t.Fatalf("expected dependents_exist warn log for par_col, got %+v", logs)
	}
}

func TestTableTTLSameRowReplacedBase(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	_, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t, sqlStep("CREATE TABLE rb (id INT64, at TIMESTAMP, trial_end TIMESTAMP, keep Nullable(INTERVAL) TTL (trial_end) SET INTERVAL '1 minute', PRIMARY KEY (id), TTL (at + keep))"))
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO rb (id, at, trial_end, keep) VALUES (1, TIMESTAMP '%s', TIMESTAMP '%s', NULL)", base.Format(time.RFC3339), base.Add(15*time.Second).Format(time.RFC3339))))
	setTTLClock(control, base.Add(15*time.Second))
	if !procrunner.Until(consumePatience, func() bool {
		rows := queryOK(t, cl, "SELECT keep IS NULL FROM rb").GetRows()
		return len(rows) == 1 && !rows[0].GetValues()[0].GetBoolValue()
	}) {
		t.Fatal("setup: keep was not replaced")
	}
	setTTLClock(control, base.Add(10*time.Minute))
	if !procrunner.Until(consumePatience, func() bool { return len(queryOK(t, cl, "SELECT id FROM rb").GetRows()) == 0 }) {
		t.Fatal("row did not expire at at+1m on the idle shard")
	}
}

func TestTableTTLSharedTargetReplacedByColumnTTL(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	_, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
		sqlStep("CREATE TABLE plans (plan_code STRING, promo_end TIMESTAMP, history_for Nullable(INTERVAL) TTL (promo_end) SET INTERVAL '1 day', PRIMARY KEY (plan_code)) SHARED"),
		sqlStep("CREATE TABLE usage_d (ws ws_id, id INT64, plan_code STRING, at TIMESTAMP, PRIMARY KEY (id), LINK plan (plan_code) TO plans, TTL (at + plan.history_for)) TENANT KEY (ws)"),
	)
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO plans (plan_code, promo_end, history_for) VALUES ('pro', TIMESTAMP '%s', INTERVAL '30 days')", base.Add(15*time.Second).Format(time.RFC3339))))
	tn := ofType("ws_id", "a")
	cl.batchIn(t, tn, sqlStep(fmt.Sprintf("INSERT INTO usage_d (ws, id, plan_code, at) VALUES ('a', 1, 'pro', TIMESTAMP '%s')", base.Add(-48*time.Hour).Format(time.RFC3339))))
	setTTLClock(control, base.Add(15*time.Second))
	if !procrunner.Until(consumePatience, func() bool {
		rows := queryOK(t, cl, "SELECT history_for = INTERVAL '1 day' FROM plans").GetRows()
		return len(rows) == 1 && rows[0].GetValues()[0].GetBoolValue()
	}) {
		t.Fatal("setup: plans.history_for was not replaced")
	}
	if !procrunner.Until(consumePatience, func() bool {
		_, res := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey(tn), Sql: "SELECT id FROM usage_d"})
		return len(res.GetRows()) == 0
	}) {
		t.Fatal("usage_d row did not expire after column TTL shortened plan.history_for")
	}
}

func TestTableTTLOverdueStartsWhilePaused(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t, sqlStep("CREATE TABLE pz (id INT64, at TIMESTAMP, PRIMARY KEY (id), INDEX (at), TTL (at))"))
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO pz (id, at) VALUES (1, TIMESTAMP '%s')", base.Add(15*time.Second).Format(time.RFC3339))))
	if !procrunner.Until(consumePatience, func() bool { return len(queryOK(t, cl, "SELECT id FROM pz").GetRows()) == 1 }) {
		t.Fatal("row missing")
	}
	controlled(t, cl, "PAUSE BACKGROUND", true)
	setTTLClock(control, base.Add(24*time.Hour))
	if !procrunner.Until(consumePatience, func() bool { return ttlOldestOverdue(t, s, "pz") > 0 }) {
		t.Fatal("oldest_overdue_seconds = 0 although row is 24h overdue while paused")
	}
}

func TestTableTTLGaugeOfDeletedRowWhilePaused(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t, sqlStep("CREATE TABLE ses (id INT64, at TIMESTAMP, expires TIMESTAMP, raw Nullable(STRING) TTL (at + INTERVAL '1 hour') SET NULL, PRIMARY KEY (id), TTL (expires))"))
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO ses (id, at, expires, raw) VALUES (1, TIMESTAMP '%s', TIMESTAMP '%s', 'a')", base.Format(time.RFC3339), base.Add(15*time.Second).Format(time.RFC3339))))
	setTTLClock(control, base.Add(15*time.Second))
	if !procrunner.Until(consumePatience, func() bool { return ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "ses") >= 1 }) {
		t.Fatal("setup: the row was not deleted")
	}
	controlled(t, cl, "PAUSE BACKGROUND", true)
	setTTLClock(control, base.Add(24*time.Hour))
	if n := len(queryOK(t, cl, "SELECT id FROM ses").GetRows()); n != 0 {
		t.Fatalf("setup: %d rows", n)
	}
	if v := ttlOldestOverdue(t, s, "ses"); v != 0 {
		t.Fatalf("oldest_overdue_seconds = %v on an empty table, want 0", v)
	}
}

func TestTableTTLLinkedRowsExpire(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for _, n := range []int{5000, 45000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			_, _, control, cl := startTTLControlled(t, base)
			cl.execDDL(t,
				sqlStep("CREATE TABLE tgt (id STRING, exp TIMESTAMP, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE src (id STRING, tid STRING, PRIMARY KEY (id), LINK p (tid) TO tgt, TTL (p.exp))"))
			exp := base.Add(24 * time.Hour).Format(time.RFC3339)
			for from := 0; from < n; from += 1000 {
				var a, b []string
				for i := from; i < min(n, from+1000); i++ {
					id := fmt.Sprintf("00000001-0000-4000-8000-%012x", i)
					a = append(a, fmt.Sprintf("('%s', TIMESTAMP '%s')", id, exp))
					b = append(b, fmt.Sprintf("('%s', '%s')", id, id))
				}
				cl.batch(t, sqlStep("INSERT INTO tgt (id, exp) VALUES "+strings.Join(a, ", ")))
				cl.batch(t, sqlStep("INSERT INTO src (id, tid) VALUES "+strings.Join(b, ", ")))
			}
			setTTLClock(control, base.Add(48*time.Hour))
			if !procrunner.Until(consumePatience, func() bool { return len(queryOK(t, cl, "SELECT id FROM src LIMIT 1").GetRows()) == 0 }) {
				t.Fatalf("n=%d: src still has rows 24 h after every deadline", n)
			}
		})
	}
}
