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
			INDEX (received_at)
		) TENANT KEY (ws) SET ttl = received_at + CASE
			WHEN workspace.history_overridden THEN workspace.custom_history_for
			ELSE workspace.plan.history_for
		END`),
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
			LINK policy (policy_id) TO policies ENFORCED
		) TENANT KEY (ws) SET ttl = created_at + policy.keep_for`),
		// Per-row non-ENFORCED link target table (missing target must never expire).
		sqlStep(`CREATE TABLE per_row_soft (
			ws ws_id,
			id INT64,
			policy_id INT64,
			created_at TIMESTAMP,
			PRIMARY KEY (id),
			LINK policy (policy_id) TO policies
		) TENANT KEY (ws) SET ttl = created_at + policy.keep_for`),
	)

	// SHARED plans: 'pro' initially keeps rows for 30 days.
	cl.batch(t, sqlStep("INSERT INTO plans (plan_code, history_for) VALUES ('pro', 30d)"))

	tA, tB, tMissing := ofType("ws_id", "ws_a"), ofType("ws_id", "ws_b"), ofType("ws_id", "ws_miss")
	tAStamp := base.Add(-2 * 24 * time.Hour).Format(time.RFC3339)

	// ws_a uses SHARED plan 'pro'; ws_b overrides custom_history_for = 10 days; ws_miss has NO workspace row.
	cl.batchIn(t, tA,
		sqlStep("INSERT INTO workspaces (ws, plan_code) VALUES ('ws_a', 'pro')"),
		sqlStep(fmt.Sprintf("INSERT INTO usage_details (ws, charge_id, received_at) VALUES ('ws_a', 1, TIMESTAMP '%s')", tAStamp)),
		sqlStep("INSERT INTO policies (ws, policy_id, keep_for) VALUES ('ws_a', 10, 30d)"),
		sqlStep(fmt.Sprintf("INSERT INTO per_row_enf (ws, id, policy_id, created_at) VALUES ('ws_a', 1, 10, TIMESTAMP '%s')", tAStamp)),
		sqlStep(fmt.Sprintf("INSERT INTO per_row_soft (ws, id, policy_id, created_at) VALUES ('ws_a', 1, 10, TIMESTAMP '%s'), ('ws_a', 2, 999, TIMESTAMP '%s')", tAStamp, tAStamp)),
	)
	cl.batchIn(t, tB,
		sqlStep("INSERT INTO workspaces (ws, plan_code, history_overridden, custom_history_for) VALUES ('ws_b', 'pro', TRUE, 10d)"),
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
	cl.batch(t, sqlStep("UPDATE plans SET history_for = 1d WHERE plan_code = 'pro'"))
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
	cl.batchIn(t, tB, sqlStep("UPDATE workspaces SET custom_history_for = 1d WHERE ws = 'ws_b'"))
	if !procrunner.Until(consumePatience, func() bool {
		return countIn(tB, "usage_details") == 0
	}) {
		t.Fatal("ws_b usage_details did not expire after workspace override update")
	}

	// 3. One UPDATE on per-row link target policies.keep_for shrinks to 1d:
	//    - per_row_enf row 1 expires.
	//    - per_row_soft row 1 expires; row 2 (missing policy 999) NEVER expires!
	cl.batchIn(t, tA, sqlStep("UPDATE policies SET keep_for = 1d WHERE policy_id = 10"))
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
			INDEX (at)
		) TENANT KEY (tn) SET ttl = at`),
		sqlStep(`CREATE TABLE hold_skip (
			id INT64,
			at TIMESTAMP,
			days INT64,
			PRIMARY KEY (id)
		) SET ttl = at + CASE WHEN days > 0 THEN 1000d ELSE 0s END`),
		sqlStep(`CREATE TABLE hold_live (
			id INT64,
			at TIMESTAMP,
			PRIMARY KEY (id),
			INDEX (at)
		) SET ttl = at`),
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

	// Seed a skipped row and a live row expiring at base+15s.
	cl.batch(t,
		sqlStep(`INSERT INTO hold_skip (id, at, days) VALUES (1, TIMESTAMP '9999-12-31T00:00:00Z', 1000)`),
		sqlStep(fmt.Sprintf("INSERT INTO hold_live (id, at) VALUES (1, TIMESTAMP '%s')", soon)),
	)
	if !procrunner.Until(consumePatience, func() bool {
		return ttlSkipMetric(t, s, "hold_skip", "value_out_of_range") >= 1
	}) {
		t.Fatalf("hold_skip not yet observed: skip=%v", ttlSkipMetric(t, s, "hold_skip", "value_out_of_range"))
	}
	skipsAtHold := ttlSkipMetric(t, s, "hold_skip", "value_out_of_range")

	// PAUSE BACKGROUND hold: advance clock past soon (base+25s, then base+45s).
	// hold_live must NOT expire; skip count must NOT grow; oldest_overdue MUST keep growing.
	controlled(t, cl, "PAUSE BACKGROUND", true)
	advanceTTLClock(control, 25*time.Second)
	if !procrunner.Until(consumePatience, func() bool {
		return ttlOldestOverdue(t, s, "hold_live") >= 10
	}) {
		t.Fatalf("hold_live oldest_overdue_seconds = %v while paused, want >= 10", ttlOldestOverdue(t, s, "hold_live"))
	}
	overdueAtHold := ttlOldestOverdue(t, s, "hold_live")
	advanceTTLClock(control, 20*time.Second)
	if n := len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()); n != 1 {
		t.Fatalf("hold_live rows while paused = %d, want 1", n)
	}
	if got := ttlSkipMetric(t, s, "hold_skip", "value_out_of_range"); got != skipsAtHold {
		t.Fatalf("hold_skip count changed while paused: %v -> %v", skipsAtHold, got)
	}
	if !procrunner.Until(consumePatience, func() bool {
		return ttlOldestOverdue(t, s, "hold_live") >= overdueAtHold+15
	}) {
		t.Fatalf("oldest_overdue_seconds did not grow while paused: before=%v after=%v", overdueAtHold, ttlOldestOverdue(t, s, "hold_live"))
	}

	// RESUME BACKGROUND -> hold_live expires promptly.
	controlled(t, cl, "RESUME BACKGROUND", true)
	if !procrunner.Until(consumePatience, func() bool {
		return len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()) == 0
	}) {
		t.Fatal("hold_live did not expire after RESUME BACKGROUND")
	}

	// DISK_FULL hold: insert another live row, enter DISK_FULL, advance clock past its deadline.
	later := base.Add(60 * time.Second).Format(time.RFC3339)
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
	skipsBeforeDF := ttlSkipMetric(t, s, "hold_skip", "value_out_of_range")
	advanceTTLClock(control, 25*time.Second)
	if !procrunner.Until(consumePatience, func() bool {
		return ttlOldestOverdue(t, s, "hold_live") >= 10
	}) {
		t.Fatalf("hold_live oldest_overdue_seconds = %v during DISK_FULL, want >= 10", ttlOldestOverdue(t, s, "hold_live"))
	}
	overdueBeforeDF := ttlOldestOverdue(t, s, "hold_live")
	advanceTTLClock(control, 20*time.Second)
	if n := len(queryOK(t, cl, "SELECT id FROM hold_live").GetRows()); n != 1 {
		t.Fatalf("hold_live rows during DISK_FULL = %d, want 1", n)
	}
	if got := ttlSkipMetric(t, s, "hold_skip", "value_out_of_range"); got != skipsBeforeDF {
		t.Fatalf("hold_skip count changed during DISK_FULL: %v -> %v", skipsBeforeDF, got)
	}
	if !procrunner.Until(consumePatience, func() bool {
		return ttlOldestOverdue(t, s, "hold_live") >= overdueBeforeDF+15
	}) {
		t.Fatalf("oldest_overdue_seconds did not grow during DISK_FULL: before=%v after=%v", overdueBeforeDF, ttlOldestOverdue(t, s, "hold_live"))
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
	_, _, _, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep(`CREATE TABLE par_row (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at`),
		sqlStep(`CREATE TABLE par_enf (id INT64, at TIMESTAMP, PRIMARY KEY (id))`),
		sqlStep(`CREATE TABLE chi_enf (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par_enf ENFORCED)`),
	)
	cl.execDDLFails(t, invalidRequest, sqlStep(`CREATE TABLE chi_row (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO par_row ENFORCED)`))
	cl.execDDLFails(t, dependentsExist("LINK", "public.chi_enf.p"), sqlStep(`ALTER TABLE par_enf SET ttl = at`))
}

func TestTableTTLOverdueStartsWhilePaused(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t, sqlStep("CREATE TABLE pz (id INT64, at TIMESTAMP, PRIMARY KEY (id), INDEX (at)) SET ttl = at"))
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO pz (id, at) VALUES (1, TIMESTAMP '%s')", base.Add(15*time.Second).Format(time.RFC3339))))
	if !procrunner.Until(consumePatience, func() bool { return len(queryOK(t, cl, "SELECT id FROM pz").GetRows()) == 1 }) {
		t.Fatal("row missing")
	}
	controlled(t, cl, "PAUSE BACKGROUND", true)
	advanceTTLClock(control, 24*time.Hour)
	if !procrunner.Until(consumePatience, func() bool { return ttlOldestOverdue(t, s, "pz") > 0 }) {
		t.Fatal("oldest_overdue_seconds = 0 although row is 24h overdue while paused")
	}
}

func TestTableTTLGaugeOfDeletedRowWhilePaused(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)
	cl.execDDL(t, sqlStep("CREATE TABLE ses (id INT64, at TIMESTAMP, expires TIMESTAMP, PRIMARY KEY (id)) SET ttl = expires"))
	cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO ses (id, at, expires) VALUES (1, TIMESTAMP '%s', TIMESTAMP '%s')", base.Format(time.RFC3339), base.Add(15*time.Second).Format(time.RFC3339))))
	advanceTTLClock(control, 15*time.Second)
	if !procrunner.Until(consumePatience, func() bool { return ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "ses") >= 1 }) {
		t.Fatal("setup: the row was not deleted")
	}
	controlled(t, cl, "PAUSE BACKGROUND", true)
	advanceTTLClock(control, 24*time.Hour-15*time.Second)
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
				sqlStep("CREATE TABLE src (id STRING, tid STRING, PRIMARY KEY (id), LINK p (tid) TO tgt) SET ttl = p.exp"))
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
			advanceTTLClock(control, 48*time.Hour)
			if !procrunner.Until(consumePatience, func() bool { return len(queryOK(t, cl, "SELECT id FROM src LIMIT 1").GetRows()) == 0 }) {
				t.Fatalf("n=%d: src still has rows 24 h after every deadline", n)
			}
		})
	}
}
