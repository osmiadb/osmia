package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func startTTLControlled(t *testing.T, base time.Time) (*osmiaServer, *process, func(string), *client) {
	t.Helper()
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + base.UTC().Format(time.RFC3339Nano) + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)
	return s, p, control, cl
}

func ttlMetricSum(t *testing.T, s *osmiaServer, name, table string) float64 {
	t.Helper()
	fams := endpointsScrape(t, s)
	series := consumerSeries(fams, name, map[string]string{"table_name": table})
	var total float64
	for _, v := range series {
		total += v
	}
	return total
}

func ttlSkipMetric(t *testing.T, s *osmiaServer, table, reason string) float64 {
	t.Helper()
	fams := endpointsScrape(t, s)
	series := consumerSeries(fams, "osmia_table_ttl_skipped_rows_total", map[string]string{"table_name": table, "reason": reason})
	var total float64
	for _, v := range series {
		total += v
	}
	return total
}

func ttlClearedMetric(t *testing.T, s *osmiaServer, table, col string) float64 {
	t.Helper()
	fams := endpointsScrape(t, s)
	series := consumerSeries(fams, "osmia_table_ttl_cleared_columns_total", map[string]string{"table_name": table, "column_name": col})
	var total float64
	for _, v := range series {
		total += v
	}
	return total
}

func ttlOldestOverdue(t *testing.T, s *osmiaServer, table string) float64 {
	t.Helper()
	fams := endpointsScrape(t, s)
	series := consumerSeries(fams, "osmia_table_ttl_oldest_overdue_seconds", map[string]string{"table_name": table})
	var best float64
	for _, v := range series {
		if v > best {
			best = v
		}
	}
	return best
}

func setTTLClock(control func(string), at time.Time) {
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + at.UTC().Format(time.RFC3339Nano) + `"}`)
}

func TestTableTTLRowColumnSameRowIdempotenceAndMetrics(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, _, control, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep(`CREATE TABLE sessions (
			id INT64,
			expires_at TIMESTAMP,
			note STRING TTL (expires_at - INTERVAL '10 seconds') SET '',
			PRIMARY KEY (id),
			INDEX (expires_at),
			TTL (expires_at)
		)`),
		sqlStep(`CREATE TABLE masks (
			id INT64,
			a_exp TIMESTAMP,
			b_exp TIMESTAMP,
			a INT64 TTL (a_exp) SET 0,
			b INT64 TTL (b_exp) SET 0,
			sum_ab INT64 AS (a + b) STORED,
			PRIMARY KEY (id),
			CHECK (a = b)
		)`),
		// DROP TTL no-op on table without TTL succeeds.
		sqlStep(`CREATE TABLE plain_t (id INT64, PRIMARY KEY (id))`),
		sqlStep(`ALTER TABLE plain_t DROP TTL`),
	)

	// Row 1: expires_at = base+25s (column TTL expires at base+15s, row TTL at base+25s).
	// Row 2: expires_at = base+15s (neither expired at base; jumping to base+15s expires BOTH together!).
	// Row 3: expires_at = base+100s (future row).
	cl.batch(t,
		sqlStep(fmt.Sprintf(`INSERT INTO sessions (id, expires_at, note) VALUES
			(1, TIMESTAMP '%s', 'secret'),
			(2, TIMESTAMP '%s', 'gone'),
			(3, TIMESTAMP '%s', 'keep')`,
			base.Add(25*time.Second).Format(time.RFC3339),
			base.Add(15*time.Second).Format(time.RFC3339),
			base.Add(100*time.Second).Format(time.RFC3339),
		)),
		// masks row 1: both a and b expire at base+15s with CHECK (a = b) -> replaced in one update!
		// masks row 2: already holds replacement values (0, 0) and generated sum_ab=0 -> idempotent no-rewrite!
		sqlStep(fmt.Sprintf(`INSERT INTO masks (id, a_exp, b_exp, a, b) VALUES
			(1, TIMESTAMP '%s', TIMESTAMP '%s', 5, 5),
			(2, TIMESTAMP '%s', TIMESTAMP '%s', 0, 0)`,
			base.Add(15*time.Second).Format(time.RFC3339),
			base.Add(15*time.Second).Format(time.RFC3339),
			base.Add(15*time.Second).Format(time.RFC3339),
			base.Add(15*time.Second).Format(time.RFC3339),
		)),
	)

	// Before any deadline passes, nothing expires.
	setTTLClock(control, base.Add(4*time.Second))
	if n := len(queryOK(t, cl, "SELECT id FROM sessions ORDER BY id").GetRows()); n != 3 {
		t.Fatalf("before deadline sessions rows = %d, want 3", n)
	}

	// Capture tenant_stats baseline before idle-shard TTL runs.
	beforeRows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT tx_commit_count FROM system.tenant_stats WHERE tenant IS NULL")
	var txBefore uint64
	for _, r := range beforeRows {
		txBefore += r.GetValues()[0].GetUint64Value()
	}

	// Advance clock to base+15s on an idle shard (zero client writes):
	// - sessions row 2 is deleted (row TTL wins over column TTL -> deleted=1, note NOT cleared for row 2).
	// - sessions row 1 has note cleared '' -> cleared(note)=1.
	// - sessions row 3 stays intact.
	// - masks row 1 replaces a and b in one update (passes CHECK a=b, recomputes sum_ab=0).
	// - masks row 2 is idempotent no-rewrite (cleared(a)=1, cleared(b)=1 total, NOT 2).
	setTTLClock(control, base.Add(15*time.Second))
	if !procrunner.Until(consumePatience, func() bool {
		sRows := queryOK(t, cl, "SELECT id, note FROM sessions ORDER BY id").GetRows()
		mRows := queryOK(t, cl, "SELECT id, a, b, sum_ab FROM masks ORDER BY id").GetRows()
		return len(sRows) == 2 &&
			sRows[0].GetValues()[0].GetInt64Value() == 1 &&
			sRows[0].GetValues()[1].GetStringValue() == "" &&
			sRows[1].GetValues()[0].GetInt64Value() == 3 &&
			len(mRows) == 2 &&
			mRows[0].GetValues()[1].GetInt64Value() == 0 &&
			mRows[0].GetValues()[3].GetInt64Value() == 0
	}) {
		t.Fatalf("TTL did not apply at base+15s: sessions=%v masks=%v",
			queryOK(t, cl, "SELECT id, note FROM sessions ORDER BY id").GetRows(),
			queryOK(t, cl, "SELECT id, a, b, sum_ab FROM masks ORDER BY id").GetRows())
	}

	if got := ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "sessions"); got != 1 {
		t.Fatalf("sessions deleted_rows_total = %v, want 1", got)
	}
	if got := ttlClearedMetric(t, s, "sessions", "note"); got != 1 {
		t.Fatalf("sessions cleared(note) = %v, want 1 (row TTL must win without clearing row 2)", got)
	}
	if got := ttlClearedMetric(t, s, "masks", "a"); got != 1 {
		t.Fatalf("masks cleared(a) = %v, want 1 (idempotent row 2 must not rewrite)", got)
	}
	if got := ttlClearedMetric(t, s, "masks", "b"); got != 1 {
		t.Fatalf("masks cleared(b) = %v, want 1 (idempotent row 2 must not rewrite)", got)
	}
	if got := ttlOldestOverdue(t, s, "sessions"); got != 0 {
		t.Fatalf("sessions oldest_overdue_seconds = %v, want 0", got)
	}

	// Verify tenant_stats recorded zero commits for table TTL chunks.
	afterRows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT tx_commit_count FROM system.tenant_stats WHERE tenant IS NULL")
	var txAfter uint64
	for _, r := range afterRows {
		txAfter += r.GetValues()[0].GetUint64Value()
	}
	if txAfter != txBefore {
		t.Fatalf("tenant_stats tx_commit_count rose from %d to %d across table TTL chunks, want unchanged", txBefore, txAfter)
	}

	// Idle-shard second expiry: advance clock to base+25s; sessions row 1 disappears with zero client writes.
	setTTLClock(control, base.Add(25*time.Second))
	if !procrunner.Until(consumePatience, func() bool {
		return len(queryOK(t, cl, "SELECT id FROM sessions ORDER BY id").GetRows()) == 1
	}) {
		t.Fatalf("sessions row 1 did not expire on idle shard at base+20s")
	}
	if got := ttlMetricSum(t, s, "osmia_table_ttl_deleted_rows_total", "sessions"); got != 2 {
		t.Fatalf("sessions deleted_rows_total after second expiry = %v, want 2", got)
	}
}

func TestTableTTLSkipReasonsAndWarnLog(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	s, p, control, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep(`CREATE TABLE skip_overflow (
			id INT64,
			at TIMESTAMP,
			days INT64,
			PRIMARY KEY (id),
			TTL (at + CASE WHEN days > 0 THEN INTERVAL '1000 days' ELSE INTERVAL '0 seconds' END)
		)`),
		sqlStep(`CREATE TABLE skip_check (
			id INT64,
			at TIMESTAMP,
			a INT64 TTL (at) SET 0,
			b INT64,
			PRIMARY KEY (id),
			CHECK (a > b)
		)`),
		sqlStep(`CREATE TABLE skip_unique (
			id INT64,
			at TIMESTAMP,
			secret Nullable(STRING) TTL (at) SET NULL,
			key_col INT64 AS (CASE WHEN secret IS NULL THEN 1 ELSE id END) STORED,
			PRIMARY KEY (id),
			UNIQUE (key_col)
		)`),
		sqlStep(`CREATE TABLE skip_divzero (
			id INT64,
			at TIMESTAMP,
			n INT64 TTL (at) SET 0,
			ratio INT64 AS (10 / COALESCE(NULLIF(n, 0), 0)) STORED,
			PRIMARY KEY (id)
		)`),
		sqlStep(`CREATE TABLE skip_notnull (
			id INT64,
			at TIMESTAMP,
			raw STRING TTL (at) SET '{}',
			parsed INT64 AS (CAST(CAST(raw AS JSON)->>'n' AS INT64)) STORED,
			PRIMARY KEY (id)
		)`),
		sqlStep(`CREATE TABLE skip_invalid (
			id INT64,
			at TIMESTAMP,
			raw STRING TTL (at) SET 'bad',
			parsed INT64 AS (CAST(raw AS INT64)) STORED,
			PRIMARY KEY (id)
		)`),
		sqlStep(fmt.Sprintf(`CREATE TABLE skip_sizelimit (
			id INT64,
			at TIMESTAMP,
			s STRING TTL (at) SET '%s',
			big STRING AS (%s) STORED,
			PRIMARY KEY (id)
		)`, strings.Repeat("x", 530*1024), strings.Join(func() []string {
			xs := make([]string, 64)
			for i := range xs {
				xs[i] = "s"
			}
			return xs
		}(), " || "))),
	)

	past := base.Add(-10 * time.Second).Format(time.RFC3339)
	cl.batch(t,
		sqlStep(`INSERT INTO skip_overflow (id, at, days) VALUES (1, TIMESTAMP '9999-12-31T00:00:00Z', 1000)`),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_check (id, at, a, b) VALUES (1, TIMESTAMP '%s', 10, 5)`, past)),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_unique (id, at, secret) VALUES (1, TIMESTAMP '%s', 's1'), (2, TIMESTAMP '%s', 's2')`, past, past)),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_divzero (id, at, n) VALUES (1, TIMESTAMP '%s', 2)`, past)),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_notnull (id, at, raw) VALUES (1, TIMESTAMP '%s', '{"n": 1}')`, past)),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_invalid (id, at, raw) VALUES (1, TIMESTAMP '%s', '42')`, past)),
		sqlStep(fmt.Sprintf(`INSERT INTO skip_sizelimit (id, at, s) VALUES (1, TIMESTAMP '%s', 'a')`, past)),
	)

	wants := []struct {
		table  string
		reason string
	}{
		{"skip_overflow", "value_out_of_range"},
		{"skip_check", "check_violation"},
		{"skip_unique", "unique_violation"},
		{"skip_divzero", "division_by_zero"},
		{"skip_notnull", "not_null_violation"},
		{"skip_invalid", "invalid_value"},
		{"skip_sizelimit", "size_limit_exceeded"},
	}

	if !procrunner.Until(consumePatience, func() bool {
		for _, w := range wants {
			if ttlSkipMetric(t, s, w.table, w.reason) < 1 {
				return false
			}
		}
		return true
	}) {
		for _, w := range wants {
			t.Errorf("skip metric %s/%s = %v, want >= 1", w.table, w.reason, ttlSkipMetric(t, s, w.table, w.reason))
		}
		t.FailNow()
	}

	// oldest_overdue_seconds includes skipped rows.
	if got := ttlOldestOverdue(t, s, "skip_check"); got < 10 {
		t.Fatalf("skip_check oldest_overdue_seconds = %v, want >= 10", got)
	}

	// Warn log table_ttl_row_skipped contains only shard_id, schema_name, table_name, reason (no PK or data values).
	logs := awaitLogLines(t, p, len(wants), eventLine("table_ttl_row_skipped"))
	for _, l := range logs {
		if l.fields["level"] != "warn" {
			t.Errorf("table_ttl_row_skipped level = %q, want warn", l.fields["level"])
		}
		for _, key := range []string{"shard_id", "schema_name", "table_name", "reason"} {
			if l.fields[key] == "" {
				t.Errorf("table_ttl_row_skipped missing field %q: %+v", key, l.fields)
			}
		}
		if strings.Contains(l.text, "secret") || strings.Contains(l.text, "s1") || strings.Contains(l.text, "s2") {
			t.Errorf("table_ttl_row_skipped leaked row value: %s", l.text)
		}
	}

	// Clearing the failing row drops oldest_overdue_seconds back to 0.
	cl.batch(t, sqlStep("DELETE FROM skip_check WHERE id = 1"))
	setTTLClock(control, base.Add(1*time.Second))
	if !procrunner.Until(consumePatience, func() bool {
		return ttlOldestOverdue(t, s, "skip_check") == 0
	}) {
		t.Fatalf("skip_check oldest_overdue_seconds = %v, want 0 after delete", ttlOldestOverdue(t, s, "skip_check"))
	}
}

func TestTableTTLAndDeleteHooksRemainUnimplemented(t *testing.T) {
	parallel(t)
	s := startIn(t, configSingleNode)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep("CREATE QUEUE cleanup (id INT64)"),
		sqlStep("CREATE TABLE hooked (id INT64, at TIMESTAMP, memo Nullable(STRING), PRIMARY KEY (id), ON DELETE EMIT INTO cleanup (id) VALUES (id))"),
		sqlStep("CREATE TABLE ttl_only (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))"),
	)
	for _, sql := range []string{
		"CREATE TABLE tr (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at), ON DELETE EMIT INTO cleanup (id) VALUES (id))",
		"CREATE TABLE tc (id INT64, at TIMESTAMP, note Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id), ON DELETE EMIT INTO cleanup (id) VALUES (id))",
		"ALTER TABLE hooked SET TTL (at)",
		"ALTER TABLE hooked ALTER COLUMN memo SET TTL (at) SET NULL",
		"ALTER TABLE hooked ADD COLUMN extra Nullable(STRING) TTL (at) SET NULL",
	} {
		cl.execDDLFails(t, unimplemented, sqlStep(sql))
	}
	cl.execDDLFails(t, unimplemented,
		sqlStep("CREATE TABLE ttl_same (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))"),
		sqlStep("ALTER TABLE ttl_same ADD ON DELETE h EMIT INTO cleanup (id) VALUES (id)"),
	)
}
