package conformance

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	scaleDMLPadBytes = 512 << 10
	// 140 rows * 512 KiB = 70 MiB, exceeding 64 MiB total data and spanning
	// multiple 4 MiB read and 32 MiB write chunks.
	scaleGlobalRows = 140
	// 70 rows * 512 KiB = 35 MiB per tenant across two distinct tenant shards
	// (70 MiB total across shards).
	scaleTenantRowsEach = 70
	scaleInsertBatch    = 10
)

func tenantlessCommits(t *testing.T, cl *client) uint64 {
	t.Helper()
	m, _ := tenantStatsFor(t, cl, matchTenantlessRow)
	return m["tx_commit_count"]
}

func tenantPairCommits(t *testing.T, cl *client, tnA, tnB string) uint64 {
	t.Helper()
	a, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tnA))
	b, _ := tenantStatsFor(t, cl, matchTenantRow("public.tk_string", tnB))
	return a["tx_commit_count"] + b["tx_commit_count"]
}

func emittedEventsSum(t *testing.T, s *osmiaServer, objName string) float64 {
	t.Helper()
	fams := endpointsScrape(t, s)
	var sum float64
	for _, v := range consumerSeries(fams, "osmia_emitted_events_total", map[string]string{"object_name": objName}) {
		sum += v
	}
	return sum
}

func ttlShardMetric(t *testing.T, s *osmiaServer, metricName, shardID, table string, extra map[string]string) float64 {
	t.Helper()
	labels := map[string]string{
		"shard_id":   shardID,
		"table_name": table,
	}
	for k, v := range extra {
		labels[k] = v
	}
	fams := endpointsScrape(t, s)
	var sum float64
	for _, v := range consumerSeries(fams, metricName, labels) {
		sum += v
	}
	return sum
}

func fencedByShard(t *testing.T, s *osmiaServer) map[string]float64 {
	t.Helper()
	out := make(map[string]float64)
	for _, m := range endpointsScrape(t, s)["osmia_fenced_tenants"].GetMetric() {
		out[endpointsLabels(m)["shard_id"]] = m.GetGauge().GetValue()
	}
	return out
}

func discoverTenantShard(t *testing.T, cl *client, s *osmiaServer, tn string) string {
	t.Helper()
	before := fencedByShard(t, s)
	tok := fenceToken("disc-" + tn)
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(tn),
		FenceToken: tok,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("FENCE TENANT %s: %+v", tn, got)
	}
	after := fencedByShard(t, s)
	found := ""
	for shard, v := range after {
		if v > before[shard] {
			found = shard
			break
		}
	}
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(tn),
		FenceToken: tok,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("UNFENCE TENANT %s: %+v", tn, got)
	}
	if found == "" {
		t.Fatalf("could not identify shard_id for tenant %s: before=%v after=%v", tn, before, after)
	}
	return found
}

func findTwoDistinctShardTenants(t *testing.T, cl *client, s *osmiaServer, prefix string) (tnA, shardA, tnB, shardB string) {
	t.Helper()
	for i := range 64 {
		tn := fmt.Sprintf("%s_%02d", prefix, i)
		shard := discoverTenantShard(t, cl, s, tn)
		if tnA == "" {
			tnA, shardA = tn, shard
			continue
		}
		if shard != shardA {
			return tnA, shardA, tn, shard
		}
	}
	t.Fatalf("did not find two tenants on distinct shards within 64 candidates (first=%s/%s)", tnA, shardA)
	return "", "", "", ""
}

func queryCountInt64(t *testing.T, cl *client, tn, sql string) int64 {
	t.Helper()
	req := &osmiav1.QueryRequest{Sql: sql}
	if tn != "" {
		req.Tenant = tenantKey(tn)
	}
	out, res := queryUnrecorded(t, cl, req)
	if out.code != 0 || len(res.GetRows()) != 1 {
		t.Fatalf("count query %q (tenant=%q) = (%+v, %d rows)", sql, tn, out, len(res.GetRows()))
	}
	return res.GetRows()[0].GetValues()[0].GetInt64Value()
}

func assertQueueExactIDs(t *testing.T, cl *client, tn, queueName string, want []int64) {
	t.Helper()
	req := &osmiav1.QueryRequest{
		Sql: fmt.Sprintf("SELECT id FROM unsettled_events(%s) ORDER BY id", queueName),
	}
	if tn != "" {
		req.Tenant = tenantKey(tn)
	}
	out, res := cl.query(t, req)
	if out.code != 0 {
		t.Fatalf("query unsettled_events(%s) tenant=%q: %+v", queueName, tn, out)
	}
	got := rowInt64s(res.GetRows(), 0)
	if !slices.Equal(got, want) {
		t.Fatalf("unsettled_events(%s) tenant=%q got %d ids (first=%v), want %d ids (first=%v)",
			queueName, tn, len(got), got[:min(len(got), 5)], len(want), want[:min(len(want), 5)])
	}
}

func seqInt64(lo, hi int64) []int64 {
	out := make([]int64, 0, hi-lo+1)
	for i := lo; i <= hi; i++ {
		out = append(out, i)
	}
	return out
}

func seedLargeScaleRows(t *testing.T, cl *client, table, tn string, total int, colExp, rowExp time.Time, padPrefix string) {
	t.Helper()
	basePad := strings.Repeat(padPrefix, scaleDMLPadBytes)
	colExpStr := colExp.UTC().Format(time.RFC3339)
	rowExpStr := rowExp.UTC().Format(time.RFC3339)
	for start := 1; start <= total; start += scaleInsertBatch {
		end := min(start+scaleInsertBatch-1, total)
		steps := make([]*osmiav1.SqlStep, 0, end-start+1)
		for id := start; id <= end; id++ {
			pad := fmt.Sprintf("%s-%04d-%s", padPrefix, id, basePad[:scaleDMLPadBytes-len(padPrefix)-6])
			sql := fmt.Sprintf(
				"INSERT INTO %s (id, note, secret, col_exp, row_exp, pad) VALUES ($p1, 'init', $p2, TIMESTAMP '%s', TIMESTAMP '%s', $p3)",
				table, colExpStr, rowExpStr,
			)
			steps = append(steps, sqlStep(sql, int64Value(int64(id)), stringValue(fmt.Sprintf("sec-%d", id)), stringValue(pad)))
		}
		if tn != "" {
			cl.batchIn(t, tn, steps...)
		} else {
			cl.batch(t, steps...)
		}
	}
}

func TestDMLAndTTLMultiChunkScaleMatrix(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading >64 MiB multi-chunk datasets does not depend on wire encoding"),
		config: DiskOnly("exercises disk-backed multi-chunk DML jobs and table TTL with virtual clock"),
		send:   BatchOnly("exercises StartJob and background table TTL over bulk-loaded tables"),
		large:  true,
		run: func(t *testing.T, _ combination) {
			base := clockT0
			ss := startScaleServerAt(t, t.TempDir(), false, scaleCapNone{}, base)
			cl := ss.cl
			s := ss.s

			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE QUEUE sc_g_del_q (id INT64, note STRING)"),
				sqlStep("CREATE TABLE sc_g (id INT64, note STRING, secret STRING TTL (col_exp) SET 'CLEARED', col_exp TIMESTAMP, row_exp TIMESTAMP, pad STRING, PRIMARY KEY (id), INDEX (col_exp), INDEX (row_exp), TTL (row_exp))"),
				sqlStep("CREATE TABLE sc_g_dst (id INT64, note STRING, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO sc_g_del_q (id, note) VALUES (id, note))"),
				sqlStep("CREATE QUEUE sc_t_del_q (tn tk_string, id INT64, note STRING) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE sc_t (tn tk_string, id INT64, note STRING, secret STRING TTL (col_exp) SET 'CLEARED', col_exp TIMESTAMP, row_exp TIMESTAMP, pad STRING, PRIMARY KEY (id), INDEX (col_exp), INDEX (row_exp), TTL (row_exp)) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE sc_t_dst (tn tk_string, id INT64, note STRING, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO sc_t_del_q (id, note) VALUES (id, note)) TENANT KEY (tn)"),
			)

			tnA, shardA, tnB, shardB := findTwoDistinctShardTenants(t, cl, s, "sc")
			t.Logf("scale matrix shards: meta, global, %s (%s), %s (%s)", shardA, tnA, shardB, tnB)

			gColExp := base.Add(1 * time.Hour)
			gRowExp := base.Add(2 * time.Hour)
			tColExp := base.Add(3 * time.Hour)
			tRowExp := base.Add(4 * time.Hour)

			seedLargeScaleRows(t, cl, "sc_g", "", scaleGlobalRows, gColExp, gRowExp, "g")
			seedLargeScaleRows(t, cl, "sc_t", tnA, scaleTenantRowsEach, tColExp, tRowExp, "a")
			seedLargeScaleRows(t, cl, "sc_t", tnB, scaleTenantRowsEach, tColExp, tRowExp, "b")

			// Global >64 MiB UPDATE spans multiple 4 MiB read chunks.
			commitsBefore := tenantlessCommits(t, cl)
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB UPDATE sc_g SET note = 'g-upd'",
			})
			if out.code != 0 {
				t.Fatalf("global UPDATE StartJob: %+v", out)
			}
			gUpd := waitGlobalJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := gUpd["processed_rows"].GetUint64Value(); got != scaleGlobalRows {
				t.Fatalf("global UPDATE processed_rows = %d, want %d", got, scaleGlobalRows)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantlessCommits(t, cl)-commitsBefore >= 10
			}) {
				t.Fatalf("global UPDATE tenant_stats tx_commit_count delta = %d, want >= 10 chunks for 70 MiB dataset",
					tenantlessCommits(t, cl)-commitsBefore)
			}

			// Global >64 MiB INSERT ... SELECT spans multiple read and write chunks.
			commitsBefore = tenantlessCommits(t, cl)
			out, sj, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB INSERT INTO sc_g_dst (id, note, pad) SELECT id, note, pad FROM sc_g",
			})
			if out.code != 0 {
				t.Fatalf("global INSERT ... SELECT StartJob: %+v", out)
			}
			gIns := waitGlobalJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := gIns["processed_rows"].GetUint64Value(); got != scaleGlobalRows {
				t.Fatalf("global INSERT ... SELECT processed_rows = %d, want %d", got, scaleGlobalRows)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantlessCommits(t, cl)-commitsBefore >= 10
			}) {
				t.Fatalf("global INSERT ... SELECT tenant_stats tx_commit_count delta = %d, want >= 10 chunks",
					tenantlessCommits(t, cl)-commitsBefore)
			}

			// Global >64 MiB DELETE emits exact ON DELETE events for every row.
			commitsBefore = tenantlessCommits(t, cl)
			out, sj, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM sc_g_dst",
			})
			if out.code != 0 {
				t.Fatalf("global DELETE StartJob: %+v", out)
			}
			gDel := waitGlobalJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := gDel["processed_rows"].GetUint64Value(); got != scaleGlobalRows {
				t.Fatalf("global DELETE processed_rows = %d, want %d", got, scaleGlobalRows)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantlessCommits(t, cl)-commitsBefore >= 10
			}) {
				t.Fatalf("global DELETE tenant_stats tx_commit_count delta = %d, want >= 10 chunks",
					tenantlessCommits(t, cl)-commitsBefore)
			}
			if got := queryCountInt64(t, cl, "", "SELECT count(*) FROM sc_g_dst"); got != 0 {
				t.Fatalf("sc_g_dst remaining rows = %d, want 0", got)
			}
			if got := emittedEventsSum(t, s, "sc_g_del_q"); got != scaleGlobalRows {
				t.Fatalf("sc_g_del_q emitted = %v, want %d", got, scaleGlobalRows)
			}
			assertQueueExactIDs(t, cl, "", "sc_g_del_q", seqInt64(1, scaleGlobalRows))

			// Cross-tenant >64 MiB UPDATE, INSERT ... SELECT, and DELETE + ON DELETE across meta, shardA, and shardB.
			tCommitsBefore := tenantPairCommits(t, cl, tnA, tnB)
			out, sj, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT UPDATE sc_t SET note = 'ct-upd'",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant UPDATE StartJob: %+v", out)
			}
			ctUpd := waitCrossTenantJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := ctUpd["processed_rows"].GetUint64Value(); got != 2*scaleTenantRowsEach {
				t.Fatalf("cross-tenant UPDATE processed_rows = %d, want %d", got, 2*scaleTenantRowsEach)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore >= 10
			}) {
				t.Fatalf("cross-tenant UPDATE tenant_stats tx_commit_count delta = %d, want >= 10 chunks",
					tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore)
			}

			tCommitsBefore = tenantPairCommits(t, cl, tnA, tnB)
			out, sj, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT INSERT INTO sc_t_dst (tn, id, note, pad) SELECT tn, id, note, pad FROM sc_t",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant INSERT ... SELECT StartJob: %+v", out)
			}
			ctIns := waitCrossTenantJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := ctIns["processed_rows"].GetUint64Value(); got != 2*scaleTenantRowsEach {
				t.Fatalf("cross-tenant INSERT ... SELECT processed_rows = %d, want %d", got, 2*scaleTenantRowsEach)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore >= 10
			}) {
				t.Fatalf("cross-tenant INSERT ... SELECT tenant_stats tx_commit_count delta = %d, want >= 10 chunks",
					tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore)
			}

			tCommitsBefore = tenantPairCommits(t, cl, tnA, tnB)
			out, sj, _ = startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM sc_t_dst",
			})
			if out.code != 0 {
				t.Fatalf("cross-tenant DELETE StartJob: %+v", out)
			}
			ctDel := waitCrossTenantJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := ctDel["processed_rows"].GetUint64Value(); got != 2*scaleTenantRowsEach {
				t.Fatalf("cross-tenant DELETE processed_rows = %d, want %d", got, 2*scaleTenantRowsEach)
			}
			if !procrunner.Until(consumePatience, func() bool {
				return tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore >= 10
			}) {
				t.Fatalf("cross-tenant DELETE tenant_stats tx_commit_count delta = %d, want >= 10 chunks",
					tenantPairCommits(t, cl, tnA, tnB)-tCommitsBefore)
			}
			if got := emittedEventsSum(t, s, "sc_t_del_q"); got != 2*scaleTenantRowsEach {
				t.Fatalf("sc_t_del_q emitted = %v, want %d", got, 2*scaleTenantRowsEach)
			}
			assertQueueExactIDs(t, cl, tnA, "sc_t_del_q", seqInt64(1, scaleTenantRowsEach))
			assertQueueExactIDs(t, cl, tnB, "sc_t_del_q", seqInt64(1, scaleTenantRowsEach))

			// Verify meta coordinated all 3 cross-tenant jobs.
			if got := consumerSeries(endpointsScrape(t, s), "osmia_jobs", map[string]string{"shard_id": "meta", "state": "SUCCEEDED"})[""]; got < 3 {
				t.Fatalf("osmia_jobs{shard_id=meta,state=SUCCEEDED} = %v, want >= 3", got)
			}

			// Global >64 MiB Column TTL then Row TTL.
			ss.clk.stepToward(2*time.Hour, gColExp.Add(5*time.Minute))
			if !procrunner.Until(consumePatience, func() bool {
				return ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", "global", "sc_g", map[string]string{"column_name": "secret"}) == scaleGlobalRows
			}) {
				t.Fatalf("sc_g column TTL cleared = %v, want %d",
					ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", "global", "sc_g", map[string]string{"column_name": "secret"}),
					scaleGlobalRows)
			}
			if got := queryCountInt64(t, cl, "", "SELECT count(*) FROM sc_g WHERE secret = 'CLEARED'"); got != scaleGlobalRows {
				t.Fatalf("sc_g cleared rows = %d, want %d", got, scaleGlobalRows)
			}

			ss.clk.stepToward(2*time.Hour, gRowExp.Add(5*time.Minute))
			if !procrunner.Until(consumePatience, func() bool {
				return ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", "global", "sc_g", nil) == scaleGlobalRows
			}) {
				t.Fatalf("sc_g row TTL deleted = %v, want %d",
					ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", "global", "sc_g", nil),
					scaleGlobalRows)
			}
			if got := queryCountInt64(t, cl, "", "SELECT count(*) FROM sc_g"); got != 0 {
				t.Fatalf("sc_g remaining rows after row TTL = %d, want 0", got)
			}

			// Cross-shard >64 MiB Column TTL then Row TTL across shardA and shardB.
			ss.clk.stepToward(2*time.Hour, tColExp.Add(5*time.Minute))
			if !procrunner.Until(consumePatience, func() bool {
				a := ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", shardA, "sc_t", map[string]string{"column_name": "secret"})
				b := ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", shardB, "sc_t", map[string]string{"column_name": "secret"})
				return a == scaleTenantRowsEach && b == scaleTenantRowsEach
			}) {
				t.Fatalf("sc_t column TTL cleared = (%s:%v, %s:%v), want (%d, %d)",
					shardA, ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", shardA, "sc_t", map[string]string{"column_name": "secret"}),
					shardB, ttlShardMetric(t, s, "osmia_table_ttl_cleared_columns_total", shardB, "sc_t", map[string]string{"column_name": "secret"}),
					scaleTenantRowsEach, scaleTenantRowsEach)
			}

			ss.clk.stepToward(2*time.Hour, tRowExp.Add(5*time.Minute))
			if !procrunner.Until(consumePatience, func() bool {
				a := ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", shardA, "sc_t", nil)
				b := ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", shardB, "sc_t", nil)
				return a == scaleTenantRowsEach && b == scaleTenantRowsEach
			}) {
				t.Fatalf("sc_t row TTL deleted = (%s:%v, %s:%v), want (%d, %d)",
					shardA, ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", shardA, "sc_t", nil),
					shardB, ttlShardMetric(t, s, "osmia_table_ttl_deleted_rows_total", shardB, "sc_t", nil),
					scaleTenantRowsEach, scaleTenantRowsEach)
			}
			for _, tn := range []string{tnA, tnB} {
				if got := queryCountInt64(t, cl, tn, "SELECT count(*) FROM sc_t"); got != 0 {
					t.Fatalf("sc_t tenant %s remaining rows after row TTL = %d, want 0", tn, got)
				}
			}

			ss.stopped(t)
		},
	})
}

func TestDMLAndTTLMultiChunkScaleBackupRestoreClone(t *testing.T) {
	parallel(t)
	bdir := t.TempDir()
	frozenBdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE bk_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE bk_g (id INT64, note STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE bk_done (id INT64, note STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE bk_kill (id INT64, note STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE QUEUE bk_del_q (tn tk_string, id INT64) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE bk_ct (tn tk_string, id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO bk_del_q (id) VALUES (id)) TENANT KEY (tn)"),
	)
	cl.batchIn(t, "ta",
		sqlStep("INSERT INTO bk_t (id, note) VALUES (1, 'old'), (2, 'old'), (3, 'old'), (4, 'old')"),
		sqlStep("INSERT INTO bk_ct (id, note) VALUES (1, 'c'), (2, 'c'), (3, 'c')"),
	)
	cl.batchIn(t, "tb",
		sqlStep("INSERT INTO bk_ct (id, note) VALUES (4, 'c'), (5, 'c'), (6, 'c')"),
	)
	cl.batch(t,
		sqlStep("INSERT INTO bk_g (id, note) VALUES (1, 'g0'), (2, 'g0'), (3, 'g0'), (4, 'g0')"),
		sqlStep("INSERT INTO bk_done (id, note) VALUES (1, 'd0'), (2, 'd0')"),
		sqlStep("INSERT INTO bk_kill (id, note) VALUES (1, 'k0'), (2, 'k0')"),
	)
	waitAllBasesPresent(t, bdir, 10)

	control := func(c *client, tn, sql string) (*osmiav1.ControlJobResponse, outcome) {
		t.Helper()
		req := &osmiav1.ControlJobRequest{Sql: sql}
		if tn != "" {
			req.Tenant = tenantKey(tn)
		}
		res, cerr := c.db.ControlJob(t.Context(), req)
		return res, outcomeOf(t, "ControlJob", res, cerr)
	}
	startJob := func(tn, sql string) string {
		t.Helper()
		req := &osmiav1.StartJobRequest{Sql: sql}
		if tn != "" {
			req.Tenant = tenantKey(tn)
		}
		out, res, _ := startJobWithHeaders(t, cl, req)
		if out.code != 0 || res.GetJobId() == "" {
			t.Fatalf("StartJob %q (tenant=%q) = (%+v, %+v)", sql, tn, out, res)
		}
		return res.GetJobId()
	}

	// Keep one SUCCEEDED and one KILLED DML job to confirm terminal states stay unchanged.
	doneID := startJob("", "START JOB UPDATE bk_done SET note = 'done'")
	waitGlobalJobState(t, cl, doneID, "SUCCEEDED")
	controlled(t, cl, "PAUSE BACKGROUND", true)
	killedID := startJob("", "START JOB UPDATE bk_kill SET note = 'killed'")
	if res, out := control(cl, "", "KILL JOB '"+killedID+"'"); out.code != 0 || res.GetState() != "KILLED" || !res.GetChanged() {
		t.Fatalf("KILL JOB = (%+v, %+v)", res, out)
	}

	// Register in-flight single-tenant, global, and cross-tenant DML jobs in RUNNING state.
	singleID := startJob("ta", "START JOB UPDATE bk_t SET note = 't-after'")
	globalID := startJob("", "START JOB UPDATE bk_g SET note = 'g-after'")
	crossID := startJob("", "START JOB CROSS TENANT DELETE FROM bk_ct")

	clk.step(2 * time.Second)
	waitShippedPast(t, bdir, t0.Add(time.Second))

	cloneDir := filepath.Join(t.TempDir(), "clone")
	if cr := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir}, nil, ""); cr.code != 0 {
		t.Fatalf("osmia clone exit = %d, stderr = %q", cr.code, cr.stderr)
	}

	copyBackupDir(t, bdir, frozenBdir)
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	restoreDir := filepath.Join(t.TempDir(), "restore")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--data-dir", restoreDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore exit = %d, stderr = %q", r.code, r.stderr)
	}
	quiesceDir := filepath.Join(t.TempDir(), "restore-quiesce")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--quiesce", "--data-dir", quiesceDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore --quiesce exit = %d, stderr = %q", r.code, r.stderr)
	}

	for _, tc := range []struct {
		name           string
		dataDir        string
		bootBgPaused   bool
		resumeBgVerify bool
	}{
		// Source had PAUSE BACKGROUND active when the backup cut occurred, so
		// restore preserves background_paused=true; restore_quiesce and clone
		// explicitly start quiesced.
		{name: "restore", dataDir: restoreDir, bootBgPaused: true, resumeBgVerify: true},
		{name: "restore_quiesce", dataDir: quiesceDir, bootBgPaused: true, resumeBgVerify: true},
		{name: "clone", dataDir: cloneDir, bootBgPaused: true, resumeBgVerify: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", tc.dataDir}, nil))
			rcl := newClient(t, rs, entryGRPC)
			waitServerBackgroundPaused(t, rs, rcl, tc.bootBgPaused)

			assertUntouched := func(phase string) {
				t.Helper()
				procrunner.AssertQuietFor(t, time.Second, "DML job ran while "+phase, func() bool {
					return queryCountInt64(t, rcl, "ta", "SELECT count(*) FROM bk_t WHERE note = 't-after'") == 0 &&
						queryCountInt64(t, rcl, "", "SELECT count(*) FROM bk_g WHERE note = 'g-after'") == 0 &&
						queryCountInt64(t, rcl, "ta", "SELECT count(*) FROM bk_ct") == 3 &&
						queryCountInt64(t, rcl, "tb", "SELECT count(*) FROM bk_ct") == 3
				})
			}
			assertUntouched("booted PAUSED")

			for _, j := range []struct {
				label, tn, id string
			}{
				{"single", "ta", singleID},
				{"global", "", globalID},
				{"cross", "", crossID},
			} {
				if res, out := control(rcl, j.tn, "PAUSE JOB '"+j.id+"'"); out.code != 0 || res.GetState() != "PAUSED" || res.GetChanged() {
					t.Fatalf("%s PAUSE on boot = (%+v, %+v), want PAUSED changed=false", j.label, res, out)
				}
			}
			if res, out := control(rcl, "", "RESUME JOB '"+doneID+"'"); out.code != 0 || res.GetState() != "SUCCEEDED" || res.GetChanged() {
				t.Fatalf("terminal SUCCEEDED check = (%+v, %+v)", res, out)
			}
			if res, out := control(rcl, "", "KILL JOB '"+killedID+"'"); out.code != 0 || res.GetState() != "KILLED" || res.GetChanged() {
				t.Fatalf("terminal KILLED check = (%+v, %+v)", res, out)
			}
			if _, out := control(rcl, "", "PAUSE JOB '"+killedID+"'"); out.code != connect.CodeFailedPrecondition || out.reason != "INVALID_STATE" {
				t.Fatalf("PAUSE on KILLED job = %+v, want INVALID_STATE", out)
			}

			if tc.resumeBgVerify {
				controlled(t, rcl, "RESUME BACKGROUND", true)
				waitServerBackgroundPaused(t, rs, rcl, false)
				assertUntouched("background resumed before RESUME JOB")
			}

			for _, j := range []struct {
				label, tn, id string
			}{
				{"single", "ta", singleID},
				{"global", "", globalID},
				{"cross", "", crossID},
			} {
				if res, out := control(rcl, j.tn, "RESUME JOB '"+j.id+"'"); out.code != 0 || res.GetState() != "RUNNING" || !res.GetChanged() {
					t.Fatalf("%s RESUME = (%+v, %+v), want RUNNING changed=true", j.label, res, out)
				}
			}

			if got, _ := waitTenantJobState(t, rcl, "ta", "", singleID, "SUCCEEDED"); got != 4 {
				t.Fatalf("single job processed_rows = %d, want 4", got)
			}
			if got := waitGlobalJobState(t, rcl, globalID, "SUCCEEDED")["processed_rows"].GetUint64Value(); got != 4 {
				t.Fatalf("global job processed_rows = %d, want 4", got)
			}
			if got := waitCrossTenantJobState(t, rcl, crossID, "SUCCEEDED")["processed_rows"].GetUint64Value(); got != 6 {
				t.Fatalf("cross job processed_rows = %d, want 6", got)
			}
			if got := queryCountInt64(t, rcl, "ta", "SELECT count(*) FROM bk_t WHERE note = 't-after'"); got != 4 {
				t.Fatalf("bk_t updated rows = %d, want 4", got)
			}
			if got := queryCountInt64(t, rcl, "", "SELECT count(*) FROM bk_g WHERE note = 'g-after'"); got != 4 {
				t.Fatalf("bk_g updated rows = %d, want 4", got)
			}
			if got := queryCountInt64(t, rcl, "ta", "SELECT count(*) FROM bk_ct"); got != 0 {
				t.Fatalf("bk_ct ta rows = %d, want 0", got)
			}
			if got := queryCountInt64(t, rcl, "tb", "SELECT count(*) FROM bk_ct"); got != 0 {
				t.Fatalf("bk_ct tb rows = %d, want 0", got)
			}
			assertQueueExactIDs(t, rcl, "ta", "bk_del_q", []int64{1, 2, 3})
			assertQueueExactIDs(t, rcl, "tb", "bk_del_q", []int64{4, 5, 6})

			if code := rs.stop(t); code != 0 {
				t.Fatalf("%s server exit = %d, want 0", tc.name, code)
			}
		})
	}
}

func TestDMLAndTTLMultiChunkScaleReplaceNoOnDeleteEmit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises FENCE TENANT + PURGE TENANT FORCE + INSERT/UPDATE + UNFENCE TENANT"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE QUEUE rep_del_q (tn tk_string, id INT64, note STRING) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE rep_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO rep_del_q (id, note) VALUES (id, note)) TENANT KEY (tn)"),
			)
			cl.batchIn(t, "a",
				sqlStep("INSERT INTO rep_t (id, note) VALUES (1, 'old1'), (2, 'old2'), (3, 'old3')"),
			)
			cl.batchIn(t, "b",
				sqlStep("INSERT INTO rep_t (id, note) VALUES (1, 'b1'), (2, 'b2')"),
			)

			// Non-vacuous control: ordinary DELETE emits one ON DELETE event.
			beforeDel := emittedEventsSum(t, s, "rep_del_q")
			cl.batchIn(t, "a", sqlStep("DELETE FROM rep_t WHERE id = 1"))
			if got := emittedEventsSum(t, s, "rep_del_q") - beforeDel; got != 1 {
				t.Fatalf("ordinary DELETE emitted %v events, want 1", got)
			}
			assertQueueExactIDs(t, cl, "a", "rep_del_q", []int64{1})

			// Server-side tenant replacement sequence: FENCE + PURGE FORCE, INSERT/UPDATE, UNFENCE.
			beforeReplace := emittedEventsSum(t, s, "rep_del_q")
			tok := fenceToken("rep-a")
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("PURGE TENANT FORCE")},
			}); got.code != 0 {
				t.Fatalf("FENCE + PURGE TENANT FORCE: %+v", got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO rep_t (id, note) VALUES (10, 'new10'), (11, 'new11')"),
					sqlStep("UPDATE rep_t SET note = 'new11-upd' WHERE id = 11"),
				},
			}); got.code != 0 {
				t.Fatalf("replacement INSERT/UPDATE: %+v", got)
			}
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("a"),
				FenceToken: tok,
				Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
			}); got.code != 0 {
				t.Fatalf("UNFENCE TENANT: %+v", got)
			}

			if got := emittedEventsSum(t, s, "rep_del_q") - beforeReplace; got != 0 {
				t.Fatalf("tenant replacement emitted %v ON DELETE events, want 0", got)
			}
			for _, view := range []string{"unsettled_events(rep_del_q)", "scheduled_events(rep_del_q)", "dead_letters(rep_del_q)"} {
				if got := queryCountInt64(t, cl, "a", "SELECT count(*) FROM "+view); got != 0 {
					t.Fatalf("%s for tenant a = %d, want 0", view, got)
				}
			}
			_, rowsA := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Tenant: tenantKey("a"),
				Sql:    "SELECT id, note FROM rep_t ORDER BY id",
			})
			if len(rowsA) != 2 || rowsA[0]["id"].GetInt64Value() != 10 || rowsA[0]["note"].GetStringValue() != "new10" ||
				rowsA[1]["id"].GetInt64Value() != 11 || rowsA[1]["note"].GetStringValue() != "new11-upd" {
				t.Fatalf("tenant a rows after replacement = %+v", rowsA)
			}
			if got := queryCountInt64(t, cl, "b", "SELECT count(*) FROM rep_t"); got != 2 {
				t.Fatalf("tenant b rows = %d, want 2", got)
			}
		},
	})
}

func TestDMLAndTTLMultiChunkScaleCLIHTTPGRPCParity(t *testing.T) {
	parallel(t)
	s := startIn(t, configSingleNode)
	grpcCl := newClient(t, s, entryGRPC)
	httpCl := newClient(t, s, entryHTTPJSON)

	grpcCl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE par_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE par_g (id INT64, note STRING, PRIMARY KEY (id))"),
	)
	grpcCl.batchIn(t, "p1", sqlStep("INSERT INTO par_t (id, note) VALUES (1, 'a'), (2, 'b')"))
	grpcCl.batch(t, sqlStep("INSERT INTO par_g (id, note) VALUES (1, 'g1'), (2, 'g2')"))

	controlled(t, grpcCl, "PAUSE BACKGROUND", true)

	// Submit via gRPC, inspect via HTTP/JSON and CLI, pause via CLI, resume via HTTP/JSON, kill via gRPC, wait via CLI.
	out, sj1, _ := startJobWithHeaders(t, grpcCl, &osmiav1.StartJobRequest{
		Tenant: tenantKey("p1"),
		Sql:    "START JOB UPDATE par_t SET note = 'grpc-job'",
	})
	if out.code != 0 {
		t.Fatalf("gRPC StartJob: %+v", out)
	}
	jid1 := sj1.GetJobId()

	if st := queryJobIDs(t, httpCl, "p1", "", "SELECT * FROM system.jobs")[jid1]["state"].GetStringValue(); st != "RUNNING" {
		t.Fatalf("HTTP system.jobs state for %s = %q, want RUNNING", jid1, st)
	}
	cliList := runCLI(t, []string{"jobs", "--addr", s.addr, "--tenant", "tk_string:p1", "--format", "json"}, nil, "")
	cliList.wantExit(t, 0)
	recs := cliList.jsonRecords(t)
	if len(recs) != 1 || recs[0]["id"] != jid1 || recs[0]["state"] != "RUNNING" {
		t.Fatalf("CLI jobs list = %v, want [%s RUNNING]", recs, jid1)
	}

	pauseCLI := runCLI(t, []string{"sql", "--addr", s.addr, "--tenant", "tk_string:p1", "-c", fmt.Sprintf("PAUSE JOB '%s'", jid1)}, nil, "")
	pauseCLI.wantExit(t, 0)
	if st := queryJobIDs(t, grpcCl, "p1", "", "SELECT * FROM system.jobs")[jid1]["state"].GetStringValue(); st != "PAUSED" {
		t.Fatalf("gRPC state after CLI PAUSE = %q, want PAUSED", st)
	}

	resH, errH := httpCl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("p1"),
		Sql:    fmt.Sprintf("RESUME JOB '%s'", jid1),
	})
	if got := record(t, "HTTP RESUME", resH, errH); got.code != 0 || resH.GetState() != "RUNNING" {
		t.Fatalf("HTTP RESUME = (%+v, %+v)", resH, got)
	}

	resG, errG := grpcCl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Tenant: tenantKey("p1"),
		Sql:    fmt.Sprintf("KILL JOB '%s'", jid1),
	})
	if got := record(t, "gRPC KILL", resG, errG); got.code != 0 || resG.GetState() != "KILLED" {
		t.Fatalf("gRPC KILL = (%+v, %+v)", resG, got)
	}

	waitKill := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--tenant", "tk_string:p1", "--format", "json", jid1}, nil, "")
	waitKill.wantExit(t, 1)
	if kRecs := waitKill.jsonRecords(t); len(kRecs) != 1 || kRecs[0]["id"] != jid1 || kRecs[0]["state"] != "KILLED" {
		t.Fatalf("CLI jobs wait killed = %v", kRecs)
	}

	// Submit global DML job via CLI, verify via HTTP and gRPC, resume background, wait via CLI.
	startCLI := runCLI(t, []string{"sql", "--addr", s.addr, "--format", "table", "-c", "START JOB UPDATE par_g SET note = 'cli-done'"}, nil, "")
	startCLI.wantExit(t, 0)
	jid2, ok := strings.CutPrefix(strings.TrimSpace(startCLI.stdout), "START JOB ")
	if !ok || jid2 == "" {
		t.Fatalf("unexpected CLI START JOB output: %q", startCLI.stdout)
	}

	controlled(t, httpCl, "RESUME BACKGROUND", true)
	waitOK := runCLI(t, []string{"jobs", "wait", "--addr", s.addr, "--format", "json", jid2}, nil, "")
	waitOK.wantExit(t, 0)
	if okRecs := waitOK.jsonRecords(t); len(okRecs) != 1 || okRecs[0]["id"] != jid2 || okRecs[0]["state"] != "SUCCEEDED" {
		t.Fatalf("CLI jobs wait succeeded = %v", okRecs)
	}
	for label, cl := range map[string]*client{"gRPC": grpcCl, "HTTP": httpCl} {
		if got := queryCountInt64(t, cl, "", "SELECT count(*) FROM par_g WHERE note = 'cli-done'"); got != 2 {
			t.Fatalf("%s par_g updated rows = %d, want 2", label, got)
		}
	}
}
