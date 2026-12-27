package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestOnDeleteEmitOnlineAndBackgroundAddHook(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises StartJob, ControlJob, and Pause/Resume Background RPCs"),
		run: func(t *testing.T, c combination) {
			base := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
			recordServerConfig(t, c.configuration)
			args := []string{"--listen", listenAnyPort}
			switch c.configuration {
			case configInMemory:
				args = append(args, "--in-memory")
			case configSingleNode:
				args = append(args, "--data-dir", t.TempDir())
			case configHighAvailability:
				t.Fatalf("unsupported configuration %q", c.configuration)
			default:
				t.Fatalf("unsupported configuration %q", c.configuration)
			}
			proc, control := startControlled(t, args)
			setTTLClock(control, base)
			control(`{"op":"resume"}`)
			s := awaitServer(t, proc)
			cl := newClient(t, s, c.entryPoint)

			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE QUEUE g_q (id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad'))"),
				sqlStep("CREATE QUEUE g_tmp_q (id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad'))"),
				sqlStep("CREATE QUEUE g_kill_q (id INT64)"),
				sqlStep("CREATE QUEUE g_drop_q (id INT64)"),
				sqlStep("CREATE TABLE g_t (id INT64, body Nullable(STRING), at TIMESTAMP, note Nullable(STRING) TTL (at) SET 'bad', PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE g_fail (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE g_kill (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE g_drop (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE QUEUE t_q (tn tk_string, id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad')) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE t_t (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			cl.batch(t,
				sqlStep(fmt.Sprintf("INSERT INTO g_t (id, body, at, note) VALUES (1, 'ok', TIMESTAMP '%s', 'init')", base.Add(10*time.Second).Format(time.RFC3339))),
				sqlStep("INSERT INTO g_t (id, body, at, note) VALUES (2, 'ok', TIMESTAMP '2099-01-01T00:00:00Z', 'keep')"),
				sqlStep("INSERT INTO g_fail (id, body) VALUES (1, 'bad')"),
				sqlStep("INSERT INTO g_kill (id) VALUES (1)"),
				sqlStep("INSERT INTO g_drop (id) VALUES (1)"),
			)
			for _, tn := range []string{"t1", "t2"} {
				cl.batchIn(t, tn,
					sqlStep("INSERT INTO t_t (id, body) VALUES (1, 'ok'), (2, 'ok')"),
				)
			}

			// StageWriteOnly behavior while background is paused:
			// hidden from system.on_delete_emits, validates foreground writes and
			// Column TTL immediately, does NOT emit on DELETE yet, and blocks
			// DROP ON DELETE / DROP QUEUE.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND = %+v", got)
			}
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE g_t ADD ON DELETE h_wo EMIT INTO g_q (id, body) VALUES (id, note)",
			})
			if out.code != 0 || sj.GetJobId() == "" {
				t.Fatalf("StartJob ADD ON DELETE on g_t = (%+v, %+v)", out, sj)
			}
			// Hidden from system.on_delete_emits during WRITE_ONLY.
			vis := queryOK(t, cl, "SELECT hook_name FROM system.on_delete_emits WHERE table_name = 'g_t'")
			if len(vis.GetRows()) != 0 {
				t.Fatalf("StageWriteOnly hook leaked into system.on_delete_emits: %+v", vis.GetRows())
			}
			// Foreground INSERT fails immediately against StageWriteOnly hook.
			cl.fails(t, failure{
				code:   connect.CodeFailedPrecondition,
				reason: "CHECK_VIOLATION",
				metadata: map[string]string{
					"constraint": "body_ok",
					"objectName": "public.g_t",
					"objectType": "TABLE",
					"onDelete":   "h_wo",
					"target":     "public.g_q",
				},
			},
				sqlStep("INSERT INTO g_t (id, body, at, note) VALUES (3, 'ok', TIMESTAMP '2099-01-01T00:00:00Z', 'bad')"))
			// Foreground DELETE before PUBLIC emits nothing.
			cl.batch(t, sqlStep("DELETE FROM g_t WHERE id = 2"))
			if got := countQueue(t, cl, "g_q"); got != 0 {
				t.Fatalf("DELETE before PUBLIC emitted %d events to g_q, want 0", got)
			}
			// DROP ON DELETE and DROP QUEUE are blocked while StageWriteOnly hook is pending.
			_, dropHookErr := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
				Statements: []*osmiav1.SqlStep{sqlStep("ALTER TABLE g_t DROP ON DELETE h_wo")},
			})
			if dropHookOut := outcomeOf(t, "ExecuteCatalogTx", nil, dropHookErr); dropHookOut.code != connect.CodeFailedPrecondition || dropHookOut.reason != "JOB_IN_PROGRESS" || dropHookOut.metadata["jobId"] != sj.GetJobId() {
				t.Fatalf("DROP ON DELETE during pending ADD = %+v, want FAILED_PRECONDITION JOB_IN_PROGRESS jobId=%s", dropHookOut, sj.GetJobId())
			}
			cl.execDDLFails(t, failure{
				code:   connect.CodeFailedPrecondition,
				reason: "DEPENDENTS_EXIST",
				metadata: map[string]string{
					"objectName": "public.g_t",
					"objectType": "TABLE",
				},
			},
				sqlStep("DROP QUEUE g_q"))
			// KILL JOB removes StageWriteOnly hook and IncomingDeleteHook cleanly.
			killOut, killSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE g_kill ADD ON DELETE h_k EMIT INTO g_kill_q (id) VALUES (id)",
			})
			if killOut.code != 0 {
				t.Fatalf("StartJob ADD ON DELETE g_kill = %+v", killOut)
			}
			if _, kerr := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + killSJ.GetJobId() + "'"}); kerr != nil {
				t.Fatalf("KILL JOB ADD ON DELETE: %v", kerr)
			}
			cl.execDDL(t, sqlStep("DROP QUEUE g_kill_q"))

			// DROP TABLE CASCADE cleans up pending ADD ON DELETE and IncomingDeleteHook.
			dropOut, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE g_drop ADD ON DELETE h_d EMIT INTO g_drop_q (id) VALUES (id)",
			})
			if dropOut.code != 0 {
				t.Fatalf("StartJob ADD ON DELETE g_drop = %+v", dropOut)
			}
			cl.execDDL(t, sqlStep("DROP TABLE g_drop CASCADE"), sqlStep("DROP QUEUE g_drop_q"))

			// Resume background: g_t fails Column TTL validation on row 1 (leaving note='init')
			// and finishes validating h_wo cleanly; g_fail transitions to FAILED.
			setTTLClock(control, base.Add(20*time.Second))
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND = %+v", got)
			}
			if !procrunner.Until(consumePatience, func() bool {
				out, res := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
					Sql: "SELECT state, error_reason, error FROM system.jobs WHERE id = '" + sj.GetJobId() + "'",
				})
				if out.code != 0 || len(res.GetRows()) != 1 {
					return false
				}
				vals := res.GetRows()[0].GetValues()
				st := vals[0].GetStringValue()
				if st == "FAILED" || st == "KILLED" {
					t.Fatalf("g_t ADD ON DELETE job unexpectedly %s: reason=%q error=%q", st, vals[1].GetStringValue(), vals[2].GetStringValue())
				}
				return st == "SUCCEEDED"
			}) {
				t.Fatalf("job %s (g_t) did not reach SUCCEEDED", sj.GetJobId())
			}
			if !procrunner.Until(consumePatience, func() bool {
				return ttlSkipMetric(t, s, "g_t", "check_violation") >= 1
			}) {
				t.Fatalf("g_t Column TTL did not skip against hook (skip=%v)", ttlSkipMetric(t, s, "g_t", "check_violation"))
			}
			vis = queryOK(t, cl, "SELECT hook_name FROM system.on_delete_emits WHERE table_name = 'g_t'")
			if len(vis.GetRows()) != 1 || vis.GetRows()[0].GetValues()[0].GetStringValue() != "h_wo" {
				t.Fatalf("system.on_delete_emits after PUBLIC = %+v, want [h_wo]", vis.GetRows())
			}
			// Subsequent DELETE emits the newly PUBLIC hook.
			cl.batch(t, sqlStep("DELETE FROM g_t WHERE id = 1"))
			if got := countQueue(t, cl, "g_q"); got != 1 {
				t.Fatalf("DELETE after PUBLIC emitted %d events, want 1", got)
			}

			// Failing online ADD ON DELETE transitions to FAILED and removes StageWriteOnly hook + IncomingDeleteHook.
			failOut, failSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE g_fail ADD ON DELETE h_fail EMIT INTO g_tmp_q (id, body) VALUES (id, body)",
			})
			if failOut.code != 0 {
				t.Fatalf("StartJob failing ADD ON DELETE = %+v", failOut)
			}
			waitJobState(t, cl, failSJ.GetJobId(), "FAILED")
			_, jrows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Sql: "SELECT error_reason FROM system.jobs WHERE id = '" + failSJ.GetJobId() + "'",
			})
			if len(jrows) != 1 || jrows[0]["error_reason"].GetStringValue() != "CHECK_VIOLATION" {
				t.Fatalf("failed ADD ON DELETE reason = %+v, want CHECK_VIOLATION", jrows)
			}
			// Target queue can now be dropped because IncomingDeleteHook was cleaned up.
			cl.execDDL(t, sqlStep("DROP QUEUE g_tmp_q"))

			// Multi-shard tenant table online ADD ON DELETE succeeds across shards and emits on DELETE.
			tOut, tSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE t_t ADD ON DELETE h_t EMIT INTO t_q (id, body) VALUES (id, body)",
			})
			if tOut.code != 0 {
				t.Fatalf("StartJob tenant ADD ON DELETE = %+v", tOut)
			}
			waitJobState(t, cl, tSJ.GetJobId(), "SUCCEEDED")
			for _, tn := range []string{"t1", "t2"} {
				cl.batchIn(t, tn, sqlStep("DELETE FROM t_t WHERE id = 1"))
				if got := countQueueInTenant(t, cl, tn, "t_q"); got != 1 {
					t.Fatalf("tenant %s DELETE after online ADD ON DELETE emitted %d, want 1", tn, got)
				}
			}
		},
	})
}

func TestOnDeleteEmitOnlineAndBackgroundDMLJobs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("exercises StartJob DML jobs with ON DELETE hooks"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE QUEUE gj_q (id INT64, note STRING)"),
				sqlStep("CREATE QUEUE gj_rej_q (id INT64, pad STRING) WITH (max_size = '1 MiB')"),
				sqlStep("CREATE STREAM gj_drop_s (id INT64, pad STRING) WITH (max_size = '1 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE QUEUE gj_bad_q (id INT64, note STRING)"),
				sqlStep("CREATE TABLE gj_del (id INT64, note STRING, PRIMARY KEY (id), ON DELETE h1 EMIT INTO gj_q (id, note) VALUES (id, note), ON DELETE h2 EMIT INTO gj_q (id, note) VALUES (id, note || '-2'))"),
				sqlStep("CREATE TABLE gj_rej (id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_rej_q (id, pad) VALUES (id, pad))"),
				sqlStep("CREATE TABLE gj_drop (id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_drop_s (id, pad) VALUES (id, pad))"),
				sqlStep("CREATE TABLE gj_bad (id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_bad_q (id, note) VALUES (id, note))"),
				sqlStep("CREATE TABLE gj_src (id INT64, note STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE QUEUE tj_q (tn tk_string, id INT64, note STRING) TENANT KEY (tn)"),
				sqlStep("CREATE TABLE tj_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO tj_q (id, note) VALUES (id, note)) TENANT KEY (tn)"),
			)
			pad := strings.Repeat("p", 600<<10)
			cl.batch(t,
				sqlStep("INSERT INTO gj_del (id, note) VALUES (1, 'a'), (2, 'b')"),
				sqlStep(fmt.Sprintf("EMIT INTO gj_rej_q (id, pad) VALUES (99, '%s')", pad)),
				sqlStep(fmt.Sprintf("INSERT INTO gj_rej (id, pad) VALUES (1, '%s')", pad)),
				sqlStep(fmt.Sprintf("EMIT INTO gj_drop_s (id, pad) VALUES (99, '%s')", pad)),
				sqlStep(fmt.Sprintf("INSERT INTO gj_drop (id, pad) VALUES (1, '%s')", pad)),
				sqlStep("INSERT INTO gj_bad (id, note) VALUES (1, 'bad')"),
				sqlStep("INSERT INTO gj_src (id, note) VALUES (10, 'src-ok')"),
			)
			for _, tn := range []string{"t1", "t2"} {
				cl.batchIn(t, tn, sqlStep("INSERT INTO tj_t (id, note) VALUES (1, 'x'), (2, 'y')"))
			}

			// Single-partition DELETE emits all StagePublic hooks in declaration order with _caused_by = [].
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM gj_del",
			})
			if out.code != 0 {
				t.Fatalf("StartJob DELETE gj_del = %+v", out)
			}
			row := waitGlobalJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			if got := row["processed_rows"].GetUint64Value(); got != 2 {
				t.Fatalf("gj_del processed_rows = %d, want 2", got)
			}
			evRes := queryOK(t, cl, "SELECT id, note, _caused_by FROM unsettled_events(gj_q) ORDER BY _seq")
			if len(evRes.GetRows()) != 4 {
				t.Fatalf("gj_q events = %d, want 4", len(evRes.GetRows()))
			}
			for i, wantNote := range []string{"a", "a-2", "b", "b-2"} {
				vals := evRes.GetRows()[i].GetValues()
				if vals[1].GetStringValue() != wantNote || len(vals[2].GetArrayValue().GetValues()) != 0 {
					t.Fatalf("gj_q[%d] = %+v, want note=%q caused_by=[]", i, vals, wantNote)
				}
			}

			// Target full on 'REJECT' Queue: job stays RUNNING (transient retry), then completes once drained.
			rejOut, rejSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM gj_rej",
			})
			if rejOut.code != 0 {
				t.Fatalf("StartJob DELETE gj_rej = %+v", rejOut)
			}
			// Give the background worker a chance to retry and verify job stays RUNNING (never FAILED).
			for range 5 {
				_, jr := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
					Sql: "SELECT state FROM system.jobs WHERE id = '" + rejSJ.GetJobId() + "'",
				})
				if len(jr) != 1 || jr[0]["state"].GetStringValue() != "RUNNING" {
					t.Fatalf("gj_rej job state while target full = %+v, want RUNNING", jr)
				}
			}
			cl.batch(t, sqlStep("TRUNCATE QUEUE gj_rej_q"))
			waitGlobalJobState(t, cl, rejSJ.GetJobId(), "SUCCEEDED")
			if got := countQueue(t, cl, "gj_rej_q"); got != 1 {
				t.Fatalf("gj_rej_q count after drain and retry = %d, want 1", got)
			}

			// Target full on 'DROP_OLDEST' Stream: evicts oldest and commits cleanly.
			dropOut, dropSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM gj_drop",
			})
			if dropOut.code != 0 {
				t.Fatalf("StartJob DELETE gj_drop = %+v", dropOut)
			}
			waitGlobalJobState(t, cl, dropSJ.GetJobId(), "SUCCEEDED")
			dsRes := queryOK(t, cl, "SELECT id FROM gj_drop_s")
			if len(dsRes.GetRows()) != 1 || dsRes.GetRows()[0].GetValues()[0].GetInt64Value() != 1 {
				t.Fatalf("gj_drop_s rows = %+v, want [1] (event 99 evicted)", dsRes.GetRows())
			}

			// Verify UPDATE and INSERT ... SELECT validate hooks cleanly.
			cl.execDDL(t,
				sqlStep("CREATE QUEUE gj_val_bad_q (id INT64, note STRING, CONSTRAINT note_ok CHECK (note <> 'bad'))"),
				sqlStep("CREATE TABLE gj_val (id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_bad_q (id, note) VALUES (id, note))"),
				sqlStep("CREATE TABLE gj_val_bad (id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_val_bad_q (id, note) VALUES (id, note))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO gj_val (id, note) VALUES (1, 'v1')"),
				sqlStep("INSERT INTO gj_val_bad (id, note) VALUES (1, 'ok')"),
			)
			updOut, updSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB UPDATE gj_val SET note = 'v2'",
			})
			if updOut.code != 0 {
				t.Fatalf("StartJob UPDATE gj_val = %+v", updOut)
			}
			waitGlobalJobState(t, cl, updSJ.GetJobId(), "SUCCEEDED")
			badUpdOut, badUpdSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB UPDATE gj_val_bad SET note = 'bad'",
			})
			if badUpdOut.code != 0 {
				t.Fatalf("StartJob failing UPDATE gj_val_bad = %+v", badUpdOut)
			}
			waitGlobalJobState(t, cl, badUpdSJ.GetJobId(), "FAILED")
			_, badUpdRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Sql: "SELECT error_reason FROM system.jobs WHERE id = '" + badUpdSJ.GetJobId() + "'",
			})
			if len(badUpdRows) != 1 || badUpdRows[0]["error_reason"].GetStringValue() != "CHECK_VIOLATION" {
				t.Fatalf("gj_val_bad job reason = %+v, want CHECK_VIOLATION", badUpdRows)
			}
			insOut, insSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB INSERT INTO gj_val (id, note) SELECT id, note FROM gj_src",
			})
			if insOut.code != 0 {
				t.Fatalf("StartJob INSERT ... SELECT gj_val = %+v", insOut)
			}
			waitGlobalJobState(t, cl, insSJ.GetJobId(), "SUCCEEDED")
			// Event build failure on START JOB DELETE: 1 MiB event cap crossed after adding a default column to gj_sz_q.
			bigPad := strings.Repeat("x", (1<<20)-512)
			cl.execDDL(t,
				sqlStep("CREATE QUEUE gj_sz_q (pad STRING)"),
				sqlStep("CREATE TABLE gj_sz (id INT64, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO gj_sz_q (pad) VALUES (pad))"),
			)
			cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO gj_sz (id, pad) VALUES (1, '%s')", bigPad)))
			cl.execDDL(t, sqlStep(fmt.Sprintf("ALTER QUEUE gj_sz_q ADD COLUMN extra STRING DEFAULT '%s'", strings.Repeat("e", 600))))
			szOut, szSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB DELETE FROM gj_sz",
			})
			if szOut.code != 0 {
				t.Fatalf("StartJob DELETE gj_sz = %+v", szOut)
			}
			waitGlobalJobState(t, cl, szSJ.GetJobId(), "FAILED")
			_, szRows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{
				Sql: "SELECT error_reason FROM system.jobs WHERE id = '" + szSJ.GetJobId() + "'",
			})
			if len(szRows) != 1 || szRows[0]["error_reason"].GetStringValue() != "SIZE_LIMIT_EXCEEDED" {
				t.Fatalf("gj_sz job reason = %+v, want SIZE_LIMIT_EXCEEDED", szRows)
			}

			// Cross-tenant START JOB CROSS TENANT DELETE emits per-tenant events atomically.
			ctOut, ctSJ, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB CROSS TENANT DELETE FROM tj_t",
			})
			if ctOut.code != 0 {
				t.Fatalf("StartJob CROSS TENANT DELETE tj_t = %+v", ctOut)
			}
			ctRow := waitCrossTenantJobState(t, cl, ctSJ.GetJobId(), "SUCCEEDED")
			if got := ctRow["processed_rows"].GetUint64Value(); got != 4 {
				t.Fatalf("cross-tenant DELETE processed_rows = %d, want 4", got)
			}
			for _, tn := range []string{"t1", "t2"} {
				if got := countQueueInTenant(t, cl, tn, "tj_q"); got != 2 {
					t.Fatalf("tenant %s tj_q count = %d, want 2", tn, got)
				}
			}

			// Verify emitted_event_count is recorded for both single-partition and cross-tenant DELETE jobs.
			// Use queryUnrecorded because system.tenant_stats includes volatile execution_time_us and query_count.
			qOut, statsRes := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
				Sql: "CROSS TENANT SELECT * FROM system.tenant_stats",
			})
			if qOut.code != 0 {
				t.Fatalf("CROSS TENANT SELECT system.tenant_stats = %+v", qOut)
			}
			statsCols := statsRes.GetColumns()
			statsRows := make([]map[string]*osmiav1.Value, len(statsRes.GetRows()))
			for i, r := range statsRes.GetRows() {
				m := make(map[string]*osmiav1.Value, len(statsCols))
				for j, col := range statsCols {
					m[col.GetName()] = r.GetValues()[j]
				}
				statsRows[i] = m
			}
			globalStats, nGlobal := sumTenantStatsRow(statsRows, func(r map[string]*osmiav1.Value) bool {
				return isValNull(r["tenant_type"]) && isValNull(r["tenant"]) && !r["is_other"].GetBoolValue()
			})
			if nGlobal == 0 || globalStats["emitted_event_count"] != 8 {
				t.Fatalf("global tenant_stats emitted_event_count = %d (n=%d), want 8 (2 EMIT + 4 gj_del + 1 gj_rej + 1 gj_drop)", globalStats["emitted_event_count"], nGlobal)
			}
			for _, tn := range []string{"t1", "t2"} {
				tnStats, nTn := sumTenantStatsRow(statsRows, func(r map[string]*osmiav1.Value) bool {
					return r["tenant_type"].GetStringValue() == "public.tk_string" && r["tenant"].GetStringValue() == tn && !r["is_other"].GetBoolValue()
				})
				if nTn == 0 || tnStats["emitted_event_count"] != 2 {
					t.Fatalf("tenant %s tenant_stats emitted_event_count = %d (n=%d), want 2", tn, tnStats["emitted_event_count"], nTn)
				}
			}
		},
	})
}

func TestOnDeleteEmitOnlineAndBackgroundTableTTL(t *testing.T) {
	parallel(t)
	base := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	s, p, _, cl := startTTLControlled(t, base)

	cl.execDDL(t,
		sqlStep("CREATE QUEUE q_full (id INT64, pad STRING) WITH (max_size = '1 MiB')"),
		sqlStep("CREATE QUEUE q_ok (id INT64, pad STRING)"),
		sqlStep("CREATE STREAM s_drop (id INT64, pad STRING) WITH (max_size = '1 MiB', on_full = 'DROP_OLDEST')"),
		sqlStep("CREATE QUEUE q_col (id INT64, note STRING, CONSTRAINT note_ok CHECK (note <> 'bad'))"),
		sqlStep(`CREATE TABLE ttl_bf (
			id INT64,
			at TIMESTAMP,
			route STRING,
			pad STRING,
			PRIMARY KEY (id),
			TTL (at),
			ON DELETE h_full EMIT INTO q_full (id, pad) VALUES (id, pad) WHERE (route = 'full'),
			ON DELETE h_ok EMIT INTO q_ok (id, pad) VALUES (id, pad) WHERE (route = 'ok')
		)`),
		sqlStep(`CREATE TABLE ttl_drop (
			id INT64,
			at TIMESTAMP,
			pad STRING,
			PRIMARY KEY (id),
			TTL (at),
			ON DELETE EMIT INTO s_drop (id, pad) VALUES (id, pad)
		)`),
		sqlStep(`CREATE TABLE ttl_col (
			id INT64,
			at TIMESTAMP,
			note STRING TTL (at) SET 'bad',
			PRIMARY KEY (id),
			ON DELETE EMIT INTO q_col (id, note) VALUES (id, note)
		)`),
	)
	pad := strings.Repeat("z", 600<<10)
	past := base.Add(-10 * time.Second).Format(time.RFC3339)
	cl.batch(t,
		sqlStep(fmt.Sprintf("EMIT INTO q_full (id, pad) VALUES (99, '%s')", pad)),
		sqlStep(fmt.Sprintf("INSERT INTO ttl_bf (id, at, route, pad) VALUES (1, TIMESTAMP '%s', 'full', '%s'), (2, TIMESTAMP '%s', 'ok', 'small')", past, pad, past)),
		sqlStep(fmt.Sprintf("EMIT INTO s_drop (id, pad) VALUES (99, '%s')", pad)),
		sqlStep(fmt.Sprintf("INSERT INTO ttl_drop (id, at, pad) VALUES (1, TIMESTAMP '%s', '%s')", past, pad)),
		sqlStep(fmt.Sprintf("INSERT INTO ttl_col (id, at, note) VALUES (1, TIMESTAMP '%s', 'good')", past)),
	)

	// Row TTL + BUFFER_FULL (A36-H4): row 1 is skipped as buffer_full while row 2
	// (emitting to q_ok) still expires and emits in the same pass; DROP_OLDEST
	// stream evicts oldest; Column TTL skips violating replacement and emits nothing.
	if !procrunner.Until(consumePatience, func() bool {
		return ttlSkipMetric(t, s, "ttl_bf", "buffer_full") >= 1 &&
			countQueue(t, cl, "q_ok") == 1 &&
			ttlSkipMetric(t, s, "ttl_col", "check_violation") >= 1 &&
			len(queryOK(t, cl, "SELECT id FROM ttl_drop").GetRows()) == 0
	}) {
		t.Fatalf("TTL+hooks state: bf_skip=%v q_ok=%d col_skip=%v ttl_drop_left=%d",
			ttlSkipMetric(t, s, "ttl_bf", "buffer_full"),
			countQueue(t, cl, "q_ok"),
			ttlSkipMetric(t, s, "ttl_col", "check_violation"),
			len(queryOK(t, cl, "SELECT id FROM ttl_drop").GetRows()))
	}
	if got := ttlOldestOverdue(t, s, "ttl_bf"); got < 10 {
		t.Fatalf("ttl_bf oldest_overdue_seconds = %v, want >= 10", got)
	}
	if got := countQueue(t, cl, "q_col"); got != 0 {
		t.Fatalf("Column TTL emitted %d events to q_col, want 0", got)
	}
	dsRes := queryOK(t, cl, "SELECT id FROM s_drop")
	if len(dsRes.GetRows()) != 1 || dsRes.GetRows()[0].GetValues()[0].GetInt64Value() != 1 {
		t.Fatalf("s_drop rows = %+v, want [1] (event 99 evicted)", dsRes.GetRows())
	}
	_ = awaitLogLines(t, p, 2, eventLine("table_ttl_row_skipped"))

	// Draining q_full via normal Consume + ACK unblocks row 1 and clears oldest_overdue_seconds to 0.
	cs := cl.consume(t, "public.q_full")
	cs.awaitSubscribed(t)
	cs.credit(t, 1)
	deliv := cs.next(t)
	cl.batch(t, sqlStep("ACK ON q_full ($p1)", stringValue(deliv.GetReceipt())))
	cs.close(t)
	if !procrunner.Until(consumePatience, func() bool {
		return countQueue(t, cl, "q_full") == 1 && ttlOldestOverdue(t, s, "ttl_bf") == 0
	}) {
		t.Fatalf("after draining q_full via ACK: q_full=%d oldest_overdue=%v", countQueue(t, cl, "q_full"), ttlOldestOverdue(t, s, "ttl_bf"))
	}
}

func TestOnDeleteEmitOnlineAndBackgroundOpenTxAcrossAddOnDelete(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep(createTKString),
			sqlStep("CREATE QUEUE og_q (id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad'))"),
			sqlStep("CREATE QUEUE ot_q (tn tk_string, id INT64, body STRING, CONSTRAINT body_ok CHECK (body <> 'bad')) TENANT KEY (tn)"),
		)
		cases := []struct {
			name    string
			table   string
			tenant  string
			ddl     string
			seed    string
			write   string
			addHook string
			waitPub bool
		}{
			{
				name:    "global_insert_public",
				table:   "og_ins_pub",
				ddl:     "CREATE TABLE og_ins_pub (id INT64, body STRING, PRIMARY KEY (id))",
				seed:    "INSERT INTO og_ins_pub (id, body) VALUES (1, 'ok')",
				write:   "INSERT INTO og_ins_pub (id, body) VALUES (2, 'bad')",
				addHook: "START JOB ALTER TABLE og_ins_pub ADD ON DELETE h EMIT INTO og_q (id, body) VALUES (id, body)",
				waitPub: true,
			},
			{
				name:    "global_update_public",
				table:   "og_upd_pub",
				ddl:     "CREATE TABLE og_upd_pub (id INT64, body STRING, PRIMARY KEY (id))",
				seed:    "INSERT INTO og_upd_pub (id, body) VALUES (1, 'ok')",
				write:   "UPDATE og_upd_pub SET body = 'bad' WHERE id = 1",
				addHook: "START JOB ALTER TABLE og_upd_pub ADD ON DELETE h EMIT INTO og_q (id, body) VALUES (id, body)",
				waitPub: true,
			},
			{
				name:    "global_insert_write_only",
				table:   "og_ins_wo",
				ddl:     "CREATE TABLE og_ins_wo (id INT64, body STRING, PRIMARY KEY (id))",
				seed:    "INSERT INTO og_ins_wo (id, body) VALUES (1, 'ok')",
				write:   "INSERT INTO og_ins_wo (id, body) VALUES (2, 'bad')",
				addHook: "START JOB ALTER TABLE og_ins_wo ADD ON DELETE h EMIT INTO og_q (id, body) VALUES (id, body)",
				waitPub: false,
			},
			{
				name:    "global_update_write_only",
				table:   "og_upd_wo",
				ddl:     "CREATE TABLE og_upd_wo (id INT64, body STRING, PRIMARY KEY (id))",
				seed:    "INSERT INTO og_upd_wo (id, body) VALUES (1, 'ok')",
				write:   "UPDATE og_upd_wo SET body = 'bad' WHERE id = 1",
				addHook: "START JOB ALTER TABLE og_upd_wo ADD ON DELETE h EMIT INTO og_q (id, body) VALUES (id, body)",
				waitPub: false,
			},
			{
				name:    "tenant_insert_public",
				table:   "ot_ins_pub",
				tenant:  "t1",
				ddl:     "CREATE TABLE ot_ins_pub (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
				seed:    "INSERT INTO ot_ins_pub (id, body) VALUES (1, 'ok')",
				write:   "INSERT INTO ot_ins_pub (id, body) VALUES (2, 'bad')",
				addHook: "START JOB ALTER TABLE ot_ins_pub ADD ON DELETE h EMIT INTO ot_q (id, body) VALUES (id, body)",
				waitPub: true,
			},
			{
				name:    "tenant_update_public",
				table:   "ot_upd_pub",
				tenant:  "t1",
				ddl:     "CREATE TABLE ot_upd_pub (tn tk_string, id INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)",
				seed:    "INSERT INTO ot_upd_pub (id, body) VALUES (1, 'ok')",
				write:   "UPDATE ot_upd_pub SET body = 'bad' WHERE id = 1",
				addHook: "START JOB ALTER TABLE ot_upd_pub ADD ON DELETE h EMIT INTO ot_q (id, body) VALUES (id, body)",
				waitPub: true,
			},
		}
		for _, tc := range cases {
			cl.execDDL(t, sqlStep(tc.ddl))
			if tc.tenant != "" {
				cl.batchIn(t, tc.tenant, sqlStep(tc.seed))
			} else {
				cl.batch(t, sqlStep(tc.seed))
			}
			if !tc.waitPub {
				if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
					t.Fatalf("%s PAUSE BACKGROUND = %+v", tc.name, got)
				}
			}
			begin := &osmiav1.BeginTx{}
			if tc.tenant != "" {
				begin.Tenant = tenantKey("tk_string/" + tc.tenant)
			}
			tx := cl.begin(t, begin)
			tx.run(t, sqlStep(tc.write))
			out, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: tc.addHook})
			if out.code != 0 || sj.GetJobId() == "" {
				t.Fatalf("%s StartJob = (%+v, %+v)", tc.name, out, sj)
			}
			if tc.waitPub {
				waitJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			}
			got := tx.commit(t)
			if got.code != connect.CodeFailedPrecondition || got.reason != "CHECK_VIOLATION" {
				t.Fatalf("%s COMMIT = %+v, want FAILED_PRECONDITION CHECK_VIOLATION", tc.name, got)
			}
			checkReq := &osmiav1.QueryRequest{Sql: "SELECT id FROM " + tc.table + " WHERE body = 'bad'"}
			if tc.tenant != "" {
				checkReq.Tenant = tenantKey("tk_string/" + tc.tenant)
			}
			if badOut, badRes := cl.query(t, checkReq); badOut.code != 0 || len(badRes.GetRows()) != 0 {
				t.Fatalf("%s bad rows after rejected COMMIT = (%+v, %+v), want 0 rows", tc.name, badOut, badRes.GetRows())
			}
			if !tc.waitPub {
				if res := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); res.code != 0 {
					t.Fatalf("%s RESUME BACKGROUND = %+v", tc.name, res)
				}
				waitJobState(t, cl, sj.GetJobId(), "SUCCEEDED")
			}
		}
	}))
}
