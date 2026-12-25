package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func startValidateJob(t *testing.T, cl *client, sql string) string {
	t.Helper()
	out, res, hdrs := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: sql})
	if out.code != 0 || res.GetJobId() == "" || res.GetReplayed() {
		t.Fatalf("StartJob(%s) = (%+v, %+v), want new job", sql, out, res)
	}
	parseCatalogVersionHeader(t, "StartJob "+sql, hdrs)
	return res.GetJobId()
}

func waitJobOutcome(t *testing.T, cl *client, jobID string) (state, reason string) {
	t.Helper()
	eventually(t, "job "+jobID+" terminal", func() bool {
		out, resp := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT state, error_reason FROM system.jobs WHERE id = '" + jobID + "'",
		})
		if out.code != 0 || len(resp.GetRows()) != 1 {
			return false
		}
		vals := resp.GetRows()[0].GetValues()
		st := vals[0].GetStringValue()
		if st != "SUCCEEDED" && st != "FAILED" && st != "KILLED" {
			return false
		}
		state = st
		if _, isNull := vals[1].GetKind().(*osmiav1.Value_Null); !isNull {
			reason = vals[1].GetStringValue()
		}
		return true
	})
	return state, reason
}

func waitColumnType(t *testing.T, cl *client, table, col, wantType string) {
	t.Helper()
	eventually(t, table+"."+col+" type "+wantType, func() bool {
		out, resp := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT data_type FROM system.columns WHERE object_name = '" + table + "' AND column_name = '" + col + "'",
		})
		return out.code == 0 && len(resp.GetRows()) == 1 && resp.GetRows()[0].GetValues()[0].GetStringValue() == wantType
	})
}

func TestJobsValidateZeroRewriteAcrossScopesWithSealedCparts(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, control := startColumnarStorageServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
		sqlStep("CREATE TABLE g_val (id INT64, s STRING, ns Nullable(STRING), n Nullable(INT64), PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE t_val (tn tk_string, id INT64, s STRING, ns Nullable(STRING), n Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE s_val (id INT64, s STRING, ns Nullable(STRING), n Nullable(INT64), PRIMARY KEY (id)) SHARED"),
	)

	var gSteps, sSteps, t1Steps, t2Steps []*osmiav1.SqlStep
	for i := int64(1); i <= 80; i++ {
		gVal := fmt.Sprintf("g_Org_%02d.x:y-z", i)
		sVal := fmt.Sprintf("s_Org_%02d.x:y-z", i)
		t1Val := fmt.Sprintf("t1_Org_%02d.x:y-z", i)
		t2Val := fmt.Sprintf("t2_Org_%02d.x:y-z", i)
		if i == 1 {
			gVal = "g_" + strings.Repeat("a", 126)
			sVal = "s_" + strings.Repeat("a", 126)
			t1Val = "t1_" + strings.Repeat("a", 125)
			t2Val = "t2_" + strings.Repeat("a", 125)
		}
		gSteps = append(gSteps, sqlStep("INSERT INTO g_val (id, s, ns, n) VALUES ($p1, $p2, $p3, $p4)", int64Value(i), stringValue(gVal), stringValue(gVal), int64Value(i)))
		sSteps = append(sSteps, sqlStep("INSERT INTO s_val (id, s, ns, n) VALUES ($p1, $p2, $p3, $p4)", int64Value(i), stringValue(sVal), stringValue(sVal), int64Value(i)))
		t1Steps = append(t1Steps, sqlStep("INSERT INTO t_val (id, s, ns, n) VALUES ($p1, $p2, $p3, $p4)", int64Value(i), stringValue(t1Val), stringValue(t1Val), int64Value(i)))
		t2Steps = append(t2Steps, sqlStep("INSERT INTO t_val (id, s, ns, n) VALUES ($p1, $p2, $p3, $p4)", int64Value(i), stringValue(t2Val), stringValue(t2Val), int64Value(i)))
	}
	cl.batch(t, gSteps...)
	cl.batch(t, sSteps...)
	cl.batchIn(t, "alpha", t1Steps...)
	cl.batchIn(t, "beta", t2Steps...)

	var cpartsBefore map[string][]byte
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, 200*time.Millisecond)
		cpartsBefore = columnarFiles(t, dir)
		for path := range cpartsBefore {
			if strings.HasSuffix(path, ".tmp") {
				return false
			}
		}
		return len(findMarkers(t, cpartsBefore, true, []string{"g_Org_"})) > 0 &&
			len(findMarkers(t, cpartsBefore, true, []string{"t1_Org_"})) > 0 &&
			len(findMarkers(t, cpartsBefore, true, []string{"t2_Org_"})) > 0
	}) {
		t.Fatalf("expected sealed .cpart files containing g_val, alpha t_val, and beta t_val markers before online validation (got %d files)", len(cpartsBefore))
	}
	rewriteBefore := columnarStepBytes(t, s, "rewrite")

	jobs := []string{
		"START JOB ALTER TABLE g_val ADD CONSTRAINT ck_g CHECK (n > 0)",
		"START JOB ALTER TABLE g_val ALTER COLUMN n SET DATA TYPE INT64",
		"START JOB ALTER TABLE g_val ALTER COLUMN s SET DATA TYPE tk_string",
		"START JOB ALTER TABLE g_val ALTER COLUMN ns SET DATA TYPE Nullable(tk_string)",
		"START JOB ALTER TABLE t_val ADD CONSTRAINT ck_t CHECK (id > 0)",
		"START JOB ALTER TABLE t_val ALTER COLUMN s SET DATA TYPE Nullable(tk_string)",
		"START JOB ALTER TABLE t_val ALTER COLUMN ns SET DATA TYPE tk_string",
		"START JOB ALTER TABLE s_val ADD CONSTRAINT ck_s CHECK (n >= 0)",
		"START JOB ALTER TABLE s_val ALTER COLUMN n SET DATA TYPE INT64",
		"START JOB ALTER TABLE s_val ALTER COLUMN s SET DATA TYPE tk_string",
	}
	for _, sql := range jobs {
		jid := startValidateJob(t, cl, sql)
		if st, r := waitJobOutcome(t, cl, jid); st != "SUCCEEDED" {
			t.Fatalf("%s finished with state=%s reason=%s, want SUCCEEDED", sql, st, r)
		}
	}

	// colbuild stamps the time of a mark in the first pass that sees it, so
	// let passes run before the jump. Then advance os_clock past colMarkAge so
	// that a pass rewrites any sealed .cpart whose rows validation dirtied.
	for range 20 {
		advanceClock(control, time.Second)
		columnarStepBytes(t, s, "rewrite")
	}
	advanceClock(control, colMarkAge+time.Minute)
	if procrunner.Until(2*time.Second, func() bool {
		advanceClock(control, 200*time.Millisecond)
		return columnarStepBytes(t, s, "rewrite") > rewriteBefore
	}) {
		t.Fatalf("osmia_columnar_step_bytes_total{kind=\"rewrite\"} changed %v -> %v, want 0 delta", rewriteBefore, columnarStepBytes(t, s, "rewrite"))
	}
	cpartsAfter := columnarFiles(t, dir)
	for path, raw := range cpartsBefore {
		if after, ok := cpartsAfter[path]; !ok || string(after) != string(raw) {
			t.Fatalf("sealed .cpart %s changed or vanished during zero-rewrite validation", path)
		}
	}

	cl.checkTypes(t, "g_val", "id", "INT64", "s", "public.tk_string", "ns", "Nullable(public.tk_string)", "n", "INT64")
	cl.checkTypes(t, "t_val", "tn", "public.tk_string", "id", "INT64", "s", "Nullable(public.tk_string)", "ns", "public.tk_string", "n", "Nullable(INT64)")
	cl.checkTypes(t, "s_val", "id", "INT64", "s", "public.tk_string", "ns", "Nullable(STRING)", "n", "INT64")

	cl.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO g_val (id, s, ns, n) VALUES (100, 'ok', 'ok', 0)")
	cl.failsAs(t, violation("NOT_NULL_VIOLATION"), "INSERT INTO g_val (id, s, ns, n) VALUES (100, 'ok', 'ok', NULL)")
	cl.failsAs(t, invalidValue, "INSERT INTO g_val (id, s, ns, n) VALUES (100, 'bad space', 'ok', 1)")
	cl.failsAs(t, invalidValue, "INSERT INTO g_val (id, s, ns, n) VALUES (100, 'ok', 'bad/slash', 1)")
	cl.batch(t, sqlStep("INSERT INTO g_val (id, s, ns, n) VALUES (101, 'ok', NULL, 1)"))
	cl.batchIn(t, "alpha", sqlStep("INSERT INTO t_val (id, s, ns, n) VALUES (101, NULL, 'ok_1', 1)"))
	if got := cl.executeTx(t, inTenant("alpha", sqlStep("INSERT INTO t_val (id, s, ns, n) VALUES (0, 'ok', 'ok_1', 1)"))); got.reason != "CHECK_VIOLATION" {
		t.Fatalf("t_val id=0 after ck_t = %+v, want CHECK_VIOLATION", got)
	}
	if got := cl.executeTx(t, inTenant("alpha", sqlStep("INSERT INTO t_val (id, s, ns, n) VALUES (102, 'ok', NULL, 1)"))); got.reason != "NOT_NULL_VIOLATION" {
		t.Fatalf("t_val NULL ns after combined NOT NULL+tenant type = %+v, want NOT_NULL_VIOLATION", got)
	}
	cl.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO s_val (id, s, n) VALUES (100, 'ok', -1)")
	cl.failsAs(t, violation("NOT_NULL_VIOLATION"), "INSERT INTO s_val (id, s, n) VALUES (100, 'ok', NULL)")
	cl.failsAs(t, invalidValue, "INSERT INTO s_val (id, s, n) VALUES (100, ' ', 1)")
}

func TestJobsValidateViolationsRollbackAndControl(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE org_id AS STRING"),
				sqlStep("CREATE TABLE v_bad (id INT64, s STRING, ns Nullable(STRING), n Nullable(INT64), PRIMARY KEY (id))"),
			)

			// CHECK violation rollback.
			cl.batch(t, sqlStep("INSERT INTO v_bad (id, s, ns, n) VALUES (1, 'ok', 'ok', -5)"))
			jidCk := startValidateJob(t, cl, "START JOB ALTER TABLE v_bad ADD CONSTRAINT ck_pos CHECK (n > 0)")
			if st, r := waitJobOutcome(t, cl, jidCk); st != "FAILED" || r != "CHECK_VIOLATION" {
				t.Fatalf("CHECK bad job = (%s, %s), want (FAILED, CHECK_VIOLATION)", st, r)
			}
			cl.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'v_bad'", nil,
				[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("_pkey"))}, true)

			// NOT NULL violation rollback.
			cl.batch(t, sqlStep("UPDATE v_bad SET n = NULL WHERE id = 1"))
			jidNN := startValidateJob(t, cl, "START JOB ALTER TABLE v_bad ALTER COLUMN n SET DATA TYPE INT64")
			if st, r := waitJobOutcome(t, cl, jidNN); st != "FAILED" || r != "NOT_NULL_VIOLATION" {
				t.Fatalf("NOT NULL bad job = (%s, %s), want (FAILED, NOT_NULL_VIOLATION)", st, r)
			}
			waitColumnType(t, cl, "v_bad", "n", "Nullable(INT64)")

			// Tenant type INVALID_VALUE rollbacks across bad shapes.
			for i, badStr := range []string{
				"",
				" leading",
				"trailing ",
				strings.Repeat("x", 129),
				"a\nb",
				"a/b",
			} {
				cl.batch(t, sqlStep("UPDATE v_bad SET s = $p1 WHERE id = 1", stringValue(badStr)))
				jid := startValidateJob(t, cl, "START JOB ALTER TABLE v_bad ALTER COLUMN s SET DATA TYPE org_id")
				if st, r := waitJobOutcome(t, cl, jid); st != "FAILED" || r != "INVALID_VALUE" {
					t.Fatalf("bad string case %d (%q) = (%s, %s), want (FAILED, INVALID_VALUE)", i, badStr, st, r)
				}
				waitColumnType(t, cl, "v_bad", "s", "STRING")
			}

			// Combined Nullable(STRING) -> non-null org_id rejects NULL with NOT_NULL_VIOLATION.
			cl.batch(t, sqlStep("UPDATE v_bad SET s = 'ok', ns = NULL WHERE id = 1"))
			jidComb := startValidateJob(t, cl, "START JOB ALTER TABLE v_bad ALTER COLUMN ns SET DATA TYPE org_id")
			if st, r := waitJobOutcome(t, cl, jidComb); st != "FAILED" || r != "NOT_NULL_VIOLATION" {
				t.Fatalf("combined NULL job = (%s, %s), want (FAILED, NOT_NULL_VIOLATION)", st, r)
			}
			waitColumnType(t, cl, "v_bad", "ns", "Nullable(STRING)")

			// PAUSE / RESUME / KILL lifecycle under PAUSE BACKGROUND.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}
			jidCtrl := startValidateJob(t, cl, "START JOB ALTER TABLE v_bad ALTER COLUMN s SET DATA TYPE org_id")
			if res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '" + jidCtrl + "'"}); err != nil || res.GetState() != "PAUSED" {
				t.Fatalf("PAUSE JOB = (%+v, %v), want PAUSED", res, err)
			}
			if res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "RESUME JOB '" + jidCtrl + "'"}); err != nil || res.GetState() != "RUNNING" {
				t.Fatalf("RESUME JOB = (%+v, %v), want RUNNING", res, err)
			}
			if res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + jidCtrl + "'"}); err != nil || res.GetState() != "KILLED" {
				t.Fatalf("KILL JOB = (%+v, %v), want KILLED", res, err)
			}
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND: %+v", got)
			}
			// After KILL released the pending TypeUser, DROP TABLE + DROP TYPE succeed.
			cl.execDDL(t, sqlStep("DROP TABLE v_bad"), sqlStep("DROP TYPE org_id"))
		},
	})
}

func TestJobsValidateWriteOnlyHoldAndCrashResume(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p1, ask1 := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask1(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	ask1(`{"op":"resume"}`)
	s1 := awaitServer(t, p1)
	cl1 := newClient(t, s1, entryGRPC)

	cl1.execDDL(t,
		sqlStep("CREATE TENANT TYPE org_id AS STRING"),
		sqlStep("CREATE TABLE crash_val (id INT64, s STRING, pad STRING, PRIMARY KEY (id))"),
	)
	pad := strings.Repeat("p", 1<<20+1024)
	for i := int64(1); i <= 4; i++ {
		cl1.batch(t, sqlStep("INSERT INTO crash_val (id, s, pad) VALUES ($p1, $p2, $p3)", int64Value(i), stringValue(fmt.Sprintf("org_%d", i)), stringValue(pad)))
	}

	jid := startValidateJob(t, cl1, "START JOB ALTER TABLE crash_val ALTER COLUMN s SET DATA TYPE org_id")
	ask1(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	// While held in StageWriteOnly mid-validation, PUBLIC column type is still STRING
	// and foreground invalid writes are immediately rejected.
	cl1.checkTypes(t, "crash_val", "id", "INT64", "s", "STRING", "pad", "STRING")
	cl1.failsAs(t, invalidValue, "INSERT INTO crash_val (id, s, pad) VALUES (99, 'bad space', 'x')")

	if err := s1.p.proc.Kill(); err != nil {
		t.Fatal(err)
	}
	if code := s1.p.wait(t); code != -1 {
		t.Fatalf("exit after SIGKILL = %d, want -1", code)
	}

	p2, ask2 := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask2(`{"op":"resume"}`)
	s2 := awaitServer(t, p2)
	t.Cleanup(func() {
		if code := s2.stop(t); code != 0 {
			t.Errorf("osmia exited with %d on stop, want 0", code)
		}
	})
	cl2 := newClient(t, s2, entryGRPC)
	if st, r := waitJobOutcome(t, cl2, jid); st != "SUCCEEDED" {
		t.Fatalf("post-crash job = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl2, "crash_val", "s", "public.org_id")
	cl2.failsAs(t, invalidValue, "INSERT INTO crash_val (id, s, pad) VALUES (100, 'invalid!', 'x')")

	// Hold an ADD CONSTRAINT CHECK job in StageWriteOnly and verify system.constraints
	// hides it while foreground writes already enforce CHECK_VIOLATION.
	ask2(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	jidCk := startValidateJob(t, cl2, "START JOB ALTER TABLE crash_val ADD CONSTRAINT ck_pos CHECK (id > 0)")
	ask2(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
	cl2.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'crash_val'", nil,
		[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}},
		[]*osmiav1.Row{values(stringValue("_pkey"))}, true)
	cl2.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO crash_val (id, s, pad) VALUES (0, 'ok', 'x')")
	ask2(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
	if st, r := waitJobOutcome(t, cl2, jidCk); st != "SUCCEEDED" {
		t.Fatalf("held CHECK job = (%s, %s), want SUCCEEDED", st, r)
	}
	cl2.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'crash_val'", nil,
		[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}},
		[]*osmiav1.Row{values(stringValue("_pkey")), values(stringValue("ck_pos"))}, true)

	cl2.checkBoth(t, "SELECT count(*) AS n FROM crash_val", nil,
		[]*osmiav1.Column{{Name: "n", Type: "INT64"}},
		[]*osmiav1.Row{values(int64Value(4))}, false)
}
