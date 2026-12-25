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

func TestJobsColLinkAddColumnModesAndKillSafety(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, control := startColumnarStorageServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
		sqlStep("CREATE TABLE g_col (id INT64, x INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE t_col (tn tk_string, id INT64, x INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE s_col (id INT64, x INT64, PRIMARY KEY (id)) SHARED"),
	)
	var gSteps []*osmiav1.SqlStep
	for i := int64(1); i <= 80; i++ {
		gSteps = append(gSteps, sqlStep("INSERT INTO g_col (id, x) VALUES ($p1, $p2)", int64Value(i), int64Value(i*2)))
	}
	cl.batch(t, gSteps...)
	cl.batchIn(t, "alpha",
		sqlStep("INSERT INTO t_col (id, x) VALUES (10, 1), (2, 2), (20, 3)"),
	)
	cl.batchIn(t, "beta",
		sqlStep("INSERT INTO t_col (id, x) VALUES (5, 4), (1, 5)"),
	)
	cl.batch(t,
		sqlStep("INSERT INTO s_col (id, x) VALUES (1, 10), (2, 20)"),
	)

	// Wait for sealed .cpart files on g_col so online ADD COLUMN + backfill exercises columnar isolation.
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, 200*time.Millisecond)
		return len(columnarFiles(t, dir)) > 0
	}) {
		t.Fatalf("expected sealed .cpart files before online ADD COLUMN")
	}

	// 1. Volatile DEFAULT uuidv7().
	jidDef := startValidateJob(t, cl, "START JOB ALTER TABLE g_col ADD COLUMN u UUID DEFAULT uuidv7()")
	if st, r := waitJobOutcome(t, cl, jidDef); st != "SUCCEEDED" {
		t.Fatalf("ADD COLUMN DEFAULT uuidv7() = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl, "g_col", "u", "UUID")
	cl.checkBoth(t, "SELECT count(*) AS n FROM g_col WHERE u IS NOT NULL", nil,
		[]*osmiav1.Column{{Name: "n", Type: "INT64"}},
		[]*osmiav1.Row{values(int64Value(80))}, false)

	// 2. Generated STORED column on GLOBAL and SHARED.
	jidGenG := startValidateJob(t, cl, "START JOB ALTER TABLE g_col ADD COLUMN g INT64 AS (x * 10) STORED")
	if st, r := waitJobOutcome(t, cl, jidGenG); st != "SUCCEEDED" {
		t.Fatalf("g_col ADD COLUMN GENERATED = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl, "g_col", "g", "INT64")
	cl.checkBoth(t, "SELECT g FROM g_col WHERE id = 5", nil,
		[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
		[]*osmiav1.Row{values(int64Value(100))}, false)

	jidGenS := startValidateJob(t, cl, "START JOB ALTER TABLE s_col ADD COLUMN g INT64 AS (x + 1) STORED")
	if st, r := waitJobOutcome(t, cl, jidGenS); st != "SUCCEEDED" {
		t.Fatalf("s_col ADD COLUMN GENERATED = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl, "s_col", "g", "INT64")
	cl.checkBoth(t, "SELECT id, g FROM s_col ORDER BY id", nil,
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "g", Type: "INT64"}},
		[]*osmiav1.Row{values(int64Value(1), int64Value(11)), values(int64Value(2), int64Value(21))}, false)

	// 3. Strict PK-order AUTO_INCREMENT per tenant.
	jidAI := startValidateJob(t, cl, "START JOB ALTER TABLE t_col ADD COLUMN seq INT64 AUTO_INCREMENT")
	if st, r := waitJobOutcome(t, cl, jidAI); st != "SUCCEEDED" {
		t.Fatalf("t_col ADD COLUMN AUTO_INCREMENT = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl, "t_col", "seq", "INT64")
	cl.checkQueryIn(t, "alpha", "SELECT id, seq FROM t_col ORDER BY id",
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "seq", Type: "INT64"}},
		[]*osmiav1.Row{
			values(int64Value(2), int64Value(1)),
			values(int64Value(10), int64Value(2)),
			values(int64Value(20), int64Value(3)),
		}, false)
	cl.checkQueryIn(t, "beta", "SELECT id, seq FROM t_col ORDER BY id",
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "seq", Type: "INT64"}},
		[]*osmiav1.Row{
			values(int64Value(1), int64Value(1)),
			values(int64Value(5), int64Value(2)),
		}, false)

	// 4. Generated evaluation error fails job cleanly and leaves column absent.
	cl.batch(t, sqlStep("INSERT INTO g_col (id, x) VALUES (999, 0)"))
	jidBadGen := startValidateJob(t, cl, "START JOB ALTER TABLE g_col ADD COLUMN inv INT64 AS (10 / x) STORED")
	if st, r := waitJobOutcome(t, cl, jidBadGen); st != "FAILED" || r != "DIVISION_BY_ZERO" {
		t.Fatalf("failing generated column = (%s, %s), want (FAILED, DIVISION_BY_ZERO)", st, r)
	}
	cl.queryFailsIn(t, "", "SELECT inv FROM g_col", notFoundOf("COLUMN", "public.g_col.inv"))
}

func TestJobsColLinkAddColumnWriteOnlyHoldAndKillReuse(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	t.Cleanup(func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("osmia exited with %d on stop, want 0", code)
		}
	})
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE held_col (id INT64, x INT64, pad STRING, PRIMARY KEY (id))"))
	pad := strings.Repeat("p", 1<<20+1024)
	for i := int64(1); i <= 4; i++ {
		cl.batch(t, sqlStep("INSERT INTO held_col (id, x, pad) VALUES ($p1, $p2, $p3)", int64Value(i), int64Value(i*10), stringValue(pad)))
	}

	// Hold partial backfill of AUTO_INCREMENT column: hidden from SQL, UPDATE keeps it missing,
	// KILL leaves table readable/updatable, and subsequent ADD COLUMN gets a fresh column ID.
	jid1 := startValidateJob(t, cl, "START JOB ALTER TABLE held_col ADD COLUMN seq INT64 AUTO_INCREMENT")
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
	cl.queryFailsIn(t, "", "SELECT seq FROM held_col", notFoundOf("COLUMN", "public.held_col.seq"))
	cl.batch(t, sqlStep("UPDATE held_col SET x = 400 WHERE id = 4"))
	// Pause background before releasing the held chunk so partial backfill commits
	// without running subsequent chunks before KILL JOB runs.
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
	if res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + jid1 + "'"}); err != nil || res.GetState() != "KILLED" {
		t.Fatalf("KILL JOB = (%+v, %v), want KILLED", res, err)
	}
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
		t.Fatalf("RESUME BACKGROUND: %+v", got)
	}
	cl.batch(t, sqlStep("UPDATE held_col SET x = 300 WHERE id = 3"))
	jid2 := startValidateJob(t, cl, "START JOB ALTER TABLE held_col ADD COLUMN seq INT64 AUTO_INCREMENT")
	if st, r := waitJobOutcome(t, cl, jid2); st != "SUCCEEDED" {
		t.Fatalf("re-ADD COLUMN AUTO_INCREMENT = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl, "held_col", "seq", "INT64")
	cl.checkBoth(t, "SELECT id, seq FROM held_col ORDER BY id", nil,
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "seq", Type: "INT64"}},
		[]*osmiav1.Row{
			values(int64Value(1), int64Value(1)),
			values(int64Value(2), int64Value(2)),
			values(int64Value(3), int64Value(3)),
			values(int64Value(4), int64Value(4)),
		}, false)
}

func TestJobsColLinkAddLinkEnforcedZeroRewriteRollbackAndHold(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, control := startColumnarStorageServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE SCHEMA s_parent"),
		sqlStep("CREATE SCHEMA s_child"),
		sqlStep("CREATE TABLE s_parent.parents (id INT64, code STRING, PRIMARY KEY (id), UNIQUE (code))"),
		sqlStep("CREATE TABLE s_child.children (id INT64, pid Nullable(INT64), pcode Nullable(STRING), pad STRING, PRIMARY KEY (id), INDEX (pid), INDEX (pcode))"),
		sqlStep("CREATE TABLE s_child.no_idx (id INT64, pid INT64, PRIMARY KEY (id))"),
	)
	pad := strings.Repeat("c", 128)
	var pSteps, cSteps []*osmiav1.SqlStep
	for i := int64(1); i <= 80; i++ {
		pSteps = append(pSteps, sqlStep("INSERT INTO s_parent.parents (id, code) VALUES ($p1, $p2)", int64Value(i), stringValue(fmt.Sprintf("k%02d", i))))
		if i%2 == 0 {
			cSteps = append(cSteps, sqlStep("INSERT INTO s_child.children (id, pid, pcode, pad) VALUES ($p1, NULL, NULL, $p2)", int64Value(i), stringValue(pad)))
		} else {
			cSteps = append(cSteps, sqlStep("INSERT INTO s_child.children (id, pid, pcode, pad) VALUES ($p1, $p2, $p3, $p4)", int64Value(i), int64Value(i), stringValue(fmt.Sprintf("k%02d", i)), stringValue(pad)))
		}
	}
	cl.batch(t, pSteps...)
	cl.batch(t, cSteps...)

	// Missing covering index fails with INVALID_REQUEST.
	cl.startJobFails(t, invalidRequest, "START JOB ALTER TABLE s_child.no_idx ADD LINK p (pid) TO s_parent.parents ENFORCED")

	// Wait for sealed .cpart files and confirm ADD LINK ... ENFORCED performs zero rewrites.
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, 200*time.Millisecond)
		return len(columnarFiles(t, dir)) > 0
	}) {
		t.Fatalf("expected sealed .cpart files before online ADD LINK")
	}
	rewriteBefore := columnarStepBytes(t, s, "rewrite")

	jidPK := startValidateJob(t, cl, "START JOB ALTER TABLE s_child.children ADD LINK p_pk (pid) TO s_parent.parents ENFORCED")
	if st, r := waitJobOutcome(t, cl, jidPK); st != "SUCCEEDED" {
		t.Fatalf("ADD LINK PK = (%s, %s), want SUCCEEDED", st, r)
	}
	jidUQ := startValidateJob(t, cl, "START JOB ALTER TABLE s_child.children ADD LINK p_uq (pcode) TO s_parent.parents (code) ENFORCED")
	if st, r := waitJobOutcome(t, cl, jidUQ); st != "SUCCEEDED" {
		t.Fatalf("ADD LINK UNIQUE = (%s, %s), want SUCCEEDED", st, r)
	}
	for range 20 {
		advanceClock(control, time.Second)
		columnarStepBytes(t, s, "rewrite")
	}
	advanceClock(control, colMarkAge+time.Minute)
	if procrunner.Until(2*time.Second, func() bool {
		advanceClock(control, 200*time.Millisecond)
		return columnarStepBytes(t, s, "rewrite") > rewriteBefore
	}) {
		t.Fatalf("ADD LINK validation dirtied .cpart rows: rewrite %v -> %v, want 0 delta", rewriteBefore, columnarStepBytes(t, s, "rewrite"))
	}

	// Verify link visibility and outgoing/incoming integrity after StagePublic.
	cl.checkBoth(t, "SELECT p_pk.code AS code FROM s_child.children WHERE id = 1", nil,
		[]*osmiav1.Column{{Name: "code", Type: "Nullable(STRING)"}},
		[]*osmiav1.Row{values(stringValue("k01"))}, false)
	cl.failsAs(t, violation("REFERENCE_VIOLATION"), "INSERT INTO s_child.children (id, pid, pcode, pad) VALUES (900, 9999, NULL, 'x')")
	cl.failsAs(t, violation("DEPENDENTS_EXIST"), "DELETE FROM s_parent.parents WHERE id = 1")

	// Orphan row fails validation with REFERENCE_VIOLATION and removes link from both child and parent.
	cl.batch(t, sqlStep("INSERT INTO s_child.no_idx (id, pid) VALUES (1, 9999)"))
	jidIdx := startValidateJob(t, cl, "START JOB ALTER TABLE s_child.no_idx ADD INDEX (pid)")
	if st, r := waitJobOutcome(t, cl, jidIdx); st != "SUCCEEDED" {
		t.Fatalf("ADD INDEX on no_idx = (%s, %s), want SUCCEEDED", st, r)
	}
	jidBad := startValidateJob(t, cl, "START JOB ALTER TABLE s_child.no_idx ADD LINK p_bad (pid) TO s_parent.parents ENFORCED")
	if st, r := waitJobOutcome(t, cl, jidBad); st != "FAILED" || r != "REFERENCE_VIOLATION" {
		t.Fatalf("orphan ADD LINK = (%s, %s), want (FAILED, REFERENCE_VIOLATION)", st, r)
	}
	cl.checkView(t, "SELECT link_name FROM system.links WHERE schema_name = 's_child' AND object_name = 'no_idx'", nil,
		[]*osmiav1.Column{{Name: "link_name", Type: "STRING"}},
		nil, true)
	// Parent still has finalized links from s_child.children, so DROP fails naming s_child.children.p_pk.
	cl.execDDLFails(t, failure{
		code:     connect.CodeFailedPrecondition,
		reason:   "DEPENDENTS_EXIST",
		metadata: map[string]string{"objectType": "LINK", "objectName": "s_child.children.p_pk"},
	}, sqlStep("DROP TABLE s_parent.parents"))
}

func TestJobsColLinkColumnarSealAndRewriteDuringWriteOnly(t *testing.T) {
	parallel(t)
	startHeldColumnar := func(t *testing.T, dir string) (*osmiaServer, func(string) map[string]any) {
		t.Helper()
		recordServerConfig(t, configSingleNode)
		p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
		ask(`{"op":"threshold","on":true}`)
		ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
		ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
		ask(`{"op":"resume"}`)
		s := awaitServer(t, p)
		t.Cleanup(func() {
			if code := s.stop(t); code != 0 {
				t.Errorf("osmia exited with %d on stop, want 0", code)
			}
		})
		return s, ask
	}
	ctrlFn := func(ask func(string) map[string]any) func(string) {
		return func(req string) { ask(req) }
	}

	// Case 1: .cpart sealed during WRITE_ONLY hold omits the staged column; after finalize,
	// queries must fall back to KV Store rather than returning NULL.
	t.Run("seal_during_write_only", func(t *testing.T) {
		dir := t.TempDir()
		s, ask := startHeldColumnar(t, dir)
		control := ctrlFn(ask)
		cl := newClient(t, s, entryGRPC)

		cl.execDDL(t, sqlStep("CREATE TABLE cw_t (id INT64, x INT64, pad STRING, PRIMARY KEY (id))"))
		bigPad := strings.Repeat("p", 1<<20+1024)
		cl.batch(t,
			sqlStep("INSERT INTO cw_t (id, x, pad) VALUES (1, 10, $p1), (2, 20, $p1), (3, 30, $p1), (4, 40, $p1)", stringValue(bigPad)),
		)
		jid := startValidateJob(t, cl, "START JOB ALTER TABLE cw_t ADD COLUMN g INT64 AS (x * 10) STORED")
		ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

		// Insert 300 rows during WRITE_ONLY and seal them into .cpart while g is still StageWriteOnly.
		var steps []*osmiav1.SqlStep
		for i := int64(10); i < 310; i++ {
			steps = append(steps, sqlStep("INSERT INTO cw_t (id, x, pad) VALUES ($p1, $p2, 's')", int64Value(i), int64Value(i*10)))
		}
		cl.batch(t, steps...)
		if !procrunner.Until(processLimit, func() bool {
			advanceClock(control, 200*time.Millisecond)
			return len(columnarFiles(t, dir)) > 0
		}) {
			t.Fatalf("expected .cpart sealed during WRITE_ONLY hold")
		}
		ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		if st, r := waitJobOutcome(t, cl, jid); st != "SUCCEEDED" {
			t.Fatalf("ADD COLUMN g = (%s, %s), want SUCCEEDED", st, r)
		}
		waitColumnType(t, cl, "cw_t", "g", "INT64")
		cl.checkBoth(t, "SELECT count(*) AS n FROM cw_t WHERE g IS NULL", nil,
			[]*osmiav1.Column{{Name: "n", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(0))}, false)
		cl.checkBoth(t, "SELECT g FROM cw_t WHERE x = 200", nil,
			[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(2000))}, false)
		cl.checkBoth(t, "SELECT g FROM cw_t WHERE id = 20", nil,
			[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(2000))}, false)

		// Immediate StagePublic ADD COLUMN ... DEFAULT <const> still reads origin default
		// from existing .cpart files without rewrite.
		rewriteBefore := columnarStepBytes(t, s, "rewrite")
		cl.execDDL(t, sqlStep("ALTER TABLE cw_t ADD COLUMN d INT64 DEFAULT 77"))
		cl.checkBoth(t, "SELECT d FROM cw_t WHERE x = 200", nil,
			[]*osmiav1.Column{{Name: "d", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(77))}, false)
		if got := columnarStepBytes(t, s, "rewrite"); got != rewriteBefore {
			t.Fatalf("immediate ADD COLUMN DEFAULT rewrote .cpart: %v -> %v", rewriteBefore, got)
		}
	})

	// Case 2: .cpart rewritten during WRITE_ONLY hold still omits the staged column; after finalize,
	// queries must fall back to KV Store rather than returning NULL.
	t.Run("rewrite_during_write_only", func(t *testing.T) {
		dir := t.TempDir()
		s, ask := startHeldColumnar(t, dir)
		control := ctrlFn(ask)
		cl := newClient(t, s, entryGRPC)

		cl.execDDL(t, sqlStep("CREATE TABLE rw_t (id INT64, x INT64, pad STRING, PRIMARY KEY (id))"))
		bigPad := strings.Repeat("p", 1<<20+1024)
		var steps []*osmiav1.SqlStep
		steps = append(steps,
			sqlStep("INSERT INTO rw_t (id, x, pad) VALUES (1, 10, $p1), (2, 20, $p1)", stringValue(bigPad)),
		)
		for i := int64(3); i <= 80; i++ {
			steps = append(steps, sqlStep("INSERT INTO rw_t (id, x, pad) VALUES ($p1, $p2, 's')", int64Value(i), int64Value(i*10)))
		}
		cl.batch(t, steps...)
		if !procrunner.Until(processLimit, func() bool {
			advanceClock(control, 200*time.Millisecond)
			return len(columnarFiles(t, dir)) > 0
		}) {
			t.Fatalf("expected initial .cpart before ADD COLUMN")
		}

		rewriteBefore := columnarStepBytes(t, s, "rewrite")
		jid := startValidateJob(t, cl, "START JOB ALTER TABLE rw_t ADD COLUMN g INT64 AS (x * 10) STORED")
		ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
		// Update row 1 so the sealed .cpart holds a dirty mark, let colbuild observe it,
		// then jump os_clock past colMarkAge to trigger a rewrite while g is still StageWriteOnly.
		for range 10 {
			advanceClock(control, time.Second)
			columnarStepBytes(t, s, "rewrite")
		}
		advanceClock(control, colMarkAge+time.Minute)
		if !procrunner.Until(processLimit, func() bool {
			advanceClock(control, 200*time.Millisecond)
			return columnarStepBytes(t, s, "rewrite") > rewriteBefore
		}) {
			t.Fatalf("expected .cpart rewrite during WRITE_ONLY hold (rewrite stayed %v)", rewriteBefore)
		}
		ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		if st, r := waitJobOutcome(t, cl, jid); st != "SUCCEEDED" {
			t.Fatalf("ADD COLUMN g = (%s, %s), want SUCCEEDED", st, r)
		}
		waitColumnType(t, cl, "rw_t", "g", "INT64")
		cl.checkBoth(t, "SELECT count(*) AS n FROM rw_t WHERE g IS NULL", nil,
			[]*osmiav1.Column{{Name: "n", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(0))}, false)
		cl.checkBoth(t, "SELECT g FROM rw_t WHERE x = 200", nil,
			[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(2000))}, false)
		cl.checkBoth(t, "SELECT g FROM rw_t WHERE id = 20", nil,
			[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(2000))}, false)
		cl.checkBoth(t, "SELECT g FROM rw_t WHERE x = 10", nil,
			[]*osmiav1.Column{{Name: "g", Type: "INT64"}},
			[]*osmiav1.Row{values(int64Value(100))}, false)
	})
}

func TestJobsColLinkAddColumnAutoIncrementPersistenceAndConcurrency(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)

	// Phase 1: Pure AUTO_INCREMENT backfill must persist its 0x04 counter across restart.
	p1, ask1 := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask1(`{"op":"resume"}`)
	s1 := awaitServer(t, p1)
	cl1 := newClient(t, s1, entryGRPC)
	cl1.execDDL(t, sqlStep("CREATE TABLE ai_persist (id INT64, x INT64, PRIMARY KEY (id))"))
	cl1.batch(t,
		sqlStep("INSERT INTO ai_persist (id, x) VALUES (1, 10), (2, 20), (3, 30)"),
	)
	jid1 := startValidateJob(t, cl1, "START JOB ALTER TABLE ai_persist ADD COLUMN seq INT64 AUTO_INCREMENT")
	if st, r := waitJobOutcome(t, cl1, jid1); st != "SUCCEEDED" {
		t.Fatalf("ai_persist ADD COLUMN AUTO_INCREMENT = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl1, "ai_persist", "seq", "INT64")
	if code := s1.stop(t); code != 0 {
		t.Fatalf("osmia stop before restart exited %d, want 0", code)
	}

	// Phase 2: Restart on the same data-dir; next INSERT must receive max(seq)+1 (4),
	// and concurrent StageWriteOnly INSERT on ai_conc must not be overwritten or duplicated.
	p2, ask2 := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask2(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	ask2(`{"op":"resume"}`)
	s2 := awaitServer(t, p2)
	t.Cleanup(func() {
		if code := s2.stop(t); code != 0 {
			t.Errorf("osmia exited with %d on stop, want 0", code)
		}
	})
	cl2 := newClient(t, s2, entryGRPC)
	cl2.batch(t, sqlStep("INSERT INTO ai_persist (id, x) VALUES (4, 40)"))
	cl2.checkBoth(t, "SELECT id, seq FROM ai_persist ORDER BY id", nil,
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "seq", Type: "INT64"}},
		[]*osmiav1.Row{
			values(int64Value(1), int64Value(1)),
			values(int64Value(2), int64Value(2)),
			values(int64Value(3), int64Value(3)),
			values(int64Value(4), int64Value(4)),
		}, false)

	cl2.execDDL(t, sqlStep("CREATE TABLE ai_conc (id INT64, x INT64, pad STRING, PRIMARY KEY (id))"))
	bigPad := strings.Repeat("p", 1<<20+1024)
	cl2.batch(t,
		sqlStep("INSERT INTO ai_conc (id, x, pad) VALUES (1, 10, $p1), (2, 20, $p1), (3, 30, $p1), (4, 40, $p1)", stringValue(bigPad)),
	)
	jid2 := startValidateJob(t, cl2, "START JOB ALTER TABLE ai_conc ADD COLUMN seq INT64 AUTO_INCREMENT")
	ask2(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
	// Foreground INSERT during StageWriteOnly receives seq = 2 after chunk 1 committed row 1 with seq = 1.
	cl2.batch(t, sqlStep("INSERT INTO ai_conc (id, x, pad) VALUES (5, 50, 'fg')"))
	ask2(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
	if st, r := waitJobOutcome(t, cl2, jid2); st != "SUCCEEDED" {
		t.Fatalf("ai_conc ADD COLUMN AUTO_INCREMENT = (%s, %s), want SUCCEEDED", st, r)
	}
	waitColumnType(t, cl2, "ai_conc", "seq", "INT64")
	cl2.batch(t, sqlStep("INSERT INTO ai_conc (id, x, pad) VALUES (6, 60, 'post')"))
	cl2.checkBoth(t, "SELECT id, seq FROM ai_conc ORDER BY id", nil,
		[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "seq", Type: "INT64"}},
		[]*osmiav1.Row{
			values(int64Value(1), int64Value(1)),
			values(int64Value(2), int64Value(3)),
			values(int64Value(3), int64Value(4)),
			values(int64Value(4), int64Value(5)),
			values(int64Value(5), int64Value(2)),
			values(int64Value(6), int64Value(6)),
		}, false)
}
