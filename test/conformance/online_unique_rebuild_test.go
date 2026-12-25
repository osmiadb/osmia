package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func waitPublicConstraint(t *testing.T, cl *client, table, name string) {
	t.Helper()
	eventually(t, "public constraint "+table+"."+name, func() bool {
		out, resp := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT constraint_name FROM system.constraints WHERE object_name = '" + table + "' AND constraint_name = '" + name + "'",
		})
		return out.code == 0 && len(resp.GetRows()) == 1
	})
}

func waitDDLSlotFree(t *testing.T, cl *client, probeSQL string) {
	t.Helper()
	eventually(t, "DDL slot free for "+probeSQL, func() bool {
		_, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			DryRun:     true,
			Statements: []*osmiav1.SqlStep{sqlStep(probeSQL)},
		})
		return err == nil
	})
}

func waitStartJobSlotFree(t *testing.T, cl *client, probeSQL string) {
	t.Helper()
	eventually(t, "StartJob DDL slot free for "+probeSQL, func() bool {
		_, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
			DryRun: true,
			Sql:    probeSQL,
		})
		return err == nil
	})
}

func TestOnlineUniqueAddAndDuplicateRollback(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE uniq_ok (id INT64, email Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE uniq_dup (id INT64, code STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO uniq_ok (id, email) VALUES (1, 'a@example'), (2, NULL), (3, NULL)"),
				sqlStep("INSERT INTO uniq_dup (id, code) VALUES (1, 'dup'), (2, 'dup')"),
			)

			// Happy path with multiple NULLs.
			out, res, hdrs := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE uniq_ok ADD CONSTRAINT u_email UNIQUE (email)",
			})
			if out.code != 0 || res.GetJobId() == "" || res.GetReplayed() {
				t.Fatalf("StartJob ADD UNIQUE = (%+v, %+v), want new job", out, res)
			}
			parseCatalogVersionHeader(t, "StartJob ADD UNIQUE", hdrs)
			waitPublicConstraint(t, cl, "uniq_ok", "u_email")

			checkOK := func(cl *client) {
				t.Helper()
				cl.checkView(t, "SELECT constraint_name, constraint_type FROM system.constraints WHERE object_name = 'uniq_ok' AND constraint_name = 'u_email'", nil,
					[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}, {Name: "constraint_type", Type: "STRING"}},
					[]*osmiav1.Row{values(stringValue("u_email"), stringValue("UNIQUE"))}, false)
				cl.fails(t, wantUniqueViolation("public.uniq_ok", "u_email"), sqlStep("INSERT INTO uniq_ok (id, email) VALUES (4, 'a@example')"))
				cl.checkBoth(t, "SELECT id FROM uniq_ok WHERE email = 'a@example'", nil,
					[]*osmiav1.Column{{Name: "id", Type: "INT64"}},
					[]*osmiav1.Row{values(int64Value(1))}, false)
			}
			checkOK(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				checkOK(cl)
			}

			// Duplicate rows fail with UNIQUE_VIOLATION and roll back the constraint cleanly.
			outDup, resDup, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE uniq_dup ADD CONSTRAINT u_code UNIQUE (code)",
			})
			if outDup.code != 0 || resDup.GetJobId() == "" {
				t.Fatalf("StartJob ADD UNIQUE dup = (%+v, %+v)", outDup, resDup)
			}
			waitDDLSlotFree(t, cl, "ALTER TABLE uniq_dup DROP COLUMN code")
			cl.checkView(t, "SELECT constraint_name FROM system.constraints WHERE object_name = 'uniq_dup' ORDER BY constraint_name", nil,
				[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}},
				[]*osmiav1.Row{values(stringValue("_pkey"))}, true)
			cl.batch(t, sqlStep("INSERT INTO uniq_dup (id, code) VALUES (3, 'dup')"))

			// Removing duplicates lets the retry succeed cleanly.
			cl.batch(t, sqlStep("DELETE FROM uniq_dup WHERE id IN (2, 3)"))
			retryOut, retryRes, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE uniq_dup ADD CONSTRAINT u_code UNIQUE (code)",
			})
			if retryOut.code != 0 || retryRes.GetJobId() == "" {
				t.Fatalf("retry StartJob ADD UNIQUE = (%+v, %+v)", retryOut, retryRes)
			}
			waitPublicConstraint(t, cl, "uniq_dup", "u_code")
		},
	})
}

func TestOnlineRebuildIndexAndConstraintWithPeers(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE rb_parent (id INT64, code STRING, tag INT64, PRIMARY KEY (id), INDEX (tag), CONSTRAINT u_code UNIQUE (code))"),
				sqlStep("CREATE TABLE rb_child (id INT64, pcode STRING, PRIMARY KEY (id), INDEX (pcode), LINK p_link (pcode) TO rb_parent (code) ENFORCED)"),
				sqlStep("CREATE STREAM rb_stream (pcode STRING, LINK s_link (pcode) TO rb_parent (code))"),
				sqlStep("CREATE QUEUE rb_queue (pcode STRING, LINK q_link (pcode) TO rb_parent (code))"),
				sqlStep("CREATE TABLE rb_drop (id INT64, code STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO rb_parent (id, code, tag) VALUES (1, 'c1', 10), (2, 'c2', 20)"),
				sqlStep("INSERT INTO rb_child (id, pcode) VALUES (1, 'c1')"),
				sqlStep("INSERT INTO rb_drop (id, code) VALUES (1, 'd1')"),
			)

			// REBUILD INDEX.
			outIx, resIx, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE rb_parent REBUILD INDEX (tag)",
			})
			if outIx.code != 0 || resIx.GetJobId() == "" {
				t.Fatalf("StartJob REBUILD INDEX = (%+v, %+v)", outIx, resIx)
			}
			waitDDLSlotFree(t, cl, "ALTER TABLE rb_parent DROP INDEX (tag)")
			cl.checkBoth(t, "SELECT id FROM rb_parent WHERE tag = 20", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(2))}, false)

			// REBUILD CONSTRAINT with *Table, *Stream, and *Queue peers.
			outU, resU, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE rb_parent REBUILD CONSTRAINT u_code",
			})
			if outU.code != 0 || resU.GetJobId() == "" {
				t.Fatalf("StartJob REBUILD CONSTRAINT = (%+v, %+v)", outU, resU)
			}
			waitStartJobSlotFree(t, cl, "START JOB ALTER TABLE rb_parent REBUILD CONSTRAINT u_code")

			checkAfter := func(cl *client) {
				t.Helper()
				cl.checkView(t, "SELECT constraint_name, key_encoding_version FROM system.constraints WHERE object_name = 'rb_parent' AND constraint_name = 'u_code'", nil,
					[]*osmiav1.Column{{Name: "constraint_name", Type: "STRING"}, {Name: "key_encoding_version", Type: "Nullable(UINT64)"}},
					[]*osmiav1.Row{values(stringValue("u_code"), uint64Value(1))}, false)
				cl.fails(t, wantUniqueViolation("public.rb_parent", "u_code"), sqlStep("INSERT INTO rb_parent (id, code, tag) VALUES (3, 'c1', 30)"))
				cl.failsAs(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST"}, "DELETE FROM rb_parent WHERE id = 1")
				cl.checkBoth(t, "SELECT id, p_link.code AS pcode FROM rb_child WHERE id = 1", nil,
					[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "pcode", Type: "STRING"}},
					[]*osmiav1.Row{values(int64Value(1), stringValue("c1"))}, false)
			}
			checkAfter(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				checkAfter(cl)
			}

			// PAUSE / RESUME / KILL JOB + DROP TABLE CASCADE on ADD CONSTRAINT UNIQUE under PAUSE BACKGROUND.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND failed: %+v", got)
			}
			outBg, resBg, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE rb_drop ADD CONSTRAINT u_drop UNIQUE (code)",
			})
			if outBg.code != 0 || resBg.GetJobId() == "" {
				t.Fatalf("StartJob under PAUSE BACKGROUND = (%+v, %+v)", outBg, resBg)
			}
			pRes, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB '" + resBg.GetJobId() + "'"})
			if err != nil || pRes.GetState() != "PAUSED" || !pRes.GetChanged() {
				t.Fatalf("PAUSE JOB = (%+v, %v), want PAUSED changed=true", pRes, err)
			}
			rRes, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "RESUME JOB '" + resBg.GetJobId() + "'"})
			if err != nil || rRes.GetState() != "RUNNING" || !rRes.GetChanged() {
				t.Fatalf("RESUME JOB = (%+v, %v), want RUNNING changed=true", rRes, err)
			}
			kRes, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + resBg.GetJobId() + "'"})
			if err != nil || kRes.GetState() != "KILLED" || !kRes.GetChanged() {
				t.Fatalf("KILL JOB = (%+v, %v), want KILLED changed=true", kRes, err)
			}

			// Start another ADD CONSTRAINT UNIQUE and drop the table with CASCADE.
			outCas, resCas, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE rb_drop ADD CONSTRAINT u_drop2 UNIQUE (code)",
			})
			if outCas.code != 0 || resCas.GetJobId() == "" {
				t.Fatalf("StartJob before CASCADE = (%+v, %+v)", outCas, resCas)
			}
			cl.execDDL(t, sqlStep("DROP TABLE rb_drop CASCADE"))
			kCas, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "KILL JOB '" + resCas.GetJobId() + "'"})
			if err != nil || kCas.GetState() != "KILLED" || kCas.GetChanged() {
				t.Fatalf("KILL JOB after CASCADE = (%+v, %v), want KILLED changed=false", kCas, err)
			}
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND failed: %+v", got)
			}
		},
	})
}
