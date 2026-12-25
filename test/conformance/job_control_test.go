package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// TestControlJobLifecycleDropCascadeAndSharedKill verifies PAUSE/RESUME/KILL
// JOB state transitions and idempotent convergence, DROP TABLE/SCHEMA
// [CASCADE] JOB_IN_PROGRESS enforcement with metadata.jobId, and ADD INDEX ->
// KILL -> ADD INDEX on a SHARED table.
func TestControlJobLifecycleDropCascadeAndSharedKill(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA jc"),
				sqlStep("CREATE TABLE jc.sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE jc.plain (id INT64, k INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO jc.sh (id, k) VALUES (1, 10), (2, 20)"))

			// Quiesce background runner so state transitions and DROP checks run deterministically before completion.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND: %+v", got)
			}

			// Pause, idempotent pause, resume, idempotent resume, kill, idempotent kill.
			_, sj, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE jc.sh ADD INDEX (k)",
			})
			jid := sj.GetJobId()
			if jid == "" {
				t.Fatal("expected non-empty job_id")
			}
			ctrl := func(sql string) (*osmiav1.ControlJobResponse, outcome) {
				res, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql})
				return res, record(t, "ControlJob", res, err)
			}

			if res, out := ctrl("PAUSE JOB '" + jid + "'"); out.code != 0 || res.GetState() != "PAUSED" {
				t.Fatalf("PAUSE JOB = (%+v, %+v), want state=PAUSED", res, out)
			}
			if res, out := ctrl("PAUSE JOB '" + jid + "'"); out.code != 0 || res.GetState() != "PAUSED" || res.GetChanged() {
				t.Fatalf("repeat PAUSE JOB = (%+v, %+v), want state=PAUSED changed=false", res, out)
			}
			if res, out := ctrl("RESUME JOB '" + jid + "'"); out.code != 0 || res.GetState() != "RUNNING" {
				t.Fatalf("RESUME JOB = (%+v, %+v), want state=RUNNING", res, out)
			}
			if res, out := ctrl("KILL JOB '" + jid + "'"); out.code != 0 || res.GetState() != "KILLED" {
				t.Fatalf("KILL JOB = (%+v, %+v), want state=KILLED", res, out)
			}
			if res, out := ctrl("KILL JOB '" + jid + "'"); out.code != 0 || res.GetState() != "KILLED" || res.GetChanged() {
				t.Fatalf("repeat KILL JOB = (%+v, %+v), want state=KILLED changed=false", res, out)
			}
			if _, out := ctrl("PAUSE JOB '" + jid + "'"); out.code != connect.CodeFailedPrecondition || out.reason != "INVALID_STATE" {
				t.Fatalf("PAUSE killed job = %+v, want INVALID_STATE", out)
			}

			// DROP TABLE and DROP SCHEMA without CASCADE fail JOB_IN_PROGRESS with metadata.jobId.
			_, sjDrop, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE jc.plain ADD INDEX (k)",
			})
			dropID := sjDrop.GetJobId()
			for _, ddl := range []string{"DROP TABLE jc.plain", "DROP SCHEMA jc"} {
				res, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
					Statements: []*osmiav1.SqlStep{sqlStep(ddl)},
				})
				got := outcomeOf(t, "ExecuteCatalogTx", res, err)
				if got.code != connect.CodeFailedPrecondition || got.reason != "JOB_IN_PROGRESS" || got.metadata["jobId"] != dropID {
					t.Fatalf("%s = %+v, want JOB_IN_PROGRESS with jobId=%s", ddl, got, dropID)
				}
			}

			// Re-run ADD INDEX on the same SHARED table after KILL and resume background to verify completion.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); got.code != 0 {
				t.Fatalf("RESUME BACKGROUND: %+v", got)
			}
			if out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE jc.sh ADD INDEX (k)",
			}); out.code != 0 {
				t.Fatalf("second SHARED ADD INDEX after KILL failed: %+v", out)
			}
			waitPublicIndex(t, cl, "sh", "k")
			_, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM jc.sh WHERE k = 20"})
			if len(rows.GetRows()) != 1 {
				t.Fatalf("SHARED index query returned %d rows, want 1", len(rows.GetRows()))
			}

			// DROP SCHEMA CASCADE with a live active job kills it and drops the schema.
			if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
				t.Fatalf("PAUSE BACKGROUND 2: %+v", got)
			}
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA jc2"),
				sqlStep("CREATE TABLE jc2.t (id INT64, k INT64, PRIMARY KEY (id))"),
			)
			_, sjC2, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE jc2.t ADD INDEX (k)",
			})
			c2ID := sjC2.GetJobId()
			cl.execDDL(t, sqlStep("DROP SCHEMA jc2 CASCADE"))
			if res, out := ctrl("KILL JOB '" + c2ID + "'"); out.code != 0 || res.GetState() != "KILLED" || res.GetChanged() {
				t.Fatalf("KILL JOB after DROP SCHEMA CASCADE = (%+v, %+v), want state=KILLED changed=false", res, out)
			}
		},
	})
}
