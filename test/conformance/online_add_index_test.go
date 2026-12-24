package conformance

import (
	"errors"
	"io"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func startJobWithHeaders(t *testing.T, cl *client, req *osmiav1.StartJobRequest) (outcome, *osmiav1.StartJobResponse, []string) {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	res, err := cl.db.StartJob(ctx, req)
	return outcomeOf(t, "StartJob", res, err), res, info.ResponseHeader().Values(catalogVersionHeader)
}

func queryUnrecorded(t *testing.T, cl *client, req *osmiav1.QueryRequest) (outcome, *osmiav1.QueryResponse) {
	t.Helper()
	all := &osmiav1.QueryResponse{}
	stream, err := cl.db.Query(t.Context(), req)
	if err != nil {
		return outcomeOf(t, "Query", nil, err), all
	}
	for first := true; ; first = false {
		part, err := stream.Receive()
		if err != nil {
			_ = stream.Close()
			if errors.Is(err, io.EOF) {
				return outcome{method: "Query"}, all
			}
			return outcomeOf(t, "Query", nil, err), all
		}
		if first {
			all.Columns = part.GetColumns()
		}
		all.Rows = append(all.Rows, part.GetRows()...)
	}
}

func waitPublicIndex(t *testing.T, cl *client, table, col string) {
	t.Helper()
	eventually(t, "public index "+table+"."+col, func() bool {
		out, resp := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
			Sql: "SELECT object_name, column_name FROM system.indexes WHERE object_name = '" + table + "' AND column_name = '" + col + "'",
		})
		return out.code == 0 && len(resp.GetRows()) == 1
	})
}

func TestOnlineAddIndexAllTableKindsAndSharedRebuild(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE g (id INT64, k INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE sh (id INT64, k INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE tn_t (tn tk_string, id INT64, k INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO g (id, k) VALUES (1, 10), (2, 20)"),
				sqlStep("INSERT INTO sh (id, k) VALUES (1, 10), (2, 20)"),
			)
			for _, tid := range []string{"alpha", "beta", "gamma"} {
				if _, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					Tenant: tenantKey(tid),
					Steps:  []*osmiav1.SqlStep{sqlStep("INSERT INTO tn_t (id, k) VALUES (1, 100), (2, 200)")},
				}); err != nil {
					t.Fatalf("insert tenant %s failed: %v", tid, err)
				}
			}

			for _, tbl := range []string{"g", "sh", "tn_t"} {
				out, res, hdrs := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
					Sql: "START JOB ALTER TABLE " + tbl + " ADD INDEX (k)",
				})
				if out.code != 0 {
					t.Fatalf("StartJob ADD INDEX on %s failed: %+v", tbl, out)
				}
				if res.GetJobId() == "" || res.GetReplayed() {
					t.Fatalf("StartJob ADD INDEX on %s = %+v, want non-empty job_id", tbl, res)
				}
				parseCatalogVersionHeader(t, "StartJob "+tbl, hdrs)
				waitPublicIndex(t, cl, tbl, "k")
			}

			_, gRows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM g WHERE k = 20"})
			if len(gRows.GetRows()) != 1 {
				t.Fatalf("global index query returned %d rows, want 1", len(gRows.GetRows()))
			}
			_, shRows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM sh WHERE k = 10"})
			if len(shRows.GetRows()) != 1 {
				t.Fatalf("shared index query returned %d rows, want 1", len(shRows.GetRows()))
			}
			for _, tid := range []string{"alpha", "beta", "gamma"} {
				_, tnRows := cl.query(t, &osmiav1.QueryRequest{
					Tenant: tenantKey(tid),
					Sql:    "SELECT id FROM tn_t WHERE k = 200",
				})
				if len(tnRows.GetRows()) != 1 {
					t.Fatalf("tenant %s index query returned %d rows, want 1", tid, len(tnRows.GetRows()))
				}
			}

			// SHARED rebuild path: ADD INDEX -> DROP INDEX -> INSERT -> ADD INDEX.
			cl.execDDL(t, sqlStep("ALTER TABLE sh DROP INDEX (k)"))
			cl.batch(t, sqlStep("INSERT INTO sh (id, k) VALUES (3, 30)"))
			out, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE sh ADD INDEX (k)",
			})
			if out.code != 0 {
				t.Fatalf("second StartJob ADD INDEX on sh failed: %+v", out)
			}
			waitPublicIndex(t, cl, "sh", "k")
			for _, wantK := range []string{"10", "20", "30"} {
				_, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM sh WHERE k = " + wantK})
				if len(rows.GetRows()) != 1 {
					t.Fatalf("rebuilt shared index query k=%s returned %d rows, want 1", wantK, len(rows.GetRows()))
				}
			}
			cl.batch(t, sqlStep("INSERT INTO sh (id, k) VALUES (4, 40)"))
			_, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM sh WHERE k = 40"})
			if len(rows.GetRows()) != 1 {
				t.Fatalf("post-rebuild insert query returned %d rows, want 1", len(rows.GetRows()))
			}
		},
	})
}

func TestStartJobIdempotencyPauseResumeRestartAndTagStats(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE pj (id INT64, k INT64, v INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO pj (id, k, v) VALUES (1, 10, 100)"))

			// dry_run with idempotency_key is rejected.
			badDry, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:            "START JOB ALTER TABLE pj ADD INDEX (k)",
				DryRun:         true,
				IdempotencyKey: "dry-bad",
			})
			if badDry.code != connect.CodeInvalidArgument || badDry.reason != "INVALID_REQUEST" {
				t.Fatalf("dry_run with key = %+v, want INVALID_REQUEST", badDry)
			}

			// dry_run returns empty job_id and creates no index.
			dryOut, dryRes, dryHdrs := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:    "START JOB ALTER TABLE pj ADD INDEX (k)",
				DryRun: true,
			})
			if dryOut.code != 0 || dryRes.GetJobId() != "" {
				t.Fatalf("dry_run = (%+v, %+v), want OK with empty job_id", dryOut, dryRes)
			}
			parseCatalogVersionHeader(t, "dry_run StartJob", dryHdrs)

			// Pause background so job stays active and observable across checks and restart.
			if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); err != nil {
				t.Fatalf("PAUSE BACKGROUND failed: %v", err)
			}

			ttl := durationpb.New(time.Hour)
			startOut, startRes, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:            "START JOB ALTER TABLE pj ADD INDEX (k)",
				Tag:            "m35.online_idx",
				IdempotencyKey: "pj-idx-1",
				IdempotencyTtl: ttl,
			})
			if startOut.code != 0 || startRes.GetJobId() == "" || startRes.GetReplayed() {
				t.Fatalf("StartJob = (%+v, %+v), want OK with job_id", startOut, startRes)
			}
			jobID := startRes.GetJobId()

			// While paused, index must not become public.
			_, idxRows := cl.query(t, &osmiav1.QueryRequest{
				Sql: "SELECT column_name FROM system.indexes WHERE object_name = 'pj'",
			})
			if len(idxRows.GetRows()) != 0 {
				t.Fatalf("paused job published index prematurely: %+v", idxRows.GetRows())
			}

			// Duplicate StartJob and conflicting ALTER TABLE report JOB_IN_PROGRESS with metadata.jobId.
			dupOut, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql: "START JOB ALTER TABLE pj ADD INDEX (v)",
			})
			if dupOut.code != connect.CodeAborted && dupOut.code != connect.CodeFailedPrecondition {
				// Validate reason and metadata.jobId regardless of HTTP/gRPC code mapping.
				if dupOut.reason != "JOB_IN_PROGRESS" || dupOut.metadata["jobId"] != jobID {
					t.Fatalf("duplicate StartJob = %+v, want JOB_IN_PROGRESS jobId=%s", dupOut, jobID)
				}
			} else if dupOut.reason != "JOB_IN_PROGRESS" || dupOut.metadata["jobId"] != jobID {
				t.Fatalf("duplicate StartJob = %+v, want JOB_IN_PROGRESS jobId=%s", dupOut, jobID)
			}
			_, ddlErr := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
				Statements: []*osmiav1.SqlStep{sqlStep("ALTER TABLE pj DROP COLUMN k")},
			})
			ddlOut := outcomeOf(t, "ExecuteCatalogTx", nil, ddlErr)
			if ddlOut.code != connect.CodeFailedPrecondition || ddlOut.reason != "JOB_IN_PROGRESS" || ddlOut.metadata["jobId"] != jobID {
				t.Fatalf("conflicting ALTER TABLE = %+v, want FAILED_PRECONDITION JOB_IN_PROGRESS jobId=%s", ddlOut, jobID)
			}

			// Different idempotency_ttl changes the fingerprint -> IDEMPOTENCY_KEY_REUSED.
			ttlOut, _, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:            "START JOB ALTER TABLE pj ADD INDEX (k)",
				IdempotencyKey: "pj-idx-1",
				IdempotencyTtl: durationpb.New(2 * time.Hour),
			})
			if ttlOut.reason != "IDEMPOTENCY_KEY_REUSED" {
				t.Fatalf("different ttl = %+v, want IDEMPOTENCY_KEY_REUSED", ttlOut)
			}

			// Verify tag was recorded in system.statement_stats before restart.
			_, statsRows := cl.query(t, &osmiav1.QueryRequest{
				Sql: "SELECT tag FROM system.statement_stats WHERE tag = 'm35.online_idx'",
			})
			if len(statsRows.GetRows()) == 0 {
				t.Fatalf("system.statement_stats missing StartJob tag m35.online_idx")
			}

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
			}
			if _, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"}); err != nil {
				t.Fatalf("RESUME BACKGROUND failed: %v", err)
			}
			waitPublicIndex(t, cl, "pj", "k")

			// Replay after completion succeeds with original job_id.
			repOut, repRes, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:            "START JOB ALTER TABLE pj ADD INDEX (k)",
				IdempotencyKey: "pj-idx-1",
				IdempotencyTtl: ttl,
			})
			if repOut.code != 0 || !repRes.GetReplayed() || repRes.GetJobId() != jobID {
				t.Fatalf("post-completion replay = (%+v, %+v), want replayed job_id=%s", repOut, repRes, jobID)
			}

			// Replay after DROP TABLE still succeeds without binding SQL.
			cl.execDDL(t, sqlStep("DROP TABLE pj"))
			dropRepOut, dropRepRes, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
				Sql:            "START JOB ALTER TABLE pj ADD INDEX (k)",
				IdempotencyKey: "pj-idx-1",
				IdempotencyTtl: ttl,
			})
			if dropRepOut.code != 0 || !dropRepRes.GetReplayed() || dropRepRes.GetJobId() != jobID {
				t.Fatalf("post-drop replay = (%+v, %+v), want replayed job_id=%s", dropRepOut, dropRepRes, jobID)
			}
		},
	})
}

func TestOnlineAddIndexReplayAuthRevoke(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	e.admin.execDDL(t, sqlStep("CREATE TABLE rev_t (id INT64, k INT64, PRIMARY KEY (id))"))
	ddlCl := e.newRoleClient(t, "ddl", "GRANT ALTER ON SCHEMA public TO %s")
	ttl := durationpb.New(time.Hour)
	out, res, _ := startJobWithHeaders(t, ddlCl, &osmiav1.StartJobRequest{
		Sql:            "START JOB ALTER TABLE rev_t ADD INDEX (k)",
		IdempotencyKey: "rev-idx-1",
		IdempotencyTtl: ttl,
	})
	if out.code != 0 || res.GetJobId() == "" {
		t.Fatalf("StartJob with ALTER grant failed: (%+v, %+v)", out, res)
	}
	waitPublicIndex(t, e.admin, "rev_t", "k")

	// Revoke ALTER on public; replay must fail with PERMISSION_DENIED.
	e.admin.execDDL(t, sqlStep("REVOKE ALTER ON SCHEMA public FROM r_ddl_1"))
	revOut, _, _ := startJobWithHeaders(t, ddlCl, &osmiav1.StartJobRequest{
		Sql:            "START JOB ALTER TABLE rev_t ADD INDEX (k)",
		IdempotencyKey: "rev-idx-1",
		IdempotencyTtl: ttl,
	})
	if revOut.code != connect.CodePermissionDenied {
		t.Fatalf("post-REVOKE replay = %+v, want PERMISSION_DENIED", revOut)
	}
}
