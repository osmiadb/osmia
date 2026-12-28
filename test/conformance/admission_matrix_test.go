package conformance

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestAdmissionMatrix(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	p, control := startControlled(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"})
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	writerTok, writerHex := makeBearerToken(t)
	otherTok, otherHex := makeBearerToken(t)
	caTok, caHex := makeBearerToken(t)
	coTok, coHex := makeBearerToken(t)
	ddlTok, ddlHex := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE SCHEMA s1"),
			sqlStep("CREATE SCHEMA s2"),
			sqlStep("CREATE TABLE r (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE other_tbl (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE g (id INT64, v Nullable(INT64), PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE ren (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE s1.t1 (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE s2.t2 (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
			sqlStep("CREATE TABLE parent (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_idx (id INT64, k INT64, v INT64, existing_col INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_uniq (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_chk (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_col (id INT64, k INT64, v INT64, existing_col INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_lnk (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))"),
			sqlStep("CREATE ROLE writer"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO writer"),
			sqlStep("GRANT FENCE ON TENANT TYPE tk_string TO writer"),
			sqlStep("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.r TO writer"),
			sqlStep("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.g TO writer"),
			sqlStep("GRANT SELECT, UPDATE, JOB ON TABLE public.ren TO writer"),
			sqlStep("CREATE ROLE other"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
			sqlStep("GRANT FENCE ON TENANT TYPE tk_string TO other"),
			sqlStep("GRANT SELECT, INSERT, UPDATE, DELETE, JOB ON TABLE public.other_tbl TO other"),
			sqlStep("CREATE ROLE creator_any"),
			sqlStep("GRANT CREATE SCHEMA TO creator_any"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO creator_any"),
			sqlStep("GRANT CREATE, ALTER ON SCHEMA s2 TO creator_any"),
			sqlStep("GRANT SELECT, UPDATE, JOB ON TABLE s2.t2 TO creator_any"),
			sqlStep("CREATE ROLE creator_only"),
			sqlStep("GRANT CREATE SCHEMA TO creator_only"),
			sqlStep("GRANT CREATE, ALTER ON SCHEMA s2 TO creator_only"),
			sqlStep("GRANT SELECT, UPDATE, JOB ON TABLE s2.t2 TO creator_only"),
			sqlStep("CREATE ROLE ddl_role"),
			sqlStep("GRANT ALTER ON SCHEMA public TO ddl_role"),
			sqlStep("CREATE TOKEN tok_writer WITH (role = 'writer', sha256 = '" + writerHex + "')"),
			sqlStep("CREATE TOKEN tok_other WITH (role = 'other', sha256 = '" + otherHex + "')"),
			sqlStep("CREATE TOKEN tok_ca WITH (role = 'creator_any', sha256 = '" + caHex + "')"),
			sqlStep("CREATE TOKEN tok_co WITH (role = 'creator_only', sha256 = '" + coHex + "')"),
			sqlStep("CREATE TOKEN tok_ddl WITH (role = 'ddl_role', sha256 = '" + ddlHex + "')"),
		},
	}); err != nil {
		t.Fatalf("admin setup: %v", err)
	}
	writer := newBearerClient(t, s, writerTok)
	other := newBearerClient(t, s, otherTok)
	creatorAny := newBearerClient(t, s, caTok)
	creatorOnly := newBearerClient(t, s, coTok)
	ddlClient := newBearerClient(t, s, ddlTok)
	ta := fenceToken("a")
	tb := fenceToken("b")

	// 1. SB-1: TENANT_FENCED beats recorded-key PERMISSION_DENIED across ExecuteTx, StartJob DML, and Transaction.
	tnSB1 := tenantKey("sb1")
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tnSB1,
		FenceToken:     ta,
		IdempotencyKey: "k-sb1-tx",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("INSERT INTO r (id) VALUES (1)")},
	}); out.code != 0 {
		t.Fatalf("seed sb1 tx: %s", out)
	}
	if out := other.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tnSB1,
		FenceToken:     tb,
		IdempotencyKey: "k-sb1-tx",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO other_tbl (id) VALUES (1)")},
	}); out.code != connect.CodeFailedPrecondition || out.reason != "TENANT_FENCED" {
		t.Fatalf("sb1 ExecuteTx = %s, want TENANT_FENCED", out)
	}
	outSB1Job, sb1Job, _ := startJobWithHeaders(t, writer, &osmiav1.StartJobRequest{
		Tenant:         tnSB1,
		FenceToken:     ta,
		Sql:            "START JOB UPDATE r SET v = 2 WHERE id = 999",
		IdempotencyKey: "k-sb1-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if outSB1Job.code != 0 || sb1Job.GetJobId() == "" {
		t.Fatalf("seed sb1 job: (%s, %+v)", outSB1Job, sb1Job)
	}
	if out, _, _ := startJobWithHeaders(t, other, &osmiav1.StartJobRequest{
		Tenant:         tnSB1,
		FenceToken:     tb,
		Sql:            "START JOB UPDATE other_tbl SET v = 2 WHERE id = 999",
		IdempotencyKey: "k-sb1-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	}); out.code != connect.CodeFailedPrecondition || out.reason != "TENANT_FENCED" {
		t.Fatalf("sb1 StartJob = %s, want TENANT_FENCED", out)
	}
	txSB1 := other.begin(t, &osmiav1.BeginTx{
		Tenant:         tnSB1,
		FenceToken:     tb,
		IdempotencyKey: "k-sb1-tx",
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if out, _ := txSB1.call(t, "Execute", executeMessage(sqlStep("INSERT INTO other_tbl (id) VALUES (1)"))); out.code != connect.CodeFailedPrecondition || out.reason != "TENANT_FENCED" {
		t.Fatalf("sb1 Transaction = %s, want TENANT_FENCED", out)
	}

	// 2. SB-2: BeginTx succeeds when initial fence passes, and UNFENCE same-digest StartJob DML replays.
	waitTenantJobState(t, admin, "sb1", ta, sb1Job.GetJobId(), "SUCCEEDED")
	if out := writer.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tnSB1,
		FenceToken: ta,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("unfence sb1: %s", out)
	}
	txSB2 := writer.begin(t, &osmiav1.BeginTx{Tenant: tnSB1})
	if out, _ := txSB2.call(t, "Execute", executeMessage(sqlStep("INSERT INTO r (id) VALUES (2)"))); out.code != 0 {
		t.Fatalf("sb2 execute: %s", out)
	}
	if out, _ := txSB2.call(t, "Commit", commitMessage); out.code != 0 {
		t.Fatalf("sb2 commit: %s", out)
	}
	if out, rep, _ := startJobWithHeaders(t, writer, &osmiav1.StartJobRequest{
		Tenant:         tnSB1,
		FenceToken:     ta,
		Sql:            "START JOB UPDATE r SET v = 2 WHERE id = 999",
		IdempotencyKey: "k-sb1-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	}); out.code != 0 || !rep.GetReplayed() {
		t.Fatalf("post-UNFENCE StartJob replay = (%s, replayed=%v), want OK replayed=true", out, rep.GetReplayed())
	}

	// 3. Global StartJob DML same-key replay succeeds.
	if out, _, _ := startJobWithHeaders(t, writer, &osmiav1.StartJobRequest{
		Sql:            "START JOB UPDATE g SET v = 1 WHERE id = 999",
		IdempotencyKey: "k-g-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	}); out.code != 0 {
		t.Fatalf("seed global job: %s", out)
	}
	if out, rep, _ := startJobWithHeaders(t, writer, &osmiav1.StartJobRequest{
		Sql:            "START JOB UPDATE g SET v = 1 WHERE id = 999",
		IdempotencyKey: "k-g-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	}); out.code != 0 || !rep.GetReplayed() {
		t.Fatalf("global StartJob replay = (%s, replayed=%v), want OK replayed=true", out, rep.GetReplayed())
	}

	// 4. Renamed table + new same-name table StartJob DML replay.
	tnRen := tenantKey("ren1")
	renReq := &osmiav1.StartJobRequest{
		Tenant:         tnRen,
		Sql:            "START JOB UPDATE ren SET v = 2 WHERE id = 999",
		IdempotencyKey: "k-ren-job",
		IdempotencyTtl: durationpb.New(time.Hour),
	}
	outRen, firstRen, _ := startJobWithHeaders(t, writer, renReq)
	if outRen.code != 0 {
		t.Fatalf("seed renamed job: %s", outRen)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("ALTER TABLE ren RENAME TO ren_old"),
			sqlStep("CREATE TABLE ren (tn tk_string, id INT64, v Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (tn)"),
		},
	}); err != nil {
		t.Fatalf("rename table: %v", err)
	}
	if out, rep, _ := startJobWithHeaders(t, writer, renReq); out.code != 0 || !rep.GetReplayed() || rep.GetJobId() != firstRen.GetJobId() {
		t.Fatalf("renamed StartJob replay = (%s, %+v), want replayed jobId=%s", out, rep, firstRen.GetJobId())
	}

	// 5. CROSS TENANT post-DROP SCHEMA denial vs ExecuteCatalogTx collision preservation.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "meta-cat",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s1.cat_seed (id INT64, PRIMARY KEY (id))")},
	}); err != nil {
		t.Fatalf("seed meta-cat: %v", err)
	}
	if out, _, _ := startJobWithHeaders(t, admin, &osmiav1.StartJobRequest{
		Sql:            "START JOB CROSS TENANT UPDATE s1.t1 SET v = 2 WHERE id = 999",
		IdempotencyKey: "meta-cross",
		IdempotencyTtl: durationpb.New(time.Hour),
	}); out.code != 0 {
		t.Fatalf("seed meta-cross: %s", out)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP SCHEMA s1 CASCADE")},
	}); err != nil {
		t.Fatalf("drop s1: %v", err)
	}
	if _, err := creatorAny.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "meta-cross",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s2.col1 (id INT64, PRIMARY KEY (id))")},
	}); outcomeOf(t, "ExecuteCatalogTx", nil, err).code != connect.CodePermissionDenied {
		t.Fatalf("creator_any collision on dropped CROSS TENANT = %v, want PermissionDenied", err)
	}
	if _, err := creatorOnly.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "meta-cross",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s2.col2 (id INT64, PRIMARY KEY (id))")},
	}); outcomeOf(t, "ExecuteCatalogTx", nil, err).code != connect.CodePermissionDenied {
		t.Fatalf("creator_only collision on dropped CROSS TENANT = %v, want PermissionDenied", err)
	}
	if _, err := creatorAny.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "meta-cat",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s2.col3 (id INT64, PRIMARY KEY (id))")},
	}); outcomeOf(t, "ExecuteCatalogTx", nil, err).reason != "IDEMPOTENCY_KEY_REUSED" {
		t.Fatalf("creator_any collision on dropped ExecuteCatalogTx = %v, want IDEMPOTENCY_KEY_REUSED", err)
	}

	// 6. Query-only ExecuteTx with idempotency_key rejects with INVALID_REQUEST (no stepIndex) even when fenced.
	qoOut := other.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tnSB1,
		FenceToken:     tb,
		IdempotencyKey: "k-qo",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("SELECT 1")},
	})
	checkFailure(t, "query-only rejection", qoOut, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

	// 7. All 5 online DDL job shapes: JOB_IN_PROGRESS + jobId on fresh/keyless, IDEMPOTENCY_KEY_REUSED on mismatched key,
	// plus ordinary duplicate-column negative control returning OBJECT_ALREADY_EXISTS.
	// Hold DDL finalization so every job remains active deterministically across resends.
	control(`{"op":"fault","kind":"disk","name":"job_finalize_hold","on":true}`)
	defer control(`{"op":"fault","kind":"disk","name":"job_finalize_hold","on":false}`)
	for _, tc := range []struct {
		name string
		key  string
		sql  string
	}{
		{"addIndex", "k-oddl-idx", "START JOB ALTER TABLE t_idx ADD INDEX (v)"},
		{"addUnique", "k-oddl-uniq", "START JOB ALTER TABLE t_uniq ADD CONSTRAINT u_v UNIQUE (v)"},
		{"addCheck", "k-oddl-chk", "START JOB ALTER TABLE t_chk ADD CONSTRAINT c_k CHECK (k >= 0)"},
		{"addColumnStored", "k-oddl-col", "START JOB ALTER TABLE t_col ADD COLUMN g INT64 AS (k + 1) STORED"},
		{"addLink", "k-oddl-lnk", "START JOB ALTER TABLE t_lnk ADD LINK p (pid) TO parent (id) ENFORCED"},
	} {
		out, first, _ := startJobWithHeaders(t, ddlClient, &osmiav1.StartJobRequest{
			Sql:            tc.sql,
			IdempotencyKey: tc.key,
			IdempotencyTtl: durationpb.New(time.Hour),
		})
		if out.code != 0 || first.GetJobId() == "" {
			t.Fatalf("%s start = (%s, %+v), want OK", tc.name, out, first)
		}
		keylessOut, _, _ := startJobWithHeaders(t, ddlClient, &osmiav1.StartJobRequest{Sql: tc.sql})
		if keylessOut.reason != "JOB_IN_PROGRESS" || keylessOut.metadata["jobId"] != first.GetJobId() {
			t.Fatalf("%s keyless resend = %s, want JOB_IN_PROGRESS jobId=%s", tc.name, keylessOut, first.GetJobId())
		}
		freshOut, _, _ := startJobWithHeaders(t, ddlClient, &osmiav1.StartJobRequest{
			Sql:            tc.sql,
			IdempotencyKey: tc.key + "-fresh",
			IdempotencyTtl: durationpb.New(time.Hour),
		})
		if freshOut.reason != "JOB_IN_PROGRESS" || freshOut.metadata["jobId"] != first.GetJobId() {
			t.Fatalf("%s fresh-key resend = %s, want JOB_IN_PROGRESS jobId=%s", tc.name, freshOut, first.GetJobId())
		}
		mmOut, _, _ := startJobWithHeaders(t, ddlClient, &osmiav1.StartJobRequest{
			Sql:            tc.sql,
			IdempotencyKey: tc.key,
			IdempotencyTtl: durationpb.New(2 * time.Hour),
		})
		if mmOut.reason != "IDEMPOTENCY_KEY_REUSED" {
			t.Fatalf("%s mismatched-key resend = %s, want IDEMPOTENCY_KEY_REUSED", tc.name, mmOut)
		}
	}
	dupColOut, _, _ := startJobWithHeaders(t, ddlClient, &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE t_idx ADD COLUMN existing_col INT64",
	})
	if dupColOut.reason != "OBJECT_ALREADY_EXISTS" {
		t.Fatalf("ordinary duplicate column during ADD INDEX = %s, want OBJECT_ALREADY_EXISTS", dupColOut)
	}
	immAddOut := outcomeOf(t, "ExecuteCatalogTx", nil, func() error {
		_, err := ddlClient.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep("ALTER TABLE t_col ADD COLUMN g INT64")},
		})
		return err
	}())
	if immAddOut.reason != "OBJECT_ALREADY_EXISTS" {
		t.Fatalf("immediate ADD COLUMN colliding with backfill = %s, want OBJECT_ALREADY_EXISTS", immAddOut)
	}
}
