package conformance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestTagCLIAndRPCValidationAndReplay(t *testing.T) {
	parallel(t)
	s := startServer(t)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE tag_t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE QUEUE tag_q (id INT64)"))

	const secret = "SECRET_RAW_TAG"
	checkInvalid := func(what string, got outcome) {
		t.Helper()
		if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
			t.Errorf("%s = %+v, want INVALID_VALUE", what, got)
		}
		if strings.Contains(got.message, secret) {
			t.Errorf("%s leaked raw tag bytes: %q", what, got.message)
		}
	}

	// Invalid tag fails with INVALID_VALUE across all 5 tagged RPCs without
	// echoing raw bytes.
	qStream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1", Tag: secret})
	if err == nil {
		_, err = qStream.Receive()
		_ = qStream.Close()
	}
	checkInvalid("Query.tag", record(t, "Query", nil, err))
	checkInvalid("ExecuteTx.tag", cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO tag_t (id) VALUES (1)"}},
		Tag:   secret,
	}))
	catRes, catErr := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{{Sql: "CREATE TABLE tag_bad (id INT64, PRIMARY KEY (id))"}},
		Tag:        secret,
	})
	checkInvalid("ExecuteCatalogTx.tag", record(t, "ExecuteCatalogTx", catRes, catErr))
	job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM tag_t", Tag: secret})
	checkInvalid("StartJob.tag", record(t, "StartJob", job, err))
	gotBegin, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tag: secret}))
	checkInvalid("BeginTx.tag", gotBegin)

	// Valid tag passes validation across all 5 tagged RPCs.
	qStream, err = cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1", Tag: "app.query"})
	if err != nil {
		t.Fatalf("Query with valid tag failed: %v", err)
	}
	_, err = qStream.Receive()
	_ = qStream.Close()
	if err != nil {
		t.Fatalf("Query with valid tag receive failed: %v", err)
	}
	job, err = cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB ALTER TABLE tag_t ADD ON DELETE EMIT INTO tag_q (id) VALUES (id)", Tag: "app.job"})
	if got := record(t, "StartJob", job, err); got.code != connect.CodeUnimplemented || got.reason != "" {
		t.Fatalf("StartJob with valid tag = %+v, want UNIMPLEMENTED", got)
	}

	// Identical idempotency_key with different tags replays cleanly on
	// ExecuteTx, ExecuteCatalogTx, and BeginTx.
	firstTx, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "tag-replay-batch",
		Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO tag_t (id) VALUES (10)"}},
		Tag:            "app.first",
	})
	if err != nil || firstTx.GetReplayed() {
		t.Fatalf("first ExecuteTx = (replayed=%t err=%v), want false, nil", firstTx.GetReplayed(), err)
	}
	replayTx, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "tag-replay-batch",
		Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO tag_t (id) VALUES (10)"}},
		Tag:            "app.second",
	})
	if err != nil || !replayTx.GetReplayed() {
		t.Fatalf("replay ExecuteTx with different tag = (replayed=%t err=%v), want true, nil", replayTx.GetReplayed(), err)
	}
	replayEmptyTx, err := cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "tag-replay-batch",
		Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO tag_t (id) VALUES (10)"}},
	})
	if err != nil || !replayEmptyTx.GetReplayed() {
		t.Fatalf("replay ExecuteTx with empty tag = (replayed=%t err=%v), want true, nil", replayEmptyTx.GetReplayed(), err)
	}

	firstCat, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "tag-replay-cat",
		Statements:     []*osmiav1.SqlStep{{Sql: "CREATE TABLE tag_cat (id INT64, PRIMARY KEY (id))"}},
		Tag:            "ops.cat_1",
	})
	if err != nil || firstCat.GetReplayed() {
		t.Fatalf("first ExecuteCatalogTx = (replayed=%t err=%v), want false, nil", firstCat.GetReplayed(), err)
	}
	replayCat, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "tag-replay-cat",
		Statements:     []*osmiav1.SqlStep{{Sql: "CREATE TABLE tag_cat (id INT64, PRIMARY KEY (id))"}},
		Tag:            "ops.cat_2",
	})
	if err != nil || !replayCat.GetReplayed() {
		t.Fatalf("replay ExecuteCatalogTx with different tag = (replayed=%t err=%v), want true, nil", replayCat.GetReplayed(), err)
	}

	tx1 := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "tag-replay-itx", Tag: "itx.one"})
	tx1.run(t, sqlStep("INSERT INTO tag_t (id) VALUES (20)"))
	tx1.commit(t)
	gotReplay, replayResp := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "tag-replay-itx", Tag: "itx.two"}))
	if gotReplay.code != 0 || replayResp.GetCommitted() == nil || !replayResp.GetCommitted().GetReplayed() {
		t.Fatalf("replay BeginTx with different tag = %+v, want committed replayed=true", gotReplay)
	}

	// CLI: osmia sql accepts valid --tag, OSMIA_TAG, and empty --tag="";
	// invalid --tag exits 3 without echoing secret bytes.
	sqlCLI(t, s, "", "--tag", "cli.sql", "-c", "SELECT 1").wantExit(t, 0)
	sqlCLI(t, s, "", "--tag=", "-c", "SELECT 1").wantExit(t, 0)
	runCLI(t, []string{"sql", "--addr", s.addr, "-c", "SELECT 1"}, []string{"OSMIA_TAG=env.sql"}, "").wantExit(t, 0)
	badCLI := runCLI(t, []string{"sql", "--addr", s.addr, "--tag", secret, "-c", "SELECT 1"}, nil, "")
	badCLI.wantExit(t, 3)
	if badCLI.stdout != "" || strings.Contains(badCLI.stderr, secret) {
		t.Fatalf("invalid --tag CLI output = (stdout=%q stderr=%q), want empty stdout and no secret", badCLI.stdout, badCLI.stderr)
	}
	runCLI(t, []string{"ready", "--addr", s.addr, "--tag", "health"}, nil, "").wantExit(t, 0)
	runCLI(t, []string{"ready", "--addr", s.addr, "--tag", "Bad"}, nil, "").wantExit(t, 0)
	runCLI(t, []string{"ready", "--addr", s.addr}, []string{"OSMIA_TAG=Team/Checkout"}, "").wantExit(t, 0)
	for _, cmd := range [][]string{
		{"auth", "keygen"},
		{"create-admin-token", "--data-dir", "out"},
		{"restore", "--from", "backup", "--data-dir", "out"},
		{"clone", "--from", "127.0.0.1:7600", "--data-dir", "out"},
	} {
		res := runCLI(t, append(cmd, "--tag", "ops"), nil, "")
		res.wantExit(t, 3)
		if res.stdout != "" || !strings.Contains(res.stderr, "--tag") {
			t.Fatalf("%v --tag ops = (stdout=%q stderr=%q), want empty stdout and --tag in stderr", cmd, res.stdout, res.stderr)
		}
	}
	runCLI(t, []string{"auth", "keygen"}, []string{"OSMIA_TAG=ops"}, "").wantExit(t, 0)

	// osmia auth sync accepts valid --tag against an auth-enabled server.
	as, adminTok, _ := startAuthSyncServer(t)
	manifest := filepath.Join(t.TempDir(), "auth.toml")
	if err := os.WriteFile(manifest, []byte("version = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCLI(t, []string{"auth", "sync", "--addr", as.addr, "--auth", manifest, "--tag", "ops.auth_sync"}, []string{"OSMIA_TOKEN=" + adminTok}, "").wantExit(t, 0)
}
