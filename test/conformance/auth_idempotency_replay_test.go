package conformance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

func TestAuthIdempotencyReplayConfidentialityAndDropFallbacks(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	appTok, appHex := makeBearerToken(t)
	otherTok, otherHex := makeBearerToken(t)
	schemaAllTok, schemaAllHex := makeBearerToken(t)
	expTok, expHex := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE SCHEMA s1"),
			sqlStep("CREATE TABLE s1.secret_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			sqlStep("CREATE ROLE app"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
			sqlStep("GRANT SELECT, INSERT ON TABLE s1.secret_tbl TO app"),
			sqlStep("CREATE ROLE other"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO other"),
			sqlStep("CREATE ROLE schema_mgr"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO schema_mgr"),
			sqlStep("GRANT ALL ON SCHEMA s1 TO schema_mgr"),
			sqlStep("CREATE TOKEN app_tok WITH (role = 'app', sha256 = '" + appHex + "')"),
			sqlStep("CREATE TOKEN other_tok WITH (role = 'other', sha256 = '" + otherHex + "')"),
			sqlStep("CREATE TOKEN mgr_tok WITH (role = 'schema_mgr', sha256 = '" + schemaAllHex + "')"),
			sqlStep("CREATE TOKEN exp_tok WITH (role = 'app', sha256 = '" + expHex + "', expires_at = '2100-01-01T00:05:00Z')"),
		},
	}); err != nil {
		t.Fatalf("admin setup: %v", err)
	}
	app := newBearerClient(t, s, appTok)
	other := newBearerClient(t, s, otherTok)
	mgr := newBearerClient(t, s, schemaAllTok)
	exp := newBearerClient(t, s, expTok)

	assertNoRecordedLeak := func(label string, out outcome) {
		t.Helper()
		for _, bad := range []string{"secret_tbl", "s1", "k-secret"} {
			if strings.Contains(out.response, bad) {
				t.Errorf("%s leaked %q in response %q", label, bad, out.response)
			}
			if strings.Contains(out.message, bad) {
				t.Errorf("%s leaked %q in error message %q", label, bad, out.message)
			}
			for k, v := range out.metadata {
				if strings.Contains(k, bad) || strings.Contains(v, bad) {
					t.Errorf("%s leaked %q in metadata %s=%s", label, bad, k, v)
				}
			}
		}
	}

	// Commit keyed ExecuteTx, Transaction, and ExecuteCatalogTx records.
	batchReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-secret-batch",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (1)")},
	}
	if out := app.executeTx(t, batchReq); out.code != 0 {
		t.Fatalf("initial ExecuteTx: %s", out)
	}
	// Create a distinct schema and table s2.probe_tbl before probing k-secret-batch.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE SCHEMA s2"),
			sqlStep("CREATE TABLE s2.probe_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		},
	}); err != nil {
		t.Fatalf("setup s2.probe_tbl: %v", err)
	}
	// Distinct table probe by unauthorized caller returns PERMISSION_DENIED (never IDEMPOTENCY_KEY_REUSED or recorded object names).
	if out := other.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-secret-batch",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s2.probe_tbl (id) VALUES (2)")},
	}); out.code != connect.CodePermissionDenied {
		t.Fatalf("unauthorized distinct-table probe = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("unauthorized distinct-table probe", out)
	}
	// Grant INSERT on s2.probe_tbl to other so the probe itself is authorized, verifying the recorded-key denial still hides s1.secret_tbl and k-secret-batch.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("GRANT INSERT ON TABLE s2.probe_tbl TO other"),
		},
	}); err != nil {
		t.Fatalf("grant s2.probe_tbl: %v", err)
	}
	if out := other.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-secret-batch",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s2.probe_tbl (id) VALUES (2)")},
	}); out.code != connect.CodePermissionDenied {
		t.Fatalf("authorized distinct-table probe = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("authorized distinct-table probe", out)
	}

	// Interactive Transaction replay after revoke returns generic PERMISSION_DENIED.
	txSeed := app.begin(t, &osmiav1.BeginTx{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-secret-tx",
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if out, _ := txSeed.call(t, "Execute", executeMessage(sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (3)"))); out.code != 0 {
		t.Fatalf("seed interactive Execute: %s", out)
	}
	if out, _ := txSeed.call(t, "Commit", commitMessage); out.code != 0 {
		t.Fatalf("seed interactive Commit: %s", out)
	}

	// Catalog tx replay confidentiality.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "k-secret-cat",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s1.cat_tbl (id INT64, PRIMARY KEY (id))")},
	}); err != nil {
		t.Fatalf("seed catalog tx: %v", err)
	}
	catProbe, catProbeErr := other.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "k-secret-cat",
		IdempotencyTtl: durationpb.New(time.Hour),
		Statements:     []*osmiav1.SqlStep{sqlStep("CREATE TABLE s2.other_tbl (id INT64, PRIMARY KEY (id))")},
	})
	if out := outcomeOf(t, "ExecuteCatalogTx", catProbe, catProbeErr); out.code != connect.CodePermissionDenied {
		t.Fatalf("unauthorized catalog probe = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("catalog probe", out)
	}

	// Expiry produces UNAUTHENTICATED before replay.
	expReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-exp",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.secret_tbl (id) VALUES (4)")},
	}
	if out := exp.executeTx(t, expReq); out.code != 0 {
		t.Fatalf("exp seed: %s", out)
	}
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"2100-01-01T00:06:00Z"}`)
	if out := exp.executeTx(t, expReq); out.code != connect.CodeUnauthenticated {
		t.Fatalf("expired token replay = %s, want Unauthenticated", out)
	}

	// RENAME TABLE preserves ObjectID-based replay for app.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("ALTER TABLE s1.secret_tbl RENAME TO renamed_tbl")},
	}); err != nil {
		t.Fatalf("rename table: %v", err)
	}
	if out, res := app.executeTxResponse(t, batchReq); out.code != 0 || !res.GetReplayed() {
		t.Fatalf("replay after RENAME TABLE = (%s, replayed=%v), want OK replayed=true", out, res.GetReplayed())
	}

	// Revoking INSERT denies both ExecuteTx and interactive replay with generic PERMISSION_DENIED.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("REVOKE INSERT ON TABLE s1.renamed_tbl FROM app")},
	}); err != nil {
		t.Fatalf("revoke insert: %v", err)
	}
	if out := app.executeTx(t, batchReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("revoked ExecuteTx replay = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("revoked ExecuteTx replay", out)
	}
	txRevoked := app.transaction(t)
	if out, _ := txRevoked.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-secret-tx",
		IdempotencyTtl: durationpb.New(time.Hour),
	})); out.code != connect.CodePermissionDenied {
		t.Fatalf("revoked Transaction replay = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("revoked Transaction replay", out)
	}

	// DROP TABLE + recreate with same name: holder of ALL ON SCHEMA s1 can replay; app without ALL gets generic PERMISSION_DENIED (never OBJECT_NOT_FOUND).
	mgrReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-mgr-drop",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO s1.renamed_tbl (id) VALUES (5)")},
	}
	if out := mgr.executeTx(t, mgrReq); out.code != 0 {
		t.Fatalf("mgr seed: %s", out)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TABLE s1.renamed_tbl")},
	}); err != nil {
		t.Fatalf("drop table: %v", err)
	}
	if out, res := mgr.executeTxResponse(t, mgrReq); out.code != 0 || !res.GetReplayed() {
		t.Fatalf("ALL-on-schema replay after DROP TABLE = (%s, replayed=%v), want OK replayed=true", out, res.GetReplayed())
	}
	if out := app.executeTx(t, mgrReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("non-ALL replay after DROP TABLE = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("non-ALL replay after DROP TABLE", out)
	}
	// Recreate table with the same name: app holding table-level grant on recreated object still lacks old ObjectID / ALL on schema.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE s1.renamed_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			sqlStep("GRANT INSERT ON TABLE s1.renamed_tbl TO app"),
		},
	}); err != nil {
		t.Fatalf("recreate table: %v", err)
	}
	if out := app.executeTx(t, mgrReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("replay after DROP+CREATE same name = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("replay after DROP+CREATE", out)
	}

	// DROP SCHEMA + CREATE SCHEMA same name denies non-admin data replay with generic PERMISSION_DENIED.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("DROP TABLE s1.renamed_tbl"),
			sqlStep("DROP TABLE s1.cat_tbl"),
			sqlStep("DROP SCHEMA s1"),
			sqlStep("CREATE SCHEMA s1"),
		},
	}); err != nil {
		t.Fatalf("drop+create schema: %v", err)
	}
	if out := mgr.executeTx(t, mgrReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("replay after DROP+CREATE SCHEMA = %s, want PermissionDenied", out)
	} else {
		assertNoRecordedLeak("replay after DROP+CREATE SCHEMA", out)
	}

	// ALTER TOKEN role change and DROP TOKEN fail replay with PERMISSION_DENIED / UNAUTHENTICATED.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN app_tok")},
	}); err != nil {
		t.Fatalf("drop app_tok: %v", err)
	}
	if out := app.executeTx(t, batchReq); out.code != connect.CodeUnauthenticated {
		t.Fatalf("dropped token replay = %s, want Unauthenticated", out)
	}
}
