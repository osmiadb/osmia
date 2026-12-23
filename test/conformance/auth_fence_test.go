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

func TestAuthFenceReplayBranchesAndLifecycleOnly(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	s := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil)}
	s.addr = s.p.awaitStarted(t)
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
	appTok, appHex := makeBearerToken(t)
	fencerTok, fencerHex := makeBearerToken(t)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
			sqlStep("CREATE ROLE app"),
			sqlStep("GRANT ANY TENANT ON TENANT TYPE tk_string TO app"),
			sqlStep("GRANT FENCE ON TENANT TYPE tk_string TO app"),
			sqlStep("GRANT INSERT ON TABLE public.t TO app"),
			sqlStep("CREATE ROLE fencer"),
			sqlStep("GRANT FENCE ON TENANT TYPE tk_string TO fencer"),
			sqlStep("GRANT INSERT ON TABLE public.t TO fencer"),
			sqlStep("CREATE TOKEN app_tok WITH (role = 'app', sha256 = '" + appHex + "')"),
			sqlStep("CREATE TOKEN fencer_tok WITH (role = 'fencer', sha256 = '" + fencerHex + "')"),
		},
	}); err != nil {
		t.Fatalf("admin setup: %v", err)
	}
	app := newBearerClient(t, s, appTok)
	fencer := newBearerClient(t, s, fencerTok)
	ta := fenceToken("a")
	tb := fenceToken("b")

	// Lifecycle-only caller cannot replay a non-lifecycle INSERT key.
	insertKeyReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		IdempotencyKey: "k-insert-life",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (1)")},
	}
	if out := app.executeTx(t, insertKeyReq); out.code != 0 {
		t.Fatalf("app insert: %s", out)
	}
	if out := fencer.executeTx(t, insertKeyReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("lifecycle-only replay of INSERT = %s, want PermissionDenied", out)
	}

	// Branch 1 & 2: fenced commit then UNFENCE -> matching token replays; mismatched token fails with TENANT_FENCED.
	fencedReq := &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		FenceToken:     ta,
		IdempotencyKey: "k-fenced-1",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("INSERT INTO t (id) VALUES (2)")},
	}
	if out := app.executeTx(t, fencedReq); out.code != 0 {
		t.Fatalf("fenced commit: %s", out)
	}
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("t1"),
		FenceToken: ta,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("unfence: %s", out)
	}
	if out, res := app.executeTxResponse(t, fencedReq); out.code != 0 || !res.GetReplayed() {
		t.Fatalf("post-UNFENCE replay with matching token = (%s, replayed=%v), want OK replayed=true", out, res.GetReplayed())
	}
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		FenceToken:     ta,
		IdempotencyKey: "k-fenced-1",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (99)")},
	}); out.reason != "IDEMPOTENCY_KEY_REUSED" {
		t.Fatalf("post-UNFENCE different request matching token = %s, want IDEMPOTENCY_KEY_REUSED", out)
	}
	if out := app.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:         tenantKey("t1"),
		FenceToken:     tb,
		IdempotencyKey: "k-fenced-1",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO t (id) VALUES (99)")},
	}); out.reason != "TENANT_FENCED" {
		t.Fatalf("post-UNFENCE different token = %s, want TENANT_FENCED", out)
	}

	// Revoking INSERT denies post-UNFENCE matching-token replay with generic PERMISSION_DENIED (not TENANT_FENCED).
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("REVOKE INSERT ON TABLE public.t FROM app")},
	}); err != nil {
		t.Fatalf("revoke insert: %v", err)
	}
	if out := app.executeTx(t, fencedReq); out.code != connect.CodePermissionDenied {
		t.Fatalf("revoked post-UNFENCE replay = %s, want PermissionDenied", out)
	}
	// Interactive takeover with revoked permission also returns PERMISSION_DENIED rather than TENANT_FENCED.
	tx := app.begin(t, &osmiav1.BeginTx{
		Tenant:         tenantKey("t1"),
		FenceToken:     ta,
		IdempotencyKey: "k-fenced-1",
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	if out, _ := tx.call(t, "Execute", executeMessage(sqlStep("FENCE TENANT"))); out.code != connect.CodePermissionDenied {
		t.Fatalf("interactive revoked post-UNFENCE replay = %s, want PermissionDenied", out)
	}
}
