package conformance

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func queryStringCol(t *testing.T, cl *client, sql string) []string {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", sql)
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		if len(r.GetValues()) != 1 {
			t.Fatalf("%s returned row with %d cols, want 1", sql, len(r.GetValues()))
		}
		out = append(out, r.GetValues()[0].GetStringValue())
	}
	return out
}

func waitServerBackgroundPausedBearer(t *testing.T, s *osmiaServer, cl *client, bearer string, want bool) {
	t.Helper()
	wantMetric := float64(0)
	if want {
		wantMetric = 1
	}
	if !procrunner.Until(consumePatience, func() bool {
		rows := cl.queryNotRecorded(t, "", "SELECT background_paused FROM system.server")
		if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
			return false
		}
		bg := rows[0].GetValues()[0].GetBoolValue()
		m := consumerSeries(scrapeCloneMetrics(t, s, bearer), "osmia_background_paused", nil)
		return bg == want && m[""] == wantMetric
	}) {
		rows := cl.queryNotRecorded(t, "", "SELECT background_paused FROM system.server")
		m := consumerSeries(scrapeCloneMetrics(t, s, bearer), "osmia_background_paused", nil)
		t.Fatalf("background_paused rows=%v metric=%v, want %t / %v", rows, m, want, wantMetric)
	}
}

func waitRestoreBaseAndWAL(t *testing.T, cl *client, clk *outboxClock, after time.Time) {
	t.Helper()
	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	waitRestorablePast(t, cl, after)
}

func assertUnauthInfo(t *testing.T, s *osmiaServer, bearer, label string) {
	t.Helper()
	_, err := newBearerClient(t, s, bearer).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
	assertCode(t, label, err, connect.CodeUnauthenticated)
}

func TestAuthM30CrossOfflineAndOnlineCloneWipesIssuers(t *testing.T) {
	parallel(t)
	srcDir := filepath.Join(t.TempDir(), "src")
	key := jwkstest.P256().WithKID("m30c-1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))

	src := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--auth"}, nil))
	rawSrcAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	srcAdmin := string(rawSrcAdmin)
	admin := newBearerClient(t, src, srcAdmin)
	prodTok, prodDig := mustGenerateStaticToken(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE ROLE r_keep"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_keep"),
			sqlStep("CREATE TOKEN tok_prod SET role = 'r_keep', sha256 = '" + prodDig + "'"),
			sqlStep("CREATE TOKEN ISSUER iss_prod FOR 'https://src-prod.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', roles = ARRAY['r_keep']"),
		},
	}); err != nil {
		t.Fatalf("source setup DDL: %v", err)
	}
	admin.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (1, 'kept')"))
	awaitIssuerStat(t, src.p, admin, "iss_prod", false, true)

	srcJWT := mustSignJWT(t, key, "ES256", "m30c-1", map[string]any{
		"iss": "https://src-prod.example",
		"aud": "osmia",
		"sub": "src-user",
		"exp": (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
	})
	if rows := newBearerClient(t, src, srcJWT).queryNotRecorded(t, "", "SELECT body FROM items WHERE id = 1"); len(rows) != 1 {
		t.Fatalf("source JWT query returned %d rows, want 1", len(rows))
	}

	// Online clone while source runs.
	onlineDir := filepath.Join(t.TempDir(), "clone-online")
	resOnline := runCLI(t, []string{"clone", "--from", src.addr, "--data-dir", onlineDir}, []string{"OSMIA_TOKEN=" + srcAdmin}, "")
	resOnline.wantExit(t, 0)

	if code := src.stop(t); code != 0 {
		t.Fatalf("source stop exit = %d, want 0", code)
	}

	// Offline clone after source stops.
	offlineDir := filepath.Join(t.TempDir(), "clone-offline")
	resOffline := runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", offlineDir}, nil, "")
	resOffline.wantExit(t, 0)

	manifestDir := t.TempDir()
	syncKey := jwkstest.P256Alt().WithKID("m30c-sync").WithAlg("ES256")
	syncJWKS := startJWKSServer(t, false, mustEncodeJWKS(t, syncKey.PublicJWK()))
	manifest := fmt.Sprintf(`version = 1

[[token_issuer]]
name = "iss_clone"
issuer = "https://clone-env.example"
jwks_url = %q
audience = "osmia-clone"
roles = ["r_keep"]
`, syncJWKS.URL())
	manifestPath := writeAuthFile(t, manifestDir, "clone-auth.toml", []byte(manifest))

	for _, tc := range []struct {
		name string
		dir  string
	}{
		{"online", onlineDir},
		{"offline", offlineDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clSrv := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", tc.dir, "--auth"}, nil))
			defer func() {
				if code := clSrv.stop(t); code != 0 {
					t.Fatalf("%s clone stop exit = %d, want 0", tc.name, code)
				}
			}()
			rawNewAdmin, err := os.ReadFile(filepath.Join(tc.dir, "admin-token"))
			if err != nil {
				t.Fatalf("read bootstrapped admin-token: %v", err)
			}
			newAdminTok := string(rawNewAdmin)
			if newAdminTok == "" || newAdminTok == srcAdmin {
				t.Fatalf("%s clone did not bootstrap a fresh admin token", tc.name)
			}
			newAdmin := newBearerClient(t, clSrv, newAdminTok)
			waitServerBackgroundPausedBearer(t, clSrv, newAdmin, newAdminTok, true)

			if got := queryStringCol(t, newAdmin, "SELECT name FROM system.token_issuers"); len(got) != 0 {
				t.Fatalf("%s clone kept token_issuers %v, want empty", tc.name, got)
			}
			if got := queryStringCol(t, newAdmin, "SELECT name FROM system.tokens"); !slices.Equal(got, []string{"admin"}) {
				t.Fatalf("%s clone tokens = %v, want [admin]", tc.name, got)
			}
			if got := queryStringCol(t, newAdmin, "SELECT name FROM system.roles WHERE name = 'r_keep'"); !slices.Equal(got, []string{"r_keep"}) {
				t.Fatalf("%s clone roles missing r_keep: %v", tc.name, got)
			}
			if got := queryStringCol(t, newAdmin, "SELECT role_name FROM system.grants WHERE role_name = 'r_keep'"); len(got) != 1 {
				t.Fatalf("%s clone grants for r_keep = %v, want 1 row", tc.name, got)
			}

			assertUnauthInfo(t, clSrv, srcAdmin, tc.name+" source admin")
			assertUnauthInfo(t, clSrv, prodTok, tc.name+" source static token")
			assertUnauthInfo(t, clSrv, srcJWT, tc.name+" source JWT")

			// osmia auth sync must succeed while quiesced.
			syncRes := runCLI(t, []string{"auth", "sync", "--addr", clSrv.addr, "--auth", manifestPath}, []string{"OSMIA_TOKEN=" + newAdminTok}, "")
			syncRes.wantExit(t, 0)
			awaitIssuerStat(t, clSrv.p, newAdmin, "iss_clone", false, true)
			cloneJWT := mustSignJWT(t, syncKey, "ES256", "m30c-sync", map[string]any{
				"iss": "https://clone-env.example",
				"aud": "osmia-clone",
				"sub": "clone-user",
				"exp": (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
			})
			rows := newBearerClient(t, clSrv, cloneJWT).queryNotRecorded(t, "", "SELECT body FROM items WHERE id = 1")
			if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "kept" {
				t.Fatalf("%s clone synced JWT SELECT = %v, want ['kept']", tc.name, rows)
			}
		})
	}
}

func TestAuthM30CrossRestorePreservesIssuers(t *testing.T) {
	parallel(t)
	srcDir := filepath.Join(t.TempDir(), "src")
	bdir := t.TempDir()
	key := jwkstest.P256().WithKID("m30r-1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))

	src, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
	rawAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, src, string(rawAdmin))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE ROLE r_app"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_app"),
			sqlStep("CREATE TOKEN ISSUER iss_keep FOR 'https://restore.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', roles = ARRAY['r_app']"),
		},
	}); err != nil {
		t.Fatalf("source setup: %v", err)
	}
	admin.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (7, 'restored')"))

	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	waitRestoreBaseAndWAL(t, admin, clk, t0.Add(time.Second))
	if code := src.stop(t); code != 0 {
		t.Fatalf("source stop exit = %d, want 0", code)
	}

	restoreDir := filepath.Join(t.TempDir(), "restored")
	res := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", restoreDir}, nil, "")
	res.wantExit(t, 0)

	restored, askR := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", restoreDir, "--auth"}, nil)
	askR(`{"op":"clock","name":"` + faultOSClock + `","set":"` + t0.Add(10*time.Second).UTC().Format(time.RFC3339) + `"}`)
	askR(`{"op":"resume"}`)
	rSrv := awaitServer(t, restored)
	defer func() {
		if code := rSrv.stop(t); code != 0 {
			t.Fatalf("restored stop exit = %d, want 0", code)
		}
	}()
	rAdmin := newBearerClient(t, rSrv, string(rawAdmin))
	waitServerBackgroundPausedBearer(t, rSrv, rAdmin, string(rawAdmin), true)
	if got := queryStringCol(t, rAdmin, "SELECT name FROM system.token_issuers"); !slices.Equal(got, []string{"iss_keep"}) {
		t.Fatalf("restored token_issuers = %v, want [iss_keep]", got)
	}
	awaitIssuerStat(t, rSrv.p, rAdmin, "iss_keep", false, true)
	jwtTok := mustSignJWT(t, key, "ES256", "m30r-1", map[string]any{
		"iss": "https://restore.example",
		"aud": "osmia",
		"sub": "restored-user",
		"exp": t0.Add(time.Hour).Unix(),
	})
	rows := newBearerClient(t, rSrv, jwtTok).queryNotRecorded(t, "", "SELECT body FROM items WHERE id = 7")
	if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "restored" {
		t.Fatalf("restored JWT SELECT = %v, want ['restored']", rows)
	}
}

func TestAuthM30CrossRestoreQuiesceAndAuthSync(t *testing.T) {
	parallel(t)
	srcDir := filepath.Join(t.TempDir(), "src")
	bdir := t.TempDir()
	kOld := jwkstest.P256().WithKID("m30q-old").WithAlg("ES256")
	kNew := jwkstest.P256Alt().WithKID("m30q-new").WithAlg("ES256")
	srvOld := startJWKSServer(t, false, mustEncodeJWKS(t, kOld.PublicJWK()))
	srvNew := startJWKSServer(t, false, mustEncodeJWKS(t, kNew.PublicJWK()))

	src, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
	rawAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, src, adminTok)
	oldStaticTok, oldStaticDig := mustGenerateStaticToken(t)
	newStaticTok, newStaticDig := mustGenerateStaticToken(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE QUEUE q_due (kind STRING)"),
			sqlStep("CREATE ROLE r_ops"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_ops"),
			sqlStep("CREATE TOKEN tok_old SET role = 'r_ops', sha256 = '" + oldStaticDig + "'"),
			sqlStep("CREATE TOKEN ISSUER iss_old FOR 'https://old.example' SET jwks_url = '" + srvOld.URL() + "', audience = 'osmia', roles = ARRAY['r_ops']"),
		},
	}); err != nil {
		t.Fatalf("source setup: %v", err)
	}
	admin.batch(t,
		sqlStep("INSERT INTO items (id) VALUES (1)"),
		sqlStep("EMIT INTO q_due (kind) VALUES ('due') VISIBLE AFTER 5m"),
	)
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	waitRestoreBaseAndWAL(t, admin, clk, t0.Add(time.Second))
	if code := src.stop(t); code != 0 {
		t.Fatalf("source stop exit = %d, want 0", code)
	}

	restoreDir := filepath.Join(t.TempDir(), "restored-quiesce")
	res := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", restoreDir}, nil, "")
	res.wantExit(t, 0)

	reqsBefore := srvOld.Requests()
	rp, askR := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", restoreDir, "--auth"}, nil)
	rNow := t0.Add(10 * time.Second)
	askR(`{"op":"clock","name":"` + faultOSClock + `","set":"` + rNow.UTC().Format(time.RFC3339) + `"}`)
	askR(`{"op":"resume"}`)
	rSrv := awaitServer(t, rp)
	defer func() {
		if code := rSrv.stop(t); code != 0 {
			t.Fatalf("restored quiesce stop exit = %d, want 0", code)
		}
	}()
	rAdmin := newBearerClient(t, rSrv, adminTok)
	waitServerBackgroundPausedBearer(t, rSrv, rAdmin, adminTok, true)

	// Startup per-issuer background.Maintenance JWKS fetch must run while background_paused = TRUE.
	awaitIssuerStat(t, rSrv.p, rAdmin, "iss_old", false, true)
	if srvOld.Requests() <= reqsBefore {
		t.Fatalf("expected startup JWKS fetch while quiesced (before=%d after=%d)", reqsBefore, srvOld.Requests())
	}

	// Advance clock past VISIBLE AFTER while quiesced; verify the scheduled event
	// stays scheduled after auth sync completes, then becomes visible once background work resumes.
	readQueueCounts := func() (pending, scheduled uint64) {
		rows := rAdmin.queryNotRecorded(t, "", "SELECT pending_count, scheduled_event_count FROM system.queue_stats WHERE queue_name = 'q_due'")
		if len(rows) != 1 || len(rows[0].GetValues()) != 2 {
			t.Fatalf("system.queue_stats(q_due) = %v, want 1 row with 2 columns", rows)
		}
		vs := rows[0].GetValues()
		return vs[0].GetUint64Value(), vs[1].GetUint64Value()
	}
	basePending, baseScheduled := readQueueCounts()
	if basePending != 0 || baseScheduled != 1 {
		t.Fatalf("initial queue_stats(q_due) = (pending=%d, scheduled=%d), want (0, 1)", basePending, baseScheduled)
	}
	askR(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + (6 * time.Minute).String() + `"}`)

	// Replace non-admin tokens and issuers via osmia auth sync while still quiesced.
	manifest := fmt.Sprintf(`version = 1

[[token]]
name = "tok_new"
role = "r_ops"
sha256 = %q

[[token_issuer]]
name = "iss_new"
issuer = "https://new.example"
jwks_url = %q
audience = "osmia-new"
roles = ["r_ops"]
`, newStaticDig, srvNew.URL())
	manifestPath := writeAuthFile(t, t.TempDir(), "sync.toml", []byte(manifest))
	syncRes := runCLI(t, []string{"auth", "sync", "--addr", rSrv.addr, "--auth", manifestPath}, []string{"OSMIA_TOKEN=" + adminTok}, "")
	syncRes.wantExit(t, 0)
	awaitIssuerStat(t, rSrv.p, rAdmin, "iss_new", false, true)

	oldJWT := mustSignJWT(t, kOld, "ES256", "m30q-old", map[string]any{
		"iss": "https://old.example",
		"aud": "osmia",
		"sub": "old-sub",
		"exp": rNow.Add(time.Hour).Unix(),
	})
	newJWT := mustSignJWT(t, kNew, "ES256", "m30q-new", map[string]any{
		"iss": "https://new.example",
		"aud": "osmia-new",
		"sub": "new-sub",
		"exp": rNow.Add(time.Hour).Unix(),
	})
	assertUnauthInfo(t, rSrv, oldStaticTok, "old static token after auth sync")
	assertUnauthInfo(t, rSrv, oldJWT, "old JWT after auth sync")
	if rows := newBearerClient(t, rSrv, newStaticTok).queryNotRecorded(t, "", "SELECT id FROM items"); len(rows) != 1 {
		t.Fatalf("new static token SELECT returned %d rows, want 1", len(rows))
	}
	if rows := newBearerClient(t, rSrv, newJWT).queryNotRecorded(t, "", "SELECT id FROM items"); len(rows) != 1 {
		t.Fatalf("new JWT SELECT returned %d rows, want 1", len(rows))
	}
	finalPending, finalScheduled := readQueueCounts()
	if finalPending != basePending || finalScheduled != baseScheduled {
		t.Fatalf("scheduled event promoted before RESUME BACKGROUND: before=(%d,%d) after=(%d,%d)", basePending, baseScheduled, finalPending, finalScheduled)
	}

	// Positive control: once background work resumes, the overdue scheduled event
	// becomes visible autonomously.
	controlled(t, rAdmin, "RESUME BACKGROUND", true)
	waitServerBackgroundPausedBearer(t, rSrv, rAdmin, adminTok, false)
	askR(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + time.Minute.String() + `"}`)
	var resumedPending, resumedScheduled uint64
	if !procrunner.Until(consumePatience, func() bool {
		resumedPending, resumedScheduled = readQueueCounts()
		return resumedPending == 1 && resumedScheduled == 0
	}) {
		t.Fatalf("scheduled event did not become visible after RESUME BACKGROUND: got=(pending=%d, scheduled=%d)", resumedPending, resumedScheduled)
	}
}

func TestAuthM30CrossPauseResumeBackgroundScopeAndAudit(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	key := jwkstest.P256().WithKID("m30bg-1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))
	s := awaitServer(t, startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil))
	stopped := false
	defer func() {
		if stopped {
			return
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("server stop exit = %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep(createTKString),
			sqlStep("CREATE TOKEN ISSUER iss_bound FOR 'https://bound-bg.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', tenant_type = 'tk_string', tenant_claim = 'tid', roles = ARRAY['admin']"),
			sqlStep("CREATE TOKEN ISSUER iss_unscoped FOR 'https://unscoped-bg.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin']"),
		},
	}); err != nil {
		t.Fatalf("setup DDL: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "iss_bound", false, true)
	awaitIssuerStat(t, s.p, admin, "iss_unscoped", false, true)

	now := (clock.Real{}).WallNow().Time()
	boundJWT := mustSignJWT(t, key, "ES256", "m30bg-1", map[string]any{
		"iss": "https://bound-bg.example",
		"aud": "osmia",
		"sub": "bound-bg-sub",
		"tid": "t1",
		"exp": now.Add(time.Hour).Unix(),
	})
	pauseSub := "unscoped-bg-pause-sub"
	resumeSub := "unscoped-bg-resume-sub"
	pauseJWT := mustSignJWT(t, key, "ES256", "m30bg-1", map[string]any{
		"iss": "https://unscoped-bg.example",
		"aud": "osmia",
		"sub": pauseSub,
		"exp": now.Add(time.Hour).Unix(),
	})
	resumeJWT := mustSignJWT(t, key, "ES256", "m30bg-1", map[string]any{
		"iss": "https://unscoped-bg.example",
		"aud": "osmia",
		"sub": resumeSub,
		"exp": now.Add(time.Hour).Unix(),
	})

	boundCl := newBearerClient(t, s, boundJWT)
	for _, sql := range []string{"PAUSE BACKGROUND", "RESUME BACKGROUND"} {
		_, err := boundCl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql})
		assertCode(t, "tenant-bound "+sql, err, connect.CodePermissionDenied)
	}

	pauseCl := newBearerClient(t, s, pauseJWT)
	resumeCl := newBearerClient(t, s, resumeJWT)

	res1, err := pauseCl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"})
	if err != nil || !res1.GetChanged() {
		t.Fatalf("first PAUSE BACKGROUND = (%v, %v), want changed=true", res1, err)
	}
	res2, err := pauseCl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"})
	if err != nil || res2.GetChanged() {
		t.Fatalf("second PAUSE BACKGROUND = (%v, %v), want changed=false", res2, err)
	}
	res3, err := resumeCl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"})
	if err != nil || !res3.GetChanged() {
		t.Fatalf("first RESUME BACKGROUND = (%v, %v), want changed=true", res3, err)
	}
	res4, err := resumeCl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "RESUME BACKGROUND"})
	if err != nil || res4.GetChanged() {
		t.Fatalf("second RESUME BACKGROUND = (%v, %v), want changed=false", res4, err)
	}

	// Stop the server before reading logs so stdout is completely drained.
	stopped = true
	if code := s.stop(t); code != 0 {
		t.Fatalf("server stop exit = %d, want 0", code)
	}
	audits := auditEventsFromLines(t, s.p.logLines())
	countAudits := func(iss, sub string) int {
		n := 0
		for _, ev := range audits {
			if ev["token_issuer_name"] == iss && ev["subject"] == sub {
				n++
			}
		}
		return n
	}

	if got := countAudits("iss_unscoped", pauseSub); got != 1 {
		t.Errorf("audit count for (iss_unscoped, %s) = %d, want 1", pauseSub, got)
	}
	if got := countAudits("iss_unscoped", resumeSub); got != 1 {
		t.Errorf("audit count for (iss_unscoped, %s) = %d, want 1", resumeSub, got)
	}
	if got := countAudits("iss_bound", "bound-bg-sub"); got != 0 {
		t.Errorf("audit count for (iss_bound, bound-bg-sub) = %d, want 0", got)
	}
}

func TestAuthM30CrossCloneRPCTenantBoundAndUnscoped(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	key := jwkstest.P256().WithKID("m30cr-1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))

	p, ask := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"}, nil)
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server stop exit = %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, s, adminTok)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep(createTKString),
			sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TOKEN ISSUER iss_bound FOR 'https://bound-clone.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', tenant_type = 'tk_string', tenant_claim = 'tid', roles = ARRAY['admin']"),
			sqlStep("CREATE TOKEN ISSUER iss_unscoped FOR 'https://unscoped-clone.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin']"),
		},
	}); err != nil {
		t.Fatalf("setup DDL: %v", err)
	}
	admin.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (1, 'clone-me')"))
	awaitIssuerStat(t, s.p, admin, "iss_bound", false, true)
	awaitIssuerStat(t, s.p, admin, "iss_unscoped", false, true)

	now := (clock.Real{}).WallNow().Time()
	boundJWT := mustSignJWT(t, key, "ES256", "m30cr-1", map[string]any{
		"iss": "https://bound-clone.example",
		"aud": "osmia",
		"sub": "bound-clone-sub",
		"tid": "t1",
		"exp": now.Add(time.Hour).Unix(),
	})
	unscopedJWT := mustSignJWT(t, key, "ES256", "m30cr-1", map[string]any{
		"iss": "https://unscoped-clone.example",
		"aud": "osmia",
		"sub": "unscoped-clone-sub",
		"exp": now.Add(time.Hour).Unix(),
	})

	// Tenant-bound admin JWT fails Clone with PERMISSION_DENIED and zero frames;
	// post-RPC checks confirm no stream or pin remains active.
	boundCl := newBearerClient(t, s, boundJWT)
	stBad, err := boundCl.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	frames := 0
	if err == nil {
		for {
			_, rerr := stBad.Receive()
			if rerr != nil {
				err = rerr
				break
			}
			frames++
		}
		_ = stBad.Close()
	}
	if connect.CodeOf(err) != connect.CodePermissionDenied || frames != 0 {
		t.Fatalf("tenant-bound admin Clone = (frames=%d, err=%v), want (0, PermissionDenied)", frames, err)
	}
	if active := consumerSeries(scrapeCloneMetrics(t, s, adminTok), "osmia_clone_streams_active", nil)[""]; active != 0 {
		t.Fatalf("osmia_clone_streams_active after denied Clone = %v, want 0", active)
	}
	pinned := ask(`{"op":"clone_pinned"}`)
	if got, ok := pinned["pinned_clone_bytes"].(float64); !ok || got != 0 {
		t.Fatalf("clone_pinned after denied Clone = %+v, want 0", pinned)
	}

	// Unscoped admin JWT Clone succeeds end-to-end.
	unscopedCl := newBearerClient(t, s, unscopedJWT)
	stOK, err := unscopedCl.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	if err != nil {
		t.Fatalf("unscoped admin Clone open: %v", err)
	}
	okFrames := 0
	for {
		_, rerr := stOK.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = stOK.Close()
			t.Fatalf("unscoped admin Clone stream failed after %d frames: %v", okFrames, rerr)
		}
		okFrames++
	}
	if err := stOK.Close(); err != nil {
		t.Fatalf("unscoped admin Clone close: %v", err)
	}
	if okFrames == 0 {
		t.Fatal("unscoped admin Clone returned 0 frames")
	}
	waitCloneStreamsActive(t, s, adminTok, 0)
}
