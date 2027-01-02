package conformance

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func scrapeCloneMetrics(t *testing.T, s *osmiaServer, bearer string) map[string]*dto.MetricFamily {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, rerr := io.ReadAll(res.Body)
	cerr := res.Body.Close()
	if rerr != nil || cerr != nil {
		t.Fatalf("read /metrics: %v", errors.Join(rerr, cerr))
	}
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(string(body)))
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	return families
}

func waitCloneStreamsActive(t *testing.T, s *osmiaServer, bearer string, want float64) {
	t.Helper()
	if !procrunner.Until(consumePatience, func() bool {
		m := consumerSeries(scrapeCloneMetrics(t, s, bearer), "osmia_clone_streams_active", nil)
		return m[""] == want
	}) {
		m := consumerSeries(scrapeCloneMetrics(t, s, bearer), "osmia_clone_streams_active", nil)
		t.Fatalf("osmia_clone_streams_active = %v, want %v", m, want)
	}
}

func probeDistinctTenantsBearer(t *testing.T, s *osmiaServer, cl *client, bearer string, want int) []string {
	t.Helper()
	if _, err := cl.rawTx(t.Context(), sqlBatch("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE _shard_probe (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")); err != nil {
		t.Fatalf("create _shard_probe: %v", err)
	}
	defer func() {
		_, _ = cl.rawTx(t.Context(), sqlBatch("DROP TABLE _shard_probe"))
	}()
	lags := func() map[string]float64 {
		fam := scrapeCloneMetrics(t, s, bearer)["osmia_catalog_sync_lag_versions"]
		out := map[string]float64{}
		if fam == nil {
			return out
		}
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "shard_id" {
					out[lp.GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
		return out
	}
	seen := map[string]bool{}
	for id, lag := range lags() {
		if lag == 0 {
			seen[id] = true
		}
	}
	var out []string
	for i := range 500 {
		cand := fmt.Sprintf("conf-tenant-%03d", i)
		_ = cl.queryNotRecorded(t, cand, "SELECT id FROM _shard_probe")
		for id, lag := range lags() {
			if lag == 0 && !seen[id] {
				seen[id] = true
				out = append(out, cand)
				if len(out) == want {
					return out
				}
			}
		}
	}
	t.Fatalf("found only %d distinct tenant shards, want %d", len(out), want)
	return nil
}

func TestCloneOfflineFirstAdminLockedSourceAndFlags(t *testing.T) {
	parallel(t)
	srcDir := filepath.Join(t.TempDir(), "src")
	bdir := t.TempDir()
	key := jwkstest.P256().WithKID("cl1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))

	// Start source with --auth and --backup-url so a backup marker exists.
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, true)
	rawSrcAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	srcAdmin := string(rawSrcAdmin)
	cl := newBearerClient(t, s, srcAdmin)
	_, prodDig := mustGenerateStaticToken(t)
	if _, err := cl.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE STREAM evs (kind STRING)"),
			sqlStep("CREATE CONSUMER c ON evs"),
			sqlStep("CREATE ROLE r_keep"),
			sqlStep("GRANT SELECT ON TABLE public.items TO r_keep"),
			sqlStep("CREATE TOKEN tok_prod SET role = 'r_keep', sha256 = '" + prodDig + "'"),
			sqlStep("CREATE TOKEN ISSUER iss_prod FOR 'https://prod.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', roles = ARRAY['r_keep']"),
			sqlStep("CREATE QUEUE q_due (kind STRING)"),
		},
	}); err != nil {
		t.Fatalf("source DDL: %v", err)
	}
	cl.batch(t,
		sqlStep("INSERT INTO items (id, body) VALUES (1, 'alpha'), (2, 'beta')"),
		sqlStep("EMIT INTO evs (kind) VALUES ('boot')"),
		sqlStep("EMIT INTO q_due (kind) VALUES ('due') VISIBLE AFTER 2m"),
	)
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	waitRestorablePast(t, cl, t0.Add(time.Second))

	// CLI flag validation errors must exit with code 3.
	for _, args := range [][]string{
		{"clone", "--data-dir", filepath.Join(t.TempDir(), "out")},
		{"clone", "--from", srcDir},
		{"clone", "--from", srcDir, "--data-dir", filepath.Join(t.TempDir(), "out"), "--tenant", "t1"},
		{"clone", "--from", srcDir, "--data-dir", filepath.Join(t.TempDir(), "out"), "--fence-token", "ft"},
		{"clone", "--from", "missing-bare-dir", "--data-dir", filepath.Join(t.TempDir(), "out")},
	} {
		r := runCLI(t, args, nil, "")
		if r.code != 3 {
			t.Errorf("osmia %v exit = %d (stderr=%q), want 3", args, r.code, r.stderr)
		}
	}

	// Cloning a running source directory must fail cleanly with exit 1.
	lockedDst := filepath.Join(t.TempDir(), "locked-clone")
	r := runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", lockedDst}, nil, "")
	if r.code != 1 {
		t.Fatalf("clone running source exit = %d (stderr=%q), want 1", r.code, r.stderr)
	}
	if _, serr := os.Stat(lockedDst); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("failed locked clone left %s behind", lockedDst)
	}

	if code := s.stop(t); code != 0 {
		t.Fatalf("source stop exit = %d, want 0", code)
	}

	// Non-empty target must fail with exit 1 preserving existing file.
	nonEmpty := filepath.Join(t.TempDir(), "nonempty")
	if err := os.MkdirAll(nonEmpty, 0o700); err != nil {
		t.Fatal(err)
	}
	keepPath := filepath.Join(nonEmpty, "keep")
	if err := os.WriteFile(keepPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	r = runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", nonEmpty}, nil, "")
	if r.code != 1 {
		t.Fatalf("clone into non-empty dir exit = %d (stderr=%q), want 1", r.code, r.stderr)
	}
	if b, err := os.ReadFile(keepPath); err != nil || string(b) != "x" {
		t.Fatalf("existing file in non-empty target altered: %q %v", b, err)
	}

	// Offline clone into a directory with only empty lost+found succeeds.
	lfCloneDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(lfCloneDir, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	r = runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", lfCloneDir}, nil, "")
	if r.code != 0 {
		t.Fatalf("offline clone into empty lost+found exit = %d, stderr = %q", r.code, r.stderr)
	}
	if info, err := os.Stat(filepath.Join(lfCloneDir, "lost+found")); err != nil || !info.IsDir() {
		t.Fatalf("lost+found lost after offline clone: info=%v err=%v", info, err)
	}

	// Offline clone from a source directory with an unfinished restore mark fails with exit 1.
	halfSrc := t.TempDir()
	if err := os.WriteFile(filepath.Join(halfSrc, ".osmia-restore-in-progress"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r = runCLI(t, []string{"clone", "--from", halfSrc, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
	if r.code != 1 {
		t.Fatalf("offline clone from marked dir exit = %d (stderr=%q), want 1", r.code, r.stderr)
	}

	// Valid offline clone.
	cloneDir := filepath.Join(t.TempDir(), "clone")
	r = runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", cloneDir}, nil, "")
	if r.code != 0 {
		t.Fatalf("offline clone exit = %d, stderr = %q", r.code, r.stderr)
	}

	// Pointing the clone at the source --backup-url must exit 3 (marker mismatch).
	pBad := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir, "--backup-url", "file://" + bdir}, nil)
	if code := pBad.wait(t); code != 3 {
		t.Fatalf("clone with source backup-url exit = %d, want 3", code)
	}

	// Boot clone with --auth: first-admin rule must register a brand-new admin
	// token. The clock of the clone is past the _visible_at of the event of
	// q_due, so only the pause of background work keeps the event scheduled.
	cloneProc, askClone := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir, "--auth"}, nil)
	askClone(`{"op":"clock","name":"` + faultOSClock + `","set":"` + t0.Add(3*time.Minute).Format(time.RFC3339) + `"}`)
	askClone(`{"op":"resume"}`)
	cs := awaitServer(t, cloneProc)
	controlClone := func(req string) { askClone(req) }
	cloneTokPath := filepath.Join(cloneDir, "admin-token")
	info, err := os.Stat(cloneTokPath)
	if err != nil {
		t.Fatalf("clone admin-token missing: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("clone admin-token mode = %o, want 0600", info.Mode().Perm())
	}
	rawCloneAdmin, err := os.ReadFile(cloneTokPath)
	if err != nil {
		t.Fatal(err)
	}
	cloneAdmin := string(rawCloneAdmin)
	if cloneAdmin == srcAdmin {
		t.Fatal("cloned instance reused source admin token")
	}

	// Source admin token must be rejected on clone.
	oldCl := newBearerClient(t, cs, srcAdmin)
	if _, err := oldCl.db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("source admin on clone = %v, want Unauthenticated", err)
	}

	ccl := newBearerClient(t, cs, cloneAdmin)
	if _, bg := serverPauseFlags(t, ccl); !bg {
		t.Fatal("clone did not boot with background_paused = TRUE")
	}
	// Verify tokens has only 'admin', token_issuers is empty, role r_keep survives, and rows/events survive.
	tokRows := ccl.queryNotRecorded(t, "", "SELECT name FROM system.tokens")
	if len(tokRows) != 1 || tokRows[0].GetValues()[0].GetStringValue() != "admin" {
		t.Fatalf("clone system.tokens = %v, want only [admin]", tokRows)
	}
	if issRows := ccl.queryNotRecorded(t, "", "SELECT name FROM system.token_issuers"); len(issRows) != 0 {
		t.Fatalf("clone system.token_issuers = %v, want empty", issRows)
	}
	roleRows := ccl.queryNotRecorded(t, "", "SELECT name FROM system.roles WHERE name = 'r_keep'")
	if len(roleRows) != 1 {
		t.Fatalf("clone missing preserved role r_keep: %v", roleRows)
	}
	itemRows := ccl.queryNotRecorded(t, "", "SELECT id, body FROM items ORDER BY id")
	if len(itemRows) != 2 || itemRows[0].GetValues()[1].GetStringValue() != "alpha" {
		t.Fatalf("clone items = %v, want 2 rows", itemRows)
	}
	// Ensure zero autonomous delivery/promotion occurred while paused, also
	// after the clock and real time pass.
	dueStats := func() (pending, scheduled uint64) {
		rows := ccl.queryNotRecorded(t, "", "SELECT pending_count, scheduled_event_count FROM system.queue_stats WHERE queue_name = 'q_due'")
		if len(rows) != 1 {
			t.Fatalf("clone queue_stats(q_due) = %v, want 1 row", rows)
		}
		return rows[0].GetValues()[0].GetUint64Value(), rows[0].GetValues()[1].GetUint64Value()
	}
	for range 5 {
		advanceClock(controlClone, time.Second)
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		if pending, scheduled := dueStats(); pending != 0 || scheduled != 1 {
			t.Fatalf("clone queue_stats(q_due) = (pending=%d, scheduled=%d), want (pending=0, scheduled=1) while paused", pending, scheduled)
		}
	}
	evRows := ccl.queryNotRecorded(t, "", "SELECT kind FROM evs")
	if len(evRows) != 1 || evRows[0].GetValues()[0].GetStringValue() != "boot" {
		t.Fatalf("clone stream evs = %v, want [boot]", evRows)
	}
	// RESUME BACKGROUND makes the due event visible.
	controlled(t, ccl, "RESUME BACKGROUND", true)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(controlClone, time.Second)
		pending, scheduled := dueStats()
		return pending == 1 && scheduled == 0
	}) {
		pending, scheduled := dueStats()
		t.Fatalf("clone queue_stats(q_due) = (pending=%d, scheduled=%d), want (pending=1, scheduled=0) after RESUME BACKGROUND", pending, scheduled)
	}
	if code := cs.stop(t); code != 0 {
		t.Fatalf("clone stop exit = %d, want 0", code)
	}

	// Offline osmia create-admin-token rotates clone admin token.
	r = runCLI(t, []string{"create-admin-token", "--data-dir", cloneDir}, nil, "")
	if r.code != 0 {
		t.Fatalf("create-admin-token exit = %d, stderr = %q", r.code, r.stderr)
	}
	rotatedRaw, err := os.ReadFile(cloneTokPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(rotatedRaw) == cloneAdmin {
		t.Fatal("create-admin-token did not rotate clone admin token")
	}

	// Local directory literally named host:port requires ./ prefix.
	parent := t.TempDir()
	litName := "127.0.0.1:7600"
	litClone := filepath.Join(t.TempDir(), "lit-clone")
	r = runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", filepath.Join(parent, litName)}, nil, "")
	if r.code != 0 {
		t.Fatalf("seed literal host:port dir exit = %d, stderr = %q", r.code, r.stderr)
	}
	r = runCLIIn(t, parent, []string{"clone", "--from", "./" + litName, "--data-dir", litClone}, nil, "")
	if r.code != 0 {
		t.Fatalf("clone ./host:port exit = %d, stderr = %q", r.code, r.stderr)
	}
}

func TestCloneOnlineConcurrencyCausalityChunkingAuthAndEviction(t *testing.T) {
	parallel(t)
	srcDir := filepath.Join(t.TempDir(), "src")
	bdir := t.TempDir()
	key := jwkstest.P256().WithKID("onc1").WithAlg("ES256")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))

	s, _ := startBackupServer(t, srcDir, "file://"+bdir, []string{"--auth"}, nil, false)
	rawAdmin, err := os.ReadFile(filepath.Join(srcDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, s, adminTok)

	tenants := probeDistinctTenantsBearer(t, s, admin, adminTok, 2)
	tnA, tnB := tenants[0], tenants[1]
	nonAdminTok, nonAdminDig := mustGenerateStaticToken(t)
	revokeTok, revokeDig := mustGenerateStaticToken(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep(createTKString),
			sqlStep("CREATE TABLE fg (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE big_base (id INT64, payload BYTES, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE big_rows (id INT64, payload STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE STREAM dest_s (ws tk_string, seq INT64, note STRING) TENANT KEY (ws)"),
			sqlStep("CREATE TABLE src_log (ws tk_string, seq INT64, PRIMARY KEY (seq)) TENANT KEY (ws)"),
			sqlStep("CREATE ROLE r_reader"),
			sqlStep("GRANT SELECT ON TABLE public.fg TO r_reader"),
			sqlStep("CREATE TOKEN tok_non_admin SET role = 'r_reader', sha256 = '" + nonAdminDig + "'"),
			sqlStep("CREATE TOKEN tok_revoke SET role = 'admin', sha256 = '" + revokeDig + "'"),
			sqlStep("CREATE TOKEN ISSUER iss_bound FOR 'https://bound.example' SET jwks_url = '" + jwksSrv.URL() + "', audience = 'osmia', tenant_type = 'tk_string', tenant_claim = 'tid', roles = ARRAY['admin']"),
		},
	}); err != nil {
		t.Fatalf("setup DDL: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "iss_bound", false, true)

	// Non-admin static token and tenant-bound JWT must fail Clone with PERMISSION_DENIED.
	nonAdminCl := newBearerClient(t, s, nonAdminTok)
	if st, err := nonAdminCl.db.Clone(t.Context(), &osmiav1.CloneRequest{}); err == nil {
		_, err = st.Receive()
		_ = st.Close()
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("non-admin Clone = %v, want PermissionDenied", err)
		}
	} else if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("non-admin Clone open = %v, want PermissionDenied", err)
	}

	boundJWT := mustSignJWT(t, key, "ES256", "onc1", map[string]any{
		"iss": "https://bound.example",
		"aud": "osmia",
		"sub": "u1",
		"tid": tnA,
		"exp": (clock.Real{}).WallNow().Time().Add(time.Hour).Unix(),
	})
	boundCl := newBearerClient(t, s, boundJWT)
	if st, err := boundCl.db.Clone(t.Context(), &osmiav1.CloneRequest{}); err == nil {
		_, err = st.Receive()
		_ = st.Close()
		if connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("tenant-bound JWT Clone = %v, want PermissionDenied", err)
		}
	} else if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("tenant-bound JWT Clone open = %v, want PermissionDenied", err)
	}

	// Hold an active Clone stream open, verify gauge == 1 and second concurrent Clone gets SERVER_BUSY + limit=clone_streams_in_progress.
	ctx1, cancel1 := context.WithCancel(t.Context())
	defer cancel1()
	revokeCl := newBearerClient(t, s, revokeTok)
	st1, err := revokeCl.db.Clone(ctx1, &osmiav1.CloneRequest{})
	if err != nil {
		t.Fatalf("open first Clone: %v", err)
	}
	if _, err := st1.Receive(); err != nil {
		t.Fatalf("receive first Clone header: %v", err)
	}
	waitCloneStreamsActive(t, s, adminTok, 1)

	st2, err2 := admin.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	if err2 == nil {
		_, err2 = st2.Receive()
		_ = st2.Close()
	}
	gotBusy := record(t, "Clone", (*osmiav1.CloneResponse)(nil), err2)
	if gotBusy.code != connect.CodeResourceExhausted || gotBusy.reason != "SERVER_BUSY" || gotBusy.metadata["limit"] != "clone_streams_in_progress" {
		t.Fatalf("concurrent Clone = %+v, want RESOURCE_EXHAUSTED SERVER_BUSY limit=clone_streams_in_progress", gotBusy)
	}

	// Revoking tok_revoke ends active stream 1 and drops gauge back to 0.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN tok_revoke")},
	}); err != nil {
		t.Fatalf("DROP TOKEN tok_revoke: %v", err)
	}
	var revErr error
	for {
		_, revErr = st1.Receive()
		if revErr != nil {
			break
		}
	}
	_ = st1.Close()
	if connect.CodeOf(revErr) != connect.CodeUnauthenticated {
		t.Fatalf("revoked Clone stream err = %v, want Unauthenticated", revErr)
	}
	waitCloneStreamsActive(t, s, adminTok, 0)

	// Client cancel/abort releases the active slot so an immediate subsequent Clone succeeds.
	ctxAbort, cancelAbort := context.WithCancel(t.Context())
	stAbort, err := admin.db.Clone(ctxAbort, &osmiav1.CloneRequest{})
	if err != nil {
		t.Fatalf("open abortable Clone: %v", err)
	}
	if _, err := stAbort.Receive(); err != nil {
		t.Fatalf("receive abortable Clone header: %v", err)
	}
	waitCloneStreamsActive(t, s, adminTok, 1)
	cancelAbort()
	_ = stAbort.Close()
	waitCloneStreamsActive(t, s, adminTok, 0)

	// Seed >8 MiB of incompressible base data on global so reading stops inside
	// global's HTTP/2 flow-control window after CloneShardBegin("global"),
	// forcing the ~58.6 MiB big_rows tx to commit strictly after global's base
	// checkpoint and before ReserveClosedCut so it flows through tail WAL chunks.
	rng := rand.New(rand.NewPCG(42, 0x9e3779b97f4a7c15))
	baseSteps := make([]*osmiav1.SqlStep, 10)
	for i := range baseSteps {
		buf := make([]byte, 1<<20)
		for j := 0; j < len(buf); j += 8 {
			v := rng.Uint64()
			buf[j] = byte(v)
			buf[j+1] = byte(v >> 8)
			buf[j+2] = byte(v >> 16)
			buf[j+3] = byte(v >> 24)
			buf[j+4] = byte(v >> 32)
			buf[j+5] = byte(v >> 40)
			buf[j+6] = byte(v >> 48)
			buf[j+7] = byte(v >> 56)
		}
		baseSteps[i] = sqlStep("INSERT INTO big_base (id, payload) VALUES ($p1, $p2)", int64Value(int64(i)), &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: buf}})
	}
	if _, err := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: baseSteps}); err != nil {
		t.Fatalf("seed big_base: %v", err)
	}

	// Commit a near-64 MiB multi-row transaction (41 x 1.5 MiB = 61.5 MB, ~58.6 MiB, well above 1 MiB chunk size)
	// AFTER global's CloneShardBegin so it flows through multi-chunk tail WAL streaming.
	stBig, err := admin.db.Clone(t.Context(), &osmiav1.CloneRequest{})
	if err != nil {
		t.Fatalf("open tail-WAL Clone: %v", err)
	}
	const bigRowCount = 41
	payload15 := strings.Repeat("A", 1_500_000)
	bigSteps := make([]*osmiav1.SqlStep, bigRowCount)
	for i := range bigSteps {
		bigSteps[i] = sqlStep("INSERT INTO big_rows (id, payload) VALUES ($p1, $p2)", int64Value(int64(i)), stringValue(payload15))
	}
	var committedBig bool
	var globalWALChunks int
	for {
		resp, rerr := stBig.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = stBig.Close()
			t.Fatalf("receive tail-WAL Clone: %v", rerr)
		}
		if sb := resp.GetShardBegin(); sb != nil && sb.GetShardId() == "global" && !committedBig {
			if _, txErr := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: bigSteps}); txErr != nil {
				_ = stBig.Close()
				t.Fatalf("large multi-row tail-WAL tx: %v", txErr)
			}
			committedBig = true
		}
		if wc := resp.GetWalChunk(); wc != nil && wc.GetShardId() == "global" {
			globalWALChunks++
		}
	}
	_ = stBig.Close()
	if !committedBig || globalWALChunks <= 1 {
		t.Fatalf("tail-WAL big tx: committed=%v globalWALChunks=%d, want committed=true and >1 chunks", committedBig, globalWALChunks)
	}
	waitCloneStreamsActive(t, s, adminTok, 0)

	// Also run concurrent foreground writes and cross-shard EMIT ASYNC INTO during online CLI clone.
	var stopWrites atomic.Bool
	var fgCount atomic.Int64
	workers := testworkers.Start(2, func(idx int) error {
		if idx == 0 {
			for i := int64(1); !stopWrites.Load(); i++ {
				if _, err := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO fg (id, body) VALUES ($p1, $p2)", int64Value(i), stringValue("fg"))},
				}); err != nil {
					return err
				}
				fgCount.Add(1)
			}
			return nil
		}
		for seq := int64(1); !stopWrites.Load(); seq++ {
			if _, err := admin.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Tenant: &osmiav1.TenantKey{Type: "tk_string", Id: tnA},
				Steps: []*osmiav1.SqlStep{
					sqlStep("INSERT INTO src_log (seq) VALUES ($p1)", int64Value(seq)),
					sqlStep("EMIT ASYNC INTO dest_s (ws, seq, note) VALUES ($p1, $p2, 'async')", stringValue(tnB), int64Value(seq)),
				},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	// Let a few writes and outbox deliveries start before cloning.
	if !procrunner.Until(consumePatience, func() bool { return fgCount.Load() >= 5 }) {
		stopWrites.Store(true)
		_ = workers.Wait()
		t.Fatal("foreground writes did not progress")
	}

	cloneDir := filepath.Join(t.TempDir(), "online-clone")
	r := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir, "--token", adminTok}, nil, "")
	stopWrites.Store(true)
	if werr := workers.Wait(); werr != nil {
		t.Fatalf("concurrent writer failed: %v", werr)
	}
	if r.code != 0 {
		t.Fatalf("online osmia clone exit = %d, stderr = %q", r.code, r.stderr)
	}
	waitCloneStreamsActive(t, s, adminTok, 0)
	waitBackupReady(t, admin)

	// Start a second clone and send SIGTERM to source while streaming; verify prompt termination.
	ctxSig, cancelSig := context.WithCancel(t.Context())
	defer cancelSig()
	stSig, err := admin.db.Clone(ctxSig, &osmiav1.CloneRequest{})
	if err != nil {
		t.Fatalf("open Clone before SIGTERM: %v", err)
	}
	if _, err := stSig.Receive(); err != nil {
		t.Fatalf("receive Clone header before SIGTERM: %v", err)
	}
	waitCloneStreamsActive(t, s, adminTok, 1)
	sigStart := clock.Monotonic()
	if code := s.stop(t); code != 0 {
		t.Fatalf("source SIGTERM exit = %d, want 0", code)
	}
	if elapsed := clock.Monotonic().Sub(sigStart); elapsed > 10*time.Second {
		t.Fatalf("source took %s to exit after SIGTERM with active Clone (want << 25s)", elapsed)
	}
	var sigErr error
	for {
		_, sigErr = stSig.Receive()
		if sigErr != nil {
			break
		}
	}
	_ = stSig.Close()
	if errors.Is(sigErr, io.EOF) {
		t.Fatalf("expected active Clone stream error on SIGTERM, got clean EOF")
	}

	// Boot the online clone with --auth, verify causality (zero orphaned T3 without T1, zero lost T4 without T3), big rows, and background_paused=true.
	cs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir, "--auth"}, nil))
	defer func() {
		if code := cs.stop(t); code != 0 {
			t.Fatalf("online clone stop exit = %d, want 0", code)
		}
	}()
	cRaw, err := os.ReadFile(filepath.Join(cloneDir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	ccl := newBearerClient(t, cs, string(cRaw))
	if _, bg := serverPauseFlags(t, ccl); !bg {
		t.Fatal("online clone did not boot paused")
	}
	bigCount := ccl.queryNotRecorded(t, "", "SELECT COUNT(*) FROM big_rows")
	if len(bigCount) != 1 || bigCount[0].GetValues()[0].GetInt64Value() != bigRowCount {
		t.Fatalf("clone big_rows count = %v, want %d", bigCount, bigRowCount)
	}
	srcRows := ccl.queryNotRecorded(t, tnA, "SELECT COUNT(*), MAX(seq) FROM src_log")
	var srcCount, maxSrc int64
	if len(srcRows) == 1 {
		srcCount = srcRows[0].GetValues()[0].GetInt64Value()
		if _, isNull := srcRows[0].GetValues()[1].GetKind().(*osmiav1.Value_Null); !isNull && srcRows[0].GetValues()[1].GetKind() != nil {
			maxSrc = srcRows[0].GetValues()[1].GetInt64Value()
		}
	}
	if srcCount != maxSrc {
		t.Fatalf("clone src_log count=%d max=%d, want contiguous [1..max]", srcCount, maxSrc)
	}
	destRows := ccl.queryNotRecorded(t, tnB, "SELECT seq FROM dest_s ORDER BY seq")
	seenSeq := make(map[int64]bool, len(destRows))
	for _, row := range destRows {
		seq := row.GetValues()[0].GetInt64Value()
		if seq < 1 || seq > maxSrc {
			t.Fatalf("orphaned outbox delivery seq %d on clone outside [1..%d]", seq, maxSrc)
		}
		if seenSeq[seq] {
			t.Fatalf("duplicate outbox delivery seq %d on clone", seq)
		}
		seenSeq[seq] = true
	}
	outboxRows := ccl.queryNotRecorded(t, "", "CROSS TENANT SELECT pending_count FROM system.outbox")
	var pendingOutbox uint64
	for _, row := range outboxRows {
		pendingOutbox += row.GetValues()[0].GetUint64Value()
	}
	if uint64(len(destRows))+pendingOutbox < uint64(maxSrc) {
		t.Fatalf("lost outbox events on clone: delivered=%d + pending=%d < committed=%d", len(destRows), pendingOutbox, maxSrc)
	}
	t.Logf("online clone causality OK: src_log=%d, dest_s=%d, pending_outbox=%d", maxSrc, len(destRows), pendingOutbox)
}

func TestCloneOnline65Shards(t *testing.T) {
	parallel(t)
	srcDir := t.TempDir()
	smBytes := encodeShardMap65Proto()
	env := []string{"OSMIA_TEST_INITIAL_SHARD_MAP=" + base64.StdEncoding.EncodeToString(smBytes)}
	p := startOsmiaTest(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir}, env)
	s := awaitServer(t, p)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE items (id INT64, ws tk_string, body STRING, PRIMARY KEY (id)) TENANT KEY (ws)"),
	)
	const tenantCount = 128
	for i := range tenantCount {
		tn := fmt.Sprintf("tn-%03d", i)
		cl.batchIn(t, tn, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", int64Value(int64(i)), stringValue("val-"+tn)))
	}

	cloneDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(cloneDir, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	r := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir}, nil, "")
	if r.code != 0 {
		t.Fatalf("online 65-shard clone exit = %d, stderr = %q", r.code, r.stderr)
	}
	if info, err := os.Stat(filepath.Join(cloneDir, "lost+found")); err != nil || !info.IsDir() {
		t.Fatalf("lost+found lost after online clone: info=%v err=%v", info, err)
	}
	if !strings.Contains(r.stdout, "67 shards") {
		t.Fatalf("clone stdout = %q, want 67 shards", r.stdout)
	}
	busyOnline := t.TempDir()
	busyKeep := filepath.Join(busyOnline, "keep")
	if err := os.WriteFile(busyKeep, []byte("stay"), 0o600); err != nil {
		t.Fatal(err)
	}
	if rb := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", busyOnline}, nil, ""); rb.code != 1 {
		t.Fatalf("online clone into non-empty dir exit = %d (stderr=%q), want 1", rb.code, rb.stderr)
	}
	if b, err := os.ReadFile(busyKeep); err != nil || string(b) != "stay" {
		t.Fatalf("existing file altered by online clone: %q %v", b, err)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("source 65-shard exit = %d, want 0", code)
	}

	cs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir}, nil))
	defer func() {
		if code := cs.stop(t); code != 0 {
			t.Fatalf("cloned 65-shard exit = %d, want 0", code)
		}
	}()
	ccl := newClient(t, cs, entryGRPC)
	for i := range tenantCount {
		tn := fmt.Sprintf("tn-%03d", i)
		rows := ccl.queryNotRecorded(t, tn, "SELECT body FROM items WHERE id = $p1", int64Value(int64(i)))
		if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "val-"+tn {
			t.Fatalf("clone tenant %s read = %v, want val-%s", tn, rows, tn)
		}
	}
}

func mustGenerateStaticToken(t *testing.T) (raw, hexSHA string) {
	t.Helper()
	rec := keygenJSON(t, nil, []string{"token", "sha256"})
	raw, _ = rec["token"].(string)
	hexSHA, _ = rec["sha256"].(string)
	if raw == "" || hexSHA == "" {
		t.Fatalf("unexpected auth keygen JSON: %v", rec)
	}
	return raw, hexSHA
}
