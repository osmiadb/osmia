package conformance

import (
	"bufio"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

func auditEventsFromLines(t *testing.T, lines []outputLine) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range lines {
		if l.fields["event"] == "audit" {
			out = append(out, l.fields)
		}
	}
	return out
}

func TestAuthAuditEmitsAtErrorLevelAndSkipsNonAppliedAndReplay(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	ln, err := net.Listen("tcp", listenAnyPort)
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	s := &osmiaServer{
		p:    startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", addr, "--auth", "--log-level", "error"}, nil),
		addr: addr,
	}
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d, want 0", code)
		}
	}()
	tokPath := filepath.Join(dir, "admin-token")
	var rawAdmin []byte
	ready := false
	for range 500 {
		if b, rerr := os.ReadFile(tokPath); rerr == nil && len(b) > 0 {
			rawAdmin = b
			req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
			if reqErr == nil {
				req.Header.Set("Authorization", "Bearer "+string(rawAdmin))
				if resp, derr := http.DefaultClient.Do(req); derr == nil {
					_ = resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						ready = true
						break
					}
				}
			}
		}
		if s.p.exitsWithin(10 * time.Millisecond) {
			t.Fatalf("server with --log-level=error exited early with %d", s.p.wait(t))
		}
	}
	if !ready {
		t.Fatalf("server with --log-level=error never became ready on %s", addr)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	tokRaw, tokHex := makeBearerToken(t)
	_ = tokRaw

	awaitAuditLines := func(want int) []map[string]any {
		t.Helper()
		lines := awaitLogLines(t, s.p, want, eventLine("audit"))
		out := make([]map[string]any, len(lines))
		for i, l := range lines {
			out[i] = l.fields
		}
		return out
	}

	// Seed schema, tenant type, stream, consumer, role, and token.
	catReq := &osmiav1.ExecuteCatalogTxRequest{
		IdempotencyKey: "cat-audit-1",
		IdempotencyTtl: durationpb.New(3600 * 1e9),
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE tk_string AS STRING"),
			sqlStep("CREATE STREAM ev (ws tk_string, n INT64) TENANT KEY (ws)"),
			sqlStep("CREATE CONSUMER c ON ev"),
			sqlStep("CREATE ROLE app_role"),
			sqlStep("CREATE TOKEN app_tok WITH (role = 'app_role', sha256 = '" + tokHex + "')"),
		},
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), catReq); err != nil {
		t.Fatalf("setup ExecuteCatalogTx: %v", err)
	}
	setupEvents := awaitAuditLines(5)
	beforeReplay := len(setupEvents)
	if beforeReplay != 5 {
		t.Fatalf("got %d audit lines after 5 DDL statements at --log-level=error, want 5", beforeReplay)
	}
	// Verify valid sha256 hex is preserved and category=audit is present.
	foundCreateToken := false
	for _, ev := range setupEvents {
		if ev["category"] != "audit" || ev["level"] != "info" {
			t.Errorf("audit event = %v, want category=audit level=info", ev)
		}
		stmt, _ := ev["statement"].(string)
		if strings.HasPrefix(stmt, "CREATE TOKEN app_tok") {
			foundCreateToken = true
			if !strings.Contains(stmt, tokHex) {
				t.Errorf("CREATE TOKEN audit statement %q dropped valid sha256 hex", stmt)
			}
		}
	}
	if !foundCreateToken {
		t.Fatal("missing CREATE TOKEN audit line")
	}

	// Replayed ExecuteCatalogTx must emit 0 additional audit lines.
	if res, err := admin.db.ExecuteCatalogTx(t.Context(), catReq); err != nil || !res.GetReplayed() {
		t.Fatalf("replay ExecuteCatalogTx = (%v, %v), want replayed=true", res, err)
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != beforeReplay {
		t.Fatalf("replayed catalog tx emitted %d extra audit lines", got-beforeReplay)
	}

	// dry_run and unapplied failures must emit 0 audit lines.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		DryRun:     true,
		Statements: []*osmiav1.SqlStep{sqlStep("CREATE ROLE dry_role")},
	}); err != nil {
		t.Fatalf("dry_run ExecuteCatalogTx: %v", err)
	}
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("CREATE ROLE app_role")},
	}); err == nil {
		t.Fatal("expected duplicate CREATE ROLE failure")
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != beforeReplay {
		t.Fatalf("dry_run / failed DDL emitted %d extra audit lines", got-beforeReplay)
	}

	// Control changed=true emits audit; repeated changed=false emits none.
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); err != nil {
		t.Fatalf("PAUSE CONSUMER c: %v", err)
	}
	afterPause := len(awaitAuditLines(beforeReplay + 1))
	if afterPause != beforeReplay+1 {
		t.Fatalf("PAUSE CONSUMER c emitted %d lines, want 1", afterPause-beforeReplay)
	}
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"}); err != nil {
		t.Fatalf("repeated PAUSE CONSUMER c: %v", err)
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != afterPause {
		t.Fatalf("no-op PAUSE CONSUMER c emitted %d extra lines", got-afterPause)
	}

	// FENCE, UNFENCE, and PURGE emit StatementShape + tenant_type/tenant.
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("acme"),
		FenceToken: fenceToken("acme"),
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("FENCE TENANT: %s", out)
	}
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey("acme"),
		FenceToken: fenceToken("acme"),
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); out.code != 0 {
		t.Fatalf("UNFENCE TENANT: %s", out)
	}
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("acme"),
		Steps:  []*osmiav1.SqlStep{sqlStep("PURGE TENANT")},
	}); out.code != 0 {
		t.Fatalf("PURGE TENANT: %s", out)
	}
	afterLife := awaitAuditLines(afterPause + 3)
	if len(afterLife) != afterPause+3 {
		t.Fatalf("lifecycle statements emitted %d audit lines, want 3", len(afterLife)-afterPause)
	}
	for _, ev := range afterLife[afterPause:] {
		if ev["tenant_type"] != "public.tk_string" || ev["tenant"] != "acme" {
			t.Errorf("lifecycle audit missing tenant fields: %v", ev)
		}
	}

	// DROP OUTBOX with 0 matching events emits no audit line; pause outbox so
	// async events stay queued, then DROP OUTBOX emits 1 line per shard with count=2.
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX TO TENANT tk_string 'nobody'"}); err != nil {
		t.Fatalf("DROP OUTBOX empty: %v", err)
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != len(afterLife) {
		t.Fatalf("empty DROP OUTBOX emitted %d extra lines", got-len(afterLife))
	}
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE OUTBOX"}); err != nil {
		t.Fatalf("PAUSE OUTBOX: %v", err)
	}
	afterOutboxPause := awaitAuditLines(len(afterLife) + 1)
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant: tenantKey("sender"),
		Steps: []*osmiav1.SqlStep{
			sqlStep("EMIT ASYNC INTO ev (ws, n) VALUES ('dst', 1), ('dst', 2)"),
		},
	}); out.code != 0 {
		t.Fatalf("EMIT ASYNC: %s", out)
	}
	if _, err := admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX TO TENANT tk_string 'dst'"}); err != nil {
		t.Fatalf("DROP OUTBOX dst: %v", err)
	}
	afterDrop := awaitAuditLines(len(afterOutboxPause) + 1)
	dropLines := afterDrop[len(afterOutboxPause):]
	if len(dropLines) != 1 {
		t.Fatalf("DROP OUTBOX dst emitted %d audit lines %v, want 1", len(dropLines), dropLines)
	}
	ev := dropLines[0]
	if ev["tenant_type"] != "public.tk_string" || ev["tenant"] != "dst" {
		t.Errorf("DROP OUTBOX audit tenant = (%v, %v), want (public.tk_string, dst)", ev["tenant_type"], ev["tenant"])
	}
	if sid, _ := ev["shard_id"].(string); sid == "" {
		t.Errorf("DROP OUTBOX audit missing shard_id: %v", ev)
	}
	if c, _ := ev["count"].(float64); c != 2 {
		t.Errorf("DROP OUTBOX audit count = %v, want 2", c)
	}
	if stmt, _ := ev["statement"].(string); strings.Contains(stmt, "dst") {
		t.Errorf("DROP OUTBOX audit statement %q leaked tenant literal", stmt)
	}
	for _, l := range s.p.logLines() {
		if l.fields["event"] == "server_started" || l.fields["event"] == "admin_token_created" {
			t.Errorf("info event leaked under --log-level=error: %v", l.fields)
		}
	}
}

func TestAuthAuditWriteFailureExitsOne(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	var tokBuf [16]byte
	if _, err := rand.Read(tokBuf[:]); err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(osmiaPath(t), "--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth")
	cmd.Stdout = w
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatal(err)
	}
	_ = w.Close()

	var addr string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) == nil && m["event"] == "server_started" {
			if a, ok := m["address"].(string); ok {
				addr = a
				break
			}
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if addr == "" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("server never emitted server_started")
	}
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal(err)
	}
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: headerTransport{
		base:   tr,
		header: http.Header{"Authorization": {"Bearer " + string(rawAdmin)}},
	}}
	cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://"+addr, connecthttp.WithGRPC())))
	_, _ = cl.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("CREATE ROLE must_exit_one")},
	})
	waitErr := cmd.Wait()
	var exitErr *exec.ExitError
	if !errors.As(waitErr, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("audit write failure exit = %v, want exit code 1", waitErr)
	}
}
