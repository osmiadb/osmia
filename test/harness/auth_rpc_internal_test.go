package harness

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

type bearerRT struct {
	base  http.RoundTripper
	token string
}

func (rt bearerRT) RoundTrip(r *http.Request) (*http.Response, error) {
	clone := r.Clone(r.Context())
	clone.Header.Set("Authorization", "Bearer "+rt.token)
	return rt.base.RoundTrip(clone)
}

func newHarnessBearerClient(t *testing.T, baseURL, token string) osmiav1connect.DatabaseServiceClient {
	t.Helper()
	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &h2}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: bearerRT{base: tr, token: token}}
	return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, baseURL, connecthttp.WithGRPC())))
}

func newHarnessToken(t *testing.T) (raw, hexSum string) {
	t.Helper()
	raw, _, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(raw))
	return raw, hex.EncodeToString(sum[:])
}

func mustHarnessName(t *testing.T, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	v, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestAuthCheckRPCOracleMatchesServer(t *testing.T) {
	dir := t.TempDir()
	pr, pw := io.Pipe()
	logger := logging.New(pw, slog.LevelInfo)
	halter := halt.New(logger, func(int) {})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	addrCh := make(chan string, 1)
	logWorker := testworkers.Start(1, func(int) error {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			var line struct {
				Event   string `json:"event"`
				Address string `json:"address"`
			}
			if err := json.Unmarshal(sc.Bytes(), &line); err == nil && line.Event == "server_started" && line.Address != "" {
				select {
				case addrCh <- line.Address:
				default:
				}
			}
		}
		return nil
	})
	srvWorker := testworkers.Start(1, func(int) error {
		err := boot.Run(ctx, server.Deps{
			Config: config.Config{
				Listen:  "127.0.0.1:0",
				DataDir: dir,
				Auth:    true,
			},
			Logger: logger,
			Clock:  clock.Real{},
			Halt:   halter,
		})
		_ = pw.Close()
		return err
	})
	defer func() {
		cancel()
		if err := srvWorker.Wait(); err != nil {
			t.Errorf("boot.Run: %v", err)
		}
		_ = logWorker.Wait()
		_ = pr.Close()
	}()

	addr := <-addrCh
	baseURL := "http://" + addr
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newHarnessBearerClient(t, baseURL, string(rawAdmin))
	pauseTok, pauseHex := newHarnessToken(t)
	anyTok, anyHex := newHarnessToken(t)
	dropTok, dropHex := newHarnessToken(t)
	consTok, consHex := newHarnessToken(t)
	emitTok, emitHex := newHarnessToken(t)
	allConsTok, allConsHex := newHarnessToken(t)

	if _, err := admin.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			{Sql: "CREATE TENANT TYPE tk_s AS STRING"},
			{Sql: "CREATE STREAM s (kind STRING)"},
			{Sql: "CREATE CONSUMER c ON s"},
			{Sql: "CREATE QUEUE q (kind STRING)"},
			{Sql: "CREATE SCHEDULE sc WITH (cron = '0 * * * *')"},
			{Sql: "CREATE STREAM ts (tn tk_s, kind STRING) TENANT KEY (tn)"},
			{Sql: "CREATE CONSUMER tc ON ts"},
			{Sql: "CREATE ROLE r_pause"},
			{Sql: "GRANT PAUSE ON CONSUMER public.c TO r_pause"},
			{Sql: "CREATE ROLE r_any"},
			{Sql: "GRANT ANY TENANT ON TENANT TYPE tk_s TO r_any"},
			{Sql: "CREATE ROLE r_drop"},
			{Sql: "GRANT ANY TENANT, PURGE ON TENANT TYPE tk_s TO r_drop"},
			{Sql: "CREATE ROLE r_consume"},
			{Sql: "GRANT CONSUME ON CONSUMER public.c TO r_consume"},
			{Sql: "GRANT CONSUME ON CONSUMER public.tc TO r_consume"},
			{Sql: "CREATE ROLE r_emit"},
			{Sql: "GRANT EMIT ON STREAM public.s TO r_emit"},
			{Sql: "CREATE ROLE r_all_consume"},
			{Sql: "GRANT r_consume TO r_all_consume"},
			{Sql: "GRANT ANY TENANT ON TENANT TYPE tk_s TO r_all_consume"},
			{Sql: "CREATE TOKEN t_pause WITH (role = 'r_pause', sha256 = '" + pauseHex + "')"},
			{Sql: "CREATE TOKEN t_any WITH (role = 'r_any', sha256 = '" + anyHex + "')"},
			{Sql: "CREATE TOKEN t_drop WITH (role = 'r_drop', sha256 = '" + dropHex + "')"},
			{Sql: "CREATE TOKEN t_cons WITH (role = 'r_consume', sha256 = '" + consHex + "')"},
			{Sql: "CREATE TOKEN t_emit WITH (role = 'r_emit', sha256 = '" + emitHex + "')"},
			{Sql: "CREATE TOKEN t_all_cons WITH (role = 'r_all_consume', sha256 = '" + allConsHex + "')"},
		},
	}); err != nil {
		t.Fatalf("ExecuteCatalogTx setup: %v", err)
	}

	// Seed receipts for Extend oracle checks.
	emitRes, err := admin.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			{Sql: "EMIT INTO s (kind) VALUES ('now')"},
			{Sql: "EMIT INTO s (kind) VALUES ('later') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"},
		},
	})
	if err != nil {
		t.Fatalf("seed emits: %v", err)
	}
	schedRec := emitRes.GetResults()[1].GetRows().GetRows()[0].GetValues()[0].GetStringValue()
	adminConsume, err := admin.Consume(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := adminConsume.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := adminConsume.Receive(); err != nil {
		t.Fatal(err)
	}
	if err := adminConsume.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
		t.Fatal(err)
	}
	delivMsg, err := adminConsume.Receive()
	if err != nil {
		t.Fatal(err)
	}
	delivRec := delivMsg.GetMessage().GetReceipt()
	_ = adminConsume.Close()

	// Build caller model matching the roles granted above.
	pub := mustHarnessName(t, "schema", "public")
	consTarget := authz.ConsumerTarget(pub, mustHarnessName(t, "consumer", "c"))
	tenConsTarget := authz.ConsumerTarget(pub, mustHarnessName(t, "consumer", "tc"))
	streamTarget := authz.StreamTarget(pub, mustHarnessName(t, "stream", "s"))
	const actualTT = ids.TenantTypeID(2)
	tnA, err := tenant.Parse(actualTT, "a", "tenant")
	if err != nil {
		t.Fatal(err)
	}

	role := func(s string) authz.RoleName {
		r, rerr := authz.ParseRoleName(s)
		if rerr != nil {
			t.Fatal(rerr)
		}
		return r
	}
	grants := map[authz.RoleName][]authz.RequiredPrivilege{
		role("r_pause"):       {{Privilege: authz.PrivPause, Target: consTarget}},
		role("r_any"):         {{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(actualTT)}},
		role("r_drop"):        {{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(actualTT)}, {Privilege: authz.PrivPurge, Target: authz.TenantTypeTarget(actualTT)}},
		role("r_consume"):     {{Privilege: authz.PrivConsume, Target: consTarget}, {Privilege: authz.PrivConsume, Target: tenConsTarget}},
		role("r_emit"):        {{Privilege: authz.PrivEmit, Target: streamTarget}},
		role("r_all_consume"): {{Privilege: authz.PrivConsume, Target: consTarget}, {Privilege: authz.PrivConsume, Target: tenConsTarget}, {Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(actualTT)}},
	}
	allows := func(roles []authz.RoleName, req authz.RequiredPrivilege) bool {
		for _, r := range roles {
			for _, g := range grants[r] {
				if g.Privilege == req.Privilege && g.Target == req.Target {
					return true
				}
			}
		}
		return false
	}

	type actor struct {
		name   string
		client osmiav1connect.DatabaseServiceClient
		caller authcheck.RPCCaller
	}
	actors := []actor{
		{"admin", admin, authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{authz.RoleAdmin()}}},
		{"pauser", newHarnessBearerClient(t, baseURL, pauseTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_pause")}}},
		{"anyOnly", newHarnessBearerClient(t, baseURL, anyTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_any")}}},
		{"dropper", newHarnessBearerClient(t, baseURL, dropTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_drop")}}},
		{"consumer", newHarnessBearerClient(t, baseURL, consTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_consume")}}},
		{"emitter", newHarnessBearerClient(t, baseURL, emitTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_emit")}}},
		{"allConsumer", newHarnessBearerClient(t, baseURL, allConsTok), authcheck.RPCCaller{Scope: authz.UnboundScope(), Roles: []authz.RoleName{role("r_all_consume")}}},
	}

	var findings checkcore.Findings
	var opID uint64
	observe := func(label string, wantAllowed bool, err error) {
		opID++
		gotAllowed := connect.CodeOf(err) != connect.CodePermissionDenied
		authcheck.VerifyRPCObservation(&findings, opID, label, wantAllowed, gotAllowed)
	}

	for _, a := range actors {
		for _, tc := range []struct {
			sql string
			op  authcheck.ControlOp
		}{
			{"PAUSE CONSUMER c", authcheck.PauseTargetOp{Target: consTarget}},
			{"PAUSE OUTBOX", authcheck.PauseOutboxOp{}},
			{"RESUME OUTBOX", authcheck.ResumeOutboxOp{}},
			{"PAUSE BACKGROUND", authcheck.PauseBackgroundOp{}},
			{"RESUME BACKGROUND", authcheck.ResumeBackgroundOp{}},
			{"DROP OUTBOX FROM GLOBAL", authcheck.DropOutboxGlobalOp{}},
			{"DROP OUTBOX FROM TENANT tk_s 'a'", authcheck.DropOutboxTenantOp{TenantType: actualTT}},
		} {
			_, cerr := a.client.Control(t.Context(), &osmiav1.ControlRequest{Sql: tc.sql})
			observe(a.name+" Control("+tc.sql+")", authcheck.CheckControl(a.caller, tc.op, allows), cerr)
		}

		for _, tc := range []struct {
			target string
			tn     *osmiav1.TenantKey
			op     authcheck.ConsumeOp
		}{
			{"c", nil, authcheck.ConsumeOp{Target: consTarget}},
			{"tc", nil, authcheck.ConsumeOp{Target: tenConsTarget, TargetTenantType: opt.Some(actualTT)}},
			{"tc", &osmiav1.TenantKey{Type: "tk_s", Id: "a"}, authcheck.ConsumeOp{Target: tenConsTarget, TargetTenantType: opt.Some(actualTT), Tenant: opt.Some(tnA)}},
		} {
			st, serr := a.client.Consume(t.Context())
			if serr == nil {
				serr = st.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: tc.target, Tenant: tc.tn}}})
				if serr == nil {
					_, serr = st.Receive()
				}
				_ = st.Close()
			}
			observe(a.name+" Consume("+tc.target+")", authcheck.CheckConsume(a.caller, tc.op, allows), serr)
		}

		_, eerr := a.client.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: delivRec, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "c"}})
		observe(a.name+" Extend(delivery c)", authcheck.CheckExtend(a.caller, authcheck.ExtendOp{Kind: authcheck.ExtendDelivery, Target: consTarget}, allows), eerr)
		_, eerr = a.client.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: schedRec, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "s"}})
		observe(a.name+" Extend(scheduled s)", authcheck.CheckExtend(a.caller, authcheck.ExtendOp{Kind: authcheck.ExtendScheduled, Target: streamTarget}, allows), eerr)
	}

	if vs := findings.Violations(); len(vs) != 0 {
		t.Fatalf("authcheck RPC oracle violations: %+v", vs)
	}
}
