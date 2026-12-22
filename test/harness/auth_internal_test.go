package harness

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestAuthRunsOutsideFaultNamesAndPartitions(t *testing.T) {
	if slices.Contains(FaultNames, "auth") {
		t.Fatalf("FaultNames must not contain auth: %v", FaultNames)
	}
	if got := ShortSize().AuthRuns; got != 1 {
		t.Fatalf("ShortSize().AuthRuns = %d, want 1", got)
	}
	if got := CompletionSize.AuthRuns; got != 0 {
		t.Fatalf("CompletionSize.AuthRuns = %d, want 0", got)
	}

	const total = 7
	seen := make([]int, total)
	seeds := make(map[Seed]int, total)
	for p := range 3 {
		plans := planAuthRuns(FaultConfig{
			Seed: 42,
			Size: Size{AuthRuns: total},
			Part: FaultPart{Index: p, Total: 3},
		})
		for _, ap := range plans {
			if ap.index < 0 || ap.index >= total {
				t.Fatalf("part %d produced out-of-range index %d", p, ap.index)
			}
			seen[ap.index]++
			if prev, dup := seeds[ap.seed]; dup {
				t.Fatalf("auth run %d reuses seed %s of auth run %d", ap.index, ap.seed, prev)
			}
			seeds[ap.seed] = ap.index
			if want := authSeed(42, ap.index); ap.seed != want {
				t.Fatalf("auth run %d seed = %s, want %s", ap.index, ap.seed, want)
			}
		}
	}
	for i, c := range seen {
		if c != 1 {
			t.Errorf("auth run global index %d appeared %d times across parts, want 1", i, c)
		}
	}
	if got := planAuthRuns(FaultConfig{Seed: 42, Size: Size{AuthRuns: total}, Variant: "kill"}); len(got) != 0 {
		t.Fatalf("planAuthRuns with Variant set returned %d plans, want 0", len(got))
	}
}

func TestAuthStartRejectsRawSecretArgsAndBackwardClock(t *testing.T) {
	dir := t.TempDir()
	rawTok, _, err := deriveBootstrapAdminToken(99)
	if err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"admin-token flag":           {"--data-dir", dir, "--admin-token", rawTok.Raw()},
		"equals flag":                {"--data-dir", dir, "--admin-token=" + rawTok.Raw()},
		"bare token arg":             {"--data-dir", dir, rawTok.Raw()},
		"admin-token without prefix": {"--data-dir", dir, "--admin-token", "not-a-tok"},
		"equals without prefix":      {"--data-dir", dir, "--admin-token=not-a-tok"},
	} {
		t.Run("startServer_"+name, func(t *testing.T) {
			_, serr := startServer(t.Context(), dir, "bad.spec.json", serverSpec{
				Args:              args,
				AuthBootstrapSeed: opt.Some[uint64](99),
			}, nil)
			if serr == nil || !strings.Contains(serr.Error(), "secret") {
				t.Fatalf("startServer(%s) = %v, want secret-rejection error", name, serr)
			}
		})
	}
	_, err = newServerLives(serverRun{
		seed:     11,
		authSeed: opt.Some[uint64](11),
		lives: []serverLife{{
			load:  true,
			clock: []workload.ClockJump{{At: 1, By: -time.Second}},
		}},
	}, dir)
	if err == nil || !strings.Contains(err.Error(), "backward clock jump") {
		t.Fatalf("newServerLives with backward clock jump = %v, want error", err)
	}
}

type authCodeHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	code connect.Code
}

func (h authCodeHandler) ExecuteTx(context.Context, *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	return nil, connect.NewError(h.code, "auth test error")
}

func TestOutcomeOfHandlesAuthCodes(t *testing.T) {
	cases := []struct {
		name        string
		code        connect.Code
		wantOutcome history.Outcome
	}{
		{"permission_denied", connect.CodePermissionDenied, history.Fail},
		{"unauthenticated", connect.CodeUnauthenticated, history.Fail},
		{"internal_stays_unknown", connect.CodeInternal, history.Unknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rpc := connect.NewServer()
			osmiav1connect.RegisterDatabaseServiceHandler(rpc, authCodeHandler{code: tc.code})
			mux := http.NewServeMux()
			connecthttp.Mount(mux, rpc)
			srv := httptest.NewUnstartedServer(mux)
			var protocols http.Protocols
			protocols.SetUnencryptedHTTP2(true)
			srv.Config.Protocols = &protocols
			srv.Start()
			defer srv.Close()

			client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.close()
			_, callErr := client.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{})
			got, gotCode, gotReason, oerr := outcomeOf(callErr)
			if oerr != nil {
				t.Fatalf("outcomeOf(%s) error = %v", tc.code, oerr)
			}
			if got != tc.wantOutcome || gotCode != tc.code.String() || gotReason != "" {
				t.Fatalf("outcomeOf(%s) = (%s, %q, %q), want (%s, %q, \"\")",
					tc.code, got, gotCode, gotReason, tc.wantOutcome, tc.code.String())
			}
		})
	}
	if _, _, _, err := outcomeOf(connect.NewError(connect.CodeInvalidArgument, "bad")); err != nil {
		t.Fatalf("local non-remote error unexpectedly failed outcomeOf: %v", err)
	}
}

func TestAuthRunSmoke(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run real server auth smoke test")
	}
	const seed Seed = 1
	dir := t.TempDir()
	run, err := authSmokeRun(seed, nil)
	if err != nil {
		t.Fatalf("authSmokeRun: %v", err)
	}
	rawAdmin, _, err := deriveBootstrapAdminToken(uint64(seed))
	if err != nil {
		t.Fatalf("deriveBootstrapAdminToken: %v", err)
	}
	res := &Result{Seed: seed, LogLayer: ServerLogLayer}
	if _, err := runServerRun(t.Context(), run, dir, res); err != nil {
		t.Fatalf("runServerRun: %v", err)
	}
	if err := res.Keep(dir); err != nil {
		t.Fatalf("Keep: %v", err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("auth run produced %d violations: %+v", len(res.Violations), res.Violations)
	}

	var sawTenantType, sawTable, sawRole, sawGrant, sawFence, sawAdminReq bool
	for _, ev := range res.History {
		inv, ok := ev.Kind.(history.InvokeRequestEvent)
		if !ok {
			continue
		}
		b, err := json.Marshal(inv.Request)
		if err != nil {
			t.Fatalf("Marshal history request at event %d: %v", ev.Index, err)
		}
		var rt history.Request
		if err := json.Unmarshal(b, &rt); err != nil {
			t.Fatalf("Unmarshal history request at event %d: %v", ev.Index, err)
		}
		if !reflect.DeepEqual(rt, inv.Request) {
			t.Fatalf("history request round-trip mismatch at event %d:\ngot:  %+v\nwant: %+v", ev.Index, rt, inv.Request)
		}
		b2, err := json.Marshal(rt)
		if err != nil {
			t.Fatalf("re-Marshal history request at event %d: %v", ev.Index, err)
		}
		if !bytes.Equal(b, b2) {
			t.Fatalf("history request canonical JSON mismatch at event %d:\ngot:  %s\nwant: %s", ev.Index, b2, b)
		}
		if tn, ok := inv.Request.TokenName.Get(); ok && tn == authAdminTokName && slices.Equal(inv.Request.RoleNames, []string{authAdminRoleName}) {
			sawAdminReq = true
		}
		for _, st := range inv.Request.Steps() {
			up := strings.ToUpper(st.SQL)
			sawTenantType = sawTenantType || strings.Contains(up, "CREATE TENANT TYPE")
			sawTable = sawTable || strings.Contains(up, "CREATE TABLE")
			sawRole = sawRole || strings.Contains(up, "CREATE ROLE")
			sawGrant = sawGrant || strings.Contains(up, "GRANT ")
			sawFence = sawFence || strings.Contains(up, "FENCE TENANT")
		}
	}
	if !sawTenantType || !sawTable || !sawRole || !sawGrant || !sawFence || !sawAdminReq {
		t.Fatalf("auth run coverage missing: tenantType=%t table=%t role=%t grant=%t fence=%t adminReq=%t",
			sawTenantType, sawTable, sawRole, sawGrant, sawFence, sawAdminReq)
	}

	prefix := []byte(fencetoken.StaticPrefix)
	rawSecret := []byte(rawAdmin.Raw())
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, prefix) {
			t.Errorf("artifact %s contains %s prefix", path, fencetoken.StaticPrefix)
		}
		if bytes.Contains(data, rawSecret) {
			t.Errorf("artifact %s contains raw bootstrap admin token", path)
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
}

func TestAuthRunKillReplay(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run real server auth kill-replay smoke test")
	}
	const seed Seed = 1
	dir := t.TempDir()
	rawAdmin, _, err := deriveBootstrapAdminToken(uint64(seed))
	if err != nil {
		t.Fatalf("deriveBootstrapAdminToken: %v", err)
	}
	res := &Result{Seed: seed, LogLayer: ServerLogLayer}
	if _, err := runServerRun(t.Context(), authKillReplayRun(seed, nil), dir, res); err != nil {
		t.Fatalf("runServerRun: %v", err)
	}
	if err := res.Keep(dir); err != nil {
		t.Fatalf("Keep: %v", err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("auth kill-replay run produced %d violations: %+v", len(res.Violations), res.Violations)
	}
	if res.Killed < 1 {
		t.Fatalf("res.Killed = %d, want at least 1 SIGKILL and WAL replay", res.Killed)
	}
	prefix := []byte(fencetoken.StaticPrefix)
	rawSecret := []byte(rawAdmin.Raw())
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, prefix) {
			t.Errorf("artifact %s contains %s prefix", path, fencetoken.StaticPrefix)
		}
		if bytes.Contains(data, rawSecret) {
			t.Errorf("artifact %s contains raw bootstrap admin token", path)
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
}

func TestRunServerChildRejectsRawAdminTokenArg(t *testing.T) {
	if specPath := os.Getenv("OSMIA_TEST_RUNSERVER_SPEC"); specPath != "" {
		_ = runServer(specPath)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		args func(dir string) []string
	}{
		{"separate_flag", func(dir string) []string { return []string{"--data-dir", dir, "--admin-token", "not-a-tok"} }},
		{"equals_flag", func(dir string) []string { return []string{"--data-dir", dir, "--admin-token=not-a-tok"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			specPath := filepath.Join(dir, "bad.spec.json")
			spec := serverSpec{
				Args:              tc.args(dir),
				AuthBootstrapSeed: opt.Some[uint64](99),
			}
			raw, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(specPath, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(exe, "-test.run=^TestRunServerChildRejectsRawAdminTokenArg$")
			cmd.Env = append(os.Environ(), "OSMIA_TEST_RUNSERVER_SPEC="+specPath)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("runServer child exited 0, want failure (output: %s)", out)
			}
			const want = "server spec Args must not carry"
			if !strings.Contains(string(out), want) {
				t.Fatalf("runServer child output = %q, want %q", string(out), want)
			}
		})
	}
}

func TestTenantOfReceiptRespectsLayout(t *testing.T) {
	auth := sqlmodel.AuthTenantLayout()
	def := sqlmodel.DefaultTenantLayout()
	encode := func(typeID ids.TenantTypeID, id string) string {
		r, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind:   streamkey.ReceiptDelivery,
			Tenant: keyspace.ForTenant(typeID, id),
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	primary := encode(auth.Base(), "tenant-4")
	if got := tenantOfReceipt(auth, primary); got != "tenant-4" {
		t.Fatalf("tenantOfReceipt(auth, primary) = %q, want %q", got, "tenant-4")
	}
	if got := tenantOfReceipt(def, primary); got != "h_org/tenant-4" {
		t.Fatalf("tenantOfReceipt(default, authPrimary) = %q, want %q", got, "h_org/tenant-4")
	}
	org := encode(auth.Base()+1, "tenant-4")
	if got := tenantOfReceipt(auth, org); got != "h_org/tenant-4" {
		t.Fatalf("tenantOfReceipt(auth, org) = %q, want %q", got, "h_org/tenant-4")
	}
}
