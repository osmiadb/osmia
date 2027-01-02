package harness

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestAuthRunsOutsideFaultNamesAndPartitions(t *testing.T) {
	if slices.Contains(FaultNames, "auth") {
		t.Fatalf("FaultNames must not contain auth: %v", FaultNames)
	}
	wantShortAuth := 1
	if testport.Enabled {
		wantShortAuth = 2
	}
	if got := ShortSize().AuthRuns; got != wantShortAuth {
		t.Fatalf("ShortSize().AuthRuns = %d, want %d", got, wantShortAuth)
	}
	if got := CompletionSize.AuthRuns; got != 250 {
		t.Fatalf("CompletionSize.AuthRuns = %d, want 250", got)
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

func TestAuthLoadPlanVariesAcrossSeeds(t *testing.T) {
	seen := make(map[string]struct{}, 100)
	for s := uint64(1); s <= 100; s++ {
		p := workload.NewAuthLoad(s, 0)
		seen[p.Fingerprint()] = struct{}{}
	}
	if len(seen) < 50 {
		t.Fatalf("NewAuthLoad produced only %d distinct plans across 100 seeds, want >= 50", len(seen))
	}
}

func TestAuthKillLife0PreservesAllSixScenes(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run real server killed-run scene survival test")
	}
	if !testport.Enabled {
		t.Skip("requires osmiatest control socket for pre-SIGKILL scene snapshots")
	}
	res, n, err := runAuthLoadRun(t.Context(), t.TempDir(), 1, 1, nil)
	if err != nil {
		t.Fatalf("runAuthLoadRun(runIndex=1): %v", err)
	}
	if n != 1 || res.Killed != 1 {
		t.Fatalf("runAuthLoadRun(runIndex=1) returned n=%d killed=%d, want 1 and 1", n, res.Killed)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("runAuthLoadRun(runIndex=1) violations: %+v", res.Violations)
	}
	for _, sc := range authcheck.SceneNames {
		if res.Scenes[sc] == 0 {
			t.Errorf("killed runIndex=1 missing scene %s (scenes=%v)", sc, res.Scenes)
		}
	}
	if res.Scenes[authcheck.SceneLinkPKShortcutReadOK] == 0 {
		t.Errorf("killed runIndex=1 missing oracle scene %s (scenes=%v)", authcheck.SceneLinkPKShortcutReadOK, res.Scenes)
	}
	for _, sc := range authcheck.OracleSceneNames {
		if res.Scenes[sc] == 0 {
			t.Errorf("killed runIndex=1 missing oracle scene %s (scenes=%v)", sc, res.Scenes)
		}
	}
}

func TestControlBackgroundAuditLinesCheck(t *testing.T) {
	auditLine := func(event, stmt, roles, trace string) check.LogLine {
		return check.LogLine{
			Level: "info",
			Event: event,
			Text:  `{"level":"info","category":"audit","event":"` + event + `","statement":"` + stmt + `","role_names":` + roles + `,"trace_id":"` + trace + `"}`,
		}
	}
	pauseOK := auditLine("audit", "PAUSE BACKGROUND", `["admin"]`, "0123456789abcdef0123456789abcdef")
	resumeOK := auditLine("audit", "RESUME BACKGROUND", `["admin"]`, "fedcba9876543210fedcba9876543210")

	cases := []struct {
		name  string
		lines []check.LogLine
		want  bool
	}{
		{
			name:  "valid_pair_with_unrelated_lines",
			lines: []check.LogLine{{Level: "info", Event: "server_started", Text: `{"event":"server_started"}`}, pauseOK, auditLine("audit", "DROP OUTBOX", `["admin"]`, "11111111111111111111111111111111"), resumeOK},
			want:  true,
		},
		{
			name:  "missing_pause",
			lines: []check.LogLine{resumeOK},
			want:  false,
		},
		{
			name:  "missing_resume",
			lines: []check.LogLine{pauseOK},
			want:  false,
		},
		{
			name:  "duplicate_pause",
			lines: []check.LogLine{pauseOK, pauseOK, resumeOK},
			want:  false,
		},
		{
			name:  "duplicate_resume",
			lines: []check.LogLine{pauseOK, resumeOK, resumeOK},
			want:  false,
		},
		{
			name:  "wrong_role_names_pause",
			lines: []check.LogLine{auditLine("audit", "PAUSE BACKGROUND", `["reader"]`, "0123456789abcdef0123456789abcdef"), resumeOK},
			want:  false,
		},
		{
			name:  "extra_role_names_resume",
			lines: []check.LogLine{pauseOK, auditLine("audit", "RESUME BACKGROUND", `["admin","reader"]`, "fedcba9876543210fedcba9876543210")},
			want:  false,
		},
		{
			name:  "empty_role_names_pause",
			lines: []check.LogLine{auditLine("audit", "PAUSE BACKGROUND", `[]`, "0123456789abcdef0123456789abcdef"), resumeOK},
			want:  false,
		},
		{
			name:  "empty_trace_id_pause",
			lines: []check.LogLine{auditLine("audit", "PAUSE BACKGROUND", `["admin"]`, ""), resumeOK},
			want:  false,
		},
		{
			name:  "empty_trace_id_resume",
			lines: []check.LogLine{pauseOK, auditLine("audit", "RESUME BACKGROUND", `["admin"]`, "")},
			want:  false,
		},
		{
			name:  "missing_trace_id_field",
			lines: []check.LogLine{pauseOK, {Level: "info", Event: "audit", Text: `{"event":"audit","statement":"RESUME BACKGROUND","role_names":["admin"]}`}},
			want:  false,
		},
		{
			name:  "wrong_log_event",
			lines: []check.LogLine{auditLine("info", "PAUSE BACKGROUND", `["admin"]`, "0123456789abcdef0123456789abcdef"), resumeOK},
			want:  false,
		},
		{
			name:  "mismatched_json_event",
			lines: []check.LogLine{{Level: "info", Event: "audit", Text: `{"event":"other","statement":"PAUSE BACKGROUND","role_names":["admin"],"trace_id":"0123456789abcdef0123456789abcdef"}`}, resumeOK},
			want:  false,
		},
		{
			name:  "malformed_json",
			lines: []check.LogLine{{Level: "info", Event: "audit", Text: `{not-json`}, resumeOK},
			want:  false,
		},
		{
			name:  "valid_pair_plus_invalid_extra_pause",
			lines: []check.LogLine{pauseOK, resumeOK, auditLine("audit", "PAUSE BACKGROUND", `["reader"]`, "")},
			want:  false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := checkControlBackgroundAuditLines(tc.lines); got != tc.want {
				t.Fatalf("checkControlBackgroundAuditLines(%s) = %t, want %t", tc.name, got, tc.want)
			}
		})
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

type reasonCodeHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	code   connect.Code
	reason string
}

func (h reasonCodeHandler) ExecuteTx(context.Context, *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	ce := connect.NewError(h.code, "reason test error")
	detail, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: h.reason})
	if err != nil {
		return nil, err
	}
	return nil, ce.WithDetail(detail)
}

func TestOutcomeOfIssuerKeysUnavailable(t *testing.T) {
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, reasonCodeHandler{
		code:   connect.CodeUnavailable,
		reason: reasons.IssuerKeysUnavailable.Reason(),
	})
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
		t.Fatalf("outcomeOf(ISSUER_KEYS_UNAVAILABLE) error = %v", oerr)
	}
	if got != history.Fail || gotCode != connect.CodeUnavailable.String() || gotReason != reasons.IssuerKeysUnavailable.Reason() {
		t.Fatalf("outcomeOf(ISSUER_KEYS_UNAVAILABLE) = (%s, %q, %q), want (%s, %q, %q)",
			got, gotCode, gotReason, history.Fail, connect.CodeUnavailable.String(), reasons.IssuerKeysUnavailable.Reason())
	}
}

func TestCheckServerRunDetectsTokenLeaksInAllSurfaces(t *testing.T) {
	hasEL1 := func(vs []history.Violation, substr string) bool {
		for _, v := range vs {
			if v.Invariant == "EL-1" && strings.Contains(v.Message, substr) {
				return true
			}
		}
		return false
	}
	mkDir := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "data", serverWALDir), 0o755); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	// Case 1: token planted in res.History (before Keep writes history.jsonl).
	dir1 := mkDir(t)
	res1 := &Result{
		Seed:     1,
		LogLayer: ServerLogLayer,
		Scenes:   check.Scenes{},
		History: []history.Event{{
			Index: 0,
			Kind: history.InvokeRequestEvent{
				Request: history.Request{
					Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 'osmia_tok_HISTLEAK'"}},
				},
			},
		}},
	}
	if err := checkServerRun(t.Context(), dir1, filepath.Join(dir1, "data"), res1, false, false, workload.LifeEnds{}, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout()); err != nil {
		t.Fatalf("checkServerRun (history leak): %v", err)
	}
	if !hasEL1(res1.Violations, `history "`) {
		t.Fatalf("history token leak not detected; violations = %+v", res1.Violations)
	}

	// Case 2: token planted in a file inside dir.
	dir2 := mkDir(t)
	if err := os.WriteFile(filepath.Join(dir2, "life-0.spec.json"), []byte(`{"leak":"osmia_tok_DIRLEAK"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	res2 := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	if err := checkServerRun(t.Context(), dir2, filepath.Join(dir2, "data"), res2, false, false, workload.LifeEnds{}, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout()); err != nil {
		t.Fatalf("checkServerRun (dir leak): %v", err)
	}
	if !hasEL1(res2.Violations, "life-0.spec.json") {
		t.Fatalf("dir file token leak not detected; violations = %+v", res2.Violations)
	}

	// Case 3: token planted in logLines.
	dir3 := mkDir(t)
	res3 := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	logs := []check.LogLine{{Event: "audit", Text: `{"event":"audit","statement":"osmia_tok_LOGLEAK"}`}}
	if err := checkServerRun(t.Context(), dir3, filepath.Join(dir3, "data"), res3, false, false, workload.LifeEnds{}, logs, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout()); err != nil {
		t.Fatalf("checkServerRun (log leak): %v", err)
	}
	if !hasEL1(res3.Violations, `the server log line 0 (event "audit") holds osmia_tok_`) {
		t.Fatalf("log token leak not detected via surfaces.Logs; violations = %+v", res3.Violations)
	}
	if !slices.ContainsFunc(res3.Violations, func(v history.Violation) bool {
		return v.Invariant == "EL-1" && strings.HasSuffix(v.Message, `the server log line 0 (event "audit") holds osmia_tok_`)
	}) {
		t.Fatalf("CheckTokenLeaks(surfaces.Logs) did not report exact log leak; violations = %+v", res3.Violations)
	}

	// Case 4: token planted in res.Consumes.
	dir4 := mkDir(t)
	res4 := &Result{
		Seed:     1,
		LogLayer: ServerLogLayer,
		Scenes:   check.Scenes{},
		Consumes: []history.ConsumeRecord{{
			Index:    0,
			Kind:     history.ConsumeDisconnect,
			Consumer: "c_osmia_tok_CONSUMELEAK",
		}},
	}
	if err := checkServerRun(t.Context(), dir4, filepath.Join(dir4, "data"), res4, false, false, workload.LifeEnds{}, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout()); err != nil {
		t.Fatalf("checkServerRun (consumes leak): %v", err)
	}
	if !hasEL1(res4.Violations, `consumes "`) {
		t.Fatalf("consumes token leak not detected; violations = %+v", res4.Violations)
	}

	// Case 5: token planted in a committed WAL entry (scanned via surfaces.Commits).
	dir5 := mkDir(t)
	walDir := filepath.Join(dir5, "data", serverWALDir)
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open commitlog: %v", err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("commitlog shard: %v", err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: ids.StampOf(time.Unix(1000, 0).UTC()),
		Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("k"), Value: []byte("osmia_tok_COMMITLEAK")}},
	})
	if err != nil {
		_ = cl.Close()
		t.Fatalf("EncodeEntry: %v", err)
	}
	res, err := sh.Append(t.Context(), data)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("Append: %v", err)
	}
	var tk logentry.Ticket
	switch v := res.(type) {
	case logentry.Accepted:
		tk = v.Ticket
	case logentry.Full:
		_ = cl.Close()
		t.Fatalf("Append returned Full; expected Accepted")
	default:
		_ = cl.Close()
		t.Fatalf("Append returned unexpected result %T", res)
	}
	if err := sh.WaitCommitted(t.Context(), tk); err != nil {
		_ = cl.Close()
		t.Fatalf("WaitCommitted: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close commitlog: %v", err)
	}
	res5 := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	if err := checkServerRun(t.Context(), dir5, filepath.Join(dir5, "data"), res5, false, false, workload.LifeEnds{}, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout()); err != nil {
		t.Fatalf("checkServerRun (commits leak): %v", err)
	}
	if !hasEL1(res5.Violations, `commits "`) {
		t.Fatalf("commits token leak not detected via surfaces.Commits; violations = %+v", res5.Violations)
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

func TestAuthGrantRenamePassesTX2AndOP1(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run real server grant+rename test")
	}
	const (
		seed     Seed = 1
		roleName      = "auth_rename_role"
		srcTable      = "auth_rename_src"
		dstTable      = "auth_rename_dst"
	)
	ddlOp := func(marker int64, sql string) workload.TxOp {
		return workload.TxOp{
			Tenant:           "",
			FenceToken:       "",
			MinLatestCatalog: false,
			Planned:          false,
			Body: workload.ExecuteTxBody{
				Mode:        workload.BatchReadWrite(),
				Steps:       []history.Step{{SQL: sql}},
				Emits:       nil,
				Settlements: nil,
				Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(marker), TTLSeconds: 0}),
				Limit:       0,
				Cut:         opt.None[workload.BatchCut](),
				Sched:       opt.None[workload.SchedFill](),
			},
		}
	}
	dir := t.TempDir()
	run := serverRun{
		seed:     seed,
		authSeed: opt.Some(uint64(seed)),
		serial:   false,
		waits:    true,
		lives:    []serverLife{{}},
		restart: func(ctx context.Context, s scriptServer, life int) error {
			ops := []workload.TxOp{
				ddlOp(authRunMarkers+10, "CREATE TABLE "+srcTable+" (k INT64, PRIMARY KEY (k))"),
				ddlOp(authRunMarkers+11, "CREATE ROLE "+roleName),
				ddlOp(authRunMarkers+12, "GRANT SELECT ON TABLE "+srcTable+" TO "+roleName),
				ddlOp(authRunMarkers+13, "ALTER TABLE "+srcTable+" RENAME TO "+dstTable),
			}
			return sendAll(ctx, s.addr, history.EntryGRPC, s.auth, life, s.worker, ops, s.rec)
		},
	}
	res := &Result{Seed: seed, LogLayer: ServerLogLayer}
	if _, err := runServerRun(t.Context(), run, dir, res); err != nil {
		t.Fatalf("runServerRun: %v", err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("grant+rename run produced %d violations: %+v", len(res.Violations), res.Violations)
	}
	var sawGrantMove bool
	for _, cm := range res.Commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			t.Fatalf("DecodeEntry(LSN %d): %v", cm.LSN, err)
		}
		var hasGrantDel, hasGrantPut bool
		for _, m := range e.Mutations {
			switch m := m.(type) {
			case logentry.TableDelete:
				if bytes.HasPrefix(m.Key, keys.Grant.Tag()) {
					hasGrantDel = true
				}
			case logentry.TablePut:
				if bytes.HasPrefix(m.Key, keys.Grant.Tag()) {
					hasGrantPut = true
				}
			}
		}
		if hasGrantDel && hasGrantPut {
			sawGrantMove = true
			break
		}
	}
	if !sawGrantMove {
		t.Fatalf("expected committed rename entry with both 0x0e delete and put")
	}
}

func TestAuthTokenLifecyclePassesTX2AndOP1(t *testing.T) {
	if !*processesFlag {
		t.Skip("pass -processes to run real server token lifecycle test")
	}
	const (
		seed     Seed = 1
		roleName      = "auth_tok_role"
		tokA          = "auth_tok_a"
		tokTT         = "auth_tok_tt"
	)
	shaHex := func(label string) string {
		sum := sha256.Sum256([]byte(label))
		return hex.EncodeToString(sum[:])
	}
	ddlBatch := func(marker int64, sqls ...string) workload.TxOp {
		steps := make([]history.Step, len(sqls))
		for i, sql := range sqls {
			steps[i] = history.Step{SQL: sql}
		}
		return workload.TxOp{
			Tenant:           "",
			FenceToken:       "",
			MinLatestCatalog: false,
			Planned:          false,
			Body: workload.ExecuteTxBody{
				Mode:        workload.BatchReadWrite(),
				Steps:       steps,
				Emits:       nil,
				Settlements: nil,
				Idempotency: opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(marker), TTLSeconds: 0}),
				Limit:       0,
				Cut:         opt.None[workload.BatchCut](),
				Sched:       opt.None[workload.SchedFill](),
			},
		}
	}
	d1 := shaHex("auth-token-lifecycle-1")
	d2 := shaHex("auth-token-lifecycle-2")
	d3 := shaHex("auth-token-lifecycle-3")
	d4 := shaHex("auth-token-lifecycle-4")
	d5 := shaHex("auth-token-lifecycle-5")
	dir := t.TempDir()
	run := serverRun{
		seed:     seed,
		authSeed: opt.Some(uint64(seed)),
		serial:   false,
		waits:    true,
		lives:    []serverLife{{}},
		restart: func(ctx context.Context, s scriptServer, life int) error {
			ops := []workload.TxOp{
				ddlBatch(authRunMarkers+20, "CREATE ROLE "+roleName),
				ddlBatch(authRunMarkers+21, "CREATE TOKEN "+tokA+" SET role = '"+roleName+"', sha256 = '"+d1+"'"),
				ddlBatch(authRunMarkers+22, "CREATE TOKEN IF NOT EXISTS "+tokA+" SET role = '"+roleName+"', sha256 = '"+d5+"'"),
				ddlBatch(authRunMarkers+23, "ALTER TOKEN "+tokA+" SET sha256 = '"+d2+"'"),
				ddlBatch(authRunMarkers+24, "DROP TOKEN "+tokA),
				ddlBatch(authRunMarkers+25,
					"CREATE TOKEN "+tokTT+" SET role = '"+roleName+"', sha256 = '"+d3+"'",
					"DROP TOKEN "+tokTT,
					"CREATE TOKEN "+tokTT+" SET role = '"+roleName+"', sha256 = '"+d4+"'",
					"DROP TOKEN "+tokTT,
				),
			}
			return sendAll(ctx, s.addr, history.EntryGRPC, s.auth, life, s.worker, ops, s.rec)
		},
	}
	res := &Result{Seed: seed, LogLayer: ServerLogLayer}
	if _, err := runServerRun(t.Context(), run, dir, res); err != nil {
		t.Fatalf("runServerRun: %v", err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("token lifecycle run produced %d violations: %+v", len(res.Violations), res.Violations)
	}
	var sawCreateWithCounter, sawAlter, sawDrop, sawDoubleCreateDrop bool
	for _, cm := range res.Commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			t.Fatalf("DecodeEntry(LSN %d): %v", cm.LSN, err)
		}
		var hasCounter bool
		var tokPut, tokDel, hashPut, hashDel int
		for _, m := range e.Mutations {
			switch m := m.(type) {
			case logentry.TablePut:
				switch {
				case bytes.HasPrefix(m.Key, keys.IdCounter.Tag()):
					hasCounter = true
				case bytes.HasPrefix(m.Key, keys.Token.Tag()):
					tokPut++
				case bytes.HasPrefix(m.Key, keys.TokenHash.Tag()):
					hashPut++
				}
			case logentry.TableDelete:
				switch {
				case bytes.HasPrefix(m.Key, keys.Token.Tag()):
					tokDel++
				case bytes.HasPrefix(m.Key, keys.TokenHash.Tag()):
					hashDel++
				}
			}
		}
		if hasCounter && tokPut == 1 && hashPut == 1 && tokDel == 0 && hashDel == 0 {
			sawCreateWithCounter = true
		}
		if tokPut == 1 && hashPut == 1 && tokDel == 0 && hashDel == 1 {
			sawAlter = true
		}
		if tokPut == 0 && hashPut == 0 && tokDel == 1 && hashDel == 1 {
			sawDrop = true
		}
		if hasCounter && tokPut == 0 && hashPut == 0 && tokDel == 2 && hashDel == 2 {
			sawDoubleCreateDrop = true
		}
	}
	if !sawCreateWithCounter || !sawAlter || !sawDrop || !sawDoubleCreateDrop {
		t.Fatalf("missing expected token commits: createWithCounter=%t alter=%t drop=%t doubleCreateDrop=%t",
			sawCreateWithCounter, sawAlter, sawDrop, sawDoubleCreateDrop)
	}
}
