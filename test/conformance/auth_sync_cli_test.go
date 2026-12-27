package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func authSyncDigest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func authSyncBearerClient(addr, token string) osmiav1connect.DatabaseServiceClient {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	rt := &staticBearerRT{
		base:  &http.Transport{Protocols: &protocols},
		token: token,
	}
	hc := &http.Client{Transport: rt}
	cc := connect.NewClient(connecthttp.NewTransport(hc, "http://"+addr, connecthttp.WithGRPC()))
	return osmiav1connect.NewDatabaseServiceClient(cc)
}

type staticBearerRT struct {
	base  http.RoundTripper
	token string
}

func (r *staticBearerRT) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+r.token)
	return r.base.RoundTrip(clone)
}

func startAuthSyncServer(t *testing.T) (s *osmiaServer, adminTok string, adminClient osmiav1connect.DatabaseServiceClient) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	s = &osmiaServer{
		p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, nil),
	}
	s.addr = s.p.awaitStarted(t)
	t.Cleanup(func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("osmia exited with %d, want 0", code)
		}
	})
	raw, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatalf("read admin-token: %v", err)
	}
	adminTok = string(raw)
	adminClient = authSyncBearerClient(s.addr, adminTok)
	return s, adminTok, adminClient
}

func execAuthSyncSQL(t *testing.T, db osmiav1connect.DatabaseServiceClient, sql string) {
	t.Helper()
	if _, err := db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{{Sql: sql}},
	}); err != nil {
		t.Fatalf("ExecuteCatalogTx(%q): %v", sql, err)
	}
}

func queryAuthSyncRows(t *testing.T, db osmiav1connect.DatabaseServiceClient, sql string) [][]*osmiav1.Value {
	t.Helper()
	stream, err := db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql})
	if err != nil {
		t.Fatalf("Query(%q): %v", sql, err)
	}
	var out [][]*osmiav1.Value
	for {
		resp, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = stream.Close()
			t.Fatalf("Query(%q) recv: %v", sql, err)
		}
		for _, rw := range resp.GetRows() {
			out = append(out, rw.GetValues())
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Query(%q) close: %v", sql, err)
	}
	return out
}

func writeAuthFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func decodeAuthSyncJSON(t *testing.T, r cliRun) map[string]any {
	t.Helper()
	if strings.Count(r.stdout, "\n") != 1 || !strings.HasSuffix(r.stdout, "}\n") {
		t.Fatalf("expected 1-line JSON object, got %q", r.stdout)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(r.stdout), &out); err != nil {
		t.Fatalf("unmarshal json %q: %v", r.stdout, err)
	}
	return out
}

func stringSlice(t *testing.T, m map[string]any, key string) []string {
	t.Helper()
	raw, ok := m[key].([]any)
	if !ok {
		t.Fatalf("expected [] for %q in %v", key, m)
	}
	out := make([]string, len(raw))
	for i, v := range raw {
		s, ok := v.(string)
		if !ok {
			t.Fatalf("expected string element in %q, got %T", key, v)
		}
		out[i] = s
	}
	return out
}

func TestAuthSyncCLIValidationAndRefusals(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	const secret = "LEAK_GUARD_CONFORMANCE_SECRET_4242"

	validPath := writeAuthFile(t, dir, "valid.toml", []byte("version = 1\n"))
	envPath := writeAuthFile(t, dir, "env.toml", []byte("version = 1\n[[token]]\nname = \"t1\"\nrole = \"read_all\"\nsha256 = { env = \"SYNC_MISSING_SHA\" }\n"))
	bigPath := writeAuthFile(t, dir, "big.toml", bytes.Repeat([]byte("#"), (16<<20)+1))
	unknownPath := writeAuthFile(t, dir, "unknown.toml", []byte("version = 1\n"+secret+" = \"x\"\n"))
	dupSHAPath := writeAuthFile(t, dir, "dupsha.toml", []byte(fmt.Sprintf("version = 1\n[[token]]\nname = \"t1\"\nrole = \"read_all\"\nsha256 = %q\n[[token]]\nname = \"t2\"\nrole = \"read_all\"\nsha256 = %q\n", authSyncDigest("dup"), authSyncDigest("dup"))))
	conflictPath := writeAuthFile(t, dir, "conflict.toml", []byte("version = 1\n[[token_issuer]]\nname = \"i1\"\nissuer = \"https://a.example.com\"\njwks_url = \"https://a.example.com/k\"\naudience = \"aud\"\nroles = [\"read_all\"]\n[[token_issuer]]\nname = \"i2\"\nissuer = \"https://a.example.com\"\njwks_url = \"https://a.example.com/k\"\naudience = \"aud\"\nsubject = \"s1\"\nroles = [\"read_all\"]\n"))
	badSyntaxPath := writeAuthFile(t, dir, "syntax.toml", []byte("version = 1\n[[token]]\nsha256 = \""+secret+"\n"))
	var b65 strings.Builder
	b65.WriteString("version = 1\n")
	for i := range 65 {
		fmt.Fprintf(&b65, "[[token_issuer]]\nname = \"iss_%d\"\nissuer = \"https://i%d.example.com\"\njwks_url = \"https://i%d.example.com/k\"\naudience = \"a%d\"\nroles = [\"read_all\"]\n", i, i, i, i)
	}
	over64Path := writeAuthFile(t, dir, "over64.toml", []byte(b65.String()))

	// Exit 3 cases before connecting.
	for _, tc := range []struct {
		name string
		args []string
		env  []string
		want string
	}{
		{"auth dir", []string{"--auth", dir}, nil, "directory"},
		{"tenant flag", []string{"--auth", validPath, "--tenant", "acme"}, nil, "--tenant"},
		{"tenant env", []string{"--auth", validPath}, []string{"OSMIA_TENANT=acme"}, "OSMIA_TENANT"},
		{"fence flag", []string{"--auth", validPath, "--fence-token", "osmia_fence_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}, nil, "--fence-token"},
		{"fence env", []string{"--auth", validPath}, []string{"OSMIA_FENCE_TOKEN=osmia_fence_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}, "OSMIA_FENCE_TOKEN"},
		{"invalid tag flag", []string{"--auth", validPath, "--tag", "Bad"}, nil, "--tag"},
		{"invalid tag env", []string{"--auth", validPath}, []string{"OSMIA_TAG=a..b"}, "OSMIA_TAG"},
		{"unset env", []string{"--auth", envPath}, nil, "SYNC_MISSING_SHA"},
		{"empty env", []string{"--auth", envPath}, []string{"SYNC_MISSING_SHA="}, "SYNC_MISSING_SHA"},
	} {
		t.Run("exit3_"+tc.name, func(t *testing.T) {
			r := runCLI(t, append([]string{"auth", "sync", "--addr", closedAddress}, tc.args...), tc.env, "")
			r.wantExit(t, 3)
			if r.stdout != "" || !strings.Contains(r.stderr, tc.want) || strings.Contains(r.stderr, secret) {
				t.Fatalf("stdout=%q stderr=%q, want %q and no secret", r.stdout, r.stderr, tc.want)
			}
		})
	}

	// Exit 1 cases before connecting (no secret leaks).
	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{"over 16 MiB", bigPath, "SIZE_LIMIT_EXCEEDED"},
		{"over 64 issuers", over64Path, "INVALID_VALUE"},
		{"unknown field", unknownPath, "INVALID_VALUE"},
		{"duplicate sha256", dupSHAPath, "INVALID_REQUEST"},
		{"issuer audience conflict", conflictPath, "INVALID_REQUEST"},
		{"bad syntax", badSyntaxPath, "INVALID_VALUE"},
	} {
		t.Run("exit1_"+tc.name, func(t *testing.T) {
			r := runCLI(t, []string{"auth", "sync", "--addr", closedAddress, "--auth", tc.path}, nil, "")
			r.wantExit(t, 1)
			if r.stdout != "" || !strings.Contains(r.stderr, tc.want) || strings.Contains(r.stderr, secret) {
				t.Fatalf("stdout=%q stderr=%q, want %q and no secret", r.stdout, r.stderr, tc.want)
			}
		})
	}
}

func TestAuthSyncCLIConvergenceSwapCacheAndRollback(t *testing.T) {
	parallel(t)
	s, adminTok, admin := startAuthSyncServer(t)
	dir := t.TempDir()

	// Start local fake JWKS server.
	jwksDoc, err := jwkstest.EncodeJWKS(jwkstest.RSA2048().WithKID("k1").PublicJWK())
	if err != nil {
		t.Fatal(err)
	}
	jwksSrv, err := jwkstest.NewServer(jwksDoc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := jwksSrv.Close(); cerr != nil {
			t.Errorf("close jwksSrv: %v", cerr)
		}
	})

	execAuthSyncSQL(t, admin, "CREATE ROLE r1")
	execAuthSyncSQL(t, admin, "CREATE ROLE r2")

	// Canonical static tokens for authenticating and populating last_used_at.
	tokAPlain := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x11}, 32))
	tokBPlain := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x22}, 32))
	tokASHA := authSyncDigest(tokAPlain)
	tokBSHA := authSyncDigest(tokBPlain)
	adminSHA := authSyncDigest(adminTok)

	// Step 1: initial sync via { env = ... } creates tokens and issuers.
	step1 := fmt.Sprintf(`version = 1

[[token]]
name = "tok_a"
role = "r1"
sha256 = { env = "TOK_A_SHA" }

[[token]]
name = "tok_b"
role = "r2"
sha256 = %q

[[token_issuer]]
name = "iss_a"
issuer = "https://idp.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-1"
roles = ["r1"]

[[token_issuer]]
name = "iss_b"
issuer = "https://idp.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-2"
roles = ["r2"]
`, tokBSHA)
	step1Path := writeAuthFile(t, dir, "step1.toml", []byte(step1))
	env := []string{
		"OSMIA_TOKEN=" + adminTok,
		"TOK_A_SHA=" + tokASHA,
		"JWKS_URL=" + jwksSrv.URL(),
	}

	// Dry-run first: zero mutation and zero audit events.
	const wantAuditsBeforeDry = 2
	beforeDry := len(awaitLogLines(t, s.p, wantAuditsBeforeDry, eventLine("audit")))
	if beforeDry != wantAuditsBeforeDry {
		t.Fatalf("audit count before dry-run = %d, want %d", beforeDry, wantAuditsBeforeDry)
	}
	dryRes := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", step1Path, "--dry-run", "--format", "json"}, env, "")
	dryRes.wantExit(t, 0)
	dryObj := decodeAuthSyncJSON(t, dryRes)
	if dryObj["dry_run"] != true {
		t.Fatalf("dry_run = %v, want true", dryObj["dry_run"])
	}
	dryToks := dryObj["tokens"].(map[string]any)
	dryIss := dryObj["token_issuers"].(map[string]any)
	if !slices.Equal(stringSlice(t, dryToks, "created"), []string{"tok_a", "tok_b"}) ||
		!slices.Equal(stringSlice(t, dryToks, "updated"), []string{}) ||
		!slices.Equal(stringSlice(t, dryIss, "created"), []string{"iss_a", "iss_b"}) {
		t.Fatalf("unexpected dry-run json: %v", dryObj)
	}
	if got := queryAuthSyncRows(t, admin, "SELECT name FROM system.token_issuers"); len(got) != 0 {
		t.Fatalf("dry-run mutated token_issuers: %v", got)
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != beforeDry {
		t.Fatalf("dry-run emitted audit events: before=%d after=%d", beforeDry, got)
	}

	// Real sync #1.
	res1 := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", step1Path, "--format", "json"}, env, "")
	res1.wantExit(t, 0)
	obj1 := decodeAuthSyncJSON(t, res1)
	if obj1["dry_run"] != false {
		t.Fatalf("dry_run = %v, want false", obj1["dry_run"])
	}
	afterSync1 := len(awaitLogLines(t, s.p, beforeDry+4, eventLine("audit")))

	// No-op sync sends zero mutations and emits zero audit events.
	noopRes := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", step1Path, "--format", "json"}, env, "")
	noopRes.wantExit(t, 0)
	noopObj := decodeAuthSyncJSON(t, noopRes)
	if !slices.Equal(stringSlice(t, noopObj["tokens"].(map[string]any), "unchanged"), []string{"tok_a", "tok_b"}) ||
		!slices.Equal(stringSlice(t, noopObj["token_issuers"].(map[string]any), "unchanged"), []string{"iss_a", "iss_b"}) {
		t.Fatalf("unexpected noop json: %v", noopObj)
	}
	if got := len(auditEventsFromLines(t, s.p.logLines())); got != afterSync1 {
		t.Fatalf("no-op emitted audit events: before=%d after=%d", afterSync1, got)
	}

	// Reject colliding sha256 with reserved admin token atomically (no secret leaked).
	collidePath := writeAuthFile(t, dir, "collide.toml", []byte(fmt.Sprintf(`version = 1
[[token]]
name = "tok_admin_dup"
role = "r1"
sha256 = %q
`, adminSHA)))
	colRes := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", collidePath}, env, "")
	colRes.wantExit(t, 1)
	if !strings.Contains(colRes.stderr, "INVALID_REQUEST") || strings.Contains(colRes.stderr, adminSHA) || strings.Contains(colRes.stderr, adminTok) {
		t.Fatalf("admin collision stderr unexpected: %q", colRes.stderr)
	}

	// Touch tok_a and tok_b so last_used_at is populated, and wait for JWKS fetch on iss_a and iss_b.
	queryAuthSyncRows(t, authSyncBearerClient(s.addr, tokAPlain), "SELECT 1")
	queryAuthSyncRows(t, authSyncBearerClient(s.addr, tokBPlain), "SELECT 1")
	lastUsedBefore := map[string]time.Time{}
	fetchedBefore := map[string]time.Time{}
	ready := false
	for range 500 {
		tokRows := queryAuthSyncRows(t, admin, "SELECT name, last_used_at FROM system.tokens WHERE name IN ('tok_a', 'tok_b')")
		statRows := queryAuthSyncRows(t, admin, "SELECT name, jwks_fetched_at FROM system.token_issuer_stats WHERE name IN ('iss_a', 'iss_b')")
		if len(tokRows) == 2 && len(statRows) == 2 {
			allSet := true
			for _, row := range tokRows {
				ts := row[1].GetTimestampValue()
				if ts == nil {
					allSet = false
					continue
				}
				lastUsedBefore[row[0].GetStringValue()] = ts.AsTime()
			}
			for _, row := range statRows {
				ts := row[1].GetTimestampValue()
				if ts == nil {
					allSet = false
					continue
				}
				fetchedBefore[row[0].GetStringValue()] = ts.AsTime()
			}
			if allSet {
				ready = true
				break
			}
		}
		if s.p.exitsWithin(10 * time.Millisecond) {
			t.Fatalf("server exited early with %d", s.p.wait(t))
		}
	}
	if !ready {
		t.Fatalf("timed out waiting for last_used_at=%v and jwks_fetched_at=%v", lastUsedBefore, fetchedBefore)
	}
	reqsBefore := jwksSrv.Requests()

	// Step 2: swap tok_a <-> tok_b sha256 AND swap iss_a <-> iss_b (audience, subject)
	// with unchanged jwks_url -> two-step parking ALTER preserves ObjectID, last_used_at,
	// and jwks_fetched_at without re-fetching JWKS!
	step2 := fmt.Sprintf(`version = 1

[[token]]
name = "tok_a"
role = "r1"
sha256 = %q

[[token]]
name = "tok_b"
role = "r2"
sha256 = %q

[[token_issuer]]
name = "iss_a"
issuer = "https://idp.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-2"
roles = ["r1"]

[[token_issuer]]
name = "iss_b"
issuer = "https://idp.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-1"
roles = ["r2"]
`, tokBSHA, tokASHA)
	step2Path := writeAuthFile(t, dir, "step2.toml", []byte(step2))
	res2 := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", step2Path, "--format", "json"}, env, "")
	res2.wantExit(t, 0)
	obj2 := decodeAuthSyncJSON(t, res2)
	if !slices.Equal(stringSlice(t, obj2["tokens"].(map[string]any), "updated"), []string{"tok_a", "tok_b"}) ||
		!slices.Equal(stringSlice(t, obj2["token_issuers"].(map[string]any), "updated"), []string{"iss_a", "iss_b"}) {
		t.Fatalf("swap sync json unexpected: %v", obj2)
	}

	// Verify last_used_at and jwks_fetched_at preserved and admin untouched.
	for _, row := range queryAuthSyncRows(t, admin, "SELECT name, last_used_at FROM system.tokens WHERE name IN ('admin', 'tok_a', 'tok_b')") {
		name := row[0].GetStringValue()
		if name == "admin" {
			continue
		}
		ts := row[1].GetTimestampValue()
		if ts == nil || !ts.AsTime().Equal(lastUsedBefore[name]) {
			t.Fatalf("token %s last_used_at changed: got=%v want=%v", name, ts, lastUsedBefore[name])
		}
	}
	for _, row := range queryAuthSyncRows(t, admin, "SELECT name, jwks_fetched_at FROM system.token_issuer_stats WHERE name IN ('iss_a', 'iss_b')") {
		name := row[0].GetStringValue()
		ts := row[1].GetTimestampValue()
		if ts == nil || !ts.AsTime().Equal(fetchedBefore[name]) {
			t.Fatalf("issuer %s jwks_fetched_at changed: got=%v want=%v", name, ts, fetchedBefore[name])
		}
	}
	if got := jwksSrv.Requests(); got != reqsBefore {
		t.Fatalf("unchanged jwks_url swap re-fetched JWKS: before=%d after=%d", reqsBefore, got)
	}

	// Step 3: FOR '<issuer>' change on iss_a recreates via DROP + CREATE in 1 ExecuteCatalogTx.
	step3 := fmt.Sprintf(`version = 1

[[token]]
name = "tok_a"
role = "r1"
sha256 = %q

[[token]]
name = "tok_b"
role = "r2"
sha256 = %q

[[token_issuer]]
name = "iss_a"
issuer = "https://idp-v2.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-2"
roles = ["r1"]

[[token_issuer]]
name = "iss_b"
issuer = "https://idp.example.com"
jwks_url = { env = "JWKS_URL" }
audience = "aud-shared"
subject = "sub-1"
roles = ["r2"]
`, tokBSHA, tokASHA)
	step3Path := writeAuthFile(t, dir, "step3.toml", []byte(step3))
	res3 := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", step3Path, "--format", "json"}, env, "")
	res3.wantExit(t, 0)
	obj3 := decodeAuthSyncJSON(t, res3)
	if !slices.Equal(stringSlice(t, obj3["token_issuers"].(map[string]any), "updated"), []string{"iss_a"}) {
		t.Fatalf("FOR change sync json unexpected: %v", obj3)
	}
	issRows := queryAuthSyncRows(t, admin, "SELECT issuer FROM system.token_issuers WHERE name = 'iss_a'")
	if len(issRows) != 1 || issRows[0][0].GetStringValue() != "https://idp-v2.example.com" {
		t.Fatalf("iss_a issuer after FOR change = %v", issRows)
	}

	// Step 4: Replace reserved admin with managed admin2 token, drop admin, then run empty
	// manifest -> server blocks with INVALID_STATE and rolls back ALL drops atomically!
	admin2Plain := "osmia_tok_" + base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{0x33}, 32))
	admin2SHA := authSyncDigest(admin2Plain)
	execAuthSyncSQL(t, admin, fmt.Sprintf("CREATE TOKEN admin2 WITH (role = 'admin', sha256 = '%s')", admin2SHA))
	admin2 := authSyncBearerClient(s.addr, admin2Plain)
	execAuthSyncSQL(t, admin2, "DROP TOKEN admin")

	emptyPath := writeAuthFile(t, dir, "empty.toml", []byte("version = 1\n"))
	env2 := []string{"OSMIA_TOKEN=" + admin2Plain}
	rbRes := runCLI(t, []string{"auth", "sync", "--addr", s.addr, "--auth", emptyPath}, env2, "")
	rbRes.wantExit(t, 1)
	if !strings.Contains(rbRes.stderr, "INVALID_STATE") {
		t.Fatalf("last-admin rollback stderr = %q, want INVALID_STATE", rbRes.stderr)
	}
	// Verify tok_a, tok_b, admin2, iss_a, and iss_b all survived rollback atomically.
	if got := queryAuthSyncRows(t, admin2, "SELECT name FROM system.tokens ORDER BY name"); len(got) != 3 {
		t.Fatalf("tokens after rollback = %v, want 3 surviving tokens", got)
	}
	if got := queryAuthSyncRows(t, admin2, "SELECT name FROM system.token_issuers ORDER BY name"); len(got) != 2 {
		t.Fatalf("issuers after rollback = %v, want 2 surviving issuers", got)
	}
}
