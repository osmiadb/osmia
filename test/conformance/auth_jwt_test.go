package conformance

import (
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func newBearerJSONClient(t *testing.T, s *osmiaServer, token string) *client {
	t.Helper()
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	t.Cleanup(tr.CloseIdleConnections)
	hc := &http.Client{Transport: headerTransport{
		base:   tr,
		header: http.Header{"Authorization": {"Bearer " + token}},
	}}
	cc := connect.NewClient(connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithProtoJSON(), connecthttp.WithReadMaxBytes(clientReadMaxBytes)))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), srv: s, mode: sendBatch}
}

func startJWKSServer(t *testing.T, tls bool, body []byte) *jwkstest.Server {
	t.Helper()
	var (
		srv *jwkstest.Server
		err error
	)
	if tls {
		srv, err = jwkstest.NewTLSServer(body)
	} else {
		srv, err = jwkstest.NewServer(body)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cerr := srv.Close(); cerr != nil {
			t.Errorf("jwkstest Close: %v", cerr)
		}
	})
	return srv
}

func mustEncodeJWKS(t *testing.T, docs ...jwkstest.JWK) []byte {
	t.Helper()
	raw, err := jwkstest.EncodeJWKS(docs...)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func mustSignJWT(t *testing.T, key jwkstest.SigningKey, alg, kid string, claims map[string]any) string {
	t.Helper()
	hdr := map[string]any{"alg": alg}
	if kid != "" {
		hdr["kid"] = kid
	}
	return mustSignJWTWithHeader(t, key, alg, hdr, claims)
}

func mustSignJWTWithHeader(t *testing.T, key jwkstest.SigningKey, alg string, hdr, claims map[string]any) string {
	t.Helper()
	hb, err := json.Marshal(hdr)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	tok, err := jwkstest.SignJWT(key, alg, hb, pb)
	if err != nil {
		t.Fatalf("SignJWT(%s): %v", alg, err)
	}
	return tok
}

func mustRawJWT(t *testing.T, hdr, payload map[string]any, sig []byte) string {
	t.Helper()
	hb, err := json.Marshal(hdr)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(hb) + "." +
		base64.RawURLEncoding.EncodeToString(pb) + "." +
		base64.RawURLEncoding.EncodeToString(sig)
}

func startControlledWithEnv(t *testing.T, args, extraEnv []string) (*process, func(req string)) {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	ln, path := listenControl(t)
	env := append([]string{controlEnv + "=" + path}, extraEnv...)
	p := startOsmiaTest(t, args, env)
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() { _ = conn.Close() })
	var askBuf [4096]byte
	return p, func(req string) {
		t.Helper()
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		var line []byte
		for {
			n, err := conn.Read(askBuf[:])
			if err != nil {
				t.Fatalf("read response to %s: %v", req, err)
			}
			line = append(line, askBuf[:n]...)
			if len(line) > 0 && line[len(line)-1] == '\n' {
				break
			}
		}
		var resp map[string]any
		if err := json.Unmarshal(line, &resp); err != nil {
			t.Fatalf("decode response to %s: %v", req, err)
		}
		if resp["error"] != nil {
			t.Fatalf("%s failed: %v", req, resp["error"])
		}
	}
}

func scrapeAuthFailure(t *testing.T, s *osmiaServer, adminTok string, cause authfailures.Item) int64 {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+adminTok)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	if res.StatusCode != http.StatusOK {
		_ = res.Body.Close()
		t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(res.Body)
	if cerr := res.Body.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	fam := fams["osmia_auth_failures_total"]
	if fam == nil {
		return 0
	}
	want := cause.Name()
	for _, m := range fam.GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "cause" && lp.GetValue() == want {
				return int64(m.GetCounter().GetValue())
			}
		}
	}
	return 0
}

func queryIssuerStat(t *testing.T, admin *client, issuerName string) (nodeID string, failing bool, fetchedNonNull bool, found bool) {
	t.Helper()
	st, err := admin.db.Query(t.Context(), &osmiav1.QueryRequest{
		Sql: "SELECT node_id, jwks_fetch_failing, jwks_fetched_at IS NOT NULL AS has_fetch FROM system.token_issuer_stats WHERE name = '" + issuerName + "'",
	})
	if err != nil {
		t.Fatalf("query token_issuer_stats: %v", err)
	}
	defer func() { _ = st.Close() }()
	for {
		resp, err := st.Receive()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				t.Fatalf("receive token_issuer_stats: %v", err)
			}
			break
		}
		for _, row := range resp.GetRows() {
			vs := row.GetValues()
			return vs[0].GetStringValue(), vs[1].GetBoolValue(), vs[2].GetBoolValue(), true
		}
	}
	return "", false, false, false
}

func awaitIssuerStat(t *testing.T, p *process, admin *client, issuerName string, wantFailing, wantFetched bool) {
	t.Helper()
	for range 400 {
		nodeID, failing, hasFetch, found := queryIssuerStat(t, admin, issuerName)
		if found && failing == wantFailing && hasFetch == wantFetched {
			if nodeID != "local" {
				t.Fatalf("token_issuer_stats(%s).node_id = %q, want local", issuerName, nodeID)
			}
			return
		}
		if p.exitsWithin(10 * time.Millisecond) {
			t.Fatalf("server exited early with %d while waiting for token_issuer_stats(%s)", p.wait(t), issuerName)
		}
	}
	nodeID, failing, hasFetch, found := queryIssuerStat(t, admin, issuerName)
	t.Fatalf("timeout waiting for token_issuer_stats(%s) failing=%v hasFetch=%v; last=(found=%v node=%q failing=%v hasFetch=%v)",
		issuerName, wantFailing, wantFetched, found, nodeID, failing, hasFetch)
}

func TestAuthJWTAlgorithmsTransportsAndAudit(t *testing.T) {
	parallel(t)
	algKeys := []struct {
		alg string
		kid string
		key jwkstest.SigningKey
	}{
		{"RS256", "rs256", jwkstest.RSA2048().WithKID("rs256").WithAlg("RS256")},
		{"RS384", "rs384", jwkstest.RSA2048().WithKID("rs384").WithAlg("RS384")},
		{"RS512", "rs512", jwkstest.RSA2048().WithKID("rs512").WithAlg("RS512")},
		{"PS256", "ps256", jwkstest.RSA2048().WithKID("ps256").WithAlg("PS256")},
		{"PS384", "ps384", jwkstest.RSA2048().WithKID("ps384").WithAlg("PS384")},
		{"PS512", "ps512", jwkstest.RSA2048().WithKID("ps512").WithAlg("PS512")},
		{"ES256", "es256", jwkstest.P256().WithKID("es256").WithAlg("ES256")},
		{"ES384", "es384", jwkstest.P384().WithKID("es384").WithAlg("ES384")},
		{"ES512", "es512", jwkstest.P521().WithKID("es512").WithAlg("ES512")},
	}
	jwkDocs := make([]jwkstest.JWK, 0, len(algKeys))
	for _, ak := range algKeys {
		jwkDocs = append(jwkDocs, ak.key.PublicJWK())
	}
	tlsSrv := startJWKSServer(t, true, mustEncodeJWKS(t, jwkDocs...))
	httpKey := jwkstest.P256().WithKID("http-es256").WithAlg("ES256")
	httpSrv := startJWKSServer(t, false, mustEncodeJWKS(t, httpKey.PublicJWK()))

	caPath := filepath.Join(t.TempDir(), "jwks-ca.pem")
	if err := os.WriteFile(caPath, tlsSrv.CACertPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "data")
	recordServerConfig(t, configInMemory)
	s := &osmiaServer{
		p: startOsmia(t, []string{"--in-memory", "--data-dir", dir, "--listen", listenAnyPort, "--auth"}, []string{"SSL_CERT_FILE=" + caPath}),
	}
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
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TOKEN ISSUER https_idp FOR 'https://tls-idp.example' WITH (jwks_url = '" + tlsSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin'])"),
			sqlStep("CREATE TOKEN ISSUER http_idp FOR 'https://http-idp.example' WITH (jwks_url = '" + httpSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin'])"),
		},
	}); err != nil {
		t.Fatalf("create issuers: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "https_idp", false, true)
	awaitIssuerStat(t, s.p, admin, "http_idp", false, true)

	now := (clock.Real{}).Now()
	for _, ak := range algKeys {
		tok := mustSignJWTWithHeader(t, ak.key, ak.alg, map[string]any{
			"alg": ak.alg,
			"kid": ak.kid,
			"x5c": []string{"AAAA"},
			"jku": "https://ignored.example/jwks",
		}, map[string]any{
			"iss": "https://tls-idp.example",
			"aud": "osmia",
			"sub": "subj-" + ak.alg,
			"exp": now.Add(5 * time.Minute).Unix(),
		})
		if _, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Errorf("gRPC %s failed: %v", ak.alg, err)
		}
		if _, err := newBearerJSONClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Errorf("HTTP/JSON %s failed: %v", ak.alg, err)
		}
	}

	// Loopback http:// JWKS issuer works and emits audit (token_issuer_name, subject).
	httpTok := mustSignJWT(t, httpKey, "ES256", "http-es256", map[string]any{
		"iss": "https://http-idp.example",
		"aud": "osmia",
		"sub": "audit-subject-99",
		"exp": now.Add(5 * time.Minute).Unix(),
	})
	if _, err := newBearerClient(t, s, httpTok).db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("CREATE ROLE jwt_audited_role")},
	}); err != nil {
		t.Fatalf("HTTP JWT ExecuteCatalogTx: %v", err)
	}
	auditLines := awaitLogLines(t, s.p, 1, func(l outputLine) bool {
		return l.fields["event"] == "audit" && l.fields["token_issuer_name"] == "http_idp"
	})
	if auditLines[0].fields["subject"] != "audit-subject-99" {
		t.Fatalf("audit subject = %v, want audit-subject-99", auditLines[0].fields["subject"])
	}
}

func TestAuthJWTAll15FailureCausesAndStage9AndCooldown(t *testing.T) {
	parallel(t)
	k1 := jwkstest.P256().WithKID("k1").WithAlg("ES256")
	k2 := jwkstest.P256Alt().WithKID("k2").WithAlg("ES256")
	otherKey := jwkstest.P256Alt().WithKID("k1").WithAlg("ES256")
	mainSrv := startJWKSServer(t, false, mustEncodeJWKS(t, k1.PublicJWK()))
	unavailSrv := startJWKSServer(t, false, mustEncodeJWKS(t, k1.PublicJWK()))
	unavailSrv.SetFault(jwkstest.Status(http.StatusInternalServerError))

	dir := t.TempDir()
	p, control := startControlledWithEnv(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"}, nil)
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()

	startTime, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminTok := string(rawAdmin)
	admin := newBearerClient(t, s, adminTok)

	expTokRaw, expTokHex := makeBearerToken(t)
	unknownTokRaw, _ := makeBearerToken(t)
	expiredAt := startTime.UTC().Format(time.RFC3339)

	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE ROLE r_app"),
			sqlStep("CREATE TOKEN exp_tok WITH (role = 'r_app', sha256 = '" + expTokHex + "', expires_at = '" + expiredAt + "')"),
			sqlStep("CREATE TOKEN ISSUER idp_main FOR 'https://idp.example' WITH (jwks_url = '" + mainSrv.URL() + "', audience = 'osmia-main', roles = ARRAY['r_app'], role_claim = 'osmia_roles')"),
			sqlStep("CREATE TOKEN ISSUER idp_pin_a FOR 'https://idp.example' WITH (jwks_url = '" + mainSrv.URL() + "', audience = 'osmia-pin', subject = 'svc-a', roles = ARRAY['monitor'])"),
			sqlStep("CREATE TOKEN ISSUER idp_pin_b FOR 'https://idp.example' WITH (jwks_url = '" + mainSrv.URL() + "', audience = 'osmia-pin', subject = 'svc-b', roles = ARRAY['r_app'])"),
			sqlStep("CREATE TOKEN ISSUER idp_pin_c FOR 'https://idp.example' WITH (jwks_url = '" + mainSrv.URL() + "', audience = 'osmia-pin-c', subject = 'svc-c', roles = ARRAY['r_app'])"),
			sqlStep("CREATE TOKEN ISSUER idp_other FOR 'https://idp.example' WITH (jwks_url = '" + mainSrv.URL() + "', audience = 'osmia-other', roles = ARRAY['r_app'])"),
			sqlStep("CREATE TOKEN ISSUER idp_unavail FOR 'https://unavail.example' WITH (jwks_url = '" + unavailSrv.URL() + "', audience = 'osmia', roles = ARRAY['r_app'])"),
		},
	}); err != nil {
		t.Fatalf("setup ExecuteCatalogTx: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "idp_main", false, true)
	awaitIssuerStat(t, s.p, admin, "idp_unavail", true, false)

	// Stage 9: UNAVAILABLE ISSUER_KEYS_UNAVAILABLE (gRPC + HTTP/JSON) and /metrics 503 (no WWW-Authenticate), fast-fail < 10s.
	unavailTok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{
		"iss": "https://unavail.example",
		"aud": "osmia",
		"sub": "u-unavail",
		"exp": startTime.Add(time.Hour).Unix(),
	})
	checkCause := func(label string, cause authfailures.Item, fn func()) {
		t.Helper()
		before := scrapeAuthFailure(t, s, adminTok, cause)
		fn()
		after := scrapeAuthFailure(t, s, adminTok, cause)
		if after != before+1 {
			t.Errorf("%s: osmia_auth_failures_total{cause=%q} = %d, want %d", label, cause.Name(), after, before+1)
		}
	}

	checkCause("stage1_token_missing", authfailures.TokenMissing, func() {
		_, err := newBearerClient(t, s, "").db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "token_missing", err, connect.CodeUnauthenticated)
	})
	checkCause("stage2_token_malformed", authfailures.TokenMalformed, func() {
		_, err := newBearerClient(t, s, "not-a-jwt").db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "token_malformed", err, connect.CodeUnauthenticated)
	})
	checkCause("stage3_token_unknown", authfailures.TokenUnknown, func() {
		_, err := newBearerClient(t, s, unknownTokRaw).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "token_unknown", err, connect.CodeUnauthenticated)
	})
	checkCause("stage4_token_expired", authfailures.TokenExpired, func() {
		_, err := newBearerClient(t, s, expTokRaw).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "token_expired", err, connect.CodeUnauthenticated)
	})
	checkCause("stage5_issuer_unknown", authfailures.IssuerUnknown, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, map[string]any{"iss": "https://missing.example"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "issuer_unknown", err, connect.CodeUnauthenticated)
	})
	checkCause("stage6_audience_mismatch", authfailures.AudienceMismatch, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, map[string]any{"iss": "https://idp.example", "aud": "wrong"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "audience_mismatch", err, connect.CodeUnauthenticated)
	})
	checkCause("stage7_subject_mismatch", authfailures.SubjectMismatch, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, map[string]any{"iss": "https://idp.example", "aud": "osmia-pin", "sub": "svc-x"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "subject_mismatch", err, connect.CodeUnauthenticated)
	})
	checkCause("stage8_audience_ambiguous", authfailures.AudienceAmbiguous, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, map[string]any{"iss": "https://idp.example", "aud": []string{"osmia-main", "osmia-other"}, "sub": "u"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "audience_ambiguous", err, connect.CodeUnauthenticated)
	})
	checkCause("stage8_audience_ambiguous_with_pin", authfailures.AudienceAmbiguous, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "kid": "k1"}, map[string]any{"iss": "https://idp.example", "aud": []string{"osmia-pin", "osmia-other"}, "sub": "svc-a"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "audience_ambiguous_with_pin", err, connect.CodeUnauthenticated)
	})
	// Positive pinned issuer selection and array aud narrowed by sub.
	// idp_pin_a carries monitor (/metrics 200), while idp_pin_b carries r_app (/metrics 403).
	for _, tc := range []struct {
		name        string
		aud         any
		sub         string
		wantMetrics int
	}{
		{"pin_a", "osmia-pin", "svc-a", http.StatusOK},
		{"pin_b", "osmia-pin", "svc-b", http.StatusForbidden},
		{"array_aud_narrowed_by_sub", []string{"osmia-pin", "osmia-pin-c"}, "svc-a", http.StatusOK},
	} {
		tok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{
			"iss": "https://idp.example",
			"aud": tc.aud,
			"sub": tc.sub,
			"exp": startTime.Add(time.Hour).Unix(),
		})
		if _, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Errorf("%s GetServerInfo failed: %v", tc.name, err)
		}
		req, rerr := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		res, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		_ = res.Body.Close()
		if res.StatusCode != tc.wantMetrics {
			t.Errorf("%s /metrics = %d, want %d", tc.name, res.StatusCode, tc.wantMetrics)
		}
	}
	checkCause("stage9_grpc", authfailures.IssuerKeysUnavailable, func() {
		t0 := (clock.Real{}).Now()
		_, err := newBearerClient(t, s, unavailTok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		if elapsed := (clock.Real{}).Now().Sub(t0); elapsed >= 10*time.Second {
			t.Errorf("stage9 fast-fail took %v, want < 10s", elapsed)
		}
		assertCode(t, "stage9 gRPC", err, connect.CodeUnavailable)
		if got := reasonOf(decodeError(t, err)); got != "ISSUER_KEYS_UNAVAILABLE" {
			t.Errorf("stage9 gRPC reason = %q, want ISSUER_KEYS_UNAVAILABLE", got)
		}
	})
	checkCause("stage9_http_json", authfailures.IssuerKeysUnavailable, func() {
		_, err := newBearerJSONClient(t, s, unavailTok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "stage9 HTTP/JSON", err, connect.CodeUnavailable)
		if got := reasonOf(decodeError(t, err)); got != "ISSUER_KEYS_UNAVAILABLE" {
			t.Errorf("stage9 HTTP/JSON reason = %q, want ISSUER_KEYS_UNAVAILABLE", got)
		}
	})
	checkCause("stage9_metrics_503", authfailures.IssuerKeysUnavailable, func() {
		req, rerr := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		req.Header.Set("Authorization", "Bearer "+unavailTok)
		res, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Fatal(derr)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusServiceUnavailable || res.Header.Get("WWW-Authenticate") != "" {
			t.Errorf("stage9 /metrics = (%d, %q), want (503, \"\")", res.StatusCode, res.Header.Get("WWW-Authenticate"))
		}
	})
	checkCause("stage10_alg_none", authfailures.KeyUnknown, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "none"}, map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u"}, nil)
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "alg:none", err, connect.CodeUnauthenticated)
	})
	checkCause("stage10_crit", authfailures.KeyUnknown, func() {
		tok := mustRawJWT(t, map[string]any{"alg": "ES256", "crit": []string{"exp"}}, map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u"}, []byte{1})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "crit header", err, connect.CodeUnauthenticated)
	})
	checkCause("stage11_signature_invalid", authfailures.SignatureInvalid, func() {
		tok := mustSignJWT(t, otherKey, "ES256", "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": startTime.Add(time.Hour).Unix(), "osmia_roles": []string{"r_app"}})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "signature_invalid", err, connect.CodeUnauthenticated)
	})
	checkCause("stage12_claim_invalid", authfailures.ClaimInvalid, func() {
		tok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": startTime.Add(time.Hour).Unix()})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "claim_invalid", err, connect.CodeUnauthenticated)
	})
	checkCause("stage13_jwt_expired", authfailures.JwtExpired, func() {
		tok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": startTime.Unix(), "osmia_roles": []string{"r_app"}})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "jwt_expired", err, connect.CodeUnauthenticated)
	})
	checkCause("stage14_jwt_not_yet_valid", authfailures.JwtNotYetValid, func() {
		tok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": startTime.Add(time.Hour).Unix(), "nbf": startTime.Add(61 * time.Second).Unix(), "osmia_roles": []string{"r_app"}})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "jwt_not_yet_valid", err, connect.CodeUnauthenticated)
	})
	checkCause("stage15_role_unknown", authfailures.RoleUnknown, func() {
		tok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{"iss": "https://idp.example", "aud": "osmia-main", "sub": "u", "exp": startTime.Add(time.Hour).Unix(), "osmia_roles": []string{"admin"}})
		_, err := newBearerClient(t, s, tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "role_unknown", err, connect.CodeUnauthenticated)
	})

	// Exact nbf - 60s passes.
	exactNbfTok := mustSignJWT(t, k1, "ES256", "k1", map[string]any{
		"iss": "https://idp.example", "aud": "osmia-main", "sub": "u",
		"exp": startTime.Add(time.Hour).Unix(), "nbf": startTime.Add(60 * time.Second).Unix(),
		"osmia_roles": []string{"r_app"},
	})
	if _, err := newBearerClient(t, s, exactNbfTok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("exact nbf - 60s rejected: %v", err)
	}

	// +10s kid rotation cooldown and cached-key retention during 500 + +10m refresh.
	mainSrv.SetJWKS(mustEncodeJWKS(t, k1.PublicJWK(), k2.PublicJWK()))
	k2Tok := mustSignJWT(t, k2, "ES256", "k2", map[string]any{
		"iss": "https://idp.example", "aud": "osmia-main", "sub": "u-k2",
		"exp": startTime.Add(time.Hour).Unix(), "osmia_roles": []string{"r_app"},
	})
	checkCause("stage10_kid_cooldown_blocks_refresh", authfailures.KeyUnknown, func() {
		_, err := newBearerClient(t, s, k2Tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{})
		assertCode(t, "kid rotation inside 10s cooldown", err, connect.CodeUnauthenticated)
	})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + startTime.Add(10*time.Second).UTC().Format(time.RFC3339) + `"}`)
	if _, err := newBearerClient(t, s, k2Tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("kid rotation after +10s failed: %v", err)
	}

	// Periodic +10m refresh hits 500 -> jwks_fetch_failing=true while cached k2 still verifies!
	mainSrv.SetFault(jwkstest.Status(http.StatusInternalServerError))
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + startTime.Add(11*time.Minute).UTC().Format(time.RFC3339) + `"}`)
	awaitIssuerStat(t, s.p, admin, "idp_main", true, true)
	if _, err := newBearerClient(t, s, k2Tok).db.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("cached key rejected during JWKS 500: %v", err)
	}
}

func TestAuthJWTLastAdminIssuerActivation(t *testing.T) {
	parallel(t)
	admKey := jwkstest.P256().WithKID("adm1").WithAlg("ES256")
	admSrv := startJWKSServer(t, false, mustEncodeJWKS(t, admKey.PublicJWK()))
	dir := filepath.Join(t.TempDir(), "data")
	recordServerConfig(t, configInMemory)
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
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TENANT TYPE ws_id AS STRING"),
			sqlStep("CREATE ROLE r_non_admin"),
			sqlStep("CREATE TOKEN ISSUER adm_iss FOR 'https://adm.example' WITH (jwks_url = '" + admSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin'])"),
		},
	}); err != nil {
		t.Fatalf("create adm_iss: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "adm_iss", false, true)

	// Drop the last static admin token once the unscoped admin issuer exists.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN admin")},
	}); err != nil {
		t.Fatalf("DROP TOKEN admin with unscoped admin issuer failed: %v", err)
	}

	now := (clock.Real{}).Now()
	admJWT := mustSignJWT(t, admKey, "ES256", "adm1", map[string]any{
		"iss": "https://adm.example",
		"aud": "osmia",
		"sub": "bootstrap-admin",
		"exp": now.Add(10 * time.Minute).Unix(),
	})
	jwtAdmin := newBearerClient(t, s, admJWT)
	if _, err := jwtAdmin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("CREATE ROLE created_by_jwt_admin")},
	}); err != nil {
		t.Fatalf("JWT admin CREATE ROLE failed: %v", err)
	}

	for name, sql := range map[string]string{
		"drop_last_admin_issuer":  "DROP TOKEN ISSUER adm_iss",
		"scope_last_admin_issuer": "ALTER TOKEN ISSUER adm_iss SET (tenant_type = 'ws_id', tenant_claim = 'ws')",
		"strip_admin_role_issuer": "ALTER TOKEN ISSUER adm_iss SET (roles = ARRAY['r_non_admin'])",
	} {
		_, err := jwtAdmin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{sqlStep(sql)},
		})
		assertCode(t, name, err, connect.CodeFailedPrecondition)
		if got := reasonOf(decodeError(t, err)); got != "INVALID_STATE" {
			t.Errorf("%s reason = %q, want INVALID_STATE", name, got)
		}
	}

	// Dropping adm_iss succeeds after replacing it with adm_iss_2 in the same transaction.
	if _, err := jwtAdmin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("DROP TOKEN ISSUER adm_iss"),
			sqlStep("CREATE TOKEN ISSUER adm_iss_2 FOR 'https://adm2.example' WITH (jwks_url = '" + admSrv.URL() + "', audience = 'osmia', roles = ARRAY['admin'])"),
		},
	}); err != nil {
		t.Fatalf("atomic issuer handoff failed: %v", err)
	}
}
