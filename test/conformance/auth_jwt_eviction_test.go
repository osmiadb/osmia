package conformance

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func TestAuthJWTEvictionOnAlterDropAndExpiry(t *testing.T) {
	parallel(t)
	key := jwkstest.P256().WithKID("ev1").WithAlg("ES256")
	srv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))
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
	admin := newBearerClient(t, s, string(rawAdmin))
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE STREAM s (kind STRING)"),
			sqlStep("CREATE CONSUMER c ON s"),
			sqlStep("CREATE ROLE r_jwt"),
			sqlStep("GRANT SELECT, INSERT ON TABLE public.t TO r_jwt"),
			sqlStep("GRANT CONSUME ON CONSUMER public.c TO r_jwt"),
			sqlStep("CREATE TOKEN ISSUER iss_alt FOR 'https://alt.example' WITH (jwks_url = '" + srv.URL() + "', audience = 'osmia', roles = ARRAY['r_jwt'])"),
			sqlStep("CREATE TOKEN ISSUER iss_drop FOR 'https://drop.example' WITH (jwks_url = '" + srv.URL() + "', audience = 'osmia', roles = ARRAY['r_jwt'])"),
			sqlStep("CREATE TOKEN ISSUER iss_exp FOR 'https://exp.example' WITH (jwks_url = '" + srv.URL() + "', audience = 'osmia', roles = ARRAY['r_jwt'])"),
		},
	}); err != nil {
		t.Fatalf("setup ExecuteCatalogTx: %v", err)
	}
	awaitIssuerStat(t, s.p, admin, "iss_alt", false, true)
	awaitIssuerStat(t, s.p, admin, "iss_drop", false, true)
	awaitIssuerStat(t, s.p, admin, "iss_exp", false, true)

	mint := func(iss string, exp time.Time) string {
		t.Helper()
		return mustSignJWT(t, key, "ES256", "ev1", map[string]any{
			"iss": iss,
			"aud": "osmia",
			"sub": "worker-1",
			"exp": exp.Unix(),
		})
	}
	openTx := func(tok string) osmiav1connect.DatabaseServiceTransactionClientStream {
		t.Helper()
		st, terr := newBearerClient(t, s, tok).db.Transaction(t.Context())
		if terr != nil {
			t.Fatal(terr)
		}
		t.Cleanup(func() { _ = st.Close() })
		if serr := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); serr != nil {
			t.Fatal(serr)
		}
		msg, rerr := st.Receive()
		if rerr != nil || msg.GetBegun() == nil {
			t.Fatalf("BeginTx = (%v, %v), want begun", msg, rerr)
		}
		return st
	}

	expAt := startTime.Add(5 * time.Minute)
	tokAlt := mint("https://alt.example", startTime.Add(time.Hour))
	tokDrop := mint("https://drop.example", startTime.Add(time.Hour))
	tokExp := mint("https://exp.example", expAt)

	csAlt := newBearerClient(t, s, tokAlt).consume(t, "c")
	csAlt.awaitSubscribed(t)
	txAlt := openTx(tokAlt)

	csDrop := newBearerClient(t, s, tokDrop).consume(t, "c")
	csDrop.awaitSubscribed(t)
	txDrop := openTx(tokDrop)

	csExp := newBearerClient(t, s, tokExp).consume(t, "c")
	csExp.awaitSubscribed(t)
	txExp := openTx(tokExp)

	// 1. ALTER TOKEN ISSUER evicts both Consume and Transaction with UNAUTHENTICATED.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("ALTER TOKEN ISSUER iss_alt SET (audience = 'osmia-v2')")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csAlt.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("ALTER TOKEN ISSUER Consume = %v, want Unauthenticated", err)
	}
	if _, err := txAlt.Receive(); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("ALTER TOKEN ISSUER Transaction = %v, want Unauthenticated", err)
	}

	// 2. DROP TOKEN ISSUER evicts both Consume and Transaction with UNAUTHENTICATED.
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{sqlStep("DROP TOKEN ISSUER iss_drop")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := csDrop.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("DROP TOKEN ISSUER Consume = %v, want Unauthenticated", err)
	}
	if _, err := txDrop.Receive(); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("DROP TOKEN ISSUER Transaction = %v, want Unauthenticated", err)
	}

	// 3. Advancing clock to exact exp evicts both Consume and Transaction with UNAUTHENTICATED.
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + expAt.UTC().Format(time.RFC3339) + `"}`)
	if err := csExp.end(t); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expired JWT Consume = %v, want Unauthenticated", err)
	}
	if _, err := txExp.Receive(); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expired JWT Transaction = %v, want Unauthenticated", err)
	}
}
