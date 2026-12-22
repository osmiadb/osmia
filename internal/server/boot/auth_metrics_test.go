package boot

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestPostInterceptorAuthFailureIncrementsMetric(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		expTok, expHex := newCanonicalToken(t)
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, "memdata", nil)
		defer env.stop()

		admin := env.dbClient(adminTok)
		expAt := env.clk.Now().Add(10 * time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"CREATE TOKEN exp_tok WITH (role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"')",
		)

		st, err := env.dbClient(expTok).Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			t.Fatal(err)
		}
		if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("begin = %v, %v", msg, err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (1)"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Receive(); err != nil {
			t.Fatalf("step 1 = %v", err)
		}
		// Advance the clock after interceptor admission so expiry occurs
		// mid-transaction and Transaction records token_expired whether
		// session expiry or queryprocessor catches it first.
		if _, err := env.clk.Advance(10 * time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (2)"}}}); err != nil {
			t.Fatal(err)
		}
		_, rerr := st.Receive()
		_ = st.Close()
		if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
			t.Fatalf("step 2 after expiry = %v, want UNAUTHENTICATED", rerr)
		}
		rec := httptest.NewRecorder()
		env.reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		want := `osmia_auth_failures_total{cause="token_expired"} 1`
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("metrics missing %q:\n%s", want, rec.Body.String())
		}
	})
}
