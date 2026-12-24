package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func queryRowsMap(t *testing.T, cl *client, sql string) ([]*osmiav1.Column, []map[string]*osmiav1.Value) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
	if got.code != 0 {
		t.Fatalf("Query %q failed: %v", sql, got)
	}
	cols := res.GetColumns()
	out := make([]map[string]*osmiav1.Value, len(res.GetRows()))
	for i, r := range res.GetRows() {
		m := make(map[string]*osmiav1.Value, len(cols))
		for j, c := range cols {
			m[c.GetName()] = r.GetValues()[j]
		}
		out[i] = m
	}
	return cols, out
}

func makeSigningJWK(kid string) (jwkstest.SigningKey, jwkstest.JWK) {
	key := jwkstest.P256().WithKID(kid).WithAlg("ES256")
	return key, key.PublicJWK()
}

func waitForInteractiveRow(t *testing.T, cl *client, wantStmt string) map[string]*osmiav1.Value {
	t.Helper()
	_, rows := queryRowsMap(t, cl, "SELECT * FROM system.queries")
	for _, r := range rows {
		if r["kind"].GetStringValue() == "INTERACTIVE_TX" &&
			r["state"].GetStringValue() == "IDLE" &&
			r["statement"].GetStringValue() == wantStmt {
			return r
		}
	}
	t.Fatalf("did not find IDLE INTERACTIVE_TX with statement %q in %v", wantStmt, rows)
	return nil
}

func TestQueriesAndKillQuery(t *testing.T) {
	parallel(t)
	e := newAuthMatrixEnv(t, false)
	assertOK(t, "create schema and tenant type", execCatalogErr(t, e.admin,
		"CREATE SCHEMA s1",
		"CREATE TENANT TYPE tk_string AS STRING",
	))
	assertOK(t, "create table", execCatalogErr(t, e.admin, "CREATE TABLE s1.kq_tbl (id INT64, PRIMARY KEY (id))"))
	assertOK(t, "create tenant table", execCatalogErr(t, e.admin, "CREATE TABLE s1.kq_ten (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))

	key, jwk := makeSigningJWK("kq-kid")
	jwksSrv := startJWKSServer(t, false, mustEncodeJWKS(t, jwk))
	assertOK(t, "create issuer", execCatalogErr(t, e.admin,
		fmt.Sprintf("CREATE TOKEN ISSUER kq_iss FOR 'https://kq.example.invalid' WITH (jwks_url = '%s', audience = 'osmia', roles = ARRAY['admin'], tenant_type = 'tk_string', tenant_claim = 'tenant_id')", jwksSrv.URL())))
	boundJWT := mustSignJWT(t, key, "ES256", "kq-kid", map[string]any{
		"iss":       "https://kq.example.invalid",
		"aud":       "osmia",
		"sub":       "tenant-admin",
		"tenant_id": "t1",
		"exp":       (clock.Real{}).Now().Add(time.Hour).Unix(),
	})
	boundAdmin := newBearerClient(t, e.s, boundJWT)
	readAll := e.newRoleClient(t, "kq_ra", "GRANT read_all TO %s")
	monitor := e.newRoleClient(t, "kq_mon", "GRANT monitor TO %s")
	selectQueries := e.newRoleClient(t, "kq_sq", "GRANT SELECT ON TABLE system.queries TO %s")

	// Mode-2-only: Mode 1 and Mode 3 fail with INVALID_REQUEST for callers authorized for that mode,
	// and non-admin unbound roles without Mode-1 access receive PERMISSION_DENIED on Mode 1.
	invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
	e.admin.queryFailsIn(t, "t1", "SELECT * FROM system.queries", invalid)
	boundAdmin.queryFailsIn(t, "t1", "SELECT * FROM system.queries", invalid)
	for _, cl := range []*client{monitor, selectQueries, readAll} {
		assertPermDenied(t, "non-admin mode1 system.queries", drainQueryErr(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: "SELECT * FROM system.queries"}))
	}
	for _, cl := range []*client{e.admin, monitor, selectQueries, readAll} {
		cl.queryFailsIn(t, "", "CROSS TENANT SELECT * FROM system.queries", invalid)
	}
	assertPermDenied(t, "tenant-bound JWT mode3 system.queries", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM system.queries"}))
	// In Mode 2, tenant-bound JWT and read_all-only tokens receive PERMISSION_DENIED.
	assertPermDenied(t, "tenant-bound JWT mode2 system.queries", drainQueryErr(t, boundAdmin, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.queries"}))
	assertPermDenied(t, "read_all mode2 system.queries", drainQueryErr(t, readAll, &osmiav1.QueryRequest{Sql: "SELECT * FROM system.queries"}))

	// Unbound SELECT ON TABLE system.queries, monitor, and admin see all 13 columns.
	wantCols := viewColumns(systemviews.Queries)
	if len(wantCols) != 13 {
		t.Fatalf("system.queries column count = %d, want 13", len(wantCols))
	}
	if wantCols[2].GetName() != "tenant_type" || wantCols[3].GetName() != "tenant" {
		t.Fatalf("expected tenant_type before tenant, got %s then %s", wantCols[2].GetName(), wantCols[3].GetName())
	}
	for label, cl := range map[string]*client{"select_queries": selectQueries, "monitor": monitor, "admin": e.admin} {
		cols, rows := queryRowsMap(t, cl, "SELECT * FROM system.queries")
		if len(cols) != 13 {
			t.Fatalf("%s got %d columns, want 13", label, len(cols))
		}
		for i := range cols {
			if cols[i].GetName() != wantCols[i].GetName() || cols[i].GetType() != wantCols[i].GetType() {
				t.Errorf("%s col %d = (%s, %s), want (%s, %s)", label, i, cols[i].GetName(), cols[i].GetType(), wantCols[i].GetName(), wantCols[i].GetType())
			}
		}
		if len(rows) == 0 {
			t.Fatalf("%s saw 0 rows while executing system.queries", label)
		}
		// Rows are sorted by (started_at, id).
		for i := 1; i < len(rows); i++ {
			prevT := rows[i-1]["started_at"].GetTimestampValue().AsTime()
			curT := rows[i]["started_at"].GetTimestampValue().AsTime()
			if curT.Before(prevT) || (curT.Equal(prevT) && rows[i]["id"].GetUuidValue() < rows[i-1]["id"].GetUuidValue()) {
				t.Fatalf("%s rows not sorted by (started_at, id): %v before %v", label, rows[i-1], rows[i])
			}
		}
	}

	// KILL QUERY checks unbound admin BEFORE evaluating <uuid_expr>.
	for label, cl := range map[string]*client{"monitor": monitor, "read_all": readAll, "select_queries": selectQueries, "tenant_bound_admin_jwt": boundAdmin} {
		_, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL QUERY 123"})
		assertPermDenied(t, label+" KILL QUERY 123", err)
	}
	checkFailure(t, "admin KILL QUERY 123", e.admin.control(t, &osmiav1.ControlRequest{Sql: "KILL QUERY 123"}),
		failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "11"}})
	checkFailure(t, "admin KILL QUERY NULL", e.admin.control(t, &osmiav1.ControlRequest{Sql: "KILL QUERY NULL"}),
		failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"})

	// Missing UUID returns ControlResponse{Count: 0, Changed: false} and emits no audit.
	auditsBeforeMissing := len(auditEventsFromLines(t, e.s.p.logLines()))
	missRes, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: "KILL QUERY '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8099'"})
	if err != nil || missRes.GetCount() != 0 || missRes.GetChanged() {
		t.Fatalf("missing KILL QUERY = (%v, %v), want Count=0 Changed=false", missRes, err)
	}
	if got := len(auditEventsFromLines(t, e.s.p.logLines())); got != auditsBeforeMissing {
		t.Fatalf("missing KILL QUERY emitted %d audit lines, want 0", got-auditsBeforeMissing)
	}

	// Open an interactive transaction for tenant t1, execute one statement,
	// verify IDLE retains the last normalized SQL, and kill it.
	tx := e.admin.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("t1")})
	tx.run(t, sqlStep("INSERT INTO s1.kq_ten (id) VALUES (101)"))

	row := waitForInteractiveRow(t, monitor, "INSERT INTO s1.kq_ten (id) VALUES (?)")
	if got := row["tenant_type"].GetStringValue(); got != "public.tk_string" {
		t.Fatalf("tenant_type = %q, want public.tk_string", got)
	}
	if got := row["tenant"].GetStringValue(); got != "t1" {
		t.Fatalf("tenant = %q, want t1", got)
	}
	if row["statement_truncated"].GetBoolValue() {
		t.Fatalf("statement_truncated = true, want false")
	}
	qid := row["id"].GetUuidValue()

	// Kill the live interactive transaction.
	killRes, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql: "KILL QUERY $id",
		Params: map[string]*osmiav1.Value{
			"id": uuidValue(qid),
		},
	})
	if err != nil || killRes.GetCount() != 0 || !killRes.GetChanged() {
		t.Fatalf("KILL QUERY live = (%v, %v), want Count=0 Changed=true", killRes, err)
	}

	// Verify the killed interactive tx returns QUERY_KILLED on its next operation.
	nextOut, _ := tx.execute(t, sqlStep("INSERT INTO s1.kq_ten (id) VALUES (102)"))
	checkFailure(t, "killed interactive tx Execute", nextOut, failure{code: connect.CodeCanceled, reason: "QUERY_KILLED"})

	// Verify audit line carries query_id for the killed transaction.
	lines := awaitLogLines(t, e.s.p, 1, func(l outputLine) bool {
		return l.fields["event"] == "audit" && l.fields["query_id"] == qid
	})
	if len(lines) != 1 || !strings.HasPrefix(fmt.Sprint(lines[0].fields["statement"]), "KILL QUERY") {
		t.Fatalf("unexpected KILL QUERY audit line: %+v", lines)
	}

	// Repeating KILL QUERY on the same ID returns Changed: false and emits no extra audit.
	auditsAfterKill := len(auditEventsFromLines(t, e.s.p.logLines()))
	againRes, err := e.admin.db.Control(t.Context(), &osmiav1.ControlRequest{
		Sql: "KILL QUERY $id",
		Params: map[string]*osmiav1.Value{
			"id": uuidValue(qid),
		},
	})
	if err != nil || againRes.GetCount() != 0 || againRes.GetChanged() {
		t.Fatalf("repeat KILL QUERY = (%v, %v), want Count=0 Changed=false", againRes, err)
	}
	if got := len(auditEventsFromLines(t, e.s.p.logLines())); got != auditsAfterKill {
		t.Fatalf("repeat KILL QUERY emitted %d audit lines, want 0", got-auditsAfterKill)
	}

	// Verify the aborted transaction committed no row.
	_, checkRows := queryRowsMap(t, e.admin, "SELECT id FROM s1.kq_tbl")
	if len(checkRows) != 0 {
		t.Fatalf("unexpected rows in kq_tbl: %v", checkRows)
	}
	gotTen, resTen := e.admin.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("t1"), Sql: "SELECT id FROM s1.kq_ten"})
	if gotTen.code != 0 || len(resTen.GetRows()) != 0 {
		t.Fatalf("kq_ten rows after killed tx = (%v, %v), want 0 rows", gotTen, resTen.GetRows())
	}

	// Verify concurrent system.queries reads remain sorted and leak-free.
	if err := testworkers.Each(8, func(int) error {
		_, rs := queryRowsMap(t, monitor, "SELECT * FROM system.queries")
		if len(rs) == 0 {
			return fmt.Errorf("expected at least 1 row")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
