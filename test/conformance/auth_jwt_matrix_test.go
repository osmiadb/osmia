package conformance

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

const (
	jwtMatrixT0Type = "public.tk_string"
	jwtMatrixT1Type = "public.tk_alt"
	jwtMatrixID0    = "ws-0"
	jwtMatrixID1    = "ws-1"
)

func jwtMatrixTK0(id string) *osmiav1.TenantKey {
	return &osmiav1.TenantKey{Type: jwtMatrixT0Type, Id: id}
}

func jwtMatrixTK1(id string) *osmiav1.TenantKey {
	return &osmiav1.TenantKey{Type: jwtMatrixT1Type, Id: id}
}

type jwtMatrixEnv struct {
	*authMatrixEnv
	key    jwkstest.SigningKey
	srv    *jwkstest.Server
	exp    int64
	issSeq int
}

func newJWTMatrixEnv(t *testing.T) *jwtMatrixEnv {
	t.Helper()
	e := newAuthMatrixEnv(t, false)
	key := jwkstest.P256().WithKID("m1").WithAlg("ES256")
	srv := startJWKSServer(t, false, mustEncodeJWKS(t, key.PublicJWK()))
	if err := execCatalogErr(t, e.admin,
		"CREATE TENANT TYPE tk_string AS STRING",
		"CREATE TENANT TYPE tk_alt AS STRING",
	); err != nil {
		t.Fatalf("create tenant types: %v", err)
	}
	return &jwtMatrixEnv{
		authMatrixEnv: e,
		key:           key,
		srv:           srv,
		exp:           (clock.Real{}).Now().Add(time.Hour).Unix(),
	}
}

type jwtTestCaller struct {
	client   *client
	issName  string
	sub      string
	issClaim string
	rawToken string
}

// newBoundJWTClient registers a tenant-bound issuer for (T_0, id_0) carrying
// the specified roles (built-in or newly created with grants) and returns the
// bearer client plus its non-secret metadata and raw token for /metrics probes.
func (e *jwtMatrixEnv) newBoundJWTClient(t *testing.T, prefix, boundID, sub string, roles []string, grantTemplates ...string) jwtTestCaller {
	t.Helper()
	e.issSeq++
	var setup []string
	issRoles := roles
	if len(issRoles) == 0 {
		role := fmt.Sprintf("r_jwt_%s_%d", prefix, e.issSeq)
		setup = append(setup, "CREATE ROLE "+role)
		for _, g := range grantTemplates {
			if strings.Contains(g, "%s") {
				setup = append(setup, fmt.Sprintf(g, role))
			} else {
				setup = append(setup, g)
			}
		}
		issRoles = []string{role}
	}
	issName := fmt.Sprintf("iss_jwt_%s_%d", prefix, e.issSeq)
	issClaim := fmt.Sprintf("https://jwt-matrix.example/%s/%d", prefix, e.issSeq)
	quoted := make([]string, len(issRoles))
	for i, r := range issRoles {
		quoted[i] = "'" + r + "'"
	}
	setup = append(setup,
		fmt.Sprintf("CREATE TOKEN ISSUER %s FOR '%s' WITH (jwks_url = '%s', audience = 'osmia-matrix', roles = ARRAY[%s], tenant_type = '%s', tenant_claim = 'tid')",
			issName, issClaim, e.srv.URL(), strings.Join(quoted, ", "), jwtMatrixT0Type),
	)
	if err := execCatalogErr(t, e.admin, setup...); err != nil {
		t.Fatalf("newBoundJWTClient(%s) setup: %v", prefix, err)
	}
	awaitIssuerStat(t, e.s.p, e.admin, issName, false, true)
	tok := mustSignJWT(t, e.key, "ES256", "m1", map[string]any{
		"iss": issClaim,
		"aud": "osmia-matrix",
		"sub": sub,
		"exp": e.exp,
		"tid": boundID,
	})
	return jwtTestCaller{
		client:   newBearerClient(t, e.s, tok),
		issName:  issName,
		sub:      sub,
		issClaim: issClaim,
		rawToken: tok,
	}
}

func (e *jwtMatrixEnv) newBoundJWTWithCustomRole(t *testing.T, prefix, sub string, grants ...string) jwtTestCaller {
	t.Helper()
	return e.newBoundJWTClient(t, prefix, jwtMatrixID0, sub, nil, grants...)
}

func assertInvalidReq(t *testing.T, label string, err error) {
	t.Helper()
	assertCode(t, label, err, connect.CodeInvalidArgument)
	if got := reasonOf(decodeError(t, err)); got != "INVALID_REQUEST" {
		t.Errorf("%s reason = %q, want INVALID_REQUEST", label, got)
	}
}

func httpStatusBearer(t *testing.T, s *osmiaServer, path, tok string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func queryStrings(t *testing.T, c *client, tn *osmiav1.TenantKey, sql string) [][]string {
	t.Helper()
	st, err := c.db.Query(t.Context(), &osmiav1.QueryRequest{Tenant: tn, Sql: sql})
	if err != nil {
		t.Fatalf("Query(%q): %v", sql, err)
	}
	defer func() { _ = st.Close() }()
	var out [][]string
	for {
		resp, rerr := st.Receive()
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			t.Fatalf("Query(%q) recv: %v", sql, rerr)
		}
		for _, row := range resp.GetRows() {
			vals := make([]string, len(row.GetValues()))
			for i, v := range row.GetValues() {
				vals[i] = v.GetStringValue()
			}
			out = append(out, vals)
		}
	}
	return out
}

func assertConsumeTenantDenied(t *testing.T, label string, c *client, target string, tn *osmiav1.TenantKey) {
	t.Helper()
	cs := c.openConsume(t)
	cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: target, Tenant: tn}}})
	err := cs.end(t)
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("%s Consume(%s) = %v (code %s), want PermissionDenied", label, target, err, connect.CodeOf(err))
	}
	cs.mu.Lock()
	subCnt, msgCnt := cs.subscribedCnt, len(cs.got)
	cs.mu.Unlock()
	if subCnt != 0 || msgCnt != 0 {
		t.Errorf("%s Consume(%s) received subscribed=%d messages=%d, want 0 and 0", label, target, subCnt, msgCnt)
	}
}

func TestAuthJWTScopeMatrixSingleTenantDMLSharedAndAsync(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE SCHEMA app",
		"CREATE TABLE app.plans (id STRING, label STRING, PRIMARY KEY (id)) SHARED",
		"CREATE TABLE app.priv_global (id INT64, v STRING, PRIMARY KEY (id))",
		"CREATE TABLE app.items (tn tk_string, id INT64, plan_id STRING, val STRING, PRIMARY KEY (tn, id), LINK plan (plan_id) TO app.plans) TENANT KEY (tn)",
		"CREATE STREAM app.ev_ten (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE QUEUE app.q_ten (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER app.c_ten ON app.ev_ten",
		"CREATE STREAM app.ev_glob (kind STRING)",
	); err != nil {
		t.Fatalf("setup schema: %v", err)
	}
	// Seed SHARED and private GLOBAL rows as admin without tenant.
	assertOK(t, "seed SHARED", execTxErr(t, e.admin, "INSERT INTO app.plans (id, label) VALUES ('pro', 'Pro')"))
	assertOK(t, "seed GLOBAL", execTxErr(t, e.admin, "INSERT INTO app.priv_global (id, v) VALUES (1, 'secret')"))

	t0 := jwtMatrixTK0(jwtMatrixID0)
	// Bound JWT with admin role still cannot write SHARED/GLOBAL or read private GLOBAL.
	admJWT := e.newBoundJWTClient(t, "adm", jwtMatrixID0, "adm-sub", []string{"admin"}).client
	for name, sql := range map[string]string{
		"write_shared_insert":   "INSERT INTO app.plans (id, label) VALUES ('x', 'X')",
		"write_shared_update":   "UPDATE app.plans SET label = 'Y' WHERE id = 'pro'",
		"write_shared_delete":   "DELETE FROM app.plans WHERE id = 'pro'",
		"write_shared_truncate": "TRUNCATE TABLE app.plans",
		"write_global_insert":   "INSERT INTO app.priv_global (id, v) VALUES (2, 'no')",
		"write_global_truncate": "TRUNCATE TABLE app.priv_global",
	} {
		assertInvalidReq(t, "bound admin "+name, execTxErrTenant(t, admJWT, t0, "", sql))
	}
	assertInvalidReq(t, "bound admin read private GLOBAL", drainQueryErr(t, admJWT, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id FROM app.priv_global"}))
	assertInvalidReq(t, "bound admin CROSS TENANT", drainQueryErr(t, admJWT, &osmiav1.QueryRequest{Tenant: t0, Sql: "CROSS TENANT SELECT id FROM app.items"}))

	// Minimal role grants on (T_0, id_0) without ANY TENANT, plus drop-each-grant denials.
	dmlGrants := []string{
		"GRANT INSERT ON TABLE app.items TO %s",
		"GRANT SELECT ON TABLE app.items TO %s",
		"GRANT UPDATE ON TABLE app.items TO %s",
		"GRANT DELETE ON TABLE app.items TO %s",
		"GRANT TRUNCATE ON TABLE app.items TO %s",
		"GRANT SELECT ON TABLE app.plans TO %s",
	}
	fullDML := e.newBoundJWTWithCustomRole(t, "dml", "dml-sub", dmlGrants...).client
	assertOK(t, "insert item", execTxErrTenant(t, fullDML, t0, "", "INSERT INTO app.items (id, plan_id, val) VALUES (1, 'pro', 'v1')"))
	assertOK(t, "select SHARED direct", drainQueryErr(t, fullDML, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id, label FROM app.plans"}))
	assertOK(t, "select SHARED subquery", drainQueryErr(t, fullDML, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id FROM app.items WHERE plan_id IN (SELECT id FROM app.plans)"}))
	assertOK(t, "select SHARED LINK", drainQueryErr(t, fullDML, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id, plan.label FROM app.items"}))
	assertOK(t, "update item", execTxErrTenant(t, fullDML, t0, "", "UPDATE app.items SET val = 'v2' WHERE id = 1"))
	assertOK(t, "delete item", execTxErrTenant(t, fullDML, t0, "", "DELETE FROM app.items WHERE id = 1"))
	assertOK(t, "truncate item", execTxErrTenant(t, fullDML, t0, "", "TRUNCATE TABLE app.items"))

	// Dropping each required grant denies its operation without ANY TENANT.
	for _, tc := range []struct {
		name string
		drop int
		run  func(*client) error
	}{
		{"INSERT without INSERT", 0, func(c *client) error {
			return execTxErrTenant(t, c, t0, "", "INSERT INTO app.items (id, plan_id, val) VALUES (2, 'pro', 'x')")
		}},
		{"SELECT without SELECT", 1, func(c *client) error {
			return drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id FROM app.items"})
		}},
		{"UPDATE without UPDATE", 2, func(c *client) error {
			return execTxErrTenant(t, c, t0, "", "UPDATE app.items SET val = 'z' WHERE id = 1")
		}},
		{"DELETE without DELETE", 3, func(c *client) error {
			return execTxErrTenant(t, c, t0, "", "DELETE FROM app.items WHERE id = 1")
		}},
		{"TRUNCATE without TRUNCATE", 4, func(c *client) error {
			return execTxErrTenant(t, c, t0, "", "TRUNCATE TABLE app.items")
		}},
		{"LINK to SHARED without SELECT on plans", 5, func(c *client) error {
			return drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id, plan.label FROM app.items"})
		}},
		{"direct SHARED without SELECT on plans", 5, func(c *client) error {
			return drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT id FROM app.plans"})
		}},
	} {
		c := e.newBoundJWTWithCustomRole(t, fmt.Sprintf("nodml_%d", tc.drop), fmt.Sprintf("ndml-%d", tc.drop), dropGrant(dmlGrants, tc.drop)...).client
		assertPermDenied(t, tc.name, tc.run(c))
	}

	// EMIT ASYNC INTO cross-tenant & global destinations requires EMIT ASYNC only (no ANY TENANT).
	asyncOnly := e.newBoundJWTWithCustomRole(t, "async", "as-sub",
		"GRANT EMIT ASYNC ON STREAM app.ev_ten TO %s",
		"GRANT EMIT ASYNC ON STREAM app.ev_glob TO %s",
	).client
	assertOK(t, "EMIT ASYNC cross-tenant", execTxErrTenant(t, asyncOnly, t0, "", "EMIT ASYNC INTO app.ev_ten (tn, kind) VALUES ('ws-1', 'x')"))
	assertOK(t, "EMIT ASYNC global", execTxErrTenant(t, asyncOnly, t0, "", "EMIT ASYNC INTO app.ev_glob (kind) VALUES ('g')"))
	assertPermDenied(t, "sync EMIT with EMIT ASYNC only", execTxErrTenant(t, asyncOnly, t0, "", "EMIT INTO app.ev_ten (kind) VALUES ('sync')"))
	noAsync := e.newBoundJWTWithCustomRole(t, "noasync", "na-sub", "GRANT EMIT ON STREAM app.ev_ten TO %s").client
	assertPermDenied(t, "EMIT ASYNC cross-tenant without EMIT ASYNC", execTxErrTenant(t, noAsync, t0, "", "EMIT ASYNC INTO app.ev_ten (tn, kind) VALUES ('ws-1', 'x')"))
	assertPermDenied(t, "EMIT ASYNC global without EMIT ASYNC", execTxErrTenant(t, noAsync, t0, "", "EMIT ASYNC INTO app.ev_glob (kind) VALUES ('g')"))

	// Single-tenant Stream/Queue/Consumer operation x required-privilege matrix:
	// allow with minimal grants, and PERMISSION_DENIED when dropping each grant.
	type grantCase struct {
		name   string
		grant  string
		allow  func(*testing.T, *client)
		denied func(*testing.T, *client)
	}
	evCases := []grantCase{
		{
			name:  "stream EMIT",
			grant: "GRANT EMIT ON STREAM app.ev_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "sync EMIT stream", execTxErrTenant(t, c, t0, "", "EMIT INTO app.ev_ten (kind) VALUES ('a')"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "stream EMIT without EMIT", execTxErrTenant(t, c, t0, "", "EMIT INTO app.ev_ten (kind) VALUES ('a')"))
			},
		},
		{
			name:  "stream SELECT",
			grant: "GRANT SELECT ON STREAM app.ev_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "SELECT stream", drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT kind FROM app.ev_ten"}))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "stream SELECT without SELECT", drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT kind FROM app.ev_ten"}))
			},
		},
		{
			name:  "stream TRUNCATE",
			grant: "GRANT TRUNCATE ON STREAM app.ev_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "TRUNCATE stream", execTxErrTenant(t, c, t0, "", "TRUNCATE STREAM app.ev_ten"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "stream TRUNCATE without TRUNCATE", execTxErrTenant(t, c, t0, "", "TRUNCATE STREAM app.ev_ten"))
			},
		},
		{
			name:  "queue EMIT",
			grant: "GRANT EMIT ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "sync EMIT queue", execTxErrTenant(t, c, t0, "", "EMIT INTO app.q_ten (kind) VALUES ('a')"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue EMIT without EMIT", execTxErrTenant(t, c, t0, "", "EMIT INTO app.q_ten (kind) VALUES ('a')"))
			},
		},
		{
			name:  "queue SELECT dead_letters",
			grant: "GRANT SELECT ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "SELECT queue dead_letters", drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT kind FROM dead_letters(app.q_ten)"}))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue SELECT without SELECT", drainQueryErr(t, c, &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT kind FROM dead_letters(app.q_ten)"}))
			},
		},
		{
			name:  "queue CONSUME",
			grant: "GRANT CONSUME ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				cs := c.openConsume(t)
				cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "app.q_ten", Tenant: t0}}})
				cs.awaitSubscribed(t)
				cs.close(t)
			},
			denied: func(t *testing.T, c *client) {
				assertConsumeTenantDenied(t, "queue CONSUME without CONSUME", c, "app.q_ten", t0)
			},
		},
		{
			name:  "queue INSERT dead_letters",
			grant: "GRANT INSERT ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "INSERT queue dead_letters", execTxErrTenant(t, c, t0, "", "INSERT INTO dead_letters(app.q_ten) (kind) VALUES ('dlq')"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue INSERT without INSERT", execTxErrTenant(t, c, t0, "", "INSERT INTO dead_letters(app.q_ten) (kind) VALUES ('dlq')"))
			},
		},
		{
			name:  "queue REDRIVE dead_letters",
			grant: "GRANT REDRIVE ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "REDRIVE queue dead_letters", execTxErrTenant(t, c, t0, "", "REDRIVE FROM dead_letters(app.q_ten)"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue REDRIVE without REDRIVE", execTxErrTenant(t, c, t0, "", "REDRIVE FROM dead_letters(app.q_ten)"))
			},
		},
		{
			name:  "queue DELETE dead_letters",
			grant: "GRANT DELETE ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "DELETE queue dead_letters", execTxErrTenant(t, c, t0, "", "DELETE FROM dead_letters(app.q_ten)"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue DELETE without DELETE", execTxErrTenant(t, c, t0, "", "DELETE FROM dead_letters(app.q_ten)"))
			},
		},
		{
			name:  "queue TRUNCATE",
			grant: "GRANT TRUNCATE ON QUEUE app.q_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "TRUNCATE queue", execTxErrTenant(t, c, t0, "", "TRUNCATE QUEUE app.q_ten"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "queue TRUNCATE without TRUNCATE", execTxErrTenant(t, c, t0, "", "TRUNCATE QUEUE app.q_ten"))
			},
		},
		{
			name:  "consumer CONSUME",
			grant: "GRANT CONSUME ON CONSUMER app.c_ten TO %s",
			allow: func(t *testing.T, c *client) {
				cs := c.openConsume(t)
				cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "app.c_ten", Tenant: t0}}})
				cs.awaitSubscribed(t)
				cs.close(t)
			},
			denied: func(t *testing.T, c *client) {
				assertConsumeTenantDenied(t, "consumer CONSUME without CONSUME", c, "app.c_ten", t0)
			},
		},
		{
			name:  "consumer SEEK",
			grant: "GRANT SEEK ON CONSUMER app.c_ten TO %s",
			allow: func(t *testing.T, c *client) {
				assertOK(t, "SEEK consumer", execTxErrTenant(t, c, t0, "", "SEEK CONSUMER app.c_ten TO EARLIEST"))
			},
			denied: func(t *testing.T, c *client) {
				assertPermDenied(t, "consumer SEEK without SEEK", execTxErrTenant(t, c, t0, "", "SEEK CONSUMER app.c_ten TO EARLIEST"))
			},
		},
	}
	evGrants := make([]string, len(evCases))
	for i, gc := range evCases {
		evGrants[i] = gc.grant
	}
	evClient := e.newBoundJWTWithCustomRole(t, "ev", "ev-sub", evGrants...).client
	for _, gc := range evCases {
		gc.allow(t, evClient)
	}
	for i, gc := range evCases {
		dropped := e.newBoundJWTWithCustomRole(t, fmt.Sprintf("noev_%d", i), fmt.Sprintf("nev-%d", i), dropGrant(evGrants, i)...).client
		gc.denied(t, dropped)
	}
}

func TestAuthJWTScopeMatrixLifecycleFenceAndPurge(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE TABLE lc_items (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
	); err != nil {
		t.Fatal(err)
	}
	t0 := jwtMatrixTK0(jwtMatrixID0)
	t1 := jwtMatrixTK0(jwtMatrixID1)
	ft := fenceToken("j")

	fencerCaller := e.newBoundJWTWithCustomRole(t, "fencer", "fence-jwt-sub-01", "GRANT FENCE ON TENANT TYPE tk_string TO %s")
	fencer, issName, sub := fencerCaller.client, fencerCaller.issName, fencerCaller.sub
	purger := e.newBoundJWTWithCustomRole(t, "purger", "purge-jwt-sub-01", "GRANT PURGE ON TENANT TYPE tk_string TO %s").client
	emptyJWT := e.newBoundJWTWithCustomRole(t, "empty_lc", "empty-sub").client

	// Minimal FENCE without ANY TENANT works on (T_0, id_0) and records (token_issuer_name, subject) in system.tenant_fences.
	assertOK(t, "JWT FENCE TENANT", execTxErrTenant(t, fencer, t0, ft, "FENCE TENANT"))
	mon := e.newRoleClient(t, "mon_lc", "GRANT monitor TO %s")
	rows := queryStrings(t, mon, nil, "CROSS TENANT SELECT token_issuer_name, subject FROM system.tenant_fences WHERE tenant = '"+jwtMatrixID0+"'")
	if len(rows) != 1 || rows[0][0] != issName || rows[0][1] != sub {
		t.Fatalf("system.tenant_fences = %v, want [[%q %q]]", rows, issName, sub)
	}
	assertOK(t, "JWT UNFENCE TENANT", execTxErrTenant(t, fencer, t0, ft, "UNFENCE TENANT"))
	assertPermDenied(t, "JWT FENCE foreign tenant", execTxErrTenant(t, fencer, t1, ft, "FENCE TENANT"))
	assertPermDenied(t, "empty JWT FENCE own tenant", execTxErrTenant(t, emptyJWT, t0, ft, "FENCE TENANT"))
	assertPermDenied(t, "purger JWT FENCE own tenant", execTxErrTenant(t, purger, t0, ft, "FENCE TENANT"))

	// Minimal PURGE without ANY TENANT works on (T_0, id_0) and is denied on foreign tenant or without PURGE.
	assertOK(t, "seed lc_items t0", execTxErrTenant(t, e.admin, t0, "", "INSERT INTO lc_items (id) VALUES (1)"))
	assertOK(t, "JWT PURGE TENANT", execTxErrTenant(t, purger, t0, "", "PURGE TENANT"))
	assertPermDenied(t, "JWT PURGE foreign tenant", execTxErrTenant(t, purger, t1, "", "PURGE TENANT"))
	assertPermDenied(t, "empty JWT PURGE own tenant", execTxErrTenant(t, emptyJWT, t0, "", "PURGE TENANT"))
	assertPermDenied(t, "fencer JWT PURGE own tenant", execTxErrTenant(t, fencer, t0, "", "PURGE TENANT"))
}

func TestAuthJWTScopeMatrixSystemViewsDoubleLock(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	t0 := jwtMatrixTK0(jwtMatrixID0)

	// Even admin and monitor tenant-bound JWTs hit the double lock on Categories 1A, 1B, 2, 3B.
	admJWT := e.newBoundJWTClient(t, "svadm", jwtMatrixID0, "sv-adm", []string{"admin"}).client
	monJWT := e.newBoundJWTClient(t, "svmon", jwtMatrixID0, "sv-mon", []string{"monitor"}).client
	emptyJWT := e.newBoundJWTWithCustomRole(t, "svemp", "sv-emp").client
	mode1Grants := []string{
		"GRANT SELECT ON TABLE system.table_tenants TO %s",
		"GRANT SELECT ON TABLE system.stream_tenants TO %s",
		"GRANT SELECT ON TABLE system.queue_tenants TO %s",
		"GRANT SELECT ON TABLE system.consumer_tenants TO %s",
		"GRANT SELECT ON TABLE system.auto_increments TO %s",
		"GRANT SELECT ON TABLE system.jobs TO %s",
	}
	mode1JWT := e.newBoundJWTWithCustomRole(t, "svm1", "sv-m1", mode1Grants...).client

	for _, v := range systemviews.All() {
		spec := authMatrixViews.Get(v)
		if !spec.built {
			continue
		}
		name := v.String()
		t.Run(v.Name(), func(t *testing.T) {
			if spec.category == "1A" || spec.category == "1B" || spec.category == "2" || spec.category == "3B" {
				req := &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT * FROM " + name}
				assertInvalidReq(t, "bound admin "+name, drainQueryErr(t, admJWT, req))
				assertInvalidReq(t, "bound monitor "+name, drainQueryErr(t, monJWT, req))
				assertInvalidReq(t, "bound empty "+name, drainQueryErr(t, emptyJWT, req))
				assertPermDenied(t, "bound admin omitted tenant "+name, drainQueryErr(t, admJWT, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + name}))
			}
			if spec.mode1 {
				req := &osmiav1.QueryRequest{Tenant: t0, Sql: "SELECT * FROM " + name}
				assertOK(t, "bound mode1 grants "+name, drainQueryErr(t, mode1JWT, req))
				assertOK(t, "bound monitor "+name, drainQueryErr(t, monJWT, req))
				assertPermDenied(t, "bound empty "+name, drainQueryErr(t, emptyJWT, req))
				if v == systemviews.AutoIncrements {
					tx := mode1JWT.begin(t, &osmiav1.BeginTx{Tenant: t0, ReadOnly: true})
					out, _ := tx.call(t, "Execute", executeMessage(sqlStep("SELECT * FROM system.auto_increments")))
					if out.code != 0 {
						t.Errorf("bound mode1 read-only tx system.auto_increments = %s", out)
					}
					_, _ = tx.call(t, "Commit", commitMessage)
				}
			}
			if spec.mode3 {
				crossReq := &osmiav1.QueryRequest{Tenant: t0, Sql: "CROSS TENANT SELECT * FROM " + name}
				assertInvalidReq(t, "bound admin CROSS TENANT "+name, drainQueryErr(t, admJWT, crossReq))
				assertInvalidReq(t, "bound monitor CROSS TENANT "+name, drainQueryErr(t, monJWT, crossReq))
				assertPermDenied(t, "bound monitor CROSS TENANT omitted tenant "+name, drainQueryErr(t, monJWT, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT * FROM " + name}))
			}
		})
	}
}

func TestAuthJWTScopeMatrixStreamsConsumeExtendAndJobs(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE QUEUE job_q (tn tk_string, id INT64) TENANT KEY (tn)",
		"CREATE TABLE job_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id), ON DELETE EMIT INTO job_q (id) VALUES (id)) TENANT KEY (tn)",
		"CREATE TABLE job_src (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE STREAM s_ten (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER c_ten ON s_ten",
		"CREATE QUEUE q_ten (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE STREAM s_glob (kind STRING)",
		"CREATE CONSUMER c_glob ON s_glob",
	); err != nil {
		t.Fatal(err)
	}
	t0 := jwtMatrixTK0(jwtMatrixID0)
	t1 := jwtMatrixTK0(jwtMatrixID1)

	consJWT := e.newBoundJWTWithCustomRole(t, "cons", "cons-sub",
		"GRANT CONSUME ON CONSUMER public.c_ten TO %s",
		"GRANT CONSUME ON QUEUE public.q_ten TO %s",
		"GRANT CONSUME ON CONSUMER public.c_glob TO %s",
	).client
	emitJWT := e.newBoundJWTWithCustomRole(t, "emit", "emit-sub",
		"GRANT EMIT ON STREAM public.s_ten TO %s",
		"GRANT EMIT ON STREAM public.s_glob TO %s",
	).client
	jobJWT := e.newBoundJWTWithCustomRole(t, "job", "job-sub",
		"GRANT SELECT, INSERT, JOB ON TABLE public.job_tbl TO %s",
		"GRANT SELECT, JOB ON TABLE public.job_src TO %s",
	).client
	noJobJWT := e.newBoundJWTWithCustomRole(t, "nojob", "nojob-sub",
		"GRANT SELECT, INSERT ON TABLE public.job_tbl TO %s",
		"GRANT SELECT ON TABLE public.job_src TO %s",
	).client
	admJWT := e.newBoundJWTClient(t, "rpcadm", jwtMatrixID0, "rpc-adm", []string{"admin"}).client

	// Single-tenant Consume succeeds on (T_0, id_0) for Consumer and Queue; denied on omitted/foreign tenant or global target.
	cs := consJWT.openConsume(t)
	cs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.c_ten", Tenant: t0}}})
	cs.awaitSubscribed(t)
	assertOK(t, "emit event for c_ten", execTxErrTenant(t, emitJWT, t0, "", "EMIT INTO public.s_ten (kind) VALUES ('hi')"))
	cs.credit(t, 1)
	msg := cs.next(t)
	// Extend(delivery) on (T_0, id_0) succeeds with CONSUME and fails with PERMISSION_DENIED without CONSUME or on foreign tenant.
	_, err := consJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.c_ten"}})
	assertOK(t, "bound Extend delivery", err)
	_, err = emitJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.c_ten"}})
	assertPermDenied(t, "bound Extend delivery without CONSUME", err)
	_, err = consJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t1, Receipt: msg.GetReceipt(), Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.c_ten"}})
	assertPermDenied(t, "bound Extend delivery foreign tenant", err)
	cs.close(t)

	// Queue Consume on (T_0, id_0).
	qcs := consJWT.openConsume(t)
	qcs.send(t, &osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.q_ten", Tenant: t0}}})
	qcs.awaitSubscribed(t)
	qcs.close(t)

	// Scheduled Extend on (T_0, id_0).
	res, err := emitJWT.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant: t0,
		Steps:  []*osmiav1.SqlStep{sqlStep("EMIT INTO public.s_ten (kind) VALUES ('later') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt")},
	})
	assertOK(t, "emit scheduled event", err)
	schedReceipt := receiptOf(t, res.GetResults()[0]).GetStringValue()
	_, err = emitJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: schedReceipt, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "public.s_ten"}})
	assertOK(t, "bound Extend scheduled", err)
	_, err = consJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: schedReceipt, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "public.s_ten"}})
	assertPermDenied(t, "bound Extend scheduled without EMIT", err)

	// Omitted/foreign tenant Consume and global Consume/Extend are denied even for bound admin JWT.
	assertConsumeTenantDenied(t, "bound admin c_ten omitted tenant", admJWT, "public.c_ten", nil)
	assertConsumeTenantDenied(t, "bound admin c_ten foreign tenant", admJWT, "public.c_ten", t1)
	assertConsumeTenantDenied(t, "bound admin c_ten same-id different-type", admJWT, "public.c_ten", jwtMatrixTK1(jwtMatrixID0))
	assertConsumeTenantDenied(t, "bound admin global c_glob with t0", admJWT, "public.c_glob", t0)
	assertConsumeTenantDenied(t, "bound admin global c_glob omitted tenant", admJWT, "public.c_glob", nil)
	_, err = admJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.c_ten"}})
	assertPermDenied(t, "bound admin Extend delivery omitted tenant", err)
	_, err = admJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Receipt: "bad", Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "public.s_ten"}})
	assertPermDenied(t, "bound admin Extend scheduled omitted tenant", err)
	_, err = admJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.c_glob"}})
	assertPermDenied(t, "bound admin Extend global delivery with t0", err)
	_, err = admJWT.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: t0, Receipt: "bad", Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: "public.s_glob"}})
	assertPermDenied(t, "bound admin Extend global scheduled with t0", err)

	// StartJob / ControlJob on (T_0, id_0) pass Entry Cap to UNIMPLEMENTED vs PERMISSION_DENIED.
	const jobSQL = "START JOB INSERT INTO public.job_tbl (id) SELECT id FROM public.job_src"
	_, err = jobJWT.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: t0, Sql: jobSQL})
	assertCode(t, "bound StartJob with JOB", err, connect.CodeUnimplemented)
	_, err = noJobJWT.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: t0, Sql: jobSQL})
	assertPermDenied(t, "bound StartJob without JOB", err)
	_, err = admJWT.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: t1, Sql: jobSQL})
	assertPermDenied(t, "bound admin StartJob foreign tenant", err)
	_, err = admJWT.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: jobSQL})
	assertPermDenied(t, "bound admin StartJob omitted tenant", err)
	_, err = jobJWT.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: t0, Sql: "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"})
	assertCode(t, "bound ControlJob on t0", err, connect.CodeNotFound)
	_, err = admJWT.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: t1, Sql: "PAUSE JOB 'j1'"})
	assertPermDenied(t, "bound admin ControlJob foreign tenant", err)
	_, err = admJWT.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j1'"})
	assertPermDenied(t, "bound admin ControlJob omitted tenant", err)
}

func TestAuthJWTScopeMatrixUnboundDenialsAndReplay(t *testing.T) {
	parallel(t)
	e := newJWTMatrixEnv(t)
	if err := execCatalogErr(t, e.admin,
		"CREATE TABLE rp_tbl (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE TABLE alt_tbl (tn tk_alt, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)",
		"CREATE STREAM rp_s (kind STRING)",
		"CREATE CONSUMER rp_c ON rp_s",
		"CREATE QUEUE rp_q (kind STRING)",
		"CREATE SCHEDULE rp_sc WITH (cron = '0 * * * *')",
		"CREATE STREAM rp_ts (tn tk_string, kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER rp_tc ON rp_ts",
	); err != nil {
		t.Fatal(err)
	}
	t0 := jwtMatrixTK0(jwtMatrixID0)
	t0Pop := jwtMatrixTK0(jwtMatrixID1)
	t1SameID := jwtMatrixTK1(jwtMatrixID0)
	t1Empty := jwtMatrixTK1("alt-empty")
	t1Pop := jwtMatrixTK1("alt-pop")
	assertOK(t, "populate t0Pop", execTxErrTenant(t, e.admin, t0Pop, "", "INSERT INTO rp_tbl (id) VALUES (1)"))
	assertOK(t, "populate t1Pop", execTxErrTenant(t, e.admin, t1Pop, "", "INSERT INTO alt_tbl (id) VALUES (1)"))

	admCaller := e.newBoundJWTClient(t, "ubadm", jwtMatrixID0, "ub-adm", []string{"admin"})
	monCaller := e.newBoundJWTClient(t, "ubmon", jwtMatrixID0, "ub-mon", []string{"monitor"})
	boundCallers := []struct {
		label  string
		caller jwtTestCaller
	}{
		{"bound admin", admCaller},
		{"bound monitor", monCaller},
	}

	// Build complete Control statement coverage derived from defs/statements.txtpb.
	ctrlByKind := map[statements.Kind][]string{
		statements.PauseConsumer:    {"PAUSE CONSUMER rp_c"},
		statements.ResumeConsumer:   {"RESUME CONSUMER rp_c"},
		statements.PauseQueue:       {"PAUSE QUEUE rp_q"},
		statements.ResumeQueue:      {"RESUME QUEUE rp_q"},
		statements.PauseSchedule:    {"PAUSE SCHEDULE rp_sc"},
		statements.ResumeSchedule:   {"RESUME SCHEDULE rp_sc"},
		statements.PauseOutbox:      {"PAUSE OUTBOX"},
		statements.ResumeOutbox:     {"RESUME OUTBOX"},
		statements.PauseBackground:  {"PAUSE BACKGROUND"},
		statements.ResumeBackground: {"RESUME BACKGROUND"},
		statements.DropOutbox: {
			"DROP OUTBOX FROM GLOBAL",
			"DROP OUTBOX FROM TENANT tk_string '" + jwtMatrixID0 + "'",
		},
		statements.KillQuery:    {"KILL QUERY 'q1'"},
		statements.KillWatch:    {"KILL WATCH 'w1'"},
		statements.AlterCluster: {"ALTER CLUSTER SET (min_version = '0.1.0')"},
	}
	var ctrlSQLs []string
	for _, k := range statements.All() {
		if !k.Class().Sends(statements.RpcControl) {
			continue
		}
		sqls, ok := ctrlByKind[k]
		if !ok || len(sqls) == 0 {
			t.Fatalf("missing Control authorization test SQL for statement kind %s", k.Name())
		}
		ctrlSQLs = append(ctrlSQLs, sqls...)
	}

	for _, bc := range boundCallers {
		if st := httpStatusBearer(t, e.s, "/metrics", bc.caller.rawToken); st != http.StatusForbidden {
			t.Errorf("%s JWT /metrics = HTTP %d, want 403", bc.label, st)
		}
		for _, ddl := range []string{
			"CREATE ROLE denied_by_scope",
			"CREATE TOKEN ISSUER denied_iss FOR 'https://denied.example' WITH (jwks_url = '" + e.srv.URL() + "', audience = 'x', roles = ARRAY['admin'])",
			"ALTER TOKEN ISSUER " + bc.caller.issName + " SET (audience = 'other')",
			"DROP TOKEN ISSUER " + bc.caller.issName,
		} {
			assertPermDenied(t, bc.label+" ExecuteCatalogTx "+ddl, execCatalogErr(t, bc.caller.client, ddl))
		}
		for _, ctrl := range ctrlSQLs {
			_, err := bc.caller.client.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: ctrl})
			assertPermDenied(t, bc.label+" Control "+ctrl, err)
		}
	}

	// Uniform PERMISSION_DENIED on foreign (T_0, id_1), (T_1, id_0) empty &
	// populated, (T_1, id_1), and omitted tenant across Query, ExecuteTx,
	// Consume, Extend, StartJob, and ControlJob.
	admMat := newAuthMatrixClient(t, e.s, admCaller.rawToken)
	assertUniform := func(label string, pairs []struct {
		name string
		a, b outcome
	}) {
		t.Helper()
		for _, pair := range pairs {
			if pair.a.code != connect.CodePermissionDenied || pair.b.code != connect.CodePermissionDenied {
				t.Errorf("%s %s codes = (%s, %s), want PermissionDenied", label, pair.name, pair.a.code, pair.b.code)
			}
			if pair.a.reason != pair.b.reason || pair.a.message != pair.b.message || !maps.Equal(pair.a.metadata, pair.b.metadata) {
				t.Errorf("%s %s outcomes differ: %+v vs %+v", label, pair.name, pair.a, pair.b)
			}
		}
	}
	txCall := func(tn *osmiav1.TenantKey) outcome {
		return admMat.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tn, Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO rp_tbl (id) VALUES (10)")}})
	}
	qCall := func(tn *osmiav1.TenantKey, sql string) outcome {
		got, _ := admMat.query(t, &osmiav1.QueryRequest{Tenant: tn, Sql: sql})
		return got
	}
	extCall := func(tn *osmiav1.TenantKey) outcome {
		_, err := admCaller.client.db.Extend(t.Context(), &osmiav1.ExtendRequest{Tenant: tn, Receipt: "bad", Target: &osmiav1.ExtendRequest_Delivery{Delivery: "public.rp_tc"}})
		return outcomeOf(t, "Extend", nil, err)
	}
	startJobCall := func(tn *osmiav1.TenantKey) outcome {
		_, err := admCaller.client.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tn, Sql: "START JOB INSERT INTO public.rp_tbl (id) SELECT id FROM public.rp_tbl"})
		return outcomeOf(t, "StartJob", nil, err)
	}
	ctrlJobCall := func(tn *osmiav1.TenantKey) outcome {
		_, err := admCaller.client.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tn, Sql: "PAUSE JOB 'j1'"})
		return outcomeOf(t, "ControlJob", nil, err)
	}

	// Capture (T_1, id_0) while empty, then populate it and capture again.
	txT1SameEmpty := txCall(t1SameID)
	qT1SameEmpty := qCall(t1SameID, "SELECT id FROM alt_tbl")
	extT1SameEmpty := extCall(t1SameID)
	sjT1SameEmpty := startJobCall(t1SameID)
	cjT1SameEmpty := ctrlJobCall(t1SameID)
	assertConsumeTenantDenied(t, "bound admin Consume (T1, id0) empty", admCaller.client, "public.rp_tc", t1SameID)

	assertOK(t, "populate t1SameID", execTxErrTenant(t, e.admin, t1SameID, "", "INSERT INTO alt_tbl (id) VALUES (1)"))
	txT1SamePop := txCall(t1SameID)
	qT1SamePop := qCall(t1SameID, "SELECT id FROM alt_tbl")
	extT1SamePop := extCall(t1SameID)
	sjT1SamePop := startJobCall(t1SameID)
	cjT1SamePop := ctrlJobCall(t1SameID)
	assertConsumeTenantDenied(t, "bound admin Consume (T1, id0) pop", admCaller.client, "public.rp_tc", t1SameID)

	outT0Pop := txCall(t0Pop)
	outT0Empty := txCall(jwtMatrixTK0("ws-empty"))
	outT1Pop := txCall(t1Pop)
	outT1Empty := txCall(t1Empty)
	outOmit := txCall(nil)
	assertUniform("ExecuteTx", []struct {
		name string
		a, b outcome
	}{
		{"T0 pop vs empty", outT0Pop, outT0Empty},
		{"T1 pop vs empty", outT1Pop, outT1Empty},
		{"T1 same-ID pop vs empty", txT1SamePop, txT1SameEmpty},
		{"T0 vs T1 same-ID", outT0Pop, txT1SamePop},
		{"T0 vs T1", outT0Pop, outT1Pop},
		{"T0 vs omitted", outT0Pop, outOmit},
	})
	qT0Pop := qCall(t0Pop, "SELECT id FROM rp_tbl")
	qOmit := qCall(nil, "SELECT id FROM rp_tbl")
	assertUniform("Query", []struct {
		name string
		a, b outcome
	}{
		{"T1 same-ID pop vs empty", qT1SamePop, qT1SameEmpty},
		{"T0 vs T1 same-ID", qT0Pop, qT1SamePop},
		{"T0 vs omitted", qT0Pop, qOmit},
	})
	extT0Pop := extCall(t0Pop)
	extOmit := extCall(nil)
	assertUniform("Extend", []struct {
		name string
		a, b outcome
	}{
		{"T1 same-ID pop vs empty", extT1SamePop, extT1SameEmpty},
		{"T0 vs T1 same-ID", extT0Pop, extT1SamePop},
		{"T0 vs omitted", extT0Pop, extOmit},
	})
	sjT0Pop := startJobCall(t0Pop)
	sjOmit := startJobCall(nil)
	assertUniform("StartJob", []struct {
		name string
		a, b outcome
	}{
		{"T1 same-ID pop vs empty", sjT1SamePop, sjT1SameEmpty},
		{"T0 vs T1 same-ID", sjT0Pop, sjT1SamePop},
		{"T0 vs omitted", sjT0Pop, sjOmit},
	})
	cjT0Pop := ctrlJobCall(t0Pop)
	cjOmit := ctrlJobCall(nil)
	assertUniform("ControlJob", []struct {
		name string
		a, b outcome
	}{
		{"T1 same-ID pop vs empty", cjT1SamePop, cjT1SameEmpty},
		{"T0 vs T1 same-ID", cjT0Pop, cjT1SamePop},
		{"T0 vs omitted", cjT0Pop, cjOmit},
	})

	// Bidirectional cross-credential 0x05 idempotency_key replay:
	// 1) static-token write -> tenant-bound JWT replay succeeds (replayed=true)
	// 2) tenant-bound JWT write -> unbound static-token WITHOUT ANY TENANT fails with PERMISSION_DENIED
	staticWithAny := e.newRoleClient(t, "st_any",
		"GRANT ANY TENANT ON TENANT TYPE tk_string TO %s",
		"GRANT INSERT ON TABLE public.rp_tbl TO %s",
	)
	staticNoAny := e.newRoleClient(t, "st_noany",
		"GRANT INSERT ON TABLE public.rp_tbl TO %s",
	)
	jwtWriter := e.newBoundJWTWithCustomRole(t, "rpjwt", "rp-sub",
		"GRANT INSERT ON TABLE public.rp_tbl TO %s",
	).client
	const k1 = "k-static-to-jwt"
	const k2 = "k-jwt-to-static"
	step1 := sqlStep("INSERT INTO public.rp_tbl (id) VALUES (101)")
	step2 := sqlStep("INSERT INTO public.rp_tbl (id) VALUES (102)")

	r1, err := staticWithAny.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         t0,
		IdempotencyKey: k1,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{step1},
	})
	assertOK(t, "static write k1", err)
	if r1.GetReplayed() {
		t.Fatalf("initial static write k1 unexpectedly replayed")
	}
	r1Replay, err := jwtWriter.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         t0,
		IdempotencyKey: k1,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{step1},
	})
	assertOK(t, "bound JWT replay of static write k1", err)
	if !r1Replay.GetReplayed() {
		t.Fatalf("bound JWT replay of k1 returned replayed=false, want true")
	}

	r2, err := jwtWriter.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         t0,
		IdempotencyKey: k2,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{step2},
	})
	assertOK(t, "bound JWT write k2", err)
	if r2.GetReplayed() {
		t.Fatalf("initial bound JWT write k2 unexpectedly replayed")
	}
	_, err = staticNoAny.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         t0,
		IdempotencyKey: k2,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{step2},
	})
	assertPermDenied(t, "unbound static without ANY TENANT replaying k2", err)
	r2Replay, err := staticWithAny.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
		Tenant:         t0,
		IdempotencyKey: k2,
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          []*osmiav1.SqlStep{step2},
	})
	assertOK(t, "unbound static with ANY TENANT replaying k2", err)
	if !r2Replay.GetReplayed() {
		t.Fatalf("unbound static replay of k2 returned replayed=false, want true")
	}
}
