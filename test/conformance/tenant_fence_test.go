package conformance

import (
	"encoding/base64"
	"errors"
	"io"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file fence a tenant with FENCE TENANT, send the
// requests of the tenant with and without its fence_token, and remove the
// fence with UNFENCE TENANT.

// createFencedTable is a table of the tenants of tk_string.
const createFencedTable = "CREATE TABLE fenced (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)"

// fenceToken returns a fence token in its canonical form, made of the 32
// bytes of seed, which the test repeats.
func fenceToken(seed string) string {
	return "osmia_fence_" + base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat(seed, 32)[:32]))
}

// fenceClient is a client of a test of the fences, which sends the
// requests of the tenant a of tk_string. The outcomes of its requests are
// not compared between the combinations of a scenario: each fence has a
// fence ID of its own, which the rows and the errors show.
type fenceClient struct {
	*client
}

// tx sends the statements steps as one transaction of the tenant a with the
// fence_token token.
func (c fenceClient) tx(t *testing.T, token string, steps ...*osmiav1.SqlStep) outcome {
	t.Helper()
	return c.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: token, Steps: steps})
}

// send1 sends req as one transaction in the send mode of c, and returns the
// outcome and the response.
func (c fenceClient) send1(t *testing.T, req *osmiav1.ExecuteTxRequest) outcome {
	t.Helper()
	o, _ := c.sendResponse(t, req)
	return o
}

// sendResponse sends req as send1 does, and also returns the response.
func (c fenceClient) sendResponse(t *testing.T, req *osmiav1.ExecuteTxRequest) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	res, err := c.send(t.Context(), req)
	return outcomeOf(t, "ExecuteTx", res, err), res
}

// queryOf calls Query with req, and reads every part of its result, as the
// method query of a client does.
func (c fenceClient) queryOf(t *testing.T, req *osmiav1.QueryRequest) (outcome, *osmiav1.QueryResponse) {
	t.Helper()
	all := &osmiav1.QueryResponse{}
	stream, err := c.db.Query(t.Context(), req)
	if err != nil {
		return outcomeOf(t, "Query", nil, err), all
	}
	defer func() {
		if cerr := stream.Close(); cerr != nil {
			t.Errorf("close the stream of Query: %v", cerr)
		}
	}()
	for first := true; ; first = false {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return outcomeOf(t, "Query", all, nil), all
		}
		if err != nil {
			return outcomeOf(t, "Query", nil, err), all
		}
		if first {
			all.Columns = part.GetColumns()
		}
		all.Rows = append(all.Rows, part.GetRows()...)
	}
}

// ok sends the statements as tx does, and fails the test unless they
// commit.
func (c fenceClient) ok(t *testing.T, what, token string, steps ...*osmiav1.SqlStep) {
	t.Helper()
	if got := c.tx(t, token, steps...); got.code != 0 {
		t.Fatalf("%s = %v, want a commit", what, got)
	}
}

// read runs SELECT k FROM fenced with Query, for the tenant a with the
// fence_token token, and returns the outcome and the number of the rows.
func (c fenceClient) read(t *testing.T, token string) (outcome, int) {
	t.Helper()
	got, res := c.queryOf(t, &osmiav1.QueryRequest{Tenant: tenantKey("a"), FenceToken: token, Sql: "SELECT k FROM fenced"})
	return got, len(res.GetRows())
}

// fences returns the fence ID of each row of system.tenant_fences, and
// fails the test unless each row is a fence of the tenant a, at a time,
// with no token, issuer, or subject.
func (c fenceClient) fences(t *testing.T) []string {
	t.Helper()
	got, res := c.queryOf(t, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT tenant_type, tenant, fence_id, fenced_at IS NOT NULL, token_name, token_issuer_name, subject FROM system.tenant_fences"})
	if got.code != 0 {
		t.Fatalf("the query of system.tenant_fences = %v, want its rows", got)
	}
	var out []string
	for _, r := range res.GetRows() {
		v := r.GetValues()
		if v[0].GetStringValue() != "public.tk_string" || v[1].GetStringValue() != "a" || !v[3].GetBoolValue() ||
			!isNull(v[4]) || !isNull(v[5]) || !isNull(v[6]) {
			t.Fatalf("system.tenant_fences has the row %v, want a fence of the tenant public.tk_string a", r)
		}
		out = append(out, v[2].GetUuidValue())
	}
	return out
}

// wantFenced fails the test unless got is TENANT_FENCED of the tenant a,
// with the fence ID fenceID in its metadata, or with none for "". The
// index of the statement is not checked: the fence refuses a batch before
// its statements, and an interactive transaction at its first statement.
func wantFenced(t *testing.T, what string, got outcome, fenceID string) {
	t.Helper()
	id, has := got.metadata["fenceId"]
	if got.code != connect.CodeFailedPrecondition || got.reason != "TENANT_FENCED" || got.metadata["tenantType"] != "public.tk_string" ||
		got.metadata["tenant"] != "a" || has != (fenceID != "") || id != fenceID {
		t.Fatalf("%s = %v, want TENANT_FENCED of the tenant public.tk_string a with the fence ID %q", what, got, fenceID)
	}
}

// wantFailure fails the test unless got failed with the code code and the
// reason reason.
func wantFailure(t *testing.T, what string, got outcome, code connect.Code, reason string) {
	t.Helper()
	if got.code != code || got.reason != reason {
		t.Fatalf("%s = %v, want %s", what, got, reason)
	}
}

// fencedTenants returns the sum of osmia_fenced_tenants on s, and fails the
// test when a series is not of a Tenant Shard.
func fencedTenants(t *testing.T, s *osmiaServer) float64 {
	t.Helper()
	var n float64
	for _, m := range endpointsScrape(t, s)["osmia_fenced_tenants"].GetMetric() {
		if id := endpointsLabels(m)["shard_id"]; !strings.HasPrefix(id, "shard_") {
			t.Errorf("osmia_fenced_tenants has a series of the shard %q, which is not a Tenant Shard", id)
		}
		n += m.GetGauge().GetValue()
	}
	return n
}

// FENCE TENANT fences the tenant of the request with the fence_token of the
// request, and each request of the tenant then runs only with that token:
// ExecuteTx and Transaction, Query, StartJob, and ControlJob but for PAUSE
// JOB and KILL JOB without a token. Another tenant runs as before. FENCE
// TENANT REPLACE takes over the fence whose fence ID it names, with a new
// fence ID, and UNFENCE TENANT removes the fence, after which a request
// with the token fails. system.tenant_fences and osmia_fenced_tenants show
// the fence while it lasts.
func TestTenantFenceGatesTheRequestsOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := fenceClient{newClient(t, s, c.entryPoint)}
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createFencedTable))
			ta, tb := fenceToken("a"), fenceToken("b")
			insert := func(k int64) *osmiav1.SqlStep { return sqlStep("INSERT INTO fenced (k) VALUES ($p1)", int64Value(k)) }

			wantFailure(t, "FENCE TENANT without a fence_token", cl.tx(t, "", sqlStep("FENCE TENANT")), connect.CodeInvalidArgument, "INVALID_REQUEST")
			wantFailure(t, "UNFENCE TENANT of a tenant that is not fenced", cl.tx(t, "", sqlStep("UNFENCE TENANT")), connect.CodeFailedPrecondition, "INVALID_STATE")
			wantFenced(t, "a write with a fence_token of a tenant that is not fenced", cl.tx(t, ta, insert(1)), "")

			cl.ok(t, "FENCE TENANT and a write", ta, sqlStep("FENCE TENANT"), insert(1))
			first := cl.fences(t)
			if len(first) != 1 {
				t.Fatalf("system.tenant_fences has the fences %v after FENCE TENANT, want one", first)
			}
			if n := fencedTenants(t, s); n != 1 {
				t.Errorf("osmia_fenced_tenants counts %v tenants, want 1", n)
			}
			cl.ok(t, "FENCE TENANT with the fence_token of the fence", ta, sqlStep("FENCE TENANT"))
			if again := cl.fences(t); len(again) != 1 || again[0] != first[0] {
				t.Fatalf("FENCE TENANT with the fence_token of the fence changed the fences from %v to %v", first, again)
			}
			wantFenced(t, "a write without a fence_token", cl.tx(t, "", insert(2)), first[0])
			wantFenced(t, "a write with another fence_token", cl.tx(t, tb, insert(2)), first[0])
			cl.ok(t, "a write with the fence_token of the fence", ta, insert(2))
			if got := cl.send1(t, inTenant("b", insert(3))); got.code != 0 {
				t.Fatalf("a write of another tenant = %v, want a commit", got)
			}
			got, _ := cl.read(t, "")
			wantFenced(t, "Query without a fence_token", got, first[0])
			if got, n := cl.read(t, ta); got.code != 0 || n != 2 {
				t.Fatalf("Query with the fence_token of the fence = %v with %d rows, want 2 rows", got, n)
			}
			job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: tenantKey("a"), Sql: "START JOB DELETE FROM fenced"})
			wantFenced(t, "StartJob without a fence_token", outcomeOf(t, "StartJob", job, err), first[0])
			control, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("a"), Sql: "RESUME JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"})
			wantFenced(t, "RESUME JOB without a fence_token", outcomeOf(t, "ControlJob", control, err), first[0])
			control, err = cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: tenantKey("a"), Sql: "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'"})
			if got := outcomeOf(t, "ControlJob", control, err); got.reason == "TENANT_FENCED" {
				t.Errorf("PAUSE JOB without a fence_token = %v, want no TENANT_FENCED", got)
			}

			wantFenced(t, "FENCE TENANT with another fence_token", cl.tx(t, tb, sqlStep("FENCE TENANT")), first[0])
			wantFenced(t, "FENCE TENANT REPLACE of another fence ID", cl.tx(t, tb, sqlStep("FENCE TENANT REPLACE $p1", uuidValue("ffffffff-ffff-7fff-bfff-ffffffffffff"))), first[0])
			cl.ok(t, "FENCE TENANT REPLACE of the fence ID", tb, sqlStep("FENCE TENANT REPLACE $p1", uuidValue(first[0])))
			second := cl.fences(t)
			if len(second) != 1 || second[0] == first[0] {
				t.Fatalf("FENCE TENANT REPLACE gave the fences %v, want one with a new fence ID", second)
			}
			wantFenced(t, "a write with the fence_token before the take over", cl.tx(t, ta, insert(4)), second[0])
			wantFailure(t, "a statement after UNFENCE TENANT", cl.tx(t, tb, sqlStep("UNFENCE TENANT"), insert(4)), connect.CodeInvalidArgument, "INVALID_REQUEST")
			wantFailure(t, "FENCE TENANT after a statement", cl.tx(t, tb, insert(4), sqlStep("FENCE TENANT")), connect.CodeInvalidArgument, "INVALID_REQUEST")
			wantFenced(t, "UNFENCE TENANT without a fence_token", cl.tx(t, "", sqlStep("UNFENCE TENANT")), second[0])

			cl.ok(t, "UNFENCE TENANT with the fence_token of the fence", tb, sqlStep("UNFENCE TENANT"))
			if fences := cl.fences(t); len(fences) != 0 {
				t.Fatalf("system.tenant_fences has the fences %v after UNFENCE TENANT, want none", fences)
			}
			if n := fencedTenants(t, s); n != 0 {
				t.Errorf("osmia_fenced_tenants counts %v tenants after UNFENCE TENANT, want 0", n)
			}
			wantFenced(t, "a write with the fence_token after UNFENCE TENANT", cl.tx(t, tb, insert(4)), "")
			got, _ = cl.read(t, tb)
			wantFenced(t, "Query with the fence_token after UNFENCE TENANT", got, "")
			cl.ok(t, "a write without a fence_token after UNFENCE TENANT", "", insert(4))

			cl.ok(t, "FENCE TENANT FORCE, a write, and UNFENCE TENANT", ta, sqlStep("FENCE TENANT FORCE"), insert(5), sqlStep("UNFENCE TENANT"))
			if fences := cl.fences(t); len(fences) != 0 {
				t.Fatalf("system.tenant_fences has the fences %v after a transaction that fenced and unfenced, want none", fences)
			}
			cl.ok(t, "FENCE TENANT and PURGE TENANT", ta, sqlStep("FENCE TENANT"), sqlStep("PURGE TENANT"))
			if fences := cl.fences(t); len(fences) != 1 {
				t.Fatalf("PURGE TENANT in the transaction of FENCE TENANT left the fences %v, want the fence", fences)
			}
			if got, n := cl.read(t, ta); got.code != 0 || n != 0 {
				t.Fatalf("Query of the purged tenant = %v with %d rows, want no row", got, n)
			}
			cl.ok(t, "UNFENCE TENANT FORCE without a fence_token", "", sqlStep("UNFENCE TENANT FORCE"))
			if fences := cl.fences(t); len(fences) != 0 {
				t.Fatalf("system.tenant_fences has the fences %v after UNFENCE TENANT FORCE, want none", fences)
			}
		},
	})
}

// A fence_token in a request without a tenant fails with INVALID_REQUEST,
// and a fence_token that is not a fence token in its canonical form fails
// with INVALID_VALUE, in each RPC that has the field.
func TestTenantFenceTokenIsCheckedInEachRPC(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("checks the field fence_token of each RPC, and sends BeginTx through gRPC itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := newClient(t, s, entryGRPC)
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createFencedTable))
			for _, tc := range []struct {
				name, tenant, token, reason string
			}{
				{"a fence_token without a tenant", "", fenceToken("a"), "INVALID_REQUEST"},
				{"a fence_token one byte short", "a", fenceToken("a")[:54], "INVALID_VALUE"},
				{"a fence_token with another prefix", "a", "osmia_fencx_" + fenceToken("a")[12:], "INVALID_VALUE"},
				{"a fence_token whose last character has bits that no byte uses", "a", fenceToken("a")[:54] + "B", "INVALID_VALUE"},
			} {
				k := tenantKey(tc.tenant)
				tx := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: k, FenceToken: tc.token, Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
				query, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: k, FenceToken: tc.token, Sql: "SELECT 1"})
				job, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{Tenant: k, FenceToken: tc.token, Sql: "START JOB DELETE FROM fenced"})
				started := record(t, "StartJob", job, err)
				control, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Tenant: k, FenceToken: tc.token, Sql: "PAUSE JOB 'j'"})
				controlled := record(t, "ControlJob", control, err)
				begin, _ := g.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: k, FenceToken: tc.token}))
				for _, got := range []outcome{tx, query, started, controlled, begin} {
					if got.code != connect.CodeInvalidArgument || got.reason != tc.reason {
						t.Errorf("%s: %v, want %s", tc.name, got, tc.reason)
					}
				}
			}
		},
	})
}

// An interactive transaction of a tenant that another transaction fences
// after its begin fails at its next statement with TENANT_FENCED. FENCE
// TENANT is the first statement of a transaction, and UNFENCE TENANT the
// last: a statement after it fails with INVALID_REQUEST, and UNFENCE TENANT
// removes the fence when the transaction commits.
func TestTenantFenceEndsTheInteractiveTransactionsOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := fenceClient{newClient(t, s, c.entryPoint)}
		cl.execDDL(t, sqlStep(createTKString), sqlStep(createFencedTable))
		ta := fenceToken("a")

		tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a")})
		tx.run(t, sqlStep("INSERT INTO fenced (k) VALUES (1)"))
		cl.ok(t, "FENCE TENANT of another transaction", ta, sqlStep("FENCE TENANT"))
		fenceID := cl.fences(t)[0]
		got, _ := tx.execute(t, sqlStep("SELECT k FROM fenced"))
		wantFenced(t, "a statement after the fence", got, fenceID)

		tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), FenceToken: ta})
		tx.run(t, sqlStep("INSERT INTO fenced (k) VALUES (2)"))
		got, _ = tx.execute(t, sqlStep("FENCE TENANT"))
		wantFailure(t, "FENCE TENANT after a statement", got, connect.CodeInvalidArgument, "INVALID_REQUEST")

		tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), FenceToken: ta})
		tx.run(t, sqlStep("UNFENCE TENANT"))
		got, _ = tx.execute(t, sqlStep("SELECT 1"))
		wantFailure(t, "a statement after UNFENCE TENANT", got, connect.CodeInvalidArgument, "INVALID_REQUEST")
		if fences := cl.fences(t); len(fences) != 1 {
			t.Fatalf("a transaction that failed after UNFENCE TENANT left the fences %v, want the fence", fences)
		}

		tx = cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a"), FenceToken: ta})
		tx.run(t, sqlStep("INSERT INTO fenced (k) VALUES (3)"))
		tx.run(t, sqlStep("UNFENCE TENANT"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after UNFENCE TENANT = %v, want a commit", got)
		}
		if fences := cl.fences(t); len(fences) != 0 {
			t.Fatalf("system.tenant_fences has the fences %v after UNFENCE TENANT, want none", fences)
		}
	}))
}

// A transaction with a fence_token and an idempotency key that committed
// while the tenant was fenced with the token gets its first response again
// after UNFENCE TENANT, with replayed.
func TestTenantFenceReplaysTheRecordOfAFencedRequestAfterTheUnfence(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := fenceClient{newClient(t, s, c.entryPoint)}
			cl.execDDL(t, sqlStep(createTKString), sqlStep(createFencedTable))
			ta := fenceToken("a")
			req := &osmiav1.ExecuteTxRequest{Tenant: tenantKey("a"), FenceToken: ta, IdempotencyKey: "fence-1",
				Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("INSERT INTO fenced (k) VALUES (1)")}}
			if got, res := cl.sendResponse(t, req); got.code != 0 || res.GetReplayed() {
				t.Fatalf("the first transaction = %v, want a commit", got)
			}
			cl.ok(t, "UNFENCE TENANT", ta, sqlStep("UNFENCE TENANT"))
			if got, res := cl.sendResponse(t, req); got.code != 0 || !res.GetReplayed() {
				t.Fatalf("the transaction again after UNFENCE TENANT = %v, want its first response with replayed", got)
			}
			if fences := cl.fences(t); len(fences) != 0 {
				t.Fatalf("the replay fenced the tenant: %v", fences)
			}
		},
	})
}
