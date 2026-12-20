package conformance

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// catalogTxWithHeaders sends ExecuteCatalogTx with req, and returns the
// outcome, the response, and the values of x-osmia-catalog-version of the
// response.
func (c *client) catalogTxWithHeaders(t *testing.T, req *osmiav1.ExecuteCatalogTxRequest) (outcome, *osmiav1.ExecuteCatalogTxResponse, []string) {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	res, err := c.db.ExecuteCatalogTx(ctx, req)
	return record(t, "ExecuteCatalogTx", res, err), res, info.ResponseHeader().Values(catalogVersionHeader)
}

// A dry run of ExecuteCatalogTx runs its statements on the catalog of the
// last committed state, with every check, and changes nothing: its header
// has the catalog version that it read, a later statement sees an earlier
// one, the check at its end fails as a commit would, and a real run of the
// same statements then commits. dry_run with an idempotency key or TTL
// fails with INVALID_REQUEST.
func TestADryRunOfACatalogTransactionChangesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("dry_run is a field of ExecuteCatalogTxRequest"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			got, _, hdrs := cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("CREATE TABLE t (id INT64, PRIMARY KEY (id))")})
			if got.code != 0 {
				t.Fatalf("CREATE TABLE t = %v", got)
			}
			base := parseCatalogVersionHeader(t, "CREATE TABLE t", hdrs)

			create := sqlSteps("CREATE TABLE u (id INT64, PRIMARY KEY (id))", "ALTER TABLE u ADD COLUMN v Nullable(INT64)")
			got, res, hdrs := cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: create, DryRun: true})
			if got.code != 0 || len(res.GetResults()) != 2 {
				t.Fatalf("the dry run of CREATE TABLE u and ALTER TABLE u = %v, want 2 results", got)
			}
			if v := parseCatalogVersionHeader(t, "the dry run", hdrs); v != base {
				t.Errorf("the dry run has the catalog version %d, want %d of its snapshot", v, base)
			}
			got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM u"})
			checkFailure(t, "Query of u after the dry run", got, failure{connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "TABLE", "objectName": "public.u"}})

			got, _, _ = cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("CREATE TABLE w (id INT64, PRIMARY KEY (id))", "CREATE TABLE w (id INT64, PRIMARY KEY (id))"), DryRun: true})
			checkFailure(t, "the dry run of two CREATE TABLE of one table", got, failure{connect.CodeAlreadyExists, "OBJECT_ALREADY_EXISTS", map[string]string{"objectType": "TABLE", "objectName": "public.w", "stepIndex": "1"}})

			got, _, hdrs = cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: create})
			if got.code != 0 {
				t.Fatalf("CREATE TABLE u after its dry run = %v", got)
			}
			if v := parseCatalogVersionHeader(t, "CREATE TABLE u", hdrs); v <= base {
				t.Errorf("CREATE TABLE u has the catalog version %d, want more than %d", v, base)
			}

			for _, req := range []*osmiav1.ExecuteCatalogTxRequest{
				{Statements: sqlSteps("CREATE TABLE v (id INT64, PRIMARY KEY (id))"), DryRun: true, IdempotencyKey: "k"},
				{Statements: sqlSteps("CREATE TABLE v (id INT64, PRIMARY KEY (id))"), DryRun: true, IdempotencyTtl: durationpb.New(time.Hour)},
			} {
				got, _, _ := cl.catalogTxWithHeaders(t, req)
				checkFailure(t, "a dry run with an idempotency key or TTL", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
			}
		},
	})
}

// A dry run of ExecuteTx runs every step on the last committed state, with
// its checks and asserts, and commits nothing: a later step reads the
// writes of an earlier one, a constraint or an assert fails it at its step,
// and Query then reads none of its writes. Its header has the catalog
// version that it read. A dry run changes no counter of an AUTO_INCREMENT
// column, even when it writes the largest number of the type. dry_run with
// an idempotency key or TTL fails with INVALID_REQUEST.
func TestADryRunOfABatchCommitsNothing(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("dry_run is a field of ExecuteTxRequest"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"))

			req := sqlBatch("INSERT INTO t (id) VALUES (2)", "SELECT id FROM t", "EMIT INTO s (type) VALUES ('e') RETURNING type")
			req.DryRun = true
			got, res, hdrs := cl.execTxWithHeaders(t, req)
			if got.code != 0 || len(res.GetResults()) != 3 || len(res.GetResults()[1].GetRows().GetRows()) != 2 {
				t.Fatalf("the dry run = %v, want 3 results, and 2 rows of the SELECT after the INSERT", got)
			}
			parseCatalogVersionHeader(t, "the dry run", hdrs)
			wantIDs(t, "after the dry run", cl, 1)
			got, q := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT type FROM s"})
			if got.code != 0 || len(q.GetRows()) != 0 {
				t.Errorf("the stream s after the dry run = %v, %d events, want none", got, len(q.GetRows()))
			}

			dup := sqlBatch("INSERT INTO t (id) VALUES (3)", "INSERT INTO t (id) VALUES (1)")
			dup.DryRun = true
			checkFailure(t, "a dry run with a duplicate key", cl.executeTx(t, dup), failure{connect.CodeAlreadyExists, "UNIQUE_VIOLATION", map[string]string{"constraint": "_pkey", "objectName": "public.t", "objectType": "TABLE", "stepIndex": "1"}})

			asserted := &osmiav1.ExecuteTxRequest{DryRun: true, Steps: []*osmiav1.SqlStep{
				sqlStep("INSERT INTO t (id) VALUES (4)"),
				{Sql: "SELECT id FROM t", Assert: matchedEq(1)},
			}}
			checkFailure(t, "a dry run with an assert that fails", cl.executeTx(t, asserted), failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "1", "matchedCount": "2"}})
			dynAssert := &osmiav1.ExecuteTxRequest{DryRun: true, Steps: []*osmiav1.SqlStep{
				sqlStep("INSERT INTO t (id) VALUES (4)"),
				{Sql: "SELECT id FROM t WHERE id <= $n", Params: map[string]*osmiav1.Value{"n": int64Value(1)}, Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n")},
			}}
			if got := cl.executeTx(t, dynAssert); got.code != 0 {
				t.Errorf("a dry run with a dynamic param assert that holds = %v, want ok", got)
			}

			wantIDs(t, "after the dry runs that failed", cl, 1)

			cl.execDDL(t, sqlStep("CREATE TABLE n (id INT64 AUTO_INCREMENT, v Nullable(STRING), PRIMARY KEY (id))"))
			full := sqlBatch("INSERT INTO n (id) VALUES (9223372036854775807)", "INSERT INTO n (v) VALUES ('a')")
			full.DryRun = true
			checkFailure(t, "a dry run that takes a number after the largest one", cl.executeTx(t, full), failure{connect.CodeOutOfRange, "VALUE_OUT_OF_RANGE", map[string]string{"stepIndex": "1"}})
			raised := sqlBatch("INSERT INTO n (id) VALUES (9223372036854775807)")
			raised.DryRun = true
			if got := cl.executeTx(t, raised); got.code != 0 {
				t.Fatalf("the dry run of an INSERT of the largest number = %v", got)
			}
			r := cl.batch(t, sqlStep("INSERT INTO n (v) VALUES ('a') RETURNING id"))
			checkResult(t, "an INSERT that takes a number after the dry runs", r[0], idColumn, int64Rows(1), true)

			for _, req := range []*osmiav1.ExecuteTxRequest{
				{Steps: sqlSteps("INSERT INTO t (id) VALUES (5)"), DryRun: true, IdempotencyKey: "k"},
				{Steps: sqlSteps("INSERT INTO t (id) VALUES (5)"), DryRun: true, IdempotencyTtl: durationpb.New(time.Hour)},
			} {
				checkFailure(t, "a dry run with an idempotency key or TTL", cl.executeTx(t, req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
			}
		},
	})
}
