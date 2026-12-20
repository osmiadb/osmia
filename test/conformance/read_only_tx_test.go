package conformance

import (
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// pointReadKeys is the number of the keys that pointReads reads, and
// pointReadKeyBytes the size of each. Together they need a record of the
// reads larger than maxTxReadBytes.
const (
	pointReadKeys     = 1300
	pointReadKeyBytes = 3500
)

// pointReads returns one SELECT step for each of pointReadKeys absent keys
// of the table keys, each a read of one key.
func pointReads() []*osmiav1.SqlStep {
	steps := make([]*osmiav1.SqlStep, pointReadKeys)
	for i := range steps {
		id := fmt.Sprintf("%07d", i) + strings.Repeat("k", pointReadKeyBytes)
		steps[i] = &osmiav1.SqlStep{Sql: "SELECT id FROM keys WHERE id = $p1", Params: paramsOf(stringValue(id))}
	}
	return steps
}

// A read-only batch runs SELECT, EXPLAIN of a SELECT, an assert, and a
// page on one snapshot, and keeps no record of its reads: reads that would
// pass the 4 MiB limit of the record of a batch that writes do not fail
// it. It returns the catalog version of its snapshot in its header. Any
// other statement fails with INVALID_REQUEST at its step, and read_only
// with dry_run or with an idempotency key or TTL fails with
// INVALID_REQUEST. A read-only batch reads system.auto_increments, with a
// tenant and without one, and EXPLAIN of such a SELECT shows no read.
func TestAReadOnlyBatchReadsOneSnapshotWithNoRecordOfReads(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("read_only is a field of ExecuteTxRequest; the interactive form has its own test"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE keys (id STRING, PRIMARY KEY (id))"), sqlStep("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1), (2), (3)"))

			req := sqlBatch("SELECT id FROM t ORDER BY id", "EXPLAIN SELECT id FROM t")
			req.Steps = append(req.Steps,
				&osmiav1.SqlStep{Sql: "SELECT id FROM t", Assert: matchedEq(3)},
				&osmiav1.SqlStep{Sql: "SELECT id FROM t ORDER BY id", PageSize: 2},
				&osmiav1.SqlStep{Sql: "SELECT id FROM t WHERE id <= $n", Params: map[string]*osmiav1.Value{"n": int64Value(2)}, Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n")})
			req.ReadOnly = true
			got, res, hdrs := cl.execTxWithHeaders(t, req)
			if got.code != 0 || len(res.GetResults()) != 5 {
				t.Fatalf("the read-only batch = %v, want 5 results", got)
			}
			if rows := res.GetResults()[0].GetRows().GetRows(); len(rows) != 3 {
				t.Errorf("SELECT of the read-only batch has %d rows, want 3", len(rows))
			}
			if page := res.GetResults()[3]; len(page.GetRows().GetRows()) != 2 || page.GetNextPageToken() == "" {
				t.Errorf("the page of the read-only batch = %v, want 2 rows and a next page", page)
			}
			parseCatalogVersionHeader(t, "the read-only batch", hdrs)

			req.Steps[2].Assert = matchedEq(4)
			checkFailure(t, "a read-only batch with an assert that fails", cl.executeTx(t, req), failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"stepIndex": "2", "matchedCount": "3"}})

			many := &osmiav1.ExecuteTxRequest{Steps: pointReads()}
			got = cl.executeTx(t, many)
			if got.reason != "TX_TOO_LARGE" || got.metadata["limit"] != "read_record" {
				t.Fatalf("the batch of %d point reads that may write = %v, want TX_TOO_LARGE with limit=read_record", pointReadKeys, got)
			}
			many.ReadOnly = true
			if got, res := cl.executeTxResponse(t, many); got.code != 0 || len(res.GetResults()) != pointReadKeys {
				t.Fatalf("the read-only batch of %d point reads = %v, want a result for each", pointReadKeys, got)
			}

			for _, sql := range []string{
				"INSERT INTO t (id) VALUES (9)",
				"EXPLAIN INSERT INTO t (id) VALUES (9)",
				"DELETE FROM t WHERE id = 1",
				"EMIT INTO s (type) VALUES ('e')",
			} {
				req := sqlBatch("SELECT id FROM t", sql)
				req.ReadOnly = true
				checkFailure(t, fmt.Sprintf("a read-only batch with %s", sql), cl.executeTx(t, req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"}})
			}
			wantIDs(t, "after the read-only batches", cl, 1, 2, 3)

			cl.execDDL(t, sqlStep(createNumberedOrders), sqlStep(createTKString), sqlStep(createNumberedNotes))
			cl.batch(t, sqlStep("SET AUTO_INCREMENT ON orders (id) = 5"))
			cl.batchIn(t, "a", sqlStep("SET AUTO_INCREMENT ON notes (id) = 3"))
			const view = "SELECT table_name, tenant, last_value FROM system.auto_increments"
			for _, tc := range []struct {
				tenant string
				want   *osmiav1.Row
			}{{"", autoIncrementRow("orders", "", 5)}, {"a", autoIncrementRow("notes", "a", 3)}} {
				req := &osmiav1.ExecuteTxRequest{Tenant: tenantKey(tc.tenant), ReadOnly: true, Steps: sqlSteps(view, "EXPLAIN "+view)}
				got, res := cl.executeTxResponse(t, req)
				if got.code != 0 || len(res.GetResults()) != 2 {
					t.Fatalf("the read-only batch of the tenant %q that reads system.auto_increments = %v, want 2 results", tc.tenant, got)
				}
				checkResult(t, "system.auto_increments in the read-only batch of the tenant "+tc.tenant, res.GetResults()[0], counterColumns, []*osmiav1.Row{tc.want}, false)
				if rows := res.GetResults()[1].GetRows().GetRows(); len(rows) != 0 {
					t.Errorf("EXPLAIN of system.auto_increments in the read-only batch of the tenant %q has the reads %v, want none", tc.tenant, rows)
				}
			}

			for _, tc := range []struct {
				what string
				req  *osmiav1.ExecuteTxRequest
			}{
				{"read_only with dry_run", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t"), ReadOnly: true, DryRun: true}},
				{"read_only with an idempotency key", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t"), ReadOnly: true, IdempotencyKey: "k"}},
				{"read_only with an idempotency TTL", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t"), ReadOnly: true, IdempotencyKey: "k", IdempotencyTtl: durationpb.New(time.Hour)}},
			} {
				checkFailure(t, tc.what, cl.executeTx(t, tc.req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
			}
		},
	})
}

// A read-only interactive transaction reads the snapshot of its begin: a
// commit of another client after the begin does not show, and does not
// make its commit fail with TX_CONFLICT. It keeps no record of its reads,
// so reads past the 4 MiB limit of the record do not fail it. The response
// has the catalog version of its snapshot in its header. A statement other
// than SELECT and EXPLAIN of a SELECT, and a step in CommitTx, fail with
// INVALID_REQUEST and abort it. BeginTx with read_only and an idempotency
// key, TTL, or fingerprint fails with INVALID_REQUEST. system.auto_increments
// in a read-only transaction shows the counters of its snapshot, with a
// tenant and without one.
func TestAReadOnlyInteractiveTransactionReadsItsSnapshot(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE keys (id STRING, PRIMARY KEY (id))"),
			sqlStep(createNumberedOrders), sqlStep(createTKString), sqlStep(createNumberedNotes))
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"), sqlStep("SET AUTO_INCREMENT ON orders (id) = 5"))
		cl.batchIn(t, "a", sqlStep("SET AUTO_INCREMENT ON notes (id) = 3"))

		const view = "SELECT table_name, tenant, last_value FROM system.auto_increments"
		for _, tc := range []struct {
			tenant      string
			raise       string
			before, now *osmiav1.Row
		}{
			{"", "SET AUTO_INCREMENT ON orders (id) = 9", autoIncrementRow("orders", "", 5), autoIncrementRow("orders", "", 9)},
			{"a", "SET AUTO_INCREMENT ON notes (id) = 4", autoIncrementRow("notes", "a", 3), autoIncrementRow("notes", "a", 4)},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey(tc.tenant), ReadOnly: true})
			checkResult(t, "system.auto_increments at the begin of the tenant "+tc.tenant, tx.run(t, sqlStep(view)), counterColumns, []*osmiav1.Row{tc.before}, false)
			cl.batchIn(t, tc.tenant, sqlStep(tc.raise))
			checkResult(t, "system.auto_increments after the raise of another client of the tenant "+tc.tenant, tx.run(t, sqlStep(view)), counterColumns, []*osmiav1.Row{tc.before}, false)
			tx.run(t, sqlStep("EXPLAIN "+view))
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("the commit of the read-only transaction of the tenant %q = %v, want committed", tc.tenant, got)
			}
			cl.checkQueryIn(t, tc.tenant, view, counterColumns, []*osmiav1.Row{tc.now}, false)
		}

		ctx, info := connect.NewClientContext(t.Context())
		stream, err := cl.db.Transaction(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := stream.Close(); err != nil {
				t.Errorf("close the stream of Transaction: %v", err)
			}
		})
		tx := &txStream{stream: stream}
		if got, res := tx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{ReadOnly: true})); res.GetBegun() == nil {
			t.Fatalf("BeginTx with read_only = %v, want begun", got)
		}
		parseCatalogVersionHeader(t, "the read-only Transaction", info.ResponseHeader().Values(catalogVersionHeader))
		if rows := tx.run(t, sqlStep("SELECT id FROM t")).GetRows().GetRows(); len(rows) != 1 {
			t.Fatalf("the first SELECT has %d rows, want 1", len(rows))
		}
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		if rows := tx.run(t, sqlStep("SELECT id FROM t")).GetRows().GetRows(); len(rows) != 1 {
			t.Fatalf("after the commit of another client, the SELECT has %d rows, want 1 of the snapshot", len(rows))
		}
		tx.run(t, sqlStep("EXPLAIN SELECT id FROM t"))
		for _, st := range pointReads() {
			tx.run(t, st)
		}
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit of the read-only transaction = %v, want committed", got)
		}

		for _, sql := range []string{"INSERT INTO t (id) VALUES (3)", "EXPLAIN DELETE FROM t"} {
			tx := cl.begin(t, &osmiav1.BeginTx{ReadOnly: true})
			got, _ := tx.execute(t, sqlStep(sql))
			checkFailure(t, "a read-only transaction with "+sql, got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		}
		tx = cl.begin(t, &osmiav1.BeginTx{ReadOnly: true})
		tx.run(t, sqlStep("SELECT id FROM t"))
		got, _ := tx.call(t, "CommitTx", &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{Steps: sqlSteps("SELECT id FROM t")}}})
		checkFailure(t, "the commit of a read-only transaction with a step", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		wantIDs(t, "after the read-only transactions", cl, 1, 2)

		for _, b := range []*osmiav1.BeginTx{
			{ReadOnly: true, IdempotencyKey: "k"},
			{ReadOnly: true, IdempotencyTtl: durationpb.New(time.Hour)},
			{ReadOnly: true, IdempotencyKey: "k", IdempotencyFingerprint: []byte("f")},
		} {
			got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(b))
			if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" || !maps.Equal(got.metadata, map[string]string{}) {
				t.Errorf("BeginTx %v = %v, want INVALID_REQUEST", b, got)
			}
		}
	}))
}

// A view of the namespace system is for Query alone, but
// system.auto_increments, which a read-only transaction reads too. A
// statement that reads one in a transaction fails with INVALID_REQUEST: in
// a batch that writes, in a dry run, and in a read-only batch, in the FROM
// of the statement, of a subquery, of a WITH, of INSERT ... SELECT, or of
// EMIT ... FROM, and in EXPLAIN of such a SELECT, whatever the view reads.
// system.auto_increments fails in the same places of a batch that writes
// and of a dry run. Query reads the view.
func TestATransactionCannotReadASystemView(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("read_only and dry_run are fields of ExecuteTxRequest; the interactive form has its own test"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT count(*) FROM system.tables"}); got.code != 0 {
				t.Fatalf("Query of system.tables = %v", got)
			}
			for _, sql := range []string{
				"SELECT count(*) FROM system.tables",
				"SELECT count(*) FROM system.table_stats",
				"SELECT count(*) FROM system.queue_stats",
				"SELECT id FROM t WHERE id IN (SELECT 1 FROM system.tables)",
				"WITH v AS (SELECT table_name FROM system.tables) SELECT count(*) FROM v",
				"EXPLAIN SELECT count(*) FROM system.tables",
				"INSERT INTO t (id) SELECT count(*) FROM system.tables",
				"EMIT INTO ev (type, payload) VALUES (table_name, X'') FROM system.tables",
			} {
				for _, tc := range []struct {
					what string
					req  *osmiav1.ExecuteTxRequest
				}{
					{"a batch", sqlBatch("SELECT id FROM t", sql)},
					{"a dry run", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", sql), DryRun: true}},
					{"a read-only batch", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", sql), ReadOnly: true}},
				} {
					checkFailure(t, tc.what+" with "+sql, cl.executeTx(t, tc.req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"}})
				}
			}
			for _, sql := range []string{
				"SELECT count(*) FROM system.auto_increments",
				"SELECT id FROM t WHERE id IN (SELECT 1 FROM system.auto_increments)",
				"EXPLAIN SELECT count(*) FROM system.auto_increments",
				"INSERT INTO t (id) SELECT count(*) FROM system.auto_increments",
			} {
				for _, tc := range []struct {
					what string
					req  *osmiav1.ExecuteTxRequest
				}{
					{"a batch", sqlBatch("SELECT id FROM t", sql)},
					{"a dry run", &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT id FROM t", sql), DryRun: true}},
				} {
					checkFailure(t, tc.what+" with "+sql, cl.executeTx(t, tc.req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{"stepIndex": "1"}})
				}
			}
		},
	})
}

// A statement of an interactive transaction that reads a view of the
// namespace system fails with INVALID_REQUEST, in a transaction that may
// write and in a read-only one. A statement that reads
// system.auto_increments fails in a transaction that may write.
func TestAnInteractiveTransactionCannotReadASystemView(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		for _, b := range []*osmiav1.BeginTx{{}, {ReadOnly: true}} {
			tx := cl.begin(t, b)
			got, _ := tx.execute(t, sqlStep("SELECT count(*) FROM system.tables"))
			checkFailure(t, fmt.Sprintf("SELECT of system.tables in the transaction of %v", b), got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		}
		for _, sql := range []string{"SELECT count(*) FROM system.auto_increments", "EXPLAIN SELECT count(*) FROM system.auto_increments"} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			got, _ := tx.execute(t, sqlStep(sql))
			checkFailure(t, sql+" in a transaction that may write", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		}
	}))
}
