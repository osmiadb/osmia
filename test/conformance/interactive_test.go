package conformance

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file send interactive transactions: one stream of
// Transaction for each transaction. The client sends BeginTx, then each
// statement in a SqlStep, and then CommitTx or RollbackTx, and reads the
// answer to each message before it sends the next.

// txStream is the stream of one interactive transaction of a client.
type txStream struct {
	stream osmiav1connect.DatabaseServiceTransactionClientStream
}

// transaction opens a stream of Transaction through c. The test closes the
// stream at its end.
//
// The stream has a context of its own, which takes the values of the
// context of the test but not its end. Its cleanup ends it in a fixed order:
// the end of its context ends the request, and the close then waits for no
// response, which the server sends only with its first answer.
func (c *client) transaction(t *testing.T) *txStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	stream, err := c.db.Transaction(ctx)
	if err != nil {
		cancel()
		t.Fatalf("open a stream of Transaction: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		if err := stream.Close(); err != nil {
			t.Errorf("close the stream of Transaction: %v", err)
		}
	})
	return &txStream{stream: stream}
}

// begin opens a stream of Transaction through c, and begins a transaction
// with b on it. It fails the test unless the answer is begun.
func (c *client) begin(t *testing.T, b *osmiav1.BeginTx) *txStream {
	t.Helper()
	s := c.transaction(t)
	if got, res := s.call(t, "BeginTx", beginMessage(b)); res.GetBegun() == nil {
		t.Fatalf("BeginTx = %v, want begun", got)
	}
	return s
}

// The messages of the stream.
func beginMessage(b *osmiav1.BeginTx) *osmiav1.TransactionRequest {
	return &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: b}}
}

func executeMessage(st *osmiav1.SqlStep) *osmiav1.TransactionRequest {
	return &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: st}}
}

var (
	commitMessage   = &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}
	rollbackMessage = &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}}
)

// endOfStream is the response of the outcome of a stream that ended with no
// error and no response.
const endOfStream = "(the end of the stream)"

// call sends msg, and returns the outcome of method with the answer, and
// the response: the next response, the error that ended the stream, or the
// end of the stream with no error and no response.
func (s *txStream) call(t *testing.T, method string, msg *osmiav1.TransactionRequest) (outcome, *osmiav1.TransactionResponse) {
	t.Helper()
	// When the server ended the stream, Send returns io.EOF, and Receive
	// returns the error that ended it.
	if err := s.stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("send the message of %s: %v", method, err)
	}
	return s.answer(t, method)
}

// answer reads the next answer of the stream, as call does.
func (s *txStream) answer(t *testing.T, method string) (outcome, *osmiav1.TransactionResponse) {
	t.Helper()
	res, err := s.stream.Receive()
	if errors.Is(err, io.EOF) {
		o := outcome{method: method, response: endOfStream}
		outcomes.add(t, o)
		return o, nil
	}
	return record(t, method, res, err), res
}

// sendAll sends msgs on the stream without waiting for earlier responses,
// tolerating io.EOF when the server closes the stream early.
func (s *txStream) sendAll(t *testing.T, msgs ...*osmiav1.TransactionRequest) {
	t.Helper()
	for i, msg := range msgs {
		if err := s.stream.Send(msg); err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			t.Fatalf("send pipelined message %d: %v", i, err)
		}
	}
}

// execute sends the statement st, and returns the outcome and its result.
// The result is nil when the statement failed.
func (s *txStream) execute(t *testing.T, st *osmiav1.SqlStep) (outcome, *osmiav1.StepResult) {
	t.Helper()
	got, res := s.call(t, "SqlStep", executeMessage(st))
	return got, res.GetStep()
}

// run sends the statement st, and returns its result. It fails the test
// when the statement fails.
func (s *txStream) run(t *testing.T, st *osmiav1.SqlStep) *osmiav1.StepResult {
	t.Helper()
	got, res := s.execute(t, st)
	if res == nil {
		t.Fatalf("the statement %q = %v, want its result", st.GetSql(), got)
	}
	return res
}

// commit sends CommitTx, and returns the outcome of the answer. After the
// answer committed, it fails the test unless the stream ends with no error.
func (s *txStream) commit(t *testing.T) outcome {
	t.Helper()
	got, res := s.call(t, "CommitTx", commitMessage)
	if res.GetCommitted() != nil {
		if end, _ := s.answer(t, "CommitTx"); end.response != endOfStream {
			t.Errorf("after committed, the stream gives %v, want its end with no error", end)
		}
	}
	return got
}

// interactiveCount returns the value of the metric name of the kind
// INTERACTIVE_TX on s, or 0 when /metrics has no such series.
func interactiveCount(t *testing.T, s *osmiaServer, name string) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, s)[name].GetMetric() {
		if endpointsLabels(m)["kind"] == "INTERACTIVE_TX" {
			if g := m.GetGauge(); g != nil {
				return g.GetValue()
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// wantIDs fails the test unless the table t of s has the rows of the ids,
// as Query reads them through cl.
func wantIDs(t *testing.T, what string, cl *client, ids ...int64) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM t"})
	if want := int64Rows(ids...); got.code != 0 || !slices.Equal(rowSet(t, res.GetRows()), rowSet(t, want)) {
		t.Errorf("%s: t has the rows %v (%v), want %v", what, res.GetRows(), got, want)
	}
}

// interactive is the scenario of a test of the stream of Transaction on the
// configurations cfs. Only gRPC has bidirectional streams, so only it runs.
// The test opens its streams itself, and its client sends batches to set up
// the tables, so that the batches do not change the metrics of the
// interactive transactions.
func interactive(cfg ConfigAxis, run func(t *testing.T, c combination)) scenario {
	return scenario{
		entry:  GRPCOnly("interactive transactions require bidirectional streaming over gRPC"),
		config: cfg,
		send:   BatchOnly("the test opens its own streams of Transaction, and sends batches only to set up its tables"),
		run:    run,
	}
}

// An interactive transaction reads the snapshot at its begin, and the writes
// of its own earlier statements. Another client does not see the writes
// before the commit. The answer to CommitTx is committed, and then the
// stream ends. After the commit, Query reads the writes, and the metrics
// count the commit of the kind INTERACTIVE_TX.
func TestAnInteractiveTransactionReadsItsOwnWritesAndCommits(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, name STRING, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO t (id, name) VALUES (1, 'a')"))
		columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the first SELECT", tx.run(t, sqlStep("SELECT * FROM t")), columns, []*osmiav1.Row{values(int64Value(1), stringValue("a"))}, true)
		if res := tx.run(t, sqlStep("INSERT INTO t (id, name) VALUES ($p1, $p2)", int64Value(2), stringValue("b"))); res.GetChangedCount() != 1 {
			t.Errorf("INSERT has changed_count %d, want 1", res.GetChangedCount())
		}
		if res := tx.run(t, &osmiav1.SqlStep{Sql: "UPDATE t SET name = 'c' WHERE id = $n", Params: map[string]*osmiav1.Value{"n": int64Value(1)}, Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n")}); res.GetMatchedCount() != 1 || res.GetChangedCount() != 1 {
			t.Errorf("UPDATE has counts (matched=%d changed=%d), want 1 and 1", res.GetMatchedCount(), res.GetChangedCount())
		}
		want := []*osmiav1.Row{values(int64Value(1), stringValue("c")), values(int64Value(2), stringValue("b"))}
		checkResult(t, "the SELECT after the writes", tx.run(t, sqlStep("SELECT * FROM t ORDER BY id")), columns, want, true)

		got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"})
		if got.code != 0 {
			t.Fatalf("Query during the transaction = %v, want its rows", got)
		}
		checkRowSet(t, "Query during the transaction", res.GetColumns(), res.GetRows(), columns, []*osmiav1.Row{values(int64Value(1), stringValue("a"))}, true)
		if n := interactiveCount(t, s, "osmia_queries_active"); n != 1 {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v during the transaction, want 1", n)
		}

		if got := tx.commit(t); got.code != 0 || got.response != `{"committed":{"watermark":"<watermark>","stamp":"<stamp>"}}` {
			t.Fatalf("CommitTx = %v, want committed", got)
		}
		got, res = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t ORDER BY id"})
		if got.code != 0 {
			t.Fatalf("Query after the commit = %v, want its rows", got)
		}
		checkRowSet(t, "Query after the commit", res.GetColumns(), res.GetRows(), columns, want, true)
		if n := interactiveCount(t, s, "osmia_tx_commits_total"); n != 1 {
			t.Errorf("osmia_tx_commits_total{kind=\"INTERACTIVE_TX\"} = %v, want 1", n)
		}
		if n := interactiveCount(t, s, "osmia_queries_active"); n != 0 {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v after the commit, want 0", n)
		}
	}))
}

// A statement that fails ends the stream with its error, which has no
// stepIndex, and aborts the transaction: the writes of the statements before
// it have no effect, and a CommitTx after it commits nothing. A statement
// that the transaction cannot send fails in the same way.
func TestAFailedStatementAbortsTheInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		for _, f := range []struct {
			step *osmiav1.SqlStep
			want failure
		}{
			{&osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (2)", Assert: changedEq(2)}, failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"changedCount": "1"}}},
			{sqlStep("SELEC id FROM t"), failure{connect.CodeInvalidArgument, "SQL_SYNTAX", map[string]string{"sqlOffset": "0"}}},
			{sqlStep("COMMIT"), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", nil}},
			{sqlStep("SELECT id FROM t WHERE id = $p1", &osmiav1.Value{}), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", nil}},
			{sqlStep("SELECT * FROM missing"), missingTable("missing")},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
			got, _ := tx.execute(t, f.step)
			checkFailure(t, "the statement "+f.step.GetSql(), got, f.want)
			if got := tx.commit(t); got.code == 0 {
				t.Errorf("CommitTx after the failed statement %q = %v, want no commit", f.step.GetSql(), got)
			}
			wantIDs(t, "after the failed statement "+f.step.GetSql(), cl)
			if n := interactiveCount(t, s, "osmia_queries_active"); n != 0 {
				t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v after the failed statement %q, want 0", n, f.step.GetSql())
			}
		}
		if n := interactiveCount(t, s, "osmia_tx_commits_total"); n != 0 {
			t.Errorf("osmia_tx_commits_total{kind=\"INTERACTIVE_TX\"} = %v, want 0", n)
		}
	}))
}

// A transaction that commits after the snapshot of an interactive
// transaction, and writes into a range that it read, makes its commit fail
// with TX_CONFLICT. The server does not run the transaction again, and the
// metrics count one conflict of the kind INTERACTIVE_TX. A transaction that
// only reads commits. A transaction that wrote rows of a table that another
// transaction dropped fails with OBJECT_NOT_FOUND, which is not a conflict.
func TestAConflictAbortsAnInteractiveTransactionWithTxConflict(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"))

		a := cl.begin(t, &osmiav1.BeginTx{})
		a.run(t, sqlStep("SELECT * FROM t WHERE id = 1"))
		cl.batch(t, sqlStep("DELETE FROM t WHERE id = 1"))
		a.run(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		wantError(t, "CommitTx after a conflicting commit", a.commit(t), connect.CodeAborted, "TX_CONFLICT", readMetadata("public.t", "PRIMARY_KEY", "", "id", "t"))
		wantIDs(t, "after the conflict", cl)
		if n := interactiveCount(t, s, "osmia_tx_conflicts_total"); n != 1 {
			t.Errorf("osmia_tx_conflicts_total{kind=\"INTERACTIVE_TX\"} = %v after one conflict, want 1", n)
		}

		reader := cl.begin(t, &osmiav1.BeginTx{})
		reader.run(t, sqlStep("SELECT * FROM t"))
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (3)"))
		if got := reader.commit(t); got.code != 0 {
			t.Errorf("CommitTx of a transaction that only read = %v, want committed", got)
		}

		writer := cl.begin(t, &osmiav1.BeginTx{})
		writer.run(t, sqlStep("INSERT INTO u (id) VALUES (1)"))
		cl.execDDL(t, sqlStep("DROP TABLE u"))
		got := writer.commit(t)
		checkFailure(t, "CommitTx of a write into a dropped table", got, missingTable("u"))
		if n := interactiveCount(t, s, "osmia_tx_conflicts_total"); n != 1 {
			t.Errorf("osmia_tx_conflicts_total{kind=\"INTERACTIVE_TX\"} = %v after a write into a dropped table, want still 1", n)
		}
		if n := interactiveCount(t, s, "osmia_tx_commits_total"); n != 1 {
			t.Errorf("osmia_tx_commits_total{kind=\"INTERACTIVE_TX\"} = %v, want 1: the transaction that only read", n)
		}
	}))
}

// RollbackTx ends the stream with no error and no answer, and the
// transaction has no effect. The messages out of the order of a stream fail
// with INVALID_REQUEST, end the stream, and leave no effect: a first message
// that is not BeginTx, a message with no action, a second BeginTx, and the
// end of the messages of the client before BeginTx, or before CommitTx and
// RollbackTx. The fields of BeginTx whose features the server does not build
// fail with UNIMPLEMENTED.
func TestTheMessagesOfAStreamOfTransactionComeInOrder(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		invalid := failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 || got.response != endOfStream {
			t.Errorf("RollbackTx = %v, want the end of the stream with no error and no answer", got)
		}
		wantIDs(t, "after RollbackTx", cl)

		for _, first := range []*osmiav1.TransactionRequest{
			executeMessage(sqlStep("INSERT INTO t (id) VALUES (2)")),
			commitMessage,
			rollbackMessage,
			{},
		} {
			got, _ := cl.transaction(t).call(t, "first message", first)
			checkFailure(t, "the first message "+first.String(), got, invalid)
		}
		empty := cl.transaction(t)
		if err := empty.stream.CloseSend(); err != nil {
			t.Fatalf("close the sending side of a stream: %v", err)
		}
		got, _ := empty.answer(t, "CloseSend")
		checkFailure(t, "the end of a stream with no message", got, invalid)

		for _, after := range []*osmiav1.TransactionRequest{beginMessage(&osmiav1.BeginTx{}), {}} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("INSERT INTO t (id) VALUES (3)"))
			got, _ := tx.call(t, "after a statement", after)
			checkFailure(t, "the message "+after.String()+" after a statement", got, invalid)
		}
		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (4)"))
		if err := tx.stream.CloseSend(); err != nil {
			t.Fatalf("close the sending side of a stream: %v", err)
		}
		got, _ = tx.answer(t, "CloseSend")
		checkFailure(t, "the end of the messages before CommitTx", got, invalid)
		wantIDs(t, "after the messages out of order", cl)

		tagged := cl.begin(t, &osmiav1.BeginTx{Tag: "checkout.order"})
		tagged.call(t, "RollbackTx", rollbackMessage)
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tag: "Bad"}))
		checkFailure(t, "BeginTx with an invalid tag", got, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey(strings.Repeat("x", 129))}))
		checkFailure(t, "BeginTx with a tenant ID over its limit", got, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
		if n := interactiveCount(t, s, "osmia_queries_active"); n != 0 {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v after every stream ended, want 0", n)
		}
	}))
}

// A client may send BeginTx, multiple execute statements, and CommitTx on one
// stream without waiting for earlier responses. The server runs them in
// arrival order, returns begun, each step result, committed, and stream EOF,
// and commits the writes.
func TestTheMessagesOfAStreamPipelineToCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, name STRING, PRIMARY KEY (id))"))
		columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "name", Type: "STRING"}}

		tx := cl.transaction(t)
		tx.sendAll(t,
			beginMessage(&osmiav1.BeginTx{}),
			executeMessage(sqlStep("INSERT INTO t (id, name) VALUES (1, 'a')")),
			executeMessage(&osmiav1.SqlStep{Sql: "SELECT id, name FROM t WHERE id = 1", Assert: matchedEq(1)}),
			commitMessage,
		)
		if got, res := tx.answer(t, "BeginTx"); got.code != 0 || res.GetBegun() == nil {
			t.Fatalf("pipelined BeginTx = %v, want begun", got)
		}
		if got, res := tx.answer(t, "SqlStep"); got.code != 0 || res.GetStep().GetChangedCount() != 1 {
			t.Fatalf("pipelined INSERT = %v, want changed_count=1", got)
		}
		got, res := tx.answer(t, "SqlStep")
		if got.code != 0 || res.GetStep() == nil {
			t.Fatalf("pipelined SELECT = %v, want step result", got)
		}
		checkResult(t, "pipelined SELECT", res.GetStep(), columns, []*osmiav1.Row{values(int64Value(1), stringValue("a"))}, true)
		if got, _ = tx.answer(t, "CommitTx"); got.code != 0 || got.response != `{"committed":{"watermark":"<watermark>","stamp":"<stamp>"}}` {
			t.Fatalf("pipelined CommitTx = %v, want committed", got)
		}
		if end, _ := tx.answer(t, "CommitTx"); end.response != endOfStream {
			t.Errorf("after pipelined committed, the stream gives %v, want its end with no error", end)
		}
		wantIDs(t, "after pipelined commit", cl, 1)
	}))
}

// When a pipelined stream starts with a BeginTx whose idempotency_key is
// already recorded, the server returns committed{replayed: true} followed by
// stream EOF without begun, and does not run the pipelined execute write.
func TestTheMessagesOfAStreamPipelineAfterReplayedBegin(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

		first := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "pipe-replay"})
		first.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		if got := first.commit(t); got.code != 0 {
			t.Fatalf("first commit = %v, want committed", got)
		}

		tx := cl.transaction(t)
		tx.sendAll(t,
			beginMessage(&osmiav1.BeginTx{IdempotencyKey: "pipe-replay"}),
			executeMessage(sqlStep("INSERT INTO t (id) VALUES (2)")),
			commitMessage,
		)
		if got, res := tx.answer(t, "BeginTx"); got.code != 0 || !res.GetCommitted().GetReplayed() {
			t.Fatalf("pipelined replayed BeginTx = %v, want committed with replayed", got)
		}
		if end, _ := tx.answer(t, "BeginTx"); end.response != endOfStream {
			t.Errorf("after pipelined replayed committed, the stream gives %v, want its end with no error", end)
		}
		wantIDs(t, "after pipelined replayed BeginTx", cl, 1)
	}))
}

// When a pipelined execute step fails, the server returns begun, the results
// of earlier steps, and then the failing step's error without stepIndex. It
// aborts the earlier writes and ignores the pipelined CommitTx.
func TestTheMessagesOfAStreamPipelineStopsAtFailedStep(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"))

		for _, tc := range []struct {
			name string
			step *osmiav1.SqlStep
			want failure
		}{
			{
				name: "ASSERTION_FAILED",
				step: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (3)", Assert: changedEq(2)},
				want: failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"changedCount": "1"}},
			},
			{
				name: "UNIQUE_VIOLATION",
				step: sqlStep("INSERT INTO t (id) VALUES (1)"),
				want: failure{connect.CodeAlreadyExists, "UNIQUE_VIOLATION", map[string]string{"constraint": "_pkey", "objectName": "public.t", "objectType": "TABLE"}},
			},
		} {
			tx := cl.transaction(t)
			tx.sendAll(t,
				beginMessage(&osmiav1.BeginTx{}),
				executeMessage(sqlStep("INSERT INTO t (id) VALUES (2)")),
				executeMessage(tc.step),
				commitMessage,
			)
			if got, res := tx.answer(t, "BeginTx"); got.code != 0 || res.GetBegun() == nil {
				t.Fatalf("%s: pipelined BeginTx = %v, want begun", tc.name, got)
			}
			if got, res := tx.answer(t, "SqlStep"); got.code != 0 || res.GetStep().GetChangedCount() != 1 {
				t.Fatalf("%s: pipelined first INSERT = %v, want changed_count=1", tc.name, got)
			}
			got, _ := tx.answer(t, "SqlStep")
			checkFailure(t, tc.name+": pipelined failing step", got, tc.want)
			wantIDs(t, tc.name+": after pipelined failed step", cl, 1)
			if n := interactiveCount(t, s, "osmia_queries_active"); n != 0 {
				t.Errorf("%s: osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v, want 0", tc.name, n)
			}
		}
		if n := interactiveCount(t, s, "osmia_tx_commits_total"); n != 0 {
			t.Errorf("osmia_tx_commits_total{kind=\"INTERACTIVE_TX\"} = %v, want 0", n)
		}
	}))
}

// When a client pipelines BeginTx, execute, and RollbackTx without waiting for
// earlier responses, the server returns begun, the step result, and stream EOF
// with no error, leaving the write uncommitted.
func TestTheMessagesOfAStreamPipelineToRollback(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

		tx := cl.transaction(t)
		tx.sendAll(t,
			beginMessage(&osmiav1.BeginTx{}),
			executeMessage(sqlStep("INSERT INTO t (id) VALUES (1)")),
			rollbackMessage,
		)
		if got, res := tx.answer(t, "BeginTx"); got.code != 0 || res.GetBegun() == nil {
			t.Fatalf("pipelined BeginTx = %v, want begun", got)
		}
		if got, res := tx.answer(t, "SqlStep"); got.code != 0 || res.GetStep().GetChangedCount() != 1 {
			t.Fatalf("pipelined INSERT = %v, want changed_count=1", got)
		}
		if end, _ := tx.answer(t, "RollbackTx"); end.code != 0 || end.response != endOfStream {
			t.Fatalf("pipelined RollbackTx = %v, want the end of the stream with no error", end)
		}
		wantIDs(t, "after pipelined rollback", cl)
	}))
}

// closableClient returns a client of s through gRPC, and the function that
// closes each connection of the client.
func closableClient(t *testing.T, s *osmiaServer) (*client, func()) {
	t.Helper()
	var (
		mu    sync.Mutex
		conns []net.Conn
		d     net.Dialer
	)
	cl := newClientWith(t, s, entryGRPC, func(tr *http.Transport) {
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := d.DialContext(ctx, network, addr)
			if err == nil {
				mu.Lock()
				conns = append(conns, conn)
				mu.Unlock()
			}
			return conn, err
		}
	})
	return cl, func() {
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("close a connection of the client: %v", err)
			}
		}
	}
}

// awaitNoInteractive waits until /metrics of s counts no interactive
// transaction in progress. Then it fails the test unless no snapshot lives.
func awaitNoInteractive(t *testing.T, s *osmiaServer) {
	t.Helper()
	if !procrunner.Until(cancelPatience, func() bool { return interactiveCount(t, s, "osmia_queries_active") == 0 }) {
		t.Fatalf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} is not 0 %s after the client left", cancelPatience)
	}
	if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
		t.Errorf("osmia_snapshot_oldest_age_seconds = %v after the transaction aborted, want 0: no live snapshot", age)
	}
}

// When the client closes the stream, or closes its connection, before
// CommitTx, the transaction aborts: it releases its snapshot and its count
// in progress, and has no effect.
func TestAnInteractiveTransactionAbortsWhenTheClientLeaves(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		// The client resets the stream when it closes the stream before its
		// end.
		if err := tx.stream.Close(); err != nil {
			t.Fatalf("close the stream of Transaction: %v", err)
		}
		awaitNoInteractive(t, s)
		wantIDs(t, "after the client closed the stream", cl)

		leaving, closeConns := closableClient(t, s)
		tx = leaving.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		if n := interactiveCount(t, s, "osmia_queries_active"); n != 1 {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v before the client closed its connection, want 1", n)
		}
		closeConns()
		awaitNoInteractive(t, s)
		wantIDs(t, "after the client closed its connection", cl)

		cl.begin(t, &osmiav1.BeginTx{}).run(t, sqlStep("INSERT INTO t (id) VALUES (1), (2)"))
	}))
}

// streamDeadline is the deadline of the stream of the test of the deadline.
// The client begins a transaction and runs a statement well within it, also
// on a busy runner with the race detector.
const streamDeadline = 2 * time.Second

// The deadline of the stream ends the transaction at once, also while the
// client keeps the stream open: the transaction releases its snapshot and
// its count in progress, and has no effect. The next message gets
// DEADLINE_EXCEEDED. The client sends the deadline in the header of the
// stream, and its own context has none, so only the server ends the stream.
func TestAnInteractiveTransactionAbortsAtTheDeadlineOfItsStream(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		header := http.Header{"Grpc-Timeout": {strconv.FormatInt(streamDeadline.Milliseconds(), 10) + "m"}}
		var protocols http.Protocols
		protocols.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &protocols}
		t.Cleanup(tr.CloseIdleConnections)
		hc := &http.Client{Transport: headerTransport{base: tr, header: header}}
		late := &client{db: osmiav1connect.NewDatabaseServiceClient(newConnectClientWith(t, connecthttp.NewTransport(hc, s.baseURL(), connecthttp.WithGRPC()), auditInterceptor(t, entryGRPC, true))), srv: s, mode: modeOf(t)}

		tx := late.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		awaitNoInteractive(t, s)
		got, _ := tx.execute(t, sqlStep("SELECT * FROM t"))
		if got.code != connect.CodeDeadlineExceeded || got.reason != "" {
			t.Errorf("a statement after the deadline of the stream = %v, want DEADLINE_EXCEEDED with no reason", got)
		}
		wantIDs(t, "after the deadline of the stream", cl)
	}))
}

// An interactive transaction that waits for its client holds its snapshot.
// One that holds it for the limit commits. The commit of another
// transaction after the limit has passed aborts one that holds it 1 ns
// longer: it releases its snapshot and its count in progress, and its next
// message fails with SNAPSHOT_EXPIRED. A CommitTx past the limit fails with
// SNAPSHOT_EXPIRED also when no other commit came.
func TestAnIdleInteractiveTransactionGetsSnapshotExpiredPastTheLimit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		advance := stopAndFreezeClock(t, c.configuration, cl, control)
		expired := failure{connect.CodeResourceExhausted, "SNAPSHOT_EXPIRED", map[string]string{}}

		holdAlive := snapshotHoldMax
		if c.configuration != configInMemory {
			holdAlive = 290 * time.Second
		}
		atLimit := cl.begin(t, &osmiav1.BeginTx{})
		atLimit.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		advance(holdAlive)
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (100)"))
		if got := atLimit.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of a transaction that held its snapshot for the limit = %v, want committed", got)
		}

		past := cl.begin(t, &osmiav1.BeginTx{})
		past.run(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		advance(snapshotHoldMax + time.Nanosecond)
		cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (101)"))
		if n := interactiveCount(t, s, "osmia_queries_active"); n != 0 {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v after a commit past the limit of the waiting transaction, want 0", n)
		}
		if age := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); age != 0 {
			t.Errorf("osmia_snapshot_oldest_age_seconds = %v after a commit past the limit of the waiting transaction, want 0", age)
		}
		got, _ := past.execute(t, sqlStep("SELECT * FROM t"))
		checkFailure(t, "a statement of the transaction past the limit", got, expired)

		late := cl.begin(t, &osmiav1.BeginTx{})
		late.run(t, sqlStep("INSERT INTO t (id) VALUES (3)"))
		advance(snapshotHoldMax + time.Nanosecond)
		checkFailure(t, "CommitTx past the limit", late.commit(t), expired)
		wantIDs(t, "after the transactions", cl, 1, 100, 101)
	}))
}

// Interactive transactions count in the limit of the transactions and the
// queries in progress, with the batches and the queries. With the limit of
// interactive transactions begun, a new BeginTx, ExecuteTx, and Query fail
// with SERVER_BUSY and limit=transactions_in_progress. When one transaction
// ends, a new one begins.
func TestInteractiveTransactionsCountInTheLimitOfTransactionsInProgress(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		txs := make([]*txStream, maxInProgress)
		for i := range txs {
			txs[i] = cl.begin(t, &osmiav1.BeginTx{})
		}
		if n := interactiveCount(t, s, "osmia_queries_active"); n != maxInProgress {
			t.Errorf("osmia_queries_active{kind=\"INTERACTIVE_TX\"} = %v, want %d", n, maxInProgress)
		}
		busy := failure{connect.CodeResourceExhausted, "SERVER_BUSY", map[string]string{"limit": "transactions_in_progress"}}
		got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{}))
		checkFailure(t, "BeginTx at the limit", got, busy)
		checkFailure(t, "ExecuteTx at the limit", cl.executeTx(t, sqlBatch("INSERT INTO t (id) VALUES (1)")), busy)
		got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"})
		checkFailure(t, "Query at the limit", got, busy)

		if got, _ := txs[0].call(t, "RollbackTx", rollbackMessage); got.response != endOfStream {
			t.Fatalf("RollbackTx = %v, want the end of the stream", got)
		}
		next := cl.begin(t, &osmiav1.BeginTx{})
		next.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		if got := next.commit(t); got.code != 0 {
			t.Fatalf("CommitTx of the transaction after one ended = %v, want committed", got)
		}
		wantIDs(t, "after the transaction at the limit", newClient(t, s, c.entryPoint), 1)
	}))
}

// After SIGTERM, the server waits for an interactive transaction in
// progress: its statements run, and its commit commits. A new stream on a
// connection from before fails with LEADER_UNAVAILABLE. After the commit,
// the server exits with 0, and a restart of the disk server finds the row.
func TestStopWaitLetsAnInteractiveTransactionInProgressCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, _ := startStopTest(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		later := connectedClient(t, s, c.entryPoint)
		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))

		sigterm(t, s)
		got, _ := later.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{}))
		if got.code != connect.CodeUnavailable || got.reason != "LEADER_UNAVAILABLE" {
			t.Errorf("BeginTx after SIGTERM on a connection from before = %v, want UNAVAILABLE with LEADER_UNAVAILABLE", got)
		}
		checkResult(t, "a SELECT after SIGTERM", tx.run(t, sqlStep("SELECT id FROM t")), []*osmiav1.Column{{Name: "id", Type: "INT64"}}, int64Rows(1), true)
		select {
		case <-s.p.exited:
			t.Fatalf("osmia exited with %d before the transaction in progress ended", s.p.wait(t))
		default:
		}
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx after SIGTERM = %v, want committed", got)
		}
		wantStoppedWith0(t, s)
		if c.configuration == configSingleNode {
			wantRowsAfterRestart(t, s, c.entryPoint, 1)
		}
	}))
}

// The limit of the size of a response holds for each response message of the
// stream. Four statements that each return a row of a quarter of the limit
// come back in four messages, although one response of a batch cannot hold
// them all. A statement whose result is over the limit fails with
// SIZE_LIMIT_EXCEEDED and limit=response, and aborts the transaction.
func TestTheSizeLimitHoldsForEachResponseOfTheStream(t *testing.T) {
	parallel(t)
	sc := interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		// Four copies of quarter in one collected row stay below 64 MiB of
		// working memory, while the names of the columns, 63 bytes each, and
		// three more INT64 columns push the protobuf response past the 64 MiB
		// response limit. Six more columns would pass the limit of working
		// memory first, and none would leave the response below its limit.
		const quarterLen = responseMaxBytes/4 - 128
		aliases := make([]string, 4)
		var pads [4]string
		for i := range aliases {
			aliases[i] = "c" + strconv.Itoa(i+1) + "_" + strings.Repeat("a", 60)
			for j := range 3 {
				pads[i] += ", id AS p" + strconv.Itoa(i+1) + strconv.Itoa(j) + "_" + strings.Repeat("a", 59)
			}
		}
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		for id := int64(1); id <= 4; id++ {
			cl.batch(t, sqlStep(sqlRepeatInsert("t", "id", "v", id, 'q', quarterLen)))
		}
		var each []*osmiav1.SqlStep
		for id := int64(1); id <= 4; id++ {
			each = append(each, sqlStep("SELECT v AS "+aliases[id-1]+pads[id-1]+" FROM t WHERE id = $p1", int64Value(id)))
		}
		got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: each})
		wantError(t, "ExecuteTx of the four statements", got, connect.CodeResourceExhausted, "SIZE_LIMIT_EXCEEDED", map[string]string{"limit": "response"})

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id, v) VALUES (5, 'five')"))
		for _, st := range each {
			if res := tx.run(t, st); res.GetMatchedCount() != 1 {
				t.Fatalf("the statement %q has matched_count %d, want 1", st.GetSql(), res.GetMatchedCount())
			}
		}
		wide := "SELECT v AS " + aliases[0] + ", v AS " + aliases[1] + ", v AS " + aliases[2] + ", v AS " + aliases[3] + pads[0] + " FROM t WHERE id = 1"
		got, _ = tx.execute(t, sqlStep(wide))
		wantError(t, "a statement with a result over the limit", got, connect.CodeResourceExhausted, "SIZE_LIMIT_EXCEEDED", map[string]string{"limit": "response"})
		wantIDs(t, "after the statement over the limit", cl, 1, 2, 3, 4)
	})
	sc.large = true
	runScenario(t, sc)
}

// Statements sent on an interactive transaction stream run in order and see
// earlier writes of the transaction. A statement cannot read commit-determined
// RETURNING columns such as _seq and fails with INVALID_REQUEST and no
// stepIndex. Dynamic CountBound assertions run on execute, and errors on
// execute (ASSERTION_FAILED, UNIQUE_VIOLATION) carry no stepIndex. ExecuteTx
// still evaluates commit-determined RETURNING and reports stepIndex.
func TestInteractiveExecuteChecksAndErrors(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))

		tx := cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		if rows := tx.run(t, sqlStep("SELECT id FROM t")).GetRows().GetRows(); len(rows) != 1 {
			t.Errorf("the SELECT reads %d rows, want 1, the write before it", len(rows))
		}
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (2)"))
		tx.run(t, &osmiav1.SqlStep{Sql: "SELECT id FROM t", Assert: matchedEq(2)})
		tx.run(t, sqlStep("EMIT INTO s (type) VALUES ('e')"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx = %v, want committed", got)
		}
		wantIDs(t, "after the commit", cl, 1, 2)

		tx = cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, sqlStep("EMIT INTO s (type) VALUES ('e') RETURNING _seq"))
		checkFailure(t, "EMIT ... RETURNING _seq before CommitTx", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (3)"))
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (4)"))
		tx.run(t, &osmiav1.SqlStep{Sql: "SELECT id FROM t WHERE id <= $n", Params: map[string]*osmiav1.Value{"n": int64Value(1)}, Assert: matchedParam(osmiav1.BoundOp_BOUND_OP_EQ, "n")})
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx with a dynamic param assert that holds = %v, want committed", got)
		}
		wantIDs(t, "after CommitTx with dynamic param assert", cl, 1, 2, 3, 4)

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (5)"))
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (6)"))
		got, _ = tx.execute(t, &osmiav1.SqlStep{Sql: "SELECT id FROM t", Assert: matchedMax(1)})
		checkFailure(t, "execute with an assert that fails", got, failure{connect.CodeFailedPrecondition, "ASSERTION_FAILED", map[string]string{"matchedCount": "6"}})

		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (7)"))
		got, _ = tx.execute(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		checkFailure(t, "execute with a duplicate key", got, failure{connect.CodeAlreadyExists, "UNIQUE_VIOLATION", map[string]string{"constraint": "_pkey", "objectName": "public.t", "objectType": "TABLE"}})

		divide := "EMIT INTO s (type) VALUES ('e') RETURNING _seq / (_seq - _seq)"
		checkFailure(t, "ExecuteTx with a RETURNING that divides by 0", cl.executeTx(t, sqlBatch("SELECT id FROM t", divide)), failure{connect.CodeOutOfRange, "DIVISION_BY_ZERO", map[string]string{"stepIndex": "1"}})
		wantIDs(t, "after the transactions that failed", cl, 1, 2, 3, 4)
		if got, q := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT type FROM s"}); got.code != 0 || len(q.GetRows()) != 1 {
			t.Errorf("the stream s after the transactions that failed = %v, %d events, want the 1 of the first commit", got, len(q.GetRows()))
		}
	}))
}

// An interactive execute that conflicts fails with TX_CONFLICT with no
// stepIndex: here a PURGE TENANT after the begin deleted the counter of the
// AUTO_INCREMENT column that the statement takes a number from.
func TestAnInteractiveExecuteThatConflictsHasNoStepIndex(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep(createNumberedNotes))
		cl.batchIn(t, "a", sqlStep("INSERT INTO notes (body) VALUES ('x')"))

		tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("a")})
		cl.batchIn(t, "a", sqlStep("PURGE TENANT"))
		tx.run(t, sqlStep("SELECT 1"))
		got, _ := tx.execute(t, sqlStep("INSERT INTO notes (body) VALUES ('y')"))
		if got.code != connect.CodeAborted || got.reason != "TX_CONFLICT" {
			t.Fatalf("execute of an INSERT after the purge of its counter = %v, want TX_CONFLICT", got)
		}
		if i, ok := got.metadata["stepIndex"]; ok {
			t.Errorf("TX_CONFLICT of execute has stepIndex %s, want none", i)
		}
	}))
}
