package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

type recordingDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	mu    sync.Mutex
	calls []string
}

func (d *recordingDB) record(call string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call)
}

func (d *recordingDB) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	d.record("Query:" + req.GetSql())
	return stream.Send(&osmiav1.QueryResponse{})
}

func (d *recordingDB) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	sqls := make([]string, len(req.GetSteps()))
	for i, st := range req.GetSteps() {
		sqls[i] = st.GetSql()
	}
	d.record("ExecuteTx:" + strings.Join(sqls, " | "))
	return &osmiav1.ExecuteTxResponse{Results: make([]*osmiav1.StepResult, len(req.GetSteps()))}, nil
}

func (d *recordingDB) ExecuteCatalogTx(_ context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	sqls := make([]string, len(req.GetStatements()))
	for i, st := range req.GetStatements() {
		sqls[i] = st.GetSql()
	}
	d.record("ExecuteCatalogTx:" + strings.Join(sqls, " | "))
	return &osmiav1.ExecuteCatalogTxResponse{Results: make([]*osmiav1.StepResult, len(req.GetStatements()))}, nil
}

func (d *recordingDB) StartJob(_ context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	d.record("StartJob:" + req.GetSql())
	return &osmiav1.StartJobResponse{JobId: "j"}, nil
}

func (d *recordingDB) ControlJob(_ context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	d.record("ControlJob:" + req.GetSql())
	return &osmiav1.ControlJobResponse{}, nil
}

func (d *recordingDB) Control(_ context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	d.record("Control:" + req.GetSql())
	return &osmiav1.ControlResponse{}, nil
}

func (d *recordingDB) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	for {
		msg, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch a := msg.GetAction().(type) {
		case *osmiav1.TransactionRequest_Begin:
			d.record("Transaction:BEGIN")
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Execute:
			sql := a.Execute.GetSql()
			d.record("Transaction:" + sql)
			if p, perr := syntax.Parse(sql); perr == nil && !p.Statement.Kind().Class().Sends(statements.RpcTransaction) {
				ce := connect.NewError(connect.CodeInvalidArgument, "Transaction cannot send "+p.Statement.Kind().Name())
				if det, derr := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidRequest.Reason()}); derr == nil {
					ce = ce.WithDetail(det)
				}
				return ce
			}
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: &osmiav1.StepResult{}}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Commit:
			d.record("Transaction:COMMIT")
			return stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Committed{Committed: &osmiav1.CommitTxResult{}}})
		case *osmiav1.TransactionRequest_Rollback:
			d.record("Transaction:ROLLBACK")
			return nil
		}
	}
}

func startRecordingSession(t *testing.T) (*session, *recordingDB) {
	t.Helper()
	rec := &recordingDB{}
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, rec)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	t.Cleanup(srv.Close)
	db, closeIdle := newDatabaseClient(srv.Listener.Addr().String())
	t.Cleanup(closeIdle)
	return &session{db: db, out: newResultWriter(formatJSON, io.Discard)}, rec
}

// Standalone DDL and auth statements go through ExecuteCatalogTx, START JOB
// through StartJob, job control through ControlJob, operational control
// through Control, standalone queries through Query, and other statements
// through ExecuteTx. Statements inside BEGIN ... COMMIT go through
// Transaction, where a server INVALID_REQUEST aborts the open transaction.
func TestSessionRoutesEachClassToItsRPCAndAbortsInTransaction(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()

	for _, sql := range []string{
		"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
		"GRANT SELECT ON t TO reader",
		"SELECT * FROM t",
		"EXPLAIN SELECT * FROM t",
		"START JOB DELETE FROM t",
		"PAUSE JOB 'j'",
		"PAUSE CONSUMER c",
		"DELETE FROM t",
	} {
		if err := s.run(ctx, sql); err != nil {
			t.Fatalf("run %q: %v", sql, err)
		}
	}

	want := []string{
		"ExecuteCatalogTx:CREATE TABLE t (id INT64, PRIMARY KEY (id))",
		"ExecuteCatalogTx:GRANT SELECT ON t TO reader",
		"Query:SELECT * FROM t",
		"Query:EXPLAIN SELECT * FROM t",
		"StartJob:START JOB DELETE FROM t",
		"ControlJob:PAUSE JOB 'j'",
		"Control:PAUSE CONSUMER c",
		"ExecuteTx:DELETE FROM t",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("standalone calls = %v, want %v", rec.calls, want)
	}

	// After a data statement, and in a transaction with a tenant ID, a DDL or
	// auth statement goes through the Transaction stream, where the server
	// rejects it.
	for _, begin := range []string{"BEGIN", "BEGIN FOR TENANT 'tenant_1'"} {
		for _, script := range [][]string{
			{begin, "INSERT INTO t (id) VALUES (1)", "CREATE TABLE u (id INT64, PRIMARY KEY (id))"},
			{begin, "SELECT * FROM t", "GRANT SELECT ON t TO reader"},
			{"BEGIN FOR TENANT 'tenant_1'", "CREATE TABLE u (id INT64, PRIMARY KEY (id))"},
		} {
			rec.calls = nil
			last := len(script) - 1
			for _, sql := range script[:last] {
				if err := s.run(ctx, sql); err != nil {
					t.Fatalf("run %q: %v", sql, err)
				}
			}
			err := s.run(ctx, script[last])
			se, ok := errors.AsType[*statementError](err)
			if !ok || !se.aborted {
				t.Fatalf("script %q: the last statement = %v, want an aborted statementError", script, err)
			}
			if s.inTx() {
				t.Fatalf("script %q: session still inTx after the server rejected its last statement", script)
			}
			if got := rec.calls[len(rec.calls)-1]; got != "Transaction:"+script[last] {
				t.Fatalf("script %q: the last call = %q, want the statement on the Transaction stream", script, got)
			}
		}
	}
}

// In a transaction without a tenant ID whose first statement is DDL or auth,
// osmia sql holds the statements and sends them in one ExecuteCatalogTx at
// COMMIT.
// A statement that does not parse among them is held too, for the server to
// report. ROLLBACK sends nothing, and a statement of another class among them ends
// the transaction at once, before COMMIT, and sends nothing.
func TestSessionSendsADDLTransactionInOneExecuteCatalogTx(t *testing.T) {
	s, rec := startRecordingSession(t)
	t.Cleanup(func() {
		if s.inTx() {
			if err := s.abandon(); err != nil {
				t.Errorf("roll back the open transaction: %v", err)
			}
		}
	})
	ctx := t.Context()
	run := func(sqls ...string) {
		t.Helper()
		for _, sql := range sqls {
			if err := s.run(ctx, sql); err != nil {
				t.Fatalf("run %q: %v", sql, err)
			}
		}
	}

	run("BEGIN", "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "GRANT SELECT ON a TO reader", "CREATE TABLE b (id INT64, PRIMARY KEY (id))")
	if len(rec.calls) != 0 {
		t.Fatalf("before COMMIT, osmia sql sent %v", rec.calls)
	}
	run("COMMIT")
	want := []string{"ExecuteCatalogTx:CREATE TABLE a (id INT64, PRIMARY KEY (id)) | GRANT SELECT ON a TO reader | CREATE TABLE b (id INT64, PRIMARY KEY (id))"}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
	if s.inTx() {
		t.Fatal("session still inTx after COMMIT")
	}

	rec.calls = nil
	run("BEGIN", "CREATE TABLE c (id INT64, PRIMARY KEY (id))", "CREATE TABLE d (id INT64 PRIMARY", "COMMIT")
	want = []string{"ExecuteCatalogTx:CREATE TABLE c (id INT64, PRIMARY KEY (id)) | CREATE TABLE d (id INT64 PRIMARY"}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("with a statement that does not parse, calls = %v, want %v", rec.calls, want)
	}

	rec.calls = nil
	run("BEGIN", "CREATE TABLE c (id INT64, PRIMARY KEY (id))", "ROLLBACK", "BEGIN", "COMMIT")
	if len(rec.calls) != 0 {
		t.Fatalf("ROLLBACK and an empty COMMIT sent %v", rec.calls)
	}

	for _, other := range []string{
		"INSERT INTO a (id) VALUES (1)",
		"SELECT * FROM a",
		"PAUSE CONSUMER c",
	} {
		rec.calls = nil
		run("BEGIN", "CREATE TABLE d (id INT64, PRIMARY KEY (id))")
		err := s.run(ctx, other)
		se, ok := errors.AsType[*statementError](err)
		if !ok || !se.aborted {
			t.Fatalf("run %q after DDL in BEGIN = %v, want an aborted statementError", other, err)
		}
		if s.inTx() {
			t.Fatalf("session still inTx after %q", other)
		}
		if len(rec.calls) != 0 {
			t.Fatalf("the mixed transaction sent %v", rec.calls)
		}
	}
}

// With --tenant, osmia sql rejects an operational control statement before
// it sends anything, because Control acts on the whole instance and has no
// tenant ID. A single-tenant ControlJob still goes out with the tenant.
func TestSessionRejectsControlWithTenant(t *testing.T) {
	s, rec := startRecordingSession(t)
	s.opts.tenant = "acme:tenant_1"
	ctx := t.Context()

	for _, sql := range []string{"PAUSE CONSUMER c", "CREATE TABLE u (id INT64, PRIMARY KEY (id))"} {
		err := s.run(ctx, sql)
		if _, ok := errors.AsType[*statementError](err); !ok {
			t.Fatalf("run %q with --tenant = %v, want a statementError", sql, err)
		}
	}
	if err := s.run(ctx, "PAUSE JOB 'j'"); err != nil {
		t.Fatalf("run PAUSE JOB with --tenant: %v", err)
	}
	if want := []string{"ControlJob:PAUSE JOB 'j'"}; !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
}
