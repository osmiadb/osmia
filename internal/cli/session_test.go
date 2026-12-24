package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

type recordingDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	mu    sync.Mutex
	calls []string
	// params holds the params of each request or step that has some, in
	// the order of the calls.
	params []map[string]*osmiav1.Value
	// controlCount is the count of each response of Control.
	controlCount uint64
}

// withParams returns the record of a call with the params ps, which names
// the parameters after the call when ps has some, and keeps ps.
func (d *recordingDB) withParams(call string, ps map[string]*osmiav1.Value) string {
	if len(ps) == 0 {
		return call
	}
	d.mu.Lock()
	d.params = append(d.params, ps)
	d.mu.Unlock()
	return call + " $" + strings.Join(slices.Sorted(maps.Keys(ps)), ",$")
}

func (d *recordingDB) record(call string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call)
}

// withTenant returns the name of an RPC, with the tenant tn when it has one,
// the fence token fence in brackets when it is not empty, and the tag in
// braces when it is not empty.
func withTenant(rpc string, tn *osmiav1.TenantKey, fence string) string {
	if tn != nil {
		rpc += "(" + tn.GetType() + ":" + tn.GetId() + ")"
	}
	if fence != "" {
		rpc += "[" + fence + "]"
	}
	return rpc
}

func withTag(rpc, tag string) string {
	if tag == "" {
		return rpc
	}
	return rpc + "{" + tag + "}"
}

func (d *recordingDB) Query(_ context.Context, req *osmiav1.QueryRequest, stream osmiav1connect.DatabaseServiceQueryServerStream) error {
	d.record(d.withParams(withTag(withTenant("Query", req.GetTenant(), req.GetFenceToken()), req.GetTag())+":"+req.GetSql(), req.GetParams()))
	return stream.Send(&osmiav1.QueryResponse{})
}

func (d *recordingDB) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	sqls := make([]string, len(req.GetSteps()))
	for i, st := range req.GetSteps() {
		sqls[i] = d.withParams(st.GetSql(), st.GetParams())
	}
	d.record(withTag(withTenant("ExecuteTx", req.GetTenant(), req.GetFenceToken()), req.GetTag()) + ":" + strings.Join(sqls, " | "))
	results := make([]*osmiav1.StepResult, len(sqls))
	for i, sql := range sqls {
		results[i] = stepResultOf(sql)
	}
	return &osmiav1.ExecuteTxResponse{Results: results}, nil
}

// stepResultOf returns the result that the recording server gives the
// statement sql. A statement with ON ROW ERROR SKIP takes the input rows 0
// and 2, which RETURNING returns as id 1 and 3, and skips the rows 1 and 3.
// Any other statement returns nothing.
func stepResultOf(sql string) *osmiav1.StepResult {
	if !strings.Contains(sql, "ON ROW ERROR SKIP") {
		return &osmiav1.StepResult{}
	}
	r := &osmiav1.StepResult{
		ChangedCount: 2,
		RowErrors: []*osmiav1.RowError{
			{RowIndex: 1, Reason: "CHECK_VIOLATION", Message: "a\nb", Metadata: map[string]string{"objectName": "public.t", "constraint": "k_ok"}},
			{RowIndex: 3, Reason: "DIVISION_BY_ZERO", Message: "division by zero"},
		},
	}
	if strings.Contains(sql, "RETURNING") {
		r.Rows = &osmiav1.ResultSet{
			Columns: []*osmiav1.Column{{Name: "id", Type: "INT64"}},
			Rows:    []*osmiav1.Row{{Values: []*osmiav1.Value{int64Value(1)}}, {Values: []*osmiav1.Value{int64Value(3)}}},
		}
		r.ReturnedRowIndices = []uint32{0, 2}
	}
	return r
}

func (d *recordingDB) ExecuteCatalogTx(_ context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	sqls := make([]string, len(req.GetStatements()))
	for i, st := range req.GetStatements() {
		sqls[i] = d.withParams(st.GetSql(), st.GetParams())
		if strings.Contains(sqls[i], "FAIL") {
			ce := connect.NewError(connect.CodeInvalidArgument, "the statement fails")
			info := &errdetails.ErrorInfo{Reason: reasons.InvalidRequest.Reason(), Metadata: map[string]string{
				reasons.MetadataStepIndex.Name(): strconv.Itoa(i),
				reasons.MetadataSqlOffset.Name(): strconv.Itoa(strings.Index(sqls[i], "FAIL")),
			}}
			if det, derr := connectproto.NewErrorDetail(info); derr == nil {
				ce = ce.WithDetail(det)
			}
			return nil, ce
		}
	}
	d.record(withTag("ExecuteCatalogTx", req.GetTag()) + ":" + strings.Join(sqls, " | "))
	return &osmiav1.ExecuteCatalogTxResponse{Results: make([]*osmiav1.StepResult, len(req.GetStatements()))}, nil
}

func (d *recordingDB) StartJob(_ context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	d.record(d.withParams(withTag(withTenant("StartJob", req.GetTenant(), req.GetFenceToken()), req.GetTag())+":"+req.GetSql(), req.GetParams()))
	return &osmiav1.StartJobResponse{JobId: "j"}, nil
}

func (d *recordingDB) ControlJob(_ context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	d.record(d.withParams(withTenant("ControlJob", req.GetTenant(), req.GetFenceToken())+":"+req.GetSql(), req.GetParams()))
	return &osmiav1.ControlJobResponse{}, nil
}

func (d *recordingDB) Extend(_ context.Context, req *osmiav1.ExtendRequest) (*osmiav1.ExtendResponse, error) {
	target := "delivery " + req.GetDelivery()
	if req.GetScheduled() != "" {
		target = "scheduled " + req.GetScheduled()
	}
	d.record(withTenant("Extend", req.GetTenant(), "") + ":" + target + " " + req.GetReceipt())
	return &osmiav1.ExtendResponse{}, nil
}

func (d *recordingDB) Control(_ context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	d.record(d.withParams("Control:"+req.GetSql(), req.GetParams()))
	return &osmiav1.ControlResponse{Count: d.controlCount, Changed: d.controlCount > 0}, nil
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
			begin := "Transaction:BEGIN"
			if a.Begin.GetReadOnly() {
				begin += " READ ONLY"
			}
			if tn := a.Begin.GetTenant(); tn != nil {
				begin += " FOR TENANT " + strings.TrimPrefix(tn.GetType()+" "+tn.GetId(), " ")
			}
			if f := a.Begin.GetFenceToken(); f != "" {
				begin += " [" + f + "]"
			}
			if tag := a.Begin.GetTag(); tag != "" {
				begin += " {" + tag + "}"
			}
			d.record(begin)
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Execute:
			sql := a.Execute.GetSql()
			d.record(d.withParams("Transaction:"+sql, a.Execute.GetParams()))
			if p, perr := syntax.Parse(sql); perr == nil && !p.Statement.Kind().Class().Sends(statements.RpcTransaction) {
				ce := connect.NewError(connect.CodeInvalidArgument, "Transaction cannot send "+p.Statement.Kind().Name())
				if det, derr := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.InvalidRequest.Reason()}); derr == nil {
					ce = ce.WithDetail(det)
				}
				return ce
			}
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Step{Step: stepResultOf(sql)}}); err != nil {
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
	return startSession(t, rec), rec
}

// startSession returns a session with a server that h serves.
func startSession(t *testing.T, h osmiav1connect.DatabaseServiceHandler) *session {
	t.Helper()
	addr := startServer(t, h)
	db, closeIdle, err := newDatabaseClient(remoteOptions{addr: addr}, nil)
	if err != nil {
		t.Fatalf("newDatabaseClient(%q): %v", addr, err)
	}
	t.Cleanup(closeIdle)
	return &session{db: db, out: newResultWriter(formatJSON, io.Discard)}
}

// startServer starts a server that h serves, and returns its address.
func startServer(t *testing.T, h osmiav1connect.DatabaseServiceHandler) string {
	t.Helper()
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, h)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String()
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
		"GRANT SELECT ON TABLE t TO reader",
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
		"ExecuteCatalogTx:GRANT SELECT ON TABLE t TO reader",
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

	// BEGIN opens the Transaction stream at once. A DDL or auth statement in
	// it goes through the stream, where the server rejects it, and the
	// transaction is then aborted.
	for _, begin := range []string{"BEGIN", "BEGIN FOR TENANT tk 'tenant_1'"} {
		for _, script := range [][]string{
			{begin, "INSERT INTO t (id) VALUES (1)", "CREATE TABLE u (id INT64, PRIMARY KEY (id))"},
			{begin, "SELECT * FROM t", "GRANT SELECT ON TABLE t TO reader"},
			{begin, "CREATE TABLE u (id INT64, PRIMARY KEY (id))"},
		} {
			rec.calls = nil
			last := len(script) - 1
			for _, sql := range script[:last] {
				if err := s.run(ctx, sql); err != nil {
					t.Fatalf("run %q: %v", sql, err)
				}
			}
			if !strings.HasPrefix(rec.calls[0], "Transaction:BEGIN") {
				t.Fatalf("script %q: the first call = %q, want the begin of the stream at BEGIN", script, rec.calls[0])
			}
			err := s.run(ctx, script[last])
			se, ok := errors.AsType[*statementError](err)
			if !ok || !se.aborted {
				t.Fatalf("script %q: the last statement = %v, want an aborted statementError", script, err)
			}
			if !s.aborted() {
				t.Fatalf("script %q: the session is in the state %d after the server rejected its last statement, want txAborted", script, s.tx.state)
			}
			if got := rec.calls[len(rec.calls)-1]; got != "Transaction:"+script[last] {
				t.Fatalf("script %q: the last call = %q, want the statement on the Transaction stream", script, got)
			}
			if err := s.run(ctx, "ROLLBACK"); err != nil || s.inTx() {
				t.Fatalf("script %q: ROLLBACK of the aborted transaction = %v, in a transaction %v", script, err, s.inTx())
			}
		}
	}
}

// EXTEND ON outside a transaction goes through Extend, with the kind of its
// lease, its target, its receipt, and the tenant of --tenant. Inside BEGIN
// and BEGIN CATALOG, it aborts the transaction with INVALID_REQUEST, and
// sends nothing. It takes no --page-token.
func TestSessionSendsExtendOnWithExtend(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()
	for _, sql := range []string{"EXTEND ON w DELIVERY 'r1'", "extend on billing.jobs scheduled 'r''2'"} {
		if err := s.run(ctx, sql); err != nil {
			t.Fatalf("run %q: %v", sql, err)
		}
	}
	s.opts.tenant = &osmiav1.TenantKey{Type: "public.acme", Id: "tenant_1"}
	if err := s.run(ctx, "EXTEND ON q DELIVERY 'r3'"); err != nil {
		t.Fatalf("run EXTEND ON with --tenant: %v", err)
	}
	want := []string{"Extend:delivery w r1", "Extend:scheduled billing.jobs r'2", "Extend(public.acme:tenant_1):delivery q r3"}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
	s.opts.tenant = nil
	for _, begin := range []string{"BEGIN", "BEGIN CATALOG"} {
		rec.calls = nil
		if err := s.run(ctx, begin); err != nil {
			t.Fatalf("run %s: %v", begin, err)
		}
		err := s.run(ctx, "EXTEND ON w DELIVERY 'r'")
		se, ok := errors.AsType[*statementError](err)
		if !ok || !se.aborted || !strings.Contains(err.Error(), "INVALID_REQUEST") || !s.aborted() {
			t.Fatalf("EXTEND ON after %s = %v, want INVALID_REQUEST that aborts the transaction", begin, err)
		}
		for _, call := range rec.calls {
			if strings.HasPrefix(call, "Extend") || strings.Contains(call, "EXTEND") {
				t.Fatalf("EXTEND ON after %s sent %q, want nothing", begin, call)
			}
		}
		if err := s.run(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	rec.calls = nil
	s.pageToken = opt.Some("tok")
	if err := s.run(ctx, "EXTEND ON w DELIVERY 'r'"); err == nil || len(rec.calls) != 0 {
		t.Fatalf("EXTEND ON with --page-token = %v and the calls %v, want an error and no call", err, rec.calls)
	}
}

// PAUSE and RESUME outside a transaction go through Control, and print the
// kind of the statement. They take no --tenant and no --page-token, and send
// nothing then. Inside BEGIN and BEGIN CATALOG, they abort the transaction
// with INVALID_REQUEST.
func TestSessionSendsPauseAndResumeWithControl(t *testing.T) {
	s, rec := startRecordingSession(t)
	var out bytes.Buffer
	s.out = newResultWriter(formatTable, &out)
	ctx := t.Context()
	for _, sql := range []string{"PAUSE CONSUMER c", "RESUME QUEUE billing.jobs"} {
		if err := s.run(ctx, sql); err != nil {
			t.Fatalf("run %q: %v", sql, err)
		}
	}
	if want := []string{"Control:PAUSE CONSUMER c", "Control:RESUME QUEUE billing.jobs"}; !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
	if got, want := out.String(), "PAUSE CONSUMER\nRESUME QUEUE\n"; got != want {
		t.Fatalf("the output is %q, want %q", got, want)
	}
	rec.calls = nil
	s.opts.tenant = &osmiav1.TenantKey{Type: "public.acme", Id: "tenant_1"}
	if err := s.run(ctx, "PAUSE CONSUMER c"); err == nil || len(rec.calls) != 0 {
		t.Fatalf("PAUSE CONSUMER with --tenant = %v and the calls %v, want an error and no call", err, rec.calls)
	}
	s.opts.tenant = nil
	s.pageToken = opt.Some("tok")
	if err := s.run(ctx, "PAUSE CONSUMER c"); err == nil || len(rec.calls) != 0 {
		t.Fatalf("PAUSE CONSUMER with --page-token = %v and the calls %v, want an error and no call", err, rec.calls)
	}
	if s.pageToken.IsSome() {
		t.Fatal("the session keeps --page-token after PAUSE CONSUMER refused it")
	}
	for _, begin := range []string{"BEGIN", "BEGIN CATALOG"} {
		rec.calls = nil
		if err := s.run(ctx, begin); err != nil {
			t.Fatalf("run %s: %v", begin, err)
		}
		err := s.run(ctx, "RESUME CONSUMER c")
		se, ok := errors.AsType[*statementError](err)
		if !ok || !se.aborted || !strings.Contains(err.Error(), "INVALID_REQUEST") || !s.aborted() {
			t.Fatalf("RESUME CONSUMER after %s = %v, want INVALID_REQUEST that aborts the transaction", begin, err)
		}
		if slices.Contains(rec.calls, "Control:RESUME CONSUMER c") {
			t.Fatalf("RESUME CONSUMER after %s sent it through Control", begin)
		}
		if err := s.run(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
}

// BEGIN CATALOG holds the statements, checks each one when it arrives, and
// sends them in one ExecuteCatalogTx at COMMIT. ROLLBACK sends nothing. A
// statement that does not parse, a statement with a built-in type or a name
// of a new table or column that breaks the rules, a statement of another
// class, and a nested BEGIN abort the transaction at once, and send nothing.
// A named type, which the catalog decides, fails at COMMIT. An empty BEGIN
// CATALOG fails at COMMIT, and --tenant rejects BEGIN CATALOG. The error of
// COMMIT names the statement at its stepIndex, and the position of its
// sqlOffset.
func TestSessionSendsABeginCatalogInOneExecuteCatalogTx(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()
	run := func(sqls ...string) {
		t.Helper()
		for _, sql := range sqls {
			if err := s.run(ctx, sql); err != nil {
				t.Fatalf("run %q: %v", sql, err)
			}
		}
	}

	run("BEGIN CATALOG", "CREATE TABLE a (id INT64, PRIMARY KEY (id))", "GRANT SELECT ON TABLE a TO reader", "CREATE TABLE b (id INT64, PRIMARY KEY (id))")
	if len(rec.calls) != 0 {
		t.Fatalf("before COMMIT, osmia sql sent %v", rec.calls)
	}
	run("COMMIT")
	want := []string{"ExecuteCatalogTx:CREATE TABLE a (id INT64, PRIMARY KEY (id)) | GRANT SELECT ON TABLE a TO reader | CREATE TABLE b (id INT64, PRIMARY KEY (id))"}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
	if s.inTx() {
		t.Fatal("session still inTx after COMMIT")
	}

	rec.calls = nil
	run("BEGIN CATALOG", "CREATE TABLE c (id INT64, PRIMARY KEY (id))", "CREATE TABLE h (id INT64, v Struct(a public.money, b DECIMAL(38, 2)), w Nullable(TIMESTAMP), PRIMARY KEY (id))", "ROLLBACK")
	if len(rec.calls) != 0 || s.inTx() {
		t.Fatalf("ROLLBACK sent %v, in a transaction %v", rec.calls, s.inTx())
	}

	run("BEGIN CATALOG")
	err := s.run(ctx, "COMMIT")
	if _, ok := errors.AsType[*statementError](err); !ok || !strings.Contains(err.Error(), "INVALID_REQUEST") || s.inTx() {
		t.Fatalf("an empty COMMIT = %v, in a transaction %v, want INVALID_REQUEST and no transaction", err, s.inTx())
	}

	for _, other := range []string{
		"INSERT INTO a (id) VALUES (1)",
		"SELECT * FROM a",
		"PAUSE CONSUMER c",
		"START JOB DELETE FROM a",
		"EXPLAIN SELECT * FROM a",
		"CREATE TABLE d (id INT64 PRIMARY",
		"CREATE TABLE d2 (id INT64, v DECIMAL(100, 2), PRIMARY KEY (id))",
		"CREATE TABLE d2 (id INT64, v DECIMAL(5, 10), PRIMARY KEY (id))",
		"CREATE TABLE d2 (id INT64, v Nullable(Array(DECIMAL(0, 0))), PRIMARY KEY (id))",
		"CREATE TABLE d2 (id INT64, v Map(STRING, Nullable(Nullable(INT64))), PRIMARY KEY (id))",
		"CREATE TABLE d2 (id INT64, v Struct(a public.money, b DECIMAL(100, 2)), PRIMARY KEY (id))",
		"CREATE TABLE d2 (id INT64, v TIMESTAMP('Nowhere/Nothing'), PRIMARY KEY (id))",
		"ALTER TABLE a ADD COLUMN v DECIMAL(100, 2)",
		"CREATE TABLE D2 (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE d2 (Id INT64, PRIMARY KEY (Id))",
		"BEGIN",
		"BEGIN CATALOG",
	} {
		rec.calls = nil
		run("BEGIN CATALOG", "CREATE TABLE d (id INT64, PRIMARY KEY (id))")
		err := s.run(ctx, other)
		se, ok := errors.AsType[*statementError](err)
		if !ok || !se.aborted || !s.aborted() {
			t.Fatalf("run %q in BEGIN CATALOG = %v, state %d, want an aborted statementError and txAborted", other, err, s.tx.state)
		}
		if err := s.run(ctx, "CREATE TABLE e (id INT64, PRIMARY KEY (id))"); err == nil {
			t.Fatalf("after %q, the aborted transaction took a statement", other)
		}
		err = s.run(ctx, "COMMIT")
		if _, ok := errors.AsType[*statementError](err); !ok || s.inTx() {
			t.Fatalf("COMMIT of the aborted transaction = %v, in a transaction %v, want an error and no transaction", err, s.inTx())
		}
		if len(rec.calls) != 0 {
			t.Fatalf("the aborted transaction after %q sent %v", other, rec.calls)
		}
	}

	run("BEGIN CATALOG", "CREATE TABLE f (id INT64, PRIMARY KEY (id))", "CREATE TABLE g (id FAIL, PRIMARY KEY (id))")
	err = s.run(ctx, "COMMIT")
	if err == nil || !strings.Contains(err.Error(), "statement 2 (CREATE TABLE g (id FAIL, PRIMARY KEY (id))) at line 1, column 20") || s.inTx() {
		t.Fatalf("the failed COMMIT = %v, in a transaction %v, want the position of the statement 2", err, s.inTx())
	}

	s.opts.tenant = &osmiav1.TenantKey{Type: "public.acme", Id: "tenant_1"}
	err = s.run(ctx, "BEGIN CATALOG")
	if _, ok := errors.AsType[*statementError](err); !ok || s.inTx() {
		t.Fatalf("BEGIN CATALOG with --tenant = %v, in a transaction %v, want an error and no transaction", err, s.inTx())
	}
}

// BEGIN [READ ONLY] [FOR TENANT] opens its Transaction stream at once. A
// statement that fails in it, on the server or on the client, aborts the
// transaction: the client rolls the stream back at once, and sends no later
// statement until ROLLBACK or COMMIT ends the transaction.
func TestSessionBlocksAnAbortedTransaction(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()
	for _, tc := range []struct{ begin, call string }{
		{"BEGIN READ ONLY", "Transaction:BEGIN READ ONLY"},
		{"BEGIN READ ONLY FOR TENANT tk 'tenant_1'", "Transaction:BEGIN READ ONLY FOR TENANT public.tk tenant_1"},
		{"BEGIN", "Transaction:BEGIN"},
	} {
		for _, failing := range []string{"CREATE TABLE u (id INT64, PRIMARY KEY (id))", "COMMIT WORK"} {
			for _, end := range []string{"ROLLBACK", "COMMIT"} {
				rec.calls = nil
				if err := s.run(ctx, tc.begin); err != nil {
					t.Fatal(err)
				}
				if rec.calls[0] != tc.call {
					t.Fatalf("%s: the first call = %q, want %q", tc.begin, rec.calls[0], tc.call)
				}
				if err := s.run(ctx, "SELECT * FROM t"); err != nil {
					t.Fatal(err)
				}
				err := s.run(ctx, failing)
				if se, ok := errors.AsType[*statementError](err); !ok || !se.aborted || !s.aborted() {
					t.Fatalf("%s: %q = %v, state %d, want an aborted transaction", tc.begin, failing, err, s.tx.state)
				}
				calls := len(rec.calls)
				if failing == "COMMIT WORK" && rec.calls[calls-1] != "Transaction:ROLLBACK" {
					t.Fatalf("%s: after a statement that failed on the client, calls = %v, want the rollback of the stream", tc.begin, rec.calls)
				}
				for _, sql := range []string{"SELECT * FROM t", "INSERT INTO t (id) VALUES (1)", "BEGIN"} {
					if err := s.run(ctx, sql); err == nil || !s.aborted() {
						t.Fatalf("%s: %q in the aborted transaction = %v, want an error", tc.begin, sql, err)
					}
				}
				if len(rec.calls) != calls {
					t.Fatalf("%s: the aborted transaction sent %v", tc.begin, rec.calls[calls:])
				}
				err = s.run(ctx, end)
				if (end == "ROLLBACK") != (err == nil) || s.inTx() {
					t.Fatalf("%s: %s of the aborted transaction = %v, in a transaction %v", tc.begin, end, err, s.inTx())
				}
			}
		}
	}
}

// With --tenant, osmia sql rejects an operational control statement before
// it sends anything, because Control acts on the whole instance and has no
// tenant ID. A single-tenant ControlJob still goes out with the tenant.
func TestSessionRejectsControlWithTenant(t *testing.T) {
	s, rec := startRecordingSession(t)
	s.opts.tenant = &osmiav1.TenantKey{Type: "public.acme", Id: "tenant_1"}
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
	if want := []string{"ControlJob(public.acme:tenant_1):PAUSE JOB 'j'"}; !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %v, want %v", rec.calls, want)
	}
}

// Without --tenant, BEGIN [READ ONLY] opens a transaction on the Global
// Shard, and BEGIN [READ ONLY] FOR TENANT <type> '<id>' one of that tenant,
// with the full name of its type. BEGIN FOR TENANT '<id>' sends the tenant
// ID without a type. The prompt shows the tenant of the transaction, also
// when it is aborted. An empty tenant ID fails before the session sends
// anything, and opens no transaction on the Global Shard.
func TestSessionBeginsATransactionOfTheTenantOfForTenant(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()
	for _, tc := range []struct{ begin, call, prompt string }{
		{"BEGIN", "Transaction:BEGIN", "osmia*> "},
		{"BEGIN READ ONLY", "Transaction:BEGIN READ ONLY", "osmia*> "},
		{"BEGIN FOR TENANT ws 't1'", "Transaction:BEGIN FOR TENANT public.ws t1", "osmia(public.ws:t1)*> "},
		{"BEGIN READ ONLY FOR TENANT billing.ws 'a:b'", "Transaction:BEGIN READ ONLY FOR TENANT billing.ws a:b", "osmia(billing.ws:a:b)*> "},
		{"BEGIN FOR TENANT 't1'", "Transaction:BEGIN FOR TENANT t1", "osmia(t1)*> "},
		{"BEGIN READ ONLY FOR TENANT 'a:b'", "Transaction:BEGIN READ ONLY FOR TENANT a:b", "osmia(a:b)*> "},
	} {
		rec.calls = nil
		if got := s.prompt(false); got != "osmia> " {
			t.Fatalf("the prompt before %s = %q, want %q", tc.begin, got, "osmia> ")
		}
		if err := s.run(ctx, tc.begin); err != nil {
			t.Fatalf("run %q: %v", tc.begin, err)
		}
		if got := s.prompt(false); got != tc.prompt {
			t.Errorf("the prompt after %s = %q, want %q", tc.begin, got, tc.prompt)
		}
		if got, want := s.prompt(true), strings.Repeat(" ", len(tc.prompt)-3)+"-> "; got != want {
			t.Errorf("the prompt of a statement that goes on after %s = %q, want %q", tc.begin, got, want)
		}
		if err := s.run(ctx, "COMMIT WORK"); err == nil || !s.aborted() {
			t.Fatalf("COMMIT WORK = %v, want an aborted transaction", err)
		}
		if got, want := s.prompt(false), strings.TrimSuffix(tc.prompt, "*> ")+"!> "; got != want {
			t.Errorf("the prompt of the aborted transaction of %s = %q, want %q", tc.begin, got, want)
		}
		if err := s.run(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
		if want := []string{tc.call, "Transaction:ROLLBACK"}; !slices.Equal(rec.calls, want) {
			t.Errorf("%s: calls = %v, want %v", tc.begin, rec.calls, want)
		}
	}
	rec.calls = nil
	for _, begin := range []string{"BEGIN FOR TENANT ''", "BEGIN READ ONLY FOR TENANT ''", "BEGIN FOR TENANT org ''"} {
		err := s.run(ctx, begin)
		if se, ok := errors.AsType[*statementError](err); !ok || se.aborted || s.inTx() {
			t.Errorf("run %q = %v, in a transaction %v, want a statementError and no transaction", begin, err, s.inTx())
		}
	}
	if err := s.run(ctx, "CROSS TENANT SELECT * FROM t"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"Query:CROSS TENANT SELECT * FROM t"}; !slices.Equal(rec.calls, want) {
		t.Errorf("calls = %v, want %v", rec.calls, want)
	}
}

// With --tenant, the session runs only that tenant: BEGIN [READ ONLY], and
// BEGIN FOR TENANT of the same tenant, open a transaction of it, and a
// statement outside a transaction goes with it. A CROSS TENANT query,
// BEGIN CATALOG, and BEGIN FOR TENANT of another tenant fail before the
// session sends anything; in a transaction, a CROSS TENANT query aborts it.
func TestSessionRunsOnlyTheTenantOfTheTenantFlag(t *testing.T) {
	s, rec := startRecordingSession(t)
	s.opts.tenant = &osmiav1.TenantKey{Type: "public.acme", Id: "t1"}
	ctx := t.Context()
	if got := s.prompt(false); got != "osmia(public.acme:t1)> " {
		t.Errorf("the prompt = %q, want the tenant of --tenant", got)
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT * FROM t",
		"EXPLAIN CROSS TENANT SELECT * FROM t",
		"CROSS TENANT EXCLUDING FENCED SELECT * FROM t",
		"BEGIN CATALOG",
		"BEGIN FOR TENANT acme 't2'",
		"BEGIN FOR TENANT other 't1'",
		"BEGIN READ ONLY FOR TENANT billing.acme 't1'",
		"BEGIN FOR TENANT \"public\".\"acme\" 'T1'",
		"BEGIN FOR TENANT 't1'",
	} {
		err := s.run(ctx, sql)
		if se, ok := errors.AsType[*statementError](err); !ok || se.aborted || s.inTx() {
			t.Errorf("run %q with --tenant = %v, in a transaction %v, want a statementError and no transaction", sql, err, s.inTx())
		}
	}
	if len(rec.calls) != 0 {
		t.Fatalf("the refused statements sent %v", rec.calls)
	}

	for _, sql := range []string{"SELECT * FROM t", "DELETE FROM t", "START JOB DELETE FROM t"} {
		if err := s.run(ctx, sql); err != nil {
			t.Fatalf("run %q: %v", sql, err)
		}
	}
	for _, begin := range []string{"BEGIN", "BEGIN READ ONLY", "BEGIN FOR TENANT acme 't1'", "BEGIN FOR TENANT public.acme 't1'", "BEGIN FOR TENANT \"acme\" 't1'"} {
		if err := s.run(ctx, begin); err != nil {
			t.Fatalf("run %q: %v", begin, err)
		}
		if got := s.prompt(false); got != "osmia(public.acme:t1)*> " {
			t.Errorf("the prompt after %s = %q", begin, got)
		}
		if err := s.run(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.run(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	err := s.run(ctx, "CROSS TENANT SELECT * FROM t")
	if se, ok := errors.AsType[*statementError](err); !ok || !se.aborted || !s.aborted() {
		t.Fatalf("a CROSS TENANT query in a transaction with --tenant = %v, want an aborted transaction", err)
	}
	if err := s.run(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"Query(public.acme:t1):SELECT * FROM t",
		"ExecuteTx(public.acme:t1):DELETE FROM t",
		"StartJob(public.acme:t1):START JOB DELETE FROM t",
		"Transaction:BEGIN FOR TENANT public.acme t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN READ ONLY FOR TENANT public.acme t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN FOR TENANT public.acme t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN FOR TENANT public.acme t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN FOR TENANT public.acme t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN FOR TENANT public.acme t1", "Transaction:ROLLBACK",
	}
	if !slices.Equal(rec.calls, want) {
		t.Errorf("calls = %v, want %v", rec.calls, want)
	}
}

// With --tenant <id>, which names no type, the session sends the tenant ID
// without a type, and shows the ID alone in the prompt. BEGIN FOR TENANT
// '<id>' of the same ID opens a transaction of it, and BEGIN FOR TENANT with
// a type fails before the session sends anything, as the session cannot
// know that the server finds the same type.
func TestSessionWithATenantIDAloneSendsNoType(t *testing.T) {
	s, rec := startRecordingSession(t)
	s.opts.tenant = &osmiav1.TenantKey{Id: "t1"}
	ctx := t.Context()
	if got := s.prompt(false); got != "osmia(t1)> " {
		t.Errorf("the prompt = %q, want osmia(t1)> ", got)
	}
	for _, sql := range []string{"BEGIN FOR TENANT acme 't1'", "BEGIN FOR TENANT 't2'"} {
		err := s.run(ctx, sql)
		if se, ok := errors.AsType[*statementError](err); !ok || se.aborted || s.inTx() {
			t.Errorf("run %q with --tenant t1 = %v, in a transaction %v, want a statementError and no transaction", sql, err, s.inTx())
		}
	}
	if err := s.run(ctx, "SELECT * FROM t"); err != nil {
		t.Fatal(err)
	}
	for _, begin := range []string{"BEGIN", "BEGIN READ ONLY FOR TENANT 't1'"} {
		if err := s.run(ctx, begin); err != nil {
			t.Fatalf("run %q: %v", begin, err)
		}
		if got := s.prompt(false); got != "osmia(t1)*> " {
			t.Errorf("the prompt after %s = %q, want osmia(t1)*> ", begin, got)
		}
		if err := s.run(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{
		"Query(:t1):SELECT * FROM t",
		"Transaction:BEGIN FOR TENANT t1", "Transaction:ROLLBACK",
		"Transaction:BEGIN READ ONLY FOR TENANT t1", "Transaction:ROLLBACK",
	}
	if !slices.Equal(rec.calls, want) {
		t.Errorf("calls = %v, want %v", rec.calls, want)
	}
}

// --tenant and OSMIA_TENANT take [<type>:]<id>. The first ':' ends the name
// of the tenant type, which has the namespace public when it names none, so
// the tenant ID can hold ':' after a type. A value without ':' is a tenant ID
// with no type. An empty value, a value with an empty type or an empty ID,
// and a value with a type that is not a name of one or two parts fail with
// the exit code 3 before osmia sends anything.
func TestTenantFlagTakesATypeAndAnID(t *testing.T) {
	for v, want := range map[string]*osmiav1.TenantKey{
		"ws:t1":                                {Type: "public.ws", Id: "t1"},
		"billing.ws:a:b":                       {Type: "billing.ws", Id: "a:b"},
		` "b" . "ws" :x`:                       {Type: "b.ws", Id: "x"},
		"ws::":                                 {Type: "public.ws", Id: ":"},
		"org:123":                              {Type: "public.org", Id: "123"},
		"acme":                                 {Id: "acme"},
		"0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091": {Id: "0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091"},
	} {
		got, err := parseTenant(v)
		if err != nil || got.GetType() != want.GetType() || got.GetId() != want.GetId() {
			t.Errorf("parseTenant(%q) = %v, %v; want %v", v, got, err, want)
		}
	}

	// The address has no server: a run that sent a request would fail with
	// the exit code 1.
	for _, v := range []string{"", ":acme", "tk:", ":", "a.b.c:x", "a b:x", "'a':x", "a.:x", ".a:x", "a;:x", "SELECT:x"} {
		for _, viaEnv := range []bool{false, true} {
			args := []string{"sql", "--addr", "127.0.0.1:1", "-c", "SELECT 1"}
			env := func(string) (string, bool) { return "", false }
			if viaEnv {
				env = func(name string) (string, bool) { return v, name == "OSMIA_TENANT" }
			} else {
				args = append(args, "--tenant", v)
			}
			var stdout, stderr strings.Builder
			code := Run(t.Context(), args, IO{Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr, LookupEnv: env})
			if code.Code() != 3 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "--tenant") {
				t.Errorf("--tenant %q (from the environment %t): exit code %d, stdout %q, stderr %q; want 3 and an error", v, viaEnv, code.Code(), stdout.String(), stderr.String())
			}
		}
	}
}

// The rows of RETURNING, or the count, go to the standard output, and the
// RowErrors of a statement with ON ROW ERROR SKIP go to the standard error
// after them, with or without RETURNING, and without returned_row_indices.
// The statement succeeds: an open transaction stays open, and the
// statements after it run.
func TestSessionWritesRowErrorsToTheStandardError(t *testing.T) {
	const (
		insert          = "INSERT INTO t (id) VALUES (1), (1 / 0), (3), (-4) ON ROW ERROR SKIP"
		insertReturning = insert + " RETURNING id"
		emit            = "EMIT INTO ev (k) VALUES (1), (-2), (3), (1 / 0) ON ROW ERROR SKIP"
	)
	rowErrors := map[string]string{
		formatJSON: `{"row_index":1,"reason":"CHECK_VIOLATION","message":"a\nb","metadata":{"constraint":"k_ok","objectName":"public.t"}}` + "\n" +
			`{"row_index":3,"reason":"DIVISION_BY_ZERO","message":"division by zero","metadata":{}}` + "\n",
		formatTable: `row 1: CHECK_VIOLATION: a\nb (constraint=k_ok, objectName=public.t)` + "\n" +
			"row 3: DIVISION_BY_ZERO: division by zero\n",
	}
	type step struct {
		sql    string
		state  txState
		stdout map[string]string
		skips  bool
	}
	script := []step{
		{insert, txNone, map[string]string{formatJSON: `{"matched_count":0,"changed_count":2}` + "\n", formatTable: "changed 2\n"}, true},
		{insertReturning, txNone, map[string]string{formatJSON: `{"id":1}` + "\n" + `{"id":3}` + "\n", formatTable: "id\n--\n1\n3\n(2 rows)\n"}, true},
		{"BEGIN", txDataOpen, map[string]string{formatJSON: "", formatTable: "BEGIN\n"}, false},
		{insertReturning, txDataOpen, map[string]string{formatJSON: `{"id":1}` + "\n" + `{"id":3}` + "\n", formatTable: "id\n--\n1\n3\n(2 rows)\n"}, true},
		{emit, txDataOpen, map[string]string{formatJSON: `{"matched_count":0,"changed_count":2}` + "\n", formatTable: "changed 2\n"}, true},
		{"COMMIT", txNone, map[string]string{formatJSON: "", formatTable: "COMMIT\n"}, false},
		{"BEGIN", txDataOpen, map[string]string{formatJSON: "", formatTable: "BEGIN\n"}, false},
		{insert, txDataOpen, map[string]string{formatJSON: `{"matched_count":0,"changed_count":2}` + "\n", formatTable: "changed 2\n"}, true},
		{"ROLLBACK", txNone, map[string]string{formatJSON: "", formatTable: "ROLLBACK\n"}, false},
		{"DELETE FROM t", txNone, map[string]string{formatJSON: `{"matched_count":0,"changed_count":0}` + "\n", formatTable: "matched 0, changed 0\n"}, false},
		{"TRUNCATE TABLE t", txNone, map[string]string{formatJSON: "{}\n", formatTable: "TRUNCATE TABLE\n"}, false},
		{"CREATE TABLE t2 (id INT64, PRIMARY KEY (id))", txNone, map[string]string{formatJSON: "{}\n", formatTable: "CREATE TABLE\n"}, false},
		{"BEGIN CATALOG", txCatalogBuffered, map[string]string{formatJSON: "", formatTable: "BEGIN\n"}, false},
		{"CREATE TABLE t3 (id INT64, PRIMARY KEY (id))", txCatalogBuffered, map[string]string{formatJSON: "", formatTable: ""}, false},
		{"COMMIT", txNone, map[string]string{formatJSON: "{}\n", formatTable: "CREATE TABLE\nCOMMIT\n"}, false},
		{"UPDATE t SET v = 1 WHERE id = 1", txNone, map[string]string{formatJSON: `{"matched_count":0,"changed_count":0}` + "\n", formatTable: "matched 0, changed 0\n"}, false},
		{"INSERT INTO t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v", txNone, map[string]string{formatJSON: `{"matched_count":0,"changed_count":0}` + "\n", formatTable: "matched 0, changed 0\n"}, false},
		{"SELEC", txNone, map[string]string{formatJSON: "{}\n", formatTable: "OK\n"}, false},
	}
	for _, format := range []string{formatJSON, formatTable} {
		t.Run(format, func(t *testing.T) {
			s, rec := startRecordingSession(t)
			var stdout, stderr strings.Builder
			s.opts.format = format
			s.out = newResultWriter(format, &stdout)
			s.errOut = &stderr
			for _, st := range script {
				stdout.Reset()
				stderr.Reset()
				if err := s.run(t.Context(), st.sql); err != nil {
					t.Fatalf("run %q: %v", st.sql, err)
				}
				if s.tx.state != st.state {
					t.Errorf("after %q, the session is in the state %d, want %d", st.sql, s.tx.state, st.state)
				}
				if got := stdout.String(); got != st.stdout[format] {
					t.Errorf("%q wrote to the standard output\n%s\nwant\n%s", st.sql, got, st.stdout[format])
				}
				want := ""
				if st.skips {
					want = rowErrors[format]
				}
				if got := stderr.String(); got != want {
					t.Errorf("%q wrote to the standard error\n%s\nwant\n%s", st.sql, got, want)
				}
			}
			want := []string{
				"ExecuteTx:" + insert, "ExecuteTx:" + insertReturning,
				"Transaction:BEGIN", "Transaction:" + insertReturning, "Transaction:" + emit, "Transaction:COMMIT",
				"Transaction:BEGIN", "Transaction:" + insert, "Transaction:ROLLBACK",
				"ExecuteTx:DELETE FROM t",
				"ExecuteTx:TRUNCATE TABLE t",
				"ExecuteCatalogTx:CREATE TABLE t2 (id INT64, PRIMARY KEY (id))",
				"ExecuteCatalogTx:CREATE TABLE t3 (id INT64, PRIMARY KEY (id))",
				"ExecuteTx:UPDATE t SET v = 1 WHERE id = 1",
				"ExecuteTx:INSERT INTO t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
				"ExecuteTx:SELEC",
			}
			if !slices.Equal(rec.calls, want) {
				t.Errorf("the calls are %v, want %v", rec.calls, want)
			}

			sqls := make([]string, len(script))
			for i, st := range script {
				sqls[i] = st.sql
			}
			rec.calls = nil
			stdout.Reset()
			stderr.Reset()
			if code := runStatements(t.Context(), s, sqls, IO{Stdout: &stdout, Stderr: &stderr}); code != clidefs.ExitCode0 {
				t.Errorf("the script exited with %v, want 0\nstderr:\n%s", code, stderr.String())
			}
			if !slices.Equal(rec.calls, want) {
				t.Errorf("the script made the calls %v, want %v", rec.calls, want)
			}
			if got, want := stderr.String(), strings.Repeat(rowErrors[format], 5); got != want {
				t.Errorf("the script wrote to the standard error\n%s\nwant\n%s", got, want)
			}
		})
	}
}

// testFenceToken is a fence token in its canonical form.
const testFenceToken = "osmia_fence_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

// With --fence-token and --tenant, Query, ExecuteTx, StartJob, ControlJob,
// and the BeginTx of BEGIN [READ ONLY] carry the fence token with the
// tenant. Without --tenant, the BeginTx of BEGIN [READ ONLY] FOR TENANT
// carries it, and the statements of the transaction go on its stream. A
// statement whose request takes no fence token fails, sends nothing, and
// leaves no transaction: a request with no tenant, Control, Extend,
// ExecuteCatalogTx, START JOB ALTER TABLE, START JOB CROSS TENANT, and a
// CROSS TENANT query.
func TestSessionSendsTheFenceTokenOnlyWithTheRequestsOfOneTenant(t *testing.T) {
	s, rec := startRecordingSession(t)
	ctx := t.Context()
	s.opts.fenceToken = testFenceToken
	tn := &osmiav1.TenantKey{Type: "public.acme", Id: "tenant_1"}
	run := func(sqls ...string) {
		t.Helper()
		for _, sql := range sqls {
			if err := s.run(ctx, sql); err != nil {
				t.Fatalf("run %q: %v", sql, err)
			}
		}
	}
	refused := func(sql string) {
		t.Helper()
		rec.calls = nil
		err := s.run(ctx, sql)
		if _, ok := errors.AsType[*statementError](err); !ok || len(rec.calls) != 0 || s.inTx() {
			inTx := s.inTx()
			_ = s.abandon() // an open stream would hold the server at its close
			t.Fatalf("run %q with --tenant %v = %v, the calls %v, in a transaction %v, want an error, no call, and no transaction", sql, s.opts.tenant, err, rec.calls, inTx)
		}
	}

	s.opts.tenant = tn
	run(
		"SELECT * FROM t",
		"EXPLAIN SELECT * FROM t",
		"DELETE FROM t",
		"FENCE TENANT",
		"UNFENCE TENANT FORCE",
		"SET AUTO_INCREMENT ON t (id) = 10",
		"NOT A STATEMENT",
		"START JOB DELETE FROM t",
		"PAUSE JOB 'j'",
		"BEGIN", "INSERT INTO t (id) VALUES (1)", "COMMIT",
		"BEGIN READ ONLY", "SELECT * FROM t", "ROLLBACK",
		"BEGIN FOR TENANT acme 'tenant_1'", "ROLLBACK",
	)
	fenced := "(public.acme:tenant_1)[" + testFenceToken + "]"
	begin := "Transaction:BEGIN FOR TENANT public.acme tenant_1 [" + testFenceToken + "]"
	want := []string{
		"Query" + fenced + ":SELECT * FROM t",
		"Query" + fenced + ":EXPLAIN SELECT * FROM t",
		"ExecuteTx" + fenced + ":DELETE FROM t",
		"ExecuteTx" + fenced + ":FENCE TENANT",
		"ExecuteTx" + fenced + ":UNFENCE TENANT FORCE",
		"ExecuteTx" + fenced + ":SET AUTO_INCREMENT ON t (id) = 10",
		"ExecuteTx" + fenced + ":NOT A STATEMENT",
		"StartJob" + fenced + ":START JOB DELETE FROM t",
		"ControlJob" + fenced + ":PAUSE JOB 'j'",
		begin, "Transaction:INSERT INTO t (id) VALUES (1)", "Transaction:COMMIT",
		"Transaction:BEGIN READ ONLY FOR TENANT public.acme tenant_1 [" + testFenceToken + "]", "Transaction:SELECT * FROM t", "Transaction:ROLLBACK",
		begin, "Transaction:ROLLBACK",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls with --tenant = %v, want %v", rec.calls, want)
	}
	unfencedEverywhere := []string{
		"CROSS TENANT SELECT * FROM t",
		"PAUSE CONSUMER c",
		"EXTEND ON w DELIVERY 'r'",
		"CREATE TABLE u (id INT64, PRIMARY KEY (id))",
		"GRANT SELECT ON TABLE t TO reader",
		"BEGIN CATALOG",
		"START JOB ALTER TABLE t ADD INDEX (status)",
		"START JOB CROSS TENANT DELETE FROM t",
	}
	for _, sql := range unfencedEverywhere {
		refused(sql)
	}

	s.opts.tenant = nil
	rec.calls = nil
	run(
		"BEGIN FOR TENANT acme 'tenant_1'", "DELETE FROM t", "COMMIT",
		"BEGIN READ ONLY FOR TENANT acme 'tenant_1'", "SELECT * FROM t", "COMMIT",
	)
	want = []string{
		begin, "Transaction:DELETE FROM t", "Transaction:COMMIT",
		"Transaction:BEGIN READ ONLY FOR TENANT public.acme tenant_1 [" + testFenceToken + "]", "Transaction:SELECT * FROM t", "Transaction:COMMIT",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls without --tenant = %v, want %v", rec.calls, want)
	}
	for _, sql := range append(unfencedEverywhere,
		"BEGIN",
		"BEGIN READ ONLY",
		"SELECT * FROM t",
		"DELETE FROM t",
		"FENCE TENANT",
		"NOT A STATEMENT",
		"START JOB DELETE FROM t",
		"PAUSE JOB 'j'",
	) {
		refused(sql)
	}

	s.opts.fenceToken = ""
	rec.calls = nil
	run("SELECT * FROM t", "BEGIN FOR TENANT acme 'tenant_1'", "ROLLBACK")
	want = []string{"Query:SELECT * FROM t", "Transaction:BEGIN FOR TENANT public.acme tenant_1", "Transaction:ROLLBACK"}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls without --fence-token = %v, want %v", rec.calls, want)
	}
}

// A statement of operational control whose kind has a count prints the
// count of the response of Control, DROP OUTBOX alone: "count N" in a
// table, and {"count":N} in JSON. PAUSE OUTBOX and RESUME OUTBOX print the
// kind of the statement, whatever the count.
func TestSessionPrintsTheCountOfDropOutbox(t *testing.T) {
	s, rec := startRecordingSession(t)
	rec.controlCount = 3
	ctx := t.Context()
	for _, c := range []struct {
		format, sql, want string
	}{
		{formatTable, "PAUSE OUTBOX", "PAUSE OUTBOX\n"},
		{formatTable, "RESUME OUTBOX", "RESUME OUTBOX\n"},
		{formatTable, "DROP OUTBOX TO GLOBAL", "count 3\n"},
		{formatJSON, "DROP OUTBOX FROM TENANT shop.shop_id 'a' ON shop.card_refresh", "{\"count\":3}\n"},
		{formatJSON, "PAUSE OUTBOX", ""},
	} {
		var out bytes.Buffer
		s.out = newResultWriter(c.format, &out)
		if err := s.run(ctx, c.sql); err != nil {
			t.Fatalf("run %q: %v", c.sql, err)
		}
		if got := out.String(); got != c.want {
			t.Errorf("%q with --format %s writes %q, want %q", c.sql, c.format, got, c.want)
		}
	}
	if want := []string{"Control:PAUSE OUTBOX", "Control:RESUME OUTBOX", "Control:DROP OUTBOX TO GLOBAL", "Control:DROP OUTBOX FROM TENANT shop.shop_id 'a' ON shop.card_refresh", "Control:PAUSE OUTBOX"}; !slices.Equal(rec.calls, want) {
		t.Errorf("calls = %v, want %v", rec.calls, want)
	}
}

// failingDB is a server that fails every statement with failure. The
// sqlOffset of the error is the byte offset of the word FAIL in the
// statement. The errors of ExecuteTx and ExecuteCatalogTx have the
// stepIndex 0, as the statement of a step. The error of a statement on a
// Transaction stream has no stepIndex, as the server sends it.
type failingDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler

	mu    sync.Mutex
	calls []string
}

// failure returns the error of the statement sql. step says whether the
// statement was a step.
func (d *failingDB) failure(rpc, sql string, step bool) error {
	d.mu.Lock()
	d.calls = append(d.calls, rpc)
	d.mu.Unlock()
	md := map[string]string{
		reasons.MetadataSqlOffset.Name(): strconv.Itoa(strings.Index(sql, "FAIL")),
		"objectName":                     "public.t",
		"constraint":                     "a\nb",
	}
	if step {
		md[reasons.MetadataStepIndex.Name()] = "0"
	}
	ce := connect.NewError(connect.CodeInvalidArgument, "the statement fails")
	if det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.CheckViolation.Reason(), Metadata: md}); err == nil {
		ce = ce.WithDetail(det)
	}
	return ce
}

func (d *failingDB) Query(_ context.Context, req *osmiav1.QueryRequest, _ osmiav1connect.DatabaseServiceQueryServerStream) error {
	return d.failure("Query", req.GetSql(), false)
}

func (d *failingDB) ExecuteTx(_ context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	return nil, d.failure("ExecuteTx", req.GetSteps()[0].GetSql(), true)
}

func (d *failingDB) ExecuteCatalogTx(_ context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	return nil, d.failure("ExecuteCatalogTx", req.GetStatements()[0].GetSql(), true)
}

func (d *failingDB) StartJob(_ context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	return nil, d.failure("StartJob", req.GetSql(), false)
}

func (d *failingDB) ControlJob(_ context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	return nil, d.failure("ControlJob", req.GetSql(), false)
}

func (d *failingDB) Control(_ context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	return nil, d.failure("Control", req.GetSql(), false)
}

func (d *failingDB) Transaction(_ context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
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
			if err := stream.Send(&osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}); err != nil {
				return err
			}
		case *osmiav1.TransactionRequest_Execute:
			return d.failure("Transaction", a.Execute.GetSql(), false)
		case *osmiav1.TransactionRequest_Commit, *osmiav1.TransactionRequest_Rollback:
			return nil
		}
	}
}

// The error of a statement that the server fails shows the line and the
// column of its sqlOffset, in bytes from 1, with or without a stepIndex,
// and the other metadata in the order of the keys, each on one line. It does
// not show the statement, whose literals stay out of the error, and it does
// not repeat the number of the statement.
func TestSessionShowsThePlaceAndTheMetadataOfAnError(t *testing.T) {
	for _, tc := range []struct {
		rpc    string
		script []string
		column int
	}{
		{"Query", []string{"SELECT\n 'é', FAIL FROM t"}, 8},
		{"ExecuteTx", []string{"UPDATE t\n SET v = 'é' WHERE FAIL"}, 21},
		{"ExecuteCatalogTx", []string{"CREATE TABLE t (id INT64,\n v STRING DEFAULT 'é', FAIL INT64, PRIMARY KEY (id))"}, 25},
		{"StartJob", []string{"START JOB DELETE FROM t\n WHERE v = 'é' AND FAIL"}, 21},
		{"ControlJob", []string{"PAUSE JOB\n 'é-FAIL'"}, 6},
		{"Control", []string{"KILL QUERY\n 'é-FAIL'"}, 6},
		{"Transaction", []string{"BEGIN", "SELECT\n 'é', FAIL FROM t"}, 8},
	} {
		t.Run(tc.rpc, func(t *testing.T) {
			db := &failingDB{}
			s := startSession(t, db)
			var stderr bytes.Buffer
			code := runStatements(t.Context(), s, tc.script, IO{Stdout: io.Discard, Stderr: &stderr})
			if s.inTx() {
				if err := s.abandon(); err != nil {
					t.Errorf("roll back the transaction: %v", err)
				}
				t.Fatalf("the script %q left a transaction open", tc.script)
			}
			line, _, _ := strings.Cut(stderr.String(), "\n")
			wantLine := fmt.Sprintf(`osmia sql: statement %d: line 2, column %d: CHECK_VIOLATION (invalid_argument): the statement fails (constraint=a\nb, objectName=public.t)`, len(tc.script), tc.column)
			if code != clidefs.ExitCode1 || line != wantLine {
				t.Fatalf("exit code %d, the error %q, want 1 and %q", code.Code(), line, wantLine)
			}
			if strings.Contains(stderr.String(), "é") {
				t.Fatalf("the error %q shows the statement", stderr.String())
			}
			if got := db.calls[len(db.calls)-1]; got != tc.rpc {
				t.Fatalf("the statement went to %s, want %s", got, tc.rpc)
			}
		})
	}
}

// An error keeps a stepIndex or a sqlOffset that does not place it in the
// statements that the call sent, as metadata. An error that neither places
// does not name a statement, even the only one. An error of a call without
// statements shows all its metadata, and an error without an ErrorInfo
// shows its code and its message.
func TestRPCErrorKeepsTheMetadataThatPlacesNoStatement(t *testing.T) {
	withInfo := func(md map[string]string) error {
		ce := connect.NewError(connect.CodeAborted, "the call fails")
		det, err := connectproto.NewErrorDetail(&errdetails.ErrorInfo{Reason: reasons.TxConflict.Reason(), Metadata: md})
		if err != nil {
			t.Fatal(err)
		}
		return ce.WithDetail(det)
	}
	for _, tc := range []struct {
		word string
		err  error
		sqls []string
		want string
	}{
		{"", withInfo(map[string]string{"stepIndex": "1", "sqlOffset": "0"}), []string{"SELECT 1"}, "TX_CONFLICT (aborted): the call fails (sqlOffset=0, stepIndex=1)"},
		{"", withInfo(map[string]string{"stepIndex": "x", "sqlOffset": "0"}), []string{"SELECT 1"}, "TX_CONFLICT (aborted): the call fails (sqlOffset=0, stepIndex=x)"},
		{"", withInfo(map[string]string{"sqlOffset": "9"}), []string{"SELECT 1"}, "TX_CONFLICT (aborted): the call fails (sqlOffset=9)"},
		{"", withInfo(map[string]string{"sqlOffset": "-1", "stepIndex": "0"}), []string{"SELECT 1"}, "TX_CONFLICT (aborted): the call fails (sqlOffset=-1)"},
		{"", withInfo(map[string]string{"sqlOffset": "8"}), []string{"SELECT 1"}, "line 1, column 9: TX_CONFLICT (aborted): the call fails"},
		{"", withInfo(map[string]string{"sqlOffset": "1"}), []string{"SELECT 1", "SELECT 2"}, "TX_CONFLICT (aborted): the call fails (sqlOffset=1)"},
		{"COMMIT", withInfo(map[string]string{"stepIndex": "1", "sqlOffset": "7", "objectName": "public.t"}), []string{"SELECT 1", "SELECT\n 2"}, "COMMIT: statement 2 (SELECT 2) at line 2, column 1: TX_CONFLICT (aborted): the call fails (objectName=public.t)"},
		{"COMMIT", withInfo(map[string]string{"stepIndex": "0"}), []string{"SELECT 1"}, "COMMIT: statement 1 (SELECT 1): TX_CONFLICT (aborted): the call fails"},
		{"COMMIT", withInfo(map[string]string{"sqlOffset": "7"}), []string{"SELECT 1"}, "COMMIT: statement 1 (SELECT 1) at line 1, column 8: TX_CONFLICT (aborted): the call fails"},
		{"COMMIT", withInfo(map[string]string{"sqlOffset": "99"}), []string{"SELECT 1"}, "COMMIT: TX_CONFLICT (aborted): the call fails (sqlOffset=99)"},
		{"COMMIT", withInfo(map[string]string{"objectName": "public.t"}), []string{"SELECT 1"}, "COMMIT: TX_CONFLICT (aborted): the call fails (objectName=public.t)"},
		{"COMMIT", connect.NewError(connect.CodeUnavailable, "down"), []string{"CREATE TABLE t (id INT64, v STRING DEFAULT 'secret', PRIMARY KEY (id))"}, "COMMIT: unavailable: down"},
		{"BEGIN", withInfo(map[string]string{"stepIndex": "0", "sqlOffset": "0"}), nil, "BEGIN: TX_CONFLICT (aborted): the call fails (sqlOffset=0, stepIndex=0)"},
		{"", connect.NewError(connect.CodeUnavailable, "down"), []string{"SELECT 1"}, "unavailable: down"},
		{"ROLLBACK", errors.New("closed"), nil, "ROLLBACK: closed"},
	} {
		if got := rpcError(tc.word, tc.err, tc.sqls...).Error(); got != tc.want {
			t.Errorf("rpcError(%q, %v, %q) = %q, want %q", tc.word, tc.err, tc.sqls, got, tc.want)
		}
	}
}

// Valid --tag and OSMIA_TAG attach the tag to tagged RPCs, empty values omit
// it, invalid values exit 3 without echoing raw bytes or contacting the
// server, and local/binary commands continue refusing --tag and OSMIA_TAG.
func TestCommandsValidateAndSendTheTag(t *testing.T) {
	rec := &recordingDB{}
	addr := startServer(t, rec)
	const secret = "SECRET_BAD_TAG"
	for _, cmd := range [][]string{{"sql", "-c", "SELECT 1"}, {"dlq", "redrive", "w", "--yes"}, {"dlq", "delete", "w", "--yes"}} {
		for _, tc := range []struct {
			args []string
			env  map[string]string
		}{
			{args: []string{"--tag", secret}},
			{args: []string{"--tag", "a..b"}},
			{args: []string{"--tag", ".a"}},
			{args: []string{"--tag", "a."}},
			{args: []string{"--tag", strings.Repeat("a", 256)}},
			{args: []string{"--tag", strings.TrimSuffix(strings.Repeat("a.", 17), ".")}},
			{env: map[string]string{"OSMIA_TAG": secret}},
			{env: map[string]string{"OSMIA_TAG": "a/" + secret}},
		} {
			var stdout, stderr bytes.Buffer
			args := append(append(slices.Clone(cmd), "--addr", addr), tc.args...)
			code := Run(t.Context(), args, IO{
				Stdin:  strings.NewReader(""),
				Stdout: &stdout,
				Stderr: &stderr,
				LookupEnv: func(k string) (string, bool) {
					v, ok := tc.env[k]
					return v, ok
				},
			})
			if code != clidefs.ExitCode3 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "tag") || strings.Contains(stderr.String(), secret) {
				t.Errorf("%q with %v: exit=%d stdout=%q stderr=%q, want exit 3 without secret", args, tc.env, code.Code(), stdout.String(), stderr.String())
			}
		}
	}
	if len(rec.calls) != 0 {
		t.Fatalf("an invalid tag sent %v", rec.calls)
	}

	// Valid --tag overrides OSMIA_TAG and propagates to all 5 tagged RPCs.
	var stdout, stderr bytes.Buffer
	script := strings.Join([]string{
		"SELECT 1",
		"INSERT INTO t (id) VALUES (1)",
		"CREATE TABLE u (id INT64, PRIMARY KEY (id))",
		"START JOB DELETE FROM t",
		"BEGIN;SELECT 1;ROLLBACK",
	}, ";")
	code := Run(t.Context(), []string{"sql", "--addr", addr, "--tag", "cli.override", "-c", script}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(k string) (string, bool) { return "env.tag", k == "OSMIA_TAG" },
	})
	if code != clidefs.ExitCode0 {
		t.Fatalf("sql with valid --tag exited %d: %s", code.Code(), stderr.String())
	}
	want := []string{
		"Query{cli.override}:SELECT 1",
		"ExecuteTx{cli.override}:INSERT INTO t (id) VALUES (1)",
		"ExecuteCatalogTx{cli.override}:CREATE TABLE u (id INT64, PRIMARY KEY (id))",
		"StartJob{cli.override}:START JOB DELETE FROM t",
		"Transaction:BEGIN {cli.override}",
		"Transaction:SELECT 1",
		"Transaction:ROLLBACK",
	}
	if !slices.Equal(rec.calls, want) {
		t.Fatalf("calls = %q, want %q", rec.calls, want)
	}

	// OSMIA_TAG alone works, and empty --tag="" omits the tag.
	rec.calls = nil
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"sql", "--addr", addr, "-c", "SELECT 1"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(k string) (string, bool) { return "env.only", k == "OSMIA_TAG" },
	})
	if code != clidefs.ExitCode0 || !slices.Equal(rec.calls, []string{"Query{env.only}:SELECT 1"}) {
		t.Fatalf("sql with OSMIA_TAG = (code=%d calls=%q stderr=%q)", code.Code(), rec.calls, stderr.String())
	}
	rec.calls = nil
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"sql", "--addr", addr, "--tag=", "-c", "SELECT 1"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(k string) (string, bool) { return "env.only", k == "OSMIA_TAG" },
	})
	if code != clidefs.ExitCode0 || !slices.Equal(rec.calls, []string{"Query:SELECT 1"}) {
		t.Fatalf("sql with empty --tag = (code=%d calls=%q stderr=%q)", code.Code(), rec.calls, stderr.String())
	}

	// Local and binary commands reject --tag when passed with otherwise-valid
	// arguments, while OSMIA_TAG is ignored by auth keygen (it reads only
	// OSMIA_FORMAT).
	for _, cmd := range [][]string{
		{"auth", "keygen"},
		{"create-admin-token", "--data-dir", "out"},
		{"restore", "--from", "backup", "--data-dir", "out"},
		{"clone", "--from", "127.0.0.1:7600", "--data-dir", "out"},
	} {
		stdout.Reset()
		stderr.Reset()
		args := append(slices.Clone(cmd), "--tag", "ops")
		code = Run(t.Context(), args, IO{Stdin: strings.NewReader(""), Stdout: &stdout, Stderr: &stderr, LookupEnv: func(string) (string, bool) { return "", false }})
		if code != clidefs.ExitCode3 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "--tag") {
			t.Errorf("%q = (exit=%d stdout=%q stderr=%q), want exit 3 with empty stdout and --tag in stderr", args, code.Code(), stdout.String(), stderr.String())
		}
	}
	stdout.Reset()
	stderr.Reset()
	code = Run(t.Context(), []string{"auth", "keygen"}, IO{
		Stdin:     strings.NewReader(""),
		Stdout:    &stdout,
		Stderr:    &stderr,
		LookupEnv: func(k string) (string, bool) { return "ops", k == "OSMIA_TAG" },
	})
	if code != clidefs.ExitCode0 || stderr.Len() != 0 {
		t.Errorf("OSMIA_TAG=ops osmia auth keygen = (exit=%d stderr=%q), want exit 0 with empty stderr", code.Code(), stderr.String())
	}
}

func TestSessionPageTokenOptValDistinguishesEmptyFromAbsent(t *testing.T) {
	s := session{pageSize: 10}
	if size, tok, paginate := s.pageFor("SELECT 1"); size != 10 || tok != "" || paginate {
		t.Fatalf("absent token on SELECT 1 = (%d, %q, %t), want (10, \"\", false)", size, tok, paginate)
	}
	s.pageToken = opt.Some("")
	if size, tok, paginate := s.pageFor("SELECT 1"); size != 10 || tok != "" || !paginate {
		t.Fatalf("empty present token on SELECT 1 = (%d, %q, %t), want (10, \"\", true)", size, tok, paginate)
	}
	if s.pageToken.IsSome() {
		t.Fatal("empty present token was not cleared after pageFor")
	}
	s.pageToken = opt.Some("tok-1")
	if size, tok, paginate := s.pageFor("SELECT 1"); size != 10 || tok != "tok-1" || !paginate {
		t.Fatalf("present token on SELECT 1 = (%d, %q, %t), want (10, \"tok-1\", true)", size, tok, paginate)
	}
	if s.pageToken.IsSome() {
		t.Fatal("present token was not cleared after pageFor")
	}
	if size, tok, paginate := s.pageFor("SELECT 1"); size != 10 || tok != "" || paginate {
		t.Fatalf("second call after consume = (%d, %q, %t), want (10, \"\", false)", size, tok, paginate)
	}
}
