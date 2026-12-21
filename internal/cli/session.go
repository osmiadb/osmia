package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// newDatabaseClient returns a client of the server at addr. It speaks gRPC
// over HTTP/2 without TLS, and closes its idle connections when close runs.
func newDatabaseClient(addr string) (db osmiav1connect.DatabaseServiceClient, closeIdle func()) {
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{Protocols: &protocols}
	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: tr}, "http://"+addr, connecthttp.WithGRPC()))
	return osmiav1connect.NewDatabaseServiceClient(cc), tr.CloseIdleConnections
}

// pagerAction is the navigation choice of the interactive pager.
type pagerAction uint8

const (
	pagerQuit pagerAction = iota
	pagerNext
	pagerPrev
)

// pagerFunc prompts the user between pages in interactive mode and returns
// the next navigation action. It is nil in non-interactive mode.
type pagerFunc func(hasNext, hasPrev bool) (pagerAction, error)

// session runs the statements of one run of osmia sql. Outside a
// transaction, it sends each statement with the RPC of its class: a query
// with Query, DDL and authentication with ExecuteCatalogTx, START JOB with
// StartJob, job control with ControlJob, operational control with Control,
// EXTEND ON with Extend, and every other statement with ExecuteTx, each as
// its own transaction. A transaction does not take EXTEND ON.
//
// BEGIN [READ ONLY] [FOR TENANT <type> '<id>'] opens a Transaction stream at
// once, and the statements up to COMMIT or ROLLBACK go through it. Its
// tenant is the one of FOR TENANT, or of --tenant, or none: then the
// transaction runs on the Global Shard. BEGIN CATALOG opens a transaction
// on the client: the client checks each statement when it arrives, holds
// it, and COMMIT sends them all in one ExecuteCatalogTx.
//
// With --tenant, the session runs only that tenant. It refuses a CROSS
// TENANT query, operational control, DDL and authentication, BEGIN CATALOG,
// and BEGIN FOR TENANT with another tenant, and sends nothing for them.
//
// With --fence-token, the session sends the fence token with each request of
// one tenant: Query, ExecuteTx, StartJob, and ControlJob with --tenant, and
// the BeginTx of a transaction with a tenant. It refuses, and sends nothing
// for, a statement that goes in a request that takes no fence token: a
// request with no tenant, Control, Extend, and ExecuteCatalogTx. So a fence
// token never goes with a request to which it does not apply.
//
// A statement that fails in a transaction aborts it: the client closes the
// Transaction stream at once, which releases the snapshot, or drops the
// statements that it holds. The session then rejects each statement, and
// sends nothing, until ROLLBACK or COMMIT ends the aborted transaction. So
// the statements after a failed one never run on their own outside the
// transaction.
//
// When pageSize is greater than 0, SELECT and EXPLAIN SELECT statements
// paginate across separate Query RPCs outside a transaction or repeated
// SqlStep messages on the open Transaction stream inside BEGIN. A statement
// whose shape takes no pagination with any ORDER BY runs without it.
//
// The session sends with each statement the named parameters that it names,
// in the params of the request: Query, the SqlStep of ExecuteTx and of the
// Transaction stream, StartJob, ControlJob, and Control. ExecuteCatalogTx
// and Extend take no parameter.
//
// The session writes the results to out, and the errors of the input rows
// that ON ROW ERROR SKIP skipped to errOut. Such errors do not fail the
// statement, so they leave an open transaction open.
type session struct {
	db        osmiav1connect.DatabaseServiceClient
	opts      remoteOptions
	pageSize  uint32
	pageToken opt.Val[string]
	pager     pagerFunc
	params    params
	out       resultWriter
	errOut    io.Writer
	tx        transaction
}

// txState is the state of the transaction of a session.
type txState uint8

const (
	// txNone is no transaction: each statement is its own transaction.
	txNone txState = iota
	// txDataOpen is a transaction of BEGIN [FOR TENANT] on a Transaction
	// stream.
	txDataOpen
	// txReadOnlyOpen is a transaction of BEGIN READ ONLY [FOR TENANT] on a
	// Transaction stream.
	txReadOnlyOpen
	// txCatalogBuffered is a transaction of BEGIN CATALOG, whose statements
	// the client holds for one ExecuteCatalogTx at COMMIT.
	txCatalogBuffered
	// txAborted is a transaction in which a statement failed. The client
	// holds no stream and no statement for it.
	txAborted
)

// transaction is the transaction of a session. stream and tenant are set in
// txDataOpen and txReadOnlyOpen, and catalog holds the statements of
// txCatalogBuffered. tenant is nil for a transaction on the Global Shard,
// and an aborted transaction keeps it.
type catalogStep struct {
	sql  string
	stmt syntax.Statement
}

type transaction struct {
	state   txState
	stream  *osmiav1connect.DatabaseServiceTransactionClientStream
	tenant  *osmiav1.TenantKey
	catalog []catalogStep
}

// pageResult holds the metadata of one fetched page.
type pageResult struct {
	cols       []*osmiav1.Column
	rows       int
	wroteCount bool
	nextToken  string
	prevToken  string
}

// statementError is the failure of a statement. aborted says that the
// failure ended an open transaction.
type statementError struct {
	err     error
	aborted bool
}

func (e *statementError) Error() string { return e.err.Error() }
func (e *statementError) Unwrap() error { return e.err }

// inTx says whether a transaction is open, aborted or not.
func (s *session) inTx() bool { return s.tx.state != txNone }

// aborted says whether the transaction of the session is aborted.
func (s *session) aborted() bool { return s.tx.state == txAborted }

// fail returns err, the failure of a statement. In an open transaction, it
// aborts the transaction first.
func (s *session) fail(err error) error {
	if s.tx.state == txNone || s.tx.state == txAborted {
		return &statementError{err: err}
	}
	if cerr := s.abort(); cerr != nil {
		err = errors.Join(err, fmt.Errorf("the close of the transaction failed: %w", rpcError("", cerr)))
	}
	return &statementError{err: err, aborted: true}
}

// abort ends the open transaction, and leaves the session in txAborted. It
// rolls back the Transaction stream, which releases the snapshot at once,
// or drops the held statements.
func (s *session) abort() error {
	tenant := s.tx.tenant
	err := s.abandon()
	s.tx = transaction{state: txAborted, tenant: tenant}
	return err
}

// tenant returns the tenant of the statements of the session: the tenant of
// its transaction, or of --tenant outside one, or nil for none.
func (s *session) tenant() *osmiav1.TenantKey {
	if s.inTx() {
		return s.tx.tenant
	}
	return s.opts.tenant
}

// crossTenant says whether stmt is a CROSS TENANT query, or EXPLAIN of one.
func crossTenant(stmt syntax.Statement) bool {
	if ex, ok := stmt.(*syntax.Explain); ok {
		stmt = ex.Statement
	}
	q, ok := stmt.(*syntax.Query)
	return ok && q.CrossTenant
}

// pagedQuery returns the query of sql when sql is a SELECT or EXPLAIN
// <SELECT> statement, which are the statements to which --page-size
// applies, and nil otherwise.
func pagedQuery(sql string) *syntax.Query {
	parsed, err := syntax.Parse(sql)
	if err != nil {
		return nil
	}
	stmt := parsed.Statement
	if ex, ok := stmt.(*syntax.Explain); ok {
		stmt = ex.Statement
	}
	q, _ := stmt.(*syntax.Query)
	return q
}

// takePageToken returns and clears the pending --page-token value.
func (s *session) takePageToken() (string, bool) {
	tok, ok := s.pageToken.Get()
	if ok {
		s.pageToken = opt.None[string]()
	}
	return tok, ok
}

// pageFor returns the page_size and initial page_token to use for sql, and
// whether pagination is active for this statement. Without --page-token, a
// query whose shape takes no pagination with any ORDER BY runs without it.
func (s *session) pageFor(sql string) (uint32, string, bool) {
	if s.pageSize == 0 {
		return 0, "", false
	}
	if q := pagedQuery(sql); q != nil {
		if tok, ok := s.takePageToken(); ok {
			return s.pageSize, tok, true
		}
		return s.pageSize, "", bind.CheckPageShape(q) == nil
	}
	if tok, ok := s.takePageToken(); ok {
		return s.pageSize, tok, true
	}
	return 0, "", false
}

// run runs one statement.
func (s *session) run(ctx context.Context, sql string) error {
	tc, ok, perr := syntax.ParseTxControl(sql)
	if s.aborted() {
		return s.runAborted(tc, ok && perr == nil)
	}
	switch {
	case ok && perr != nil:
		return s.fail(fmt.Errorf("%s: %w", strings.ToUpper(strings.Fields(sql)[0]), perr))
	case ok && s.pageToken.IsSome():
		s.pageToken = opt.None[string]()
		return s.fail(errors.New("--page-token can be used only with SELECT or EXPLAIN SELECT"))
	case ok && tc.Kind == statements.Begin:
		if s.inTx() {
			return s.fail(errors.New("BEGIN: INVALID_REQUEST: a transaction is already open, and a transaction has no nested BEGIN; end it with COMMIT or ROLLBACK first"))
		}
		return s.begin(ctx, tc)
	case ok && tc.Kind == statements.Commit:
		return s.commit(ctx)
	case ok:
		return s.rollback()
	case s.tx.state == txCatalogBuffered:
		return s.hold(sql)
	}
	parsed, err := syntax.Parse(sql)
	if err == nil && s.opts.tenant != nil && crossTenant(parsed.Statement) {
		return s.fail(errors.New("a CROSS TENANT query reads every tenant; run it without --tenant"))
	}
	var x *syntax.ExtendOn
	extend := false
	if err == nil {
		x, extend = parsed.Statement.(*syntax.ExtendOn)
	}
	if s.inTx() {
		if extend {
			return s.fail(errors.New("EXTEND ON: INVALID_REQUEST: a transaction does not take EXTEND ON, which extends one lease with the RPC Extend; run it outside the transaction"))
		}
		return s.runInTx(ctx, sql, parsed)
	}
	var stmt syntax.Statement
	if err == nil {
		stmt = parsed.Statement
	}
	if ferr := s.checkFenced(stmt); ferr != nil {
		return &statementError{err: ferr}
	}
	if extend {
		return s.extend(ctx, x)
	}
	if err != nil {
		pageSize, pageToken, _ := s.pageFor(sql)
		return s.execute(ctx, sql, nil, pageSize, pageToken)
	}
	switch c := parsed.Statement.Kind().Class(); {
	case c.Sends(statements.RpcQuery):
		if pageSize, pageToken, paginate := s.pageFor(sql); paginate {
			return s.runPaged(ctx, pageToken, func(tok string, writeEmpty bool) (pageResult, error) {
				return s.fetchQueryPage(ctx, sql, pageSize, tok, writeEmpty)
			})
		}
		_, err := s.fetchQueryPage(ctx, sql, 0, "", true)
		return err
	case c.Sends(statements.RpcExecuteCatalogTx):
		if s.opts.tenant != nil {
			return &statementError{err: errors.New("a DDL or authentication statement has no tenant ID; run it without --tenant")}
		}
		return s.commitCatalog(ctx, "", []catalogStep{{sql: sql, stmt: parsed.Statement}})
	case c.Sends(statements.RpcStartJob):
		resp, err := s.db.StartJob(ctx, &osmiav1.StartJobRequest{Sql: sql, Params: s.paramsOf(sql), Tenant: s.opts.tenant, FenceToken: s.opts.fenceToken})
		if err != nil {
			return &statementError{err: rpcError("", err, sql)}
		}
		return s.out.done("START JOB " + resp.GetJobId())
	case c.Sends(statements.RpcControlJob):
		if _, err := s.db.ControlJob(ctx, &osmiav1.ControlJobRequest{Sql: sql, Params: s.paramsOf(sql), Tenant: s.opts.tenant, FenceToken: s.opts.fenceToken}); err != nil {
			return &statementError{err: rpcError("", err, sql)}
		}
		return s.out.done(parsed.Statement.Kind().Name())
	case c.Sends(statements.RpcControl):
		if s.opts.tenant != nil {
			return &statementError{err: errors.New("an operational control statement acts on the whole instance; run it without --tenant")}
		}
		if s.pageToken.IsSome() {
			s.pageToken = opt.None[string]()
			return s.fail(errors.New("--page-token can be used only with SELECT or EXPLAIN SELECT"))
		}
		res, err := s.db.Control(ctx, &osmiav1.ControlRequest{Sql: sql, Params: s.paramsOf(sql)})
		if err != nil {
			return &statementError{err: rpcError("", err, sql)}
		}
		if kind := parsed.Statement.Kind(); !kind.HasControlCount() {
			return s.out.done(kind.Name())
		}
		return s.out.controlCount(res.GetCount())
	}
	pageSize, pageToken, _ := s.pageFor(sql)
	return s.execute(ctx, sql, stmt, pageSize, pageToken)
}

// checkFenced returns the error of the statement stmt, outside a
// transaction, when --fence-token is given and the request of stmt takes no
// fence token. stmt is nil for a statement that does not parse, which goes
// in an ExecuteTx with the tenant of --tenant.
func (s *session) checkFenced(stmt syntax.Statement) error {
	if s.opts.fenceToken == "" {
		return nil
	}
	if stmt != nil {
		if why := unfenced(stmt); why != "" {
			return fmt.Errorf("%s, and --fence-token goes only with the requests of one tenant; run it without --fence-token", why)
		}
	}
	if s.opts.tenant == nil {
		return errors.New("a statement outside a transaction without --tenant goes in a request with no tenant, and --fence-token goes only with the requests of one tenant; give --tenant, or run it in BEGIN FOR TENANT")
	}
	return nil
}

// unfenced returns why the request of stmt takes no fence token, whatever
// the tenant of the session, or "" when it takes one with a tenant.
func unfenced(stmt syntax.Statement) string {
	if crossTenant(stmt) {
		return "a CROSS TENANT query reads every tenant"
	}
	switch st := stmt.(type) {
	case *syntax.ExtendOn:
		return "EXTEND ON goes in Extend, which takes no fence token"
	case *syntax.StartJob:
		if st.CrossTenant {
			return "START JOB CROSS TENANT runs on every tenant"
		}
		if st.Statement.Kind() == statements.AlterTable {
			return "START JOB ALTER TABLE changes the definition of a table, which has no tenant"
		}
	}
	switch c := stmt.Kind().Class(); {
	case c.Sends(statements.RpcExecuteCatalogTx):
		return "a DDL or authentication statement goes in ExecuteCatalogTx, which takes no fence token"
	case c.Sends(statements.RpcControl):
		return "an operational control statement goes in Control, which takes no fence token"
	}
	return ""
}

// extend sends EXTEND ON x with Extend, with the tenant of --tenant. It takes
// no page token.
func (s *session) extend(ctx context.Context, x *syntax.ExtendOn) error {
	if s.pageToken.IsSome() {
		s.pageToken = opt.None[string]()
		return s.fail(errors.New("--page-token can be used only with SELECT or EXPLAIN SELECT"))
	}
	target := x.Target.Name.Name
	if x.Target.Schema != nil {
		target = x.Target.Schema.Name + "." + target
	}
	req := &osmiav1.ExtendRequest{Tenant: s.opts.tenant, Receipt: x.Receipt}
	if x.Scheduled {
		req.Target = &osmiav1.ExtendRequest_Scheduled{Scheduled: target}
	} else {
		req.Target = &osmiav1.ExtendRequest_Delivery{Delivery: target}
	}
	if _, err := s.db.Extend(ctx, req); err != nil {
		return &statementError{err: rpcError("", err)}
	}
	return s.out.done("EXTEND")
}

// runAborted runs the statement tc, of which ok says whether it is BEGIN,
// COMMIT, or ROLLBACK, in an aborted transaction. ROLLBACK ends the
// transaction, and COMMIT ends it with an error, as the abort rolled it
// back. The session rejects any other statement, and sends nothing.
func (s *session) runAborted(tc syntax.TxControl, ok bool) error {
	switch {
	case ok && tc.Kind == statements.Rollback:
		s.tx = transaction{}
		return s.out.done("ROLLBACK")
	case ok && tc.Kind == statements.Commit:
		s.tx = transaction{}
		return errAbortedCommit()
	}
	return &statementError{err: errors.New("the transaction is aborted, and the statement was not sent; end the transaction with ROLLBACK")}
}

// errAbortedCommit returns the failure of COMMIT of an aborted transaction.
func errAbortedCommit() error {
	return &statementError{err: errors.New("COMMIT: the transaction was aborted, so it committed nothing, and it is rolled back")}
}

// hold checks the statement sql of a transaction of BEGIN CATALOG, and holds
// it for COMMIT. The statement must parse, be a statement that
// ExecuteCatalogTx sends: DDL, or a statement of authentication, and pass
// checkStatic. Otherwise the transaction aborts.
func (s *session) hold(sql string) error {
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		return s.fail(perr)
	}
	if kind := parsed.Statement.Kind(); !kind.Class().Sends(statements.RpcExecuteCatalogTx) {
		return s.fail(fmt.Errorf("INVALID_REQUEST: a transaction of BEGIN CATALOG cannot hold %s, which is a statement of the class %s; it holds DDL and statements of authentication alone", kind.Name(), kind.Class().Title()))
	}
	if err := checkStatic(sql, parsed); err != nil {
		return s.fail(err)
	}
	s.tx.catalog = append(s.tx.catalog, catalogStep{sql: sql, stmt: parsed.Statement})
	return nil
}

// runInTx runs one statement in the open Transaction stream.
func (s *session) runInTx(ctx context.Context, sql string, parsed *syntax.Parsed) error {
	var stmt syntax.Statement
	if parsed != nil {
		stmt = parsed.Statement
	}
	if pageSize, pageToken, paginate := s.pageFor(sql); paginate {
		return s.runPaged(ctx, pageToken, func(tok string, writeEmpty bool) (pageResult, error) {
			return s.fetchStepPage(sql, stmt, pageSize, tok, writeEmpty)
		})
	}
	_, err := s.fetchStepPage(sql, stmt, 0, "", true)
	return err
}

// runPaged runs a paginated statement from the page of initialToken, with
// fetch, which reads the page of a token and writes its rows. In the
// interactive mode, it shows one page at a time, and the pager chooses the
// next page, or the previous one. A page with no row whose token in the
// direction of the reading is not empty stopped at the limit of its scan:
// the rows go on past the token, so the session reads the page of the token
// at once, until a page has rows or ends the rows in that direction, or ctx
// ends. A last page with no row shows the empty result, and the pager still
// offers the page in the other direction. Outside the interactive mode, it
// writes every page until next_page_token is empty.
func (s *session) runPaged(ctx context.Context, initialToken string, fetch func(token string, writeEmpty bool) (pageResult, error)) error {
	if s.pager != nil {
		token, back := initialToken, false
		for {
			if err := ctx.Err(); err != nil {
				return s.interrupt(err)
			}
			res, err := fetch(token, false)
			if err != nil {
				return err
			}
			ahead := res.nextToken
			if back {
				ahead = res.prevToken
			}
			if res.rows == 0 && !res.wroteCount {
				if ahead != "" {
					token = ahead
					continue
				}
				if err := s.out.end(); err != nil {
					return err
				}
			}
			if res.nextToken == "" && res.prevToken == "" {
				return nil
			}
			action, err := s.pager(res.nextToken != "", res.prevToken != "")
			if err != nil {
				return err
			}
			switch action {
			case pagerNext:
				token, back = res.nextToken, false
			case pagerPrev:
				token, back = res.prevToken, true
			case pagerQuit:
				return nil
			}
		}
	}

	token := initialToken
	emitted := false
	var lastCols []*osmiav1.Column
	for {
		if err := ctx.Err(); err != nil {
			return s.interrupt(err)
		}
		res, err := fetch(token, false)
		if err != nil {
			return err
		}
		if res.cols != nil {
			lastCols = res.cols
		}
		if res.rows > 0 || res.wroteCount {
			emitted = true
		}
		if res.nextToken == "" {
			if !emitted {
				if err := s.out.columns(lastCols); err != nil {
					return err
				}
				return s.out.end()
			}
			return nil
		}
		token = res.nextToken
	}
}

// begin runs the statement tc, a BEGIN, outside a transaction. BEGIN
// CATALOG opens a transaction on the client. Any other BEGIN opens a
// Transaction stream at once. A failure leaves no transaction open.
func (s *session) begin(ctx context.Context, tc syntax.TxControl) error {
	if tc.Catalog {
		if s.opts.tenant != nil {
			return &statementError{err: errors.New("BEGIN CATALOG: a transaction of DDL and authentication statements has no tenant ID; run it without --tenant")}
		}
		if s.opts.fenceToken != "" {
			return &statementError{err: errors.New("BEGIN CATALOG: the transaction commits in ExecuteCatalogTx, which takes no fence token, and --fence-token goes only with the requests of one tenant; run it without --fence-token")}
		}
		s.tx = transaction{state: txCatalogBuffered}
		return s.out.done("BEGIN")
	}
	tn := s.opts.tenant
	if tc.Tenant != nil {
		named := &osmiav1.TenantKey{Id: tc.Tenant.ID}
		if tc.Tenant.Type != nil {
			named.Type = fullName(tc.Tenant.Type)
		}
		if tn != nil && (named.GetType() != tn.GetType() || named.GetId() != tn.GetId()) {
			return &statementError{err: errors.New("BEGIN: FOR TENANT names another tenant than --tenant, or names it with or without its type where --tenant does not, and a session with --tenant runs only that tenant")}
		}
		tn = named
	}
	if tn == nil && s.opts.fenceToken != "" {
		return &statementError{err: errors.New("BEGIN: a transaction without FOR TENANT and without --tenant has no tenant, and --fence-token goes only with the requests of one tenant; use BEGIN FOR TENANT")}
	}
	stream, err := s.openStream(ctx, &osmiav1.BeginTx{Tenant: tn, ReadOnly: tc.ReadOnly, FenceToken: s.opts.fenceToken})
	if err != nil {
		return &statementError{err: rpcError("BEGIN", err)}
	}
	state := txDataOpen
	if tc.ReadOnly {
		state = txReadOnlyOpen
	}
	s.tx = transaction{state: state, stream: stream, tenant: tn}
	return s.out.done("BEGIN")
}

// openStream opens a Transaction stream, and begins it with b.
func (s *session) openStream(ctx context.Context, b *osmiav1.BeginTx) (*osmiav1connect.DatabaseServiceTransactionClientStream, error) {
	stream, err := s.db.Transaction(ctx)
	if err != nil {
		return nil, err
	}
	begin := &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: b}}
	if err := stream.Send(begin); err != nil && !errors.Is(err, io.EOF) {
		return nil, closeStream(stream, err)
	}
	resp, err := stream.Receive()
	if err == nil && resp.GetBegun() == nil {
		err = errors.New("the server answered BEGIN with another response than begun")
	}
	if err != nil {
		return nil, closeStream(stream, err)
	}
	return &stream, nil
}

// commit runs COMMIT. It ends the transaction, whether the commit succeeds
// or not.
func (s *session) commit(ctx context.Context) error {
	t := s.tx
	s.tx = transaction{}
	switch t.state {
	case txNone:
		return &statementError{err: errors.New("COMMIT: no transaction is open")}
	case txCatalogBuffered:
		if len(t.catalog) == 0 {
			return &statementError{err: errors.New("COMMIT: INVALID_REQUEST: the transaction of BEGIN CATALOG holds no statement; a transaction of the catalog has at least one")}
		}
		return s.commitCatalog(ctx, "COMMIT", t.catalog)
	case txAborted:
		return errAbortedCommit()
	case txDataOpen, txReadOnlyOpen:
	}
	stream := *t.stream
	commit := &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}
	if err := stream.Send(commit); err != nil && !errors.Is(err, io.EOF) {
		return &statementError{err: rpcError("COMMIT", closeStream(stream, err)), aborted: true}
	}
	resp, err := stream.Receive()
	if err == nil && resp.GetCommitted() == nil {
		err = errors.New("the server answered COMMIT with another response than committed")
	}
	if err != nil {
		return &statementError{err: rpcError("COMMIT", closeStream(stream, err)), aborted: true}
	}
	if err := closeStream(stream, nil); err != nil {
		return &statementError{err: rpcError("COMMIT", err)}
	}
	return s.out.done("COMMIT")
}

// commitCatalog sends the statements entries in one ExecuteCatalogTx, and
// writes the result of each. word is COMMIT for the statements that a
// transaction held, which it writes at the end, and empty for one statement
// outside a transaction. The error of a statement of a transaction names
// the statement, and the position in it.
func (s *session) commitCatalog(ctx context.Context, word string, entries []catalogStep) error {
	steps := make([]*osmiav1.SqlStep, len(entries))
	sqls := make([]string, len(entries))
	for i, e := range entries {
		steps[i] = &osmiav1.SqlStep{Sql: e.sql}
		sqls[i] = e.sql
	}
	resp, err := s.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{Statements: steps})
	if err != nil {
		return &statementError{err: rpcError(word, err, sqls...), aborted: word != ""}
	}
	if len(resp.GetResults()) != len(steps) {
		return &statementError{err: fmt.Errorf("the server returned %d results for %d statements", len(resp.GetResults()), len(steps))}
	}
	for i, r := range resp.GetResults() {
		if _, err := s.writeStep(entries[i].stmt, r, true); err != nil {
			return err
		}
	}
	if word == "" {
		return nil
	}
	return s.out.done(word)
}

func (s *session) rollback() error {
	if !s.inTx() {
		return &statementError{err: errors.New("ROLLBACK: no transaction is open")}
	}
	if err := s.abandon(); err != nil {
		return &statementError{err: rpcError("ROLLBACK", err)}
	}
	return s.out.done("ROLLBACK")
}

// abandon rolls back the transaction, and leaves the session with none. A
// transaction without a Transaction stream has sent nothing to the server.
func (s *session) abandon() error {
	t := s.tx
	s.tx = transaction{}
	if t.stream == nil {
		return nil
	}
	stream := *t.stream
	rollback := &osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}}
	if err := stream.Send(rollback); err != nil && !errors.Is(err, io.EOF) {
		return closeStream(stream, err)
	}
	return closeStream(stream, nil)
}

// closeStream ends a Transaction stream. It closes the requests, reads the
// responses until the server ends the stream, and returns err, or the error
// with which the server ended the stream.
func closeStream(stream osmiav1connect.DatabaseServiceTransactionClientStream, err error) error {
	cerr := stream.CloseSend()
	for err == nil {
		_, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		err = rerr
	}
	if err == nil {
		err = cerr
	}
	if closeErr := stream.Close(); err == nil {
		err = closeErr
	}
	return err
}

// interrupt returns the failure of a statement that the end of its context
// err interrupted. In a transaction, it closes the Transaction stream and
// leaves the transaction aborted, as the failure of a statement does.
func (s *session) interrupt(err error) error {
	err = fmt.Errorf("the statement was interrupted: %w", err)
	if s.tx.stream == nil {
		return &statementError{err: err}
	}
	stream := *s.tx.stream
	s.tx = transaction{state: txAborted, tenant: s.tx.tenant}
	return &statementError{err: closeStream(stream, err), aborted: true}
}

func (s *session) fetchStepPage(sql string, stmt syntax.Statement, pageSize uint32, pageToken string, writeEmpty bool) (pageResult, error) {
	stream := *s.tx.stream
	req := &osmiav1.TransactionRequest{
		Action: &osmiav1.TransactionRequest_Execute{
			Execute: &osmiav1.SqlStep{
				Sql:       sql,
				Params:    s.paramsOf(sql),
				PageSize:  pageSize,
				PageToken: pageToken,
			},
		},
	}
	err := stream.Send(req)
	var resp *osmiav1.TransactionResponse
	if err == nil || errors.Is(err, io.EOF) {
		resp, err = stream.Receive()
	}
	if err == nil && resp.GetStep() == nil {
		err = errors.New("the server answered a statement with another response than step")
	}
	if err != nil {
		s.tx = transaction{state: txAborted, tenant: s.tx.tenant}
		return pageResult{}, &statementError{err: rpcError("", closeStream(stream, err), sql), aborted: true}
	}
	step := resp.GetStep()
	res, err := s.writeStep(stmt, step, writeEmpty)
	if err != nil {
		return pageResult{}, err
	}
	res.nextToken = step.GetNextPageToken()
	res.prevToken = step.GetPrevPageToken()
	return res, nil
}

func (s *session) fetchQueryPage(ctx context.Context, sql string, pageSize uint32, pageToken string, writeEmpty bool) (pageResult, error) {
	stream, err := s.db.Query(ctx, &osmiav1.QueryRequest{
		Sql:        sql,
		Params:     s.paramsOf(sql),
		Tenant:     s.opts.tenant,
		PageSize:   pageSize,
		PageToken:  pageToken,
		FenceToken: s.opts.fenceToken,
	})
	if err != nil {
		return pageResult{}, &statementError{err: rpcError("", err, sql)}
	}
	var res pageResult
	started := false
	for {
		resp, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = stream.Close() // the error of the stream is the failure
			return pageResult{}, &statementError{err: rpcError("", err, sql)}
		}
		if !started {
			started = true
			res.cols = resp.GetColumns()
			if err := s.out.columns(res.cols); err != nil {
				return pageResult{}, errors.Join(err, stream.Close())
			}
		}
		for _, r := range resp.GetRows() {
			res.rows++
			if err := s.out.row(r.GetValues()); err != nil {
				return pageResult{}, errors.Join(err, stream.Close())
			}
		}
		res.nextToken = resp.GetNextPageToken()
		res.prevToken = resp.GetPrevPageToken()
	}
	if err := stream.Close(); err != nil {
		return pageResult{}, &statementError{err: rpcError("", err, sql)}
	}
	if !started {
		if err := s.out.columns(nil); err != nil {
			return pageResult{}, err
		}
	}
	if res.rows > 0 || writeEmpty {
		if err := s.out.end(); err != nil {
			return pageResult{}, err
		}
	}
	return res, nil
}

func (s *session) execute(ctx context.Context, sql string, stmt syntax.Statement, pageSize uint32, pageToken string) error {
	resp, err := s.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Steps:      []*osmiav1.SqlStep{{Sql: sql, Params: s.paramsOf(sql), PageSize: pageSize, PageToken: pageToken}},
		Tenant:     s.opts.tenant,
		FenceToken: s.opts.fenceToken,
	})
	if err != nil {
		return &statementError{err: rpcError("", err, sql)}
	}
	if len(resp.GetResults()) != 1 {
		return &statementError{err: fmt.Errorf("the server returned %d results for one statement", len(resp.GetResults()))}
	}
	_, err = s.writeStep(stmt, resp.GetResults()[0], true)
	return err
}

// writeStep writes the result of one statement: its rows, or its counts (or
// kind label when it has no counts) when it returns no rows, and then the
// errors of the input rows that it skipped.
func (s *session) writeStep(stmt syntax.Statement, r *osmiav1.StepResult, writeEmpty bool) (pageResult, error) {
	cols := r.GetRows().GetColumns()
	if len(cols) == 0 {
		hasMatched, hasChanged := syntax.CountAxes(stmt)
		matched, changed := opt.None[uint64](), opt.None[uint64]()
		if hasMatched {
			matched = opt.Some(r.GetMatchedCount())
		}
		if hasChanged {
			changed = opt.Some(r.GetChangedCount())
		}
		kind := opt.None[statements.Kind]()
		if stmt != nil {
			kind = opt.Some(stmt.Kind())
		}
		if err := s.out.stepCounts(kind, matched, changed); err != nil {
			return pageResult{}, err
		}
		return pageResult{wroteCount: true}, writeRowErrors(s.errOut, s.opts.format, r.GetRowErrors())
	}
	if err := s.out.columns(cols); err != nil {
		return pageResult{}, err
	}
	rows := r.GetRows().GetRows()
	for _, row := range rows {
		if err := s.out.row(row.GetValues()); err != nil {
			return pageResult{}, err
		}
	}
	res := pageResult{cols: cols, rows: len(rows)}
	if res.rows > 0 || writeEmpty {
		if err := s.out.end(); err != nil {
			return pageResult{}, err
		}
	}
	return res, writeRowErrors(s.errOut, s.opts.format, r.GetRowErrors())
}

// errorInfo returns the ErrorInfo of the error of a call, or nil.
func errorInfo(err error) *errdetails.ErrorInfo {
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return nil
	}
	for _, d := range ce.Details() {
		if m, derr := connectproto.UnmarshalErrorDetail(d); derr == nil {
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				return info
			}
		}
	}
	return nil
}

// rpcError returns the error of a call for a person: the reason, the code,
// the message, and the metadata of the error in the order of its keys.
// word names the statement of the CLI, or is "". sqls are the statements
// that the call sent, in their order. When the metadata places the error in
// one of them, the error starts with the place, and the metadata does not
// repeat it. With a word, sqls are statements of earlier input, which the
// place names by their number and their text.
func rpcError(word string, err error, sqls ...string) error {
	prefix := ""
	if word != "" {
		prefix = word + ": "
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return fmt.Errorf("%s%w", prefix, err)
	}
	info := errorInfo(err)
	md := maps.Clone(info.GetMetadata())
	b := []byte(prefix + errorPlace(md, sqls, word != ""))
	if reason := info.GetReason(); reason != "" {
		b = fmt.Appendf(b, "%s (%s): ", reason, ce.Code())
	} else {
		b = fmt.Appendf(b, "%s: ", ce.Code())
	}
	b = append(b, ce.Message()...)
	b = appendMetadata(b, md)
	return errors.New(string(b))
}

// errorPlace returns the words that place an error with the metadata md in
// the statements sqls, and deletes from md the entries that the words show.
// The statement is the one at the stepIndex of md, or the only statement
// when md has no stepIndex and has a sqlOffset in it. Without either, the
// words are empty. The words name the statement by its number and its text
// when named is true, and give the line and the column of the sqlOffset of
// md, such as "statement 2 (CREATE TABLE ...) at line 1,
// column 8: " or "line 1, column 8: ". The line and the column count bytes
// from 1. A statement that is not named is the one that the person just
// gave, so its text, with its literals, stays out of the error.
func errorPlace(md map[string]string, sqls []string, named bool) string {
	stepKey, offsetKey := reasons.MetadataStepIndex.Name(), reasons.MetadataSqlOffset.Name()
	i := 0
	v, hasStep := md[stepKey]
	if hasStep {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 || n >= len(sqls) {
			return ""
		}
		i = n
	} else if len(sqls) != 1 {
		return ""
	}
	sql := sqls[i]
	off, err := strconv.Atoi(md[offsetKey])
	hasOffset := err == nil && off >= 0 && off <= len(sql)
	if !hasStep && !hasOffset {
		return ""
	}
	delete(md, stepKey)
	var where []string
	if named {
		where = append(where, fmt.Sprintf("statement %d (%s)", i+1, strings.Join(strings.Fields(sql), " ")))
	}
	if hasOffset {
		delete(md, offsetKey)
		line := strings.Count(sql[:off], "\n") + 1
		col := off - strings.LastIndexByte(sql[:off], '\n')
		if len(where) > 0 {
			where = append(where, "at")
		}
		where = append(where, fmt.Sprintf("line %d, column %d", line, col))
	}
	if len(where) == 0 {
		return ""
	}
	return strings.Join(where, " ") + ": "
}
