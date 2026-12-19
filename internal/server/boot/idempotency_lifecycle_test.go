package boot

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// syncGateFS wraps a vfs.FS and optionally pauses Sync() calls on WAL files
// until released. Tests use it to deterministically pause a committing RPC
// while it holds an idempotency key or waits for Journal commit durability.
type syncGateFS struct {
	vfstest.HookFS
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func newSyncGateFS(fsys vfs.FS) *syncGateFS {
	g := &syncGateFS{}
	g.HookFS = vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			return g.wrap(name, f, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return g.wrap(name, f, err)
		},
	}
	return g
}

// arm arms the gate so the next WAL Sync blocks until release is closed.
// It returns (entered, release).
func (g *syncGateFS) arm() (entered <-chan struct{}, release chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ent := make(chan struct{})
	rel := make(chan struct{})
	g.armed = true
	g.entered = ent
	g.release = rel
	return ent, rel
}

func (g *syncGateFS) takeGate() (chan struct{}, chan struct{}, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed {
		return nil, nil, false
	}
	g.armed = false
	return g.entered, g.release, true
}

func (g *syncGateFS) wrap(name string, f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	if !strings.Contains(name, ".wal") {
		return f, nil
	}
	return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
		if entered, release, ok := g.takeGate(); ok {
			close(entered)
			<-release
		}
		return base.Sync()
	}}, nil
}

// pipeListener is a listener whose connections are pipes in memory.
type pipeListener struct {
	queue chan net.Conn
	once  sync.Once
}

func newPipeListener() *pipeListener { return &pipeListener{queue: make(chan net.Conn, 1)} }

func (l *pipeListener) dial() net.Conn {
	client, srv := net.Pipe()
	l.queue <- srv
	return client
}

func (l *pipeListener) Accept() (net.Conn, error) {
	conn, ok := <-l.queue
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.queue) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return pipeAddr{} }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "127.0.0.1:0" }

func tenantKey(id string) *osmiav1.TenantKey {
	if id == "" {
		return nil
	}
	return &osmiav1.TenantKey{Type: "tk_string", Id: id}
}

// testServerEnv runs a full OsmiaDB server (HTTP/2 over in-memory pipes +
// Node + Adjudicators + QueryProcessors) inside a synctest bubble. The
// background work of the node runs on ex, an executor of backgroundtest.
type testServerEnv struct {
	t      *testing.T
	fs     *syncGateFS
	ex     *background.Executor
	ln     *pipeListener
	reg    *metrics.Registry
	node   *node.Node
	tr     *http.Transport
	client osmiav1connect.DatabaseServiceClient
	cancel context.CancelFunc
	done   chan error
	codes  *[]int
	logBuf *bytes.Buffer
	closed bool
}

func startTestServer(t *testing.T, baseFS vfs.FS) *testServerEnv {
	t.Helper()
	return startTestServerWith(t, baseFS, nil, nil)
}

// startTestServerWith is startTestServer with the Deps that edit changes,
// when edit is not nil, and with the handler of the HTTP server that wrap
// makes of it, when wrap is not nil.
func startTestServerWith(t *testing.T, baseFS vfs.FS, edit func(*server.Deps), wrap func(http.Handler) http.Handler) *testServerEnv {
	t.Helper()
	if baseFS == nil {
		baseFS = vfs.NewMem()
	}
	gate := newSyncGateFS(baseFS)
	var logBuf bytes.Buffer
	logger := logging.New(&logBuf, slog.LevelInfo)
	var codes []int
	h := halt.New(logger, func(code int) { codes = append(codes, code) })
	d := server.Deps{
		Config: config.Config{Listen: "127.0.0.1:0", DataDir: "data"},
		Logger: logger,
		Clock:  clock.Real{},
		Halt:   h,
		Disk:   gate,
	}
	if edit != nil {
		edit(&d)
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatalf("metrics.NewRegistry: %v", err)
	}
	ln := newPipeListener()
	srv := server.New(d, reg)
	if wrap != nil {
		srv.SetHandler(wrap(srv.Handler()))
	}
	srv.Start(ln)

	ctx, cancel := context.WithCancel(t.Context())
	ex := backgroundtest.New(t, d.Clock)
	n, err := openNode(ctx, d, gate, reg, ex)
	if err != nil {
		cancel()
		_ = srv.Close()
		t.Fatalf("openNode: %v", err)
	}
	lead, err := n.Lead(ctx)
	if err != nil {
		cancel()
		_ = n.Close(context.WithoutCancel(ctx), false)
		_ = srv.Close()
		t.Fatalf("node.Lead: %v", err)
	}
	srv.Attach(lead, n.Delivery(), n)

	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
		if cerr := n.Close(context.WithoutCancel(ctx), err == nil); cerr != nil {
			if err != nil {
				err = errors.Join(err, cerr)
			} else {
				err = cerr
			}
		}
		srv.WaitCreditReaders()
		if err == nil {
			srv.Stopped(context.WithoutCancel(ctx))
		}
		done <- err
	}()
	<-srv.Started()

	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols: &h2,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return ln.dial(), nil
		},
	}
	client := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
		&http.Client{Transport: tr},
		"http://pipe",
		connecthttp.WithGRPC(),
	)))
	return &testServerEnv{
		t:      t,
		fs:     gate,
		ex:     ex,
		ln:     ln,
		reg:    reg,
		node:   n,
		tr:     tr,
		client: client,
		cancel: cancel,
		done:   done,
		codes:  &codes,
		logBuf: &logBuf,
	}
}

func (e *testServerEnv) stop() error {
	if e.closed {
		return nil
	}
	e.closed = true
	e.cancel()
	err := <-e.done
	e.tr.CloseIdleConnections()
	return err
}

// runBackground waits until the requests in flight block, runs the
// background work of the node until the executor is quiet, and waits until
// the requests that the work woke block again. It returns the steps that
// ran since the last quiet, by the name of the task.
func (e *testServerEnv) runBackground() map[string]int {
	synctest.Wait()
	ran := e.ex.RunUntilQuiet()
	synctest.Wait()
	return ran
}

// sleepBubble advances virtual time inside a testing/synctest bubble by d.
func sleepBubble(d time.Duration) {
	tm := clock.NewTimer(clock.Real{}, d)
	defer tm.Stop()
	<-tm.C()
}

func connectErrorReason(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		return ""
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error %v is not a *connect.Error", err)
	}
	for _, det := range ce.Details() {
		msg, uerr := connectproto.UnmarshalErrorDetail(det)
		if uerr != nil {
			continue
		}
		if info, ok := msg.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	t.Fatalf("connect error %v has no ErrorInfo reason", ce)
	return ""
}

func mustExecTx(t *testing.T, client osmiav1connect.DatabaseServiceClient, req *osmiav1.ExecuteTxRequest) *osmiav1.ExecuteTxResponse {
	t.Helper()
	res, err := client.ExecuteTx(t.Context(), req)
	if err != nil {
		t.Fatalf("ExecuteTx(%v): %v", req, err)
	}
	return res
}

// mustCatalogTx runs the statements sqls in one ExecuteCatalogTx, and fails
// the test on an error.
func mustCatalogTx(t *testing.T, client osmiav1connect.DatabaseServiceClient, sqls ...string) {
	t.Helper()
	req := &osmiav1.ExecuteCatalogTxRequest{}
	for _, sql := range sqls {
		req.Statements = append(req.Statements, &osmiav1.SqlStep{Sql: sql})
	}
	if _, err := client.ExecuteCatalogTx(t.Context(), req); err != nil {
		t.Fatalf("ExecuteCatalogTx(%v): %v", req, err)
	}
}

// emittedSeq returns the seq of the event that the first step of res, an
// EMIT ... RETURNING _seq of one event, emitted, or 0 when it returned none.
func emittedSeq(res *osmiav1.ExecuteTxResponse) uint64 {
	rows := res.GetResults()[0].GetRows().GetRows()
	if len(rows) != 1 {
		return 0
	}
	return rows[0].GetValues()[0].GetUint64Value()
}

func TestIdempotencyFourScopesAndPurgeTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Fatalf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE TABLE shared_t (id INT64, PRIMARY KEY (id))", "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE tenant_t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")

		const key = "shared-key"
		ttl := durationpb.New(time.Hour)

		// Scope 1: Meta DDL (tenant="").
		ddlReq := &osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: key,
			IdempotencyTtl: ttl,
			Statements:     []*osmiav1.SqlStep{{Sql: "CREATE TABLE ddl_scoped (id INT64, PRIMARY KEY (id))"}},
		}
		ddlReplayed := func() bool {
			t.Helper()
			res, err := env.client.ExecuteCatalogTx(t.Context(), ddlReq)
			if err != nil {
				t.Fatalf("ExecuteCatalogTx(%v): %v", ddlReq, err)
			}
			return res.GetReplayed()
		}
		if ddlReplayed() {
			t.Fatal("first Meta DDL request unexpectedly replayed")
		}

		// Scope 2: Shard 0 shared DML (tenant="").
		sharedReq := &osmiav1.ExecuteTxRequest{
			IdempotencyKey: key,
			IdempotencyTtl: ttl,
			Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO shared_t (id) VALUES (1)"}},
		}
		sharedRes := mustExecTx(t, env.client, sharedReq)
		if sharedRes.GetReplayed() {
			t.Fatal("first Shard 0 shared DML request unexpectedly replayed")
		}

		// Scope 3: Tenant A.
		tenantAReq := &osmiav1.ExecuteTxRequest{
			Tenant:         tenantKey("a"),
			IdempotencyKey: key,
			IdempotencyTtl: ttl,
			Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO tenant_t (id) VALUES (1)"}},
		}
		tenantARes := mustExecTx(t, env.client, tenantAReq)
		if tenantARes.GetReplayed() {
			t.Fatal("first Tenant A request unexpectedly replayed")
		}

		// Scope 4: Tenant B.
		tenantBReq := &osmiav1.ExecuteTxRequest{
			Tenant:         tenantKey("b"),
			IdempotencyKey: key,
			IdempotencyTtl: ttl,
			Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO tenant_t (id) VALUES (1)"}},
		}
		tenantBRes := mustExecTx(t, env.client, tenantBReq)
		if tenantBRes.GetReplayed() {
			t.Fatal("first Tenant B request unexpectedly replayed")
		}

		// Resending the identical key in every scope replays its own record.
		if !ddlReplayed() {
			t.Fatal("Meta DDL resend did not replay")
		}
		for _, tc := range []struct {
			name string
			req  *osmiav1.ExecuteTxRequest
		}{
			{"Shard 0 shared DML", sharedReq},
			{"Tenant A", tenantAReq},
			{"Tenant B", tenantBReq},
		} {
			res := mustExecTx(t, env.client, tc.req)
			if !res.GetReplayed() {
				t.Fatalf("%s resend did not replay", tc.name)
			}
		}

		// PURGE TENANT of the tenant a clears Tenant A's data and idempotency record only.
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Tenant: tenantKey("a"),
			Steps:  []*osmiav1.SqlStep{{Sql: "PURGE TENANT"}},
		})

		// Tenant A now executes freshly (re-inserts row 1 without replay).
		afterPurgeA := mustExecTx(t, env.client, tenantAReq)
		if afterPurgeA.GetReplayed() {
			t.Fatal("Tenant A request after PURGE TENANT unexpectedly replayed")
		}
		// Meta DDL, Shard 0 shared DML, and Tenant B still replay untouched.
		if !ddlReplayed() {
			t.Fatal("Meta DDL resend after PURGE TENANT of the tenant a lost its replay record")
		}
		for _, tc := range []struct {
			name string
			req  *osmiav1.ExecuteTxRequest
		}{
			{"Shard 0 shared DML", sharedReq},
			{"Tenant B", tenantBReq},
		} {
			res := mustExecTx(t, env.client, tc.req)
			if !res.GetReplayed() {
				t.Fatalf("%s resend after PURGE TENANT of the tenant a lost its replay record", tc.name)
			}
		}
	})
}

func TestIdempotencyConcurrentHeterogeneousRPCsAllFiveOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Fatalf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE TABLE t (id INT64, PRIMARY KEY (id))", "CREATE STREAM s (kind STRING, payload BYTES)")
		// Sync shard_0 catalog before arming WAL Sync gate.
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT id FROM t"}},
		})

		// Outcome 1: Batch commit holds key in WAL Sync; concurrent ExecuteTx
		// (same hash + different hash) and Transaction wait and observe the
		// committed record. The Transaction gets IDEMPOTENCY_KEY_REUSED, as
		// a record replays only to the kind of RPC that wrote it.
		{
			entered, release := env.fs.arm()
			batchReq := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "k-batch",
				Steps:          []*osmiav1.SqlStep{{Sql: "EMIT INTO s (kind, payload) VALUES ('ev.batch', X'7031') RETURNING _seq"}},
			}
			type batchRes struct {
				res *osmiav1.ExecuteTxResponse
				err error
			}
			type txRes struct {
				msg *osmiav1.TransactionResponse
				err error
			}
			leaderCh := make(chan batchRes, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), batchReq)
				leaderCh <- batchRes{res, err}
			}()
			<-entered

			sameCh := make(chan batchRes, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), batchReq)
				sameCh <- batchRes{res, err}
			}()
			diffCh := make(chan batchRes, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					IdempotencyKey: "k-batch",
					Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (99)"}},
				})
				diffCh <- batchRes{res, err}
			}()
			interCh := make(chan txRes, 1)
			go func() {
				stream, err := env.client.Transaction(t.Context())
				if err != nil {
					interCh <- txRes{nil, err}
					return
				}
				if err := stream.Send(&osmiav1.TransactionRequest{
					Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-batch"}},
				}); err != nil {
					interCh <- txRes{nil, err}
					return
				}
				msg, err := stream.Receive()
				_ = stream.Close()
				interCh <- txRes{msg, err}
			}()
			synctest.Wait()
			if len(sameCh) != 0 || len(diffCh) != 0 || len(interCh) != 0 {
				t.Fatal("outcome 1: waiter completed while leader batch held key")
			}

			close(release)
			leader := <-leaderCh
			if leader.err != nil || leader.res.GetReplayed() || emittedSeq(leader.res) == 0 {
				t.Fatalf("outcome 1: leader = %+v, %v", leader.res, leader.err)
			}
			same := <-sameCh
			if same.err != nil || !same.res.GetReplayed() || emittedSeq(same.res) != emittedSeq(leader.res) {
				t.Fatalf("outcome 1: same-hash waiter = %+v, %v", same.res, same.err)
			}
			diff := <-diffCh
			if got := connectErrorReason(t, diff.err); got != reasons.IdempotencyKeyReused.Reason() {
				t.Fatalf("outcome 1: different-hash waiter reason = %q, want %q", got, reasons.IdempotencyKeyReused.Reason())
			}
			inter := <-interCh
			if got := connectErrorReason(t, inter.err); got != reasons.IdempotencyKeyReused.Reason() {
				t.Fatalf("outcome 1: interactive waiter = %+v, %v, want %q: a record of ExecuteTx replays to no Transaction", inter.msg, inter.err, reasons.IdempotencyKeyReused.Reason())
			}
		}

		// Outcome 2: Interactive commit holds key; concurrent Transaction replays
		// CommitTxResult and concurrent ExecuteTx gets IDEMPOTENCY_KEY_REUSED.
		{
			holder, err := env.client.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-inter"}},
			}); err != nil {
				t.Fatal(err)
			}
			if msg, err := holder.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("outcome 2: begin = %v, %v", msg, err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "EMIT INTO s (kind, payload) VALUES ('ev.inter', X'02')"}},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := holder.Receive(); err != nil {
				t.Fatalf("outcome 2: execute emit = %v", err)
			}

			waitTxCh := make(chan *osmiav1.TransactionResponse, 1)
			waitTxErr := make(chan error, 1)
			go func() {
				st, err := env.client.Transaction(t.Context())
				if err != nil {
					waitTxErr <- err
					return
				}
				if err := st.Send(&osmiav1.TransactionRequest{
					Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-inter"}},
				}); err != nil {
					waitTxErr <- err
					return
				}
				msg, err := st.Receive()
				_ = st.Close()
				waitTxCh <- msg
				waitTxErr <- err
			}()
			waitBatchErr := make(chan error, 1)
			go func() {
				_, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					IdempotencyKey: "k-inter",
					Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (10)"}},
				})
				waitBatchErr <- err
			}()
			synctest.Wait()
			if len(waitTxErr) != 0 || len(waitBatchErr) != 0 {
				t.Fatal("outcome 2: waiter completed before interactive commit")
			}

			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
			}); err != nil {
				t.Fatal(err)
			}
			committed, err := holder.Receive()
			if err != nil || committed.GetCommitted() == nil || committed.GetCommitted().GetReplayed() {
				t.Fatalf("outcome 2: holder commit = %v, %v", committed, err)
			}
			_ = holder.Close()

			if err := <-waitTxErr; err != nil {
				t.Fatalf("outcome 2: waiting Transaction err = %v", err)
			}
			replayed := <-waitTxCh
			if !replayed.GetCommitted().GetReplayed() {
				t.Fatalf("outcome 2: waiting Transaction = %v, want replayed", replayed)
			}
			if got := connectErrorReason(t, <-waitBatchErr); got != reasons.IdempotencyKeyReused.Reason() {
				t.Fatalf("outcome 2: waiting ExecuteTx reason = %q, want %q", got, reasons.IdempotencyKeyReused.Reason())
			}
		}

		// Outcome 3a: RollbackTx releases key so waiting ExecuteTx runs & commits.
		{
			holder, err := env.client.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-rollback"}},
			}); err != nil {
				t.Fatal(err)
			}
			if msg, err := holder.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("outcome 3a: begin = %v, %v", msg, err)
			}
			waitCh := make(chan *osmiav1.ExecuteTxResponse, 1)
			waitErr := make(chan error, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					IdempotencyKey: "k-rollback",
					Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (31)"}},
				})
				waitCh <- res
				waitErr <- err
			}()
			synctest.Wait()
			if len(waitErr) != 0 {
				t.Fatal("outcome 3a: waiter finished before RollbackTx")
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}},
			}); err != nil {
				t.Fatal(err)
			}
			_, _ = holder.Receive()
			_ = holder.Close()
			if err := <-waitErr; err != nil {
				t.Fatalf("outcome 3a: waiter after rollback = %v", err)
			}
			if (<-waitCh).GetReplayed() {
				t.Fatal("outcome 3a: waiter after rollback unexpectedly replayed")
			}
		}

		// Outcome 3b: SQL error in interactive leader releases key so waiting ExecuteTx runs.
		{
			holder, err := env.client.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-sqlerr"}},
			}); err != nil {
				t.Fatal(err)
			}
			if msg, err := holder.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("outcome 3b: begin = %v, %v", msg, err)
			}
			waitCh := make(chan *osmiav1.ExecuteTxResponse, 1)
			waitErr := make(chan error, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					IdempotencyKey: "k-sqlerr",
					Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (32)"}},
				})
				waitCh <- res
				waitErr <- err
			}()
			synctest.Wait()
			if len(waitErr) != 0 {
				t.Fatal("outcome 3b: waiter finished before SQL error")
			}
			// Trigger UNIQUE_VIOLATION (row 31 already exists).
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (31)"}},
			}); err != nil {
				t.Fatal(err)
			}
			_, err = holder.Receive()
			if got := connectErrorReason(t, err); got != reasons.UniqueViolation.Reason() {
				t.Fatalf("outcome 3b: holder SQL error reason = %q, want %q", got, reasons.UniqueViolation.Reason())
			}
			_ = holder.Close()
			if err := <-waitErr; err != nil {
				t.Fatalf("outcome 3b: waiter after SQL error = %v", err)
			}
			if (<-waitCh).GetReplayed() {
				t.Fatal("outcome 3b: waiter after SQL error unexpectedly replayed")
			}
		}

		// Outcome 4: Sudden stream disconnect releases key so waiting ExecuteTx runs.
		{
			holderCtx, cancelHolder := context.WithCancel(t.Context())
			holder, err := env.client.Transaction(holderCtx)
			if err != nil {
				t.Fatal(err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-disconnect"}},
			}); err != nil {
				t.Fatal(err)
			}
			if msg, err := holder.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("outcome 4: begin = %v, %v", msg, err)
			}
			waitCh := make(chan *osmiav1.ExecuteTxResponse, 1)
			waitErr := make(chan error, 1)
			go func() {
				res, err := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
					IdempotencyKey: "k-disconnect",
					Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (41)"}},
				})
				waitCh <- res
				waitErr <- err
			}()
			synctest.Wait()
			if len(waitErr) != 0 {
				t.Fatal("outcome 4: waiter finished before disconnect")
			}
			cancelHolder()
			_ = holder.Close()
			if err := <-waitErr; err != nil {
				t.Fatalf("outcome 4: waiter after disconnect = %v", err)
			}
			if (<-waitCh).GetReplayed() {
				t.Fatal("outcome 4: waiter after disconnect unexpectedly replayed")
			}
		}

		// Outcome 5: 5-minute snapshotHoldMax wait expiry fails waiting BeginTx
		// with TX_CONFLICT at exact 5m boundary (still waiting at 5m-1ns).
		{
			holder, err := env.client.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-timeout"}},
			}); err != nil {
				t.Fatal(err)
			}
			if msg, err := holder.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("outcome 5: begin = %v, %v", msg, err)
			}
			waitErr := make(chan error, 1)
			go func() {
				st, err := env.client.Transaction(t.Context())
				if err != nil {
					waitErr <- err
					return
				}
				if err := st.Send(&osmiav1.TransactionRequest{
					Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{IdempotencyKey: "k-timeout"}},
				}); err != nil {
					waitErr <- err
					return
				}
				_, err = st.Receive()
				_ = st.Close()
				waitErr <- err
			}()
			synctest.Wait()
			sleepBubble(5*time.Minute - time.Nanosecond)
			synctest.Wait()
			if len(waitErr) != 0 {
				t.Fatalf("outcome 5: waiting BeginTx ended before 5m limit: %v", <-waitErr)
			}
			sleepBubble(time.Nanosecond)
			synctest.Wait()
			if got := connectErrorReason(t, <-waitErr); got != reasons.TxConflict.Reason() {
				t.Fatalf("outcome 5: waiting BeginTx reason = %q, want %q", got, reasons.TxConflict.Reason())
			}
			_ = holder.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}},
			})
			_, _ = holder.Receive()
			_ = holder.Close()
		}
	})
}
