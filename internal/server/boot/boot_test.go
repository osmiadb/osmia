package boot

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/server/internal/tlsreload"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type authHeaderTransport struct {
	base  http.RoundTripper
	token string
}

func (t authHeaderTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if t.token != "" {
		clone.Header.Set("Authorization", "Bearer "+t.token)
	}
	return t.base.RoundTrip(clone)
}

type authBootEnv struct {
	t        *testing.T
	clk      *clock.Virtual
	ex       *background.Executor
	ln       *pipelistener.Listener
	reg      *metrics.Registry
	node     *node.Node
	sessions *session.Registry
	tr       *http.Transport
	cancel   context.CancelFunc
	done     chan error
	logBuf   *bytes.Buffer
	closed   bool
}

type authBootOptions struct {
	adminToken          opt.Val[fencetoken.StaticDigest]
	inMemory            bool
	dir                 string
	fsys                vfs.FS
	wrap                func(http.Handler) http.Handler
	wrapListener        func(net.Listener) net.Listener
	skipCatalogObserver bool
	noAuth              bool
}

func startAuthBootEnv(t *testing.T, adminToken opt.Val[fencetoken.StaticDigest], inMemory bool, dir string, wrap func(http.Handler) http.Handler) *authBootEnv {
	t.Helper()
	return startAuthBootEnvFS(t, adminToken, inMemory, dir, vfs.OS{}, wrap)
}

func startAuthBootEnvFS(t *testing.T, adminToken opt.Val[fencetoken.StaticDigest], inMemory bool, dir string, fsys vfs.FS, wrap func(http.Handler) http.Handler) *authBootEnv {
	t.Helper()
	return startAuthBootEnvWith(t, authBootOptions{
		adminToken: adminToken,
		inMemory:   inMemory,
		dir:        dir,
		fsys:       fsys,
		wrap:       wrap,
	})
}

func startAuthBootEnvWith(t *testing.T, opts authBootOptions) *authBootEnv {
	t.Helper()
	if opts.fsys == nil {
		opts.fsys = vfs.OS{}
	}
	var logBuf bytes.Buffer
	logger := logging.New(&logBuf, slog.LevelInfo)
	var codes []int
	h := halt.New(logger, func(code int) { codes = append(codes, code) })
	clk := clock.NewVirtual(clock.Real{})
	d := server.Deps{
		Config: config.Config{
			Listen:   "127.0.0.1:0",
			DataDir:  opts.dir,
			InMemory: opts.inMemory,
			Auth:     !opts.noAuth,
		},
		Logger: logger,
		Clock:  clk,
		Halt:   h,
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		t.Fatalf("metrics.NewRegistry: %v", err)
	}
	var sessions *session.Registry
	if !opts.noAuth {
		sessions = session.New(clk)
		d.Sessions = sessions
	}
	ln := pipelistener.New()
	var serveLn net.Listener = ln
	if opts.wrapListener != nil {
		serveLn = opts.wrapListener(ln)
	}
	var srv *server.Server
	if opts.wrap != nil {
		srv = server.NewWrapped(d, reg, opts.wrap)
	} else {
		srv = server.New(d, reg)
	}
	srv.Start(serveLn)
	ctx, cancel := context.WithCancel(t.Context())
	ex := backgroundtest.New(t, clk)
	closeSessions := func() error {
		if sessions == nil {
			return nil
		}
		return sessions.Close()
	}
	if sessions != nil {
		sessions.Start(ex, func(err error) { _ = h.Stop(ctx, err) })
	}
	n, err := openNode(ctx, d, opts.fsys, reg, ex, nil)
	if err != nil {
		cancel()
		_ = closeSessions()
		_ = srv.Close()
		t.Fatalf("openNode: %v", err)
	}
	if sessions != nil && !opts.skipCatalogObserver {
		n.RegisterCatalogObserver(sessions)
	}
	lead, err := n.Lead(ctx)
	if err != nil {
		cancel()
		_ = closeSessions()
		_ = n.Close(context.WithoutCancel(ctx), false)
		_ = srv.Close()
		t.Fatalf("Lead: %v", err)
	}
	if !opts.noAuth {
		if err := n.BootstrapAdmin(ctx, opts.adminToken); err != nil {
			cancel()
			_ = closeSessions()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatalf("BootstrapAdmin: %v", err)
		}
		if snap, ok := n.AuthSnapshot(); ok {
			sessions.SeedSnapshot(snap)
		}
	}
	srv.Attach(lead, n.Delivery(), n, n, nil)

	done := make(chan error, 1)
	go func() {
		err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
		done <- srv.Finish(ctx, err, func(ok bool) error {
			return errors.Join(closeSessions(), n.Close(context.WithoutCancel(ctx), ok))
		})
	}()
	<-srv.Started()

	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols: &h2,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return ln.Dial(ctx)
		},
	}
	return &authBootEnv{
		t:        t,
		clk:      clk,
		ex:       ex,
		ln:       ln,
		reg:      reg,
		node:     n,
		sessions: sessions,
		tr:       tr,
		cancel:   cancel,
		done:     done,
		logBuf:   &logBuf,
	}
}

func (e *authBootEnv) dbClient(token string) osmiav1connect.DatabaseServiceClient {
	hc := &http.Client{Transport: authHeaderTransport{base: e.tr, token: token}}
	return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))
}

func (e *authBootEnv) testClient(token string) osmiav1connect.TestServiceClient {
	hc := &http.Client{Transport: authHeaderTransport{base: e.tr, token: token}}
	return osmiav1connect.NewTestServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))
}

func (e *authBootEnv) metricsStatus(token string) int {
	req, err := http.NewRequestWithContext(e.t.Context(), http.MethodGet, "http://pipe/metrics", nil)
	if err != nil {
		e.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := e.tr.RoundTrip(req)
	if err != nil {
		e.t.Fatal(err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func (e *authBootEnv) stop() {
	if e.closed {
		return
	}
	e.closed = true
	e.cancel()
	if err := <-e.done; err != nil {
		e.t.Fatalf("stop server: %v", err)
	}
	e.tr.CloseIdleConnections()
}

func newCanonicalToken(t *testing.T) (raw, shaHex string) {
	t.Helper()
	tok, sumHex, err := fencetoken.GenerateStaticToken(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return tok, sumHex
}

func mustParseToken(t *testing.T, raw string) fencetoken.StaticDigest {
	t.Helper()
	d, err := fencetoken.ParseStaticToken(raw)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestBootstrapAdminAutoGeneratedInMemoryAndConfigured(t *testing.T) {
	// Auto-generated token writes <data-dir>/admin-token (0700 dir, 0600 file)
	// even when --in-memory is true.
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "memdata")
		env := startAuthBootEnv(t, opt.None[fencetoken.StaticDigest](), true, dir, nil)
		defer env.stop()

		dirInfo, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat data dir: %v", err)
		}
		if dirInfo.Mode().Perm() != 0o700 {
			t.Fatalf("data dir mode = %o, want 0700", dirInfo.Mode().Perm())
		}
		tokPath := filepath.Join(dir, node.AdminTokenFileName)
		tokInfo, err := os.Stat(tokPath)
		if err != nil {
			t.Fatalf("stat admin-token: %v", err)
		}
		if tokInfo.Mode().Perm() != 0o600 {
			t.Fatalf("admin-token mode = %o, want 0600", tokInfo.Mode().Perm())
		}
		rawBytes, err := os.ReadFile(tokPath)
		if err != nil {
			t.Fatal(err)
		}
		tok := string(rawBytes)
		if _, err := fencetoken.ParseStaticToken(tok); err != nil {
			t.Fatalf("generated admin-token is not canonical: %v", err)
		}
		if strings.Contains(env.logBuf.String(), tok) {
			t.Fatalf("log leaked generated admin token")
		}
		if !strings.Contains(env.logBuf.String(), `"event":"admin_token_created"`) || !strings.Contains(env.logBuf.String(), tokPath) {
			t.Fatalf("log missing admin_token_created with path %s: %s", tokPath, env.logBuf.String())
		}
		if _, err := env.dbClient(tok).GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
			t.Fatalf("GetServerInfo with generated admin token: %v", err)
		}
	})

	// Configured --admin-token writes no file, logs no path, ignores new token
	// on restart while active admin exists, and rejects SHA-256 collision with
	// a non-admin token on startup.
	dir := filepath.Join(t.TempDir(), "diskdata")
	adminTok, _ := newCanonicalToken(t)
	otherTok, otherHex := newCanonicalToken(t)
	secondAdminTok, _ := newCanonicalToken(t)
	clk := clock.NewVirtual(clock.Real{})

	runOnce := func(cfgTok string) (logs string, err error) {
		var buf bytes.Buffer
		logger := logging.New(&buf, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		ex := backgroundtest.New(t, clk)
		d := server.Deps{
			Config: config.Config{DataDir: dir, Auth: true},
			Logger: logger,
			Clock:  clk,
			Halt:   h,
		}
		n, oerr := openNode(t.Context(), d, vfs.OS{}, nil, ex, nil)
		if oerr != nil {
			return "", oerr
		}
		defer func() {
			err = errors.Join(err, n.Close(t.Context(), true))
		}()
		if _, lerr := n.Lead(t.Context()); lerr != nil {
			return "", lerr
		}
		var cfg opt.Val[fencetoken.StaticDigest]
		if cfgTok != "" {
			cfg = opt.Some(mustParseToken(t, cfgTok))
		}
		err = n.BootstrapAdmin(t.Context(), cfg)
		return buf.String(), err
	}

	logs, err := runOnce(adminTok)
	if err != nil {
		t.Fatalf("initial BootstrapAdmin: %v", err)
	}
	if _, serr := os.Stat(filepath.Join(dir, node.AdminTokenFileName)); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("configured --admin-token wrote file: %v", serr)
	}
	if !strings.Contains(logs, `"event":"admin_token_created"`) || strings.Contains(logs, `"path"`) || strings.Contains(logs, adminTok) {
		t.Fatalf("unexpected admin_token_created log: %s", logs)
	}

	// Restart with a different configured admin token while active admin exists: ignored without error.
	logs, err = runOnce(secondAdminTok)
	if err != nil {
		t.Fatalf("restart BootstrapAdmin: %v", err)
	}
	if strings.Contains(logs, `"event":"admin_token_created"`) {
		t.Fatalf("restart logged admin_token_created when active admin already existed: %s", logs)
	}

	// Create a non-admin token with otherHex and a short-lived backup admin,
	// drop admin, then advance virtual time past expiry so BootstrapAdmin must
	// bootstrap again and hit the SHA-256 collision with non_admin.
	func() {
		logger := logging.New(&bytes.Buffer{}, slog.LevelInfo)
		h := halt.New(logger, func(int) {})
		ex := backgroundtest.New(t, clk)
		d := server.Deps{Config: config.Config{Listen: "127.0.0.1:0", DataDir: dir, Auth: true}, Logger: logger, Clock: clk, Halt: h}
		sessions := session.New(clk)
		d.Sessions = sessions
		ln := pipelistener.New()
		srv := server.New(d, mustMetricsRegistry(t, logger))
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		n, err := openNode(ctx, d, vfs.OS{}, nil, ex, nil)
		if err != nil {
			cancel()
			_ = srv.Close()
			t.Fatal(err)
		}
		n.RegisterCatalogObserver(sessions)
		lead, err := n.Lead(ctx)
		if err != nil {
			cancel()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatal(err)
		}
		if err := n.BootstrapAdmin(ctx, opt.Some(mustParseToken(t, adminTok))); err != nil {
			cancel()
			_ = n.Close(context.WithoutCancel(ctx), false)
			_ = srv.Close()
			t.Fatal(err)
		}
		if snap, ok := n.AuthSnapshot(); ok {
			sessions.SeedSnapshot(snap)
		}
		srv.Attach(lead, n.Delivery(), n, n, nil)
		srv.Serving(ctx, "127.0.0.1:0")
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &h2, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) }}
		defer func() {
			tr.CloseIdleConnections()
			cancel()
			if err := srv.Close(); err != nil {
				t.Errorf("server close: %v", err)
			}
			if err := n.Close(t.Context(), true); err != nil {
				t.Errorf("node close: %v", err)
			}
		}()
		hc := &http.Client{Transport: authHeaderTransport{base: tr, token: adminTok}}
		admin := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))
		_, backupHex := newCanonicalToken(t)
		expAt := clk.WallNow().Time().Add(time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TOKEN non_admin SET role = 'monitor', sha256 = '"+otherHex+"'",
			"CREATE TOKEN exp_admin SET role = 'admin', sha256 = '"+backupHex+"', expires_at = '"+expAt+"'",
			"DROP TOKEN admin",
		)
	}()
	if _, err := clk.Advance(2 * time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := runOnce(otherTok); err == nil {
		t.Fatal("BootstrapAdmin accepted SHA-256 collision with non-admin token")
	} else if !strings.Contains(err.Error(), "already used") {
		t.Fatalf("unexpected BootstrapAdmin collision error: %v", err)
	} else if strings.Contains(err.Error(), otherTok) || strings.Contains(err.Error(), otherHex) {
		t.Fatalf("collision error leaked secret/digest: %v", err)
	}
	// Verify boot.Run surfaces SHA-256 collision as *server.StartupError (exit code 3).
	{
		var buf bytes.Buffer
		logger := logging.New(&buf, slog.LevelInfo)
		var codes []int
		h := halt.New(logger, func(code int) { codes = append(codes, code) })
		err := Run(t.Context(), server.Deps{
			Config: config.Config{
				Listen:     "127.0.0.1:0",
				DataDir:    dir,
				Auth:       true,
				AdminToken: config.NewSecret(otherTok),
			},
			Logger: logger,
			Clock:  clk,
			Halt:   h,
		})
		if _, ok := errors.AsType[*server.StartupError](err); !ok {
			t.Fatalf("boot.Run collision error = %v, want *server.StartupError", err)
		}
		if len(codes) != 0 {
			t.Fatalf("boot.Run collision halted with exit codes %v, want none", codes)
		}
		if strings.Contains(err.Error(), otherTok) || strings.Contains(err.Error(), otherHex) {
			t.Fatalf("boot.Run collision error leaked secret/digest: %v", err)
		}
	}
	logs, err = runOnce(secondAdminTok)
	if err != nil {
		t.Fatalf("BootstrapAdmin after expiry with new --admin-token: %v", err)
	}
	if !strings.Contains(logs, `"event":"admin_token_created"`) || strings.Contains(logs, `"path"`) || strings.Contains(logs, secondAdminTok) {
		t.Fatalf("unexpected admin_token_created log after expiry: %s", logs)
	}
	if _, serr := os.Stat(filepath.Join(dir, node.AdminTokenFileName)); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("configured --admin-token after expiry wrote file: %v", serr)
	}
}

func mustMetricsRegistry(t *testing.T, logger *logging.Logger) *metrics.Registry {
	t.Helper()
	reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestMetricsUpdatesMonitorLastUsedAtAndFailClosedRPCs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		monTok, monHex := newCanonicalToken(t)
		readTok, readHex := newCanonicalToken(t)
		dir := filepath.Join(t.TempDir(), "mon")
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, dir, nil)
		defer env.stop()

		admin := env.dbClient(adminTok)
		mustCatalogTx(t, admin,
			"CREATE TOKEN mon_tok SET role = 'monitor', sha256 = '"+monHex+"'",
			"CREATE TOKEN read_tok SET role = 'read_all', sha256 = '"+readHex+"'",
		)

		// Non-admin tokens: GetServerInfo OK, admin-guarded Control PERMISSION_DENIED.
		for _, tok := range []string{monTok, readTok} {
			cl := env.dbClient(tok)
			if _, err := cl.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
				t.Fatalf("non-admin GetServerInfo: %v", err)
			}
			_, err := cl.Control(t.Context(), &osmiav1.ControlRequest{Sql: "DROP OUTBOX FROM GLOBAL"})
			if connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("non-admin Control = %v, want PERMISSION_DENIED", err)
			}
		}

		if got := env.metricsStatus(readTok); got != http.StatusForbidden {
			t.Fatalf("read_all /metrics = %d, want 403", got)
		}
		if got := env.metricsStatus(monTok); got != http.StatusOK {
			t.Fatalf("monitor /metrics = %d, want 200", got)
		}

		// Verify system.tokens.last_used_at for mon_tok is now non-NULL.
		q, err := admin.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT last_used_at FROM system.tokens WHERE name = 'mon_tok'"})
		if err != nil {
			t.Fatal(err)
		}
		var sawNonNull bool
		for {
			msg, rerr := q.Receive()
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				t.Fatal(rerr)
			}
			for _, row := range msg.GetRows() {
				if len(row.GetValues()) == 1 && row.GetValues()[0].GetKind() != nil {
					if _, isNull := row.GetValues()[0].GetKind().(*osmiav1.Value_Null); !isNull {
						sawNonNull = true
					}
				}
			}
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if !sawNonNull {
			t.Fatal("monitor /metrics scrape did not update system.tokens.last_used_at")
		}
	})
}

type bodyReadGate struct {
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (g *bodyReadGate) arm() (entered <-chan struct{}, release chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ent := make(chan struct{})
	rel := make(chan struct{})
	g.armed = true
	g.entered = ent
	g.release = rel
	return ent, rel
}

func (g *bodyReadGate) take() (chan struct{}, chan struct{}, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed {
		return nil, nil, false
	}
	g.armed = false
	return g.entered, g.release, true
}

type gatedBody struct {
	io.ReadCloser
	gate *bodyReadGate
}

func (b *gatedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		if entered, release, ok := b.gate.take(); ok {
			close(entered)
			<-release
		}
	}
	return n, err
}

func TestTransactionEvictionPipelinedRotationRevokeAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		rotTok, rotHex := newCanonicalToken(t)
		_, rotNewHex := newCanonicalToken(t)
		roleTok, roleHex := newCanonicalToken(t)
		expTok, expHex := newCanonicalToken(t)
		dir := filepath.Join(t.TempDir(), "evict")
		var readGate bodyReadGate
		wrap := func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == osmiav1connect.DatabaseServiceTransactionProcedure {
					r = r.Clone(r.Context())
					r.Body = &gatedBody{ReadCloser: r.Body, gate: &readGate}
				}
				next.ServeHTTP(w, r)
			})
		}
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, dir, wrap)
		defer env.stop()

		admin := env.dbClient(adminTok)
		expAt := env.clk.WallNow().Time().Add(10 * time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TENANT TYPE tk_string AS STRING",
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"CREATE TABLE tt (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
			"CREATE ROLE ops_admin",
			"GRANT admin TO ops_admin",
			"CREATE ROLE ops_tenant",
			"GRANT ANY TENANT ON TENANT TYPE tk_string TO ops_tenant",
			"GRANT INSERT ON TABLE public.tt TO ops_tenant",
			"CREATE TOKEN rot_tok SET role = 'admin', sha256 = '"+rotHex+"'",
			"CREATE TOKEN role_tok SET role = 'ops_tenant', sha256 = '"+roleHex+"'",
			"CREATE TOKEN exp_tok SET role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"'",
		)

		rowCount := func() uint64 {
			t.Helper()
			res := mustExecTx(t, admin, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM t"}}})
			return uint64(res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value())
		}

		// Case 1: Buffer pipelined Execute + CommitTx in http2.pipe before
		// rotating rot_tok so Receive returns buffered frames while evicted ->
		// UNAUTHENTICATED, 0 rows.
		{
			st, err := env.dbClient(rotTok).Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
				t.Fatal(err)
			}
			if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("begin = %v, %v", msg, err)
			}
			entered, release := readGate.arm()
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (1)"}}}); err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
				t.Fatal(err)
			}
			<-entered
			synctest.Wait()
			// Rotate rot_tok while buffered Execute + CommitTx are ready on the server side.
			mustCatalogTx(t, admin, "ALTER TOKEN rot_tok SET sha256 = '"+rotNewHex+"'")
			synctest.Wait()
			close(release)
			var lastErr error
			for {
				_, rerr := st.Receive()
				if rerr != nil {
					lastErr = rerr
					break
				}
			}
			_ = st.Close()
			if connect.CodeOf(lastErr) != connect.CodeUnauthenticated {
				t.Fatalf("rotated tx = %v, want UNAUTHENTICATED", lastErr)
			}
			if n := rowCount(); n != 0 {
				t.Fatalf("row count after rotated pipelined tx = %d, want 0", n)
			}
		}

		// Case 2: Execute completes, CommitTx is buffered in http2.pipe, ANY TENANT
		// revocation fires eviction before Receive returns CommitTx ->
		// PERMISSION_DENIED, 0 rows.
		{
			tn := &osmiav1.TenantKey{Type: "tk_string", Id: "a"}
			st, err := env.dbClient(roleTok).Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{Tenant: tn}}}); err != nil {
				t.Fatal(err)
			}
			if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("begin = %v, %v", msg, err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO tt (id) VALUES (2)"}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.Receive(); err != nil {
				t.Fatalf("step 1 = %v", err)
			}
			entered, release := readGate.arm()
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
				t.Fatal(err)
			}
			<-entered
			synctest.Wait()
			mustCatalogTx(t, admin, "REVOKE ANY TENANT ON TENANT TYPE tk_string FROM ops_tenant")
			synctest.Wait()
			close(release)
			_, rerr := st.Receive()
			_ = st.Close()
			if connect.CodeOf(rerr) != connect.CodePermissionDenied {
				t.Fatalf("revoked role tx = %v, want PERMISSION_DENIED", rerr)
			}
			res := mustExecTx(t, admin, &osmiav1.ExecuteTxRequest{Tenant: tn, Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM tt"}}})
			if n := uint64(res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value()); n != 0 {
				t.Fatalf("row count after revoked role tx = %d, want 0", n)
			}
		}

		// Case 3: Mid-stream expiry via TestService.AdvanceClock -> UNAUTHENTICATED, 0 rows.
		{
			st, err := env.dbClient(expTok).Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
				t.Fatal(err)
			}
			if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
				t.Fatalf("begin = %v, %v", msg, err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (3)"}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.Receive(); err != nil {
				t.Fatalf("step 1 = %v", err)
			}
			if _, err := env.testClient(adminTok).AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(10 * time.Minute)}); err != nil {
				t.Fatalf("AdvanceClock: %v", err)
			}
			synctest.Wait()
			_, rerr := st.Receive()
			_ = st.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("expired tx = %v, want UNAUTHENTICATED", rerr)
			}
			if n := rowCount(); n != 0 {
				t.Fatalf("row count after expired tx = %d, want 0", n)
			}
		}
	})
}

func TestConsumeEvictionAndFreezeClockExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		rotTok, rotHex := newCanonicalToken(t)
		_, rotNewHex := newCanonicalToken(t)
		roleTok, roleHex := newCanonicalToken(t)
		expTok, expHex := newCanonicalToken(t)
		dir := filepath.Join(t.TempDir(), "consume")
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, dir, nil)
		defer env.stop()

		admin := env.dbClient(adminTok)
		expAt := env.clk.WallNow().Time().Add(10 * time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE STREAM s (kind STRING, payload BYTES)",
			"CREATE CONSUMER c ON s",
			"CREATE ROLE ops_admin",
			"GRANT admin TO ops_admin",
			"CREATE TOKEN rot_tok SET role = 'admin', sha256 = '"+rotHex+"'",
			"CREATE TOKEN role_tok SET role = 'ops_admin', sha256 = '"+roleHex+"'",
			"CREATE TOKEN exp_tok SET role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"'",
		)

		openConsume := func(tok string) osmiav1connect.DatabaseServiceConsumeClientStream {
			t.Helper()
			st, err := env.dbClient(tok).Consume(t.Context())
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			if err := st.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}}}); err != nil {
				t.Fatalf("send SubscribeInit: %v", err)
			}
			res, err := st.Receive()
			if err != nil || res.GetSubscribed() == nil {
				t.Fatalf("receive SubscribeResult = %v, %v", res, err)
			}
			return st
		}

		// Case 1: Rotation mid-Consume returns UNAUTHENTICATED (not LEADER_UNAVAILABLE).
		{
			st := openConsume(rotTok)
			mustCatalogTx(t, admin, "ALTER TOKEN rot_tok SET sha256 = '"+rotNewHex+"'")
			synctest.Wait()
			_, err := st.Receive()
			_ = st.Close()
			if connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Fatalf("rotated Consume = %v, want UNAUTHENTICATED", err)
			}
		}

		// Case 2: Role revocation mid-Consume returns PERMISSION_DENIED.
		{
			st := openConsume(roleTok)
			mustCatalogTx(t, admin, "REVOKE admin FROM ops_admin")
			synctest.Wait()
			_, err := st.Receive()
			_ = st.Close()
			if connect.CodeOf(err) != connect.CodePermissionDenied {
				t.Fatalf("revoked role Consume = %v, want PERMISSION_DENIED", err)
			}
		}

		// Case 3: Expiry via TestService.FreezeClock evicts Consume with UNAUTHENTICATED.
		{
			st := openConsume(expTok)
			if _, err := env.clk.Advance(10 * time.Minute); err != nil {
				t.Fatalf("Advance: %v", err)
			}
			if _, err := env.testClient(adminTok).FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{}); err != nil {
				t.Fatalf("FreezeClock: %v", err)
			}
			synctest.Wait()
			_, err := st.Receive()
			_ = st.Close()
			if connect.CodeOf(err) != connect.CodeUnauthenticated {
				t.Fatalf("expired Consume after FreezeClock = %v, want UNAUTHENTICATED", err)
			}
		}
	})
}

func makeSelfSignedCert(t *testing.T, cn string, notAfter time.Time) (certPEM, keyPEM []byte, cert *x509.Certificate) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    (clock.Real{}).WallNow().Time().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), parsed
}

func TestTLSH2ConnectJSONAndHotReload(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	expA := (clock.Real{}).WallNow().Time().Add(24 * time.Hour).Truncate(time.Second)
	expB := (clock.Real{}).WallNow().Time().Add(48 * time.Hour).Truncate(time.Second)
	certA, keyA, parsedA := makeSelfSignedCert(t, "cert-a", expA)
	certB, keyB, parsedB := makeSelfSignedCert(t, "cert-b", expB)
	if err := os.WriteFile(certPath, certA, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyA, 0o600); err != nil {
		t.Fatal(err)
	}
	adminTok, _ := newCanonicalToken(t)
	var logBuf bytes.Buffer
	logger := logging.New(&logBuf, slog.LevelInfo)
	h := halt.New(logger, func(int) {})
	clk := clock.Real{}
	reloader, err := tlsreload.Open(vfs.OS{}, certPath, keyPath, logger)
	if err != nil {
		t.Fatal(err)
	}
	sessions := session.New(clk)
	reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	d := server.Deps{
		Config:   config.Config{Listen: "127.0.0.1:0", DataDir: filepath.Join(dir, "data"), InMemory: true, Auth: true, TLSCert: certPath, TLSKey: keyPath},
		Logger:   logger,
		Clock:    clk,
		Halt:     h,
		TLS:      reloader,
		Sessions: sessions,
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New(d, reg)
	srv.Start(ln)
	ctx, cancel := context.WithCancel(t.Context())
	ex := backgroundtest.New(t, clk)
	n, err := openNode(ctx, d, vfs.OS{}, reg, ex, nil)
	if err != nil {
		cancel()
		_ = srv.Close()
		t.Fatal(err)
	}
	n.RegisterCatalogObserver(sessions)
	lead, err := n.Lead(ctx)
	if err != nil {
		cancel()
		_ = n.Close(context.WithoutCancel(ctx), false)
		_ = srv.Close()
		t.Fatal(err)
	}
	if err := n.BootstrapAdmin(ctx, opt.Some(mustParseToken(t, adminTok))); err != nil {
		cancel()
		_ = n.Close(context.WithoutCancel(ctx), false)
		_ = srv.Close()
		t.Fatal(err)
	}
	if snap, ok := n.AuthSnapshot(); ok {
		sessions.SeedSnapshot(snap)
	}
	srv.Attach(lead, n.Delivery(), n, n, nil)
	srv.Serving(ctx, ln.Addr().String())
	defer func() {
		cancel()
		if err := srv.Close(); err != nil {
			t.Errorf("server close: %v", err)
		}
		if err := n.Close(context.WithoutCancel(ctx), false); err != nil {
			t.Errorf("node close: %v", err)
		}
	}()
	<-srv.Started()

	pool := func(cert *x509.Certificate) *x509.CertPool {
		p := x509.NewCertPool()
		p.AddCert(cert)
		return p
	}
	dialTLS := func(maxVer uint16, roots *x509.CertPool) (*tls.Conn, error) {
		return tls.Dial("tcp", ln.Addr().String(), &tls.Config{
			MaxVersion: maxVer,
			RootCAs:    roots,
			NextProtos: []string{"h2", "http/1.1"},
		})
	}

	// TLS 1.1 is refused.
	if c, err := dialTLS(tls.VersionTLS11, pool(parsedA)); err == nil {
		_ = c.Close()
		t.Fatal("TLS 1.1 connection succeeded")
	}
	// TLS 1.2 negotiates h2 with cert-a.
	c12, err := dialTLS(tls.VersionTLS12, pool(parsedA))
	if err != nil {
		t.Fatalf("TLS 1.2 dial: %v", err)
	}
	defer func() { _ = c12.Close() }()
	st := c12.ConnectionState()
	if st.Version != tls.VersionTLS12 || st.NegotiatedProtocol != "h2" || st.PeerCertificates[0].Subject.CommonName != "cert-a" {
		t.Fatalf("unexpected TLS 1.2 state: ver=%#x alpn=%q cn=%q", st.Version, st.NegotiatedProtocol, st.PeerCertificates[0].Subject.CommonName)
	}

	// Connect HTTP/JSON works over TLS 1.3 with h2/http1.1.
	roots := x509.NewCertPool()
	roots.AddCert(parsedA)
	roots.AddCert(parsedB)
	tr := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}, ForceAttemptHTTP2: true}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: authHeaderTransport{base: tr, token: adminTok}}
	jsonClient := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "https://"+ln.Addr().String(), connecthttp.WithProtoJSON())))
	if _, err := jsonClient.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("Connect HTTP/JSON over TLS 1.3: %v", err)
	}

	scrapeCertExpiry := func() int64 {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+ln.Addr().String()+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := hc.Do(req)
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
		}
		body, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		const prefix = `osmia_tls_certificate_expiry_timestamp_seconds{certificate="server"} `
		for line := range strings.SplitSeq(string(body), "\n") {
			if rest, ok := strings.CutPrefix(line, prefix); ok {
				v, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
				if err != nil {
					t.Fatalf("parse cert expiry %q: %v", rest, err)
				}
				return int64(v)
			}
		}
		t.Fatalf("metric %s not found in /metrics", prefix)
		return 0
	}
	if got := scrapeCertExpiry(); got != parsedA.NotAfter.Unix() {
		t.Fatalf("initial cert expiry gauge = %d, want %d", got, parsedA.NotAfter.Unix())
	}

	// Hot reload swaps certificate for new connections without dropping existing ones.
	if err := os.WriteFile(certPath, certB, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyB, 0o600); err != nil {
		t.Fatal(err)
	}
	if !reloader.Reload(t.Context()) {
		t.Fatal("Reload(cert-b) failed")
	}
	if got := scrapeCertExpiry(); got != parsedB.NotAfter.Unix() {
		t.Fatalf("reloaded cert expiry gauge = %d, want %d", got, parsedB.NotAfter.Unix())
	}
	cNew, err := dialTLS(tls.VersionTLS13, pool(parsedB))
	if err != nil {
		t.Fatalf("TLS 1.3 dial after reload: %v", err)
	}
	defer func() { _ = cNew.Close() }()
	if got := cNew.ConnectionState().PeerCertificates[0].Subject.CommonName; got != "cert-b" {
		t.Fatalf("reloaded cert CN = %q, want cert-b", got)
	}
	// Existing TLS 1.3 pooled client still succeeds.
	if _, err := jsonClient.GetServerInfo(t.Context(), &osmiav1.GetServerInfoRequest{}); err != nil {
		t.Fatalf("existing client after reload: %v", err)
	}
}

type writeHookResponseWriter struct {
	http.ResponseWriter
	onWrite func()
}

func (w *writeHookResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *writeHookResponseWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *writeHookResponseWriter) Write(p []byte) (int, error) {
	w.onWrite()
	return w.ResponseWriter.Write(p)
}

func TestTransactionCommittedNotOverwrittenByEvictionAndInFlightCommitReturnsUnknown(t *testing.T) {
	// Subtest A: Evicting the stream while writing the committed response must
	// still deliver committed (not UNAUTHENTICATED).
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		expTok, expHex := newCanonicalToken(t)
		var (
			armEvict atomic.Bool
			evicted  atomic.Bool
			envRef   atomic.Pointer[authBootEnv]
		)
		wrap := func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == osmiav1connect.DatabaseServiceTransactionProcedure {
					w = &writeHookResponseWriter{
						ResponseWriter: w,
						onWrite: func() {
							if armEvict.CompareAndSwap(true, false) {
								if env := envRef.Load(); env != nil {
									_, _ = env.clk.Advance(10 * time.Minute)
									env.sessions.ExpireAt(env.clk.WallNow())
									evicted.Store(true)
								}
							}
						},
					}
				}
				next.ServeHTTP(w, r)
			})
		}
		env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, filepath.Join(t.TempDir(), "postcommit"), wrap)
		envRef.Store(env)
		defer env.stop()

		admin := env.dbClient(adminTok)
		expAt := env.clk.WallNow().Time().Add(10 * time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"CREATE TOKEN exp_tok SET role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"'",
		)

		st, err := env.dbClient(expTok).Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			t.Fatal(err)
		}
		if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("begin = %v, %v", msg, err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (1)"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Receive(); err != nil {
			t.Fatalf("step 1 = %v", err)
		}
		armEvict.Store(true)
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
			t.Fatal(err)
		}
		msg, err := st.Receive()
		if err != nil || msg.GetCommitted() == nil {
			t.Fatalf("committed response after post-commit eviction = (%v, %v), want committed", msg, err)
		}
		if _, err := st.Receive(); !errors.Is(err, io.EOF) {
			t.Fatalf("stream tail after committed response = %v, want EOF", err)
		}
		_ = st.Close()
		if !evicted.Load() {
			t.Fatal("eviction hook did not fire during committed response write")
		}
		res := mustExecTx(t, admin, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "SELECT COUNT(*) FROM t"}}})
		if got := res.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value(); got != 1 {
			t.Fatalf("row count = %d, want 1", got)
		}
	})

	// Subtest B: Evicting the stream while Commit is in flight in the Journal
	// must return COMMIT_RESULT_UNKNOWN (not UNAUTHENTICATED).
	synctest.Test(t, func(t *testing.T) {
		adminTok, _ := newCanonicalToken(t)
		expTok, expHex := newCanonicalToken(t)
		syncFS := newSyncGateFS(vfs.NewMem())
		env := startAuthBootEnvFS(t, opt.Some(mustParseToken(t, adminTok)), false, "memdata", syncFS, nil)
		defer env.stop()

		admin := env.dbClient(adminTok)
		expAt := env.clk.WallNow().Time().Add(10 * time.Minute).UTC().Format(time.RFC3339)
		mustCatalogTx(t, admin,
			"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
			"CREATE TOKEN exp_tok SET role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"'",
		)

		st, err := env.dbClient(expTok).Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
			t.Fatal(err)
		}
		if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("begin = %v, %v", msg, err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (2)"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Receive(); err != nil {
			t.Fatalf("step 1 = %v", err)
		}

		entered, release := syncFS.arm()
		commitErrCh := make(chan error, 1)
		go func() {
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
				commitErrCh <- err
				return
			}
			_, rerr := st.Receive()
			commitErrCh <- rerr
		}()
		<-entered
		if _, err := env.clk.Advance(10 * time.Minute); err != nil {
			t.Fatal(err)
		}
		env.sessions.ExpireAt(env.clk.WallNow())
		synctest.Wait()
		commitErr := <-commitErrCh
		_ = st.Close()
		close(release)
		if got := connectErrorReason(t, commitErr); got != reasons.CommitResultUnknown.Reason() {
			t.Fatalf("evicted in-flight commit reason = %q, want %q (err=%v)", got, reasons.CommitResultUnknown.Reason(), commitErr)
		}
	})
}
