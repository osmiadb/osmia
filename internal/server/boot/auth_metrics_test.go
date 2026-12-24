package boot

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type snapshotLagAuth[S any] struct {
	*node.Node
	mu     sync.Mutex
	get    func() (S, bool)
	pinned bool
	stale  S
}

func newSnapshotLagAuth[S any](n *node.Node, get func() (S, bool)) *snapshotLagAuth[S] {
	return &snapshotLagAuth[S]{Node: n, get: get}
}

func (a *snapshotLagAuth[S]) AuthSnapshot() (S, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pinned {
		return a.stale, true
	}
	return a.get()
}

func (a *snapshotLagAuth[S]) pin() (S, bool) {
	s, ok := a.get()
	if !ok {
		var zero S
		return zero, false
	}
	a.mu.Lock()
	a.stale = s
	a.pinned = true
	a.mu.Unlock()
	return s, true
}

func scrapeAuthFailureCount(t *testing.T, reg *metrics.Registry, cause string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	prefix := `osmia_auth_failures_total{cause="` + cause + `"} `
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if rest, ok := strings.CutPrefix(line, prefix); ok {
			n, err := strconv.Atoi(rest)
			if err != nil {
				t.Fatalf("parse metric line %q: %v", line, err)
			}
			return n
		}
	}
	return 0
}

func TestPostInterceptorAuthFailureIncrementsMetric(t *testing.T) {
	t.Run("Transaction_token_expired", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			adminTok, _ := newCanonicalToken(t)
			expTok, expHex := newCanonicalToken(t)
			env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, "memdata", nil)
			defer env.stop()

			admin := env.dbClient(adminTok)
			expAt := env.clk.Now().Add(10 * time.Minute).UTC().Format(time.RFC3339)
			mustCatalogTx(t, admin,
				"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
				"CREATE TOKEN exp_tok WITH (role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"')",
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
			// Advance the clock after interceptor admission so expiry occurs
			// mid-transaction and Transaction records token_expired whether
			// session expiry or queryprocessor catches it first.
			if _, err := env.clk.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (2)"}}}); err != nil {
				t.Fatal(err)
			}
			_, rerr := st.Receive()
			_ = st.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("step 2 after expiry = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthFailureCount(t, env.reg, "token_expired"); got != 1 {
				t.Fatalf("token_expired = %d, want 1", got)
			}
		})
	})

	t.Run("lifted_RPCs_token_unknown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			adminTok, _ := newCanonicalToken(t)
			revTok, revHex := newCanonicalToken(t)
			var logBuf bytes.Buffer
			logger := logging.New(&logBuf, slog.LevelInfo)
			h := halt.New(logger, func(int) {})
			clk := clock.NewVirtual(clock.Real{})
			sessions := session.New(clk)
			d := server.Deps{
				Config: config.Config{
					Listen:   "127.0.0.1:0",
					DataDir:  "memdata",
					InMemory: true,
					Auth:     true,
				},
				Logger:   logger,
				Clock:    clk,
				Halt:     h,
				Sessions: sessions,
			}
			reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
			if err != nil {
				t.Fatalf("metrics.NewRegistry: %v", err)
			}
			ln := pipelistener.New()
			srv := server.New(d, reg)
			srv.Start(ln)
			ctx, cancel := context.WithCancel(t.Context())
			ex := backgroundtest.New(t, clk)
			sessions.Start(ex, func(err error) { _ = h.Stop(ctx, err) })
			n, err := openNode(ctx, d, vfs.OS{}, reg, ex, nil)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = srv.Close()
				t.Fatalf("openNode: %v", err)
			}
			lead, err := n.Lead(ctx)
			if err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatalf("Lead: %v", err)
			}
			if err := n.BootstrapAdmin(ctx, opt.Some(mustParseToken(t, adminTok))); err != nil {
				cancel()
				_ = sessions.Close()
				_ = n.Close(context.WithoutCancel(ctx), false)
				_ = srv.Close()
				t.Fatalf("BootstrapAdmin: %v", err)
			}
			lagAuth := newSnapshotLagAuth(n, n.AuthSnapshot)
			srv.Attach(lead, n.Delivery(), n, lagAuth, nil)
			done := make(chan error, 1)
			go func() {
				err := srv.Serve(ctx, n.Failed(), lead.StopWaiting)
				done <- srv.Finish(ctx, err, func(ok bool) error {
					return errors.Join(sessions.Close(), n.Close(context.WithoutCancel(ctx), ok))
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
			defer func() {
				tr.CloseIdleConnections()
				cancel()
				if err := <-done; err != nil {
					t.Errorf("Serve: %v", err)
				}
			}()
			clientFor := func(tok string) osmiav1connect.DatabaseServiceClient {
				return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
					&http.Client{Transport: authHeaderTransport{base: tr, token: tok}},
					"http://pipe",
					connecthttp.WithGRPC(),
				)))
			}

			admin := clientFor(adminTok)
			consTok, consHex := newCanonicalToken(t)
			mustCatalogTx(t, admin,
				"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
				"CREATE STREAM s (kind STRING)",
				"CREATE CONSUMER c ON s",
				"CREATE TOKEN rev_tok WITH (role = 'admin', sha256 = '"+revHex+"')",
				"CREATE TOKEN cons_tok WITH (role = 'admin', sha256 = '"+consHex+"')",
			)
			staleSnap, ok := lagAuth.pin()
			if !ok {
				t.Fatal("missing AuthSnapshot after creating rev_tok")
			}
			// Keep the server auth cache and session registry on staleSnap while
			// dropping rev_tok from the Meta catalog so all 6 lifted RPCs pass
			// the interceptor and fail inside queryprocessor with token_unknown.
			sessions.SeedSnapshot(staleSnap)
			mustCatalogTx(t, admin, "DROP TOKEN rev_tok")

			rev := clientFor(revTok)
			calls := []struct {
				name string
				call func() error
			}{
				{
					name: "ExecuteTx",
					call: func() error {
						_, err := rev.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
							Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (1)"}},
						})
						return err
					},
				},
				{
					name: "ExecuteCatalogTx",
					call: func() error {
						_, err := rev.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
							Statements: []*osmiav1.SqlStep{{Sql: "CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"}},
						})
						return err
					},
				},
				{
					name: "Query",
					call: func() error {
						st, err := rev.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT id FROM t"})
						if err != nil {
							return err
						}
						defer func() { _ = st.Close() }()
						_, err = st.Receive()
						return err
					},
				},
				{
					name: "Transaction",
					call: func() error {
						st, err := rev.Transaction(t.Context())
						if err != nil {
							return err
						}
						defer func() { _ = st.Close() }()
						if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
							return err
						}
						if msg, err := st.Receive(); err != nil || msg.GetBegun() == nil {
							return err
						}
						if err := st.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (2)"}}}); err != nil {
							return err
						}
						_, err = st.Receive()
						return err
					},
				},
				{
					name: "StartJob",
					call: func() error {
						_, err := rev.StartJob(t.Context(), &osmiav1.StartJobRequest{Sql: "START JOB DELETE FROM t"})
						return err
					},
				},
				{
					name: "ControlJob",
					call: func() error {
						_, err := rev.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "PAUSE JOB 'j'"})
						return err
					},
				},
				{
					name: "Control",
					call: func() error {
						_, err := rev.Control(t.Context(), &osmiav1.ControlRequest{Sql: "PAUSE CONSUMER c"})
						return err
					},
				},
				{
					name: "Extend",
					call: func() error {
						_, err := rev.Extend(t.Context(), &osmiav1.ExtendRequest{
							Receipt: "bad",
							Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "c"},
						})
						return err
					},
				},
			}
			for _, tc := range calls {
				before := scrapeAuthFailureCount(t, reg, "token_unknown")
				err := tc.call()
				if connect.CodeOf(err) != connect.CodeUnauthenticated {
					t.Errorf("%s = %v, want UNAUTHENTICATED", tc.name, err)
				}
				if got := scrapeAuthFailureCount(t, reg, "token_unknown"); got != before+1 {
					t.Errorf("%s: token_unknown = %d, want %d", tc.name, got, before+1)
				}
			}

			// Active Consume stream evicted via session.Registry calls w.Fail
			// (detaching the subscription before Consume returns) and increments
			// token_unknown by exactly 1.
			consClient := clientFor(consTok)
			st, err := consClient.Consume(t.Context())
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			defer func() { _ = st.Close() }()
			if err := st.Send(&osmiav1.ConsumeRequest{
				Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
			}); err != nil {
				t.Fatalf("Send SubscribeInit: %v", err)
			}
			subMsg, err := st.Receive()
			if err != nil || subMsg.GetSubscribed() == nil {
				t.Fatalf("SubscribeResult = (%v, %v), want subscribed", subMsg, err)
			}
			if got := n.Delivery().SubscriptionCount(); got != 1 {
				t.Fatalf("SubscriptionCount after SubscribeResult = %d, want 1", got)
			}
			mustCatalogTx(t, admin, "DROP TOKEN cons_tok")
			freshSnap, ok := n.AuthSnapshot()
			if !ok {
				t.Fatal("missing AuthSnapshot after DROP TOKEN cons_tok")
			}
			beforeConsume := scrapeAuthFailureCount(t, reg, "token_unknown")
			sessions.OnCatalogApplied(freshSnap, 99999, clk.Now())
			if got := n.Delivery().SubscriptionCount(); got != 0 {
				t.Fatalf("SubscriptionCount immediately after session eviction = %d, want 0 (eviction must call w.Fail)", got)
			}
			_, rerr := st.Receive()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("evicted Consume = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthFailureCount(t, reg, "token_unknown"); got != beforeConsume+1 {
				t.Fatalf("Consume eviction: token_unknown = %d, want %d", got, beforeConsume+1)
			}
		})
	})

	t.Run("Watch_deleted_and_expired_token_single_count", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			adminTok, _ := newCanonicalToken(t)
			delEvictTok, delEvictHex := newCanonicalToken(t)
			delCheckTok, delCheckHex := newCanonicalToken(t)
			expTok, expHex := newCanonicalToken(t)
			env := startAuthBootEnv(t, opt.Some(mustParseToken(t, adminTok)), true, "memdata", nil)
			defer env.stop()

			admin := env.dbClient(adminTok)
			expAt := env.clk.Now().Add(10 * time.Minute).UTC().Format(time.RFC3339)
			mustCatalogTx(t, admin,
				"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
				"CREATE TOKEN del_evict_tok WITH (role = 'admin', sha256 = '"+delEvictHex+"')",
				"CREATE TOKEN del_check_tok WITH (role = 'admin', sha256 = '"+delCheckHex+"')",
				"CREATE TOKEN exp_watch_tok WITH (role = 'admin', sha256 = '"+expHex+"', expires_at = '"+expAt+"')",
			)

			// 1. Deleted token caught by session eviction on active Watch -> delta == 1.
			stDelEvict, err := env.dbClient(delEvictTok).Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT id FROM t"})
			if err != nil {
				t.Fatalf("Watch del_evict_tok: %v", err)
			}
			defer func() { _ = stDelEvict.Close() }()
			if msg, err := stDelEvict.Receive(); err != nil || msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("del_evict_tok initial = (%v, %v), want WATCHING", msg, err)
			}
			beforeDelEvict := scrapeAuthFailureCount(t, env.reg, "token_unknown")
			mustCatalogTx(t, admin, "DROP TOKEN del_evict_tok")
			if _, rerr := stDelEvict.Receive(); connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("evicted Watch err = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthFailureCount(t, env.reg, "token_unknown"); got != beforeDelEvict+1 {
				t.Fatalf("Watch deleted token eviction: token_unknown = %d, want %d", got, beforeDelEvict+1)
			}

			// 2. Expired token on active Watch (caught by CheckLiveAuth on wake/send) -> delta == 1.
			stExp, err := env.dbClient(expTok).Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT id FROM t"})
			if err != nil {
				t.Fatalf("Watch exp_watch_tok: %v", err)
			}
			defer func() { _ = stExp.Close() }()
			if msg, err := stExp.Receive(); err != nil || msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("exp_watch_tok initial = (%v, %v), want WATCHING", msg, err)
			}
			beforeExp := scrapeAuthFailureCount(t, env.reg, "token_expired")
			if _, err := env.clk.Advance(10 * time.Minute); err != nil {
				t.Fatal(err)
			}
			if _, err := admin.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (1)"}},
			}); err != nil {
				t.Fatal(err)
			}
			if _, rerr := stExp.Receive(); connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("expired Watch err = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthFailureCount(t, env.reg, "token_expired"); got != beforeExp+1 {
				t.Fatalf("Watch expired token: token_expired = %d, want %d", got, beforeExp+1)
			}

			// 3. Deleted token caught before session eviction (via pre-send live recheck) -> delta == 1.
			// Use a server where sessions is not registered as a catalog observer so
			// DROP TOKEN leaves session.Registry un-evicted, then wake the Watch with a
			// row update to force emitWatchChanged's pre-send recheck to run first.
			var logBuf3 bytes.Buffer
			logger3 := logging.New(&logBuf3, slog.LevelInfo)
			h3 := halt.New(logger3, func(int) {})
			clk3 := clock.NewVirtual(clock.Real{})
			sessions3 := session.New(clk3)
			d3 := server.Deps{
				Config: config.Config{
					Listen:   "127.0.0.1:0",
					DataDir:  "memdata",
					InMemory: true,
					Auth:     true,
				},
				Logger:   logger3,
				Clock:    clk3,
				Halt:     h3,
				Sessions: sessions3,
			}
			reg3, err := metrics.NewRegistry(d3.Logger.WriteFailures, d3.MemoryLimit)
			if err != nil {
				t.Fatalf("metrics.NewRegistry: %v", err)
			}
			ln3 := pipelistener.New()
			srv3 := server.New(d3, reg3)
			srv3.Start(ln3)
			ctx3, cancel3 := context.WithCancel(t.Context())
			ex3 := backgroundtest.New(t, clk3)
			sessions3.Start(ex3, func(err error) { _ = h3.Stop(ctx3, err) })
			n3, err := openNode(ctx3, d3, vfs.OS{}, reg3, ex3, nil)
			if err != nil {
				cancel3()
				_ = sessions3.Close()
				_ = srv3.Close()
				t.Fatalf("openNode: %v", err)
			}
			lead3, err := n3.Lead(ctx3)
			if err != nil {
				cancel3()
				_ = sessions3.Close()
				_ = n3.Close(context.WithoutCancel(ctx3), false)
				_ = srv3.Close()
				t.Fatalf("Lead: %v", err)
			}
			adminTok3, _ := newCanonicalToken(t)
			if err := n3.BootstrapAdmin(ctx3, opt.Some(mustParseToken(t, adminTok3))); err != nil {
				cancel3()
				_ = sessions3.Close()
				_ = n3.Close(context.WithoutCancel(ctx3), false)
				_ = srv3.Close()
				t.Fatalf("BootstrapAdmin: %v", err)
			}
			if snap3, ok := n3.AuthSnapshot(); ok {
				sessions3.SeedSnapshot(snap3)
			}
			srv3.Attach(lead3, n3.Delivery(), n3, n3, nil)
			done3 := make(chan error, 1)
			go func() {
				err := srv3.Serve(ctx3, n3.Failed(), lead3.StopWaiting)
				done3 <- srv3.Finish(ctx3, err, func(ok bool) error {
					return errors.Join(sessions3.Close(), n3.Close(context.WithoutCancel(ctx3), ok))
				})
			}()
			<-srv3.Started()

			var h23 http.Protocols
			h23.SetUnencryptedHTTP2(true)
			tr3 := &http.Transport{
				Protocols: &h23,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return ln3.Dial(ctx)
				},
			}
			defer func() {
				tr3.CloseIdleConnections()
				cancel3()
				if err := <-done3; err != nil {
					t.Errorf("Serve3: %v", err)
				}
			}()
			client3 := func(tok string) osmiav1connect.DatabaseServiceClient {
				return osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
					&http.Client{Transport: authHeaderTransport{base: tr3, token: tok}},
					"http://pipe",
					connecthttp.WithGRPC(),
				)))
			}
			admin3 := client3(adminTok3)
			mustCatalogTx(t, admin3,
				"CREATE TABLE t (id INT64, PRIMARY KEY (id))",
				"CREATE TOKEN del_check_tok WITH (role = 'admin', sha256 = '"+delCheckHex+"')",
			)
			if snap3, ok := n3.AuthSnapshot(); ok {
				sessions3.SeedSnapshot(snap3)
			}
			stDelCheck, err := client3(delCheckTok).Watch(t.Context(), &osmiav1.WatchRequest{Sql: "SELECT id FROM t"})
			if err != nil {
				t.Fatalf("Watch del_check_tok: %v", err)
			}
			defer func() { _ = stDelCheck.Close() }()
			if msg, err := stDelCheck.Receive(); err != nil || msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
				t.Fatalf("del_check_tok initial = (%v, %v), want WATCHING", msg, err)
			}
			beforeDelCheck := scrapeAuthFailureCount(t, reg3, "token_unknown")
			mustCatalogTx(t, admin3, "DROP TOKEN del_check_tok")
			synctest.Wait()
			// Confirm session eviction has NOT run yet: Watch remains active.
			rec3 := httptest.NewRecorder()
			reg3.Handler().ServeHTTP(rec3, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			activeFound := false
			for line := range strings.SplitSeq(rec3.Body.String(), "\n") {
				if strings.HasPrefix(line, "osmia_watches_active{") && strings.HasSuffix(line, " 1") {
					activeFound = true
				}
			}
			if !activeFound {
				t.Fatalf("expected Watch to remain active before row update (session eviction must not have run):\n%s", rec3.Body.String())
			}
			// Wake the Watch via a row update so emitWatchChanged runs its pre-send recheck first.
			if _, err := admin3.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id) VALUES (1)"}},
			}); err != nil {
				t.Fatal(err)
			}
			if _, rerr := stDelCheck.Receive(); connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("del_check_tok Watch err = %v, want UNAUTHENTICATED", rerr)
			}
			if got := scrapeAuthFailureCount(t, reg3, "token_unknown"); got != beforeDelCheck+1 {
				t.Fatalf("Watch pre-send recheck deleted token: token_unknown = %d, want %d", got, beforeDelCheck+1)
			}
			// Delivering the catalog update to session.Registry afterwards must not double-count.
			if freshSnap3, ok := n3.AuthSnapshot(); ok {
				sessions3.OnCatalogApplied(freshSnap3, 99999, clk3.Now())
			}
			if got := scrapeAuthFailureCount(t, reg3, "token_unknown"); got != beforeDelCheck+1 {
				t.Fatalf("Watch pre-send recheck after late session eviction: token_unknown = %d, want %d", got, beforeDelCheck+1)
			}
		})
	})
}
