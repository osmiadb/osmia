package boot

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

// flowStallConn wraps a client-side net.Conn and optionally pauses Read calls
// while paused is armed. Close unblocks any paused Read cleanly.
type flowStallConn struct {
	net.Conn
	mu        sync.Mutex
	paused    bool
	closed    bool
	resume    chan struct{}
	bytesRead int
}

func newFlowStallConn(c net.Conn) *flowStallConn {
	return &flowStallConn{Conn: c}
}

func (c *flowStallConn) PauseReads() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.paused {
		return
	}
	c.paused = true
	c.resume = make(chan struct{})
}

func (c *flowStallConn) ResumeReads() {
	c.mu.Lock()
	ch := c.resume
	c.paused = false
	c.resume = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (c *flowStallConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	ch := c.resume
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	if ch != nil {
		<-ch
	}
	n, err := c.Conn.Read(p)
	c.mu.Lock()
	c.bytesRead += n
	c.mu.Unlock()
	return n, err
}

func (c *flowStallConn) Close() error {
	c.mu.Lock()
	c.closed = true
	ch := c.resume
	c.paused = false
	c.resume = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
	return c.Conn.Close()
}

// newBackpressureClient returns a DatabaseServiceClient over an unencrypted
// HTTP/2 transport with a 64 KiB stream and connection receive window, plus a
// function returning the last dialed flowStallConn.
func newBackpressureClient(ln *pipelistener.Listener) (osmiav1connect.DatabaseServiceClient, *http.Transport, func() *flowStallConn) {
	var mu sync.Mutex
	var last *flowStallConn
	var h2 http.Protocols
	h2.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols: &h2,
		HTTP2: &http.HTTP2Config{
			MaxReceiveBufferPerConnection: 64 << 10,
			MaxReceiveBufferPerStream:     64 << 10,
		},
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			c, err := ln.Dial(ctx)
			if err != nil {
				return nil, err
			}
			fc := newFlowStallConn(c)
			mu.Lock()
			last = fc
			mu.Unlock()
			return fc, nil
		},
	}
	client := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
		&http.Client{Transport: tr},
		"http://pipe",
		connecthttp.WithGRPC(),
	)))
	return client, tr, func() *flowStallConn {
		mu.Lock()
		defer mu.Unlock()
		return last
	}
}

// incompressibleEmits returns count EMIT steps with incompressible 64 KiB
// payloads so Connect/gRPC compression cannot shrink them below the 64 KiB
// HTTP/2 flow-control window.
func incompressibleEmits(seed uint64, stream string, count int) []*osmiav1.SqlStep {
	rng := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	emits := make([]*osmiav1.SqlStep, count)
	for i := range emits {
		payload := make([]byte, 64<<10)
		for j := 0; j < len(payload); j += 8 {
			v := rng.Uint64()
			payload[j] = byte(v)
			payload[j+1] = byte(v >> 8)
			payload[j+2] = byte(v >> 16)
			payload[j+3] = byte(v >> 24)
			payload[j+4] = byte(v >> 32)
			payload[j+5] = byte(v >> 40)
			payload[j+6] = byte(v >> 48)
			payload[j+7] = byte(v >> 56)
		}
		emits[i] = &osmiav1.SqlStep{
			Sql:    "EMIT INTO " + stream + " (kind, payload) VALUES ('ev', $payload)",
			Params: map[string]*osmiav1.Value{"payload": {Kind: &osmiav1.Value_BytesValue{BytesValue: payload}}},
		}
	}
	return emits
}

// TestSIGTERMUnblocksBackpressuredConsumeAtOnce proves that a Consume stream
// blocked inside HTTP/2 flow control (because its client exhausted the
// 64 KiB stream flow-control window without reading) unblocks immediately on
// SIGTERM instead of stalling shutdown for 25 seconds.
func TestSIGTERMUnblocksBackpressuredConsumeAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		// Emit 4 events of 64 KiB incompressible bytes (256 KiB >> 64 KiB HTTP/2 window).
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Steps: incompressibleEmits(1, "s", 4)})

		bpClient, bpTr, getConn := newBackpressureClient(env.ln)
		defer bpTr.CloseIdleConnections()

		stream, err := bpClient.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 4}},
		}); err != nil {
			t.Fatalf("send PullCredit: %v", err)
		}
		// The dispatcher of c gives the events to the stream. Never call
		// stream.Receive(): wait until the 64 KiB window saturates and the
		// server's Consume handler blocks inside http2 flow control.
		env.runBackground()
		fc := getConn()
		fc.mu.Lock()
		br := fc.bytesRead
		fc.mu.Unlock()
		if br < 64<<10 {
			t.Fatalf("client read only %d bytes, expected >= 64 KiB to saturate HTTP/2 window", br)
		}

		stopStart := clock.Real{}.MonoNow()
		err = env.stop()
		elapsed := clock.Real{}.MonoNow().Sub(stopStart)
		if err != nil {
			t.Fatalf("SIGTERM stop returned %v, want nil", err)
		}
		// net/http.Server.Shutdown polls active connections starting at a 1ms
		// backoff interval after GOAWAY, so an immediate unblock finishes in
		// ~1ms virtual time (whereas a stalled Consume blocks for the full
		// 25s stopWait() deadline).
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("SIGTERM drain took %v virtual time with backpressured Consume, want immediate unblock (<100ms)", elapsed)
		}
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *env.codes)
		}
	})
}

// TestDropConsumerUnblocksBackpressuredLoopbackConsume proves that with auth
// disabled, DROP CONSUMER evicts a loopback Consume stream blocked inside
// HTTP/2 flow control so the handler exits and releases its MaxConsumeStreams
// slot without waiting for the client to read or disconnect.
func TestDropConsumerUnblocksBackpressuredLoopbackConsume(t *testing.T) {
	runDropConsumerUnblocksBackpressuredLoopbackConsume(t)
}

func runDropConsumerUnblocksBackpressuredLoopbackConsume(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		env := startTestServerWith(t, nil, func(d *server.Deps) { d.MaxConsumeStreams = 1 }, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client,
			"CREATE STREAM s (kind STRING, payload BYTES)",
			"CREATE CONSUMER c ON s",
			"CREATE CONSUMER c2 ON s",
		)
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Steps: incompressibleEmits(1, "s", 4)})

		bpClient, bpTr, getConn := newBackpressureClient(env.ln)
		defer bpTr.CloseIdleConnections()

		stream, err := bpClient.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 4}},
		}); err != nil {
			t.Fatalf("send PullCredit: %v", err)
		}
		env.runBackground()
		fc := getConn()
		fc.mu.Lock()
		br := fc.bytesRead
		fc.mu.Unlock()
		if br < 64<<10 {
			t.Fatalf("client read only %d bytes, expected >= 64 KiB to saturate HTTP/2 window", br)
		}
		if got := scrapeMetric(t, env, "osmia_consume_streams_active"); got != "osmia_consume_streams_active 1" {
			t.Fatalf("before DROP CONSUMER /metrics has %q, want 1", got)
		}

		// Never call stream.Receive(): DROP CONSUMER must evict the flow-stalled
		// loopback stream once EvictWriteGrace elapses so the handler terminates
		// and frees its slot.
		mustCatalogTx(t, env.client, "DROP CONSUMER c")
		env.runBackground()
		sleepBubble(server.EvictWriteGrace())
		synctest.Wait()

		if got := scrapeMetric(t, env, "osmia_consume_streams_active"); got != "osmia_consume_streams_active 0" {
			t.Fatalf("after DROP CONSUMER /metrics has %q, want 0", got)
		}
		stream2, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume(c2) after DROP CONSUMER: %v", err)
		}
		defer func() { _ = stream2.Close() }()
		if err := stream2.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c2"}},
		}); err != nil {
			t.Fatalf("send SubscribeInit(c2): %v", err)
		}
		res, err := stream2.Receive()
		if err != nil || res.GetSubscribed() == nil {
			t.Fatalf("SubscribeResult(c2) after DROP CONSUMER = (%v, %v), want subscribed", res, err)
		}
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *env.codes)
		}
	})
}

// TestSIGTERMUnblocksSubscribeResultSendAtOnce proves that a Consume stream
// blocked inside stream.Send(SubscribeResult) due to an exhausted shared
// HTTP/2 connection flow-control window unblocks immediately on SIGTERM
// instead of stalling shutdown for 25 seconds.
func TestSIGTERMUnblocksSubscribeResultSendAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		// Emit 4 events of 64 KiB incompressible bytes (256 KiB).
		// Go's HTTP/2 transport initializes the connection receive window to
		// MaxReceiveBufferPerConnection + initialWindowSize (65536 + 65535 =
		// 131071 bytes), so two filler streams with 64 KiB stream windows are
		// needed to exhaust the shared connection send window to 0 bytes.
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{Steps: incompressibleEmits(3, "s", 4)})

		bpClient, bpTr, getConn := newBackpressureClient(env.ln)
		defer bpTr.CloseIdleConnections()

		var fc *flowStallConn
		for i := range 2 {
			filler, err := bpClient.Consume(t.Context())
			if err != nil {
				t.Fatalf("open filler stream %d: %v", i+1, err)
			}
			defer func() { _ = filler.Close() }()
			if err := filler.Send(&osmiav1.ConsumeRequest{
				Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
			}); err != nil {
				t.Fatalf("filler stream %d SubscribeInit: %v", i+1, err)
			}
			if err := filler.Send(&osmiav1.ConsumeRequest{
				Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 2}},
			}); err != nil {
				t.Fatalf("filler stream %d PullCredit: %v", i+1, err)
			}
			env.runBackground()
			cur := getConn()
			if i == 0 {
				fc = cur
			} else if cur != fc {
				t.Fatalf("filler stream %d opened a separate HTTP/2 connection, want shared connection", i+1)
			}
		}
		fc.mu.Lock()
		br := fc.bytesRead
		fc.mu.Unlock()
		if br < 128<<10 {
			t.Fatalf("client read only %d bytes across filler streams, expected >= 128 KiB to exhaust HTTP/2 connection window", br)
		}

		// Target stream shares the same HTTP/2 connection (0-byte send window)
		// and sends only SubscribeInit so the server blocks inside
		// stream.Send(SubscribeResult) with req.sending == true.
		target, err := bpClient.Consume(t.Context())
		if err != nil {
			t.Fatalf("open target stream: %v", err)
		}
		defer func() { _ = target.Close() }()
		if err := target.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatalf("target stream SubscribeInit: %v", err)
		}
		synctest.Wait()
		if cur := getConn(); cur != fc {
			t.Fatalf("target stream opened a separate HTTP/2 connection, want shared connection")
		}

		stopStart := clock.Real{}.MonoNow()
		err = env.stop()
		elapsed := clock.Real{}.MonoNow().Sub(stopStart)
		if err != nil {
			t.Fatalf("SIGTERM stop returned %v, want nil", err)
		}
		if elapsed >= 100*time.Millisecond {
			t.Fatalf("SIGTERM drain took %v virtual time with SubscribeResult send blocked in HTTP/2 flow control, want immediate unblock (<100ms)", elapsed)
		}
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *env.codes)
		}
	})
}

// TestSIGTERMFullDrainAndStopWaitingRace runs simultaneously across
// T=0s -> +3s -> +25s (StopWaiting):
//   - an in-flight completing interactive transaction (+3s),
//   - an abandoned interactive transaction,
//   - a flow-stalled Consume stream (64 KiB window exhausted),
//   - a VFS-sync-stalled commit (getting COMMIT_RESULT_UNKNOWN at +25s), and
//   - active background work: before SIGTERM, the dispatcher of the
//     Consumer fills the stream, and the removal of the expired records
//     runs; while the server drains, at +3s, the pass of the transitions
//     makes the scheduled event visible,
//
// proving zero false Halter.Stop, zero snapshot/goroutine leaks, and clean
// post-restart durability.
func TestSIGTERMFullDrainAndStopWaitingRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		env := startTestServer(t, mem)
		defer func() {
			if !env.closed {
				_ = env.stop()
			}
		}()

		mustCatalogTx(t, env.client, "CREATE TABLE t (id INT64, PRIMARY KEY (id))", "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")
		// Seed an expired idempotency key, a scheduled event (for the transitions),
		// and 4 x 64 KiB incompressible events (to saturate the 64 KiB Consume HTTP/2 window).
		mustExecTx(t, env.client, &osmiav1.ExecuteTxRequest{
			IdempotencyKey: "k-expire",
			IdempotencyTtl: durationpb.New(time.Second),
			Steps:          append([]*osmiav1.SqlStep{{Sql: "EMIT INTO s (kind, payload) VALUES ('sched', X'01') VISIBLE AFTER 2s"}}, incompressibleEmits(2, "s", 4)...),
		})

		// 1. In-flight completing interactive tx (commits row 100 at T=+3s).
		txComplete, err := env.client.Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = txComplete.Close() }()
		if err := txComplete.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}},
		}); err != nil {
			t.Fatal(err)
		}
		if msg, err := txComplete.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("txComplete begin = %v, %v", msg, err)
		}
		if err := txComplete.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (100)"}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := txComplete.Receive(); err != nil {
			t.Fatalf("txComplete execute = %v", err)
		}

		// 2. Abandoned interactive tx (inserts row 200, never commits).
		txAbandoned, err := env.client.Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = txAbandoned.Close() }()
		if err := txAbandoned.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}},
		}); err != nil {
			t.Fatal(err)
		}
		if msg, err := txAbandoned.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("txAbandoned begin = %v, %v", msg, err)
		}
		if err := txAbandoned.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (200)"}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := txAbandoned.Receive(); err != nil {
			t.Fatalf("txAbandoned execute = %v", err)
		}

		// 3. Flow-stalled Consume stream (64 KiB window exhausted).
		bpClient, bpTr, getConn := newBackpressureClient(env.ln)
		defer bpTr.CloseIdleConnections()
		consumeStream, err := bpClient.Consume(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = consumeStream.Close() }()
		if err := consumeStream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := consumeStream.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 4}},
		}); err != nil {
			t.Fatal(err)
		}

		// 4. VFS-sync-stalled commit (inserts row 300; commits into armed WAL Sync at T=+3s).
		txStalled, err := env.client.Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = txStalled.Close() }()
		if err := txStalled.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}},
		}); err != nil {
			t.Fatal(err)
		}
		if msg, err := txStalled.Receive(); err != nil || msg.GetBegun() == nil {
			t.Fatalf("txStalled begin = %v, %v", msg, err)
		}
		if err := txStalled.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Execute{Execute: &osmiav1.SqlStep{Sql: "INSERT INTO t (id) VALUES (300)"}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := txStalled.Receive(); err != nil {
			t.Fatalf("txStalled execute = %v", err)
		}
		// The dispatcher of c fills the window of the Consume stream.
		env.runBackground()
		fc := getConn()
		fc.mu.Lock()
		br := fc.bytesRead
		fc.mu.Unlock()
		if br < 64<<10 {
			t.Fatalf("the Consume stream read only %d bytes before SIGTERM, want >= 64 KiB to saturate its HTTP/2 window", br)
		}

		// T = 0s: Trigger SIGTERM (cancel serve context).
		env.cancel()
		synctest.Wait()

		// New RPC after SIGTERM is refused immediately with LEADER_UNAVAILABLE.
		_, refusedErr := env.client.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
		})
		if got := connectErrorReason(t, refusedErr); got != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("new RPC after SIGTERM reason = %q, want %q", got, reasons.LeaderUnavailable.Reason())
		}

		// T = +3s: The background work runs while the server drains.
		sleepBubble(3 * time.Second)
		if ran := env.runBackground(); ran["stream transitions"] == 0 {
			t.Fatalf("no step of the transitions ran while the server drained: %v", ran)
		}
		// Complete txComplete cleanly, then arm WAL Sync stall and commit txStalled.
		if err := txComplete.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
		}); err != nil {
			t.Fatalf("txComplete send commit: %v", err)
		}
		if msg, err := txComplete.Receive(); err != nil || msg.GetCommitted() == nil {
			t.Fatalf("txComplete commit = %v, %v", msg, err)
		}

		entered, release := env.fs.arm()
		stalledErrCh := make(chan error, 1)
		go func() {
			if err := txStalled.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
			}); err != nil {
				stalledErrCh <- err
				return
			}
			_, err := txStalled.Receive()
			stalledErrCh <- err
		}()
		<-entered

		// T = +25s: Advance remaining 22s so stopWait() expires and StopWaiting() fires.
		sleepBubble(22 * time.Second)
		synctest.Wait()

		// txStalled must receive COMMIT_RESULT_UNKNOWN once StopWaiting() runs.
		stalledErr := <-stalledErrCh
		if got := connectErrorReason(t, stalledErr); got != reasons.CommitResultUnknown.Reason() {
			t.Fatalf("stalled commit reason = %q, want %q (err=%v)", got, reasons.CommitResultUnknown.Reason(), stalledErr)
		}
		// Abandoned interactive tx must fail on server shutdown.
		if err := txAbandoned.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
		}); err == nil {
			if _, rerr := txAbandoned.Receive(); rerr == nil {
				t.Fatal("abandoned interactive tx unexpectedly committed after SIGTERM limit")
			}
		}

		// Release the stalled WAL sync so node.Close finishes WAL flush & checkpoint.
		close(release)
		env.closed = true
		if err := <-env.done; err != nil {
			t.Fatalf("server drain & close = %v, want nil", err)
		}
		env.tr.CloseIdleConnections()
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes during SIGTERM drain: %v\nlog:\n%s", *env.codes, env.logBuf.String())
		}

		// Post-restart durability verification on the same VFS.
		env2 := startTestServer(t, mem)
		defer func() {
			if err := env2.stop(); err != nil {
				t.Errorf("stop restarted server: %v", err)
			}
		}()
		res := mustExecTx(t, env2.client, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT id FROM t ORDER BY id"}},
		})
		rows := res.GetResults()[0].GetRows().GetRows()
		var gotIDs []int64
		for _, row := range rows {
			gotIDs = append(gotIDs, row.GetValues()[0].GetInt64Value())
		}
		// Row 100 (completed at +3s) and Row 300 (WAL sync completed before close)
		// are durable; Row 200 (abandoned interactive) was rolled back.
		if len(gotIDs) != 2 || gotIDs[0] != 100 || gotIDs[1] != 300 {
			t.Fatalf("post-restart rows = %v, want [100 300]", gotIDs)
		}
		if len(*env2.codes) != 0 {
			t.Fatalf("restarted server Halter codes = %v, want none", *env2.codes)
		}
	})
}

// Verify flowStallConn pauses and resumes reads cleanly without leaking.
func TestFlowStallConnPauseResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer func() { _ = c2.Close() }()
		fc := newFlowStallConn(c1)
		defer func() { _ = fc.Close() }()

		fc.PauseReads()
		got := make(chan []byte, 1)
		go func() {
			buf := make([]byte, 8)
			n, err := fc.Read(buf)
			if err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("Read: %v", err)
			}
			got <- buf[:n]
		}()
		writeDone := make(chan error, 1)
		go func() {
			_, err := c2.Write([]byte("hello"))
			writeDone <- err
		}()
		synctest.Wait()
		if len(got) != 0 || len(writeDone) != 0 {
			t.Fatal("Read/Write completed while flowStallConn was paused")
		}
		fc.ResumeReads()
		if err := <-writeDone; err != nil {
			t.Fatalf("Write: %v", err)
		}
		if b := <-got; string(b) != "hello" {
			t.Fatalf("Read = %q, want %q", b, "hello")
		}
	})
}

// TestSIGTERMEndsPreInitAndIdleConsumeWithLeaderUnavailable verifies that
// Consume streams not currently inside stream.Send — both a pre-SubscribeInit
// stream (headers flushed, no message sent) and an idle subscribed stream
// waiting in Worker.Next — end cleanly with LEADER_UNAVAILABLE on SIGTERM
// (their write deadlines are not expired prematurely).
func TestSIGTERMEndsPreInitAndIdleConsumeWithLeaderUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := startTestServer(t, nil)
		defer func() {
			if err := env.stop(); err != nil {
				t.Errorf("stop server: %v", err)
			}
		}()

		mustCatalogTx(t, env.client, "CREATE STREAM s (kind STRING, payload BYTES)", "CREATE CONSUMER c ON s")

		// (a) Pre-SubscribeInit Consume stream: headers flushed, no message sent.
		preInit, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("open pre-init Consume: %v", err)
		}
		defer func() { _ = preInit.Close() }()
		if err := preInit.SendHeaders(); err != nil {
			t.Fatalf("pre-init SendHeaders: %v", err)
		}
		preInitErrCh := make(chan error, 1)
		go func() {
			_, rerr := preInit.Receive()
			preInitErrCh <- rerr
		}()

		// (b) Idle subscribed Consume stream waiting in Worker.Next with credit.
		idle, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("open idle Consume: %v", err)
		}
		defer func() { _ = idle.Close() }()
		if err := idle.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatalf("idle SubscribeInit: %v", err)
		}
		if res, rerr := idle.Receive(); rerr != nil || res.GetSubscribed() == nil || res.GetSubscribed().GetTarget() != "public.c" || res.GetSubscribed().GetMaxDeliver() != 20 {
			t.Fatalf("idle SubscribeResult = %v, %v, want public.c max_deliver=20", res, rerr)
		}
		if err := idle.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}},
		}); err != nil {
			t.Fatalf("idle PullCredit: %v", err)
		}
		idleErrCh := make(chan error, 1)
		go func() {
			_, rerr := idle.Receive()
			idleErrCh <- rerr
		}()

		// (c) Zero-credit subscribed Consume stream after SubscribeResult.
		zeroCredit, err := env.client.Consume(t.Context())
		if err != nil {
			t.Fatalf("open zero-credit Consume: %v", err)
		}
		defer func() { _ = zeroCredit.Close() }()
		if err := zeroCredit.Send(&osmiav1.ConsumeRequest{
			Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "c"}},
		}); err != nil {
			t.Fatalf("zero-credit SubscribeInit: %v", err)
		}
		if res, rerr := zeroCredit.Receive(); rerr != nil || res.GetSubscribed() == nil || res.GetSubscribed().GetTarget() != "public.c" {
			t.Fatalf("zero-credit SubscribeResult = %v, %v, want public.c", res, rerr)
		}
		zeroErrCh := make(chan error, 1)
		go func() {
			_, rerr := zeroCredit.Receive()
			zeroErrCh <- rerr
		}()

		synctest.Wait()

		clk := clock.Real{}
		stopStart := clk.MonoNow()
		if err := env.stop(); err != nil {
			t.Fatalf("SIGTERM stop: %v", err)
		}
		if elapsed := clk.MonoNow().Sub(stopStart); elapsed >= 100*time.Millisecond {
			t.Fatalf("SIGTERM drain took %v virtual time, want immediate unblock (<100ms)", elapsed)
		}

		preInitErr := <-preInitErrCh
		if ce, ok := errors.AsType[*connect.Error](preInitErr); !ok || ce.Code() != connect.CodeUnavailable {
			t.Fatalf("pre-init Consume after SIGTERM = %v, want unavailable", preInitErr)
		}
		if got := connectErrorReason(t, preInitErr); got != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("pre-init Consume reason = %q, want %q", got, reasons.LeaderUnavailable.Reason())
		}

		idleErr := <-idleErrCh
		if ce, ok := errors.AsType[*connect.Error](idleErr); !ok || ce.Code() != connect.CodeUnavailable {
			t.Fatalf("idle Consume after SIGTERM = %v, want unavailable", idleErr)
		}
		if got := connectErrorReason(t, idleErr); got != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("idle Consume reason = %q, want %q", got, reasons.LeaderUnavailable.Reason())
		}

		zeroErr := <-zeroErrCh
		if ce, ok := errors.AsType[*connect.Error](zeroErr); !ok || ce.Code() != connect.CodeUnavailable {
			t.Fatalf("zero-credit Consume after SIGTERM = %v, %v, want unavailable", zeroErr, ce)
		}
		if got := connectErrorReason(t, zeroErr); got != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("zero-credit Consume reason = %q, want %q", got, reasons.LeaderUnavailable.Reason())
		}
		if len(*env.codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *env.codes)
		}
	})
}
