package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type evictBetweenSendAndEndHandler struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	db        *databaseService
	cs        *conns.Conns
	consumeSt atomic.Pointer[conns.Stream]
	txSt      atomic.Pointer[conns.Stream]
}

func (h *evictBetweenSendAndEndHandler) Consume(ctx context.Context, stream osmiav1connect.DatabaseServiceConsumeServerStream) error {
	ctx, st, stopped, derr := h.cs.AttachConsume(ctx, errStopsConsume)
	defer st.Cancel(nil)
	if derr != nil {
		return derr
	}
	h.consumeSt.Store(st)
	if _, err := stream.Receive(); err != nil {
		return err
	}
	msg := &osmiav1.ConsumeResponse{Result: &osmiav1.ConsumeResponse_Subscribed{Subscribed: &osmiav1.SubscribeResult{Target: "public.c_work", MaxDeliver: 3}}}
	if err := h.db.sendConsume(ctx, st, stream, stopped, msg); err != nil {
		return err
	}
	return st.EvictErr()
}

func (h *evictBetweenSendAndEndHandler) Transaction(ctx context.Context, stream osmiav1connect.DatabaseServiceTransactionServerStream) error {
	ctx, st := h.cs.AttachTx(ctx)
	defer st.Cancel(nil)
	h.txSt.Store(st)
	if _, err := stream.Receive(); err != nil {
		return err
	}
	msg := &osmiav1.TransactionResponse{Result: &osmiav1.TransactionResponse_Begun{Begun: &osmiav1.BeginTxResult{}}}
	if err := h.db.sendTx(ctx, st, stream, msg); err != nil {
		return err
	}
	return st.EvictErr()
}

// TestSendEvictBeforeEndSendPreservesUnauthenticated forces the exact ordering
// stream.Send (returns nil) -> Stream.Evict(UNAUTHENTICATED) -> Stream.EndSend
// over HTTP/2 and Connect for both Consume and Transaction, verifying the
// client receives UNAUTHENTICATED instead of HTTP/2 INTERNAL_ERROR.
func TestSendEvictBeforeEndSendPreservesUnauthenticated(t *testing.T) {
	runSendEvictBeforeEndSendPreservesUnauthenticated(t)
}

func runSendEvictBeforeEndSendPreservesUnauthenticated(t *testing.T) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		d := Deps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
			Logger: logging.New(io.Discard, slog.LevelInfo),
			Clock:  clock.Real{},
			Halt:   h,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
		if err != nil {
			t.Fatalf("metrics.NewRegistry: %v", err)
		}
		cs := conns.New(clock.Monotonic)
		cg := consumegate.New(d.MaxConsumeStreams)
		gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: d.Config, Logger: d.Logger, Halt: d.Halt, Conns: cs})
		sessions := session.New(d.Clock)
		entered := make(chan struct{})
		release := make(chan struct{})
		db := newDatabaseService(d, reg, gate, cs, cg, sessions)
		db.beforeEndSend = func() {
			close(entered)
			<-release
		}
		handler := &evictBetweenSendAndEndHandler{db: db, cs: cs}
		rpc := connect.NewServer(errorsInterceptor(d))
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, handler)
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc, connecthttp.WithReadMaxBytes(readMaxBytes))
		hs := defaultTransportConfig().server(cs, mux, nil)
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		defer func() {
			if err := hs.Close(); err != nil {
				t.Errorf("close server: %v", err)
			}
			if err := <-served; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve = %v, want http.ErrServerClosed", err)
			}
		}()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols:   &h2,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) },
		}
		defer tr.CloseIdleConnections()
		hc := &http.Client{Transport: tr}
		client := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))

		// Case 1: Consume SubscribeResult sent, Evict fires before EndSend.
		{
			stream, err := client.Consume(t.Context())
			if err != nil {
				t.Fatalf("Consume: %v", err)
			}
			if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.c_work"}}}); err != nil {
				t.Fatalf("send SubscribeInit: %v", err)
			}
			msg, err := stream.Receive()
			if err != nil || msg.GetSubscribed() == nil {
				t.Fatalf("SubscribeResult = (%v, %v), want subscribed", msg, err)
			}
			<-entered
			st := handler.consumeSt.Load()
			if st == nil {
				t.Fatal("consume stream handle not recorded")
			}
			if err := st.Evict(dberr.New(reasons.Unauthenticated, "token expired")); err != nil {
				t.Fatalf("Evict consume: %v", err)
			}
			close(release)
			_, rerr := stream.Receive()
			_ = stream.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("Consume tail after Evict between Send and EndSend = %v (code %s), want Unauthenticated", rerr, connect.CodeOf(rerr))
			}
		}

		// Case 2: Transaction BeginTxResult sent, Evict fires before EndSend.
		{
			entered = make(chan struct{})
			release = make(chan struct{})
			stream, err := client.Transaction(t.Context())
			if err != nil {
				t.Fatalf("Transaction: %v", err)
			}
			if err := stream.Send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}}}); err != nil {
				t.Fatalf("send BeginTx: %v", err)
			}
			msg, err := stream.Receive()
			if err != nil || msg.GetBegun() == nil {
				t.Fatalf("BeginTxResult = (%v, %v), want begun", msg, err)
			}
			<-entered
			st := handler.txSt.Load()
			if st == nil {
				t.Fatal("transaction stream handle not recorded")
			}
			if err := st.Evict(dberr.New(reasons.Unauthenticated, "token expired")); err != nil {
				t.Fatalf("Evict tx: %v", err)
			}
			close(release)
			_, rerr := stream.Receive()
			_ = stream.Close()
			if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
				t.Fatalf("Transaction tail after Evict between Send and EndSend = %v (code %s), want Unauthenticated", rerr, connect.CodeOf(rerr))
			}
		}

		if len(*codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *codes)
		}
	})
}

// TestSendEndConsumesBeforeEndSendPreservesLeaderUnavailable forces the exact
// ordering stream.Send (returns nil) -> Conns.EndConsumes -> Stream.EndSend
// over HTTP/2 and Connect for Consume, verifying the client receives
// LEADER_UNAVAILABLE instead of HTTP/2 INTERNAL_ERROR.
func TestSendEndConsumesBeforeEndSendPreservesLeaderUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, codes := testHalter()
		d := Deps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
			Logger: logging.New(io.Discard, slog.LevelInfo),
			Clock:  clock.Real{},
			Halt:   h,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
		if err != nil {
			t.Fatalf("metrics.NewRegistry: %v", err)
		}
		cs := conns.New(clock.Monotonic)
		cg := consumegate.New(d.MaxConsumeStreams)
		gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: d.Config, Logger: d.Logger, Halt: d.Halt, Conns: cs})
		sessions := session.New(d.Clock)
		entered := make(chan struct{})
		release := make(chan struct{})
		db := newDatabaseService(d, reg, gate, cs, cg, sessions)
		db.beforeEndSend = func() {
			close(entered)
			<-release
		}
		handler := &evictBetweenSendAndEndHandler{db: db, cs: cs}
		rpc := connect.NewServer(errorsInterceptor(d))
		osmiav1connect.RegisterDatabaseServiceHandler(rpc, handler)
		mux := http.NewServeMux()
		connecthttp.Mount(mux, rpc, connecthttp.WithReadMaxBytes(readMaxBytes))
		hs := defaultTransportConfig().server(cs, mux, nil)
		ln := pipelistener.New()
		served := make(chan error, 1)
		go func() { served <- hs.Serve(ln) }()
		defer func() {
			if err := hs.Close(); err != nil {
				t.Errorf("close server: %v", err)
			}
			if err := <-served; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Serve = %v, want http.ErrServerClosed", err)
			}
		}()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols:   &h2,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return ln.Dial(ctx) },
		}
		defer tr.CloseIdleConnections()
		hc := &http.Client{Transport: tr}
		client := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(hc, "http://pipe", connecthttp.WithGRPC())))

		stream, err := client.Consume(t.Context())
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if err := stream.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: "public.c_work"}}}); err != nil {
			t.Fatalf("send SubscribeInit: %v", err)
		}
		msg, err := stream.Receive()
		if err != nil || msg.GetSubscribed() == nil {
			t.Fatalf("SubscribeResult = (%v, %v), want subscribed", msg, err)
		}
		<-entered
		if err := cs.EndConsumes(); err != nil {
			t.Fatalf("EndConsumes: %v", err)
		}
		close(release)
		_, rerr := stream.Receive()
		_ = stream.Close()
		if connect.CodeOf(rerr) != connect.CodeUnavailable {
			t.Fatalf("Consume tail after EndConsumes between Send and EndSend = %v (code %s), want Unavailable", rerr, connect.CodeOf(rerr))
		}
		ce, ok := errors.AsType[*connect.Error](rerr)
		if !ok {
			t.Fatalf("Consume tail error %v is not a *connect.Error", rerr)
		}
		var reason string
		for _, det := range ce.Details() {
			dm, uerr := connectproto.UnmarshalErrorDetail(det)
			if uerr != nil {
				continue
			}
			if info, ok := dm.(*errdetails.ErrorInfo); ok {
				reason = info.GetReason()
				break
			}
		}
		if reason != reasons.LeaderUnavailable.Reason() {
			t.Fatalf("Consume tail reason = %q, want %q", reason, reasons.LeaderUnavailable.Reason())
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected Halter exit codes: %v", *codes)
		}
	})
}
