//go:build osmiatest

package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

type tagTraceView struct {
	emptyTenantView
}

func (tagTraceView) LSN() queryprocessor.LSN { return 0 }

type tagTraceStorage struct {
	emptyTenantStorage
}

func (tagTraceStorage) View() (queryprocessor.View, error) { return tagTraceView{}, nil }

type tagTraceAdj struct {
	stubLeaderAdj
}

func (tagTraceAdj) NewObjectID() (uint64, error) { return 1, nil }

func TestAllTaggedRPCsPropagateTagAndTraceID(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	h, _, _ := testHalter()
	d := Deps{
		Config:   config.Config{InMemory: true},
		Logger:   logging.New(io.Discard, slog.LevelError),
		Clock:    clk,
		Halt:     h,
		Sessions: session.New(clk),
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
	if err != nil {
		t.Fatal(err)
	}
	cs := conns.New(clock.Monotonic)
	cg := consumegate.New(0)
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: d.Config, Logger: d.Logger, Halt: d.Halt, Conns: cs})
	lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
		Storage:       tagTraceStorage{},
		Journal:       &blockingTenantJournal{},
		Adjudicator:   tagTraceAdj{stubLeaderAdj{clk: clk}},
		Clock:         clk,
		SkipBootstrap: true,
		PendingAudits: queryprocessor.NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatalf("queryprocessor.Start: %v", err)
	}
	gate.Attach(lead, &delivery.Service{}, nil, nil, nil)
	gate.Serving(t.Context(), "127.0.0.1:0")

	type observed struct {
		tag   opt.Val[ids.Tag]
		trace ids.TraceID
	}
	var (
		mu   sync.Mutex
		seen []observed
	)
	db := newDatabaseService(d, reg, gate, cs, cg, d.Sessions)
	hs := newHTTPServer(d, reg, cs, cg, gate, db, newTestService(d, gate, d.Sessions))
	baseHandler := hs.Handler
	hs.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := queryprocessor.WithRequestObserver(r.Context(), func(tag opt.Val[ids.Tag], trace ids.TraceID) {
			mu.Lock()
			seen = append(seen, observed{tag: tag, trace: trace})
			mu.Unlock()
		})
		baseHandler.ServeHTTP(w, r.WithContext(ctx))
	})
	ts := httptest.NewUnstartedServer(hs.Handler)
	ts.Config.ConnContext = hs.ConnContext
	var protocols http.Protocols
	protocols.SetUnencryptedHTTP2(true)
	ts.Config.Protocols = &protocols
	ts.Start()
	t.Cleanup(ts.Close)

	var clientProtocols http.Protocols
	clientProtocols.SetUnencryptedHTTP2(true)
	hc := &http.Client{Transport: &http.Transport{Protocols: &clientProtocols}}
	t.Cleanup(hc.CloseIdleConnections)
	cc := connect.NewClient(connecthttp.NewTransport(hc, ts.URL, connecthttp.WithGRPC()))
	cl := osmiav1connect.NewDatabaseServiceClient(cc)

	withTrace := func(traceID string) context.Context {
		ctx, info := connect.NewClientContext(t.Context())
		info.RequestHeader().Set(traceparentHeader, "00-"+traceID+"-00f067aa0ba902b7-01")
		return ctx
	}

	for _, tc := range []struct {
		name  string
		tag   string
		trace string
		call  func(ctx context.Context)
	}{
		{
			name:  "Query",
			tag:   "rpc.query",
			trace: "0af7651916cd43dd8448eb211c803201",
			call: func(ctx context.Context) {
				st, err := cl.Query(ctx, &osmiav1.QueryRequest{Sql: "SELECT 1", Tag: "rpc.query"})
				if err == nil {
					_, _ = st.Receive()
					_ = st.Close()
				}
			},
		},
		{
			name:  "ExecuteTx",
			tag:   "rpc.exec_tx",
			trace: "0af7651916cd43dd8448eb211c803202",
			call: func(ctx context.Context) {
				_, _ = cl.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
					Steps:    []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
					ReadOnly: true,
					Tag:      "rpc.exec_tx",
				})
			},
		},
		{
			name:  "ExecuteCatalogTx",
			tag:   "rpc.catalog_tx",
			trace: "0af7651916cd43dd8448eb211c803203",
			call: func(ctx context.Context) {
				_, _ = cl.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
					Statements: []*osmiav1.SqlStep{{Sql: "CREATE TABLE t (id INT64, PRIMARY KEY (id))"}},
					DryRun:     true,
					Tag:        "rpc.catalog_tx",
				})
			},
		},
		{
			name:  "StartJob",
			tag:   "rpc.start_job",
			trace: "0af7651916cd43dd8448eb211c803204",
			call: func(ctx context.Context) {
				_, _ = cl.StartJob(ctx, &osmiav1.StartJobRequest{
					Sql: "START JOB DELETE FROM t",
					Tag: "rpc.start_job",
				})
			},
		},
		{
			name:  "Transaction",
			tag:   "rpc.transaction",
			trace: "0af7651916cd43dd8448eb211c803205",
			call: func(ctx context.Context) {
				st, err := cl.Transaction(ctx)
				if err != nil {
					t.Fatal(err)
				}
				_ = st.Send(&osmiav1.TransactionRequest{
					Action: &osmiav1.TransactionRequest_Begin{
						Begin: &osmiav1.BeginTx{Tag: "rpc.transaction"},
					},
				})
				_, _ = st.Receive()
				_ = st.Send(&osmiav1.TransactionRequest{
					Action: &osmiav1.TransactionRequest_Rollback{
						Rollback: &osmiav1.RollbackTx{},
					},
				})
				_, _ = st.Receive()
				_ = st.Close()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			seen = nil
			mu.Unlock()
			tc.call(withTrace(tc.trace))
			mu.Lock()
			got := append([]observed(nil), seen...)
			mu.Unlock()
			if len(got) != 1 {
				t.Fatalf("%s observed %d account.Request values, want 1", tc.name, len(got))
			}
			wantTag, err := ids.ParseTag(tc.tag)
			if err != nil {
				t.Fatal(err)
			}
			if tag, ok := got[0].tag.Get(); !ok || tag != wantTag {
				t.Fatalf("%s Tag = (%v, %t), want (%v, true)", tc.name, tag, ok, wantTag)
			}
			if got[0].trace != ids.TraceID(tc.trace) {
				t.Fatalf("%s TraceID = %q, want %q", tc.name, got[0].trace, tc.trace)
			}
		})
	}
}
