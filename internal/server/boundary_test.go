package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/pipelistener"
)

type handlerRoundTripper struct {
	h http.Handler
}

func (rt handlerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	rt.h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func scrapeMetricsText(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", rec.Code)
	}
	return rec.Body.String()
}

func wantServerReason(t *testing.T, err error, want reasons.Error, limit string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("err = %v, want *dberr.Error(%s)", err, want.Reason())
	}
	if de.Reason() != want {
		t.Fatalf("reason = %s, want %s (err=%v)", de.Reason().Reason(), want.Reason(), err)
	}
	if limit != "" {
		if got, ok := de.Value(reasons.MetadataLimit); !ok || got != limit {
			t.Fatalf("metadata[%s] = (%q, %t), want (%q, true)", reasons.MetadataLimit.Name(), got, ok, limit)
		}
	}
}

func TestNewServerBoundaryWiringAndMetricRegistration(t *testing.T) {
	newReg := func(t *testing.T, logger *logging.Logger) *metrics.Registry {
		t.Helper()
		reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
		if err != nil {
			t.Fatalf("metrics.NewRegistry: %v", err)
		}
		return reg
	}

	t.Run("real clock omits boundary metric and refuses RPCs", func(t *testing.T) {
		h, logBuf, _ := testHalter()
		logger := logging.New(logBuf, slog.LevelInfo)
		srv := New(Deps{Config: config.Config{Listen: "127.0.0.1:0"}, Logger: logger, Clock: clock.Real{}, Halt: h}, newReg(t, logger))
		srv.Serving(t.Context(), "127.0.0.1:0")
		if body := scrapeMetricsText(t, srv.Handler()); strings.Contains(body, "osmia_test_boundary_rules") {
			t.Fatalf("real-clock server exported osmia_test_boundary_rules")
		}
		cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: handlerRoundTripper{h: srv.Handler()}}, "http://osmia", connecthttp.WithProtoJSON()))
		tc := osmiav1connect.NewTestServiceClient(cc)
		if _, err := tc.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("ListBoundaryRules on real clock = %v, want FailedPrecondition", err)
		}
	})

	t.Run("virtual clock registers boundary metric and tracks live count", func(t *testing.T) {
		h, logBuf, _ := testHalter()
		logger := logging.New(logBuf, slog.LevelInfo)
		clk := clock.NewVirtual(clock.Real{})
		srv := New(Deps{Config: config.Config{Listen: "127.0.0.1:0", InMemory: true}, Logger: logger, Clock: clk, Halt: h}, newReg(t, logger))
		srv.Serving(t.Context(), "127.0.0.1:0")
		if body := scrapeMetricsText(t, srv.Handler()); !strings.Contains(body, "osmia_test_boundary_rules 0") {
			t.Fatalf("virtual-clock server missing osmia_test_boundary_rules 0:\n%s", body)
		}
		cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: handlerRoundTripper{h: srv.Handler()}}, "http://osmia", connecthttp.WithProtoJSON()))
		tc := osmiav1connect.NewTestServiceClient(cc)
		addRes, err := tc.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{
			Spec: &osmiav1.BoundaryRuleSpec{
				Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true},
				Effect: &osmiav1.BoundaryRuleSpec_ExtendBlock{
					ExtendBlock: &osmiav1.ExtendBlockInjection{
						Target: &osmiav1.ExtendBlockInjection_Delivery{Delivery: "jobs"},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("AddBoundaryRule: %v", err)
		}
		if got := addRes.GetRule().GetSpec().GetExtendBlock().GetDelivery(); got != "public.jobs" {
			t.Fatalf("normalized delivery = %q, want public.jobs", got)
		}
		if body := scrapeMetricsText(t, srv.Handler()); !strings.Contains(body, "osmia_test_boundary_rules 1") {
			t.Fatalf("virtual-clock server missing osmia_test_boundary_rules 1:\n%s", body)
		}
		if _, err := tc.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err != nil {
			t.Fatalf("ClearBoundaryRules: %v", err)
		}
		if body := scrapeMetricsText(t, srv.Handler()); !strings.Contains(body, "osmia_test_boundary_rules 0") {
			t.Fatalf("after ClearBoundaryRules missing osmia_test_boundary_rules 0:\n%s", body)
		}
	})
}

func TestTestServiceBoundaryValidationWithoutInMemory(t *testing.T) {
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: config.Config{}, Logger: nil, Halt: nil, Conns: conns.New(clock.Monotonic)})
	s := newTestService(Deps{Clock: clock.Real{}}, gate, session.New(clock.Real{}))
	if _, err := s.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{}); err == nil {
		t.Fatal("AddBoundaryRule succeeded without boundary table")
	} else {
		wantServerReason(t, err, reasons.InvalidState, "")
	}
	if _, err := s.RemoveBoundaryRule(t.Context(), &osmiav1.RemoveBoundaryRuleRequest{RuleId: 1}); err == nil {
		t.Fatal("RemoveBoundaryRule succeeded without boundary table")
	} else {
		wantServerReason(t, err, reasons.InvalidState, "")
	}
	if _, err := s.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{}); err == nil {
		t.Fatal("ListBoundaryRules succeeded without boundary table")
	} else {
		wantServerReason(t, err, reasons.InvalidState, "")
	}
	if _, err := s.ClearBoundaryRules(t.Context(), &osmiav1.ClearBoundaryRulesRequest{}); err == nil {
		t.Fatal("ClearBoundaryRules succeeded without boundary table")
	} else {
		wantServerReason(t, err, reasons.InvalidState, "")
	}
}

func TestTestServiceBoundaryValidation(t *testing.T) {
	h, logBuf, _ := testHalter()
	logger := logging.New(logBuf, slog.LevelInfo)
	clk := clock.NewVirtual(clock.Real{})
	reg, err := metrics.NewRegistry(logger.WriteFailures, 0)
	if err != nil {
		t.Fatalf("metrics.NewRegistry: %v", err)
	}
	srv := New(Deps{Config: config.Config{Listen: "127.0.0.1:0", InMemory: true}, Logger: logger, Clock: clk, Halt: h}, reg)
	srv.Serving(t.Context(), "127.0.0.1:0")
	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: handlerRoundTripper{h: srv.Handler()}}, "http://osmia", connecthttp.WithProtoJSON()))
	testClient := osmiav1connect.NewTestServiceClient(cc)

	cases := []struct {
		name     string
		req      *osmiav1.AddBoundaryRuleRequest
		wantCode connect.Code
	}{
		{name: "nil spec", req: &osmiav1.AddBoundaryRuleRequest{}, wantCode: connect.CodeInvalidArgument},
		{name: "missing count", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "times zero", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Times{Times: 0}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "unlimited false", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: false}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "missing effect", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}}}, wantCode: connect.CodeInvalidArgument},
		{name: "tx_conflict unspecified target", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "commit_unknown unspecified target", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_CommitUnknown{CommitUnknown: &osmiav1.CommitUnknownInjection{Stage: osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "commit_unknown unspecified stage", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_CommitUnknown{CommitUnknown: &osmiav1.CommitUnknownInjection{Target: osmiav1.TxTarget_TX_TARGET_BATCH}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "extend_block unset target", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_ExtendBlock{ExtendBlock: &osmiav1.ExtendBlockInjection{}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "unknown tx target enum", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget(99)}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "unknown stage enum", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_CommitUnknown{CommitUnknown: &osmiav1.CommitUnknownInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY, Stage: osmiav1.CommitBoundaryStage(99)}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "invalid tag secret not echoed", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY, Tag: "SECRET_TAG"}}}}, wantCode: connect.CodeInvalidArgument},
		{name: "empty tenant message", req: &osmiav1.AddBoundaryRuleRequest{Spec: &osmiav1.BoundaryRuleSpec{Tenant: &osmiav1.TenantKey{}, Count: &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}, Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_ANY}}}}, wantCode: connect.CodeInvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := testClient.AddBoundaryRule(t.Context(), tc.req)
			if connect.CodeOf(err) != tc.wantCode {
				t.Fatalf("AddBoundaryRule = %v (code %s), want %s", err, connect.CodeOf(err), tc.wantCode)
			}
			if tc.name == "invalid tag secret not echoed" && strings.Contains(err.Error(), "SECRET_TAG") {
				t.Fatalf("invalid tag error leaked raw tag: %v", err)
			}
		})
	}

	// Valid shorthand tenant and tag round-trip through ListBoundaryRules.
	res, err := testClient.AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{
		Spec: &osmiav1.BoundaryRuleSpec{
			Tenant: &osmiav1.TenantKey{Id: "acme"},
			Skip:   2,
			Count:  &osmiav1.BoundaryRuleSpec_Times{Times: 3},
			Effect: &osmiav1.BoundaryRuleSpec_CommitUnknown{
				CommitUnknown: &osmiav1.CommitUnknownInjection{
					Target: osmiav1.TxTarget_TX_TARGET_INTERACTIVE,
					Stage:  osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT,
					Tag:    "checkout.pay",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("AddBoundaryRule valid: %v", err)
	}
	listRes, err := testClient.ListBoundaryRules(t.Context(), &osmiav1.ListBoundaryRulesRequest{})
	if err != nil {
		t.Fatalf("ListBoundaryRules: %v", err)
	}
	if len(listRes.GetRules()) != 1 || listRes.GetRules()[0].GetRuleId() != res.GetRule().GetRuleId() {
		t.Fatalf("ListBoundaryRules = %v, want [%v]", listRes.GetRules(), res.GetRule())
	}
	gotSpec := listRes.GetRules()[0].GetSpec()
	if gotSpec.GetTenant().GetType() != "" || gotSpec.GetTenant().GetId() != "acme" || gotSpec.GetCommitUnknown().GetTag() != "checkout.pay" {
		t.Fatalf("round-trip spec = %+v, want shorthand acme and checkout.pay", gotSpec)
	}
}

type stubTenantResolver func(ctx context.Context, typ, id string, of dberr.Msg) (tenant.Key, error)

func (fn stubTenantResolver) ResolveTenant(ctx context.Context, typ, id string, of dberr.Msg) (tenant.Key, error) {
	return fn(ctx, typ, id, of)
}

func TestResolveMatchedRuleTenants(t *testing.T) {
	wantKey, err := tenant.Parse(ids.TenantTypeID(1), "acme", dberr.ConstMsg("test tenant"))
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}
	missingFilter, err := boundary.ParseTenantFilter("missing", "acme")
	if err != nil {
		t.Fatalf("ParseTenantFilter(missing): %v", err)
	}
	matchFilter, err := boundary.ParseTenantFilter("ws", "acme")
	if err != nil {
		t.Fatalf("ParseTenantFilter(ws): %v", err)
	}

	t.Run("no active filters skips resolver", func(t *testing.T) {
		svc := &databaseService{boundary: boundary.New()}
		called := false
		got, err := svc.resolveMatchedRuleTenants(t.Context(), stubTenantResolver(func(context.Context, string, string, dberr.Msg) (tenant.Key, error) {
			called = true
			return tenant.Key{}, nil
		}), wantKey)
		if err != nil || len(got) != 0 || called {
			t.Fatalf("resolveMatchedRuleTenants = (%v, %v, called=%t), want (nil, nil, called=false)", got, err, called)
		}
	})

	t.Run("lookup miss reasons count as non-matching", func(t *testing.T) {
		for _, miss := range []reasons.Error{
			reasons.ObjectNotFound,
			reasons.InvalidRequest,
			reasons.InvalidValue,
		} {
			t.Run(miss.Reason(), func(t *testing.T) {
				tbl := boundary.New()
				for _, f := range []boundary.TenantFilter{missingFilter, matchFilter} {
					if _, err := tbl.Add(boundary.RuleSpec{
						Tenant: opt.Some(f),
						Count:  boundary.UnlimitedCount{},
						Effect: boundary.TxConflictEffect{Target: boundary.TxAny},
					}); err != nil {
						t.Fatalf("tbl.Add: %v", err)
					}
				}
				svc := &databaseService{boundary: tbl}
				got, err := svc.resolveMatchedRuleTenants(t.Context(), stubTenantResolver(func(_ context.Context, typ, _ string, _ dberr.Msg) (tenant.Key, error) {
					if typ == "public.missing" {
						return tenant.Key{}, dberr.New(miss, "tenant lookup miss")
					}
					return wantKey, nil
				}), wantKey)
				if err != nil {
					t.Fatalf("resolveMatchedRuleTenants error = %v, want nil", err)
				}
				if len(got) != 1 || got[0] != matchFilter {
					t.Fatalf("resolveMatchedRuleTenants = %+v, want [%+v]", got, matchFilter)
				}
			})
		}
	})

	errIO := errors.New("synthetic catalog read failure")
	errLeader := dberr.New(reasons.LeaderUnavailable, "meta shard unavailable")
	for _, tc := range []struct {
		name string
		ret  error
	}{
		{name: "leader unavailable", ret: errLeader},
		{name: "context canceled", ret: context.Canceled},
		{name: "synthetic io error", ret: errIO},
	} {
		t.Run(tc.name+" is returned", func(t *testing.T) {
			tbl := boundary.New()
			if _, err := tbl.Add(boundary.RuleSpec{
				Tenant: opt.Some(matchFilter),
				Count:  boundary.UnlimitedCount{},
				Effect: boundary.TxConflictEffect{Target: boundary.TxAny},
			}); err != nil {
				t.Fatalf("tbl.Add: %v", err)
			}
			svc := &databaseService{boundary: tbl}
			got, err := svc.resolveMatchedRuleTenants(t.Context(), stubTenantResolver(func(context.Context, string, string, dberr.Msg) (tenant.Key, error) {
				return tenant.Key{}, tc.ret
			}), wantKey)
			if !errors.Is(err, tc.ret) || got != nil {
				t.Fatalf("resolveMatchedRuleTenants = (%+v, %v), want (nil, %v)", got, err, tc.ret)
			}
		})
	}
}

type boundaryTestView struct {
	emptyTenantView
}

func (boundaryTestView) LSN() queryprocessor.LSN { return 0 }

type boundaryTestStorage struct {
	emptyTenantStorage
}

func (boundaryTestStorage) View() (queryprocessor.View, error) { return boundaryTestView{}, nil }

type hookJournal struct {
	mu   sync.Mutex
	hook func(context.Context) (queryprocessor.LSN, error)
}

func (j *hookJournal) arm(fn func(context.Context) (queryprocessor.LSN, error)) {
	j.mu.Lock()
	j.hook = fn
	j.mu.Unlock()
}

func (j *hookJournal) ReadLSN(ctx context.Context) (queryprocessor.LSN, error) {
	j.mu.Lock()
	fn := j.hook
	j.hook = nil
	j.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return 0, nil
}

type stubDeliveryShards struct {
	delivery.ShardAccess
	catchUpErr error
}

func (stubDeliveryShards) AuthEnabled() bool { return false }
func (stubDeliveryShards) Ready() bool       { return true }
func (s stubDeliveryShards) CatchUpCatalog(context.Context, queryprocessor.LSN, ...ids.ShardID) error {
	return s.catchUpErr
}

func TestTransactionPreCommitResolveErrorKeepsRollbackEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		txTok, txEnt := makeTestToken(t, 1, "tx_admin", authz.RoleAdmin(), opt.None[time.Time]())
		h, haltBuf, codes := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		sessions := session.New(clk)
		initialSnap := stubAuthSnap{
			enabled: true,
			tokens:  map[ids.ObjectID]authz.TokenEntry{1: txEnt},
		}
		revokedSnap := stubAuthSnap{enabled: true}
		sessions.SeedSnapshot(initialSnap)
		backend := &stubAuthBackend{snap: initialSnap}
		var logBuf bytes.Buffer
		d := Deps{
			Config:   config.Config{Listen: "127.0.0.1:0", InMemory: true, Auth: true},
			Logger:   logging.New(&logBuf, slog.LevelInfo),
			Clock:    clk,
			Halt:     h,
			Sessions: sessions,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		journal := &hookJournal{}
		lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
			Storage:       boundaryTestStorage{},
			Journal:       journal,
			Adjudicator:   stubLeaderAdj{clk: clk},
			Clock:         clk,
			SkipBootstrap: true,
			PendingAudits: queryprocessor.NewPendingAudits(),
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		})
		if err != nil {
			t.Fatalf("queryprocessor.Start: %v", err)
		}
		deliv := delivery.New(delivery.Config{
			Shards:   stubDeliveryShards{},
			Executor: backgroundtest.New(t, clk),
		})
		ln := pipelistener.New()
		srv := New(d, reg)
		srv.Attach(lead, deliv, nil, backend, nil)
		srv.Start(ln)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- srv.Serve(ctx, nil, func() []context.Context { return nil })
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

		cc := connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: bearerRoundTripper{base: tr, token: txTok}},
			"http://pipe",
			connecthttp.WithGRPC(),
		))
		if _, err := osmiav1connect.NewTestServiceClient(cc).AddBoundaryRule(t.Context(), &osmiav1.AddBoundaryRuleRequest{
			Spec: &osmiav1.BoundaryRuleSpec{
				Tenant: &osmiav1.TenantKey{Type: "ws", Id: "acme"},
				Count:  &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true},
				Effect: &osmiav1.BoundaryRuleSpec_TxConflict{TxConflict: &osmiav1.TxConflictInjection{Target: osmiav1.TxTarget_TX_TARGET_INTERACTIVE}},
			},
		}); err != nil {
			t.Fatalf("AddBoundaryRule: %v", err)
		}

		st, err := osmiav1connect.NewDatabaseServiceClient(cc).Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}},
		}); err != nil {
			t.Fatal(err)
		}
		begun, err := st.Receive()
		if err != nil || begun.GetBegun() == nil {
			t.Fatalf("Receive(begun) = (%v, %v), want begun; codes=%v halt=%s log=%s", begun, err, *codes, haltBuf.String(), logBuf.String())
		}

		var hooked atomic.Bool
		var hookCtxErr atomic.Value
		journal.arm(func(rctx context.Context) (queryprocessor.LSN, error) {
			hooked.Store(true)
			backend.snap = revokedSnap
			sessions.OnCatalogApplied(revokedSnap, 2, clk.WallNow())
			hookCtxErr.Store(rctx.Err())
			return 0, context.Canceled
		})

		if err := st.Send(&osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
		}); err != nil {
			t.Fatal(err)
		}
		_, rerr := st.Receive()
		_ = st.Close()
		if !hooked.Load() {
			t.Fatal("pre-commit boundary tenant resolver hook did not run")
		}
		if got, _ := hookCtxErr.Load().(error); !errors.Is(got, context.Canceled) {
			t.Fatalf("hook context err = %v, want context.Canceled", got)
		}
		if connect.CodeOf(rerr) != connect.CodeUnauthenticated {
			t.Fatalf("Transaction evicted during pre-commit tenant resolve = %v (code %s), want UNAUTHENTICATED", rerr, connect.CodeOf(rerr))
		}
		if got := scrapeAuthMetric(t, reg, authfailures.TokenUnknown); got != "1" {
			t.Fatalf("token_unknown = %s, want 1", got)
		}
	})
}

func TestBoundaryResolveErrorPropagatesThroughHandlers(t *testing.T) {
	errDeliveryReached := errors.New("delivery Extend reached")
	setup := func(t *testing.T, serve bool) (*databaseService, Deps, *metrics.Registry, *conns.Conns, *consumegate.Gate, *lifecycle.PhaseGate, *session.Registry, *hookJournal) {
		t.Helper()
		h, _, _ := testHalter()
		clk := clock.NewVirtual(clock.Real{})
		d := Deps{
			Config: config.Config{Listen: "127.0.0.1:0", InMemory: true},
			Logger: logging.New(io.Discard, slog.LevelInfo),
			Clock:  clk,
			Halt:   h,
		}
		reg, err := metrics.NewRegistry(d.Logger.WriteFailures, 0)
		if err != nil {
			t.Fatal(err)
		}
		journal := &hookJournal{}
		lead, err := queryprocessor.Start(t.Context(), queryprocessor.Config{
			Storage:       boundaryTestStorage{},
			Journal:       journal,
			Adjudicator:   stubLeaderAdj{clk: clk},
			Clock:         clk,
			SkipBootstrap: true,
			PendingAudits: queryprocessor.NewPendingAudits(),
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		})
		if err != nil {
			t.Fatalf("queryprocessor.Start: %v", err)
		}
		deliv := delivery.New(delivery.Config{
			Shards:   stubDeliveryShards{catchUpErr: errDeliveryReached},
			Executor: backgroundtest.New(t, clk),
		})
		cs := conns.New(clock.Monotonic)
		cg := consumegate.New(d.MaxConsumeStreams)
		gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{
			Config: d.Config,
			Logger: d.Logger,
			Halt:   h,
			Conns:  cs,
		})
		sessions := session.New(clk)
		svc := newDatabaseService(d, reg, gate, cs, cg, sessions)
		svc.boundary = boundary.New()
		matchFilter, err := boundary.ParseTenantFilter("ws", "acme")
		if err != nil {
			t.Fatalf("ParseTenantFilter: %v", err)
		}
		if _, err := svc.boundary.Add(boundary.RuleSpec{
			Tenant: opt.Some(matchFilter),
			Count:  boundary.UnlimitedCount{},
			Effect: boundary.TxConflictEffect{Target: boundary.TxAny},
		}); err != nil {
			t.Fatalf("boundary.Add: %v", err)
		}
		gate.Attach(lead, deliv, nil, nil, nil)
		if serve {
			gate.Serving(t.Context(), "127.0.0.1:0")
		}
		return svc, d, reg, cs, cg, gate, sessions, journal
	}

	armFailOnce := func(journal *hookJournal) *atomic.Bool {
		var hooked atomic.Bool
		journal.arm(func(context.Context) (queryprocessor.LSN, error) {
			hooked.Store(true)
			return 0, errors.New("synthetic meta quorum loss")
		})
		return &hooked
	}

	t.Run("ExecuteTx", func(t *testing.T) {
		svc, _, _, _, _, _, _, journal := setup(t, true)
		hooked := armFailOnce(journal)
		_, err := svc.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT 1"}},
		})
		if !hooked.Load() {
			t.Fatal("ExecuteTx did not invoke boundary tenant resolver")
		}
		wantServerReason(t, err, reasons.LeaderUnavailable, "")
	})

	t.Run("Extend", func(t *testing.T) {
		svc, _, _, _, _, _, _, journal := setup(t, true)
		hooked := armFailOnce(journal)
		_, err := svc.Extend(t.Context(), &osmiav1.ExtendRequest{
			Receipt: "r",
			Target:  &osmiav1.ExtendRequest_Delivery{Delivery: "jobs"},
		})
		if !hooked.Load() {
			t.Fatal("Extend did not invoke boundary tenant resolver")
		}
		if errors.Is(err, errDeliveryReached) {
			t.Fatalf("Extend ignored boundary tenant resolver error and reached delivery.Extend: %v", err)
		}
		wantServerReason(t, err, reasons.LeaderUnavailable, "")
	})

	t.Run("Transaction", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			svc, d, reg, cs, cg, gate, sessions, journal := setup(t, false)
			hs := newHTTPServer(d, reg, cs, cg, gate, svc, newTestService(d, gate, sessions))
			lc := lifecycle.New(lifecycle.Deps{Phase: gate, HTTP: hs})
			ln := pipelistener.New()
			lc.Start(ln)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- lc.Serve(ctx, nil, func() []context.Context { return nil })
			}()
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

			cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: tr},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			st, err := cl.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Begin{Begin: &osmiav1.BeginTx{}},
			}); err != nil {
				t.Fatal(err)
			}
			begun, err := st.Receive()
			if err != nil || begun.GetBegun() == nil {
				t.Fatalf("Receive(begun) = (%v, %v), want begun", begun, err)
			}
			hooked := armFailOnce(journal)
			if err := st.Send(&osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}},
			}); err != nil {
				t.Fatal(err)
			}
			_, rerr := st.Receive()
			_ = st.Close()
			if !hooked.Load() {
				t.Fatal("Transaction did not invoke boundary tenant resolver")
			}
			if connect.CodeOf(rerr) != connect.CodeUnavailable {
				t.Fatalf("Transaction err = %v (code %s), want UNAVAILABLE", rerr, connect.CodeOf(rerr))
			}
		})
	})
}
