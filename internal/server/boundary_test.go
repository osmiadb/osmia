package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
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

	t.Run("dberr lookup error counts as non-matching", func(t *testing.T) {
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
				return tenant.Key{}, dberr.New(reasons.ObjectNotFound, "tenant type does not exist")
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

	errIO := errors.New("synthetic catalog read failure")
	for _, tc := range []struct {
		name string
		ret  error
	}{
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
