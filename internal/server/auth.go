package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
)

type principalKey struct{}

func withPrincipal(ctx context.Context, p authz.Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

func principalFromContext(ctx context.Context) (authz.Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(authz.Principal)
	return p, ok
}

// parseBearerHeader extracts the bearer token from Authorization header values.
// Failure messages never include any byte of the submitted header.
func parseBearerHeader(vals []string) (fencetoken.BearerSecret, authfailures.Item, bool) {
	if len(vals) == 0 {
		return fencetoken.BearerSecret{}, authfailures.TokenMissing, false
	}
	if len(vals) > 1 {
		return fencetoken.BearerSecret{}, authfailures.TokenMalformed, false
	}
	raw := vals[0]
	if raw == "" {
		return fencetoken.BearerSecret{}, authfailures.TokenMissing, false
	}
	scheme, token, ok := strings.Cut(raw, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return fencetoken.BearerSecret{}, authfailures.TokenMalformed, false
	}
	if token == "" {
		return fencetoken.BearerSecret{}, authfailures.TokenMissing, false
	}
	return fencetoken.NewBearerSecret(token), authfailures.Item{}, true
}

// authenticateAndVerify runs AuthenticateBearer and then re-reads gate,
// snapshot, and clock before VerifyLiveCredential because LookupKeys can wait
// for an in-flight JWKS fetch during which credentials expire or change.
func authenticateAndVerify(ctx context.Context, secret fencetoken.BearerSecret, clk clock.Clock, gate *lifecycle.PhaseGate, now time.Time, snap authz.Snapshot, keys auth.IssuerKeySource) (authz.Principal, auth.LivePrincipal, time.Time, lifecycle.AuthBackend, error) {
	p, af := auth.AuthenticateBearer(ctx, secret, now, snap, keys)
	if af != nil {
		return authz.Principal{}, auth.LivePrincipal{}, time.Time{}, nil, af
	}
	ab, attached := gate.Auth()
	if !attached {
		return authz.Principal{}, auth.LivePrincipal{}, time.Time{}, nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	freshSnap, hasSnap := ab.AuthSnapshot()
	if !hasSnap {
		return authz.Principal{}, auth.LivePrincipal{}, time.Time{}, nil, dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
	}
	freshNow := clk.Now()
	lp, af := auth.VerifyLiveCredential(p, freshNow, freshSnap)
	if af != nil {
		return authz.Principal{}, auth.LivePrincipal{}, time.Time{}, nil, af
	}
	return p, lp, freshNow, ab, nil
}

// authInterceptor enforces bearer authentication and authorization when
// d.Config.Auth is true.
//
// Authentication evaluates the submitted credential against the last notified
// Meta catalog snapshot stored in AuthBackend, without waiting for
// x-osmia-min-catalog-version. Because that snapshot passes token usage
// pruning before publication, RecordTokenUse only observes post-prune token
// IDs.
//
// When authentication is enabled, GetServerInfo accepts any valid credential,
// TestService RPCs require TestServiceCap, and all DatabaseService RPCs
// authorize inside their handlers. Unknown procedures fail closed with
// PERMISSION_DENIED.
func authInterceptor(d Deps, reg *metrics.Registry, gate *lifecycle.PhaseGate) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if !d.Config.Auth {
				return next(ctx, spec, stream)
			}
			var vals []string
			if info, ok := connect.CallInfoForServerContext(ctx); ok {
				vals = info.RequestHeader().Values("Authorization")
			}
			secret, cause, ok := parseBearerHeader(vals)
			if !ok {
				reg.AuthFailed(cause)
				return dberr.New(reasons.Unauthenticated, "authentication failed")
			}
			ab, attached := gate.Auth()
			if !attached {
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			}
			snap, hasSnap := ab.AuthSnapshot()
			if !hasSnap {
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			}
			now := d.Clock.Now()
			p, lp, usedAt, freshAB, err := authenticateAndVerify(ctx, secret, d.Clock, gate, now, snap, ab.IssuerKeys())
			if err != nil {
				if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
					reg.AuthFailed(af.Cause)
				}
				return err
			}
			if tokID, hasID := p.TokenID().Get(); hasID {
				freshAB.RecordTokenUse(tokID, usedAt)
			}
			switch {
			case strings.HasPrefix(spec.Procedure, "/osmia.v1.TestService/"):
				if _, err := auth.AuthorizeTestService(lp); err != nil {
					return err
				}
			case spec.Procedure == osmiav1connect.DatabaseServiceGetServerInfoProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceExecuteCatalogTxProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceExecuteTxProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceTransactionProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceQueryProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceStartJobProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceControlJobProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceControlProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceConsumeProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceExtendProcedure,
				spec.Procedure == osmiav1connect.DatabaseServiceCloneProcedure:
			default:
				return dberr.NewMsg(reasons.PermissionDenied, dberr.Const("this RPC is not authorized"))
			}
			return next(withPrincipal(ctx, p), spec, stream)
		}
	}
}

func (s *databaseService) livePrincipal(ctx context.Context) (opt.Val[auth.LivePrincipal], error) {
	if !s.d.Config.Auth {
		return opt.None[auth.LivePrincipal](), nil
	}
	p, ok := principalFromContext(ctx)
	if !ok {
		s.reg.AuthFailed(authfailures.TokenMissing)
		return opt.None[auth.LivePrincipal](), dberr.New(reasons.Unauthenticated, "authentication failed")
	}
	ab, attached := s.gate.Auth()
	if !attached {
		return opt.None[auth.LivePrincipal](), dberr.New(reasons.LeaderUnavailable, "the server is starting and has not opened its data")
	}
	snap, hasSnap := ab.AuthSnapshot()
	if !hasSnap {
		return opt.None[auth.LivePrincipal](), dberr.New(reasons.LeaderUnavailable, "the server is starting and has not opened its data")
	}
	lp, af := auth.VerifyLiveCredential(p, s.d.Clock.Now(), snap)
	if af != nil {
		s.reg.AuthFailed(af.Cause)
		return opt.None[auth.LivePrincipal](), af
	}
	return opt.Some(lp), nil
}

func (s *databaseService) recordIfAuthFailure(err error) error {
	if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
		s.reg.AuthFailed(af.Cause)
	}
	return err
}

func (s *databaseService) evictErr(st *conns.Stream) error {
	return s.recordIfAuthFailure(st.EvictErr())
}

func (s *databaseService) resolveTenantWithScope(ctx context.Context, l *queryprocessor.Processor, raw *osmiav1.TenantKey, message dberr.ConstMsg) (tenant.Key, opt.Val[auth.LivePrincipal], error) {
	lpOpt, err := s.livePrincipal(ctx)
	if err != nil {
		return tenant.Key{}, opt.None[auth.LivePrincipal](), err
	}
	lp, hasLP := lpOpt.Get()
	if hasLP {
		if _, isBound := lp.Principal().Scope().Tenant(); isBound && raw.GetType() == "" && raw.GetId() == "" {
			return tenant.Key{}, opt.None[auth.LivePrincipal](), dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is not authorized for the requested tenant"))
		}
	}
	tn, err := requestTenant(ctx, l, raw, message)
	if err != nil {
		if hasLP {
			if _, isBound := lp.Principal().Scope().Tenant(); isBound {
				if de, ok := errors.AsType[*dberr.Error](err); ok && slices.Contains([]reasons.Error{reasons.ObjectNotFound, reasons.InvalidRequest, reasons.InvalidValue}, de.Reason()) {
					return tenant.Key{}, opt.None[auth.LivePrincipal](), dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is not authorized for the requested tenant"))
				}
			}
		}
		return tenant.Key{}, opt.None[auth.LivePrincipal](), err
	}
	if hasLP {
		if bound, isBound := lp.Principal().Scope().Tenant(); isBound && tn != bound {
			return tenant.Key{}, opt.None[auth.LivePrincipal](), dberr.NewMsg(reasons.PermissionDenied, dberr.Const("credential is not authorized for the requested tenant"))
		}
	}
	return tn, lpOpt, nil
}

func (s *databaseService) catalogTxCap(ctx context.Context) (auth.CatalogTxCap, error) {
	lpOpt, err := s.livePrincipal(ctx)
	if err != nil {
		return auth.CatalogTxCap{}, err
	}
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackCatalogTx(), nil
	}
	c, err := auth.AuthorizeCatalogTx(lp)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) controlCap(ctx context.Context) (auth.ControlCap, error) {
	lpOpt, err := s.livePrincipal(ctx)
	if err != nil {
		return auth.ControlCap{}, err
	}
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackControl(), nil
	}
	c, err := auth.AuthorizeControl(lp)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) dataTxCapFrom(lpOpt opt.Val[auth.LivePrincipal], tn tenant.Key) (auth.DataTxCap, error) {
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackDataTx(), nil
	}
	c, err := auth.AuthorizeDataTx(lp, tn)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) queryCapFrom(lpOpt opt.Val[auth.LivePrincipal], tn tenant.Key) (auth.QueryCap, error) {
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackQuery(), nil
	}
	c, err := auth.AuthorizeQuery(lp, tn)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) jobCapFrom(lpOpt opt.Val[auth.LivePrincipal], tn tenant.Key) (auth.JobCap, error) {
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackJob(), nil
	}
	c, err := auth.AuthorizeJob(lp, tn)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) consumeCapFrom(lpOpt opt.Val[auth.LivePrincipal], tn tenant.Key) (auth.ConsumeCap, error) {
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackConsume(), nil
	}
	c, err := auth.AuthorizeConsume(lp, tn)
	return c, s.recordIfAuthFailure(err)
}

func (s *databaseService) extendCapFrom(lpOpt opt.Val[auth.LivePrincipal], tn tenant.Key) (auth.ExtendCap, error) {
	lp, ok := lpOpt.Get()
	if !ok {
		return internalcap.MintLoopbackExtend(), nil
	}
	c, err := auth.AuthorizeExtend(lp, tn)
	return c, s.recordIfAuthFailure(err)
}

func writeMetricsUnauthorized(w http.ResponseWriter, reg *metrics.Registry, cause authfailures.Item) {
	reg.AuthFailed(cause)
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
}

// metricsHandler gates /metrics according to d.Config.Auth:
//   - Disabled: serves metrics with 200.
//   - Enabled, missing or malformed token: 401 with WWW-Authenticate: Bearer.
//   - Enabled, syntactically valid static token or 3-part JWT before
//     AuthBackend attaches: 503 with no failure count.
//   - Enabled, attached issuer_keys_unavailable: 503 with no WWW-Authenticate
//     header and one issuer_keys_unavailable failure count.
//   - Enabled, other attached credential failure: 401 with WWW-Authenticate: Bearer.
//   - Enabled, missing MetricsCap: 403.
//   - Enabled, authorized: records static token usage and serves metrics.
func metricsHandler(d Deps, reg *metrics.Registry, gate *lifecycle.PhaseGate) http.Handler {
	inner := reg.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !d.Config.Auth {
			inner.ServeHTTP(w, r)
			return
		}
		secret, cause, ok := parseBearerHeader(r.Header.Values("Authorization"))
		if !ok {
			writeMetricsUnauthorized(w, reg, cause)
			return
		}
		now := d.Clock.Now()
		ab, attached := gate.Auth()
		var (
			snap    authz.Snapshot
			hasSnap bool
			keys    auth.IssuerKeySource
		)
		if attached {
			snap, hasSnap = ab.AuthSnapshot()
			keys = ab.IssuerKeys()
		}
		if !attached || !hasSnap {
			_, af := auth.AuthenticateBearer(r.Context(), secret, now, nil, nil)
			if af != nil && (af.Cause == authfailures.TokenMissing || af.Cause == authfailures.TokenMalformed) {
				writeMetricsUnauthorized(w, reg, af.Cause)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		p, lp, usedAt, freshAB, err := authenticateAndVerify(r.Context(), secret, d.Clock, gate, now, snap, keys)
		if err != nil {
			if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
				if af.Cause == authfailures.IssuerKeysUnavailable {
					reg.AuthFailed(af.Cause)
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				writeMetricsUnauthorized(w, reg, af.Cause)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if _, err := auth.AuthorizeMetrics(lp); err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if tokID, hasID := p.TokenID().Get(); hasID {
			freshAB.RecordTokenUse(tokID, usedAt)
		}
		inner.ServeHTTP(w, r)
	})
}
