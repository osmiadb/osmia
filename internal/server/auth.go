package server

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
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

func recordAuthFailure(reg *metrics.Registry, err error) {
	if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
		reg.AuthFailed(af.Cause)
	}
}

// authInterceptor enforces bearer authentication and authorization when
// d.AuthEnabled is true.
//
// Authentication evaluates the submitted credential against the last notified
// Meta catalog snapshot stored in AuthBackend, without waiting for
// x-osmia-min-catalog-version. Because that snapshot passes token usage
// pruning before publication, RecordTokenUse only observes post-prune token
// IDs.
//
// When authentication is enabled, GetServerInfo accepts any valid credential,
// TestService RPCs require TestServiceCap, and all other DatabaseService RPCs
// require an unbound credential holding the admin role (directly or through
// inheritance).
func authInterceptor(d Deps, reg *metrics.Registry, gate *lifecycle.PhaseGate) connect.ServerInterceptor {
	return func(next connect.ServerFunc) connect.ServerFunc {
		return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			if !d.AuthEnabled {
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
			snap := ab.AuthSnapshot()
			if snap == nil {
				return dberr.New(reasons.LeaderUnavailable, "the server is starting, and serves no request until it opened its data")
			}
			now := d.Clock.Now()
			p, err := auth.AuthenticateBearer(secret, now, snap)
			if err != nil {
				recordAuthFailure(reg, err)
				return err
			}
			lp, err := auth.VerifyLiveCredential(p, now, snap)
			if err != nil {
				recordAuthFailure(reg, err)
				return err
			}
			if tokID, hasID := p.TokenID().Get(); hasID {
				ab.RecordTokenUse(tokID, now)
			}
			switch {
			case strings.HasPrefix(spec.Procedure, "/osmia.v1.TestService/"):
				if _, err := auth.AuthorizeTestService(lp); err != nil {
					return err
				}
			case spec.Procedure == osmiav1connect.DatabaseServiceGetServerInfoProcedure:
			default:
				if err := auth.AuthorizeUnscopedAdmin(lp); err != nil {
					return err
				}
			}
			return next(withPrincipal(ctx, p), spec, stream)
		}
	}
}

func writeMetricsUnauthorized(w http.ResponseWriter, reg *metrics.Registry, cause authfailures.Item) {
	reg.AuthFailed(cause)
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
}

// metricsHandler gates /metrics according to d.AuthEnabled:
//   - Disabled: serves metrics with 200.
//   - Enabled, missing or malformed token: 401 with WWW-Authenticate: Bearer.
//   - Enabled, syntactically valid static token or 3-part JWT before
//     AuthBackend attaches: 503 with no token_unknown or issuer_unknown count.
//   - Enabled, attached credential failure: 401 with WWW-Authenticate: Bearer.
//   - Enabled, missing MetricsCap: 403.
//   - Enabled, authorized: records static token usage and serves metrics.
func metricsHandler(d Deps, reg *metrics.Registry, gate *lifecycle.PhaseGate) http.Handler {
	inner := reg.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !d.AuthEnabled {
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
		var snap authz.Snapshot
		if attached {
			snap = ab.AuthSnapshot()
		}
		if !attached || snap == nil {
			_, err := auth.AuthenticateBearer(secret, now, nil)
			if af, ok := errors.AsType[*auth.AuthFailureError](err); ok && (af.Cause == authfailures.TokenMissing || af.Cause == authfailures.TokenMalformed) {
				writeMetricsUnauthorized(w, reg, af.Cause)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		p, err := auth.AuthenticateBearer(secret, now, snap)
		if err != nil {
			if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
				writeMetricsUnauthorized(w, reg, af.Cause)
				return
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		lp, err := auth.VerifyLiveCredential(p, now, snap)
		if err != nil {
			if af, ok := errors.AsType[*auth.AuthFailureError](err); ok {
				writeMetricsUnauthorized(w, reg, af.Cause)
				return
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if _, err := auth.AuthorizeMetrics(lp); err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if tokID, hasID := p.TokenID().Get(); hasID {
			ab.RecordTokenUse(tokID, now)
		}
		inner.ServeHTTP(w, r)
	})
}
