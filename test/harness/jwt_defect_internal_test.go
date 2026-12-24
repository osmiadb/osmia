//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

func runJWTDefectScenario(
	ctx context.Context,
	root string,
	s Seed,
	defects []string,
	scenario func(ctx context.Context, env *jwksFaultEnv, srv *jwkstest.Server, key jwkstest.SigningKey, iss jwksIssuerDef, issID uint64, p0 *serverProcess, admin *serverClient) error,
) (result *Result, injected int, err error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, 0, err
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("jwt-defect-seed-%s-", s))
	if err != nil {
		return nil, 0, err
	}
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	keepErr := func(err error) (*Result, int, error) {
		res.Kept = dir
		if kerr := res.Keep(dir); kerr != nil {
			err = errors.Join(err, kerr)
		}
		return nil, 0, err
	}

	key := jwkstest.P256().WithKID(jwksFaultKid1).WithAlg("ES256")
	srv, err := startJWKSFake(key.PublicJWK())
	if err != nil {
		return keepErr(err)
	}
	defer func() {
		if cerr := srv.Close(); cerr != nil {
			result = nil
			injected = 0
			err = errors.Join(err, cerr)
		}
	}()

	env, err := newJWKSFaultEnv(dir, s, defects, res)
	if err != nil {
		return keepErr(err)
	}
	iss := jwksIssuerDef{
		name:      "iss_defect",
		issuer:    env.issuerBase() + "/defect",
		audience:  jwksFaultAudV1,
		roles:     []string{jwksFaultRole},
		roleClaim: jwksFaultRoleClaim,
		bound:     true,
	}

	p0, ctl0, scenes0, err := env.startLife(ctx, 0)
	if err != nil {
		return keepErr(err)
	}
	defer func() { _ = ctl0.close() }()

	driveErr := func() error {
		admin, err := newServerClient(p0.addr, history.EntryGRPC, env.adminAuth)
		if err != nil {
			return err
		}
		defer admin.close()
		for _, op := range jwksSetupBaseOps([]jwksIssuerDef{iss}, srv.URL(), false, false, false) {
			end, _, err := admin.sendOpEnd(ctx, 0, 0, op, "", env.rec)
			if err != nil {
				return err
			}
			if end.Outcome != history.OK {
				return fmt.Errorf("setup op failed: %+v", end)
			}
		}
		if err := awaitIssuerFetchStat(ctx, admin, iss.name, false, true); err != nil {
			return err
		}
		issIDs, err := env.lookupIssuerIDs(ctx)
		if err != nil {
			return err
		}
		return scenario(ctx, env, srv, key, iss, issIDs[iss.name], p0, admin)
	}()
	clean, stopErr := env.stopClean(0, p0, scenes0)
	if err := errors.Join(driveErr, stopErr); err != nil {
		return keepErr(err)
	}
	if err := env.finalize(ctx, clean); err != nil {
		return keepErr(err)
	}
	if len(res.Violations) == 0 {
		if err := os.RemoveAll(dir); err != nil {
			return nil, 0, err
		}
		return res, 1, nil
	}
	res.Kept = dir
	if err := res.Keep(dir); err != nil {
		return nil, 0, err
	}
	return res, 1, nil
}

// TestRunFaultsJWTIgnoresTenantScope verifies that jwt_ignores_tenant_scope
// lets a tenant-bound JWT target another existing tenant and is caught by
// authcheck as a TN-3 bound-tenant violation.
func TestRunFaultsJWTIgnoresTenantScope(t *testing.T) {
	checkDefect(t, testport.JWTIgnoresTenantScope, ofViolation("TN-3", "outside bound tenant"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJWTDefectScenario(ctx, root, s, defects, func(ctx context.Context, env *jwksFaultEnv, _ *jwkstest.Server, key jwkstest.SigningKey, iss jwksIssuerDef, issID uint64, p0 *serverProcess, admin *serverClient) error {
			// Seed both t0 and foreign existing tenant t1.
			for _, tn := range []string{jwksFaultTenant0, jwksFaultTenant1} {
				end, _, err := admin.sendOpEnd(ctx, 0, 0, env.insertOp(tn, 1, 10), "", env.rec)
				if err != nil {
					return err
				}
				if end.Outcome != history.OK {
					return fmt.Errorf("seed tenant %s failed: %+v", tn, end)
				}
			}
			callerID, err := env.secrets.mint(jwksMintParams{
				key:        key,
				kid:        jwksFaultKid1,
				issuer:     iss,
				issuerID:   issID,
				generation: 1,
				subject:    "jwks-def-scope-sub",
				expiresAt:  env.curClock.Add(2 * time.Hour),
				roles:      []string{jwksFaultRole},
				tenantID:   jwksFaultTenant0,
			})
			if err != nil {
				return err
			}
			c, err := newServerClient(p0.addr, history.EntryGRPC, callerID)
			if err != nil {
				return err
			}
			defer c.close()
			// Target existing foreign tenant t1; do not abort on OK so authcheck reports TN-3.
			_, _, err = c.sendOpEnd(ctx, 0, 1, env.insertOp(jwksFaultTenant1, 2, 20), "", env.rec)
			return err
		})
	})
}

// TestRunFaultsJWKSClearsCacheOnFailure verifies that
// jwks_clears_cache_on_failure drops cached keys on a failed +10m refresh and
// is caught by authcheck as a JWKS-CACHE-1 violation.
func TestRunFaultsJWKSClearsCacheOnFailure(t *testing.T) {
	checkDefect(t, testport.JWKSClearsCacheOnFailure, ofViolation("JWKS-CACHE-1", "previously fetched issuer"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJWTDefectScenario(ctx, root, s, defects, func(ctx context.Context, env *jwksFaultEnv, srv *jwkstest.Server, key jwkstest.SigningKey, iss jwksIssuerDef, issID uint64, p0 *serverProcess, admin *serverClient) error {
			if end, _, err := admin.sendOpEnd(ctx, 0, 0, env.insertOp(jwksFaultTenant0, 1, 10), "", env.rec); err != nil {
				return err
			} else if end.Outcome != history.OK {
				return fmt.Errorf("seed row failed: %+v", end)
			}
			callerID, err := env.secrets.mint(jwksMintParams{
				key:        key,
				kid:        jwksFaultKid1,
				issuer:     iss,
				issuerID:   issID,
				generation: 1,
				subject:    "jwks-def-cache-sub",
				expiresAt:  env.curClock.Add(2 * time.Hour),
				roles:      []string{jwksFaultRole},
				tenantID:   jwksFaultTenant0,
			})
			if err != nil {
				return err
			}
			c, err := newServerClient(p0.addr, history.EntryGRPC, callerID)
			if err != nil {
				return err
			}
			defer c.close()
			if end, _, err := c.sendOpEnd(ctx, 0, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec); err != nil {
				return err
			} else if end.Outcome != history.OK {
				return fmt.Errorf("initial cached JWT SELECT failed: %+v", end)
			}
			before := srv.WitnessedFaults()
			srv.SetFault(jwkstest.Status(http.StatusInternalServerError))
			if _, err := env.advanceClock(p0.control, jwksFaultRefreshGap); err != nil {
				return err
			}
			if err := waitServerCounter(ctx, "defect refresh 500", srv.WitnessedFaults, before); err != nil {
				return err
			}
			if err := awaitIssuerFetchStat(ctx, admin, iss.name, true, true); err != nil {
				return err
			}
			// Send valid kid_1 JWT during failure cooldown; do not abort on UNAVAILABLE so authcheck reports JWKS-CACHE-1.
			_, _, err = c.sendOpEnd(ctx, 0, 1, jwksSelectOp(jwksFaultTenant0, 1), "", env.rec)
			return err
		})
	})
}
