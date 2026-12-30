package auth

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

func TestTokenExpiryFollowsWallClockAcrossBackwardStep(t *testing.T) {
	expiry := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	raw, digest := mustToken(t, 0x41)
	tokName := mustName(t, authz.ParseTokenName, "wall_exp")
	snap := memSnapshot{
		enabled: true,
		tokens: []authz.TokenEntry{{
			ID:         777,
			Name:       tokName,
			Role:       authz.RoleMonitor(),
			Digest:     digest,
			Generation: 1,
			ExpiresAt:  opt.Some(expiry),
		}},
	}
	before := clock.WallOf(expiry.Add(-time.Millisecond))
	atExpiry := clock.WallOf(expiry)

	p, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), before, snap, nil)
	if af != nil {
		t.Fatalf("static token at T-1ms failed AuthenticateBearer: %v", af)
	}
	if _, af := VerifyLiveCredential(p, before, snap); af != nil {
		t.Fatalf("static token at T-1ms failed VerifyLiveCredential: %v", af)
	}

	if _, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), atExpiry, snap, nil); af == nil || af.Cause != authfailures.TokenExpired {
		t.Fatalf("static token at T = %v, want TokenExpired", af)
	}
	if _, af := VerifyLiveCredential(p, atExpiry, snap); af == nil || af.Cause != authfailures.TokenExpired {
		t.Fatalf("static token VerifyLiveCredential at T = %v, want TokenExpired", af)
	}

	// Wall clock steps back over T to T-1ms: credential succeeds again.
	if _, af := AuthenticateBearer(t.Context(), fencetoken.NewBearerSecret(raw), before, snap, nil); af != nil {
		t.Fatalf("static token after wall stepped back to T-1ms failed AuthenticateBearer: %v", af)
	}
	if _, af := VerifyLiveCredential(p, before, snap); af != nil {
		t.Fatalf("static token after wall stepped back to T-1ms failed VerifyLiveCredential: %v", af)
	}

	// Same check for JWT credential expiry.
	iss := mustName(t, authz.ParseIssuerName, "wall_idp")
	sub, err := authz.ParseSubject("sub-wall")
	if err != nil {
		t.Fatal(err)
	}
	jwtCred, err := authz.NewJWTCredential(1, iss, 1, sub)
	if err != nil {
		t.Fatal(err)
	}
	jp, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(jwtCred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{authz.RoleMonitor()},
		ExpiresAt:  opt.Some(expiry),
	})
	if err != nil {
		t.Fatal(err)
	}
	jwtSnap := memSnapshot{
		enabled: true,
		issuers: []authz.IssuerEntry{{ID: 1, Name: iss, Generation: 1, Roles: []authz.RoleName{authz.RoleMonitor()}}},
	}
	if _, af := VerifyLiveCredential(jp, before, jwtSnap); af != nil {
		t.Fatalf("JWT at T-1ms failed: %v", af)
	}
	if _, af := VerifyLiveCredential(jp, atExpiry, jwtSnap); af == nil || af.Cause != authfailures.JwtExpired {
		t.Fatalf("JWT at T = %v, want JwtExpired", af)
	}
	if _, af := VerifyLiveCredential(jp, before, jwtSnap); af != nil {
		t.Fatalf("JWT after wall stepped back to T-1ms failed: %v", af)
	}
}
