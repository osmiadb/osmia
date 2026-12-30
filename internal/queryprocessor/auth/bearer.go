package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// jwtNotYetValidSkew is the fixed allowance before a JWT's nbf claim.
const jwtNotYetValidSkew = 60 * time.Second

func newIssuerKeysUnavailable() *AuthFailureError {
	return &AuthFailureError{
		Cause: authfailures.IssuerKeysUnavailable,
		Err:   dberr.New(reasons.IssuerKeysUnavailable, "the public keys of the matching token issuer are not yet available"),
	}
}

// AuthenticateBearer verifies a bearer credential across all 15 stages in
// exact failure-cause order against snap and keys at now. Passing a nil snap
// classifies stage 1 (token_missing) and stage 2 (token_malformed) without
// dereferencing snap or keys. On static token misses it performs a
// constant-time comparison against a 32-byte zero digest so lookup hits and
// misses share the same comparison path. On failure it returns
// *AuthFailureError with a non-zero authfailures.Item and never echoes
// credential bytes.
func AuthenticateBearer(ctx context.Context, secret fencetoken.BearerSecret, now clock.Wall, snap authz.Snapshot, keys IssuerKeySource) (authz.Principal, *AuthFailureError) {
	// Stage 1: token_missing.
	raw := secret.Raw()
	if raw == "" {
		return authz.Principal{}, newAuthFailure(authfailures.TokenMissing)
	}
	// Stage 2: token_malformed.
	digest, err := fencetoken.ParseStaticToken(raw)
	if err == nil {
		return authenticateStaticToken(digest, now, snap)
	}
	jwt, err := jose.ParseUnverifiedJWT(raw)
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.TokenMalformed)
	}
	return authenticateJWT(ctx, jwt, now, snap, keys)
}

func authenticateStaticToken(digest fencetoken.StaticDigest, now clock.Wall, snap authz.Snapshot) (authz.Principal, *AuthFailureError) {
	sum := digest.Sum()
	var (
		entry authz.TokenEntry
		found bool
	)
	if snap != nil {
		entry, found = snap.LookupTokenByDigest(authz.NewTokenDigest(sum))
	}
	var target [sha256.Size]byte
	if found {
		target = entry.Digest.Sum()
	}
	match := subtle.ConstantTimeCompare(sum[:], target[:])
	// Stage 3: token_unknown.
	if !found || match != 1 {
		return authz.Principal{}, newAuthFailure(authfailures.TokenUnknown)
	}
	// Stage 4: token_expired.
	if exp, hasExp := entry.ExpiresAt.Get(); hasExp && !now.Before(clock.WallOf(exp)) {
		return authz.Principal{}, newAuthFailure(authfailures.TokenExpired)
	}
	// Stage 15 (static token): role_unknown.
	if len(snap.ExpandRoles([]authz.RoleName{entry.Role})) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.RoleUnknown)
	}
	cred, err := authz.NewStaticTokenCredential(entry.ID, entry.Name, entry.Generation)
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.TokenUnknown)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.UnboundScope(),
		Roles:      []authz.RoleName{entry.Role},
		ExpiresAt:  entry.ExpiresAt,
	})
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.TokenUnknown)
	}
	return p, nil
}

func authenticateJWT(ctx context.Context, jwt jose.UnverifiedJWT, now clock.Wall, snap authz.Snapshot, keys IssuerKeySource) (authz.Principal, *AuthFailureError) {
	// Stage 5: issuer_unknown.
	if snap == nil {
		return authz.Principal{}, newAuthFailure(authfailures.IssuerUnknown)
	}
	iss, ok := jwt.Issuer()
	if !ok {
		return authz.Principal{}, newAuthFailure(authfailures.IssuerUnknown)
	}
	byIss := snap.IssuersByClaim(iss)
	if len(byIss) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.IssuerUnknown)
	}

	// Stage 6: audience_mismatch.
	auds, ok := jwt.Audiences()
	if !ok {
		return authz.Principal{}, newAuthFailure(authfailures.AudienceMismatch)
	}
	var byAud []authz.IssuerEntry
	for _, entry := range byIss {
		if slices.Contains(auds, entry.Audience.String()) {
			byAud = append(byAud, entry)
		}
	}
	if len(byAud) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.AudienceMismatch)
	}

	// Stage 7: subject_mismatch.
	rawSub, ok := jwt.Subject()
	if !ok {
		return authz.Principal{}, newAuthFailure(authfailures.SubjectMismatch)
	}
	var matched []authz.IssuerEntry
	for _, entry := range byAud {
		pinned, hasPin := entry.Subject.Get()
		if !hasPin || pinned.EqualString(rawSub) {
			matched = append(matched, entry)
		}
	}
	if len(matched) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.SubjectMismatch)
	}

	// Stage 8: audience_ambiguous.
	if len(matched) > 1 {
		return authz.Principal{}, newAuthFailure(authfailures.AudienceAmbiguous)
	}
	issuer := matched[0]

	// Stage 9: issuer_keys_unavailable.
	if keys == nil {
		return authz.Principal{}, newIssuerKeysUnavailable()
	}
	initialKeys := keys.LookupKeys(ctx, issuer, opt.None[string]())
	ks, ready := lookupReadyKeySet(initialKeys)
	if !ready {
		return authz.Principal{}, newIssuerKeysUnavailable()
	}

	// Stage 10: key_unknown. Validate header before triggering any unknown-kid refresh.
	header, err := jwt.CheckHeader()
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.KeyUnknown)
	}
	candidates := ks.Match(header.Alg, header.KeyID)
	if len(candidates) == 0 {
		if kid, hasKID := header.KeyID.Get(); hasKID {
			refreshed := keys.LookupKeys(ctx, issuer, opt.Some(kid))
			ks2, ok2 := lookupReadyKeySet(refreshed)
			if !ok2 {
				return authz.Principal{}, newIssuerKeysUnavailable()
			}
			candidates = ks2.Match(header.Alg, header.KeyID)
		}
	}
	if len(candidates) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.KeyUnknown)
	}

	// Stage 11: signature_invalid.
	verified := false
	for _, k := range candidates {
		if jwt.VerifySignature(k, header.Alg) {
			verified = true
			break
		}
	}
	if !verified {
		return authz.Principal{}, newAuthFailure(authfailures.SignatureInvalid)
	}

	// Stage 12: claim_invalid.
	sub, err := authz.ParseSubject(rawSub)
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
	}
	exp, err := jwt.Exp()
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
	}
	nbfOpt, err := jwt.Nbf()
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
	}
	directRoles := issuer.Roles
	if roleClaim, hasRoleClaim := issuer.RoleClaim.Get(); hasRoleClaim {
		rawRoles, err := jwt.RoleClaim(roleClaim.String())
		if err != nil {
			return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
		}
		directRoles = intersectIssuerRoles(issuer.Roles, rawRoles)
	}
	scope := authz.UnboundScope()
	if tb, hasTenant := issuer.TenantBinding.Get(); hasTenant {
		rawTenant, err := jwt.TenantClaim(tb.Claim.String())
		if err != nil {
			return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
		}
		tk, err := tenant.ParseOfKind(tb.TypeID, tb.BaseKind, rawTenant, "the tenant claim of the JWT")
		if err != nil {
			return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
		}
		scope = authz.TenantScope(tk)
	}

	// Stage 13: jwt_expired (0s skew).
	if !now.Before(clock.WallOf(exp)) {
		return authz.Principal{}, newAuthFailure(authfailures.JwtExpired)
	}

	// Stage 14: jwt_not_yet_valid (60s skew; exact nbf - 60s passes).
	if nbf, hasNbf := nbfOpt.Get(); hasNbf && now.Before(clock.WallOf(nbf.Add(-jwtNotYetValidSkew))) {
		return authz.Principal{}, newAuthFailure(authfailures.JwtNotYetValid)
	}

	// Stage 15: role_unknown.
	if len(directRoles) == 0 || len(snap.ExpandRoles(directRoles)) == 0 {
		return authz.Principal{}, newAuthFailure(authfailures.RoleUnknown)
	}

	cred, err := authz.NewJWTCredential(issuer.ID, issuer.Name, issuer.Generation, sub)
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.IssuerUnknown)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      scope,
		Roles:      directRoles,
		ExpiresAt:  opt.Some(exp),
	})
	if err != nil {
		return authz.Principal{}, newAuthFailure(authfailures.ClaimInvalid)
	}
	return p, nil
}

func lookupReadyKeySet(res KeyLookupResult) (jose.KeySet, bool) {
	if !res.Valid() {
		return jose.KeySet{}, false
	}
	type result struct {
		ks jose.KeySet
		ok bool
	}
	r := res.Match(KeyLookupResultCases[result]{
		Unavailable: func() result { return result{} },
		Ready:       func(ks jose.KeySet) result { return result{ks: ks, ok: true} },
	})
	return r.ks, r.ok
}

func intersectIssuerRoles(allowed []authz.RoleName, claimed []string) []authz.RoleName {
	var out []authz.RoleName
	for _, r := range allowed {
		if slices.Contains(claimed, r.String()) {
			out = append(out, r)
		}
	}
	return out
}
