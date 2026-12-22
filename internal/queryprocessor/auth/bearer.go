package auth

import (
	"crypto/sha256"
	"crypto/subtle"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/authfailures"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// AuthenticateBearer verifies a bearer credential across stages 1-5 against
// snap at now. On static token misses it performs a constant-time comparison
// against a 32-byte zero digest so lookup hits and misses share the same
// comparison path. On failure it returns *AuthFailureError with a non-zero
// authfailures.Item and never echoes credential bytes.
func AuthenticateBearer(secret fencetoken.BearerSecret, now time.Time, snap authz.Snapshot) (authz.Principal, *AuthFailureError) {
	raw := secret.Raw()
	if raw == "" {
		return authz.Principal{}, newAuthFailure(authfailures.TokenMissing)
	}
	digest, err := fencetoken.ParseStaticToken(raw)
	if err != nil {
		if looksLikeJWT(raw) {
			return authz.Principal{}, newAuthFailure(authfailures.IssuerUnknown)
		}
		return authz.Principal{}, newAuthFailure(authfailures.TokenMalformed)
	}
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
	if !found || match != 1 {
		return authz.Principal{}, newAuthFailure(authfailures.TokenUnknown)
	}
	if exp, hasExp := entry.ExpiresAt.Get(); hasExp && !now.Before(exp) {
		return authz.Principal{}, newAuthFailure(authfailures.TokenExpired)
	}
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

// looksLikeJWT reports whether s has exactly three dot-separated non-empty
// segments containing only RFC 6750 / base64url ASCII characters.
func looksLikeJWT(s string) bool {
	p1, rest, ok := strings.Cut(s, ".")
	if !ok || p1 == "" {
		return false
	}
	p2, p3, ok := strings.Cut(rest, ".")
	if !ok || p2 == "" || p3 == "" || strings.ContainsRune(p3, '.') {
		return false
	}
	return isBase64URLASCII(p1) && isBase64URLASCII(p2) && isBase64URLASCII(p3)
}

func isBase64URLASCII(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}
