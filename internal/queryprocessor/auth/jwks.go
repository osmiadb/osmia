package auth

import (
	"context"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
)

// IssuerKeySource returns cached JWKS signing keys for a live TOKEN ISSUER.
// Implementations must never run outbound HTTP requests inline on the caller's
// goroutine and must return promptly when ctx is canceled while waiting for an
// in-flight background fetch.
type IssuerKeySource interface {
	LookupKeys(ctx context.Context, issuer authz.IssuerEntry, wantKid opt.Val[string]) KeyLookupResult
}

// KeyLookupResult is the sealed result of IssuerKeySource.LookupKeys. Its zero
// value is invalid.
type KeyLookupResult struct {
	impl keyLookupKind
}

//sumtype:decl
type keyLookupKind interface {
	acceptKeyLookup(keyLookupVisitor)
}

type keyLookupVisitor interface {
	unavailable()
	ready(jose.KeySet)
}

type keysUnavailable struct{}
type keysReady struct{ keys jose.KeySet }

func (keysUnavailable) acceptKeyLookup(v keyLookupVisitor) { v.unavailable() }
func (r keysReady) acceptKeyLookup(v keyLookupVisitor)     { v.ready(r.keys) }

// KeyLookupResultCases handles every KeyLookupResult variant.
//
//exhaustruct:enforce
type KeyLookupResultCases[R any] struct {
	Unavailable func() R
	Ready       func(jose.KeySet) R
}

type keyLookupMatcher[R any] struct {
	cases KeyLookupResultCases[R]
	out   R
}

func (m *keyLookupMatcher[R]) unavailable()        { m.out = m.cases.Unavailable() }
func (m *keyLookupMatcher[R]) ready(k jose.KeySet) { m.out = m.cases.Ready(k) }

// KeysUnavailable returns a KeyLookupResult indicating that no cached JWKS is
// available for the requested issuer yet.
func KeysUnavailable() KeyLookupResult { return KeyLookupResult{impl: keysUnavailable{}} }

// KeysReady returns a KeyLookupResult carrying the issuer's cached KeySet.
func KeysReady(keys jose.KeySet) KeyLookupResult { return KeyLookupResult{impl: keysReady{keys: keys}} }

// Valid reports whether r was constructed by KeysUnavailable or KeysReady.
func (r KeyLookupResult) Valid() bool { return r.impl != nil }

// Match dispatches exhaustively over r. Calling Match on a zero
// KeyLookupResult panics.
func (r KeyLookupResult) Match[R any](cases KeyLookupResultCases[R]) R {
	m := &keyLookupMatcher[R]{cases: cases}
	r.impl.acceptKeyLookup(m)
	return m.out
}
