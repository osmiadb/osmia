package auth

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/auth/jose"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func TestKeyLookupResultSealedUnion(t *testing.T) {
	var zero KeyLookupResult
	if zero.Valid() {
		t.Fatal("zero KeyLookupResult must be invalid")
	}

	unavail := KeysUnavailable()
	if !unavail.Valid() {
		t.Fatal("KeysUnavailable must be valid")
	}
	gotUnavail := unavail.Match(KeyLookupResultCases[bool]{
		Unavailable: func() bool { return true },
		Ready:       func(jose.KeySet) bool { return false },
	})
	if !gotUnavail {
		t.Fatal("KeysUnavailable matched Ready branch")
	}

	raw, err := jwkstest.EncodeJWKS(jwkstest.P256().WithKID("k1").WithAlg("ES256").PublicJWK())
	if err != nil {
		t.Fatalf("EncodeJWKS: %v", err)
	}
	ks, err := jose.DecodeJWKS(raw)
	if err != nil {
		t.Fatalf("DecodeJWKS: %v", err)
	}
	ready := KeysReady(ks)
	if !ready.Valid() {
		t.Fatal("KeysReady must be valid")
	}
	gotKID := ready.Match(KeyLookupResultCases[bool]{
		Unavailable: func() bool { return false },
		Ready:       func(got jose.KeySet) bool { return got.Len() == 1 && got.HasKeyID("k1") },
	})
	if !gotKID {
		t.Fatal("KeysReady did not preserve decoded KeySet")
	}
}
