package jose

import (
	"bytes"
	"crypto"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func mustDecodeJWKS(t *testing.T, body []byte) KeySet {
	t.Helper()
	ks, err := DecodeJWKS(body)
	if err != nil {
		t.Fatalf("DecodeJWKS failed: %v", err)
	}
	return ks
}

func mustEncodeJWKS(t *testing.T, keys ...jwkstest.JWK) []byte {
	t.Helper()
	b, err := jwkstest.EncodeJWKS(keys...)
	if err != nil {
		t.Fatalf("EncodeJWKS failed: %v", err)
	}
	return b
}

func baseClaims() map[string]any {
	return map[string]any{
		"iss": "https://issuer.example",
		"aud": "osmia-db",
		"sub": "user-123",
		"exp": int64(1900000000),
		"nbf": int64(1700000000),
	}
}

func TestAllNineAlgorithmsVerifyAndRejectTampering(t *testing.T) {
	t.Parallel()
	cases := []struct {
		alg   string
		key   jwkstest.SigningKey
		wrong jwkstest.SigningKey
	}{
		{"RS256", jwkstest.RSA2048().WithKID("k1"), jwkstest.RSA2048Alt().WithKID("k1")},
		{"RS384", jwkstest.RSA3072().WithKID("k2"), jwkstest.RSA2048().WithKID("k2")},
		{"RS512", jwkstest.RSA4096().WithKID("k3"), jwkstest.RSA3072().WithKID("k3")},
		{"PS256", jwkstest.RSA2048().WithKID("k4"), jwkstest.RSA2048Alt().WithKID("k4")},
		{"PS384", jwkstest.RSA3072().WithKID("k5"), jwkstest.RSA2048().WithKID("k5")},
		{"PS512", jwkstest.RSA4096().WithKID("k6"), jwkstest.RSA3072().WithKID("k6")},
		{"ES256", jwkstest.P256().WithKID("k7"), jwkstest.P256Alt().WithKID("k7")},
		{"ES384", jwkstest.P384().WithKID("k8"), jwkstest.P384Alt().WithKID("k8")},
		{"ES512", jwkstest.P521().WithKID("k9"), jwkstest.P521Alt().WithKID("k9")},
	}
	for _, tc := range cases {
		t.Run(tc.alg, func(t *testing.T) {
			t.Parallel()
			alg, ok := ParseAlg(tc.alg)
			if !ok || !alg.Valid() || alg.String() != tc.alg {
				t.Fatalf("ParseAlg(%q) = (%v, %v)", tc.alg, alg, ok)
			}
			jwk := tc.key.WithAlg(tc.alg).WithUse("sig").WithKeyOps("verify").PublicJWK()
			ks := mustDecodeJWKS(t, mustEncodeJWKS(t, jwk))
			raw, err := jwkstest.MintJWT(tc.key, tc.alg, opt.Some(jwk.KID), baseClaims())
			if err != nil {
				t.Fatalf("MintJWT: %v", err)
			}
			tok, err := ParseUnverifiedJWT(raw)
			if err != nil {
				t.Fatalf("ParseUnverifiedJWT: %v", err)
			}
			hdr, err := tok.CheckHeader()
			if err != nil {
				t.Fatalf("CheckHeader: %v", err)
			}
			if hdr.Alg != alg {
				t.Fatalf("hdr.Alg = %v, want %v", hdr.Alg, alg)
			}
			kid, hasKID := hdr.KeyID.Get()
			if !hasKID || kid != jwk.KID {
				t.Fatalf("hdr.KeyID = (%q, %v), want (%q, true)", kid, hasKID, jwk.KID)
			}
			matches := ks.Match(hdr.Alg, hdr.KeyID)
			if len(matches) != 1 {
				t.Fatalf("Match returned %d keys, want 1", len(matches))
			}
			if !tok.VerifySignature(matches[0], hdr.Alg) {
				t.Fatalf("VerifySignature failed for valid %s token", tc.alg)
			}

			// Mismatched algorithm passed to VerifySignature fails.
			otherAlg := AlgRS256
			if alg == AlgRS256 {
				otherAlg = AlgPS256
			}
			if tok.VerifySignature(matches[0], otherAlg) {
				t.Fatalf("VerifySignature accepted mismatched alg %v", otherAlg)
			}

			// Wrong key fails for all nine algorithms including ES384 and ES512.
			wrongKS := mustDecodeJWKS(t, mustEncodeJWKS(t, tc.wrong.WithAlg(tc.alg).PublicJWK()))
			wrongMatches := wrongKS.Match(hdr.Alg, hdr.KeyID)
			if len(wrongMatches) != 1 {
				t.Fatalf("wrong Match returned %d keys", len(wrongMatches))
			}
			if tok.VerifySignature(wrongMatches[0], hdr.Alg) {
				t.Fatalf("VerifySignature accepted wrong key for %s", tc.alg)
			}

			// Single-byte flip in signature fails.
			parts := strings.Split(raw, ".")
			sigBytes, err := base64.RawURLEncoding.Strict().DecodeString(parts[2])
			if err != nil {
				t.Fatalf("decode sig: %v", err)
			}
			sigBytes[len(sigBytes)-1] ^= 0x01
			tampered := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString(sigBytes)
			tamperedTok, err := ParseUnverifiedJWT(tampered)
			if err != nil {
				t.Fatalf("ParseUnverifiedJWT(tampered): %v", err)
			}
			if tamperedTok.VerifySignature(matches[0], hdr.Alg) {
				t.Fatalf("VerifySignature accepted tampered signature for %s", tc.alg)
			}
		})
	}
}

func TestPSSRejectsNonHashSaltLength(t *testing.T) {
	t.Parallel()
	key := jwkstest.RSA2048().WithKID("pss")
	ks := mustDecodeJWKS(t, mustEncodeJWKS(t, key.PublicJWK()))
	pub := ks.Match(AlgPS256, opt.Some("pss"))[0]

	hdrJSON := []byte(`{"alg":"PS256","kid":"pss"}`)
	payloadJSON := []byte(`{"iss":"https://issuer.example","aud":"a","sub":"s","exp":1900000000}`)
	input := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	sum := sha256.Sum256([]byte(input))

	priv := key.RSAPrivateKey()
	sig, err := rsa.SignPSS(rand.Reader, priv, crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: 20})
	if err != nil {
		t.Fatalf("SignPSS: %v", err)
	}
	raw := input + "." + base64.RawURLEncoding.EncodeToString(sig)
	tok, err := ParseUnverifiedJWT(raw)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT: %v", err)
	}
	if tok.VerifySignature(pub, AlgPS256) {
		t.Fatal("VerifySignature accepted PS256 signature with salt length 20 instead of hash length 32")
	}
}

func TestRejectsDERECDSASignaturesAndMalformedECSigLengths(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		alg string
		key jwkstest.SigningKey
	}{
		{"ES256", jwkstest.P256().WithKID("e")},
		{"ES384", jwkstest.P384().WithKID("e")},
		{"ES512", jwkstest.P521().WithKID("e")},
	} {
		t.Run(tc.alg, func(t *testing.T) {
			t.Parallel()
			alg, _ := ParseAlg(tc.alg)
			ks := mustDecodeJWKS(t, mustEncodeJWKS(t, tc.key.PublicJWK()))
			pub := ks.Match(alg, opt.Some("e"))[0]
			hdr := []byte(`{"alg":"` + tc.alg + `","kid":"e"}`)
			payload := []byte(`{"iss":"i","aud":"a","sub":"s","exp":1900000000}`)

			derRaw, err := jwkstest.SignDERECDSA(tc.key, tc.alg, hdr, payload)
			if err != nil {
				t.Fatalf("SignDERECDSA: %v", err)
			}
			derTok, err := ParseUnverifiedJWT(derRaw)
			if err != nil {
				t.Fatalf("ParseUnverifiedJWT(der): %v", err)
			}
			if derTok.VerifySignature(pub, alg) {
				t.Fatalf("VerifySignature accepted DER-encoded %s signature", tc.alg)
			}

			badLen := alg.rawSigLen() - 1
			shortTok, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, payload, make([]byte, badLen)))
			if err != nil {
				t.Fatalf("ParseUnverifiedJWT(short): %v", err)
			}
			if shortTok.VerifySignature(pub, alg) {
				t.Fatalf("VerifySignature accepted short %s signature", tc.alg)
			}
		})
	}
}

func TestUnsecuredNoneAndEmptySignatureAndRejectedAlgs(t *testing.T) {
	t.Parallel()
	// RFC 7519 Section 6.1 unsecured token h.p. with alg:"none".
	noneHdr := []byte(`{"alg":"none"}`)
	payload := []byte(`{"iss":"joe","aud":"osmia","sub":"s","exp":1900000000}`)
	noneEmpty := jwkstest.MintRawJWT(noneHdr, payload, nil)
	if !strings.HasSuffix(noneEmpty, ".") {
		t.Fatalf("expected empty trailing signature segment in %q", noneEmpty)
	}
	tok, err := ParseUnverifiedJWT(noneEmpty)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(alg:none h.p.) failed: %v", err)
	}
	if iss, ok := tok.Issuer(); !ok || iss != "joe" {
		t.Fatalf("Issuer() = (%q, %v), want (\"joe\", true)", iss, ok)
	}
	if _, err := tok.CheckHeader(); err == nil {
		t.Fatal("CheckHeader accepted alg:none")
	}

	// alg:"none" with non-empty signature also reaches CheckHeader and fails.
	noneSig := jwkstest.MintRawJWT(noneHdr, payload, []byte{1, 2, 3})
	tokSig, err := ParseUnverifiedJWT(noneSig)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(alg:none h.p.sig): %v", err)
	}
	if _, err := tokSig.CheckHeader(); err == nil {
		t.Fatal("CheckHeader accepted alg:none with signature")
	}

	// Valid alg with empty signature passes CheckHeader and fails VerifySignature.
	rsaKey := jwkstest.RSA2048().WithKID("r1")
	ks := mustDecodeJWKS(t, mustEncodeJWKS(t, rsaKey.PublicJWK()))
	pub := ks.Match(AlgRS256, opt.Some("r1"))[0]
	emptyRS256 := jwkstest.MintRawJWT([]byte(`{"alg":"RS256","kid":"r1"}`), payload, nil)
	tokEmpty, err := ParseUnverifiedJWT(emptyRS256)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(empty sig RS256): %v", err)
	}
	if _, err := tokEmpty.CheckHeader(); err != nil {
		t.Fatalf("CheckHeader(empty sig RS256) failed: %v", err)
	}
	if tokEmpty.VerifySignature(pub, AlgRS256) {
		t.Fatal("VerifySignature accepted empty RS256 signature")
	}

	// HS256 and other disallowed algorithms fail CheckHeader.
	hsRaw := jwkstest.MintHS256JWT([]byte("secret"), []byte(`{"alg":"HS256"}`), payload)
	hsTok, err := ParseUnverifiedJWT(hsRaw)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(HS256): %v", err)
	}
	if _, err := hsTok.CheckHeader(); err == nil {
		t.Fatal("CheckHeader accepted HS256")
	}

	for _, badAlg := range []string{"none", "NONE", "HS256", "HS384", "HS512", "EdDSA", "ES256K", "secp256k1", "RS1024", ""} {
		if a, ok := ParseAlg(badAlg); ok || a.Valid() {
			t.Fatalf("ParseAlg(%q) = (%v, %v), want invalid", badAlg, a, ok)
		}
		raw := jwkstest.MintRawJWT([]byte(`{"alg":"`+badAlg+`"}`), payload, []byte{1})
		u, err := ParseUnverifiedJWT(raw)
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(%q): %v", badAlg, err)
		}
		if _, err := u.CheckHeader(); err == nil {
			t.Fatalf("CheckHeader accepted disallowed alg %q", badAlg)
		}
	}

	for _, hdr := range []string{`{}`, `{"alg":123}`, `{"alg":null}`, `{"alg":["RS256"]}`, `{"alg":{}}`} {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT([]byte(hdr), payload, []byte{1}))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(%s): %v", hdr, err)
		}
		if _, err := u.CheckHeader(); err == nil {
			t.Fatalf("CheckHeader accepted header %s", hdr)
		}
	}
}

func TestHeaderCritRejectedAndBenignHeadersIgnored(t *testing.T) {
	t.Parallel()
	key := jwkstest.P256().WithKID("k1")
	ks := mustDecodeJWKS(t, mustEncodeJWKS(t, key.PublicJWK()))
	pub := ks.Match(AlgES256, opt.Some("k1"))[0]
	payload := []byte(`{"iss":"i","aud":"a","sub":"s","exp":1900000000}`)

	// "crit" is always rejected (even empty or null).
	for _, hdr := range []string{
		`{"alg":"ES256","kid":"k1","crit":["exp"]}`,
		`{"alg":"ES256","kid":"k1","crit":[]}`,
		`{"alg":"ES256","kid":"k1","crit":null}`,
		`{"alg":"ES256","kid":""}`,
		`{"alg":"ES256","kid":123}`,
		`{"alg":"ES256","kid":null}`,
		`{"alg":"ES256","kid":[]}`,
	} {
		raw, err := jwkstest.SignJWT(key, "ES256", []byte(hdr), payload)
		if err != nil {
			t.Fatalf("SignJWT(%s): %v", hdr, err)
		}
		u, err := ParseUnverifiedJWT(raw)
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(%s): %v", hdr, err)
		}
		if _, err := u.CheckHeader(); err == nil {
			t.Fatalf("CheckHeader accepted %s", hdr)
		}
		if u.VerifySignature(pub, AlgES256) {
			t.Fatalf("VerifySignature accepted %s", hdr)
		}
	}

	// Benign ignored headers pass CheckHeader and VerifySignature.
	benignHdr := []byte(`{"alg":"ES256","kid":"k1","typ":"JWT","cty":"JWT","jku":"https://evil.example/jwks","jwk":{"kty":"EC"},"x5u":"https://evil.example/cert","x5c":["AQID"]}`)
	raw, err := jwkstest.SignJWT(key, "ES256", benignHdr, payload)
	if err != nil {
		t.Fatalf("SignJWT(benign): %v", err)
	}
	u, err := ParseUnverifiedJWT(raw)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(benign): %v", err)
	}
	hdr, err := u.CheckHeader()
	if err != nil {
		t.Fatalf("CheckHeader(benign): %v", err)
	}
	if !u.VerifySignature(pub, hdr.Alg) {
		t.Fatal("VerifySignature(benign) failed")
	}
}

func TestStrictJWTAndJSONValidation(t *testing.T) {
	t.Parallel()
	validObj := []byte(`{"a":1}`)

	// Segment format and strict base64url errors.
	badTokens := []string{
		"",
		"a",
		"a.b",
		"a.b.c.d",
		".b.c",
		"a..c",
		"a.b.c=",
		"a+.b.c",
		"a/.b.c",
		"a.b.c ",
		// Non-zero trailing padding bits in base64url ("AB" has bottom 4 bits = 0x1).
		"AB." + base64.RawURLEncoding.EncodeToString(validObj) + ".",
		base64.RawURLEncoding.EncodeToString(validObj) + ".AB.",
		base64.RawURLEncoding.EncodeToString(validObj) + "." + base64.RawURLEncoding.EncodeToString(validObj) + ".AB",
	}
	for _, raw := range badTokens {
		if _, err := ParseUnverifiedJWT(raw); err == nil {
			t.Errorf("ParseUnverifiedJWT(%q) succeeded, want error", raw)
		}
	}

	// Nesting depth boundary: 100 succeeds, 101 fails.
	depth100 := []byte(`{"x":` + strings.Repeat("[", 99) + strings.Repeat("]", 99) + `}`)
	if _, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(validObj, depth100, nil)); err != nil {
		t.Fatalf("depth 100 rejected: %v", err)
	}
	depth101 := []byte(`{"x":` + strings.Repeat("[", 100) + strings.Repeat("]", 100) + `}`)
	if _, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(validObj, depth101, nil)); err == nil {
		t.Fatal("depth 101 accepted")
	}

	// Valid surrogate pair (emoji) succeeds.
	emojiPayload := []byte(`{"sub":"\ud83d\ude00"}`)
	tok, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(validObj, emojiPayload, nil))
	if err != nil {
		t.Fatalf("valid surrogate pair rejected: %v", err)
	}
	if sub, ok := tok.Subject(); !ok || sub != "😀" {
		t.Fatalf("Subject() = (%q, %v), want emoji", sub, ok)
	}

	badJSONs := [][]byte{
		{},
		[]byte(`[]`),
		[]byte(`"str"`),
		[]byte(`123`),
		[]byte(`null`),
		[]byte(`true`),
		[]byte(`{` + string([]byte{0xff}) + `}`),
		[]byte(`{"k":"` + string([]byte{0xff}) + `"}`),
		[]byte(`{"a":1,"a":2}`),
		[]byte(`{"a":1,"\u0061":2}`),
		[]byte(`{"nested":{"x":1,"x":2}}`),
		[]byte(`{"k":"\ud800"}`),
		[]byte(`{"k":"\udfff"}`),
		[]byte(`{"k":"\ud800\ud800"}`),
		[]byte(`{"k":"\udc00\ud800"}`),
		[]byte(`{"\ud800":"v"}`),
		[]byte(`{"nested":{"\ud800":1}}`),
		[]byte(`{"a":1}{}`),
		[]byte(`{"a":1} 1`),
		[]byte(`{"a":1},`),
	}
	for _, bad := range badJSONs {
		if _, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(validObj, bad, nil)); err == nil {
			t.Errorf("ParseUnverifiedJWT accepted bad payload JSON %q", bad)
		}
		if _, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(bad, validObj, nil)); err == nil {
			t.Errorf("ParseUnverifiedJWT accepted bad header JSON %q", bad)
		}
	}

	// Duplicate key inside ignored header "jwk" is rejected.
	dupInJWK := []byte(`{"alg":"RS256","jwk":{"kty":"RSA","kty":"EC"}}`)
	if _, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(dupInJWK, validObj, nil)); err == nil {
		t.Fatal("accepted duplicate key inside ignored jwk header")
	}

	// Errors never echo untrusted marker text.
	const secretMarker = "TOP_SECRET_MARKER_VALUE_9876"
	_, err = ParseUnverifiedJWT(jwkstest.MintRawJWT(validObj, []byte(`{"`+secretMarker+`":1,"`+secretMarker+`":2}`), nil))
	if err == nil || strings.Contains(err.Error(), secretMarker) {
		t.Fatalf("unexpected error leaking marker: %v", err)
	}
}

func TestClaimsAndExactNumericDate(t *testing.T) {
	t.Parallel()
	hdr := []byte(`{"alg":"RS256"}`)

	// Issuer / Subject / Audiences.
	payload := []byte(`{"iss":"https://a.example","sub":"u1","aud":["x","y"],"https://osmia.example/a.b":["r1","r2"],"tenant.id":"t-42","a\u002eb":"dotval","exp":1900000000}`)
	tok, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, payload, nil))
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT: %v", err)
	}
	if iss, ok := tok.Issuer(); !ok || iss != "https://a.example" {
		t.Fatalf("Issuer() = (%q, %v)", iss, ok)
	}
	if sub, ok := tok.Subject(); !ok || sub != "u1" {
		t.Fatalf("Subject() = (%q, %v)", sub, ok)
	}
	aud, ok := tok.Audiences()
	if !ok || !slices.Equal(aud, []string{"x", "y"}) {
		t.Fatalf("Audiences() = (%v, %v)", aud, ok)
	}
	roles, err := tok.RoleClaim("https://osmia.example/a.b")
	if err != nil || !slices.Equal(roles, []string{"r1", "r2"}) {
		t.Fatalf("RoleClaim = (%v, %v)", roles, err)
	}
	tn, err := tok.TenantClaim("tenant.id")
	if err != nil || tn != "t-42" {
		t.Fatalf("TenantClaim = (%q, %v)", tn, err)
	}
	// Escaped literal dot key matches decoded literal key.
	dotRoles, err := tok.RoleClaim("a.b")
	if err != nil || !slices.Equal(dotRoles, []string{"dotval"}) {
		t.Fatalf("RoleClaim(a.b) = (%v, %v)", dotRoles, err)
	}
	// Missing optional nbf returns None, nil.
	nbf, err := tok.Nbf()
	if err != nil || nbf.IsSome() {
		t.Fatalf("Nbf() = (%v, %v), want (None, nil)", nbf, err)
	}

	// Nested object must NOT match literal dotted key.
	nestedPayload := []byte(`{"tenant":{"id":"t-42"},"roles":{"admin":"yes"},"exp":1900000000}`)
	nestedTok, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, nestedPayload, nil))
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT(nested): %v", err)
	}
	if _, err := nestedTok.TenantClaim("tenant.id"); err == nil {
		t.Fatal("TenantClaim split dotted literal key")
	}
	if _, err := nestedTok.RoleClaim("roles.admin"); err == nil {
		t.Fatal("RoleClaim split dotted literal key")
	}

	// Invalid audiences and claims.
	for _, audJSON := range []string{`""`, `[]`, `["ok",""]`, `["ok",1]`, `["ok",null]`, `123`, `null`, `{}`} {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"aud":`+audJSON+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(aud=%s): %v", audJSON, err)
		}
		if got, ok := u.Audiences(); ok {
			t.Fatalf("Audiences(%s) = (%v, true), want false", audJSON, got)
		}
	}
	for _, rcCase := range []struct {
		raw  string
		want []string
	}{
		{`""`, []string{""}},
		{`["ok",""]`, []string{"ok", ""}},
	} {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"r":`+rcCase.raw+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(r=%s): %v", rcCase.raw, err)
		}
		got, err := u.RoleClaim("r")
		if err != nil || !slices.Equal(got, rcCase.want) {
			t.Fatalf("RoleClaim(%s) = (%v, %v), want (%v, nil)", rcCase.raw, got, err, rcCase.want)
		}
	}
	for _, rcJSON := range []string{`[]`, `["ok",1]`, `123`, `null`, `{}`} {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"r":`+rcJSON+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(r=%s): %v", rcJSON, err)
		}
		if _, err := u.RoleClaim("r"); err == nil {
			t.Fatalf("RoleClaim(%s) succeeded", rcJSON)
		}
	}
	for _, tcJSON := range []string{`""`, `["t"]`, `123`, `null`, `{}`} {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"t":`+tcJSON+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(t=%s): %v", tcJSON, err)
		}
		if _, err := u.TenantClaim("t"); err == nil {
			t.Fatalf("TenantClaim(%s) succeeded", tcJSON)
		}
	}

	// Exact decimal NumericDate tests.
	validDates := []struct {
		raw  string
		want time.Time
	}{
		{"-62135596800", time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"253402300799", time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)},
		{"0", time.Unix(0, 0).UTC()},
		{"-0", time.Unix(0, 0).UTC()},
		{"0e9999999999999999", time.Unix(0, 0).UTC()},
		{"1700000000.5", time.Unix(1700000000, 500_000_000).UTC()},
		{"1700000000.5000000000", time.Unix(1700000000, 500_000_000).UTC()},
		{"1700000000.123456789", time.Unix(1700000000, 123_456_789).UTC()},
		{"-0.5", time.Unix(-1, 500_000_000).UTC()},
		{"1e-9", time.Unix(0, 1).UTC()},
		{"-1e-9", time.Unix(-1, 999_999_999).UTC()},
		{"1.7e9", time.Unix(1_700_000_000, 0).UTC()},
		{"170000000000e-2", time.Unix(1_700_000_000, 0).UTC()},
	}
	for _, tc := range validDates {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"exp":`+tc.raw+`,"nbf":`+tc.raw+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(%s): %v", tc.raw, err)
		}
		gotExp, err := u.Exp()
		if err != nil || !gotExp.Equal(tc.want) {
			t.Fatalf("Exp(%s) = (%v, %v), want %v", tc.raw, gotExp, err, tc.want)
		}
		gotNbf, err := u.Nbf()
		if err != nil {
			t.Fatalf("Nbf(%s): %v", tc.raw, err)
		}
		nv, ok := gotNbf.Get()
		if !ok || !nv.Equal(tc.want) {
			t.Fatalf("Nbf(%s) = (%v, %v), want %v", tc.raw, nv, ok, tc.want)
		}
	}

	invalidDates := []string{
		"-62135596800.000000001",
		"-62135596801",
		"253402300799.000000001",
		"253402300800",
		"1e309",
		"1e9999999999",
		"1e-10",
		"1e-9999999999",
		"1700000000.0000000001",
		"9007199254740993",
		`"1700000000"`,
		"true",
		"null",
		"{}",
		"[]",
	}
	for _, raw := range invalidDates {
		u, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"exp":`+raw+`,"nbf":`+raw+`}`), nil))
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(bad date %s): %v", raw, err)
		}
		if _, err := u.Exp(); err == nil {
			t.Errorf("Exp(%s) succeeded, want error", raw)
		}
		if _, err := u.Nbf(); err == nil {
			t.Errorf("Nbf(%s) succeeded, want error", raw)
		}
	}

	// Missing exp returns error.
	uNoExp, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, []byte(`{"sub":"s"}`), nil))
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT: %v", err)
	}
	if _, err := uNoExp.Exp(); err == nil {
		t.Fatal("Exp() succeeded when exp claim is absent")
	}
}

func TestDecodeJWKSValidationSkippingAndMatch(t *testing.T) {
	t.Parallel()
	rsa2048 := jwkstest.RSA2048().WithKID("rsa-sig").WithUse("sig").WithKeyOps("verify").PublicJWK()
	rsaEnc := jwkstest.RSA2048Alt().WithKID("rsa-enc").WithUse("enc").PublicJWK()
	rsaEncryptOp := jwkstest.RSA3072().WithKID("rsa-op").WithKeyOps("encrypt").PublicJWK()
	rsa1024 := jwkstest.RSA1024().WithKID("rsa-1024").WithUse("sig").PublicJWK()
	rsaBadAlg := jwkstest.RSA2048().WithKID("rsa-es").WithAlg("ES256").PublicJWK()
	rsaHSAlg := jwkstest.RSA2048().WithKID("rsa-hs").WithAlg("HS256").PublicJWK()
	ecWrongAlg := jwkstest.P256().WithKID("ec-es384").WithAlg("ES384").PublicJWK()
	okp := jwkstest.JWK{Kty: "OKP", Crv: "Ed25519", X: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), KID: "okp"}
	secp := jwkstest.JWK{Kty: "EC", Crv: "secp256k1", X: "AA", Y: "AA", KID: "secp"}

	// Coexistence: only rsa-sig is usable.
	ks := mustDecodeJWKS(t, mustEncodeJWKS(t, rsa2048, rsaEnc, rsaEncryptOp, rsa1024, rsaBadAlg, rsaHSAlg, ecWrongAlg, okp, secp))
	if ks.Len() != 1 {
		t.Fatalf("ks.Len() = %d, want 1", ks.Len())
	}
	// kid-less match with 1 compatible key succeeds.
	if got := ks.Match(AlgRS256, opt.None[string]()); len(got) != 1 {
		t.Fatalf("kid-less Match(RS256) returned %d keys, want 1", len(got))
	}
	// kid-less match with 0 compatible keys returns nil.
	if got := ks.Match(AlgES256, opt.None[string]()); got != nil {
		t.Fatalf("kid-less Match(ES256) = %v, want nil", got)
	}
	// Empty kid returns nil.
	if got := ks.Match(AlgRS256, opt.Some("")); got != nil {
		t.Fatalf("Match(empty kid) = %v, want nil", got)
	}

	// kid-less match with 2 compatible keys returns nil; with 1 RSA + 1 EC disambiguates by alg.
	rsa2 := jwkstest.RSA2048Alt().WithKID("rsa-2").PublicJWK()
	p256 := jwkstest.P256().WithKID("ec-1").PublicJWK()
	ks2 := mustDecodeJWKS(t, mustEncodeJWKS(t, rsa2048, rsa2, p256))
	if got := ks2.Match(AlgRS256, opt.None[string]()); got != nil {
		t.Fatalf("kid-less Match(RS256) with 2 RSA keys = %d, want nil", len(got))
	}
	if got := ks2.Match(AlgES256, opt.None[string]()); len(got) != 1 {
		t.Fatalf("kid-less Match(ES256) with 1 EC + 2 RSA keys = %d, want 1", len(got))
	}
	if got := ks2.Match(AlgRS256, opt.Some("rsa-2")); len(got) != 1 {
		t.Fatalf("Match(rsa-2) = %d, want 1", len(got))
	}

	// Duplicate kid returns both compatible keys.
	dup1 := jwkstest.RSA2048().WithKID("shared").PublicJWK()
	dup2 := jwkstest.RSA2048Alt().WithKID("shared").PublicJWK()
	dupKS := mustDecodeJWKS(t, mustEncodeJWKS(t, dup1, dup2))
	if got := dupKS.Match(AlgRS256, opt.Some("shared")); len(got) != 2 {
		t.Fatalf("Match(shared) = %d, want 2", len(got))
	}

	// Body size boundary: exact MaxJWKSBodyBytes succeeds, +1 fails.
	exactBody := append([]byte(`{"keys":[]}`), bytes.Repeat([]byte{' '}, MaxJWKSBodyBytes-len(`{"keys":[]}`))...)
	if _, err := DecodeJWKS(exactBody); err != nil {
		t.Fatalf("exact MaxJWKSBodyBytes failed: %v", err)
	}
	if _, err := DecodeJWKS(append(exactBody, ' ')); err == nil {
		t.Fatal("MaxJWKSBodyBytes+1 accepted")
	}

	// Key count boundary: 64 succeeds, 65 fails (including skipped entries).
	keys64 := make([]jwkstest.JWK, MaxJWKSKeys)
	for i := range keys64 {
		keys64[i] = okp
	}
	if _, err := DecodeJWKS(mustEncodeJWKS(t, keys64...)); err != nil {
		t.Fatalf("64 keys failed: %v", err)
	}
	keys65 := append(keys64, okp)
	if _, err := DecodeJWKS(mustEncodeJWKS(t, keys65...)); err == nil {
		t.Fatal("65 keys accepted")
	}

	// 2047-bit RSA modulus is skipped cleanly (not an error).
	mod2047 := make([]byte, 256)
	mod2047[0] = 0x7f
	mod2047[len(mod2047)-1] = 0x01
	jwk2047 := jwkstest.JWK{Kty: "RSA", N: base64.RawURLEncoding.EncodeToString(mod2047), E: "AQAB"}
	if ks2047 := mustDecodeJWKS(t, mustEncodeJWKS(t, jwk2047)); ks2047.Len() != 0 {
		t.Fatalf("2047-bit RSA key was kept: Len() = %d", ks2047.Len())
	}

	// Exact MaxRSABits (8192-bit) odd RSA modulus is accepted.
	mod8192 := make([]byte, 1024)
	mod8192[0] = 0x80
	mod8192[len(mod8192)-1] = 0x01
	jwk8192 := jwkstest.JWK{Kty: "RSA", KID: "rsa-8192", N: base64.RawURLEncoding.EncodeToString(mod8192), E: "AQAB"}
	if ks8192 := mustDecodeJWKS(t, mustEncodeJWKS(t, jwk8192)); ks8192.Len() != 1 {
		t.Fatalf("8192-bit RSA key was not kept: Len() = %d", ks8192.Len())
	}

	// Oversized RSA moduli (8193, 16384, 262144 bits) and well-formed odd
	// exponents > math.MaxInt32 are skipped cleanly beside a valid key.
	mod8193 := make([]byte, 1025)
	mod8193[0] = 0x01
	mod8193[len(mod8193)-1] = 0x01
	mod16384 := make([]byte, 2048)
	mod16384[0] = 0x80
	mod16384[len(mod16384)-1] = 0x01
	mod262144 := make([]byte, 32768)
	mod262144[0] = 0x80
	mod262144[len(mod262144)-1] = 0x01
	nBytes := jwkstest.RSA2048().PublicJWK().N
	hugeOddE := base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x00, 0x00, 0x01})
	int32OverflowOddE := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(math.MaxInt32) + 2).Bytes())
	skipCases := []jwkstest.JWK{
		{Kty: "RSA", KID: "rsa-8193", N: base64.RawURLEncoding.EncodeToString(mod8193), E: "AQAB"},
		{Kty: "RSA", KID: "rsa-16384", N: base64.RawURLEncoding.EncodeToString(mod16384), E: "AQAB"},
		{Kty: "RSA", KID: "rsa-262144", N: base64.RawURLEncoding.EncodeToString(mod262144), E: "AQAB"},
		{Kty: "RSA", KID: "rsa-huge-odd-e", N: nBytes, E: hugeOddE},
		{Kty: "RSA", KID: "rsa-overflow-odd-e", N: nBytes, E: int32OverflowOddE},
	}
	for i, skip := range skipCases {
		gotKS := mustDecodeJWKS(t, mustEncodeJWKS(t, skip, rsa2048))
		if gotKS.Len() != 1 || len(gotKS.Match(AlgRS256, opt.Some("rsa-sig"))) != 1 {
			t.Fatalf("skip case %d (%s): Len() = %d, want valid sibling key to survive", i, skip.KID, gotKS.Len())
		}
	}
	// Direct PublicKey.Valid and VerifySignature also reject oversized RSA moduli.
	oversizedPub := PublicKey{material: rsaKeyMaterial{n: mod262144, e: 65537}}
	if oversizedPub.Valid() || oversizedPub.CompatibleWith(AlgRS256) {
		t.Fatal("oversized 262144-bit PublicKey must fail Valid and CompatibleWith")
	}
	rawRS256, err := jwkstest.MintJWT(jwkstest.RSA2048().WithKID("k1"), "RS256", opt.Some("k1"), baseClaims())
	if err != nil {
		t.Fatalf("MintJWT: %v", err)
	}
	rsTok, err := ParseUnverifiedJWT(rawRS256)
	if err != nil {
		t.Fatalf("ParseUnverifiedJWT: %v", err)
	}
	if rsTok.VerifySignature(oversizedPub, AlgRS256) {
		t.Fatal("VerifySignature accepted oversized 262144-bit RSA key")
	}

	// Malformed RSA/EC coordinates and malformed JWKS documents fail with error.
	rawN, _ := base64.RawURLEncoding.Strict().DecodeString(nBytes)
	evenN := slices.Clone(rawN)
	evenN[len(evenN)-1] &^= 0x01
	leadingZeroN := base64.RawURLEncoding.EncodeToString(append([]byte{0}, rawN...))
	leadingZeroE := base64.RawURLEncoding.EncodeToString([]byte{0x00, 0x01, 0x00, 0x01})
	evenLargeE := base64.RawURLEncoding.EncodeToString([]byte{0x80, 0x00, 0x00, 0x00})
	evenHugeE := base64.RawURLEncoding.EncodeToString([]byte{0x01, 0x00, 0x00, 0x00, 0x00})
	if (PublicKey{material: rsaKeyMaterial{n: evenN, e: 65537}}).Valid() {
		t.Fatal("even RSA modulus PublicKey must fail Valid")
	}
	p256X := jwkstest.P256().PublicJWK().X
	p256Y := jwkstest.P256().PublicJWK().Y
	rawX, _ := base64.RawURLEncoding.Strict().DecodeString(p256X)
	rawY, _ := base64.RawURLEncoding.Strict().DecodeString(p256Y)
	badY := slices.Clone(rawY)
	badY[0] ^= 0xff
	p256LeadingZeroX := base64.RawURLEncoding.EncodeToString(append([]byte{0}, rawX...))

	badJWKs := []jwkstest.JWK{
		{Kty: "RSA", N: "bad!", E: "AQAB"},
		{Kty: "RSA", N: nBytes, E: "bad!"},
		{Kty: "RSA", N: leadingZeroN, E: "AQAB"},
		{Kty: "RSA", N: base64.RawURLEncoding.EncodeToString(evenN), E: "AQAB"},
		{Kty: "RSA", N: nBytes, E: leadingZeroE},
		{Kty: "RSA", N: nBytes, E: base64.RawURLEncoding.EncodeToString([]byte{1})},
		{Kty: "RSA", N: nBytes, E: base64.RawURLEncoding.EncodeToString([]byte{2})},
		{Kty: "RSA", N: nBytes, E: base64.RawURLEncoding.EncodeToString([]byte{4})},
		{Kty: "RSA", N: nBytes, E: evenLargeE},
		{Kty: "RSA", N: nBytes, E: evenHugeE},
		{Kty: "RSA", N: nBytes},
		{Kty: "RSA", E: "AQAB"},
		{Kty: "EC", Crv: "P-256", X: p256X},
		{Kty: "EC", Crv: "P-256", X: "bad!", Y: p256Y},
		{Kty: "EC", Crv: "P-256", X: base64.RawURLEncoding.EncodeToString(rawX[:31]), Y: p256Y},
		{Kty: "EC", Crv: "P-256", X: p256LeadingZeroX, Y: p256Y},
		{Kty: "EC", Crv: "P-256", X: p256X, Y: base64.RawURLEncoding.EncodeToString(badY)},
		{Kty: "EC", Crv: "P-256", X: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), Y: base64.RawURLEncoding.EncodeToString(make([]byte, 32))},
		{Kty: "EC", Crv: "P-384", X: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), Y: base64.RawURLEncoding.EncodeToString(make([]byte, 32))},
		{Kty: "EC", Crv: "P-521", X: base64.RawURLEncoding.EncodeToString(make([]byte, 65)), Y: base64.RawURLEncoding.EncodeToString(make([]byte, 65))},
		{Kty: ""},
		{Kty: "EC"},
	}
	for i, bad := range badJWKs {
		body := mustEncodeJWKS(t, bad)
		if _, err := DecodeJWKS(body); err == nil {
			t.Errorf("case %d: DecodeJWKS accepted malformed JWK %+v", i, bad)
		}
	}

	// Malformed raw JWKS bodies.
	for _, raw := range [][]byte{
		[]byte(`{}`),
		[]byte(`{"keys":{}}`),
		[]byte(`{"keys":[123]}`),
		[]byte(`{"keys":[{"kty":"RSA","kid":""}]}`),
		[]byte(`{"keys":[{"kty":"RSA","kid":123}]}`),
		[]byte(`{"keys":[{"kty":"RSA","use":123}]}`),
		[]byte(`{"keys":[{"kty":"RSA","key_ops":"verify"}]}`),
		[]byte(`{"keys":[{"kty":"RSA","key_ops":[123]}]}`),
		[]byte(`{"keys":[],"keys":[]}`),
		[]byte(`{"keys":[]} trailing`),
	} {
		if _, err := DecodeJWKS(raw); err == nil {
			t.Errorf("DecodeJWKS accepted malformed body %q", raw)
		}
	}
}

func TestZeroValuesFailClosed(t *testing.T) {
	t.Parallel()
	var zeroAlg Alg
	var zeroKey PublicKey
	var zeroKS KeySet
	var zeroJWT UnverifiedJWT
	if zeroAlg.Valid() || zeroAlg.String() != "" {
		t.Fatal("zero Alg must be invalid")
	}
	if zeroKey.Valid() || zeroKey.CompatibleWith(AlgRS256) {
		t.Fatal("zero PublicKey must be invalid")
	}
	if reflect.TypeFor[PublicKey]().Comparable() {
		t.Fatal("PublicKey must be non-comparable at compile time")
	}
	if zeroKS.Len() != 0 || zeroKS.Match(AlgRS256, opt.None[string]()) != nil {
		t.Fatal("zero KeySet must match nothing")
	}
	if _, ok := zeroJWT.Issuer(); ok {
		t.Fatal("zero JWT Issuer must be false")
	}
	if _, ok := zeroJWT.Subject(); ok {
		t.Fatal("zero JWT Subject must be false")
	}
	if _, ok := zeroJWT.Audiences(); ok {
		t.Fatal("zero JWT Audiences must be false")
	}
	if _, err := zeroJWT.CheckHeader(); err == nil {
		t.Fatal("zero JWT CheckHeader must fail")
	}
	if zeroJWT.VerifySignature(zeroKey, AlgRS256) {
		t.Fatal("zero JWT VerifySignature must be false")
	}
	if _, err := zeroJWT.Exp(); err == nil {
		t.Fatal("zero JWT Exp must fail")
	}
	if _, err := zeroJWT.Nbf(); err == nil {
		t.Fatal("zero JWT Nbf must fail")
	}
	if _, err := zeroJWT.RoleClaim("r"); err == nil {
		t.Fatal("zero JWT RoleClaim must fail")
	}
	if _, err := zeroJWT.TenantClaim("t"); err == nil {
		t.Fatal("zero JWT TenantClaim must fail")
	}
	// Ensure json.Marshal still produces clean JWKS from JWK structs used above.
	if _, err := json.Marshal(jwkstest.P256().PublicJWK()); err != nil {
		t.Fatalf("json.Marshal JWK: %v", err)
	}
}

func TestRFCVectors(t *testing.T) {
	t.Parallel()

	// RFC 7515 Appendix A.2 (RS256).
	t.Run("RFC7515_A2_RS256", func(t *testing.T) {
		t.Parallel()
		const token = "eyJhbGciOiJSUzI1NiJ9." +
			"eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ." +
			"cC4hiUPoj9Eetdgtv3hF80EGrhuB__dzERat0XF9g2VtQgr9PJbu3XOiZj5RZmh7" +
			"AAuHIm4Bh-0Qc_lF5YKt_O8W2Fp5jujGbds9uJdbF9CUAr7t1dnZcAcQjbKBYNX4" +
			"BAynRFdiuB--f_nZLgrnbyTyWzO75vRK5h6xBArLIARNPvkSjtQBMHlb1L07Qe7K" +
			"0GarZRmB_eSN9383LcOLn6_dO--xi12jzDwusC-eOkHWEsqtFZESc6BfI7noOPqv" +
			"hJ1phCnvWh6IeYI2w9QOYEUipUTI8np6LbgGY9Fs98rqVt5AXLIhWkWywlVmtVrB" +
			"p0igcN_IoypGlUPQGe77Rw"
		const mod = "ofgWCuLjybRlzo0tZWJjNiuSfb4p4fAkd_wWJcyQoTbji9k0l8W26mPddx" +
			"HmfHQp-Vaw-4qPCJrcS2mJPMEzP1Pt0Bm4d4QlL-yRT-SFd2lZS-pCgNMs" +
			"D1W_YpRPEwOWvG6b32690r2jZ47soMZo9wGzjb_7OMg0LOL-bSf63kpaSH" +
			"SXndS5z5rexMdbBYUsLA9e-KXBdQOS-UTo7WTBEMa2R2CapHg665xsmtdV" +
			"MTBQY4uDZlxvb3qCo5ZwKh9kG4LT6_I5IhlJH7aGhyxXFvUK-DWNmoudF8" +
			"NAco9_h9iaGNj8q2ethFkMLs91kzk2PAcDTW9gb54h4FRWyuXpoQ"
		ks := mustDecodeJWKS(t, mustEncodeJWKS(t, jwkstest.JWK{Kty: "RSA", N: mod, E: "AQAB"}))
		tok, err := ParseUnverifiedJWT(token)
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT: %v", err)
		}
		hdr, err := tok.CheckHeader()
		if err != nil || hdr.Alg != AlgRS256 {
			t.Fatalf("CheckHeader = (%+v, %v), want RS256", hdr, err)
		}
		matches := ks.Match(hdr.Alg, hdr.KeyID)
		if len(matches) != 1 || !tok.VerifySignature(matches[0], AlgRS256) {
			t.Fatal("RFC 7515 A.2 RS256 signature did not verify")
		}
		if iss, ok := tok.Issuer(); !ok || iss != "joe" {
			t.Fatalf("Issuer = (%q, %v), want (\"joe\", true)", iss, ok)
		}
		exp, err := tok.Exp()
		if err != nil || !exp.Equal(time.Unix(1300819380, 0).UTC()) {
			t.Fatalf("Exp = (%v, %v), want 1300819380", exp, err)
		}
	})

	// RFC 7515 Appendix A.3 (ES256).
	t.Run("RFC7515_A3_ES256", func(t *testing.T) {
		t.Parallel()
		const token = "eyJhbGciOiJFUzI1NiJ9." +
			"eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ." +
			"DtEhU3ljbEg8L38VWAfUAqOyKAM6-Xx-F4GawxaepmXFCgfTjDxw5djxLa8ISlSApmWQxfKTUJqPP3-Kg6NU1Q"
		ks := mustDecodeJWKS(t, mustEncodeJWKS(t, jwkstest.JWK{
			Kty: "EC",
			Crv: "P-256",
			X:   "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU",
			Y:   "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0",
		}))
		tok, err := ParseUnverifiedJWT(token)
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT: %v", err)
		}
		hdr, err := tok.CheckHeader()
		if err != nil || hdr.Alg != AlgES256 {
			t.Fatalf("CheckHeader = (%+v, %v), want ES256", hdr, err)
		}
		matches := ks.Match(hdr.Alg, hdr.KeyID)
		if len(matches) != 1 || !tok.VerifySignature(matches[0], AlgES256) {
			t.Fatal("RFC 7515 A.3 ES256 signature did not verify")
		}
	})

	// RFC 7515 Appendix A.4 (ES512). Its payload is raw text ("Payload"), so
	// ParseUnverifiedJWT must reject it while the underlying P-521 signature
	// verifies against the appendix key.
	t.Run("RFC7515_A4_ES512", func(t *testing.T) {
		t.Parallel()
		const (
			hdrB64     = "eyJhbGciOiJFUzUxMiJ9"
			payloadB64 = "UGF5bG9hZA"
			sigB64     = "AdwMgeerwtHoh-l192l60hp9wAHZFVJbLfD_UxMi70cwnZOYaRI1bKPWROc-mZZqwqT2SI-KGDKB34XO0aw_7XdtAG8GaSwFKdCAPZgoXD2YBJZCPEX3xKpRwcdOO8KpEHwJjyqOgzDO7iKvU8vcnwNrmxYbSW9ERBXukOXolLzeO_Jn"
		)
		const token = hdrB64 + "." + payloadB64 + "." + sigB64
		if _, err := ParseUnverifiedJWT(token); err == nil {
			t.Fatal("ParseUnverifiedJWT accepted RFC 7515 A.4 non-JSON payload")
		}
		ks := mustDecodeJWKS(t, mustEncodeJWKS(t, jwkstest.JWK{
			Kty: "EC",
			Crv: "P-521",
			X:   "AekpBQ8ST8a8VcfVOTNl353vSrDCLLJXmPk06wTjxrrjcBpXp5EOnYG_NjFZ6OvLFV1jSfS9tsz4qUxcWceqwQGk",
			Y:   "ADSmRA43Z1DSNx_RvcLI87cdL07l6jQyyBXMoxVg_l2Th-x3S1WDhjDly79ajL4Kkd0AZMaZmh9ubmf63e3kyMj2",
		}))
		matches := ks.Match(AlgES512, opt.None[string]())
		if len(matches) != 1 {
			t.Fatalf("Match(ES512) returned %d keys, want 1", len(matches))
		}
		sig, err := strictDecodeBase64URL(sigB64, false)
		if err != nil {
			t.Fatalf("decode A.4 sig: %v", err)
		}
		if !verifyAlgSignature(matches[0], AlgES512, hdrB64+"."+payloadB64, sig) {
			t.Fatal("RFC 7515 A.4 ES512 signature did not verify")
		}
		sig[len(sig)-1] ^= 0x01
		if verifyAlgSignature(matches[0], AlgES512, hdrB64+"."+payloadB64, sig) {
			t.Fatal("tampered RFC 7515 A.4 ES512 signature verified")
		}
	})

	// RFC 7519 Section 6.1 (unsecured JWT with alg:"none").
	t.Run("RFC7519_6_1_None", func(t *testing.T) {
		t.Parallel()
		const token = "eyJhbGciOiJub25lIn0." +
			"eyJpc3MiOiJqb2UiLA0KICJleHAiOjEzMDA4MTkzODAsDQogImh0dHA6Ly9leGFtcGxlLmNvbS9pc19yb290Ijp0cnVlfQ."
		tok, err := ParseUnverifiedJWT(token)
		if err != nil {
			t.Fatalf("ParseUnverifiedJWT(RFC 7519 6.1): %v", err)
		}
		if iss, ok := tok.Issuer(); !ok || iss != "joe" {
			t.Fatalf("Issuer = (%q, %v), want (\"joe\", true)", iss, ok)
		}
		if _, err := tok.CheckHeader(); err == nil {
			t.Fatal("CheckHeader accepted RFC 7519 6.1 alg:none token")
		}
	})
}

func TestECDSASignatureRSBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		alg   string
		key   jwkstest.SigningKey
		curve elliptic.Curve
	}{
		{"ES256", jwkstest.P256().WithKID("e"), elliptic.P256()},
		{"ES384", jwkstest.P384().WithKID("e"), elliptic.P384()},
		{"ES512", jwkstest.P521().WithKID("e"), elliptic.P521()},
	} {
		t.Run(tc.alg, func(t *testing.T) {
			t.Parallel()
			alg, _ := ParseAlg(tc.alg)
			ks := mustDecodeJWKS(t, mustEncodeJWKS(t, tc.key.PublicJWK()))
			pub := ks.Match(alg, opt.Some("e"))[0]
			hdr := []byte(`{"alg":"` + tc.alg + `","kid":"e"}`)
			payload := []byte(`{"iss":"i","aud":"a","sub":"s","exp":1900000000}`)

			validRaw, err := jwkstest.SignJWT(tc.key, tc.alg, hdr, payload)
			if err != nil {
				t.Fatalf("SignJWT: %v", err)
			}
			parts := strings.Split(validRaw, ".")
			validSig, err := strictDecodeBase64URL(parts[2], false)
			if err != nil {
				t.Fatalf("decode valid sig: %v", err)
			}
			half := alg.rawSigLen() / 2
			zero := make([]byte, half)
			orderBytes := make([]byte, half)
			tc.curve.Params().N.FillBytes(orderBytes)

			cases := []struct {
				name string
				r, s []byte
			}{
				{"r=0", zero, validSig[half:]},
				{"s=0", validSig[:half], zero},
				{"r=N", orderBytes, validSig[half:]},
				{"s=N", validSig[:half], orderBytes},
			}
			for _, bc := range cases {
				sig := append(slices.Clone(bc.r), bc.s...)
				tok, err := ParseUnverifiedJWT(jwkstest.MintRawJWT(hdr, payload, sig))
				if err != nil {
					t.Fatalf("%s: ParseUnverifiedJWT: %v", bc.name, err)
				}
				if tok.VerifySignature(pub, alg) {
					t.Fatalf("%s: VerifySignature accepted boundary %s signature", bc.name, tc.alg)
				}
			}
		})
	}
}

func TestKeySetHasKeyID(t *testing.T) {
	t.Parallel()
	k1 := jwkstest.P256().WithKID("k1").WithAlg("ES256").PublicJWK()
	k2 := jwkstest.RSA2048().WithAlg("RS256").PublicJWK()
	ks := mustDecodeJWKS(t, mustEncodeJWKS(t, k1, k2))
	if !ks.HasKeyID("k1") {
		t.Fatal("HasKeyID(k1) = false, want true")
	}
	if ks.HasKeyID("k2") {
		t.Fatal("HasKeyID(k2) = true, want false")
	}
	if ks.HasKeyID("") {
		t.Fatal("HasKeyID(\"\") = true, want false")
	}
	var empty KeySet
	if empty.HasKeyID("k1") {
		t.Fatal("empty.HasKeyID(k1) = true, want false")
	}
}
