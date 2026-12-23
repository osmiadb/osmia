package jose

import (
	"encoding/base64"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
)

func FuzzParseJWT(f *testing.F) {
	hdr := []byte(`{"alg":"RS256","kid":"k1"}`)
	noneHdr := []byte(`{"alg":"none"}`)
	payload := []byte(`{"iss":"https://issuer.example","aud":["a","b"],"sub":"s","exp":1900000000,"nbf":1700000000.5,"r":"viewer","t":"tenant-1"}`)
	seeds := []string{
		"",
		"a.b",
		"a.b.c.d",
		jwkstest.MintRawJWT(noneHdr, payload, nil),
		jwkstest.MintRawJWT(hdr, payload, []byte{1, 2, 3}),
		jwkstest.MintRawJWT([]byte(`{"alg":"ES256","crit":["exp"]}`), payload, nil),
		jwkstest.MintRawJWT(hdr, []byte(`{"a":1,"a":2}`), nil),
		jwkstest.MintRawJWT(hdr, []byte(`{"k":"\ud800"}`), nil),
		jwkstest.MintRawJWT(hdr, []byte(`{"exp":1e309,"nbf":-62135596800}`), nil),
		jwkstest.MintRawJWT(hdr, []byte(`{"exp":253402300799,"nbf":1.7e9}`), nil),
	}
	if valid, err := jwkstest.MintJWT(jwkstest.P256().WithKID("k1"), "ES256", opt.Some("k1"), map[string]any{
		"iss": "https://issuer.example",
		"aud": "osmia",
		"sub": "u1",
		"exp": int64(1900000000),
	}); err == nil {
		seeds = append(seeds, valid)
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		var tok UnverifiedJWT
		var err error
		fuzzcheck.AllocPerByte(t, len(raw), 48, func() {
			tok, err = ParseUnverifiedJWT(raw)
		})
		if err != nil {
			return
		}
		_, _ = tok.Issuer()
		_, _ = tok.Subject()
		_, _ = tok.Audiences()
		_, _ = tok.CheckHeader()
		_, _ = tok.Exp()
		_, _ = tok.Nbf()
		_, _ = tok.RoleClaim("r")
		_, _ = tok.TenantClaim("t")
	})
}

func FuzzDecodeJWKS(f *testing.F) {
	seeds := [][]byte{
		{},
		[]byte(`{}`),
		[]byte(`{"keys":[]}`),
		[]byte(`{"keys":[],"keys":[]}`),
		[]byte(`{"keys":[{"kty":"RSA","n":"AA","e":"AQAB"}]}`),
		[]byte(`{"keys":[{"kty":"EC","crv":"P-256","x":"AA","y":"AA"}]}`),
		[]byte(`{"keys":[{"kty":"OKP","crv":"Ed25519","x":"AAAA"}]}`),
	}
	if doc, err := jwkstest.EncodeJWKS(
		jwkstest.RSA2048().WithKID("r1").WithUse("sig").PublicJWK(),
		jwkstest.P256().WithKID("e1").WithAlg("ES256").PublicJWK(),
		jwkstest.RSA1024().WithKID("small").PublicJWK(),
		jwkstest.RSA2048Alt().WithKID("enc").WithUse("enc").PublicJWK(),
	); err == nil {
		seeds = append(seeds, doc)
	}
	oversizedN := make([]byte, 2048) // 16384-bit odd RSA modulus
	oversizedN[0] = 0x80
	oversizedN[len(oversizedN)-1] = 0x01
	if doc, err := jwkstest.EncodeJWKS(jwkstest.JWK{
		Kty: "RSA",
		KID: "huge-n",
		N:   base64.RawURLEncoding.EncodeToString(oversizedN),
		E:   "AQAB",
	}); err == nil {
		seeds = append(seeds, doc)
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		var ks KeySet
		var err error
		fuzzcheck.AllocPerByte(t, len(body), 48, func() {
			ks, err = DecodeJWKS(body)
		})
		if err != nil {
			return
		}
		_ = ks.Match(AlgRS256, opt.None[string]())
		_ = ks.Match(AlgES256, opt.Some("e1"))
	})
}
