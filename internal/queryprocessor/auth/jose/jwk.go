package jose

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
)

// Curve identifies an allowed elliptic curve for EC signing keys.
type Curve uint8

const (
	curveInvalid Curve = iota
	CurveP256
	CurveP384
	CurveP521
)

func (c Curve) coordLen() int {
	switch c {
	case CurveP256:
		return 32
	case CurveP384:
		return 48
	case CurveP521:
		return 66
	case curveInvalid:
		return 0
	default:
		return 0
	}
}

func (c Curve) alg() Alg {
	switch c {
	case CurveP256:
		return AlgES256
	case CurveP384:
		return AlgES384
	case CurveP521:
		return AlgES512
	case curveInvalid:
		return algInvalid
	default:
		return algInvalid
	}
}

func ellipticCurve(c Curve) (elliptic.Curve, bool) {
	switch c {
	case CurveP256:
		return elliptic.P256(), true
	case CurveP384:
		return elliptic.P384(), true
	case CurveP521:
		return elliptic.P521(), true
	case curveInvalid:
		return nil, false
	default:
		return nil, false
	}
}

type keyMaterial interface {
	sealedKeyMaterial()
	valid() bool
	compatibleWith(keyAlg opt.Val[Alg], alg Alg) bool
	verify(alg Alg, digest, sig []byte) bool
}

type rsaKeyMaterial struct {
	n []byte
	e int
}

func (rsaKeyMaterial) sealedKeyMaterial() {}

func (m rsaKeyMaterial) valid() bool {
	if len(m.n) == 0 || m.n[0] == 0 || m.n[len(m.n)-1]&1 == 0 {
		return false
	}
	if m.e < 3 || m.e > math.MaxInt32 || m.e%2 == 0 {
		return false
	}
	nBits := len(m.n)*8 - bits.LeadingZeros8(m.n[0])
	return nBits >= MinRSABits && nBits <= MaxRSABits
}

func (rsaKeyMaterial) compatibleWith(keyAlg opt.Val[Alg], alg Alg) bool {
	if !alg.isRSA() {
		return false
	}
	if ka, hasAlg := keyAlg.Get(); hasAlg {
		return ka == alg
	}
	return true
}

func (m rsaKeyMaterial) verify(alg Alg, digest, sig []byte) bool {
	if !m.valid() {
		return false
	}
	h := alg.hash()
	switch alg {
	case AlgRS256, AlgRS384, AlgRS512:
		pub := rsa.PublicKey{
			N: new(big.Int).SetBytes(m.n),
			E: m.e,
		}
		return rsa.VerifyPKCS1v15(&pub, h, digest, sig) == nil
	case AlgPS256, AlgPS384, AlgPS512:
		pub := rsa.PublicKey{
			N: new(big.Int).SetBytes(m.n),
			E: m.e,
		}
		return rsa.VerifyPSS(&pub, h, digest, sig, &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
		}) == nil
	case algInvalid, AlgES256, AlgES384, AlgES512:
		return false
	default:
		return false
	}
}

type ecKeyMaterial struct {
	curve Curve
	x     []byte
	y     []byte
}

func (ecKeyMaterial) sealedKeyMaterial() {}

func (m ecKeyMaterial) valid() bool {
	n := m.curve.coordLen()
	return n > 0 && len(m.x) == n && len(m.y) == n
}

func (m ecKeyMaterial) compatibleWith(keyAlg opt.Val[Alg], alg Alg) bool {
	if m.curve.alg() != alg {
		return false
	}
	if ka, hasAlg := keyAlg.Get(); hasAlg {
		return ka == alg
	}
	return true
}

func (m ecKeyMaterial) verify(alg Alg, digest, sig []byte) bool {
	if !m.valid() {
		return false
	}
	wantLen := alg.rawSigLen()
	if wantLen == 0 || len(sig) != wantLen {
		return false
	}
	curve, ok := ellipticCurve(m.curve)
	if !ok {
		return false
	}
	n := m.curve.coordLen()
	uncompressed := make([]byte, 1+2*n)
	uncompressed[0] = 0x04
	copy(uncompressed[1:1+n], m.x)
	copy(uncompressed[1+n:], m.y)
	pub, err := ecdsa.ParseUncompressedPublicKey(curve, uncompressed)
	if err != nil {
		return false
	}
	half := wantLen / 2
	r := new(big.Int).SetBytes(sig[:half])
	s := new(big.Int).SetBytes(sig[half:])
	return ecdsa.Verify(pub, digest, r, s)
}

// PublicKey is an immutable value struct holding one validated RSA or EC
// public key usable for JWS verification. It stores no crypto.PublicKey
// interface and no pointer inside opt.Val.
type PublicKey struct {
	_        [0]func() // keep PublicKey non-comparable at compile time
	alg      opt.Val[Alg]
	kid      opt.Val[string]
	material keyMaterial
}

// Valid reports whether k holds a validated RSA or EC public key.
func (k PublicKey) Valid() bool {
	return k.material != nil && k.material.valid()
}

// CompatibleWith reports whether k can verify JWS signatures produced with alg.
func (k PublicKey) CompatibleWith(alg Alg) bool {
	return alg.Valid() && k.Valid() && k.material.compatibleWith(k.alg, alg)
}

// KeySet is an immutable value struct holding the usable signing keys decoded
// from a JWKS document.
type KeySet struct {
	keys []PublicKey
}

// Len returns the number of usable signing keys in ks.
func (ks KeySet) Len() int { return len(ks.keys) }

// HasKeyID reports whether ks holds at least one usable signing key with kid.
// An empty kid always returns false.
func (ks KeySet) HasKeyID(kid string) bool {
	if kid == "" {
		return false
	}
	for _, k := range ks.keys {
		if id, ok := k.kid.Get(); ok && id == kid {
			return true
		}
	}
	return false
}

// Match returns usable keys compatible with alg. When kid is Some(id), it
// returns every usable key whose KeyID equals Some(id) and that is compatible
// with alg. When kid is None, it returns a single-element slice if and only if
// exactly one usable key in ks is compatible with alg, and nil otherwise.
func (ks KeySet) Match(alg Alg, kid opt.Val[string]) []PublicKey {
	if !alg.Valid() {
		return nil
	}
	if id, hasKID := kid.Get(); hasKID {
		if id == "" {
			return nil
		}
		var out []PublicKey
		for _, k := range ks.keys {
			keyID, ok := k.kid.Get()
			if ok && keyID == id && k.CompatibleWith(alg) {
				out = append(out, k)
			}
		}
		return out
	}
	var match opt.Val[PublicKey]
	count := 0
	for _, k := range ks.keys {
		if !k.CompatibleWith(alg) {
			continue
		}
		count++
		if count > 1 {
			return nil
		}
		match = opt.Some(k)
	}
	if key, ok := match.Get(); ok {
		return []PublicKey{key}
	}
	return nil
}

// DecodeJWKS strictly validates and decodes a JWKS JSON document into a KeySet.
// Malformed JSON, oversized bodies (> MaxJWKSBodyBytes), key arrays longer
// than MaxJWKSKeys, and malformed RSA/EC key coordinates return an error.
// Valid non-signing or unsupported entries (non-"sig" use, key_ops without
// "verify", unsupported kty or crv, RSA keys outside [MinRSABits, MaxRSABits]
// or with odd exponent e > math.MaxInt32, or JWK alg outside the nine allowed
// algorithms or mismatched with key type/curve) are skipped as unusable for
// signing.
func DecodeJWKS(body []byte) (KeySet, error) {
	if len(body) > MaxJWKSBodyBytes {
		return KeySet{}, fmt.Errorf("jwks body length exceeds limit of %d bytes", MaxJWKSBodyBytes)
	}
	if err := validateJSONObject(body); err != nil {
		return KeySet{}, err
	}
	dec, ok := seekTopLevelMember(body, "keys")
	if !ok {
		return KeySet{}, errors.New("jwks missing keys array")
	}
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindBeginArray {
		return KeySet{}, errors.New("jwks keys member must be an array")
	}
	var keys []PublicKey
	count := 0
	for dec.PeekKind() != jsontext.KindEndArray {
		count++
		if count > MaxJWKSKeys {
			return KeySet{}, fmt.Errorf("jwks keys count exceeds limit of %d", MaxJWKSKeys)
		}
		keyOpt, err := decodeJWKObject(dec)
		if err != nil {
			return KeySet{}, err
		}
		if key, ok := keyOpt.Get(); ok {
			keys = append(keys, key)
		}
	}
	return KeySet{keys: keys}, nil
}

type rawJWK struct {
	kty    opt.Val[string]
	use    opt.Val[string]
	keyOps opt.Val[[]string]
	alg    opt.Val[string]
	kid    opt.Val[string]
	crv    opt.Val[string]
	n      opt.Val[string]
	e      opt.Val[string]
	x      opt.Val[string]
	y      opt.Val[string]
}

func readJWKStringField(dec *jsontext.Decoder, field string) (string, error) {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindString {
		return "", fmt.Errorf("jwk %s must be a string", field)
	}
	return strings.Clone(tok.String()), nil
}

func decodeJWKObject(dec *jsontext.Decoder) (opt.Val[PublicKey], error) {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindBeginObject {
		return opt.None[PublicKey](), errors.New("jwk entry must be an object")
	}
	var r rawJWK
	for dec.PeekKind() != jsontext.KindEndObject {
		nameTok, err := dec.ReadToken()
		if err != nil || nameTok.Kind() != jsontext.KindString {
			return opt.None[PublicKey](), errors.New("jwk member name must be a string")
		}
		switch nameTok.String() {
		case "kty":
			s, err := readJWKStringField(dec, "kty")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.kty = opt.Some(s)
		case "use":
			s, err := readJWKStringField(dec, "use")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.use = opt.Some(s)
		case "key_ops":
			ops, err := readStringArrayField(dec, "key_ops")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.keyOps = opt.Some(ops)
		case "alg":
			s, err := readJWKStringField(dec, "alg")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.alg = opt.Some(s)
		case "kid":
			s, err := readJWKStringField(dec, "kid")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			if s == "" {
				return opt.None[PublicKey](), errors.New("jwk kid must be non-empty")
			}
			r.kid = opt.Some(s)
		case "crv":
			s, err := readJWKStringField(dec, "crv")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.crv = opt.Some(s)
		case "n":
			s, err := readJWKStringField(dec, "n")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.n = opt.Some(s)
		case "e":
			s, err := readJWKStringField(dec, "e")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.e = opt.Some(s)
		case "x":
			s, err := readJWKStringField(dec, "x")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.x = opt.Some(s)
		case "y":
			s, err := readJWKStringField(dec, "y")
			if err != nil {
				return opt.None[PublicKey](), err
			}
			r.y = opt.Some(s)
		default:
			if err := dec.SkipValue(); err != nil {
				return opt.None[PublicKey](), errors.New("invalid jwk member value")
			}
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return opt.None[PublicKey](), errors.New("unterminated jwk object")
	}
	return buildPublicKey(r)
}

func readStringArrayField(dec *jsontext.Decoder, field string) ([]string, error) {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindBeginArray {
		return nil, fmt.Errorf("jwk %s must be an array of strings", field)
	}
	var out []string
	for dec.PeekKind() != jsontext.KindEndArray {
		elem, err := dec.ReadToken()
		if err != nil || elem.Kind() != jsontext.KindString {
			return nil, fmt.Errorf("jwk %s must be an array of strings", field)
		}
		out = append(out, strings.Clone(elem.String()))
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, fmt.Errorf("jwk %s array ended unexpectedly", field)
	}
	return out, nil
}

func buildPublicKey(r rawJWK) (opt.Val[PublicKey], error) {
	kty, hasKty := r.kty.Get()
	if !hasKty || kty == "" {
		return opt.None[PublicKey](), errors.New("jwk missing required kty")
	}
	if use, hasUse := r.use.Get(); hasUse && use != "sig" {
		return opt.None[PublicKey](), nil
	}
	if ops, hasOps := r.keyOps.Get(); hasOps && !slices.Contains(ops, "verify") {
		return opt.None[PublicKey](), nil
	}
	switch kty {
	case "RSA":
		return buildRSAPublicKey(r)
	case "EC":
		return buildECPublicKey(r)
	default:
		return opt.None[PublicKey](), nil
	}
}

func buildRSAPublicKey(r rawJWK) (opt.Val[PublicKey], error) {
	nStr, hasN := r.n.Get()
	eStr, hasE := r.e.Get()
	if !hasN || !hasE {
		return opt.None[PublicKey](), errors.New("jwk rsa key missing n or e")
	}
	nBytes, err := strictDecodeBase64URL(nStr, false)
	if err != nil {
		return opt.None[PublicKey](), errors.New("jwk rsa modulus n is not valid base64url")
	}
	if nBytes[0] == 0 {
		return opt.None[PublicKey](), errors.New("jwk rsa modulus n has leading zero byte")
	}
	if nBytes[len(nBytes)-1]&1 == 0 {
		return opt.None[PublicKey](), errors.New("jwk rsa modulus n must be odd")
	}
	eBytes, err := strictDecodeBase64URL(eStr, false)
	if err != nil {
		return opt.None[PublicKey](), errors.New("jwk rsa exponent e is not valid base64url")
	}
	if eBytes[0] == 0 {
		return opt.None[PublicKey](), errors.New("jwk rsa exponent e has leading zero byte")
	}
	if eBytes[len(eBytes)-1]&1 == 0 {
		return opt.None[PublicKey](), errors.New("jwk rsa exponent e must be odd")
	}
	if len(eBytes) == 1 && eBytes[0] < 3 {
		return opt.None[PublicKey](), errors.New("jwk rsa exponent e must be at least 3")
	}
	if len(eBytes) > 4 {
		return opt.None[PublicKey](), nil
	}
	var eVal uint64
	for _, b := range eBytes {
		eVal = (eVal << 8) | uint64(b)
	}
	if eVal > math.MaxInt32 {
		return opt.None[PublicKey](), nil
	}
	nBits := len(nBytes)*8 - bits.LeadingZeros8(nBytes[0])
	if nBits < MinRSABits || nBits > MaxRSABits {
		return opt.None[PublicKey](), nil
	}
	var parsedAlg opt.Val[Alg]
	if algStr, hasAlg := r.alg.Get(); hasAlg {
		a, ok := ParseAlg(algStr)
		if !ok || !a.isRSA() {
			return opt.None[PublicKey](), nil
		}
		parsedAlg = opt.Some(a)
	}
	return opt.Some(PublicKey{
		alg: parsedAlg,
		kid: r.kid,
		material: rsaKeyMaterial{
			n: nBytes,
			e: int(eVal),
		},
	}), nil
}

func buildECPublicKey(r rawJWK) (opt.Val[PublicKey], error) {
	crvStr, hasCrv := r.crv.Get()
	if !hasCrv || crvStr == "" {
		return opt.None[PublicKey](), errors.New("jwk ec key missing crv")
	}
	var curve Curve
	switch crvStr {
	case "P-256":
		curve = CurveP256
	case "P-384":
		curve = CurveP384
	case "P-521":
		curve = CurveP521
	default:
		return opt.None[PublicKey](), nil
	}
	xStr, hasX := r.x.Get()
	yStr, hasY := r.y.Get()
	if !hasX || !hasY {
		return opt.None[PublicKey](), errors.New("jwk ec key missing x or y")
	}
	xBytes, err := strictDecodeBase64URL(xStr, false)
	if err != nil {
		return opt.None[PublicKey](), errors.New("jwk ec coordinate x is not valid base64url")
	}
	yBytes, err := strictDecodeBase64URL(yStr, false)
	if err != nil {
		return opt.None[PublicKey](), errors.New("jwk ec coordinate y is not valid base64url")
	}
	coordLen := curve.coordLen()
	if len(xBytes) != coordLen || len(yBytes) != coordLen {
		return opt.None[PublicKey](), fmt.Errorf("jwk ec coordinates must be %d bytes each", coordLen)
	}
	ecCurve, ok := ellipticCurve(curve)
	if !ok {
		return opt.None[PublicKey](), errors.New("unsupported ec curve")
	}
	uncompressed := make([]byte, 1+2*coordLen)
	uncompressed[0] = 0x04
	copy(uncompressed[1:1+coordLen], xBytes)
	copy(uncompressed[1+coordLen:], yBytes)
	if _, err := ecdsa.ParseUncompressedPublicKey(ecCurve, uncompressed); err != nil {
		return opt.None[PublicKey](), errors.New("jwk ec point is not on curve")
	}
	var parsedAlg opt.Val[Alg]
	if algStr, hasAlg := r.alg.Get(); hasAlg {
		a, ok := ParseAlg(algStr)
		if !ok || a != curve.alg() {
			return opt.None[PublicKey](), nil
		}
		parsedAlg = opt.Some(a)
	}
	return opt.Some(PublicKey{
		alg: parsedAlg,
		kid: r.kid,
		material: ecKeyMaterial{
			curve: curve,
			x:     xBytes,
			y:     yBytes,
		},
	}), nil
}
