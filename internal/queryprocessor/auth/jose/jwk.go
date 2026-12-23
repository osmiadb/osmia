package jose

import (
	"crypto/ecdsa"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
)

// KeyKind identifies the asymmetric key family of a PublicKey.
type KeyKind uint8

const (
	keyKindInvalid KeyKind = iota
	KeyKindRSA
	KeyKindEC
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

// PublicKey is an immutable value struct holding one validated RSA or EC
// public key usable for JWS verification. It stores no crypto.PublicKey
// interface and no pointer inside opt.Val.
type PublicKey struct {
	kind    KeyKind
	alg     opt.Val[Alg]
	kid     opt.Val[string]
	rsaN    []byte
	rsaE    int
	rsaBits int
	curve   Curve
	ecX     []byte
	ecY     []byte
}

// Valid reports whether k holds a validated RSA or EC public key.
func (k PublicKey) Valid() bool {
	switch k.kind {
	case KeyKindRSA:
		return len(k.rsaN) > 0 && k.rsaN[0] != 0 && k.rsaBits >= MinRSABits && k.rsaE >= 3 && k.rsaE%2 == 1
	case KeyKindEC:
		n := k.curve.coordLen()
		return n > 0 && len(k.ecX) == n && len(k.ecY) == n
	case keyKindInvalid:
		return false
	default:
		return false
	}
}

// Kind returns the key family of k.
func (k PublicKey) Kind() KeyKind { return k.kind }

// Curve returns the elliptic curve of an EC key, or the invalid zero Curve.
func (k PublicKey) Curve() Curve { return k.curve }

// KeyID returns the JWK "kid" parameter when present.
func (k PublicKey) KeyID() opt.Val[string] { return k.kid }

// Alg returns the JWK "alg" parameter when present.
func (k PublicKey) Alg() opt.Val[Alg] { return k.alg }

// RSABits returns the RSA modulus bit length, or 0 for non-RSA keys.
func (k PublicKey) RSABits() int { return k.rsaBits }

// CompatibleWith reports whether k can verify JWS signatures produced with alg.
func (k PublicKey) CompatibleWith(alg Alg) bool {
	if !alg.Valid() || !k.Valid() {
		return false
	}
	if keyAlg, hasAlg := k.alg.Get(); hasAlg {
		return keyAlg == alg
	}
	switch k.kind {
	case KeyKindRSA:
		return alg.isRSA()
	case KeyKindEC:
		return k.curve.alg() == alg
	case keyKindInvalid:
		return false
	default:
		return false
	}
}

func (k PublicKey) uncompressedEC() []byte {
	n := k.curve.coordLen()
	buf := make([]byte, 1+2*n)
	buf[0] = 0x04
	copy(buf[1:1+n], k.ecX)
	copy(buf[1+n:], k.ecY)
	return buf
}

// KeySet is an immutable value struct holding the usable signing keys decoded
// from a JWKS document.
type KeySet struct {
	keys []PublicKey
}

// Len returns the number of usable signing keys in ks.
func (ks KeySet) Len() int { return len(ks.keys) }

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
// "verify", unsupported kty or crv, RSA keys under MinRSABits, or JWK alg
// outside the nine allowed algorithms or mismatched with key type/curve) are
// skipped as unusable for signing.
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
		key, usable, err := decodeJWKObject(dec)
		if err != nil {
			return KeySet{}, err
		}
		if usable {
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

func decodeJWKObject(dec *jsontext.Decoder) (PublicKey, bool, error) {
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindBeginObject {
		return PublicKey{}, false, errors.New("jwk entry must be an object")
	}
	var r rawJWK
	for dec.PeekKind() != jsontext.KindEndObject {
		nameTok, err := dec.ReadToken()
		if err != nil || nameTok.Kind() != jsontext.KindString {
			return PublicKey{}, false, errors.New("jwk member name must be a string")
		}
		switch nameTok.String() {
		case "kty":
			s, err := readJWKStringField(dec, "kty")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.kty = opt.Some(s)
		case "use":
			s, err := readJWKStringField(dec, "use")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.use = opt.Some(s)
		case "key_ops":
			ops, err := readStringArrayField(dec, "key_ops")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.keyOps = opt.Some(ops)
		case "alg":
			s, err := readJWKStringField(dec, "alg")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.alg = opt.Some(s)
		case "kid":
			s, err := readJWKStringField(dec, "kid")
			if err != nil {
				return PublicKey{}, false, err
			}
			if s == "" {
				return PublicKey{}, false, errors.New("jwk kid must be non-empty")
			}
			r.kid = opt.Some(s)
		case "crv":
			s, err := readJWKStringField(dec, "crv")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.crv = opt.Some(s)
		case "n":
			s, err := readJWKStringField(dec, "n")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.n = opt.Some(s)
		case "e":
			s, err := readJWKStringField(dec, "e")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.e = opt.Some(s)
		case "x":
			s, err := readJWKStringField(dec, "x")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.x = opt.Some(s)
		case "y":
			s, err := readJWKStringField(dec, "y")
			if err != nil {
				return PublicKey{}, false, err
			}
			r.y = opt.Some(s)
		default:
			if err := dec.SkipValue(); err != nil {
				return PublicKey{}, false, errors.New("invalid jwk member value")
			}
		}
	}
	if _, err := dec.ReadToken(); err != nil {
		return PublicKey{}, false, errors.New("unterminated jwk object")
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

func buildPublicKey(r rawJWK) (PublicKey, bool, error) {
	kty, hasKty := r.kty.Get()
	if !hasKty || kty == "" {
		return PublicKey{}, false, errors.New("jwk missing required kty")
	}
	if use, hasUse := r.use.Get(); hasUse && use != "sig" {
		return PublicKey{}, false, nil
	}
	if ops, hasOps := r.keyOps.Get(); hasOps && !slices.Contains(ops, "verify") {
		return PublicKey{}, false, nil
	}
	switch kty {
	case "RSA":
		return buildRSAPublicKey(r)
	case "EC":
		return buildECPublicKey(r)
	default:
		return PublicKey{}, false, nil
	}
}

func buildRSAPublicKey(r rawJWK) (PublicKey, bool, error) {
	nStr, hasN := r.n.Get()
	eStr, hasE := r.e.Get()
	if !hasN || !hasE {
		return PublicKey{}, false, errors.New("jwk rsa key missing n or e")
	}
	nBytes, err := strictDecodeBase64URL(nStr, false)
	if err != nil {
		return PublicKey{}, false, errors.New("jwk rsa modulus n is not valid base64url")
	}
	if nBytes[0] == 0 {
		return PublicKey{}, false, errors.New("jwk rsa modulus n has leading zero byte")
	}
	eBytes, err := strictDecodeBase64URL(eStr, false)
	if err != nil {
		return PublicKey{}, false, errors.New("jwk rsa exponent e is not valid base64url")
	}
	if eBytes[0] == 0 {
		return PublicKey{}, false, errors.New("jwk rsa exponent e has leading zero byte")
	}
	if len(eBytes) > 4 {
		return PublicKey{}, false, errors.New("jwk rsa exponent e exceeds supported size")
	}
	var eVal uint64
	for _, b := range eBytes {
		eVal = (eVal << 8) | uint64(b)
	}
	if eVal < 3 || eVal%2 == 0 || eVal > math.MaxInt32 {
		return PublicKey{}, false, errors.New("jwk rsa exponent e must be odd and at least 3")
	}
	nBits := (len(nBytes)-1)*8 + bits.Len8(nBytes[0])
	if nBits < MinRSABits {
		return PublicKey{}, false, nil
	}
	var parsedAlg opt.Val[Alg]
	if algStr, hasAlg := r.alg.Get(); hasAlg {
		a, ok := ParseAlg(algStr)
		if !ok || !a.isRSA() {
			return PublicKey{}, false, nil
		}
		parsedAlg = opt.Some(a)
	}
	return PublicKey{
		kind:    KeyKindRSA,
		alg:     parsedAlg,
		kid:     r.kid,
		rsaN:    nBytes,
		rsaE:    int(eVal),
		rsaBits: nBits,
	}, true, nil
}

func buildECPublicKey(r rawJWK) (PublicKey, bool, error) {
	crvStr, hasCrv := r.crv.Get()
	if !hasCrv || crvStr == "" {
		return PublicKey{}, false, errors.New("jwk ec key missing crv")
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
		return PublicKey{}, false, nil
	}
	xStr, hasX := r.x.Get()
	yStr, hasY := r.y.Get()
	if !hasX || !hasY {
		return PublicKey{}, false, errors.New("jwk ec key missing x or y")
	}
	xBytes, err := strictDecodeBase64URL(xStr, false)
	if err != nil {
		return PublicKey{}, false, errors.New("jwk ec coordinate x is not valid base64url")
	}
	yBytes, err := strictDecodeBase64URL(yStr, false)
	if err != nil {
		return PublicKey{}, false, errors.New("jwk ec coordinate y is not valid base64url")
	}
	coordLen := curve.coordLen()
	if len(xBytes) != coordLen || len(yBytes) != coordLen {
		return PublicKey{}, false, fmt.Errorf("jwk ec coordinates must be %d bytes each", coordLen)
	}
	ecCurve, ok := ellipticCurve(curve)
	if !ok {
		return PublicKey{}, false, errors.New("unsupported ec curve")
	}
	uncompressed := make([]byte, 1+2*coordLen)
	uncompressed[0] = 0x04
	copy(uncompressed[1:1+coordLen], xBytes)
	copy(uncompressed[1+coordLen:], yBytes)
	if _, err := ecdsa.ParseUncompressedPublicKey(ecCurve, uncompressed); err != nil {
		return PublicKey{}, false, errors.New("jwk ec point is not on curve")
	}
	var parsedAlg opt.Val[Alg]
	if algStr, hasAlg := r.alg.Get(); hasAlg {
		a, ok := ParseAlg(algStr)
		if !ok || a != curve.alg() {
			return PublicKey{}, false, nil
		}
		parsedAlg = opt.Some(a)
	}
	return PublicKey{
		kind:  KeyKindEC,
		alg:   parsedAlg,
		kid:   r.kid,
		curve: curve,
		ecX:   xBytes,
		ecY:   yBytes,
	}, true, nil
}
