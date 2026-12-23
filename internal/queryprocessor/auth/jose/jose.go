// Package jose parses and verifies JWS compact JWTs and JWKS documents using
// only the Go standard library and internal/opt.
//
// # Invariants
//
//   - Alg contains only the nine allowed asymmetric signing algorithms
//     (RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512). Its zero
//     value is invalid and rejected by every function and method.
//   - PublicKey and KeySet are immutable value types holding no
//     crypto.PublicKey interface and no pointer inside opt.Val. Only
//     DecodeJWKS constructs a valid PublicKey, after validating RSA key size
//     (>= MinRSABits) and canonical unsigned big-endian coordinates or fixed
//     curve coordinate lengths and on-curve membership for P-256, P-384, and
//     P-521.
//   - Every untrusted JSON document (JWS header, JWT payload, and JWKS body)
//     is validated before use with encoding/json/jsontext.Decoder for valid
//     UTF-8, a top-level JSON object, zero duplicate member names at any
//     nesting depth, no lone UTF-16 surrogates, nesting depth <= MaxJSONDepth,
//     and no trailing tokens.
//   - Returned errors carry only constant descriptions, byte offsets, or
//     numeric limits; they never wrap jsontext errors and never include bytes
//     from untrusted tokens or JWKS bodies.
//   - NumericDate values (exp and nbf) are parsed using exact decimal
//     arithmetic within [0001-01-01T00:00:00Z, 9999-12-31T23:59:59Z] without
//     float64 conversion.
package jose

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"
	"unicode/utf8"
)

const (
	// MinRSABits is the minimum accepted RSA modulus bit length.
	MinRSABits = 2048
	// MaxJSONDepth is the maximum allowed nesting depth of JSON objects and
	// arrays in a JWS header, JWT payload, or JWKS document.
	MaxJSONDepth = 100
	// MaxJWKSBodyBytes is the maximum accepted JWKS document byte length.
	MaxJWKSBodyBytes = 1 << 20
	// MaxJWKSKeys is the maximum accepted number of entries in a JWKS "keys"
	// array, including entries skipped as unusable for signing.
	MaxJWKSKeys = 64
)

// Alg identifies one of the nine allowed JWS signing algorithms. The zero
// value is invalid.
type Alg uint8

const (
	algInvalid Alg = iota
	AlgRS256
	AlgRS384
	AlgRS512
	AlgPS256
	AlgPS384
	AlgPS512
	AlgES256
	AlgES384
	AlgES512
)

// ParseAlg parses a JWS/JWK algorithm identifier into one of the nine allowed
// signing algorithms.
func ParseAlg(s string) (Alg, bool) {
	switch s {
	case "RS256":
		return AlgRS256, true
	case "RS384":
		return AlgRS384, true
	case "RS512":
		return AlgRS512, true
	case "PS256":
		return AlgPS256, true
	case "PS384":
		return AlgPS384, true
	case "PS512":
		return AlgPS512, true
	case "ES256":
		return AlgES256, true
	case "ES384":
		return AlgES384, true
	case "ES512":
		return AlgES512, true
	default:
		return algInvalid, false
	}
}

// Valid reports whether a is one of the nine allowed signing algorithms.
func (a Alg) Valid() bool {
	switch a {
	case AlgRS256, AlgRS384, AlgRS512, AlgPS256, AlgPS384, AlgPS512, AlgES256, AlgES384, AlgES512:
		return true
	case algInvalid:
		return false
	default:
		return false
	}
}

// String returns the JWS algorithm name, or "" for an invalid Alg.
func (a Alg) String() string {
	switch a {
	case AlgRS256:
		return "RS256"
	case AlgRS384:
		return "RS384"
	case AlgRS512:
		return "RS512"
	case AlgPS256:
		return "PS256"
	case AlgPS384:
		return "PS384"
	case AlgPS512:
		return "PS512"
	case AlgES256:
		return "ES256"
	case AlgES384:
		return "ES384"
	case AlgES512:
		return "ES512"
	case algInvalid:
		return ""
	default:
		return ""
	}
}

func (a Alg) hash() crypto.Hash {
	switch a {
	case AlgRS256, AlgPS256, AlgES256:
		return crypto.SHA256
	case AlgRS384, AlgPS384, AlgES384:
		return crypto.SHA384
	case AlgRS512, AlgPS512, AlgES512:
		return crypto.SHA512
	case algInvalid:
		return 0
	default:
		return 0
	}
}

func (a Alg) isRSA() bool {
	switch a {
	case AlgRS256, AlgRS384, AlgRS512, AlgPS256, AlgPS384, AlgPS512:
		return true
	case algInvalid, AlgES256, AlgES384, AlgES512:
		return false
	default:
		return false
	}
}

func (a Alg) rawSigLen() int {
	switch a {
	case AlgES256:
		return 64
	case AlgES384:
		return 96
	case AlgES512:
		return 132
	case algInvalid, AlgRS256, AlgRS384, AlgRS512, AlgPS256, AlgPS384, AlgPS512:
		return 0
	default:
		return 0
	}
}

func hashSigningInput(a Alg, input string) ([]byte, bool) {
	switch a {
	case AlgRS256, AlgPS256, AlgES256:
		sum := sha256.Sum256([]byte(input))
		return sum[:], true
	case AlgRS384, AlgPS384, AlgES384:
		sum := sha512.Sum384([]byte(input))
		return sum[:], true
	case AlgRS512, AlgPS512, AlgES512:
		sum := sha512.Sum512([]byte(input))
		return sum[:], true
	case algInvalid:
		return nil, false
	default:
		return nil, false
	}
}

func verifyAlgSignature(key PublicKey, alg Alg, signingInput string, sig []byte) bool {
	if !alg.Valid() || !key.CompatibleWith(alg) || len(sig) == 0 {
		return false
	}
	h := alg.hash()
	digest, ok := hashSigningInput(alg, signingInput)
	if !ok {
		return false
	}
	switch alg {
	case AlgRS256, AlgRS384, AlgRS512:
		pub := rsa.PublicKey{
			N: new(big.Int).SetBytes(key.rsaN),
			E: key.rsaE,
		}
		return rsa.VerifyPKCS1v15(&pub, h, digest, sig) == nil
	case AlgPS256, AlgPS384, AlgPS512:
		pub := rsa.PublicKey{
			N: new(big.Int).SetBytes(key.rsaN),
			E: key.rsaE,
		}
		return rsa.VerifyPSS(&pub, h, digest, sig, &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
		}) == nil
	case AlgES256, AlgES384, AlgES512:
		wantLen := alg.rawSigLen()
		if len(sig) != wantLen {
			return false
		}
		curve, ok := ellipticCurve(key.curve)
		if !ok {
			return false
		}
		pub, err := ecdsa.ParseUncompressedPublicKey(curve, key.uncompressedEC())
		if err != nil {
			return false
		}
		half := wantLen / 2
		r := new(big.Int).SetBytes(sig[:half])
		s := new(big.Int).SetBytes(sig[half:])
		return ecdsa.Verify(pub, digest, r, s)
	case algInvalid:
		return false
	default:
		return false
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

func strictDecodeBase64URL(s string, allowEmpty bool) ([]byte, error) {
	if len(s) == 0 {
		if allowEmpty {
			return []byte{}, nil
		}
		return nil, errors.New("empty base64url segment")
	}
	for i := range len(s) {
		c := s[i]
		isValid := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_'
		if !isValid {
			return nil, fmt.Errorf("invalid base64url character at byte offset %d", i)
		}
	}
	out, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, errors.New("invalid base64url encoding")
	}
	return out, nil
}

// validateJSONObject verifies that raw is a single valid UTF-8 JSON object
// with no duplicate member names at any depth, no lone UTF-16 surrogates,
// nesting depth <= MaxJSONDepth, and no trailing tokens.
func validateJSONObject(raw []byte) error {
	if !utf8.Valid(raw) {
		return errors.New("json input contains invalid utf-8")
	}
	dec := jsontext.NewDecoder(bytes.NewBuffer(raw))
	tok, err := dec.ReadToken()
	if err != nil {
		return sanitizedJSONErr(dec, err)
	}
	if tok.Kind() != jsontext.KindBeginObject {
		return errors.New("json input must be an object")
	}
	depth := 1
	for {
		tok, err = dec.ReadToken()
		if err != nil {
			return sanitizedJSONErr(dec, err)
		}
		switch tok.Kind() {
		case jsontext.KindBeginObject, jsontext.KindBeginArray:
			depth++
			if depth > MaxJSONDepth {
				return fmt.Errorf("json nesting depth exceeds limit of %d", MaxJSONDepth)
			}
		case jsontext.KindEndObject, jsontext.KindEndArray:
			depth--
			if depth == 0 {
				_, err = dec.ReadToken()
				if !errors.Is(err, io.EOF) {
					return errors.New("json input contains trailing tokens")
				}
				return nil
			}
		case jsontext.KindString, jsontext.KindNumber, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindInvalid:
		}
	}
}

func sanitizedJSONErr(dec *jsontext.Decoder, err error) error {
	switch {
	case errors.Is(err, io.EOF):
		return errors.New("json input is empty")
	case errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("json input ended unexpectedly")
	case errors.Is(err, jsontext.ErrDuplicateName):
		return errors.New("json object contains duplicate member name")
	}
	at := dec.InputOffset()
	if se, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		at = se.ByteOffset
	}
	return fmt.Errorf("invalid json syntax at byte offset %d", at)
}

// seekTopLevelMember positions dec immediately before the value token of the
// named top-level member in raw (already validated by validateJSONObject).
func seekTopLevelMember(raw []byte, key string) (*jsontext.Decoder, bool) {
	dec := jsontext.NewDecoder(bytes.NewBuffer(raw))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != jsontext.KindBeginObject {
		return nil, false
	}
	for dec.PeekKind() != jsontext.KindEndObject {
		tok, err := dec.ReadToken()
		if err != nil || tok.Kind() != jsontext.KindString {
			return nil, false
		}
		if tok.String() == key {
			return dec, true
		}
		if err := dec.SkipValue(); err != nil {
			return nil, false
		}
	}
	return nil, false
}

func readStringOrStringArray(dec *jsontext.Decoder) ([]string, bool) {
	switch dec.PeekKind() {
	case jsontext.KindString:
		tok, err := dec.ReadToken()
		if err != nil {
			return nil, false
		}
		s := strings.Clone(tok.String())
		if s == "" {
			return nil, false
		}
		return []string{s}, true
	case jsontext.KindBeginArray:
		if _, err := dec.ReadToken(); err != nil {
			return nil, false
		}
		var out []string
		for dec.PeekKind() != jsontext.KindEndArray {
			tok, err := dec.ReadToken()
			if err != nil || tok.Kind() != jsontext.KindString {
				return nil, false
			}
			s := strings.Clone(tok.String())
			if s == "" {
				return nil, false
			}
			out = append(out, s)
		}
		if len(out) == 0 {
			return nil, false
		}
		if _, err := dec.ReadToken(); err != nil {
			return nil, false
		}
		return out, true
	case jsontext.KindInvalid, jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindNumber, jsontext.KindBeginObject, jsontext.KindEndObject, jsontext.KindEndArray:
		return nil, false
	default:
		return nil, false
	}
}
