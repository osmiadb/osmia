package jose

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// minNumericDateUnix is 0001-01-01T00:00:00Z in Unix seconds.
	minNumericDateUnix int64 = -62135596800
	// maxNumericDateUnix is 9999-12-31T23:59:59Z in Unix seconds.
	maxNumericDateUnix int64 = 253402300799
)

var pow10 = [12]uint64{
	1,
	10,
	100,
	1_000,
	10_000,
	100_000,
	1_000_000,
	10_000_000,
	100_000_000,
	1_000_000_000,
	10_000_000_000,
	100_000_000_000,
}

// Header holds the validated JWS protected header parameters needed for key
// selection and signature verification.
type Header struct {
	Alg   Alg
	KeyID opt.Val[string]
}

// UnverifiedJWT holds a syntactically parsed and strictly JSON-validated JWS
// compact JWT whose signature has not yet been verified.
type UnverifiedJWT struct {
	parsed       bool
	signingInput string
	sig          []byte
	header       []byte
	payload      []byte
}

// ParseUnverifiedJWT parses a compact three-segment JWS JWT
// (headerB64.payloadB64.sigB64). Header and payload must be non-empty strict
// base64url segments containing strict JSON objects; the signature segment may
// be empty so unsecured tokens reach CheckHeader while empty signatures with
// allowed algorithms fail VerifySignature.
func ParseUnverifiedJWT(raw string) (UnverifiedJWT, error) {
	p1, rest, ok := strings.Cut(raw, ".")
	if !ok {
		return UnverifiedJWT{}, errors.New("jwt must have three dot-separated segments")
	}
	p2, p3, ok := strings.Cut(rest, ".")
	if !ok || strings.ContainsRune(p3, '.') {
		return UnverifiedJWT{}, errors.New("jwt must have three dot-separated segments")
	}
	headerBytes, err := strictDecodeBase64URL(p1, false)
	if err != nil {
		return UnverifiedJWT{}, errors.New("jwt header segment is not valid base64url")
	}
	payloadBytes, err := strictDecodeBase64URL(p2, false)
	if err != nil {
		return UnverifiedJWT{}, errors.New("jwt payload segment is not valid base64url")
	}
	sigBytes, err := strictDecodeBase64URL(p3, true)
	if err != nil {
		return UnverifiedJWT{}, errors.New("jwt signature segment is not valid base64url")
	}
	if err := validateJSONObject(headerBytes); err != nil {
		return UnverifiedJWT{}, err
	}
	if err := validateJSONObject(payloadBytes); err != nil {
		return UnverifiedJWT{}, err
	}
	return UnverifiedJWT{
		parsed:       true,
		signingInput: strings.Clone(raw[:len(p1)+1+len(p2)]),
		sig:          sigBytes,
		header:       headerBytes,
		payload:      payloadBytes,
	}, nil
}

// Issuer returns the non-empty top-level string "iss" claim if present and
// valid.
func (j UnverifiedJWT) Issuer() (string, bool) {
	if !j.parsed {
		return "", false
	}
	return j.nonEmptyStringClaim("iss")
}

// Subject returns the non-empty top-level string "sub" claim if present and
// valid.
func (j UnverifiedJWT) Subject() (string, bool) {
	if !j.parsed {
		return "", false
	}
	return j.nonEmptyStringClaim("sub")
}

// Audiences returns the non-empty top-level "aud" claim as one or more
// non-empty strings. Arrays containing any non-string or empty element, empty
// arrays, and empty strings are rejected.
func (j UnverifiedJWT) Audiences() ([]string, bool) {
	if !j.parsed {
		return nil, false
	}
	dec, ok := seekTopLevelMember(j.payload, "aud")
	if !ok {
		return nil, false
	}
	return readStringOrStringArray(dec, false)
}

// CheckHeader validates the protected JWS header: "alg" must be one of the
// nine allowed algorithms, "crit" must be absent, and "kid", if present, must
// be a non-empty string. "jwk", "jku", "x5u", "x5c", "typ", "cty", and other
// header parameters are ignored.
func (j UnverifiedJWT) CheckHeader() (Header, error) {
	if !j.parsed {
		return Header{}, errors.New("jwt is not parsed")
	}
	dec := jsontext.NewDecoder(bytes.NewBuffer(j.header))
	if tok, err := dec.ReadToken(); err != nil || tok.Kind() != jsontext.KindBeginObject {
		return Header{}, errors.New("jwt header must be an object")
	}
	var alg opt.Val[Alg]
	var kid opt.Val[string]
	for dec.PeekKind() != jsontext.KindEndObject {
		nameTok, err := dec.ReadToken()
		if err != nil || nameTok.Kind() != jsontext.KindString {
			return Header{}, errors.New("jwt header member name must be a string")
		}
		switch nameTok.String() {
		case "alg":
			if dec.PeekKind() != jsontext.KindString {
				return Header{}, errors.New("jwt header alg is not allowed")
			}
			tok, err := dec.ReadToken()
			if err != nil {
				return Header{}, errors.New("jwt header alg is not allowed")
			}
			a, ok := ParseAlg(tok.String())
			if !ok {
				return Header{}, errors.New("jwt header alg is not allowed")
			}
			alg = opt.Some(a)
		case "crit":
			return Header{}, errors.New("jwt header contains unsupported crit parameter")
		case "kid":
			if dec.PeekKind() != jsontext.KindString {
				return Header{}, errors.New("jwt header kid must be a non-empty string")
			}
			tok, err := dec.ReadToken()
			if err != nil {
				return Header{}, errors.New("jwt header kid must be a non-empty string")
			}
			id := strings.Clone(tok.String())
			if id == "" {
				return Header{}, errors.New("jwt header kid must be a non-empty string")
			}
			kid = opt.Some(id)
		default:
			if err := dec.SkipValue(); err != nil {
				return Header{}, errors.New("jwt header contains invalid member value")
			}
		}
	}
	a, ok := alg.Get()
	if !ok || !a.Valid() {
		return Header{}, errors.New("jwt header missing alg")
	}
	return Header{
		Alg:   a,
		KeyID: kid,
	}, nil
}

// VerifySignature verifies the JWS signature over the exact headerB64.payloadB64
// signing input using key and alg. It returns false if the header is invalid,
// if its algorithm differs from alg, if the signature is empty, or if key is
// incompatible with alg.
func (j UnverifiedJWT) VerifySignature(key PublicKey, alg Alg) bool {
	hdr, err := j.CheckHeader()
	if err != nil || hdr.Alg != alg {
		return false
	}
	return verifyAlgSignature(key, alg, j.signingInput, j.sig)
}

// Exp returns the required top-level NumericDate "exp" claim parsed with exact
// decimal arithmetic in [0001-01-01T00:00:00Z, 9999-12-31T23:59:59Z].
func (j UnverifiedJWT) Exp() (time.Time, error) {
	if !j.parsed {
		return time.Time{}, errors.New("jwt is not parsed")
	}
	v, err := j.numericDateClaim("exp")
	if err != nil {
		return time.Time{}, err
	}
	t, ok := v.Get()
	if !ok {
		return time.Time{}, errors.New("jwt payload missing exp claim")
	}
	return t, nil
}

// Nbf returns the optional top-level NumericDate "nbf" claim parsed with exact
// decimal arithmetic in [0001-01-01T00:00:00Z, 9999-12-31T23:59:59Z].
func (j UnverifiedJWT) Nbf() (opt.Val[time.Time], error) {
	if !j.parsed {
		return opt.None[time.Time](), errors.New("jwt is not parsed")
	}
	return j.numericDateClaim("nbf")
}

// RoleClaim reads the exact top-level literal key literalKey from the JWT
// payload without path splitting. The value must be a string or a non-empty
// array of strings; empty string values and elements are allowed.
func (j UnverifiedJWT) RoleClaim(literalKey string) ([]string, error) {
	if !j.parsed {
		return nil, errors.New("jwt is not parsed")
	}
	if literalKey == "" {
		return nil, errors.New("role claim key must be non-empty")
	}
	dec, ok := seekTopLevelMember(j.payload, literalKey)
	if !ok {
		return nil, errors.New("jwt payload missing role claim")
	}
	vals, ok := readStringOrStringArray(dec, true)
	if !ok {
		return nil, errors.New("jwt role claim must be a string or non-empty string array")
	}
	return vals, nil
}

// TenantClaim reads the exact top-level literal key literalKey from the JWT
// payload without path splitting. The value must be a non-empty JSON string.
func (j UnverifiedJWT) TenantClaim(literalKey string) (string, error) {
	if !j.parsed {
		return "", errors.New("jwt is not parsed")
	}
	if literalKey == "" {
		return "", errors.New("tenant claim key must be non-empty")
	}
	val, ok := j.nonEmptyStringClaim(literalKey)
	if !ok {
		return "", errors.New("jwt tenant claim must be a non-empty string")
	}
	return val, nil
}

func (j UnverifiedJWT) nonEmptyStringClaim(key string) (string, bool) {
	dec, ok := seekTopLevelMember(j.payload, key)
	if !ok {
		return "", false
	}
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindString {
		return "", false
	}
	s := strings.Clone(tok.String())
	if s == "" {
		return "", false
	}
	return s, true
}

func (j UnverifiedJWT) numericDateClaim(key string) (opt.Val[time.Time], error) {
	dec, ok := seekTopLevelMember(j.payload, key)
	if !ok {
		return opt.None[time.Time](), nil
	}
	tok, err := dec.ReadToken()
	if err != nil || tok.Kind() != jsontext.KindNumber {
		return opt.None[time.Time](), errors.New("jwt numeric date claim must be a json number")
	}
	t, err := parseNumericDate(tok.String())
	if err != nil {
		return opt.None[time.Time](), err
	}
	return opt.Some(t), nil
}

// parseNumericDate converts a validated JSON number token into a UTC time.Time
// using exact base-10 arithmetic without float64 conversion.
func parseNumericDate(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, errors.New("jwt numeric date is empty")
	}
	neg := false
	s := raw
	if s[0] == '-' {
		neg = true
		s = s[1:]
	}
	mantissa := s
	expPart := ""
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		mantissa = s[:idx]
		expPart = s[idx+1:]
	}
	intPart, fracPart, _ := strings.Cut(mantissa, ".")
	digits := make([]byte, 0, len(intPart)+len(fracPart))
	digits = append(digits, intPart...)
	digits = append(digits, fracPart...)
	decExp := -int64(len(fracPart))

	// Trim leading zeros.
	for len(digits) > 0 && digits[0] == '0' {
		digits = digits[1:]
	}
	if len(digits) == 0 {
		return time.Unix(0, 0).UTC(), nil
	}
	// Trim trailing zeros while preserving the decimal exponent.
	for len(digits) > 0 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
		decExp++
	}

	var expVal int64
	if expPart != "" {
		expNeg := false
		switch expPart[0] {
		case '-':
			expNeg = true
			expPart = expPart[1:]
		case '+':
			expPart = expPart[1:]
		}
		expPart = strings.TrimLeft(expPart, "0")
		if len(expPart) > 9 {
			if expNeg {
				return time.Time{}, errors.New("jwt numeric date exceeds nanosecond precision")
			}
			return time.Time{}, errors.New("jwt numeric date out of range")
		}
		for i := range len(expPart) {
			expVal = expVal*10 + int64(expPart[i]-'0')
		}
		if expNeg {
			expVal = -expVal
		}
	}

	magExp := decExp + expVal
	sigOrder := int64(len(digits)-1) + magExp
	if sigOrder > 11 {
		return time.Time{}, errors.New("jwt numeric date out of range")
	}
	if magExp < -9 {
		return time.Time{}, errors.New("jwt numeric date exceeds nanosecond precision")
	}

	var absSec uint64
	var nsec uint32
	for i, d := range digits {
		digit := uint64(d - '0')
		pos := magExp + int64(len(digits)-1-i)
		if pos >= 0 {
			absSec += digit * pow10[pos]
		} else {
			nsec += uint32(digit * pow10[9+pos])
		}
	}

	var sec, finalNsec int64
	if neg {
		sec = -int64(absSec)
		if nsec > 0 {
			sec--
			finalNsec = 1_000_000_000 - int64(nsec)
		}
	} else {
		sec = int64(absSec)
		finalNsec = int64(nsec)
	}
	if sec < minNumericDateUnix || sec > maxNumericDateUnix || (sec == maxNumericDateUnix && finalNsec > 0) {
		return time.Time{}, errors.New("jwt numeric date out of range")
	}
	return time.Unix(sec, finalNsec).UTC(), nil
}
