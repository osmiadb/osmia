// Package fencetoken reads and makes the secret tokens that a client makes
// on its own machine: the fence tokens of FENCE TENANT, and the static
// tokens that CREATE TOKEN registers by their SHA-256 digest.
//
// A token is a prefix and the base64url encoding of 32 random bytes, without
// padding: 43 characters. Only the canonical encoding is a token: the last
// character holds 2 bits that no byte uses, and they are 0.
//
// The DB keeps a fence token only as its SHA-256 digest. Parse returns the
// digest and drops the token, and a Digest has no method that gives text,
// so the value of a token cannot reach an error or a log line through it.
//
// # Names for errors and logs
//
// FenceID implements dberr.Named. It wraps a fixed 16-byte public fence ID in
// an unexported field and IdentName formats those bytes strictly as a canonical
// lowercase UUID string, so it cannot carry arbitrary text or secret tokens.
package fencetoken

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

const (
	// FencePrefix begins every fence token.
	FencePrefix = "osmia_fence_"
	// StaticPrefix begins every static token.
	StaticPrefix = "osmia_tok_"

	// randomBytes is the number of the random bytes of a token.
	randomBytes = 32
	// FenceTokenLen is the length of a fence token, in bytes.
	FenceTokenLen = len(FencePrefix) + 43
	// StaticTokenLen is the length of a static token, in bytes.
	StaticTokenLen = len(StaticPrefix) + 43
)

// encoding is base64url without padding, which refuses an encoding whose
// unused bits are not 0.
var encoding = base64.RawURLEncoding.Strict()

// BearerSecret holds a raw bearer credential extracted from a request header
// or client configuration. Its String and GoString methods return a fixed
// redacted marker so the secret never reaches logs or error text.
type BearerSecret struct {
	raw string
}

// NewBearerSecret wraps raw as an opaque BearerSecret.
func NewBearerSecret(raw string) BearerSecret { return BearerSecret{raw: raw} }

// Raw returns the underlying bearer credential string.
func (s BearerSecret) Raw() string { return s.raw }

// redacted is what BearerSecret displays instead of its raw value.
const redacted = "[redacted]"

// String returns a fixed redacted text, never the credential value.
func (BearerSecret) String() string { return redacted }

// GoString returns a fixed redacted text, never the credential value.
func (BearerSecret) GoString() string { return redacted }

// Digest is the SHA-256 digest of a fence token. The zero Digest is the
// digest of no token: the empty fence_token of a request.
type Digest struct {
	sum [sha256.Size]byte
}

// StaticDigest is the SHA-256 digest of a canonical static bearer token. Its
// String and GoString methods return a fixed redacted marker so token digests
// cannot leak through logs or error formatting.
type StaticDigest struct {
	sum [sha256.Size]byte
}

// Sum returns the raw 32-byte SHA-256 digest.
func (d StaticDigest) Sum() [sha256.Size]byte { return d.sum }

// String returns a fixed redacted text, never the digest bytes.
func (StaticDigest) String() string { return redacted }

// GoString returns a fixed redacted text, never the digest bytes.
func (StaticDigest) GoString() string { return redacted }

// FenceID is the public 16-byte ID of a fence, which system.tenant_fences and
// TENANT_FENCED metadata show.
type FenceID struct {
	b [16]byte
}

// NewFenceID wraps the 16-byte public fence ID b.
func NewFenceID(b [16]byte) FenceID { return FenceID{b: b} }

// Bytes returns the raw 16 bytes of the fence ID.
func (id FenceID) Bytes() [16]byte { return id.b }

// IdentName formats id as a canonical lowercase UUID string (36 ASCII bytes).
func (id FenceID) IdentName() string {
	var buf [36]byte
	hex.Encode(buf[0:8], id.b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], id.b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], id.b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], id.b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], id.b[10:16])
	return string(buf[:])
}

// Has reports whether d is the digest of a token.
func (d Digest) Has() bool { return d != Digest{} }

// Sum returns the SHA-256 digest, the bytes that the DB keeps.
func (d Digest) Sum() [sha256.Size]byte { return d.sum }

// DigestFromSum wraps a persisted SHA-256 fence-token digest as a Digest.
func DigestFromSum(sum [sha256.Size]byte) Digest { return Digest{sum: sum} }

// Parse returns the digest of the fence token raw. The empty raw is no
// token, and gives the zero Digest. Any other raw that is not a fence token
// in its canonical form fails with INVALID_VALUE.
func Parse(raw string) (Digest, error) {
	if raw == "" {
		return Digest{}, nil
	}
	if !isFenceToken(raw) {
		return Digest{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the fence_token has %d bytes and is not a fence token: a fence token is %s and 43 characters of base64url without padding, %d bytes in all; make one with osmia auth keygen --fence", len(raw), FencePrefix, FenceTokenLen))
	}
	return Digest{sum: sha256.Sum256([]byte(raw))}, nil
}

// isFenceToken reports whether raw is a fence token in its canonical form.
func isFenceToken(raw string) bool {
	return isTokenWithPrefix(raw, FencePrefix, FenceTokenLen)
}

// ParseStaticToken checks that s is a canonical static token
// (osmia_tok_<43 base64url chars> with zero trailing unused bits, 53 bytes)
// and returns the SHA-256 digest of its ASCII bytes. Error messages never
// echo bytes of s.
func ParseStaticToken(s string) (StaticDigest, error) {
	if !isTokenWithPrefix(s, StaticPrefix, StaticTokenLen) {
		return StaticDigest{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the static token has %d bytes and is not in canonical form: a static token is %s and 43 characters of base64url without padding, %d bytes in all", len(s), StaticPrefix, StaticTokenLen))
	}
	return StaticDigest{sum: sha256.Sum256([]byte(s))}, nil
}

// isTokenWithPrefix reports whether raw has prefix, exact total length wantLen,
// and a strict canonical base64url encoding of randomBytes bytes.
func isTokenWithPrefix(raw, prefix string, wantLen int) bool {
	if len(raw) != wantLen || raw[:len(prefix)] != prefix {
		return false
	}
	b, err := encoding.DecodeString(raw[len(prefix):])
	return err == nil && len(b) == randomBytes
}

// GenerateFenceToken returns a new fence token, made of 32 bytes that it
// reads from rand.
func GenerateFenceToken(rand io.Reader) (string, error) {
	enc, err := encodeRandom(rand)
	if err != nil {
		return "", err
	}
	return FencePrefix + enc, nil
}

// GenerateStaticToken returns a new static token, made of 32 bytes that it
// reads from rand, and the SHA-256 digest of the token in 64 lower case hex
// digits: the digest that CREATE TOKEN registers.
func GenerateStaticToken(rand io.Reader) (token, sha256Hex string, err error) {
	enc, err := encodeRandom(rand)
	if err != nil {
		return "", "", err
	}
	token = StaticPrefix + enc
	sum := sha256.Sum256([]byte(token))
	return token, hex.EncodeToString(sum[:]), nil
}

// encodeRandom reads 32 bytes from rand, and returns their encoding.
func encodeRandom(rand io.Reader) (string, error) {
	var b [randomBytes]byte
	if _, err := io.ReadFull(rand, b[:]); err != nil {
		return "", fmt.Errorf("read %d random bytes: %w", randomBytes, err)
	}
	return encoding.EncodeToString(b[:]), nil
}
