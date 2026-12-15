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
)

// encoding is base64url without padding, which refuses an encoding whose
// unused bits are not 0.
var encoding = base64.RawURLEncoding.Strict()

// Digest is the SHA-256 digest of a fence token. The zero Digest is the
// digest of no token: the empty fence_token of a request.
type Digest struct {
	sum [sha256.Size]byte
}

// Has reports whether d is the digest of a token.
func (d Digest) Has() bool { return d != Digest{} }

// Sum returns the SHA-256 digest, the bytes that the DB keeps.
func (d Digest) Sum() [sha256.Size]byte { return d.sum }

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
	if len(raw) != FenceTokenLen || raw[:len(FencePrefix)] != FencePrefix {
		return false
	}
	b, err := encoding.DecodeString(raw[len(FencePrefix):])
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
