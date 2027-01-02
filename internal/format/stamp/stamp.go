// Package stamp encodes, parses, and verifies order-preserving cross-shard
// causal ordering stamps bound to a database history and a 32-byte Meta
// signing key.
//
// Wire format v1 (EncodedLen = 163, PrefixLen = 83):
//
//	"s1." (3 bytes)
//	+ 80 lowercase hex chars of the 40-byte ids.DatabaseHistory
//	+ 16 lowercase hex chars of big-endian uint64(stamp) ^ (1 << 63)
//	+ 64 lowercase hex chars of HMAC-SHA256("osmia.stamp.v1" || 40B history || 8B orderedStamp)
//
// Invariants:
//   - For any two stamps with the same PrefixLen-byte prefix, ASCII string
//     order matches numeric ids.Stamp order across the full signed int64 range.
//   - SigningKey stores its secret bytes inside an unexported closure so fmt
//     verbs never expose raw key bytes (even inside unexported struct fields or
//     opt.Val[SigningKey]) and == comparison is rejected at compile time.
//   - Identity binds a validated ids.DatabaseHistory and SigningKey as one
//     value so callers cannot hold a half-set pair, and redacts formatting.
//   - Parsed keeps ids.Stamp unexported and only returns it from Verify after
//     constant-time HMAC-SHA256 verification under a valid SigningKey.
//   - Zero-value SigningKey{}, Identity{}, and Parsed{} are rejected by Encode,
//     Sign, and Verify. CheckAfterStampRange does not accept stamps whose +1
//     microsecond successor overflows signed int64 nanoseconds.
//   - This package never reads crypto/rand; callers pass an io.Reader (such as
//     crypto/rand.Reader) to GenerateSigningKey.
package stamp

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

const (
	// SigningKeySize is the encoded size in bytes of a Meta stamp signing key.
	SigningKeySize = 32
	// PrefixLen is the fixed ASCII prefix length identifying the version and
	// database history ("s1." + 80 lowercase hex chars).
	PrefixLen = 83
	// EncodedLen is the encoded length in bytes of a v1 stamp string.
	EncodedLen = 163

	// MinStamp is the smallest ids.Stamp whose value fits in signed int64
	// nanoseconds.
	MinStamp = ids.Stamp(math.MinInt64 / 1000)
	// MaxStamp is the largest ids.Stamp whose value fits in signed int64
	// nanoseconds.
	MaxStamp = ids.Stamp(math.MaxInt64 / 1000)
	// MaxAfterStamp is the largest ids.Stamp whose +1 microsecond successor
	// fits in signed int64 nanoseconds.
	MaxAfterStamp = MaxStamp - 1

	stampVersion = "s1."
	domainTag    = "osmia.stamp.v1"

	historyOff  = len(stampVersion)
	stampOff    = historyOff + ids.DatabaseHistorySize*2
	macOff      = stampOff + 8*2
	macInputLen = len(domainTag) + ids.DatabaseHistorySize + 8

	hexDigits = "0123456789abcdef"
	signBit   = uint64(1) << 63
)

var (
	// ErrInvalidStamp reports that a stamp token was not produced by Parse or
	// carries an invalid database history.
	ErrInvalidStamp = errors.New("stamp token is invalid")
	// ErrHistoryMismatch reports that a parsed stamp belongs to a different
	// database history than the active Identity.
	ErrHistoryMismatch = errors.New("stamp database history does not match")
	// ErrSignatureMismatch reports that a parsed stamp failed HMAC-SHA256
	// verification under the active signing key.
	ErrSignatureMismatch = errors.New("stamp signature is invalid")

	errSigningKeyLen   = errors.New("decode stamp signing key: invalid length, want 32 bytes")
	errSigningKeyZero  = errors.New("decode stamp signing key: key must not be all zeros")
	errSigningKeyUnset = errors.New("stamp signing key is invalid")
	errStampLen        = errors.New("parse stamp: invalid length")
	errStampPrefix     = errors.New("parse stamp: invalid version prefix")
	errStampHex        = errors.New("parse stamp: invalid lowercase hex character")
)

// SigningKey holds a validated non-zero 32-byte HMAC-SHA256 secret key inside
// an unexported closure. Formatting verbs always print "[REDACTED]".
type SigningKey struct {
	read func() [SigningKeySize]byte
}

// DecodeSigningKey validates that b holds exactly SigningKeySize non-zero
// bytes and returns a SigningKey backed by an independent copy of b.
func DecodeSigningKey(b []byte) (SigningKey, error) {
	if len(b) != SigningKeySize {
		return SigningKey{}, errSigningKeyLen
	}
	var secret [SigningKeySize]byte
	copy(secret[:], b)
	if secret == ([SigningKeySize]byte{}) {
		return SigningKey{}, errSigningKeyZero
	}
	return SigningKey{read: func() [SigningKeySize]byte { return secret }}, nil
}

// Bytes returns a copy of the 32-byte secret for Meta KV persistence, or all
// zeros for a zero-value SigningKey.
func (k SigningKey) Bytes() [SigningKeySize]byte {
	if k.read == nil {
		return [SigningKeySize]byte{}
	}
	return k.read()
}

func (k SigningKey) validBytes() ([SigningKeySize]byte, error) {
	if k.read == nil {
		return [SigningKeySize]byte{}, errSigningKeyUnset
	}
	secret := k.read()
	if secret == ([SigningKeySize]byte{}) {
		return [SigningKeySize]byte{}, errSigningKeyZero
	}
	return secret, nil
}

// String redacts the key material.
func (SigningKey) String() string { return "[REDACTED]" }

// GoString redacts the key material.
func (SigningKey) GoString() string { return "[REDACTED]" }

// Format redacts the key material for all fmt verbs.
func (SigningKey) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "[REDACTED]") }

// GenerateSigningKey reads SigningKeySize bytes from r and returns a validated
// non-zero SigningKey, retrying up to 4 times if r yields all zeros or a key
// equal to exclude when exclude is present.
func GenerateSigningKey(r io.Reader, exclude opt.Val[SigningKey]) (SigningKey, error) {
	if r == nil {
		return SigningKey{}, errors.New("generate stamp signing key: reader is nil")
	}
	var excluded [SigningKeySize]byte
	hasExclude := false
	if prev, ok := exclude.Get(); ok {
		var err error
		excluded, err = prev.validBytes()
		if err != nil {
			return SigningKey{}, fmt.Errorf("generate stamp signing key: excluded key: %w", err)
		}
		hasExclude = true
	}
	var raw [SigningKeySize]byte
	var lastErr error
	for range 4 {
		if _, err := io.ReadFull(r, raw[:]); err != nil {
			return SigningKey{}, fmt.Errorf("generate stamp signing key: %w", err)
		}
		sk, err := DecodeSigningKey(raw[:])
		if err != nil {
			lastErr = err
			continue
		}
		if hasExclude && raw == excluded {
			lastErr = errors.New("generated key matched excluded signing key")
			continue
		}
		return sk, nil
	}
	return SigningKey{}, fmt.Errorf("generate stamp signing key: %w", lastErr)
}

// Identity binds a validated ids.DatabaseHistory with its active SigningKey.
// A zero Identity{} is invalid and rejected by Sign and Verify. Formatting
// verbs always print "[REDACTED]".
type Identity struct {
	history ids.DatabaseHistory
	key     SigningKey
	valid   bool
}

// NewIdentity validates history and key and returns their bound Identity.
func NewIdentity(history ids.DatabaseHistory, key SigningKey) (Identity, error) {
	if err := history.Validate(); err != nil {
		return Identity{}, fmt.Errorf("stamp identity: %w", err)
	}
	if _, err := key.validBytes(); err != nil {
		return Identity{}, fmt.Errorf("stamp identity: %w", err)
	}
	return Identity{history: history, key: key, valid: true}, nil
}

// Valid reports whether id was constructed by NewIdentity rather than a zero
// value.
func (id Identity) Valid() bool { return id.valid }

// History returns the bound ids.DatabaseHistory, or the zero value when id is
// invalid.
func (id Identity) History() ids.DatabaseHistory {
	if !id.valid {
		return ids.DatabaseHistory{}
	}
	return id.history
}

// SigningKey returns the bound SigningKey, or the zero value when id is
// invalid.
func (id Identity) SigningKey() SigningKey {
	if !id.valid {
		return SigningKey{}
	}
	return id.key
}

// DecodeIdentityPair decodes the persisted database history and signing key of
// one database. Each found flag says whether its value exists. It returns None
// when neither exists, and an error when only one of them exists or when either
// does not decode.
func DecodeIdentityPair(idRaw []byte, idFound bool, sigRaw []byte, sigFound bool) (opt.Val[Identity], error) {
	switch {
	case !idFound && !sigFound:
		return opt.None[Identity](), nil
	case !sigFound:
		return opt.None[Identity](), errors.New("decode stamp identity: database_id exists without stamp_signing_key")
	case !idFound:
		return opt.None[Identity](), errors.New("decode stamp identity: stamp_signing_key exists without database_id")
	}
	history, err := ids.DatabaseHistoryFromBytes(idRaw)
	if err != nil {
		return opt.None[Identity](), fmt.Errorf("decode stamp identity: database_id: %w", err)
	}
	key, err := DecodeSigningKey(sigRaw)
	if err != nil {
		return opt.None[Identity](), fmt.Errorf("decode stamp identity: stamp_signing_key: %w", err)
	}
	id, err := NewIdentity(history, key)
	if err != nil {
		return opt.None[Identity](), err
	}
	return opt.Some(id), nil
}

// Sign encodes and signs st under id.
func (id Identity) Sign(st ids.Stamp) (string, error) {
	if !id.valid {
		return "", errors.New("sign stamp: stamp identity is invalid")
	}
	return Encode(id.history, id.key, st)
}

// Verify checks p's validity, database history, and HMAC-SHA256 signature in
// that order against id, returning ErrInvalidStamp, ErrHistoryMismatch, or
// ErrSignatureMismatch on failure.
func (id Identity) Verify(p Parsed) (ids.Stamp, error) {
	if !id.valid {
		return 0, errors.New("verify stamp: stamp identity is invalid")
	}
	if !p.Valid() {
		return 0, ErrInvalidStamp
	}
	if p.DatabaseHistory() != id.history {
		return 0, ErrHistoryMismatch
	}
	return p.Verify(id.key)
}

// String redacts the identity.
func (Identity) String() string { return "[REDACTED]" }

// GoString redacts the identity.
func (Identity) GoString() string { return "[REDACTED]" }

// Format redacts the identity for all fmt verbs.
func (Identity) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "[REDACTED]") }

// Parsed holds a lexically valid stamp whose signature has not been verified.
// Call Verify with the active SigningKey to obtain the ids.Stamp value.
type Parsed struct {
	history ids.DatabaseHistory
	stamp   ids.Stamp
	ordered [8]byte
	sig     [sha256.Size]byte
	valid   bool
}

// Valid reports whether p was produced by Parse rather than a zero value.
func (p Parsed) Valid() bool { return p.valid }

// DatabaseHistory returns the database history embedded in p, or the zero
// ids.DatabaseHistory when p is invalid.
func (p Parsed) DatabaseHistory() ids.DatabaseHistory {
	if !p.valid {
		return ids.DatabaseHistory{}
	}
	return p.history
}

// Verify checks p's HMAC-SHA256 signature in constant time under key and
// returns the authenticated ids.Stamp.
func (p Parsed) Verify(key SigningKey) (ids.Stamp, error) {
	if !p.valid {
		return 0, ErrInvalidStamp
	}
	secret, err := key.validBytes()
	if err != nil {
		return 0, err
	}
	if err := p.history.Validate(); err != nil {
		return 0, ErrInvalidStamp
	}
	var expected [sha256.Size]byte
	computeMAC(&expected, secret, p.history.Bytes(), p.ordered)
	if !hmac.Equal(expected[:], p.sig[:]) {
		return 0, ErrSignatureMismatch
	}
	return p.stamp, nil
}

// CheckAfterStampRange verifies that s and s+1 microsecond both fit within
// signed int64 nanoseconds.
func CheckAfterStampRange(s ids.Stamp) error {
	if s < MinStamp || s > MaxAfterStamp {
		return fmt.Errorf("stamp %d is outside after_stamp range [%d, %d]", s, MinStamp, MaxAfterStamp)
	}
	return nil
}

// Encode encodes history and s as a v1 ASCII stamp signed with key.
func Encode(history ids.DatabaseHistory, key SigningKey, s ids.Stamp) (string, error) {
	if err := history.Validate(); err != nil {
		return "", fmt.Errorf("encode stamp: %w", err)
	}
	secret, err := key.validBytes()
	if err != nil {
		return "", err
	}
	histBytes := history.Bytes()
	var ordered [8]byte
	binary.BigEndian.PutUint64(ordered[:], uint64(s)^signBit)
	var sig [sha256.Size]byte
	computeMAC(&sig, secret, histBytes, ordered)

	var out [EncodedLen]byte
	copy(out[:historyOff], stampVersion)
	encodeHexLower(out[historyOff:stampOff], histBytes[:])
	encodeHexLower(out[stampOff:macOff], ordered[:])
	encodeHexLower(out[macOff:EncodedLen], sig[:])
	return string(out[:]), nil
}

// Parse decodes and validates the v1 lexical format and embedded DatabaseHistory
// of raw without verifying its signature.
func Parse(raw string) (Parsed, error) {
	p, _, err := parse(raw)
	return p, err
}

func parse(raw string) (Parsed, uint64, error) {
	if len(raw) != EncodedLen {
		return Parsed{}, 1, errStampLen
	}
	var inspected uint64
	for i := range len(stampVersion) {
		inspected++
		if raw[i] != stampVersion[i] {
			return Parsed{}, inspected, errStampPrefix
		}
	}
	var histBytes [ids.DatabaseHistorySize]byte
	n, ok := decodeHexLower(histBytes[:], raw[historyOff:stampOff])
	inspected += n
	if !ok {
		return Parsed{}, inspected, errStampHex
	}
	var ordered [8]byte
	n, ok = decodeHexLower(ordered[:], raw[stampOff:macOff])
	inspected += n
	if !ok {
		return Parsed{}, inspected, errStampHex
	}
	var sig [sha256.Size]byte
	n, ok = decodeHexLower(sig[:], raw[macOff:EncodedLen])
	inspected += n
	if !ok {
		return Parsed{}, inspected, errStampHex
	}
	dh, err := ids.DatabaseHistoryFromBytes(histBytes[:])
	if err != nil {
		return Parsed{}, inspected, err
	}
	s := ids.Stamp(binary.BigEndian.Uint64(ordered[:]) ^ signBit)
	return Parsed{
		history: dh,
		stamp:   s,
		ordered: ordered,
		sig:     sig,
		valid:   true,
	}, inspected, nil
}

func computeMAC(dst *[sha256.Size]byte, secret [SigningKeySize]byte, histBytes [ids.DatabaseHistorySize]byte, ordered [8]byte) {
	var msg [macInputLen]byte
	copy(msg[:len(domainTag)], domainTag)
	copy(msg[len(domainTag):len(domainTag)+ids.DatabaseHistorySize], histBytes[:])
	copy(msg[len(domainTag)+ids.DatabaseHistorySize:], ordered[:])
	mac := hmac.New(sha256.New, secret[:])
	_, _ = mac.Write(msg[:])
	mac.Sum(dst[:0])
}

func encodeHexLower(dst, src []byte) {
	for i, b := range src {
		dst[i*2] = hexDigits[b>>4]
		dst[i*2+1] = hexDigits[b&0x0f]
	}
}

func decodeHexLower(dst []byte, src string) (uint64, bool) {
	var inspected uint64
	for i := range len(dst) {
		inspected++
		hi, ok := hexNibbleLower(src[i*2])
		if !ok {
			return inspected, false
		}
		inspected++
		lo, ok := hexNibbleLower(src[i*2+1])
		if !ok {
			return inspected, false
		}
		dst[i] = (hi << 4) | lo
	}
	return inspected, true
}

func hexNibbleLower(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	default:
		return 0, false
	}
}
