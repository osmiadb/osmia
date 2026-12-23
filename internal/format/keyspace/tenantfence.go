package keyspace

import (
	"encoding/binary"
	"fmt"
	"unicode/utf8"
	"unique"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// The key of the kind tenant_fence of a tenant holds its fence, a
// TenantFence. A tenant that is not fenced has no such key. The key is on
// the Data Shard of the tenant. The value starts with tenantFenceBaseSize
// bytes, with each integer in big endian order:
//
//   - 1 byte: flags. Bit 0 (0x01) marks token_name, bit 1 (0x02) marks
//     token_issuer_name, and bit 2 (0x04) marks subject. All other bits have
//     no meaning. Only 0x00 (no caller), 0x01 (token_name only), and 0x06
//     (token_issuer_name paired with subject) are valid.
//   - 16 bytes: the fence ID, the public UUID of the fence.
//   - 32 bytes: the SHA-256 digest of the fence token.
//   - 8 bytes: the time of the fence, in microseconds since the Unix
//     epoch.
//
// Each set flag bit appends a field in flag order (token_name,
// token_issuer_name, then subject): a canonical unsigned varint byte length
// followed by that many valid UTF-8 bytes. Names are in
// 1..fenceCallerNameMaxBytes (1-byte varint); subject is in
// 1..FenceCallerSubjectMaxBytes (1- or 2-byte canonical varint). When no
// flag bit is set, the value is exactly 57 bytes.
//
// A decoder refuses any other value, so that each fence has one encoding.
const (
	tenantFenceBaseSize     = 1 + 16 + 32 + 8
	fenceFlagTokenName      = 1 << 0
	fenceFlagIssuerName     = 1 << 1
	fenceFlagSubject        = 1 << 2
	fenceKnownFlags         = fenceFlagTokenName | fenceFlagIssuerName | fenceFlagSubject
	fenceCallerNameMaxBytes = 63

	// FenceCallerSubjectMaxBytes is the maximum UTF-8 byte length of a JWT
	// subject stored on a tenant fence record and validated across authz.
	FenceCallerSubjectMaxBytes = 1024
)

// FenceCaller holds the optional authenticated caller identity recorded on a
// tenant fence. Its fields are unexported so values come only from
// NewFenceCaller or the zero value (all absent, encoding to the 57-byte
// record with flags 0). The subject is stored in a unique.Handle[string] so fmt
// verbs cannot print its raw bytes even when nested inside another struct.
type FenceCaller struct {
	tokenName  opt.Val[string]
	issuerName opt.Val[string]
	subject    opt.Val[unique.Handle[string]]
}

// NewFenceCaller validates and returns a FenceCaller. Valid shapes are all
// fields absent (0x00), tokenName only (0x01, 1..63 UTF-8 bytes), or paired
// issuerName (1..63 UTF-8 bytes) and subject (1..FenceCallerSubjectMaxBytes
// UTF-8 bytes) (0x06). All other combinations are rejected.
func NewFenceCaller(tokenName, issuerName, subject opt.Val[string]) (FenceCaller, error) {
	tok, hasToken := tokenName.Get()
	iss, hasIssuer := issuerName.Get()
	sub, hasSubject := subject.Get()
	switch {
	case !hasToken && !hasIssuer && !hasSubject:
		return FenceCaller{}, nil
	case hasToken && !hasIssuer && !hasSubject:
		if err := validateFenceCallerField("token name", tok, fenceCallerNameMaxBytes); err != nil {
			return FenceCaller{}, err
		}
		return FenceCaller{tokenName: opt.Some(tok)}, nil
	case !hasToken && hasIssuer && hasSubject:
		if err := validateFenceCallerField("token issuer name", iss, fenceCallerNameMaxBytes); err != nil {
			return FenceCaller{}, err
		}
		if err := validateFenceCallerField("subject", sub, FenceCallerSubjectMaxBytes); err != nil {
			return FenceCaller{}, err
		}
		return FenceCaller{issuerName: opt.Some(iss), subject: opt.Some(unique.Make(sub))}, nil
	default:
		return FenceCaller{}, fmt.Errorf("fence caller shape (token=%t, issuer=%t, subject=%t) is invalid: want none, token only, or issuer and subject together", hasToken, hasIssuer, hasSubject)
	}
}

// TokenName returns the static token name recorded on the fence, if any.
func (c FenceCaller) TokenName() opt.Val[string] { return c.tokenName }

// IssuerName returns the token issuer name recorded on the fence, if any.
func (c FenceCaller) IssuerName() opt.Val[string] { return c.issuerName }

// Subject returns the JWT subject recorded on the fence, if any.
func (c FenceCaller) Subject() opt.Val[string] {
	sub, ok := c.subjectValue()
	if !ok {
		return opt.None[string]()
	}
	return opt.Some(sub)
}

func (c FenceCaller) subjectValue() (string, bool) {
	h, ok := c.subject.Get()
	if !ok || h == (unique.Handle[string]{}) {
		return "", false
	}
	return h.Value(), true
}

func validateFenceCallerField(field, s string, maxBytes int) error {
	if s == "" {
		return fmt.Errorf("fence caller %s is empty", field)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("fence caller %s is not valid UTF-8", field)
	}
	if len(s) > maxBytes {
		return fmt.Errorf("fence caller %s has %d bytes, more than the limit of %d bytes", field, len(s), maxBytes)
	}
	return nil
}

func uvarintLen(n int) int {
	if n < 128 {
		return 1
	}
	return 2
}

// TenantFence is the fence of one tenant.
type TenantFence struct {
	// FenceID is the public UUID of the fence.
	FenceID [16]byte
	// TokenDigest is the SHA-256 digest of the fence token. The DB keeps no
	// other form of the token.
	TokenDigest [32]byte
	// FencedAtMicros is the time at which the fence was set, in
	// microseconds since the Unix epoch.
	FencedAtMicros ids.EpochMicros
	// Caller is the validated caller identity recorded when the fence was
	// set or replaced. Its zero value represents no recorded caller.
	Caller FenceCaller
}

// EncodeTenantFence returns the value of the key of the kind tenant_fence.
func EncodeTenantFence(f TenantFence) []byte {
	var flags byte
	extra := 0
	tokenName, hasToken := f.Caller.tokenName.Get()
	if hasToken {
		flags |= fenceFlagTokenName
		extra += uvarintLen(len(tokenName)) + len(tokenName)
	}
	issuerName, hasIssuer := f.Caller.issuerName.Get()
	if hasIssuer {
		flags |= fenceFlagIssuerName
		extra += uvarintLen(len(issuerName)) + len(issuerName)
	}
	subject, hasSubject := f.Caller.subjectValue()
	if hasSubject {
		flags |= fenceFlagSubject
		extra += uvarintLen(len(subject)) + len(subject)
	}
	v := make([]byte, 0, tenantFenceBaseSize+extra)
	v = append(v, flags)
	v = append(v, f.FenceID[:]...)
	v = append(v, f.TokenDigest[:]...)
	v = binary.BigEndian.AppendUint64(v, uint64(f.FencedAtMicros))
	if hasToken {
		v = binary.AppendUvarint(v, uint64(len(tokenName)))
		v = append(v, tokenName...)
	}
	if hasIssuer {
		v = binary.AppendUvarint(v, uint64(len(issuerName)))
		v = append(v, issuerName...)
	}
	if hasSubject {
		v = binary.AppendUvarint(v, uint64(len(subject)))
		v = append(v, subject...)
	}
	return v
}

// DecodeTenantFence reads a value that EncodeTenantFence made.
func DecodeTenantFence(value []byte) (TenantFence, error) {
	if len(value) < tenantFenceBaseSize {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the value has %d bytes, want at least %d", len(value), tenantFenceBaseSize)
	}
	flags := value[0]
	if flags&^fenceKnownFlags != 0 {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the flags %#02x have bits with no meaning", flags)
	}
	switch flags {
	case 0, fenceFlagTokenName, fenceFlagIssuerName | fenceFlagSubject:
	default:
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the flags %#02x have an invalid caller combination", flags)
	}
	var f TenantFence
	copy(f.FenceID[:], value[1:17])
	copy(f.TokenDigest[:], value[17:49])
	f.FencedAtMicros = ids.EpochMicros(binary.BigEndian.Uint64(value[49:tenantFenceBaseSize]))
	rest := value[tenantFenceBaseSize:]
	var tokenName, issuerName, subject opt.Val[string]
	var err error
	if flags&fenceFlagTokenName != 0 {
		var s string
		if s, rest, err = decodeFenceCallerField(rest, "token name", fenceCallerNameMaxBytes); err != nil {
			return TenantFence{}, err
		}
		tokenName = opt.Some(s)
	}
	if flags&fenceFlagIssuerName != 0 {
		var s string
		if s, rest, err = decodeFenceCallerField(rest, "token issuer name", fenceCallerNameMaxBytes); err != nil {
			return TenantFence{}, err
		}
		issuerName = opt.Some(s)
	}
	if flags&fenceFlagSubject != 0 {
		var s string
		if s, rest, err = decodeFenceCallerField(rest, "subject", FenceCallerSubjectMaxBytes); err != nil {
			return TenantFence{}, err
		}
		subject = opt.Some(s)
	}
	if len(rest) != 0 {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the value has %d trailing bytes", len(rest))
	}
	if f.Caller, err = NewFenceCaller(tokenName, issuerName, subject); err != nil {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: %w", err)
	}
	return f, nil
}

func decodeFenceCallerField(rest []byte, field string, maxBytes int) (string, []byte, error) {
	n, read := binary.Uvarint(rest)
	if read <= 0 {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s length varint is invalid or truncated (%d)", field, read)
	}
	// Bound n before checking canonical width or converting to int.
	if n == 0 || n > uint64(maxBytes) {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s length %d is empty or exceeds %d", field, n, maxBytes)
	}
	if read != uvarintLen(int(n)) {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s length %d in %d bytes is non-canonical", field, n, read)
	}
	rest = rest[read:]
	length := int(n)
	if len(rest) < length {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s has %d bytes, want %d", field, len(rest), length)
	}
	return string(rest[:length]), rest[length:], nil
}

// TenantFenceTypeSpan returns the range of the keys of the kind
// tenant_fence of the tenants of the tenant type typeID. It fails when
// typeID is not a tenant type ID.
func TenantFenceTypeSpan(typeID ids.TenantTypeID) (Span, error) {
	return TenantFenceSpan(BucketsForType(typeID, 0, BucketCount))
}
