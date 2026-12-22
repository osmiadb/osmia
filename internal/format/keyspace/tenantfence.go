package keyspace

import (
	"encoding/binary"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// The key of the kind tenant_fence of a tenant holds its fence, a
// TenantFence. A tenant that is not fenced has no such key. The key is on
// the Data Shard of the tenant. The value starts with tenantFenceBaseSize
// bytes, with each integer in big endian order:
//
//   - 1 byte: flags. Bit 0 (0x01) marks token_name, and bit 1 (0x02) marks
//     token_issuer_name. All other bits have no meaning.
//   - 16 bytes: the fence ID, the public UUID of the fence.
//   - 32 bytes: the SHA-256 digest of the fence token.
//   - 8 bytes: the time of the fence, in microseconds since the Unix
//     epoch.
//
// Each set flag bit appends a field in flag order (token_name, then
// token_issuer_name): a canonical unsigned varint byte length in
// 1..fenceCallerNameMaxBytes (always 1 byte) followed by that many valid
// UTF-8 bytes. When no flag bit is set, the value is exactly 57 bytes.
//
// A decoder refuses any other value, so that each fence has one encoding.
const (
	tenantFenceBaseSize     = 1 + 16 + 32 + 8
	fenceFlagTokenName      = 1 << 0
	fenceFlagIssuerName     = 1 << 1
	fenceKnownFlags         = fenceFlagTokenName | fenceFlagIssuerName
	fenceCallerNameMaxBytes = 63
)

// FenceCaller holds the optional authenticated caller identity recorded on a
// tenant fence. Its fields are unexported so values come only from
// NewFenceCaller or the zero value (all absent, encoding to the 57-byte
// record with flags 0).
type FenceCaller struct {
	tokenName  opt.Val[string]
	issuerName opt.Val[string]
	subject    opt.Val[string]
}

// NewFenceCaller validates and returns a FenceCaller. It rejects empty
// strings, invalid UTF-8, names longer than 63 bytes, and any present subject
// because JWT subject recording is not implemented.
func NewFenceCaller(tokenName, issuerName, subject opt.Val[string]) (FenceCaller, error) {
	if s, ok := tokenName.Get(); ok {
		if err := validateFenceCallerName("token name", s); err != nil {
			return FenceCaller{}, err
		}
	}
	if s, ok := issuerName.Get(); ok {
		if err := validateFenceCallerName("token issuer name", s); err != nil {
			return FenceCaller{}, err
		}
	}
	if subject.IsSome() {
		return FenceCaller{}, errors.New("fence caller subject is not supported because JWT subject recording is not implemented")
	}
	return FenceCaller{
		tokenName:  tokenName,
		issuerName: issuerName,
	}, nil
}

// TokenName returns the static token name recorded on the fence, if any.
func (c FenceCaller) TokenName() opt.Val[string] { return c.tokenName }

// IssuerName returns the token issuer name recorded on the fence, if any.
func (c FenceCaller) IssuerName() opt.Val[string] { return c.issuerName }

// Subject returns the JWT subject recorded on the fence, if any.
func (c FenceCaller) Subject() opt.Val[string] { return c.subject }

func validateFenceCallerName(field, s string) error {
	if s == "" {
		return fmt.Errorf("fence caller %s is empty", field)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("fence caller %s is not valid UTF-8", field)
	}
	if len(s) > fenceCallerNameMaxBytes {
		return fmt.Errorf("fence caller %s has %d bytes, more than the limit of %d bytes", field, len(s), fenceCallerNameMaxBytes)
	}
	return nil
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
		extra += 1 + len(tokenName)
	}
	issuerName, hasIssuer := f.Caller.issuerName.Get()
	if hasIssuer {
		flags |= fenceFlagIssuerName
		extra += 1 + len(issuerName)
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
	var f TenantFence
	copy(f.FenceID[:], value[1:17])
	copy(f.TokenDigest[:], value[17:49])
	f.FencedAtMicros = ids.EpochMicros(binary.BigEndian.Uint64(value[49:tenantFenceBaseSize]))
	rest := value[tenantFenceBaseSize:]
	var tokenName, issuerName opt.Val[string]
	var err error
	if flags&fenceFlagTokenName != 0 {
		var s string
		if s, rest, err = decodeFenceCallerName(rest, "token name"); err != nil {
			return TenantFence{}, err
		}
		tokenName = opt.Some(s)
	}
	if flags&fenceFlagIssuerName != 0 {
		var s string
		if s, rest, err = decodeFenceCallerName(rest, "token issuer name"); err != nil {
			return TenantFence{}, err
		}
		issuerName = opt.Some(s)
	}
	if len(rest) != 0 {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the value has %d trailing bytes", len(rest))
	}
	if f.Caller, err = NewFenceCaller(tokenName, issuerName, opt.None[string]()); err != nil {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: %w", err)
	}
	return f, nil
}

func decodeFenceCallerName(rest []byte, field string) (string, []byte, error) {
	n, read := binary.Uvarint(rest)
	if read <= 0 {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s length varint is invalid or truncated (%d)", field, read)
	}
	if read != 1 || n == 0 || n > fenceCallerNameMaxBytes {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s length %d in %d bytes is non-canonical or outside 1..%d", field, n, read, fenceCallerNameMaxBytes)
	}
	rest = rest[read:]
	length := int(n)
	if len(rest) < length {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s has %d bytes, want %d", field, len(rest), length)
	}
	raw := rest[:length]
	if !utf8.Valid(raw) {
		return "", nil, fmt.Errorf("decode the fence of a tenant: the %s is not valid UTF-8", field)
	}
	return string(raw), rest[length:], nil
}

// TenantFenceTypeSpan returns the range of the keys of the kind
// tenant_fence of the tenants of the tenant type typeID. It fails when
// typeID is not a tenant type ID.
func TenantFenceTypeSpan(typeID ids.TenantTypeID) (Span, error) {
	return TenantFenceSpan(BucketsForType(typeID, 0, BucketCount))
}
