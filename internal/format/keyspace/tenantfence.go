package keyspace

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
)

// The key of the kind tenant_fence of a tenant holds its fence, a
// TenantFence, in a value of tenantFenceValueSize bytes. A tenant that is
// not fenced has no such key. The key is on the Data Shard of the tenant.
// The value has these fields, in this order, with each integer in big
// endian order:
//
//   - 1 byte: flags. No flag has a meaning, so the byte is 0.
//   - 16 bytes: the fence ID, the public UUID of the fence.
//   - 32 bytes: the SHA-256 digest of the fence token.
//   - 8 bytes: the time of the fence, in microseconds since the Unix
//     epoch.
//
// A decoder refuses any other value, so that each fence has one encoding.
const tenantFenceValueSize = 1 + 16 + 32 + 8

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
}

// EncodeTenantFence returns the value of the key of the kind tenant_fence.
func EncodeTenantFence(f TenantFence) []byte {
	v := make([]byte, 0, tenantFenceValueSize)
	v = append(v, 0)
	v = append(v, f.FenceID[:]...)
	v = append(v, f.TokenDigest[:]...)
	return binary.BigEndian.AppendUint64(v, uint64(f.FencedAtMicros))
}

// DecodeTenantFence reads a value that EncodeTenantFence made.
func DecodeTenantFence(value []byte) (TenantFence, error) {
	if len(value) != tenantFenceValueSize {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the value has %d bytes, want %d", len(value), tenantFenceValueSize)
	}
	if value[0] != 0 {
		return TenantFence{}, fmt.Errorf("decode the fence of a tenant: the flags %#02x have bits with no meaning", value[0])
	}
	var f TenantFence
	copy(f.FenceID[:], value[1:17])
	copy(f.TokenDigest[:], value[17:49])
	f.FencedAtMicros = ids.EpochMicros(binary.BigEndian.Uint64(value[49:]))
	return f, nil
}

// TenantFenceTypeSpan returns the range of the keys of the kind
// tenant_fence of the tenants of the tenant type typeID. It fails when
// typeID is not a tenant type ID.
func TenantFenceTypeSpan(typeID ids.TenantTypeID) (Span, error) {
	return TenantFenceSpan(BucketsForType(typeID, 0, BucketCount))
}
