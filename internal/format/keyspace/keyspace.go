// Package keyspace builds and reads the keys of the KV Store.
//
// The list of the kinds of keys gives the parts of each kind and their
// encodings. The functions of this package are generated from that list: for
// each kind, one function builds a key from its parts, one reads the parts of
// a key, and others give the ranges of the keys. So the bytes of a key, and
// the range of an object or of a tenant, are decided in one place.
//
// A kind whose keys can have a tenant ID takes a Tenant or a Scope. A caller
// cannot leave it out, so a key or a range of a table with a tenant column
// always says which tenant it is for.
//
// Each tenant-bearing key prepends a 2-byte big-endian virtual bucket ID
// (0..1023), derived from SHA-256 of the tenant ID, immediately before the
// tenant ID bytes and trailing 0x00 terminator. Kinds whose tenant part is
// optional (table_tenant) omit the bucket and tenant bytes when the table has
// no tenant column. Kinds that always carry a tenant part (tenant) write the
// 2-byte no-bucket marker [0xff, 0xfe] when no tenant is set, which sorts
// strictly above all valid buckets [0x0000..0x03ff] and keeps PrefixEnd valid.
// Buckets constructs a half-open [start, end) bucket span for shard-level range
// scans and deletions, while AllTenants covers all buckets and no-tenant keys.
//
// The list does not describe every part. The values of a primary key, for
// example, depend on the columns of the table. For such a kind, the generated
// function returns the bytes at the start of the key. Another function of
// this package appends the rest from a list of Values, so no code outside
// this package builds a key from its parts.
package keyspace

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// BucketCount is the number of virtual buckets (0..1023) used for tenant
// placement and bucket-prefixed KV keys.
const BucketCount = 1024

// bucketMask selects the low 10 bits of the SHA-256 prefix for BucketCount.
const bucketMask = BucketCount - 1

// noBucket marks a tenant-encoded key that belongs to no tenant. It sits
// strictly above 0x0000..0x03ff and below 0xffff so PrefixEnd always succeeds.
var noBucket = [2]byte{0xff, 0xfe}

// BucketOf returns the deterministic virtual bucket (0..1023) of tenantID.
func BucketOf(tenantID string) uint16 {
	var sum [sha256.Size]byte
	if len(tenantID) <= 1024 {
		var buf [1024]byte
		n := copy(buf[:], tenantID)
		sum = sha256.Sum256(buf[:n])
	} else {
		sum = sha256.Sum256([]byte(tenantID))
	}
	return binary.BigEndian.Uint16(sum[:2]) & bucketMask
}

// Span is the range of the keys from Start up to End. Start is in the range,
// and End is not.
type Span struct {
	Start, End []byte
}

// Contains reports whether key is in s.
func (s Span) Contains(key []byte) bool {
	return string(key) >= string(s.Start) && string(key) < string(s.End)
}

// DescriptorSpan returns the span of the descriptor keys of every object.
func DescriptorSpan() Span { return prefixSpan(keys.Descriptor.Tag()) }

// prefixSpan returns the span of the keys that begin with prefix. prefix
// begins with a tag, and no tag is all ff, so the span has an end.
func prefixSpan(prefix []byte) Span {
	return Span{Start: prefix, End: keyenc.PrefixEnd(prefix)}
}

// Tenant says which tenant a key is for: one tenant, or no tenant. The zero
// value is NoTenant. A Tenant holds the virtual bucket of its ID, so that
// each key of the tenant does not hash the ID again.
type Tenant struct {
	id     string
	set    bool
	bucket uint16
}

// ForTenant returns the Tenant of the tenant ID id.
func ForTenant(id string) Tenant { return Tenant{id: id, set: true, bucket: BucketOf(id)} }

// NoTenant returns the Tenant of a key with no tenant: a key of a table
// without a tenant column, or a key of data that belongs to no tenant.
func NoTenant() Tenant { return Tenant{} }

// ID returns the tenant ID. ok is false for NoTenant.
func (t Tenant) ID() (id string, ok bool) { return t.id, t.set }

// HasTenant reports whether t names a tenant.
func (t Tenant) HasTenant() bool { return t.set }

// Scope returns the scope of the keys of t alone.
func (t Tenant) Scope() Scope { return Scope{tenant: t} }

type scopeKind uint8

const (
	scopeTenant scopeKind = iota
	scopeAll
	scopeBuckets
)

// Scope says which keys a range holds: the keys of one Tenant, the keys of a
// half-open bucket range [start, end), or the keys of every tenant.
type Scope struct {
	kind       scopeKind
	tenant     Tenant
	start, end uint16
}

// AllTenants returns the scope of the keys of every tenant, and of the keys
// with no tenant.
func AllTenants() Scope { return Scope{kind: scopeAll} }

// Buckets returns the scope of the keys whose virtual bucket is in the
// half-open range [start, end), where 0 <= start < end <= BucketCount.
func Buckets(start, end uint16) Scope {
	return Scope{kind: scopeBuckets, start: start, end: end}
}

// appendTenant appends the encoding of tenant for a kind whose key always has
// a tenant part: noBucket for NoTenant, and [2B bucket_id][tenant_id][0x00]
// for a set tenant.
func appendTenant(dst []byte, tenant Tenant) ([]byte, error) {
	if !tenant.set {
		return append(dst, noBucket[0], noBucket[1]), nil
	}
	return appendBucketedTenant(dst, tenant)
}

// markKey returns prefix with mark after it, in a new slice.
func markKey(prefix []byte, mark byte) []byte {
	return append(prefix[:len(prefix):len(prefix)], mark)
}

// markSpan returns the range of the keys that have prefix and then a byte
// from first up to end, which is not in the range. With end = first+1, it is
// the range of the keys with first after prefix, for a first below 0xff.
func markSpan(prefix []byte, first, end byte) Span {
	buf := make([]byte, 0, 2*len(prefix)+2)
	start := append(append(buf, prefix...), first)
	stop := append(append(buf[len(start):len(start)], prefix...), end)
	return Span{Start: start, End: stop}
}

// appendTableTenant appends the encoding of tenant for a kind whose key has a
// tenant part only when the table has a tenant column: empty for NoTenant, and
// [2B bucket_id][tenant_id][0x00] for a set tenant.
func appendTableTenant(dst []byte, tenant Tenant) ([]byte, error) {
	if !tenant.set {
		return dst, nil
	}
	return appendBucketedTenant(dst, tenant)
}

// appendBucketedTenant appends [2B bucket_id][tenant_id][0x00] to dst for a
// set tenant.
func appendBucketedTenant(dst []byte, tenant Tenant) ([]byte, error) {
	dst = binary.BigEndian.AppendUint16(dst, tenant.bucket)
	return keyenc.AppendTenantID(dst, tenant.id)
}

// decodeTenant decodes a tenant part that appendTenant wrote at the start of
// src.
func decodeTenant(src []byte) (tenant Tenant, rest []byte, err error) {
	if len(src) < 2 {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the key has %d bytes before the bucket ID, want 2", len(src))
	}
	if src[0] == noBucket[0] && src[1] == noBucket[1] {
		return NoTenant(), src[2:], nil
	}
	return decodeBucketedTenant(src)
}

// decodeBucketedTenant decodes [2B bucket_id][tenant_id][0x00] at the start of
// src.
func decodeBucketedTenant(src []byte) (tenant Tenant, rest []byte, err error) {
	if len(src) < 2 {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the key has %d bytes before the bucket ID, want 2", len(src))
	}
	bucket := binary.BigEndian.Uint16(src[:2])
	if bucket >= BucketCount {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the bucket ID %d is outside 0..%d", bucket, BucketCount-1)
	}
	id, rest, err := keyenc.DecodeTenantID(src[2:])
	if err != nil {
		return Tenant{}, nil, err
	}
	if want := BucketOf(id); bucket != want {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the bucket ID %d does not match the tenant bucket %d", bucket, want)
	}
	return Tenant{id: id, set: true, bucket: bucket}, rest, nil
}

// bucketSpan returns the span of keys that begin with prefix followed by a
// 2-byte big-endian bucket ID in the half-open range [start, end).
func bucketSpan(prefix []byte, start, end uint16) (Span, error) {
	if start >= end || end > BucketCount {
		return Span{}, fmt.Errorf("encode a bucket span [%d, %d): must satisfy 0 <= start < end <= %d", start, end, BucketCount)
	}
	lo := make([]byte, len(prefix)+2)
	copy(lo, prefix)
	binary.BigEndian.PutUint16(lo[len(prefix):], start)
	hi := make([]byte, len(prefix)+2)
	copy(hi, prefix)
	binary.BigEndian.PutUint16(hi[len(prefix):], end)
	return Span{Start: lo, End: hi}, nil
}

// cutTag returns key without the tag of the kind k. It fails when key does
// not begin with that tag.
func cutTag(key []byte, k keys.Kind) ([]byte, error) {
	got, found := keys.KindOf(key)
	if !found || got != k {
		return nil, fmt.Errorf("decode a %s key: the key does not begin with the tag of the kind", k.Name())
	}
	return key[len(k.Tag()):], nil
}
