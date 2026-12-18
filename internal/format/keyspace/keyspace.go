// Package keyspace builds and reads the keys of the KV Store.
//
// The list of the kinds of keys gives the parts of each kind and their
// encodings. The functions of this package are generated from that list: for
// each kind, one function builds a key from its parts, one reads the parts of
// a key, and others give the ranges of the keys. So the bytes of a key, and
// the range of an object or of a tenant, are decided in one place.
//
// A kind whose keys can have a tenant takes a Tenant or a Scope. A caller
// cannot leave it out, so a key or a range of a table with a tenant column
// always says which tenant it is for. A tenant is the pair of a tenant type
// ID and a tenant ID: two tenants with the same tenant ID and different
// types are different tenants.
//
// The virtual bucket of a tenant (0..1023) comes from SHA-256 of the 8-byte
// big-endian tenant type ID followed by the tenant ID, so the tenants of one
// type spread over all the buckets, and the same tenant ID of two types can
// fall in two buckets.
//
// A kind whose tenant part is optional (table_tenant) belongs to one table,
// and the table has one tenant type, so its keys do not repeat the type: the
// tenant part is [2B bucket_id][tenant_id][0x00], and it is empty when the
// table has no tenant column. A kind whose keys always have a tenant part
// (tenant) holds the keys of many tenant types in one range, so its tenant
// part is [8B tenant_type_id][2B bucket_id][tenant_id][0x00]. A tenant type
// ID is from 1 up to, and not including, 0xfffe_0000_0000_0000, and the part
// of a key with no tenant is [0xff, 0xfe]. So the keys with no tenant sort
// after the keys of every tenant, and the keys of one tenant type in a
// bucket range are one range.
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

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// BucketCount is the number of virtual buckets (0..1023) used for tenant
// placement and bucket-prefixed KV keys.
const BucketCount = 1024

// bucketMask selects the low 10 bits of the SHA-256 prefix for BucketCount.
const bucketMask = BucketCount - 1

// MaxTenantTypeID is the bound of tenant type IDs: a tenant type ID is from
// 1 up to MaxTenantTypeID, which is not a tenant type ID. The first two bytes
// of a tenant type ID are then below the bytes of noBucket.
const MaxTenantTypeID ids.TenantTypeID = 0xfffe_0000_0000_0000

// noBucket marks a tenant-encoded key that belongs to no tenant. It sits
// strictly above the first two bytes of every tenant type ID, and below
// 0xffff so PrefixEnd always succeeds.
var noBucket = [2]byte{0xff, 0xfe}

// bucketInputBytes is the size of the stack buffer of BucketOf: the type ID
// and a tenant ID of up to 1016 bytes hash with no allocation.
const bucketInputBytes = 1024

// BucketOf returns the deterministic virtual bucket (0..1023) of the tenant
// ID id of the tenant type typeID.
func BucketOf(typeID ids.TenantTypeID, id string) uint16 {
	var sum [sha256.Size]byte
	if 8+len(id) <= bucketInputBytes {
		var buf [bucketInputBytes]byte
		binary.BigEndian.PutUint64(buf[:8], uint64(typeID))
		n := copy(buf[8:], id)
		sum = sha256.Sum256(buf[:8+n])
	} else {
		h := sha256.New()
		var head [8]byte
		binary.BigEndian.PutUint64(head[:], uint64(typeID))
		h.Write(head[:])
		h.Write([]byte(id))
		h.Sum(sum[:0])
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
// value is NoTenant. A Tenant holds the virtual bucket of its type and ID,
// so that each key of the tenant does not hash the ID again.
type Tenant struct {
	typeID ids.TenantTypeID
	id     string
	set    bool
	bucket uint16
}

// ForTenant returns the Tenant of the tenant ID id of the tenant type
// typeID. A key of a Tenant whose type ID is not from 1 up to
// MaxTenantTypeID fails to encode.
func ForTenant(typeID ids.TenantTypeID, id string) Tenant {
	return Tenant{typeID: typeID, id: id, set: true, bucket: BucketOf(typeID, id)}
}

// NoTenant returns the Tenant of a key with no tenant: a key of a table
// without a tenant column, or a key of data that belongs to no tenant.
func NoTenant() Tenant { return Tenant{} }

// ID returns the tenant ID. ok is false for NoTenant.
func (t Tenant) ID() (id string, ok bool) { return t.id, t.set }

// TypeID returns the tenant type ID, or ids.NoTenantType for NoTenant.
func (t Tenant) TypeID() ids.TenantTypeID { return t.typeID }

// Bucket returns the virtual bucket of the tenant, or 0 for NoTenant.
func (t Tenant) Bucket() uint16 { return t.bucket }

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

// Scope says which keys a range holds: the keys of one Tenant, the keys of
// one tenant type in a half-open bucket range [start, end), or the keys of
// every tenant.
type Scope struct {
	kind       scopeKind
	tenant     Tenant
	typeID     ids.TenantTypeID
	start, end uint16
}

// AllTenants returns the scope of the keys of every tenant, and of the keys
// with no tenant.
func AllTenants() Scope { return Scope{kind: scopeAll} }

// BucketsForType returns the scope of the keys of the tenants of the tenant
// type typeID whose virtual bucket is in the half-open range [start, end),
// where 0 <= start < end <= BucketCount. For a kind whose tenant part is
// optional, the table of the keys has one tenant type, and the range is the
// keys of the bucket range; typeID must be that type.
func BucketsForType(typeID ids.TenantTypeID, start, end uint16) Scope {
	return Scope{kind: scopeBuckets, typeID: typeID, start: start, end: end}
}

// checkTypeID fails when typeID is not a tenant type ID.
func checkTypeID(typeID ids.TenantTypeID) error {
	if typeID == ids.NoTenantType || typeID >= MaxTenantTypeID {
		return fmt.Errorf("the tenant type ID %d is outside 1..%d", typeID, MaxTenantTypeID-1)
	}
	return nil
}

// appendTenant appends the encoding of tenant for a kind whose key always has
// a tenant part: noBucket for NoTenant, and
// [8B tenant_type_id][2B bucket_id][tenant_id][0x00] for a set tenant.
func appendTenant(dst []byte, tenant Tenant) ([]byte, error) {
	if !tenant.HasTenant() {
		return append(dst, noBucket[0], noBucket[1]), nil
	}
	if err := checkTypeID(tenant.typeID); err != nil {
		return nil, err
	}
	return appendBucketedTenant(binary.BigEndian.AppendUint64(dst, uint64(tenant.typeID)), tenant)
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
	if !tenant.HasTenant() {
		return dst, nil
	}
	if err := checkTypeID(tenant.typeID); err != nil {
		return nil, err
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
	if len(src) >= 2 && src[0] == noBucket[0] && src[1] == noBucket[1] {
		return NoTenant(), src[2:], nil
	}
	if len(src) < 8 {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the key has %d bytes before the tenant type ID, want 8", len(src))
	}
	typeID := ids.TenantTypeID(binary.BigEndian.Uint64(src[:8]))
	if err := checkTypeID(typeID); err != nil {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: %w", err)
	}
	return decodeBucketedTenant(src[8:], typeID)
}

// decodeBucketedTenant decodes [2B bucket_id][tenant_id][0x00] at the start of
// src, for a tenant of the tenant type typeID.
func decodeBucketedTenant(src []byte, typeID ids.TenantTypeID) (tenant Tenant, rest []byte, err error) {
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
	if want := BucketOf(typeID, id); bucket != want {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: the bucket ID %d does not match the tenant bucket %d", bucket, want)
	}
	return Tenant{typeID: typeID, id: id, set: true, bucket: bucket}, rest, nil
}

// decodeTableTenant decodes the tenant part that appendTableTenant wrote at
// the start of src, for a table of the tenant type typeID, or of no tenant
// type when typeID is ids.NoTenantType.
func decodeTableTenant(src []byte, typeID ids.TenantTypeID) (tenant Tenant, rest []byte, err error) {
	if typeID == ids.NoTenantType {
		return NoTenant(), src, nil
	}
	if err := checkTypeID(typeID); err != nil {
		return Tenant{}, nil, fmt.Errorf("decode a tenant ID: %w", err)
	}
	return decodeBucketedTenant(src, typeID)
}

// bucketSpan returns the span of keys that begin with prefix followed by a
// 2-byte big-endian bucket ID in the half-open range [start, end). typeID is
// the tenant type of the keys, which the keys do not hold; it must be a tenant
// type ID.
func bucketSpan(prefix []byte, typeID ids.TenantTypeID, start, end uint16) (Span, error) {
	if err := checkTypeID(typeID); err != nil {
		return Span{}, fmt.Errorf("encode a bucket span: %w", err)
	}
	return rangeSpan(prefix, start, end)
}

// typeBucketSpan returns the span of keys that begin with prefix, the
// 8-byte big-endian tenant type ID typeID, and a 2-byte big-endian bucket ID
// in the half-open range [start, end).
func typeBucketSpan(prefix []byte, typeID ids.TenantTypeID, start, end uint16) (Span, error) {
	if err := checkTypeID(typeID); err != nil {
		return Span{}, fmt.Errorf("encode a bucket span: %w", err)
	}
	return rangeSpan(binary.BigEndian.AppendUint64(prefix[:len(prefix):len(prefix)], uint64(typeID)), start, end)
}

// rangeSpan returns the span of keys that begin with prefix followed by a
// 2-byte big-endian bucket ID in the half-open range [start, end).
func rangeSpan(prefix []byte, start, end uint16) (Span, error) {
	if start >= end || end > BucketCount {
		return Span{}, fmt.Errorf("encode a bucket span [%d, %d): must satisfy 0 <= start < end <= %d", start, end, BucketCount)
	}
	lo := binary.BigEndian.AppendUint16(prefix[:len(prefix):len(prefix)], start)
	hi := binary.BigEndian.AppendUint16(prefix[:len(prefix):len(prefix)], end)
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
