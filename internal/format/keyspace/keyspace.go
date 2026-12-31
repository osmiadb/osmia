// Package keyspace builds and reads the keys of the KV Store that the domains
// share, and names the types that every codec of a key takes: Tenant, Scope,
// and Span.
//
// The list of the kinds of keys gives the parts of each kind and their
// encodings. The functions that build and read the keys are generated from
// that list: for each kind, one function builds a key from its parts, one
// reads the parts of a key, and others give the ranges of the keys. So the
// bytes of a key, and the range of an object or of a tenant, are decided in
// one place.
//
// The codecs are split by domain, one package for each. This package holds
// the kinds of the catalog, the cluster, the jobs, the idempotency keys, the
// statistics of the statements, the tenant fences, and the operational
// controls, and Group and GroupID, which read the first part of a key of any
// kind. The packages under it hold the kinds of one domain each: tablekey
// the rows, the index entries, and the columnar layer of the tables;
// streamkey the events and the schedules of the Streams; consumerkey the
// state of the Consumers; and outboxkey the events of EMIT ASYNC INTO. A
// package that reads or writes the keys of some domains imports the codecs of
// those domains alone, and the rules of the imports name each of them.
//
// The encodings of the parts of a key, of a tenant part, and of the ranges
// are in the package internal/keyenc. Go lets only this package and the
// packages under it import that package, so no other code builds the bytes of
// a key from raw parts, or a key of a tenant from anything but a Tenant.
// Tenant, Scope, and Span are defined there with the encodings that read
// their fields, and this package gives them their names.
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
// function returns the bytes at the start of the key. Another function of the
// package of the kind appends the rest, so no code outside these packages
// builds a key from its parts.
package keyspace

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/internal/keyenc"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

// BucketCount is the number of virtual buckets (0..1023) used for tenant
// placement and bucket-prefixed KV keys.
const BucketCount = keyenc.BucketCount

// MaxTenantTypeID is the bound of tenant type IDs: a tenant type ID is from
// 1 up to MaxTenantTypeID, which is not a tenant type ID.
const MaxTenantTypeID = keyenc.MaxTenantTypeID

// BucketOf returns the deterministic virtual bucket (0..1023) of the tenant
// ID id of the tenant type typeID.
func BucketOf(typeID ids.TenantTypeID, id string) uint16 { return keyenc.BucketOf(typeID, id) }

// Span is the range of the keys from Start up to End. Start is in the range,
// and End is not.
type Span = keyenc.Span

// Tenant says which tenant a key is for: one tenant, or no tenant. The zero
// value is NoTenant. A Tenant holds the virtual bucket of its type and ID,
// so that each key of the tenant does not hash the ID again.
type Tenant = keyenc.Tenant

// ForTenant returns the Tenant of the tenant ID id of the tenant type
// typeID. A key of a Tenant whose type ID is not from 1 up to
// MaxTenantTypeID fails to encode.
func ForTenant(typeID ids.TenantTypeID, id string) Tenant { return keyenc.ForTenant(typeID, id) }

// NoTenant returns the Tenant of a key with no tenant: a key of a table
// without a tenant column, or a key of data that belongs to no tenant.
func NoTenant() Tenant { return keyenc.NoTenant() }

// Scope says which keys a range holds: the keys of one Tenant, the keys of
// one tenant type in a half-open bucket range [start, end), or the keys of
// every tenant.
type Scope = keyenc.Scope

// AllTenants returns the scope of the keys of every tenant, and of the keys
// with no tenant.
func AllTenants() Scope { return keyenc.AllTenants() }

// BucketsForType returns the scope of the keys of the tenants of the tenant
// type typeID whose virtual bucket is in the half-open range [start, end),
// where 0 <= start < end <= BucketCount. For a kind whose tenant part is
// optional, the table of the keys has one tenant type, and the range is the
// keys of the bucket range; typeID must be that type.
func BucketsForType(typeID ids.TenantTypeID, start, end uint16) Scope {
	return keyenc.BucketsForType(typeID, start, end)
}

// DescriptorSpan returns the span of the descriptor keys of every object.
func DescriptorSpan() Span { return keyenc.PrefixSpan(keys.Descriptor.Tag()) }

type tagSpan struct{ tag, end []byte }

// objectCatalogTagSpans caches the tag and end slices for watched
// object-catalog kinds so predicates allocate nothing and do not assume
// adjacent tags.
var objectCatalogTagSpans = [2]tagSpan{
	{tag: keys.Descriptor.Tag(), end: keys.Descriptor.End()},
	{tag: keys.Name.Tag(), end: keys.Name.End()},
}

// IsObjectCatalogKey reports whether key belongs to a watched object-catalog
// kind (descriptor or name).
func IsObjectCatalogKey(key []byte) bool {
	for _, sp := range objectCatalogTagSpans {
		if bytes.HasPrefix(key, sp.tag) {
			return true
		}
	}
	return false
}

// OverlapsObjectCatalog reports whether the half-open range [lower, upper)
// overlaps any watched object-catalog kind (descriptor or name). A nil upper
// bound is unbounded. Empty and inverted ranges return false.
func OverlapsObjectCatalog(lower, upper []byte) bool {
	if upper != nil && bytes.Compare(lower, upper) >= 0 {
		return false
	}
	for _, sp := range objectCatalogTagSpans {
		if bytes.Compare(lower, sp.end) < 0 && (upper == nil || bytes.Compare(sp.tag, upper) < 0) {
			return true
		}
	}
	return false
}
