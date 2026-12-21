package access

import (
	"bytes"
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// A read of every tenant of a CROSS TENANT query reads the fences of the
// tenant type of its target at the snapshot of its transaction, which holds
// the snapshot of each Data Shard: the fence of a tenant is on the Data
// Shard of the tenant, as its rows and its events are, so the read sees the
// fence and the data of a tenant at one point. The read leaves the fenced
// tenants out: the keys of the rows of a fenced tenant, of its events, of
// its scheduled events, of its unsettled events, and of its DLQ.

// FencedTenant is a fenced tenant of a FencedSet, with the public ID of its
// fence.
type FencedTenant struct {
	Tenant  keyspace.Tenant
	FenceID [16]byte
}

// fencedTenantSize is the size that a fenced tenant counts in the working
// memory of a statement, besides the bytes of its tenant ID.
const fencedTenantSize = 64

// FencedSet holds the fenced tenants of one tenant type at the snapshot of
// a transaction, in the order of their keys. Its zero value holds no
// tenant.
type FencedSet struct {
	list []FencedTenant
	byID map[string]int
}

// ReadFencedTenants returns the tenants of the tenant type typeID that are
// fenced at the snapshot of tx: of the tenants tenants, or of every tenant
// of the type when tenants is nil. A read of the tenants of tenants reads the key of
// the fence of each, on the Data Shard of the tenant, and a read of every
// tenant the keys of the fences of the type, on each Data Shard. It reads
// the keys without adding them to the reads of tx, passes each key and
// value through acct, and holds each tenant of the set in acct.
func ReadFencedTenants(tx source.ScanSource, acct *account.Statement, typeID ids.TenantTypeID, tenants []string) (FencedSet, error) {
	var set FencedSet
	add := func(key, value []byte) error {
		if err := acct.Pass(len(key) + len(value)); err != nil {
			return err
		}
		kt, err := keyspace.DecodeTenantFenceKey(key)
		if err != nil {
			return err
		}
		id, ok := kt.ID()
		if !ok || kt.TypeID() != typeID {
			return fmt.Errorf("a key of the fences of the tenant type %d has the tenant of the type %d", typeID, kt.TypeID())
		}
		f, err := keyspace.DecodeTenantFence(value)
		if err != nil {
			return err
		}
		if err := acct.Hold(fencedTenantSize + len(id)); err != nil {
			return err
		}
		if set.byID == nil {
			set.byID = map[string]int{}
		}
		set.byID[id] = len(set.list)
		set.list = append(set.list, FencedTenant{Tenant: kt, FenceID: f.FenceID})
		return nil
	}
	if tenants == nil {
		span, err := keyspace.TenantFenceTypeSpan(typeID)
		if err != nil {
			return FencedSet{}, err
		}
		if err := tx.LookupRange(span.Start, span.End, add); err != nil {
			return FencedSet{}, err
		}
		return set, nil
	}
	keys := make([][]byte, 0, len(tenants))
	for _, id := range tenants {
		key, err := keyspace.TenantFenceKey(keyspace.ForTenant(typeID, id))
		if err != nil {
			// A tenant ID that a key cannot hold has no fence.
			continue
		}
		if err := acct.Pass(len(key)); err != nil {
			return FencedSet{}, err
		}
		keys = append(keys, key)
	}
	slices.SortFunc(keys, bytes.Compare)
	keys = slices.CompactFunc(keys, bytes.Equal)
	for _, key := range keys {
		value, found, err := tx.Lookup(key)
		if err != nil {
			return FencedSet{}, err
		}
		if !found {
			continue
		}
		if err := add(key, value); err != nil {
			return FencedSet{}, err
		}
	}
	return set, nil
}

// Len returns the number of the fenced tenants of s.
func (s FencedSet) Len() int { return len(s.list) }

// Tenants returns the fenced tenants of s, in the order of their keys. The
// caller does not change the slice.
func (s FencedSet) Tenants() []FencedTenant { return s.list }

// Fence returns the fence of the tenant id of the tenant type of s, and
// whether the tenant is fenced.
func (s FencedSet) Fence(id string) (FencedTenant, bool) {
	i, ok := s.byID[id]
	if !ok {
		return FencedTenant{}, false
	}
	return s.list[i], true
}

// Fenced reports whether the tenant kt is fenced. A tenant of another
// tenant type, and no tenant, are not.
func (s FencedSet) Fenced(kt keyspace.Tenant) bool {
	id, ok := kt.ID()
	if !ok || len(s.list) == 0 || kt.TypeID() != s.list[0].Tenant.TypeID() {
		return false
	}
	_, fenced := s.byID[id]
	return fenced
}

// outside calls fn with each part of the keys from lower up to upper that
// no span of a fenced tenant of s holds, in the order of the keys. span
// gives the keys of a tenant in the read. A read of every tenant reads the
// parts one after another, and so seeks past each fenced tenant once.
func (s FencedSet) outside(lower, upper []byte, span func(keyspace.Tenant) (keyspace.Span, error), fn func(lower, upper []byte) error) error {
	spans := make([]keyspace.Span, 0, len(s.list))
	for _, f := range s.list {
		sp, err := span(f.Tenant)
		if err != nil {
			return err
		}
		spans = append(spans, sp)
	}
	slices.SortFunc(spans, func(a, b keyspace.Span) int { return bytes.Compare(a.Start, b.Start) })
	from := lower
	for _, sp := range spans {
		if bytes.Compare(sp.End, from) <= 0 {
			continue
		}
		if bytes.Compare(sp.Start, upper) >= 0 {
			break
		}
		if bytes.Compare(from, sp.Start) < 0 {
			if err := fn(from, sp.Start); err != nil {
				return err
			}
		}
		from = sp.End
	}
	if bytes.Compare(from, upper) < 0 {
		return fn(from, upper)
	}
	return nil
}
