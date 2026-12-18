package adjudicator

import (
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
)

// tenantID returns the tenant ID of t, or "" for NoTenant.
func tenantID(t keyspace.Tenant) string {
	id, _ := t.ID()
	return id
}

// tenantOfParts returns the tenant of the tenant ID id of the tenant type
// typeID, or NoTenant when has is false.
func tenantOfParts(has bool, typeID ids.TenantTypeID, id string) keyspace.Tenant {
	if !has {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(typeID, id)
}

// delayWhen returns the delay d of a settlement when has is true, and no
// delay otherwise.
func delayWhen(has bool, d time.Duration) opt.Val[ids.DurationMicros] {
	if !has {
		return opt.None[ids.DurationMicros]()
	}
	return opt.Some(ids.DurationMicrosOf(d))
}

// reasonWhen returns the reason of a settlement, or no reason for "".
func reasonWhen(reason string) opt.Val[string] {
	if reason == "" {
		return opt.None[string]()
	}
	return opt.Some(reason)
}

// tenantFreeKey returns the ordering key that k holds, or "" when it holds
// none.
func tenantFreeKey(k opt.Val[string]) string {
	key, _ := k.Get()
	return key
}
