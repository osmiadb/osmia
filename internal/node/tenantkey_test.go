package node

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

// delayOf returns the delay d of a settlement, or no delay when d is not
// more than 0.
func delayOf(d time.Duration) opt.Val[ids.DurationMicros] {
	if d <= 0 {
		return opt.None[ids.DurationMicros]()
	}
	return opt.Some(ids.DurationMicrosOf(d))
}
