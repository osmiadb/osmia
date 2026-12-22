package sysview

import (
	"fmt"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func nullableString(v opt.Val[string]) types.Value {
	s, ok := v.Get()
	if !ok {
		return types.Null()
	}
	return types.StringValue(s)
}

// readTenantFences reads system.tenant_fences: the fence of each fenced
// tenant, from the keys of the kind tenant_fence of every Tenant Shard, in
// the order of the keys. A fence keeps the digest of its token alone, so
// the view shows its public fence ID and recorded caller identity, and no
// token secret.
func readTenantFences(c *Context, yield func(row systemviews.TenantFencesRow[types.Value]) error) error {
	span, err := keyspace.TenantFenceSpan(keyspace.AllTenants())
	if err != nil {
		return err
	}
	return c.names()(span.Start, span.End, func(key, value []byte) error {
		t, err := keyspace.DecodeTenantFenceKey(key)
		if err != nil {
			return err
		}
		id, ok := t.ID()
		if !ok {
			return fmt.Errorf("a key of the kind tenant_fence has no tenant")
		}
		f, err := keyspace.DecodeTenantFence(value)
		if err != nil {
			return err
		}
		typeName, err := c.tenantTypeName(t.TypeID())
		if err != nil {
			return err
		}
		at, ok := timeval.TimestampFromMicros(int64(f.FencedAtMicros))
		if !ok {
			return fmt.Errorf("a fence of the tenant type %d has the time %d microseconds, outside the range of TIMESTAMP", t.TypeID(), f.FencedAtMicros)
		}
		return yield(systemviews.TenantFencesRow[types.Value]{
			TenantType:      types.StringValue(typeName),
			Tenant:          types.StringValue(id),
			FenceId:         types.UUIDValue(uuid.UUID(f.FenceID)),
			FencedAt:        types.TimestampValue(at),
			TokenName:       nullableString(f.Caller.TokenName()),
			TokenIssuerName: nullableString(f.Caller.IssuerName()),
			Subject:         nullableString(f.Caller.Subject()),
		})
	})
}
