package sysview

import (
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// readAutoIncrements reads system.auto_increments: the counter of each
// AUTO_INCREMENT column that gave a number, from the keys of the kind
// auto_increment at the snapshot of the statement, so a counter shows the
// commits of the snapshot alone. The mode of the Query decides the
// counters: the mode 1 reads the counters of the tenant of the Query in the
// TENANT KEY tables of its tenant type, the mode 2 the counters of the
// tables without a tenant column, on the Global Shard, and the mode 3 both,
// with the counters of every tenant, also of a fenced one. It gives the
// counters by table, and then by column, in the order of their keys.
func readAutoIncrements(c *Context, yield func(row systemviews.AutoIncrementsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		var scope keyspace.Scope
		typeName := types.Null()
		switch {
		case !t.HasTenant():
			if c.Mode == catalog.ModeTenant {
				return nil
			}
			scope = keyspace.NoTenant().Scope()
		case c.all():
			scope = keyspace.AllTenants()
		case c.Mode == catalog.ModeTenant && t.TenantTypeID() == c.Tenant.TypeID():
			id, _ := c.Tenant.Get()
			scope = keyspace.ForTenant(ids.TenantTypeID(c.Tenant.TypeID()), id).Scope()
		default:
			return nil
		}
		if t.HasTenant() {
			_, tn, err := tenantKey(t)
			if err != nil {
				return err
			}
			typeName = types.StringValue(tn)
		}
		for _, col := range t.Columns {
			if !col.AutoIncrement {
				continue
			}
			span, err := tablekey.AutoIncrementSpan(t.ID, col.ID, scope)
			if err != nil {
				return err
			}
			err = c.names()(span.Start, span.End, func(key, value []byte) error {
				n, err := access.DecodeCounter(value)
				if err != nil || n == 0 {
					return err
				}
				tenantID := types.Null()
				if t.HasTenant() {
					_, _, kt, err := tablekey.DecodeAutoIncrementKey(key, ids.TenantTypeID(t.TenantTypeID()))
					if err != nil {
						return err
					}
					id, _ := kt.ID()
					tenantID = types.StringValue(id)
				}
				return yield(systemviews.AutoIncrementsRow[types.Value]{
					SchemaName: types.StringValue(schema),
					TableName:  types.StringValue(name),
					ColumnName: types.StringValue(col.Name),
					TenantType: typeName,
					Tenant:     tenantID,
					LastValue:  types.Uint64Value(n),
				})
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}
