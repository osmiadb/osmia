package sysview

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The views of the definitions list the namespaces in the byte order of
// their names, the tables of a namespace in the byte order of their names,
// and the columns, the indexes, and the constraints of a table in the order
// of the table. The namespace system holds the views, which are no tables,
// so the views of the tables list none of them.

// The constraint types of system.constraints.
const (
	primaryKeyType = "PRIMARY_KEY"
	uniqueType     = "UNIQUE"
	checkType      = "CHECK"
)

// tableObject is the object_type of a table in the views of the
// definitions.
const tableObject = "TABLE"

// scopeName returns the scope of t as the views show it.
func scopeName(t *catalog.Table) string {
	switch t.Scope() {
	case catalog.ScopeTenant:
		return "TENANT"
	case catalog.ScopeShared:
		return "SHARED"
	case catalog.ScopeGlobal:
	}
	return "GLOBAL"
}

// eachNamespace calls fn with the name and the ID of each namespace of the
// catalog of c, in the byte order of the names.
func eachNamespace(c *Context, fn func(name string, id catalog.ObjectID) error) error {
	return c.names().Names(catalog.NoNamespace, func(name string, target catalog.NameTarget) error {
		if target.Kind != catalog.KindNamespace {
			return fmt.Errorf("the name %q of a namespace names a %s", name, target.Kind)
		}
		return fn(name, target.ID)
	})
}

// eachTable calls fn with the name of the namespace, the name, and the
// definition of each table of the catalog of c, by namespace and then by
// name. The definition is shared, so fn does not change it.
func eachTable(c *Context, fn func(schema, name string, t *catalog.Table) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindTable {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("the table %d has a name and no descriptor", target.ID)
			}
			t, ok := d.(*catalog.Table)
			if !ok {
				return fmt.Errorf("the name of the table %d names a descriptor of a %s", target.ID, d.Object().Kind)
			}
			return fn(schema, name, t)
		})
	})
}

// readSchemas reads system.schemas: the namespaces of the catalog, and the
// namespace system in the order of its name among them.
func readSchemas(c *Context, yield func(row systemviews.SchemasRow[types.Value]) error) error {
	row := func(name string, builtIn bool) systemviews.SchemasRow[types.Value] {
		return systemviews.SchemasRow[types.Value]{SchemaName: types.StringValue(name), BuiltIn: types.BoolValue(builtIn)}
	}
	system := false
	err := eachNamespace(c, func(name string, _ catalog.ObjectID) error {
		if !system && name > catalog.SystemName {
			system = true
			if err := yield(row(catalog.SystemName, true)); err != nil {
				return err
			}
		}
		return yield(row(name, name == catalog.PublicName))
	})
	if err != nil || system {
		return err
	}
	return yield(row(catalog.SystemName, true))
}

// readTypes reads system.types: each nominal type, ordered by
// (schema_name, type_name).
func readTypes(c *Context, yield func(row systemviews.TypesRow[types.Value]) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		return c.names().Names(ns, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindType {
				return nil
			}
			d, found, err := c.Catalog.Descriptor(target.ID)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("the type %d has a name and no descriptor", target.ID)
			}
			nt, ok := d.(*catalog.NominalType)
			if !ok {
				return fmt.Errorf("the name of the type %d names a descriptor of a %s", target.ID, d.Object().Kind)
			}
			return yield(systemviews.TypesRow[types.Value]{
				SchemaName: types.StringValue(schema),
				TypeName:   types.StringValue(name),
				BaseType:   types.StringValue(nt.Base.String()),
				IsTenant:   types.BoolValue(nt.IsTenant),
			})
		})
	})
}

// readTables reads system.tables: each table, with its scope and its
// tenant key. It reads the catalog alone.
func readTables(c *Context, yield func(row systemviews.TablesRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		row := systemviews.TablesRow[types.Value]{
			SchemaName:      types.StringValue(schema),
			TableName:       types.StringValue(name),
			Scope:           types.StringValue(scopeName(t)),
			TenantType:      types.Null(),
			TenantKeyColumn: types.Null(),
		}
		if t.HasTenant() {
			col, typeName, err := tenantKey(t)
			if err != nil {
				return err
			}
			row.TenantType, row.TenantKeyColumn = types.StringValue(typeName), types.StringValue(col)
		}
		return yield(row)
	})
}

// tenantKey returns the name of the tenant column of t, which has one, and
// the name of its tenant type as <schema>.<type>.
func tenantKey(t *catalog.Table) (column, typeName string, err error) {
	i, found := t.ColumnIndex(t.TenantColumn)
	if !found {
		return "", "", fmt.Errorf("the table %d has the tenant column %d, which is not a column of the table", t.ID, t.TenantColumn)
	}
	col := t.Columns[i]
	return col.Name, col.Type.NominalTarget().FullName(), nil
}

// readTableStats reads system.table_stats: each table, with its size in
// every tenant, which access.TableSize measures from its keys on every
// shard that holds them.
func readTableStats(c *Context, yield func(row systemviews.TableStatsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		look := c.Look
		if c.SystemLookup != nil {
			look = func(lower, upper []byte, fn func(key, value []byte) error) error {
				return c.SystemLookup(t, lower, upper, fn)
			}
		}
		size, err := access.TableSize(look, c.Acct, t)
		if err != nil {
			return err
		}
		return yield(systemviews.TableStatsRow[types.Value]{
			SchemaName: types.StringValue(schema),
			TableName:  types.StringValue(name),
			Scope:      types.StringValue(scopeName(t)),
			RowCount:   types.Uint64Value(size.Rows),
			SizeBytes:  types.Uint64Value(size.Bytes),
		})
	})
}

// readTableTenants reads system.table_tenants: each tenant with rows in
// each table with a tenant column, with its size, which
// access.TenantSizes measures from its keys. In the mode 1, it reads the
// tables of the tenant type of the Query, and the rows of its tenant
// alone.
func readTableTenants(c *Context, yield func(row systemviews.TableTenantsRow[types.Value]) error) error {
	var only tenant.Key
	if !c.all() {
		only = c.Tenant
	}
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		if !t.HasTenant() || !c.all() && t.TenantTypeID() != only.TypeID() {
			return nil
		}
		_, typeName, err := tenantKey(t)
		if err != nil {
			return err
		}
		return access.TenantSizes(c.Look, c.Acct, t, only, func(id string, size access.Size) error {
			return yield(systemviews.TableTenantsRow[types.Value]{
				SchemaName: types.StringValue(schema),
				TableName:  types.StringValue(name),
				TenantType: types.StringValue(typeName),
				Tenant:     types.StringValue(id),
				RowCount:   types.Uint64Value(size.Rows),
				SizeBytes:  types.Uint64Value(size.Bytes),
			})
		})
	})
}

// readColumns reads system.columns: each column of each table, with its
// type as a statement writes it, and its expressions as their SQL text.
func readColumns(c *Context, yield func(row systemviews.ColumnsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		for i, col := range t.Columns {
			err := yield(systemviews.ColumnsRow[types.Value]{
				SchemaName:      types.StringValue(schema),
				ObjectType:      types.StringValue(tableObject),
				ObjectName:      types.StringValue(name),
				ColumnName:      types.StringValue(col.Name),
				OrdinalPosition: types.Uint64Value(uint64(i + 1)),
				DataType:        types.StringValue(col.Type.String()),
				IsNullable:      types.BoolValue(col.Type.Nullable()),
				DefaultExpr:     expression(col.Default),
				GeneratedExpr:   expression(col.Generated),
				AutoIncrement:   types.BoolValue(col.AutoIncrement),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// expression returns the SQL text of x, or NULL when x is nil.
func expression(x *catalog.Expression) types.Value {
	if x == nil {
		return types.Null()
	}
	return types.StringValue(x.SQL)
}

// readIndexes reads system.indexes: each single-column secondary index of each
// table, ordered by (schema_name, object_name, column_name).
func readIndexes(c *Context, yield func(row systemviews.IndexesRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		type entry struct {
			col string
			ix  catalog.Index
		}
		entries := make([]entry, 0, len(t.Indexes))
		for _, ix := range t.Indexes {
			col, err := columnName(t, ix.Column)
			if err != nil {
				return err
			}
			entries = append(entries, entry{col: col, ix: ix})
		}
		slices.SortFunc(entries, func(a, b entry) int { return cmp.Compare(a.col, b.col) })
		for _, e := range entries {
			err := yield(systemviews.IndexesRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				ObjectType:         types.StringValue(tableObject),
				ObjectName:         types.StringValue(name),
				ColumnName:         types.StringValue(e.col),
				MultiValued:        types.BoolValue(e.ix.MultiValued(t)),
				KeyEncodingVersion: types.Uint64Value(uint64(e.ix.KeyVersion)),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// readLinks reads system.links: each declared link of each table, ordered
// by (schema_name, object_name, link_name).
func readLinks(c *Context, yield func(row systemviews.LinksRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		if len(t.Links) == 0 {
			return nil
		}
		links := slices.Clone(t.Links)
		slices.SortFunc(links, func(a, b catalog.Link) int { return cmp.Compare(a.Name, b.Name) })
		for _, l := range links {
			cols := make([]types.Value, len(l.Columns))
			for i, cid := range l.Columns {
				col, err := columnName(t, cid)
				if err != nil {
					return err
				}
				cols[i] = types.StringValue(col)
			}
			err := yield(systemviews.LinksRow[types.Value]{
				SchemaName:   types.StringValue(schema),
				ObjectType:   types.StringValue(tableObject),
				ObjectName:   types.StringValue(name),
				LinkName:     types.StringValue(l.Name),
				ColumnNames:  types.ArrayValue(cols),
				TargetSchema: types.StringValue(l.TargetSchema),
				TargetName:   types.StringValue(l.TargetName),
				IsEnforced:   types.BoolValue(l.Enforced),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// readConstraints reads system.constraints: the primary key, the unique
// constraints, and the CHECK constraints of each table, in that order. A
// key has the names of its columns in its order, and a CHECK constraint
// the SQL text of its condition.
func readConstraints(c *Context, yield func(row systemviews.ConstraintsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		row := func(constraint, kind string, columns []types.Value, check, version types.Value) error {
			return yield(systemviews.ConstraintsRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				ObjectType:         types.StringValue(tableObject),
				ObjectName:         types.StringValue(name),
				ConstraintName:     types.StringValue(constraint),
				ConstraintType:     types.StringValue(kind),
				ColumnNames:        types.ArrayValue(columns),
				CheckExpr:          check,
				KeyEncodingVersion: version,
			})
		}
		pk, err := columnList(t, t.PrimaryKey.Columns)
		if err != nil {
			return err
		}
		if err := row(t.PrimaryKey.Name, primaryKeyType, pk, types.Null(), types.Uint64Value(uint64(t.KeyVersion))); err != nil {
			return err
		}
		for _, u := range t.Uniques {
			cols, err := columnList(t, u.Columns)
			if err != nil {
				return err
			}
			if err := row(u.Name, uniqueType, cols, types.Null(), types.Uint64Value(uint64(u.KeyVersion))); err != nil {
				return err
			}
		}
		for _, ch := range t.Checks {
			if err := row(ch.Name, checkType, []types.Value{}, types.StringValue(ch.Condition.SQL), types.Null()); err != nil {
				return err
			}
		}
		return nil
	})
}

// columnList returns the names of the columns ids of t, in their order.
func columnList(t *catalog.Table, ids []catalog.ColumnID) ([]types.Value, error) {
	names := make([]types.Value, len(ids))
	for i, id := range ids {
		name, err := columnName(t, id)
		if err != nil {
			return nil, err
		}
		names[i] = types.StringValue(name)
	}
	return names, nil
}

// columnName returns the name of the column id of t.
func columnName(t *catalog.Table, id catalog.ColumnID) (string, error) {
	i, found := t.ColumnIndex(id)
	if !found {
		return "", fmt.Errorf("the table %d has no column %d, which a key or an index of the table names", t.ID, id)
	}
	return t.Columns[i].Name, nil
}
