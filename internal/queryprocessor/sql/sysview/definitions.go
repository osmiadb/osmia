package sysview

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The views of the definitions list the namespaces in the byte order of
// their names, the tables of a namespace in the byte order of their names,
// and the columns, the indexes, and the constraints of a table in the order
// of the table. The namespace system holds the views, which are no tables,
// so the views of the tables list none of them.

// The table_kind of system.tables of a standard table and of an
// Append-Only table.
const (
	standardTable   = "STANDARD"
	appendOnlyTable = "APPEND_ONLY"
)

// The constraint types of system.constraints.
const (
	primaryKeyType = "PRIMARY_KEY"
	uniqueType     = "UNIQUE"
	checkType      = "CHECK"
)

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
			})
		})
	})
}

// readTables reads system.tables: each table, with its size in every
// tenant, which access.TableSize measures from its keys, and
// access.AppendOnlySize from the rows of an Append-Only table.
func readTables(c *Context, yield func(row systemviews.TablesRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		look := c.Look
		if c.SystemLookup != nil {
			look = func(lower, upper []byte, fn func(key, value []byte) error) error {
				return c.SystemLookup(t, lower, upper, fn)
			}
		}
		var size access.Size
		var err error
		kind, timeIndex, ttl := standardTable, types.Null(), types.Null()
		if t.AppendOnly {
			kind = appendOnlyTable
			if timeIndex, err = columnValue(t, t.TimeIndexColumn); err != nil {
				return err
			}
			if t.TTLInterval.Micros() != 0 {
				ttl = types.IntervalValue(t.TTLInterval)
			}
			size, err = access.AppendOnlySize(func(fn func(txn.ColumnarRow) error) error { return c.columnarRows(t, fn) }, c.Acct)
		} else {
			size, err = access.TableSize(look, c.Acct, t)
		}
		if err != nil {
			return err
		}
		tenantColumn := types.Null()
		if t.HasTenant() {
			i, found := t.ColumnIndex(t.TenantColumn)
			if !found {
				return fmt.Errorf("the table %d has the tenant column %d, which is not a column of the table", t.ID, t.TenantColumn)
			}
			tenantColumn = types.StringValue(t.Columns[i].Name)
		}
		return yield(systemviews.TablesRow[types.Value]{
			SchemaName:      types.StringValue(schema),
			TableName:       types.StringValue(name),
			TenantColumn:    tenantColumn,
			RowCount:        types.Uint64Value(size.Rows),
			SizeBytes:       types.Uint64Value(size.Bytes),
			TableKind:       types.StringValue(kind),
			TimeIndexColumn: timeIndex,
			TtlInterval:     ttl,
			IsShared:        types.BoolValue(t.Shared),
		})
	})
}

// columnarRows calls fn with each row of the Append-Only table t, of every
// tenant: across the shards through ColumnarLookup when c has it, and
// through Columnar otherwise.
func (c *Context) columnarRows(t *catalog.Table, fn func(txn.ColumnarRow) error) error {
	if c.ColumnarLookup != nil {
		return c.ColumnarLookup(t, fn)
	}
	return c.Columnar.ScanColumnar(t, txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, txn.EachColumnarRow(fn))
}

// columnValue returns the name of the column id of t as a STRING value.
func columnValue(t *catalog.Table, id catalog.ColumnID) (types.Value, error) {
	name, err := columnName(t, id)
	if err != nil {
		return types.Value{}, err
	}
	return types.StringValue(name), nil
}

// readTableTenants reads system.table_tenants: each tenant with rows in
// each table with a tenant column, with its size, which
// access.TenantSizes measures from its keys, and access.AppendOnlyTenantSizes
// from the rows of an Append-Only table. In a transaction with a tenant
// ID, it reads the rows of that tenant alone.
func readTableTenants(c *Context, yield func(row systemviews.TableTenantsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		if !t.HasTenant() {
			return nil
		}
		sizes := func(fn func(id string, size access.Size) error) error {
			if t.AppendOnly {
				return access.AppendOnlyTenantSizes(c.Columnar, c.Acct, t, c.Tenant, fn)
			}
			return access.TenantSizes(c.Look, c.Acct, t, c.Tenant, fn)
		}
		return sizes(func(id string, size access.Size) error {
			return yield(systemviews.TableTenantsRow[types.Value]{
				SchemaName: types.StringValue(schema),
				TableName:  types.StringValue(name),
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
				TableName:       types.StringValue(name),
				ColumnName:      types.StringValue(col.Name),
				OrdinalPosition: types.Uint64Value(uint64(i + 1)),
				DataType:        types.StringValue(col.Type.String()),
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
// table, ordered by (schema_name, table_name, column_name).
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
			version := types.Uint64Value(uint64(e.ix.KeyVersion))
			if t.AppendOnly {
				version = types.Null()
			}
			err := yield(systemviews.IndexesRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				TableName:          types.StringValue(name),
				ColumnName:         types.StringValue(e.col),
				MultiValued:        types.BoolValue(e.ix.MultiValued(t)),
				KeyEncodingVersion: version,
				IsExplicit:         types.BoolValue(e.ix.Explicit),
				IsLinkAuto:         types.BoolValue(t.IsLinkAutoIndex(e.ix.Column)),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// readLinks reads system.links: each declared table link of each table,
// ordered by (schema_name, table_name, link_name).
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
				TableName:    types.StringValue(name),
				LinkName:     types.StringValue(l.Name),
				ColumnNames:  types.ArrayValue(cols),
				TargetSchema: types.StringValue(l.TargetSchema),
				TargetName:   types.StringValue(l.TargetName),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// readConstraints reads system.constraints: the primary key, the unique
// constraints, and the CHECK constraints of each table, in that order. An
// Append-Only table has no primary key and no unique constraint. The
// definition of a key is the names of its columns in its order, with ", "
// between them, and the definition of a CHECK constraint is the SQL text
// of its condition.
func readConstraints(c *Context, yield func(row systemviews.ConstraintsRow[types.Value]) error) error {
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		row := func(constraint, kind, definition string, version types.Value) error {
			return yield(systemviews.ConstraintsRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				TableName:          types.StringValue(name),
				ConstraintName:     types.StringValue(constraint),
				ConstraintType:     types.StringValue(kind),
				Definition:         types.StringValue(definition),
				KeyEncodingVersion: version,
			})
		}
		if !t.AppendOnly {
			pk, err := columnList(t, t.PrimaryKey.Columns)
			if err != nil {
				return err
			}
			if err := row(t.PrimaryKey.Name, primaryKeyType, pk, types.Uint64Value(uint64(t.KeyVersion))); err != nil {
				return err
			}
		}
		for _, u := range t.Uniques {
			cols, err := columnList(t, u.Columns)
			if err != nil {
				return err
			}
			if err := row(u.Name, uniqueType, cols, types.Uint64Value(uint64(u.KeyVersion))); err != nil {
				return err
			}
		}
		for _, ch := range t.Checks {
			if err := row(ch.Name, checkType, ch.Condition.SQL, types.Null()); err != nil {
				return err
			}
		}
		return nil
	})
}

// columnList returns the names of the columns ids of t, in their order,
// with ", " between them.
func columnList(t *catalog.Table, ids []catalog.ColumnID) (string, error) {
	names := make([]string, len(ids))
	for i, id := range ids {
		name, err := columnName(t, id)
		if err != nil {
			return "", err
		}
		names[i] = name
	}
	return strings.Join(names, ", "), nil
}

// columnName returns the name of the column id of t.
func columnName(t *catalog.Table, id catalog.ColumnID) (string, error) {
	i, found := t.ColumnIndex(id)
	if !found {
		return "", fmt.Errorf("the table %d has no column %d, which a key or an index of the table names", t.ID, id)
	}
	return t.Columns[i].Name, nil
}
