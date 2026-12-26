package sysview

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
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
//
// system.columns, system.links, and system.constraints show the tables, the
// Streams, and the Queues, by (schema_name, object_type, object_name): in
// each namespace the Queues, then the Streams, then the tables, each in the
// byte order of their names. The columns of a Stream or a Queue are the
// columns of its events that its definition declares, without the system
// columns, whose names begin with _. Its one kind of constraint is CHECK.

// The constraint types of system.constraints.
const (
	primaryKeyType = "PRIMARY_KEY"
	uniqueType     = "UNIQUE"
	checkType      = "CHECK"
)

// definedObject is a table, a Stream, or a Queue, with what the views of
// the columns, the links, and the constraints show of it: its definition,
// and the columns, the CHECK constraints, and the LINKs of the table or of
// the events.
type definedObject struct {
	id   catalog.ObjectID
	def  catalog.Descriptor
	cols *catalog.ColumnSchema
}

// definedKinds are the kinds of the objects of the views of the columns,
// the links, and the constraints, in the byte order of their object_type.
var definedKinds = []catalog.ObjectKind{catalog.KindQueue, catalog.KindStream, catalog.KindTable}

// eachObject calls fn with the name of the namespace, the object_type, the
// name, and the definition of each table, Stream, and Queue of the catalog
// of c, by (schema_name, object_type, object_name). It reads the names of
// each namespace once for each kind, so it holds no list of the objects.
// The definition is shared, so fn does not change it.
func eachObject(c *Context, fn func(schema string, kind catalog.ObjectKind, name string, o definedObject) error) error {
	return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
		for _, k := range definedKinds {
			err := c.names().Names(ns, func(name string, target catalog.NameTarget) error {
				if target.Kind != k {
					return nil
				}
				d, found, err := c.Catalog.Descriptor(target.ID)
				if err != nil {
					return err
				}
				if !found || d.Object().Kind != k {
					return fmt.Errorf("the name of the %s %d names no definition of a %s", k, target.ID, k)
				}
				cols, ok := catalog.ColumnSchemaOf(d)
				if !ok {
					return fmt.Errorf("the definition of the %s %d has no columns", k, target.ID)
				}
				return fn(schema, k, name, definedObject{id: target.ID, def: d, cols: cols})
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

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
			TtlExpr:         types.Null(),
		}
		if spec, ok := t.RowTTL.Get(); ok {
			row.TtlExpr = types.StringValue(spec.Expr.SQL)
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

// readColumns reads system.columns: each column of each table, Stream, and
// Queue, with its type as a statement writes it, and its expressions as
// their SQL text.
func readColumns(c *Context, yield func(row systemviews.ColumnsRow[types.Value]) error) error {
	return eachObject(c, func(schema string, kind catalog.ObjectKind, name string, o definedObject) error {
		var ordinal uint64
		for _, col := range o.cols.Columns {
			if col.Stage != catalog.StagePublic {
				continue
			}
			ordinal++
			ttlExpr, ttlSetExpr := types.Null(), types.Null()
			if spec, ok := col.TTL.Get(); ok {
				ttlExpr = types.StringValue(spec.Expr.SQL)
				ttlSetExpr = types.StringValue(spec.SetExpr.SQL)
			}
			err := yield(systemviews.ColumnsRow[types.Value]{
				SchemaName:      types.StringValue(schema),
				ObjectType:      types.StringValue(kind.ObjectType()),
				ObjectName:      types.StringValue(name),
				ColumnName:      types.StringValue(col.Name),
				OrdinalPosition: types.Uint64Value(ordinal),
				DataType:        types.StringValue(col.Type.String()),
				IsNullable:      types.BoolValue(col.Type.Nullable()),
				DefaultExpr:     expression(col.Default),
				GeneratedExpr:   expression(col.Generated),
				AutoIncrement:   types.BoolValue(col.AutoIncrement),
				TtlExpr:         ttlExpr,
				TtlSetExpr:      ttlSetExpr,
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
			if ix.Stage != catalog.StagePublic {
				continue
			}
			col, err := columnName(t.ID, t.Columns, ix.Column)
			if err != nil {
				return err
			}
			entries = append(entries, entry{col: col, ix: ix})
		}
		slices.SortFunc(entries, func(a, b entry) int { return cmp.Compare(a.col, b.col) })
		for _, e := range entries {
			err := yield(systemviews.IndexesRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				ObjectType:         types.StringValue(catalog.ObjectTable),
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

// readLinks reads system.links: each declared link of each table, Stream,
// and Queue, ordered by (schema_name, object_type, object_name, link_name).
func readLinks(c *Context, yield func(row systemviews.LinksRow[types.Value]) error) error {
	return eachObject(c, func(schema string, kind catalog.ObjectKind, name string, o definedObject) error {
		if len(o.cols.Links) == 0 {
			return nil
		}
		links := slices.Clone(o.cols.Links)
		slices.SortFunc(links, func(a, b catalog.Link) int { return cmp.Compare(a.Name, b.Name) })
		for _, l := range links {
			if l.Stage != catalog.StagePublic {
				continue
			}
			cols, err := columnList(o, l.Columns)
			if err != nil {
				return err
			}
			targetCols, err := linkTargetColumns(c, l)
			if err != nil {
				return err
			}
			err = yield(systemviews.LinksRow[types.Value]{
				SchemaName:   types.StringValue(schema),
				ObjectType:   types.StringValue(kind.ObjectType()),
				ObjectName:   types.StringValue(name),
				LinkName:     types.StringValue(l.Name),
				ColumnNames:  types.ArrayValue(cols),
				TargetSchema: types.StringValue(l.TargetSchema),
				TargetName:   types.StringValue(l.TargetName),
				IsEnforced:   types.BoolValue(l.Enforced),

				TargetColumnNames: types.ArrayValue(targetCols),
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// linkTargetColumns returns the names of the columns of the key of the
// target of l that l names, in their order.
func linkTargetColumns(c *Context, l catalog.Link) ([]types.Value, error) {
	d, found, err := c.Catalog.Descriptor(l.TargetTable)
	if err != nil {
		return nil, err
	}
	target, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which the link %q names, has no definition", l.TargetTable, l.Name)
	}
	key, found := target.TargetKey(l.TargetUnique)
	if !found {
		return nil, fmt.Errorf("the link %q names the unique constraint %d, which the table %d does not have", l.Name, l.TargetUnique, l.TargetTable)
	}
	return columnList(definedObject{id: target.ID, def: target, cols: &target.ColumnSchema}, key)
}

// readConstraints reads system.constraints: the primary key, the unique
// constraints, and the CHECK constraints of each table, in that order, and
// the CHECK constraints of each Stream and each Queue. A key has the names
// of its columns in its order, and a CHECK constraint the SQL text of its
// condition.
func readConstraints(c *Context, yield func(row systemviews.ConstraintsRow[types.Value]) error) error {
	return eachObject(c, func(schema string, kind catalog.ObjectKind, name string, o definedObject) error {
		row := func(constraint, constraintType string, columns []types.Value, check, version types.Value) error {
			return yield(systemviews.ConstraintsRow[types.Value]{
				SchemaName:         types.StringValue(schema),
				ObjectType:         types.StringValue(kind.ObjectType()),
				ObjectName:         types.StringValue(name),
				ConstraintName:     types.StringValue(constraint),
				ConstraintType:     types.StringValue(constraintType),
				ColumnNames:        types.ArrayValue(columns),
				CheckExpr:          check,
				KeyEncodingVersion: version,
			})
		}
		if t, isTable := o.def.(*catalog.Table); isTable {
			pk, err := columnList(o, t.PrimaryKey.Columns)
			if err != nil {
				return err
			}
			if err := row(t.PrimaryKey.Name, primaryKeyType, pk, types.Null(), types.Uint64Value(uint64(t.KeyVersion))); err != nil {
				return err
			}
			for _, u := range t.Uniques {
				if u.Stage != catalog.StagePublic {
					continue
				}
				cols, err := columnList(o, u.Columns)
				if err != nil {
					return err
				}
				if err := row(u.Name, uniqueType, cols, types.Null(), types.Uint64Value(uint64(u.KeyVersion))); err != nil {
					return err
				}
			}
		}
		for _, ch := range o.cols.Checks {
			if ch.Stage != catalog.StagePublic {
				continue
			}
			if err := row(ch.Name, checkType, []types.Value{}, types.StringValue(ch.Condition.SQL), types.Null()); err != nil {
				return err
			}
		}
		return nil
	})
}

// readOnDeleteEmits returns one row per public ON DELETE EMIT INTO hook,
// ordered by (schema_name, table_name, ordinal_position), resolving target
// schema, target name, and target column names dynamically from the catalog.
func readOnDeleteEmits(c *Context, yield func(row systemviews.OnDeleteEmitsRow[types.Value]) error) error {
	type targetName struct {
		schema, name string
		kind         catalog.ObjectKind
		cols         []catalog.Column
	}
	var targets map[catalog.ObjectID]targetName
	loadTargets := func() error {
		if targets != nil {
			return nil
		}
		targets = map[catalog.ObjectID]targetName{}
		return eachNamespace(c, func(schema string, ns catalog.ObjectID) error {
			return c.names().Names(ns, func(name string, nt catalog.NameTarget) error {
				if nt.Kind != catalog.KindStream && nt.Kind != catalog.KindQueue {
					return nil
				}
				d, found, err := c.Catalog.Descriptor(nt.ID)
				if err != nil {
					return err
				}
				if !found || d.Object().Kind != nt.Kind {
					return fmt.Errorf("the name of the %s %d names no definition of a %s", nt.Kind, nt.ID, nt.Kind)
				}
				ev, ok := catalog.EventsOf(d)
				if !ok {
					return fmt.Errorf("the definition of the %s %d has no event schema", nt.Kind, nt.ID)
				}
				targets[nt.ID] = targetName{schema: schema, name: name, kind: nt.Kind, cols: ev.Columns}
				return nil
			})
		})
	}
	nullableExpr := func(v opt.Val[catalog.Expression]) types.Value {
		if x, ok := v.Get(); ok {
			return types.StringValue(x.SQL)
		}
		return types.Null()
	}
	return eachTable(c, func(schema, name string, t *catalog.Table) error {
		var ordinal uint64
		for _, h := range t.OnDeleteEmits {
			if h.Stage != catalog.StagePublic {
				continue
			}
			ordinal++
			if err := loadTargets(); err != nil {
				return err
			}
			wantKind, targetID, ok := catalog.OnDeleteEmitTargetID(h.Target)
			if !ok {
				return fmt.Errorf("the delete hook %q of the table %s.%s has unsupported target %T", h.Name, schema, name, h.Target)
			}
			tgt, found := targets[targetID]
			if !found || tgt.kind != wantKind {
				return fmt.Errorf("the delete hook %q of the table %s.%s targets missing %s %d", h.Name, schema, name, wantKind, targetID)
			}
			targetCols := make([]types.Value, len(h.TargetColumnIDs))
			valueExprs := make([]types.Value, len(h.Values))
			for i, cid := range h.TargetColumnIDs {
				colName, err := columnName(targetID, tgt.cols, cid)
				if err != nil {
					return err
				}
				targetCols[i] = types.StringValue(colName)
			}
			for i, expr := range h.Values {
				valueExprs[i] = types.StringValue(expr.SQL)
			}
			if err := yield(systemviews.OnDeleteEmitsRow[types.Value]{
				SchemaName:      types.StringValue(schema),
				TableName:       types.StringValue(name),
				HookName:        types.StringValue(h.Name),
				OrdinalPosition: types.Uint64Value(ordinal),
				TargetType:      types.StringValue(wantKind.ObjectType()),
				TargetSchema:    types.StringValue(tgt.schema),
				TargetName:      types.StringValue(tgt.name),
				TargetColumns:   types.ArrayValue(targetCols),
				ValueExprs:      types.ArrayValue(valueExprs),
				OrderingKeyExpr: nullableExpr(h.OrderingKey),
				HeadersExpr:     nullableExpr(h.Headers),
				WhereExpr:       nullableExpr(h.Where),
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

// columnList returns the names of the columns ids of o, in their order.
func columnList(o definedObject, ids []catalog.ColumnID) ([]types.Value, error) {
	names := make([]types.Value, len(ids))
	for i, id := range ids {
		name, err := columnName(o.id, o.cols.Columns, id)
		if err != nil {
			return nil, err
		}
		names[i] = types.StringValue(name)
	}
	return names, nil
}

// columnName returns the name of the column id of columns, the columns of
// the object owner.
func columnName(owner catalog.ObjectID, columns []catalog.Column, id catalog.ColumnID) (string, error) {
	i := slices.IndexFunc(columns, func(c catalog.Column) bool { return c.ID == id })
	if i < 0 {
		return "", fmt.Errorf("the object %d has no column %d, which a key, an index, or a link of the object names", owner, id)
	}
	return columns[i].Name, nil
}
