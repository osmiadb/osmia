package bind

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// CREATE TENANT TYPE takes STRING, UUID, INT64, and UINT64 as its base
// type, and fails with INVALID_REQUEST for each other type. The definition
// is a tenant type. IF NOT EXISTS of a name that exists binds to Nothing.
func TestCreateTenantTypeTakesFourBaseTypes(t *testing.T) {
	cat := newMemCatalog()
	cat.addTenantType(catalog.PublicID, 100, "existing", types.Of(types.String))
	for _, base := range []string{"STRING", "UUID", "INT64", "UINT64"} {
		st, err := bindIn(t, "CREATE TENANT TYPE t_"+strings.ToLower(base)+" AS "+base, cat, cat)
		if err != nil {
			t.Errorf("CREATE TENANT TYPE AS %s: %v", base, err)
			continue
		}
		if def := st.(*CreateType).Def; !def.IsTenant || def.Base.Kind().String() != base {
			t.Errorf("CREATE TENANT TYPE AS %s binds to %+v", base, def)
		}
	}
	for _, base := range []string{"BOOL", "FLOAT64", "DECIMAL(10, 2)", "BYTES", "TIMESTAMP", "DATE", "INTERVAL", "JSON", "Nullable(STRING)", "Array(STRING)", "existing"} {
		if _, err := bindIn(t, "CREATE TENANT TYPE bad AS "+base, cat, cat); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("CREATE TENANT TYPE AS %s = %v, want INVALID_REQUEST", base, err)
		}
	}
	if st, err := bindIn(t, "CREATE TENANT TYPE IF NOT EXISTS existing AS BOOL", cat, cat); err != nil {
		t.Errorf("CREATE TENANT TYPE IF NOT EXISTS of a name that exists = %v", err)
	} else if _, ok := st.(*Nothing); !ok {
		t.Errorf("CREATE TENANT TYPE IF NOT EXISTS of a name that exists binds to %T, want *Nothing", st)
	}
	if st, err := bindIn(t, "CREATE TYPE plain AS STRING", cat, cat); err != nil || st.(*CreateType).Def.IsTenant {
		t.Errorf("CREATE TYPE binds to a tenant type, or fails: %v", err)
	}
}

// The column of TENANT KEY has no DEFAULT, AUTO_INCREMENT, generated
// expression, or TTL, and the statement fails with INVALID_REQUEST. Another
// column of the table can have them.
func TestTheColumnOfTenantKeyHasNoComputedValue(t *testing.T) {
	cat := tables{}
	for _, def := range []string{
		"tn tk_string DEFAULT 'a'",
		"tn tk_int64 AUTO_INCREMENT",
		"tn tk_string AS (name) STORED",
		"tn tk_string TTL NOW() SET 'a'",
	} {
		sql := "CREATE TABLE t (" + def + ", name STRING, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s = %v, want INVALID_REQUEST", sql, err)
		}
	}
	sql := "CREATE TABLE t (tn tk_string, name STRING DEFAULT 'a', id INT64 AUTO_INCREMENT, PRIMARY KEY (id)) TENANT KEY (tn)"
	if _, err := bindIn(t, sql, cat, cat); err != nil {
		t.Errorf("%s = %v", sql, err)
	}
}

// The DEFAULT of a column of a tenant type over STRING that is not the
// column of TENANT KEY follows the rule of tenant IDs, and fails with
// INVALID_VALUE otherwise.
func TestTheDefaultOfATenantTypeOverStringFollowsTheRule(t *testing.T) {
	cat := tables{}
	sql := "CREATE TABLE t (id INT64, k tk_string DEFAULT 'acme-1', PRIMARY KEY (id))"
	if _, err := bindIn(t, sql, cat, cat); err != nil {
		t.Errorf("%s = %v", sql, err)
	}
	for _, d := range []string{"'bad value'", "''", "'é'"} {
		sql := "CREATE TABLE t (id INT64, k tk_string DEFAULT " + d + ", PRIMARY KEY (id))"
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.InvalidValue {
			t.Errorf("%s = %v, want INVALID_VALUE", sql, err)
		}
	}
}

// ALTER TABLE does not drop the column of TENANT KEY, change its type, or
// give it a DEFAULT, and fails with INVALID_REQUEST. It renames the column.
func TestAlterTableKeepsTheColumnOfTenantKey(t *testing.T) {
	c := newDDL(t, "CREATE TABLE t (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
	for _, sql := range []string{
		"ALTER TABLE t DROP COLUMN tn",
		"ALTER TABLE t ALTER COLUMN tn SET DATA TYPE STRING",
		"ALTER TABLE t ALTER COLUMN tn SET DATA TYPE Nullable(tk_string)",
		"ALTER TABLE t ALTER COLUMN tn SET DEFAULT 'a'",
	} {
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
	a := c.apply(t, "ALTER TABLE t RENAME COLUMN tn TO org")
	if pos, ok := a.Def.ColumnIndexByName("org"); !ok || a.Def.Columns[pos].ID != a.Def.TenantColumn {
		t.Errorf("RENAME COLUMN of the column of TENANT KEY gives the tenant column %d", a.Def.TenantColumn)
	}
}

// SET DATA TYPE switches a column between a tenant type and its base type
// at once, except from STRING to a tenant type over STRING, whose values
// then follow the rule of tenant IDs: on a table of the snapshot it fails
// with INVALID_REQUEST, and on a table that the transaction created it
// applies at once.
func TestSetDataTypeToATenantTypeOverStringChecksTheRows(t *testing.T) {
	c := newDDL(t, "CREATE TABLE t (id INT64, s STRING, ns Nullable(STRING), k tk_string, n INT64, PRIMARY KEY (id))")
	for _, sql := range []string{
		"ALTER TABLE t ALTER COLUMN s SET DATA TYPE tk_string",
		"ALTER TABLE t ALTER COLUMN ns SET DATA TYPE Nullable(tk_string)",
	} {
		_, err := c.alter(t, sql)
		failsWith(t, sql, err, reasons.InvalidRequest, nil)
	}
	for _, sql := range []string{
		"ALTER TABLE t ALTER COLUMN k SET DATA TYPE STRING",
		"ALTER TABLE t ALTER COLUMN n SET DATA TYPE tk_int64",
	} {
		if _, err := c.alter(t, sql); err != nil {
			t.Errorf("%s = %v", sql, err)
		}
	}
	c.create(t, "CREATE TABLE fresh (id INT64, s STRING, PRIMARY KEY (id))")
	if _, err := c.alter(t, "ALTER TABLE fresh ALTER COLUMN s SET DATA TYPE tk_string"); err != nil {
		t.Errorf("SET DATA TYPE tk_string on a table of the transaction = %v", err)
	}
}

// SET of UPDATE and of DO UPDATE does not name a column of the primary key
// or the column of TENANT KEY, also with OPTIONAL, and fails with
// INVALID_REQUEST at bind. The other columns take SET.
func TestSetDoesNotNameAColumnOfThePrimaryKey(t *testing.T) {
	var n int
	c := oneTable{t: itemsWithNote(t), reads: &n}
	for _, sql := range []string{
		"UPDATE t SET id = 2",
		"UPDATE t SET id = id",
		"UPDATE t SET name = 'a', OPTIONAL id = $id",
		"INSERT INTO t (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET id = excluded.id",
		"INSERT INTO t (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET OPTIONAL id = $id",
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s = %v, want INVALID_REQUEST", sql, err)
		}
	}
	for _, sql := range []string{
		"UPDATE t SET name = 'a', note = 'b' WHERE id = 1",
		"INSERT INTO t (id, name) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET name = excluded.name",
	} {
		if _, err := bindIn(t, sql, c, c); err != nil {
			t.Errorf("%s = %v", sql, err)
		}
	}
	var m int
	tc := oneTable{t: tenantItems(t), reads: &m}
	for _, sql := range []string{
		"UPDATE t SET tn = 'b'",
		"INSERT INTO t (tn, id) VALUES ('a', 1) ON CONFLICT (id) DO UPDATE SET tn = excluded.tn",
	} {
		if _, err := bindIn(t, sql, tc, tc); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s = %v, want INVALID_REQUEST", sql, err)
		}
	}
}

// A string literal where a tenant type over STRING is expected follows the
// rule of tenant IDs, and fails with INVALID_VALUE otherwise, also in IN
// and COALESCE.
func TestALiteralOfATenantTypeOverStringFollowsTheRule(t *testing.T) {
	var n int
	c := oneTable{t: tenantItems(t), reads: &n}
	tn, err := tenant.Parse(typestest.TenantTypeID, "a", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	bindIn := func(t *testing.T, sql string, uses, reads catalog.Reader) (Statement, error) {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		b, err := Bind(p, Catalog{Uses: uses, Reads: reads}, Request{Scope: ScopeOf(tn)})
		return b.Statement, err
	}
	for _, sql := range []string{
		"SELECT id FROM t WHERE tn = 'acme-1'",
		"INSERT INTO t (tn, id) VALUES ('a', 1)",
		"SELECT id FROM t WHERE tn IN ('a', 'b')",
	} {
		if _, err := bindIn(t, sql, c, c); err != nil {
			t.Errorf("%s = %v", sql, err)
		}
	}
	for _, sql := range []string{
		"SELECT id FROM t WHERE tn = 'acme corp'",
		"SELECT id FROM t WHERE tn = ''",
		"INSERT INTO t (tn, id) VALUES ('" + strings.Repeat("x", 129) + "', 1)",
		"SELECT id FROM t WHERE tn IN ('a', 'é')",
		"SELECT COALESCE(tn, 'b/c') FROM t",
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.InvalidValue {
			t.Errorf("%s = %v, want INVALID_VALUE", sql, err)
		}
	}
}

// tenantItems returns the table t with the tenant column tn:
//
//	tn tk_string, id INT64, PRIMARY KEY (id), TENANT KEY (tn)
func tenantItems(t *testing.T) *catalog.Table {
	t.Helper()
	tk := testTenantTypes["tk_string"]
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: uint64(tk.ID), Schema: catalog.PublicName, Name: "tk_string", IsTenant: true}, tk.Base)},
		{Name: "id", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tbl.TenantColumn, tbl.TenantType = 1, ids.TenantTypeID(tk.ID)
	return tbl
}
