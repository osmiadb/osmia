package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// bindCreate binds the DDL statement sql in the catalog of the table c.
func bindCreate(t *testing.T, c *catalog.Table, sql string) (Statement, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	cat := oneTable{t: c, reads: new(int)}
	b, err := Bind(p, Catalog{Uses: cat, Reads: cat, Snapshot: cat}, Request{})
	return b.Statement, err
}

// CREATE APPEND ONLY TABLE gives a definition of an Append-Only table: no
// primary key, its TIME INDEX, its TTL, the key version 0 of its indexes, its
// tenant column, and its CHECK constraints and its DEFAULT.
func TestCreateAppendOnlyTableGivesItsDefinition(t *testing.T) {
	st, err := bindCreate(t, items(t), "CREATE APPEND ONLY TABLE f (tenant_id STRING, at TIMESTAMP DEFAULT now(), n INT64, k STRING, TENANT KEY (tenant_id), TIME INDEX (at), INDEX (k), CHECK (n > 0)) TTL at + INTERVAL '7 days'")
	if err != nil {
		t.Fatal(err)
	}
	def := st.(*CreateTable).Def
	switch {
	case !def.AppendOnly || def.PrimaryKey.ID != 0 || len(def.PrimaryKey.Columns) != 0:
		t.Errorf("the definition is %+v, want an Append-Only table with no primary key", def)
	case def.TimeIndexColumn != 2 || def.TenantColumn != 1:
		t.Errorf("the TIME INDEX is %d and the tenant column %d, want 2 and 1", def.TimeIndexColumn, def.TenantColumn)
	case def.TTLInterval.Micros() != 7*catalog.AppendOnlyTTLMinMicros:
		t.Errorf("the TTL is %d microseconds, want 7 days", def.TTLInterval.Micros())
	case len(def.Indexes) != 1 || def.Indexes[0].Column != 4 || def.Indexes[0].KeyVersion != 0:
		t.Errorf("the indexes are %+v, want INDEX (k) with the key version 0", def.Indexes)
	case len(def.Checks) != 1 || def.Columns[1].Default == nil:
		t.Errorf("the checks are %+v and the DEFAULT %v, want one CHECK and the DEFAULT of at", def.Checks, def.Columns[1].Default)
	}
	def.ID = 9
	if _, err := catalog.EncodeDescriptor(def); err != nil {
		t.Errorf("the definition does not encode: %v", err)
	}
}

// BindAppend binds a structured AppendBatch as an INSERT of its columns, and
// refuses a standard table, a column twice, a generated column, and a table
// that does not exist.
func TestBindAppendBindsTheColumnsOfAnAppendOnlyTable(t *testing.T) {
	st, err := bindCreate(t, items(t), "CREATE APPEND ONLY TABLE f (tenant_id STRING, at TIMESTAMP, n INT64 DEFAULT 1, twice INT64 AS (n * 2) STORED, TENANT KEY (tenant_id), TIME INDEX (at))")
	if err != nil {
		t.Fatal(err)
	}
	def := st.(*CreateTable).Def
	def.ID = 9
	facts := oneTable{t: def, reads: new(int)}
	ten, err := tenant.Parse("t1", "the tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	ins, err := BindAppend(Catalog{Uses: facts, Reads: facts, Snapshot: facts}, ten, "public.t", []string{"at"})
	if err != nil {
		t.Fatal(err)
	}
	if len(ins.Targets) != 2 || ins.Targets[0] != 1 || ins.Targets[1] != 0 || ins.Tenant == nil || len(ins.Defaults) != 1 || len(ins.Generated) != 1 {
		t.Errorf("the append binds the targets %v, the tenant %v, the defaults %v, and the generated columns %v; want at and the tenant column, the DEFAULT of n, and twice", ins.Targets, ins.Tenant, ins.Defaults, ins.Generated)
	}
	std := oneTable{t: items(t), reads: new(int)}
	for _, c := range []struct {
		name    string
		cat     oneTable
		table   string
		columns []string
		want    reasons.Error
	}{
		{"a standard table", std, "t", []string{"id"}, reasons.InvalidRequest},
		{"a column twice", facts, "t", []string{"at", "at"}, reasons.InvalidRequest},
		{"a generated column", facts, "t", []string{"at", "twice"}, reasons.InvalidRequest},
		{"no table", facts, "u", []string{"at"}, reasons.ObjectNotFound},
		{"no name", facts, "", nil, reasons.InvalidRequest},
	} {
		_, err := BindAppend(Catalog{Uses: c.cat, Reads: c.cat, Snapshot: c.cat}, ten, c.table, c.columns)
		if got := reasonOf(err); got != c.want {
			t.Errorf("BindAppend of %s = %v, want %s", c.name, err, c.want.Reason())
		}
	}
}

// The TTL of a standard table and of its columns is not built, and fails
// with UNIMPLEMENTED. The TTL of an Append-Only table that a statement
// writes in another form than <TIME INDEX> + <INTERVAL literal> fails with
// INVALID_REQUEST, or with TYPE_MISMATCH when it has no type.
func TestTheTTLOfAStandardTableIsNotBuilt(t *testing.T) {
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CREATE TABLE f (id INT64, at TIMESTAMP, PRIMARY KEY (id)) TTL at", reasons.Unimplemented},
		{"CREATE TABLE f (id INT64, at TIMESTAMP, memo STRING TTL at + INTERVAL '1 day' SET '', PRIMARY KEY (id))", reasons.Unimplemented},
		{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL INTERVAL '2 days' + at", reasons.TypeMismatch},
		{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at - INTERVAL '2 days'", reasons.InvalidRequest},
		{"CREATE APPEND ONLY TABLE f (at TIMESTAMP, TIME INDEX (at)) TTL at + INTERVAL '1 day' + INTERVAL '1 day'", reasons.InvalidRequest},
	} {
		_, err := bindCreate(t, items(t), c.sql)
		if got := reasonOf(err); got != c.want {
			t.Errorf("bind %q = %v, want %s", c.sql, err, c.want.Reason())
		}
	}
}
