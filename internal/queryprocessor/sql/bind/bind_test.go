package bind

import (
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// items returns the table with the object ID 7:
//
//	id INT64, name STRING, PRIMARY KEY (id)
func items(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "name", Type: types.Of(types.String)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// itemsWithNote returns the table items with a column after its columns:
//
//	id INT64, name STRING, note STRING, PRIMARY KEY (id)
func itemsWithNote(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := items(t)
	if _, err := tbl.AddColumn("note", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// oneTable is a catalog with the namespace public, its table t, and the
// tenant types of testTenantTypes.
// reads counts the reads of the catalog.
type oneTable struct {
	t     *catalog.Table
	reads *int
}

func (c oneTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	*c.reads++
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "t":
		return c.t.Object(), true, nil
	case ns == catalog.PublicID && testTenantTypes[name] != nil:
		return testTenantTypes[name].Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	*c.reads++
	if id == c.t.ID {
		return c.t, true, nil
	}
	return tables{}.Descriptor(id)
}

// bindIn binds sql with the catalog uses for the names that the statement
// only uses, and reads for the others.
func bindIn(t *testing.T, sql string, uses, reads catalog.Reader) (Statement, error) {
	t.Helper()
	b, err := bindInBound(t, sql, uses, reads)
	return b.Statement, err
}

// bindInBound binds sql and returns the full Bound result including inferred
// parameter specs.
func bindInBound(t *testing.T, sql string, uses, reads catalog.Reader) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return Bind(p, Catalog{Uses: uses, Reads: reads}, Request{})
}

// reasonOf returns the reason of err, or the empty reason when err is no
// error of the DB.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// Bind infers parameter types strictly from static SQL and schema context.
func TestBindInfersParameterTypesStatically(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	b, err := bindInBound(t, "SELECT id FROM t WHERE name = $p1", c, c)
	if err != nil {
		t.Fatalf("bind WHERE name = $p1: %v", err)
	}
	if len(b.Params) != 1 || b.Params[0].Type.String() != "Nullable(STRING)" || b.Params[0].Exact {
		t.Errorf("inferred params = %+v, want [Nullable(STRING) exact=false]", b.Params)
	}
	if _, err := bindIn(t, "SELECT $p1", c, c); reasonOf(err) != reasons.TypeMismatch {
		t.Errorf("bind SELECT $p1: %v, want TYPE_MISMATCH", err)
	}
}

func TestQuotedUppercaseColumnNotFoundDoesNotPanic(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	_, err := bindIn(t, `INSERT INTO t ("BadUpper") VALUES (1)`, c, c)
	if reasonOf(err) != reasons.ObjectNotFound {
		t.Fatalf("got err %v, want OBJECT_NOT_FOUND", err)
	}
	if !strings.Contains(err.Error(), "public.t.BadUpper") {
		t.Errorf("got message %q, want it to name public.t.BadUpper", err.Error())
	}
}

// A statement that only uses a table reads its name from Uses, and DDL
// reads the names that it changes or checks from Reads. Each table gets the
// tenant ID of the request, which is none here.
func TestBindReadsTheNamesThatDDLChangesFromReads(t *testing.T) {
	tbl := items(t)
	for _, c := range []struct {
		sql  string
		uses bool
	}{
		{sql: "SELECT * FROM t", uses: true},
		{sql: "INSERT INTO t (id, name) VALUES (1, 'a')", uses: true},
		{sql: "UPDATE t SET name = 'b'", uses: true},
		{sql: "DELETE FROM t", uses: true},
		{sql: "CREATE TABLE u (id INT64, PRIMARY KEY (id))"},
		{sql: "DROP TABLE t"},
	} {
		var nUses, nReads int
		s, err := bindIn(t, c.sql, oneTable{t: tbl, reads: &nUses}, oneTable{t: tbl, reads: &nReads})
		if err != nil {
			t.Fatalf("bind %q: %v", c.sql, err)
		}
		if got := nReads == 0; got != c.uses {
			t.Errorf("%q: %d reads of Uses and %d of Reads", c.sql, nUses, nReads)
		}
		var tables []Table
		switch s := s.(type) {
		case *Select:
			for _, item := range s.From {
				tables = append(tables, *item.Source.(*Table))
			}
		case *Insert:
			tables = append(tables, s.Table)
		case *Update:
			tables = append(tables, s.Table)
		case *Delete:
			tables = append(tables, s.Table)
		case *TruncateTable:
			tables = append(tables, s.Table)
		}
		for _, tb := range tables {
			if tb.Scoped || tb.Name != "public.t" || tb.Schema != "public" || tb.Object != "t" {
				t.Errorf("%q binds the table %+v, want public.t with no tenant", c.sql, tb)
			}
		}
	}
}

// CREATE TABLE IF NOT EXISTS of a used name and DROP TABLE IF EXISTS of a
// missing table bind to Nothing. Without IF, they fail.
func TestDDLOfANameThatIsUsedOrMissingBindsToNothingWithIf(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for sql, want := range map[string]reasons.Error{
		"CREATE TABLE IF NOT EXISTS t (id INT64, PRIMARY KEY (id))": {},
		"DROP TABLE IF EXISTS u":                                    {},
		"CREATE TABLE t (id INT64, PRIMARY KEY (id))":               reasons.ObjectAlreadyExists,
		"DROP TABLE u": reasons.ObjectNotFound,
	} {
		s, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
		if _, nothing := s.(*Nothing); err == nil && !nothing {
			t.Errorf("bind %q = %#v, want Nothing", sql, s)
		}
	}
}

// CREATE ... IF NOT EXISTS of an existing object skips its body, so
// parameters in the skipped body or settings bind to Nothing without error.
func TestCreateIfNotExistsWithParamsInSkippedBodyBindsToNothing(t *testing.T) {
	var n int
	tc := oneTable{t: items(t), reads: &n}
	sc := newStreamsCatalog()
	sch := newSchedulesCatalog()
	cases := []struct {
		sql string
		cat catalog.Reader
	}{
		{"CREATE TABLE IF NOT EXISTS t (id INT64, x INT64 DEFAULT $p, PRIMARY KEY (id))", tc},
		{"CREATE STREAM IF NOT EXISTS jobs (x INT64 DEFAULT $p) WITH (retention = $r)", sc},
		{"CREATE QUEUE IF NOT EXISTS jobs (x INT64 DEFAULT $p) WITH (max_size = $s)", sc},
		{"CREATE CONSUMER IF NOT EXISTS mail ON nope START AT TIMESTAMP $t WITH (max_inflight = $m)", sc},
		{"CREATE SCHEDULE IF NOT EXISTS nightly WITH (cron = $c)", sch},
	}
	for _, c := range cases {
		got, err := bindInBound(t, c.sql, c.cat, c.cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if _, nothing := got.Statement.(*Nothing); !nothing {
			t.Errorf("bind %q = %T, want *Nothing", c.sql, got.Statement)
		}
		if len(got.Params) != 0 || len(got.Optionals) != 0 {
			t.Errorf("bind %q: params=%d optionals=%d, want 0 and 0", c.sql, len(got.Params), len(got.Optionals))
		}
	}
}

// PURGE TENANT names no tenant: it binds to the purge of the tenant of the
// request.
func TestPurgeTenantNamesNoTenant(t *testing.T) {
	tn, err := tenant.Parse(typestest.TenantTypeID, "tenant_42", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for sql, force := range map[string]bool{"PURGE TENANT": false, "PURGE TENANT FORCE": true} {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		b, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Scope: ScopeOf(tn)})
		if err != nil {
			t.Errorf("bind %q: %v", sql, err)
			continue
		}
		if s, ok := b.Statement.(*PurgeTenant); !ok || s.Force != force {
			t.Errorf("bind %q = %#v, want a PurgeTenant with Force %v", sql, b.Statement, force)
		}
	}
}

// Single-shard boundaries in bind reject:
//   - tenant transactions and queries accessing shared tables,
//   - no-tenant transactions accessing TENANT KEY tables, system.table_tenants,
//     or PURGE TENANT,
//   - EXPLAIN of DML on TENANT KEY tables in no-tenant queries.
//
// No-tenant Query reads of TENANT KEY tables and system.table_tenants bind.
func TestSingleShardTableAndViewBoundaries(t *testing.T) {
	shared := items(t)
	tenanted := catalog.NewTable(8)
	for _, c := range []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "id", Type: types.Of(types.Int64)}} {
		if _, err := tenanted.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tenanted.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tenanted.TenantColumn, tenanted.TenantType = 1, typestest.TenantTypeID
	cat := tables{"shared": shared, "tn": tenanted}
	tn, err := tenant.Parse(typestest.TenantTypeID, "a", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}

	bindReq := func(sql string, req Request) reasons.Error {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, req)
		return reasonOf(err)
	}

	for _, sql := range []string{
		"SELECT * FROM shared",
		"SELECT * FROM tn WHERE id IN (SELECT id FROM shared)",
		"WITH s AS (SELECT id FROM shared) SELECT * FROM s",
		"INSERT INTO shared (id, name) VALUES (1, 'a')",
		"INSERT INTO tn (id) SELECT id FROM shared",
		"UPDATE shared SET name = 'b' WHERE id = 1",
		"DELETE FROM shared WHERE id = 1",
		"TRUNCATE TABLE shared",
		"EXPLAIN SELECT * FROM shared",
		"EXPLAIN INSERT INTO shared (id, name) VALUES (1, 'a')",
		"SELECT last_insert_value(shared.id)",
	} {
		for _, query := range []bool{false, true} {
			if got := bindReq(sql, Request{Scope: ScopeOf(tn), Query: query}); got != reasons.InvalidRequest {
				t.Errorf("tenant bind %q (query=%v): reason %v, want INVALID_REQUEST", sql, query, got)
			}
		}
	}

	for _, sql := range []string{
		"SELECT * FROM tn",
		"SELECT * FROM system.table_tenants",
		"SELECT * FROM shared WHERE id IN (SELECT id FROM tn)",
		"WITH x AS (SELECT id FROM tn) SELECT * FROM x",
		"INSERT INTO tn (tn, id) VALUES ('a', 1)",
		"INSERT INTO shared (id, name) SELECT id, tn FROM tn",
		"UPDATE tn SET id = 2 WHERE id = 1",
		"DELETE FROM tn WHERE id = 1",
		"TRUNCATE TABLE tn",
		"EXPLAIN SELECT * FROM tn",
		"EXPLAIN SELECT * FROM system.table_tenants",
		"EXPLAIN INSERT INTO tn (tn, id) VALUES ('a', 1)",
		"SELECT last_insert_value(tn.id)",
	} {
		if got := bindReq(sql, Request{Query: false}); got != reasons.InvalidRequest {
			t.Errorf("no-tenant tx bind %q: reason %v, want INVALID_REQUEST", sql, got)
		}
	}

	for _, sql := range []string{
		"SELECT * FROM tn",
		"SELECT * FROM system.table_tenants",
		"EXPLAIN SELECT * FROM tn",
		"EXPLAIN SELECT * FROM system.table_tenants",
	} {
		if got := bindReq(sql, Request{Query: true}); got != reasons.InvalidRequest {
			t.Errorf("no-tenant Query bind %q: reason %v, want INVALID_REQUEST", sql, got)
		}
		if got := bindReq("CROSS TENANT "+strings.TrimPrefix(sql, "EXPLAIN "), Request{Query: true}); got != (reasons.Error{}) {
			t.Errorf("CROSS TENANT bind of %q: reason %v, want success", sql, got)
		}
	}
	for _, sql := range []string{
		"SELECT * FROM shared WHERE id IN (SELECT id FROM tn)",
		"CROSS TENANT SELECT * FROM shared WHERE id IN (SELECT id FROM tn)",
		"CROSS TENANT SELECT * FROM tn WHERE id IN (SELECT id FROM shared)",
	} {
		if got := bindReq(sql, Request{Query: true}); got != reasons.InvalidRequest {
			t.Errorf("no-tenant Query bind %q, which reads a GLOBAL table and a TENANT KEY table: reason %v, want INVALID_REQUEST", sql, got)
		}
	}

	for _, sql := range []string{
		"EXPLAIN INSERT INTO tn (tn, id) VALUES ('a', 1)",
		"EXPLAIN INSERT INTO shared (id, name) SELECT id, tn FROM tn",
		"EXPLAIN UPDATE tn SET id = 2",
		"EXPLAIN DELETE FROM tn",
		"EXPLAIN TRUNCATE TABLE tn",
		"EXPLAIN PURGE TENANT",
	} {
		if got := bindReq(sql, Request{Query: true}); got != reasons.InvalidRequest {
			t.Errorf("no-tenant Query bind %q: reason %v, want INVALID_REQUEST", sql, got)
		}
	}
}

// A column name that begins with _ fails with INVALID_VALUE, in quotes too.
// A table and a field of a Struct may still have a name that begins with _.
func TestOnlyTheNamesOfColumnsReserveTheUnderscorePrefix(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for sql, want := range map[string]reasons.Error{
		"CREATE TABLE u (_seq INT64, PRIMARY KEY (_seq))":                 reasons.InvalidValue,
		`CREATE TABLE u (id INT64, "_x" STRING, PRIMARY KEY (id))`:        reasons.InvalidValue,
		"CREATE TABLE u (id INT64, _ STRING, PRIMARY KEY (id))":           reasons.InvalidValue,
		"CREATE TABLE _u (id INT64, x_ STRING, PRIMARY KEY (id))":         {},
		"CREATE TABLE u (id INT64, s Struct(_f INT64), PRIMARY KEY (id))": {},
	} {
		_, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
	}
}

// Multi-field projections on Struct expressions and unnest column lists bind
// cleanly, while projecting a non-Struct fails with TYPE_MISMATCH and an
// unknown nominal type in CAST fails with OBJECT_NOT_FOUND.
func TestBindProjectionsCastAndUnnestForms(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	if _, err := bindIn(t, "SELECT t.name.(a, b) FROM t", c, c); reasonOf(err) != reasons.TypeMismatch {
		t.Errorf("bind projection on STRING: %v, want TYPE_MISMATCH", err)
	}
	if _, err := bindIn(t, "SELECT CAST(id AS task_id) FROM t", c, c); reasonOf(err) != reasons.ObjectNotFound {
		t.Errorf("bind CAST to unknown nominal type: %v, want OBJECT_NOT_FOUND", err)
	}
	for _, sql := range []string{
		"SELECT (STRUCT(1 AS a, 2 AS b)).(a, b) FROM t",
		"SELECT u.id FROM unnest(ARRAY[1]) AS u(id INT64)",
		"INSERT INTO t (id, name) SELECT u.id, u.name FROM unnest(ARRAY[]) AS u(id, name)",
	} {
		if _, err := bindIn(t, sql, c, c); err != nil {
			t.Errorf("bind %q: %v, want success", sql, err)
		}
	}
}

// The statements and the forms that this server does not build, such as
// completed_events(), return UNIMPLEMENTED.
func TestUnbuiltFormsReturnUnimplemented(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, sql := range []string{
		"SELECT * FROM completed_events(w)",
		"CREATE TABLE ttl_t (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (roles = ARRAY['app'])",
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.Unimplemented {
			t.Errorf("bind %q: %v, want UNIMPLEMENTED", sql, err)
		}
	}
}

// modeTables returns a catalog of the tables of the tests of the modes of a
// request:
//
//	ta: tn tk_string, k INT64, v INT64, PRIMARY KEY (k), TENANT KEY (tn)
//	tb: tn tk_int64, k INT64, PRIMARY KEY (k), TENANT KEY (tn)
//	s:  k INT64, v INT64, PRIMARY KEY (k), SHARED
//	g:  k INT64, PRIMARY KEY (k)
func modeTables(t *testing.T) tables {
	t.Helper()
	tenantOf := func(name string) types.Type {
		nt := testTenantTypes[name]
		return types.NominalOf(types.NominalTarget{ID: uint64(nt.ID), Schema: catalog.PublicName, Name: name, IsTenant: true}, nt.Base)
	}
	build := func(id catalog.ObjectID, cols []catalog.Column, pk catalog.ColumnID) *catalog.Table {
		tbl := catalog.NewTable(id)
		for _, c := range cols {
			if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{pk}); err != nil {
			t.Fatal(err)
		}
		return tbl
	}
	i64 := types.Of(types.Int64)
	ta := build(20, []catalog.Column{{Name: "tn", Type: tenantOf("tk_string")}, {Name: "k", Type: i64}, {Name: "v", Type: i64}}, 2)
	ta.TenantColumn, ta.TenantType = 1, ids.TenantTypeID(testTenantTypes["tk_string"].ID)
	tb := build(21, []catalog.Column{{Name: "tn", Type: tenantOf("tk_int64")}, {Name: "k", Type: i64}}, 2)
	tb.TenantColumn, tb.TenantType = 1, ids.TenantTypeID(testTenantTypes["tk_int64"].ID)
	s := build(22, []catalog.Column{{Name: "k", Type: i64}, {Name: "v", Type: i64}}, 1)
	s.Shared = true
	g := build(23, []catalog.Column{{Name: "k", Type: i64}}, 1)
	return tables{"ta": ta, "tb": tb, "s": s, "g": g}
}

// A request with a tenant reads and writes the TENANT KEY tables of its
// tenant type and reads the SHARED tables. A request without one reads and
// writes the GLOBAL and SHARED tables. A CROSS TENANT query, which only
// Query without a tenant and without pagination sends, reads the TENANT KEY
// tables of every tenant type and the SHARED tables, at least one TENANT KEY
// table or other target across tenants, and so does a CROSS TENANT
// EXCLUDING FENCED query, which reads no view of the namespace system
// anywhere in it. Each other access fails with INVALID_REQUEST.
func TestTheModesOfARequestDecideTheTablesThatItAccesses(t *testing.T) {
	cat := modeTables(t)
	ofA, err := tenant.Parse(uint64(testTenantTypes["tk_string"].ID), "x", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	bindReq := func(sql string, req Request) reasons.Error {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, req)
		return reasonOf(err)
	}
	none := reasons.Error{}
	for _, c := range []struct {
		sql  string
		req  Request
		want reasons.Error
	}{
		// A request with a tenant.
		{"SELECT * FROM ta", Request{Scope: ScopeOf(ofA), Query: true}, none},
		{"INSERT INTO ta (k, v) VALUES (1, 1)", Request{Scope: ScopeOf(ofA)}, none},
		{"SELECT * FROM ta WHERE k IN (SELECT k FROM s)", Request{Scope: ScopeOf(ofA)}, none},
		{"SELECT * FROM tb", Request{Scope: ScopeOf(ofA), Query: true}, reasons.InvalidRequest},
		{"INSERT INTO tb (k) VALUES (1)", Request{Scope: ScopeOf(ofA)}, reasons.InvalidRequest},
		{"SELECT * FROM ta WHERE k IN (SELECT k FROM tb)", Request{Scope: ScopeOf(ofA)}, reasons.InvalidRequest},
		{"SELECT * FROM g", Request{Scope: ScopeOf(ofA), Query: true}, reasons.InvalidRequest},
		{"UPDATE s SET v = 1", Request{Scope: ScopeOf(ofA)}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM ta", Request{Scope: ScopeOf(ofA), Query: true}, reasons.InvalidRequest},
		// A request without a tenant.
		{"SELECT * FROM g", Request{Query: true}, none},
		{"UPDATE s SET v = 1", Request{}, none},
		{"SELECT * FROM g WHERE k IN (SELECT k FROM s)", Request{}, none},
		{"SELECT * FROM ta", Request{Query: true}, reasons.InvalidRequest},
		{"SELECT * FROM g WHERE k IN (SELECT k FROM tb)", Request{Query: true}, reasons.InvalidRequest},
		{"SELECT * FROM ta", Request{Query: true, Paginated: true}, reasons.InvalidRequest},
		// A CROSS TENANT query.
		{"CROSS TENANT SELECT * FROM ta", Request{Query: true}, none},
		{"CROSS TENANT SELECT a.k FROM ta AS a WHERE a.k IN (SELECT b.k FROM tb AS b)", Request{Query: true}, none},
		{"CROSS TENANT SELECT * FROM ta WHERE k IN (SELECT k FROM s)", Request{Query: true}, none},
		{"EXPLAIN CROSS TENANT SELECT * FROM tb", Request{Query: true}, none},
		{"CROSS TENANT SELECT * FROM ta", Request{}, reasons.InvalidRequest},
		{"EXPLAIN CROSS TENANT SELECT * FROM ta", Request{}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM ta", Request{Query: true, Paginated: true}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM ta WHERE k IN (SELECT k FROM g)", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM s", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT 1", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM ta WHERE k IN (SELECT 1 FROM system.tables)", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT SELECT * FROM system.table_tenants", Request{Query: true}, none},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta", Request{Query: true}, none},
		{"EXPLAIN CROSS TENANT EXCLUDING FENCED SELECT * FROM ta", Request{Query: true}, none},
		{"CROSS TENANT EXCLUDING FENCED SELECT a.k FROM ta AS a WHERE a.k IN (SELECT b.k FROM tb AS b)", Request{Query: true}, none},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta", Request{Scope: ScopeOf(ofA), Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta", Request{}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta", Request{Query: true, Paginated: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM s", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta WHERE k IN (SELECT k FROM g)", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM system.table_tenants", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT WITH v AS (SELECT 1 AS n FROM system.tenant_fences) SELECT k FROM ta WHERE k IN (SELECT n FROM v)", Request{Query: true}, none},
		{"CROSS TENANT SELECT k FROM ta UNION ALL SELECT 1 FROM system.table_tenants", Request{Query: true}, none},
		{"CROSS TENANT SELECT * FROM ta WHERE EXISTS (SELECT 1 FROM system.tenant_fences)", Request{Query: true}, none},
		{"CROSS TENANT EXCLUDING FENCED WITH v AS (SELECT 1 AS n FROM system.tenant_fences) SELECT k FROM ta WHERE k IN (SELECT n FROM v)", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT k FROM ta UNION ALL SELECT 1 FROM system.table_tenants", Request{Query: true}, reasons.InvalidRequest},
		{"CROSS TENANT EXCLUDING FENCED SELECT * FROM ta WHERE EXISTS (SELECT 1 FROM system.tenant_fences)", Request{Query: true}, reasons.InvalidRequest},
	} {
		if got := bindReq(c.sql, c.req); got != c.want {
			t.Errorf("bind %q with %+v: reason %v, want %v", c.sql, c.req, got, c.want)
		}
	}
}

// A correlated subquery of a CROSS TENANT query that reads a TENANT KEY
// table pins the tenant of each such table: a term of the outermost AND of
// its WHERE is <tenant column> = <expression>, where the expression has the
// tenant type of the table and reads no item of the FROM of the subquery.
// A value fixed for the subquery, such as a literal of the tenant type,
// pins it too. Each form of a subquery takes the rule, and so does each
// SELECT part of a UNION. A subquery that reads no TENANT KEY table, and one
// that is not correlated, has no such term. A query of WITH that a
// correlated subquery reads, and that reads a TENANT KEY table, pins the
// tenant in its own WHERE.
func TestACorrelatedSubqueryAcrossTenantsPinsTheTenant(t *testing.T) {
	cat := modeTables(t)
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CROSS TENANT SELECT o.k, (SELECT max(i.v) FROM ta AS i WHERE i.tn = o.tn AND i.k > o.k) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM ta AS i WHERE o.tn = i.tn AND i.k = o.v)", reasons.Error{}},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE o.v IN (SELECT i.k FROM ta AS i WHERE i.tn = o.tn)", reasons.Error{}},
		{"CROSS TENANT SELECT o.k, ARRAY(SELECT i.k FROM ta AS i WHERE i.tn = o.tn ORDER BY i.k) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.tn = o.tn UNION ALL SELECT 1 FROM ta AS j WHERE j.tn = o.tn AND j.k = 1)", reasons.Error{}},
		{"CROSS TENANT SELECT o.k, (SELECT s.v FROM s WHERE s.k = o.k) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE o.k IN (SELECT i.k FROM ta AS i WHERE i.v > 1)", reasons.Error{}},
		{"CROSS TENANT SELECT o.k, (SELECT max(i.v) FROM ta AS i WHERE i.k > o.k) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.tn = o.tn OR i.k = o.k)", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE o.v IN (SELECT i.k FROM ta AS i WHERE i.tn = i.tn AND i.v = o.v)", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k, ARRAY(SELECT i.k FROM ta AS i WHERE i.v = o.v) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.tn = o.tn UNION ALL SELECT 1 FROM ta AS j WHERE j.k = o.k)", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k FROM tb AS o WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.tn = 'x' AND i.k = o.k)", reasons.Error{}},
		// A query of WITH runs again for each run of the subquery that
		// names it, and the conditions of the subquery do not narrow it. So
		// it pins the tenant itself, in its own WHERE.
		{"CROSS TENANT WITH w AS (SELECT * FROM ta) SELECT o.k, (SELECT max(i.v) FROM w AS i WHERE i.k > o.k) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT * FROM ta) SELECT o.k, (SELECT max(i.v) FROM w AS i WHERE i.tn = o.tn AND i.k > o.k) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT * FROM ta), w2 AS (SELECT k FROM w) SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM w2 WHERE w2.k = o.k)", reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT k FROM s UNION ALL SELECT k FROM ta) SELECT o.k FROM ta AS o WHERE EXISTS (SELECT 1 FROM w WHERE w.k = o.k)", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k, (WITH w AS (SELECT * FROM ta) SELECT max(w.v) FROM w WHERE w.tn = o.tn) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT SELECT o.k, (WITH w AS (SELECT * FROM ta AS i WHERE i.tn = o.tn) SELECT max(w.v) FROM w WHERE w.k > o.k) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT SELECT o.k, (WITH w AS (SELECT * FROM ta AS i WHERE i.k = o.k) SELECT max(w.v) FROM w) FROM ta AS o", reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT * FROM s) SELECT o.k, (SELECT max(w.v) FROM w WHERE w.k > o.k) FROM ta AS o", reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT * FROM ta) SELECT o.k FROM ta AS o WHERE o.k IN (SELECT w.k FROM w)", reasons.Error{}},
		{"CROSS TENANT WITH w AS (SELECT * FROM ta AS a WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.k = a.v)) SELECT * FROM w", reasons.InvalidRequest},
		{"CROSS TENANT WITH w AS (SELECT * FROM ta AS a WHERE EXISTS (SELECT 1 FROM ta AS i WHERE i.tn = a.tn AND i.k = a.v)) SELECT * FROM w", reasons.Error{}},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Query: true})
		if got := reasonOf(err); got != c.want {
			t.Errorf("bind %q: %v, want the reason %v", c.sql, err, c.want)
		}
	}
}

// approx_count_distinct takes a value of each type that = compares, also
// JSON, Array, Map, and Struct, and returns INT64. approx_percentile takes
// INT64, UINT64, DECIMAL, and FLOAT64, and returns Nullable(FLOAT64). Its
// quantile is a numeric literal from 0 to 1, as the quantile of percentile:
// another literal fails with VALUE_OUT_OF_RANGE, and another expression with
// TYPE_MISMATCH. Neither takes DISTINCT.
func TestTheSketchAggregatesBind(t *testing.T) {
	var n int
	cat := oneTable{t: tableOf(t, [][2]string{
		{"id", "INT64"}, {"u", "UINT64"}, {"d", "DECIMAL(10, 2)"}, {"f", "FLOAT64"}, {"j", "JSON"},
		{"a", "Array(STRING)"}, {"m", "Map(STRING, INT64)"}, {"s", "Struct(x INT64, y Nullable(STRING))"}, {"b", "BOOL"},
	}), reads: &n}
	q := selectIn(t, "SELECT approx_count_distinct(j) AS j, approx_count_distinct(a) AS a, approx_count_distinct(m) AS m, approx_count_distinct(s) AS s, "+
		"approx_percentile(id, 0.5) AS pi, approx_percentile(u, 0) AS pu, approx_percentile(d, 1) AS pd, approx_percentile(f, 0.99) AS pf FROM t", cat).Query
	if got, want := columnsText(q.Columns), "j:INT64 a:INT64 m:INT64 s:INT64 pi:Nullable(FLOAT64) pu:Nullable(FLOAT64) pd:Nullable(FLOAT64) pf:Nullable(FLOAT64)"; got != want {
		t.Errorf("the columns are %s, want %s", got, want)
	}
	for _, a := range q.Aggregates {
		if !a.Keeps() || !a.Mergeable() {
			t.Errorf("a sketch aggregate Keeps %t and is Mergeable %t, want both", a.Keeps(), a.Mergeable())
		}
	}
	for sql, want := range map[string]reasons.Error{
		"SELECT approx_percentile(f, 1.5) AS v FROM t":                  reasons.ValueOutOfRange,
		"SELECT approx_percentile(f, -0.1) AS v FROM t":                 reasons.ValueOutOfRange,
		"SELECT approx_percentile(f, -0.0) AS v FROM t":                 {},
		"SELECT approx_percentile(f, f) AS v FROM t":                    reasons.TypeMismatch,
		"SELECT approx_percentile(f, $p1) AS v FROM t":                  reasons.TypeMismatch,
		"SELECT approx_percentile(j, 0.5) AS v FROM t":                  reasons.TypeMismatch,
		"SELECT approx_percentile(b, 0.5) AS v FROM t":                  reasons.TypeMismatch,
		"SELECT approx_count_distinct(DISTINCT id) AS v FROM t":         reasons.SqlSyntax,
		"SELECT approx_percentile(DISTINCT f, 0.5) AS v FROM t":         reasons.SqlSyntax,
		"SELECT approx_count_distinct(id) FILTER (WHERE b) AS v FROM t": {},
	} {
		_, err := bindIn(t, sql, cat, cat)
		if got := reasonOf(err); got != want {
			t.Errorf("%s fails with %v, want %v", sql, got, want)
		}
	}
}

// The state of each Mergeable aggregate over values split into parts, which
// merge in any order, has the result and keeps the bytes of the state that
// took all the values. A state with no value keeps no byte. count with
// DISTINCT, sum and avg of FLOAT64, and min and max of a type whose values
// have sizes that vary are not Mergeable.
func TestMergedStatesHaveTheResultOfOneState(t *testing.T) {
	r := rand.New(rand.NewPCG(41, 42))
	for _, c := range []struct {
		typ, sql string
		value    func() types.Value
	}{
		{"INT64", "SELECT count(*) AS a, count(c) AS b, sum(c) AS s, avg(c) AS v, min(c) AS mn, max(c) AS mx, percentile(c, 0.3) AS p, approx_count_distinct(c) AS d, approx_percentile(c, 0.7) AS ap FROM t",
			func() types.Value { return types.Int64Value(r.Int64N(5000) - 2500) }},
		{"DECIMAL(10, 2)", "SELECT sum(c) AS s, avg(c) AS v, min(c) AS mn, max(c) AS mx, approx_count_distinct(c) AS d, approx_percentile(c, 0.5) AS ap FROM t",
			func() types.Value { return types.DecimalValue(decimalOf38(t, strconv.Itoa(r.IntN(100000))+".5")) }},
		{"FLOAT64", "SELECT min(c) AS mn, max(c) AS mx, percentile(c, 0.9) AS p, approx_count_distinct(c) AS d, approx_percentile(c, 0.01) AS ap FROM t",
			func() types.Value { return types.Float64Value(r.NormFloat64() * 1e6) }},
		{"STRING", "SELECT approx_count_distinct(c) AS d FROM t",
			func() types.Value { return types.StringValue(strconv.Itoa(r.IntN(4000))) }},
	} {
		aggs := aggregatesOf(t, c.typ, c.sql)
		values := make([]types.Value, 3000)
		for i := range values {
			values[i] = c.value()
		}
		env := &Env{Work: unlimited{}}
		for _, a := range aggs {
			if !a.Mergeable() {
				t.Fatalf("%s: an aggregate is not Mergeable", c.sql)
			}
			whole := a.Start()
			parts := make([]State, 5)
			for i := range parts {
				parts[i] = a.Start()
			}
			for _, v := range values {
				if err := whole.Add(v, env); err != nil {
					t.Fatal(err)
				}
				if err := parts[r.IntN(len(parts)-1)].Add(v, env); err != nil {
					t.Fatal(err)
				}
			}
			merged := a.Start()
			if merged.KeptBytes() != 0 {
				t.Fatalf("%s: a state with no value keeps %d bytes", c.sql, merged.KeptBytes())
			}
			for _, i := range r.Perm(len(parts)) {
				if err := merged.Merge(&parts[i]); err != nil {
					t.Fatal(err)
				}
			}
			want, werr := whole.Result()
			got, gerr := merged.Result()
			if werr != nil || gerr != nil || !types.Identical(got, want) || merged.KeptBytes() != whole.KeptBytes() {
				t.Fatalf("%s of %s: the merged state gives %v (%v) and keeps %d bytes, want %v (%v) and %d bytes", c.sql, c.typ, got, gerr, merged.KeptBytes(), want, werr, whole.KeptBytes())
			}
		}
	}
	for _, c := range []struct{ typ, sql string }{
		{"INT64", "SELECT count(DISTINCT c) AS d FROM t"},
		{"FLOAT64", "SELECT sum(c) AS s, avg(c) AS v FROM t"},
		{"STRING", "SELECT min(c) AS mn, max(c) AS mx FROM t"},
		{"BYTES", "SELECT min(c) AS mn, max(c) AS mx FROM t"},
	} {
		for _, a := range aggregatesOf(t, c.typ, c.sql) {
			if a.Mergeable() {
				t.Errorf("%s of %s: an aggregate is Mergeable", c.sql, c.typ)
			}
		}
	}
}

// A name that AS gives to an item of a SELECT or of RETURNING follows the
// rule of the names of objects without quotes, and may have uppercase
// letters in quotes. The column keeps the name in quotes as the statement
// writes it, and ORDER BY, GROUP BY, and the query that reads a query of
// WITH name it in quotes, in its case. A name without quotes with uppercase
// letters names no such column. A field of a Struct keeps the rule of the
// names of objects.
func TestAnOutputNameInQuotesKeepsItsCase(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	long := strings.Repeat("A", types.NameMaxBytes)
	for _, q := range []struct {
		sql  string
		want reasons.Error
		cols []string
	}{
		{`SELECT id AS "userId", name AS n_1 FROM t ORDER BY "userId"`, reasons.Error{}, []string{"userId", "n_1"}},
		{`SELECT id AS "_Id9" FROM t`, reasons.Error{}, []string{"_Id9"}},
		{`SELECT id AS "` + long + `" FROM t`, reasons.Error{}, []string{long}},
		{`SELECT name AS "Name", count(*) AS "N" FROM t GROUP BY "Name" ORDER BY "Name"`, reasons.Error{}, []string{"Name", "N"}},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT "userId" FROM w ORDER BY "userId"`, reasons.Error{}, []string{"userId"}},
		{`SELECT id AS "userId" FROM t ORDER BY userid`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT userid FROM w`, reasons.ObjectNotFound, nil},
		{`SELECT DISTINCT id AS "userId" FROM t ORDER BY "userId"`, reasons.Error{}, []string{"userId"}},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT w."userId" FROM w`, reasons.Error{}, []string{"userId"}},
		{`SELECT id AS n FROM t ORDER BY "n"`, reasons.Error{}, []string{"n"}},
		{`SELECT id AS "userId" FROM t ORDER BY userId`, reasons.ObjectNotFound, nil},
		{`SELECT name AS "Name", count(*) AS "N" FROM t GROUP BY Name`, reasons.ObjectNotFound, nil},
		{`SELECT name AS "Name", count(*) AS "N" FROM t GROUP BY "Name" ORDER BY Name`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT userId FROM w ORDER BY userId`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT "userId" FROM w ORDER BY userId`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT w.userId FROM w`, reasons.ObjectNotFound, nil},
		{`SELECT DISTINCT id AS "userId" FROM t ORDER BY userId`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT "userId" + 1, count(*) FROM w GROUP BY "userId" + 1 HAVING "userId" + 1 > 0 ORDER BY "userId" + 1`, reasons.Error{}, []string{"", ""}},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT w."userId" + 1 FROM w GROUP BY w."userId" + 1`, reasons.Error{}, []string{""}},
		{`SELECT "id" + 1, count(*) FROM t GROUP BY "id" + 1 HAVING id + 1 > 0 ORDER BY id + 1`, reasons.Error{}, []string{"", ""}},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT userId + 1, count(*) FROM w GROUP BY "userId" + 1`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT count(*) FROM w GROUP BY "userId" + 1 HAVING userId + 1 > 0`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT count(*) FROM w GROUP BY "userId" + 1 ORDER BY userId + 1`, reasons.ObjectNotFound, nil},
		{`WITH w AS (SELECT id AS "userId" FROM t) SELECT w.userId + 1 FROM w GROUP BY w."userId" + 1`, reasons.ObjectNotFound, nil},
		{`SELECT id AS userId FROM t`, reasons.InvalidValue, nil},
		{`SELECT id AS "` + long + `A" FROM t`, reasons.InvalidValue, nil},
		{`SELECT id AS "1a" FROM t`, reasons.InvalidValue, nil},
		{`SELECT id AS "user-id" FROM t`, reasons.InvalidValue, nil},
		{`SELECT id AS "üser" FROM t`, reasons.InvalidValue, nil},
		{`SELECT (SELECT id AS "userId", name FROM t LIMIT 1)`, reasons.InvalidValue, nil},
		{`SELECT (SELECT id AS "userid", name FROM t LIMIT 1)`, reasons.Error{}, []string{""}},
	} {
		s, err := bindIn(t, q.sql, c, c)
		if got := reasonOf(err); got != q.want || (err == nil) != (q.want == reasons.Error{}) {
			t.Errorf("bind %q: %v, want the reason %v", q.sql, err, q.want)
			continue
		}
		if err != nil {
			continue
		}
		var got []string
		for _, col := range s.(*Select).Columns {
			got = append(got, col.Name)
		}
		if !slices.Equal(got, q.cols) {
			t.Errorf("bind %q: the columns %q, want %q", q.sql, got, q.cols)
		}
	}
	for sql, want := range map[string]reasons.Error{
		`INSERT INTO t (id, name) VALUES (1, 'a') RETURNING id AS "userId", name`: {},
		`DELETE FROM t WHERE id = 1 RETURNING id AS "userId"`:                     {},
		`DELETE FROM t WHERE id = 1 RETURNING id AS userId`:                       reasons.InvalidValue,
	} {
		s, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want || (err == nil) != (want == reasons.Error{}) {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
			continue
		}
		if err != nil {
			continue
		}
		var cols []Column
		switch s := s.(type) {
		case *Insert:
			cols = s.Columns
		case *Delete:
			cols = s.Columns
		}
		if len(cols) == 0 || cols[0].Name != "userId" {
			t.Errorf("bind %q: the columns of RETURNING %v, want userId first", sql, cols)
		}
	}
}

// UPDATE and DELETE take AS <alias>, ORDER BY, and LIMIT. With an alias,
// the statement reads the columns of its row by the alias, also from a
// subquery that reads the same table, and not by the name of the table.
// ORDER BY reads the row of the table, calls no aggregate function, and is
// no ORDER BY SWITCH. LIMIT takes an INT64 that reads no column.
func TestUpdateAndDeleteBindAliasOrderAndLimit(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for sql, want := range map[string]reasons.Error{
		"UPDATE t AS u SET name = (SELECT max(name) FROM t WHERE t.id < u.id) WHERE u.id > 1 RETURNING u.id": {},
		"DELETE FROM t AS d WHERE d.id IN (SELECT id FROM t WHERE t.id = d.id) ORDER BY d.name DESC LIMIT 1": {},
		"UPDATE t SET name = 'x' ORDER BY name NULLS FIRST, id DESC LIMIT $n":                                {},
		"DELETE FROM t ORDER BY lower(name) LIMIT 0":                                                         {},
		"UPDATE t AS u SET name = 'x' WHERE t.id = 1":                                                        reasons.ObjectNotFound,
		"DELETE FROM t AS d RETURNING t.id":                                                                  reasons.ObjectNotFound,
		"UPDATE t SET name = 'x' ORDER BY count(*)":                                                          reasons.InvalidRequest,
		"DELETE FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END":                                              reasons.InvalidRequest,
		"DELETE FROM t ORDER BY nope":                                                                        reasons.ObjectNotFound,
		"DELETE FROM t LIMIT 'a'":                                                                            reasons.TypeMismatch,
		"UPDATE t SET name = 'x' LIMIT id":                                                                   reasons.ObjectNotFound,
	} {
		s, err := bindIn(t, sql, c, c)
		if got := reasonOf(err); got != want || (err == nil) != (want == reasons.Error{}) {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
			continue
		}
		if err != nil {
			continue
		}
		var tb Table
		var rows Rows
		switch s := s.(type) {
		case *Update:
			tb, rows = s.Table, s.Rows
		case *Delete:
			tb, rows = s.Table, s.Rows
		}
		if want := map[bool]string{false: "t", true: sql[strings.Index(sql, " AS ")+4:][:1]}[strings.Contains(sql, " AS ")]; tb.As != want {
			t.Errorf("bind %q: the table has the name %q, want %q", sql, tb.As, want)
		}
		if strings.Contains(sql, "ORDER BY") != (len(rows.Order) > 0) || strings.Contains(sql, "LIMIT") != (rows.Limit != nil) {
			t.Errorf("bind %q: ORDER BY %v and LIMIT %v", sql, rows.Order, rows.Limit)
		}
	}
}
