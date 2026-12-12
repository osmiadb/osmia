package bind

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

// oneTable is a catalog with the namespace public and its table t alone.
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
	}
	return catalog.NameTarget{}, false, nil
}

func (c oneTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	*c.reads++
	if id == c.t.ID {
		return c.t, true, nil
	}
	return nil, false, nil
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
	b, err := bindInBound(t, "SELECT id FROM t WHERE name = ?", c, c)
	if err != nil {
		t.Fatalf("bind WHERE name = ?: %v", err)
	}
	if len(b.Params) != 1 || b.Params[0].Type.String() != "Nullable(STRING)" || b.Params[0].Exact {
		t.Errorf("inferred params = %+v, want [Nullable(STRING) exact=false]", b.Params)
	}
	if _, err := bindIn(t, "SELECT ?", c, c); reasonOf(err) != reasons.TypeMismatch {
		t.Errorf("bind SELECT ?: %v, want TYPE_MISMATCH", err)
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
			if tb.Tenant != (tenant.ID{}) || tb.Name != "public.t" || tb.Schema != "public" || tb.Object != "t" {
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

// The tenant ID of PURGE TENANT takes a STRING or an INT64 that reads no
// column, or a NULL, which fails when the statement runs. PURGE TENANT in a
// transaction without a tenant ID fails with INVALID_REQUEST.
func TestTheTenantIDOfPurgeIsAStringOrAnInt64(t *testing.T) {
	tn, err := tenant.Parse("tenant_42", "test")
	if err != nil {
		t.Fatal(err)
	}
	var n int
	for _, c := range []struct {
		sql   string
		table *catalog.Table
		tn    tenant.ID
		want  reasons.Error
	}{
		{sql: "PURGE TENANT 'tenant_42'", table: items(t), tn: tn},
		{sql: "PURGE TENANT 7", table: items(t), tn: tn},
		{sql: "PURGE TENANT ?", table: items(t), tn: tn},
		{sql: "PURGE TENANT FALSE", table: items(t), tn: tn, want: reasons.TypeMismatch},
		{sql: "PURGE TENANT 'tenant_42'", table: items(t), want: reasons.InvalidRequest},
	} {
		cat := oneTable{t: c.table, reads: &n}
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		b, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Tenant: c.tn})
		if reasonOf(err) != c.want || (err == nil) != (c.want == reasons.Error{}) {
			t.Errorf("bind %q (tenant %q): %v, want the reason %v", c.sql, c.tn, err, c.want)
			continue
		}
		if err != nil {
			continue
		}
		if b.Statement.(*PurgeTenant).Tenant == nil {
			t.Errorf("bind %q has no tenant ID", c.sql)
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
	for _, c := range []catalog.Column{{Name: "tn", Type: types.Of(types.String)}, {Name: "id", Type: types.Of(types.Int64)}} {
		if _, err := tenanted.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tenanted.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tenanted.TenantColumn = 1
	cat := tables{"shared": shared, "tn": tenanted}
	tn, err := tenant.Parse("a", "test")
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
			if got := bindReq(sql, Request{Tenant: tn, Query: query}); got != reasons.InvalidRequest {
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
		"PURGE TENANT 'a'",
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
		"SELECT * FROM shared WHERE id IN (SELECT id FROM tn)",
		"EXPLAIN SELECT * FROM tn",
		"EXPLAIN SELECT * FROM system.table_tenants",
	} {
		if got := bindReq(sql, Request{Query: true}); got != (reasons.Error{}) {
			t.Errorf("no-tenant Query bind %q: reason %v, want success", sql, got)
		}
	}

	for _, sql := range []string{
		"EXPLAIN INSERT INTO tn (tn, id) VALUES ('a', 1)",
		"EXPLAIN INSERT INTO shared (id, name) SELECT id, tn FROM tn",
		"EXPLAIN UPDATE tn SET id = 2",
		"EXPLAIN DELETE FROM tn",
		"EXPLAIN TRUNCATE TABLE tn",
		"EXPLAIN PURGE TENANT 'a'",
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

// Typed CREATE STREAM, column/constraint ALTER STREAM actions, and typed EMIT
// return UNIMPLEMENTED until their execution support is built.
func TestTypedStreamFormsReturnUnimplementedUntilBuilt(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, sql := range []string{
		"CREATE STREAM s (id INT64, CHECK (id >= 0)) WITH (retention = 'LIMITS')",
		"CREATE STREAM s WITH (retention = 'WORKQUEUE')",
		"ALTER STREAM s ADD COLUMN note Nullable(STRING)",
		"ALTER STREAM s RENAME TO s2",
		"EMIT INTO s (id) VALUES (1)",
		"EMIT INTO s",
		"CREATE APPEND ONLY TABLE f (at TIMESTAMP, eid UUID, uid UUID, TIME KEY (at), DEDUP KEY (eid), SUBJECT KEY (uid))",
		"SELECT count(*) FILTER (WHERE id > 0) FROM t",
		"SELECT date_trunc('day', created_at) AS d, count(*) FROM t GROUP BY d FILL FROM ? TO ? STEP '1 day'",
		"SELECT id FROM t WHERE id = $id",
		"SELECT id FROM t WHERE OPTIONAL (id = ?)",
		"UPDATE t SET OPTIONAL id = 1 WHERE id = 1",
		"SELECT id FROM t ORDER BY SWITCH $sort WHEN 'a' THEN id ASC END",
		"CREATE TENANT TYPE tenant_id AS STRING",
		"EMIT ASYNC INTO s (id) VALUES (1)",
		"PURGE TENANT",
		"PURGE TENANT FORCE",
		"CREATE TABLE e_lnk (id INT64, PRIMARY KEY (id), LINK p (id) TO t ENFORCED)",
		"CREATE APPEND ONLY TABLE ao_lnk (ts TIMESTAMP, id INT64, TIME INDEX (ts), LINK p (id) TO t ENFORCED)",
		"ALTER TABLE t ADD LINK p (id) TO t ENFORCED",
		"ACK ON w 'r'",
		"NAK ON w 'r'",
		"TERM ON w 'r'",
		"CANCEL ON s RECEIPT 'r'",
		"CANCEL ON s NAMED 'n'",
		"SELECT * FROM unsettled_events(w)",
		"SELECT * FROM completed_events(w)",
		"CREATE TABLE tr_t (tn STRING, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE TABLE tr_sh (id INT64, PRIMARY KEY (id)) SHARED",
		"CROSS TENANT SELECT * FROM t",
		"CROSS TENANT EXCLUDING FENCED SELECT * FROM t",
		"EXPLAIN CROSS TENANT SELECT * FROM t",
		"EXPLAIN CROSS TENANT EXCLUDING FENCED SELECT * FROM t",
		"CREATE TABLE ttl_t (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))",
		"CREATE APPEND ONLY TABLE ao_with (ts TIMESTAMP, TIME INDEX (ts)) WITH (max_age = '180 days')",
		"CREATE TRAIL audit_events (ts TIMESTAMP, TIME KEY (ts)) WITH (max_age = '180 days')",
		"ALTER TRAIL audit_events SET (max_age = '30 days')",
		"ALTER TRAIL audit_events ADD COLUMN note Nullable(STRING)",
		"DROP TRAIL audit_events",
		"TRUNCATE TRAIL audit_events",
		"ALTER TABLE t SET (max_age = '30 days')",
		"CREATE CONSUMER c2 ON s START AT EARLIEST",
		"CREATE CONSUMER c3 ON s WITH (ack_wait = '30 seconds')",
		"REDRIVE FROM dead_letters(w) AS d WHERE d.redrive_count = 0 LIMIT 5",
		"DELETE FROM dead_letters(w) AS d WHERE d.redrive_count = 0 LIMIT 5",
		"INSERT INTO dead_letters(w) (id) VALUES (1)",
		"CREATE TOKEN ISSUER company_auth FOR 'https://auth.example.com' WITH (roles = ARRAY['app'])",
	} {
		if _, err := bindIn(t, sql, c, c); reasonOf(err) != reasons.Unimplemented {
			t.Errorf("bind %q: %v, want UNIMPLEMENTED", sql, err)
		}
	}
}
