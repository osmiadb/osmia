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

func sharedCatalog(t *testing.T) multiTable {
	t.Helper()
	// Shared standard table: public.plans (id INT64, name STRING, SHARED)
	plans := catalog.NewTable(20)
	idCol, _ := plans.AddColumn("id", types.Of(types.Int64))
	_, _ = plans.AddColumn("name", types.Of(types.String))
	_ = plans.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol})
	plans.Shared = true

	// Non-SHARED non-tenant table: public.secrets (id INT64, val STRING)
	secrets := catalog.NewTable(21)
	sid, _ := secrets.AddColumn("id", types.Of(types.Int64))
	_, _ = secrets.AddColumn("val", types.Of(types.String))
	_ = secrets.SetPrimaryKey("_pkey", []catalog.ColumnID{sid})

	// Shared table with LINK to secrets: public.shared_ref (id INT64, sec_id INT64, LINK sec (sec_id) REFERENCES secrets, SHARED)
	sharedRef := catalog.NewTable(22)
	rid, _ := sharedRef.AddColumn("id", types.Of(types.Int64))
	secCol, _ := sharedRef.AddColumn("sec_id", types.Of(types.Int64))
	_ = sharedRef.SetPrimaryKey("_pkey", []catalog.ColumnID{rid})
	_, _ = sharedRef.AddLink(catalog.Link{Name: "sec", Columns: []catalog.ColumnID{secCol}, TargetTable: secrets.ID, TargetSchema: catalog.PublicName, TargetName: "secrets", Enforced: true})
	sharedRef.Shared = true

	// Tenant table: public.invoices (tn tk_string, id INT64, plan_id INT64) TENANT KEY (tn)
	invoices := catalog.NewTable(23)
	tk := testTenantTypes["tk_string"]
	tnCol, _ := invoices.AddColumn("tn", types.NominalOf(types.NominalTarget{ID: uint64(tk.ID), Schema: catalog.PublicName, Name: "tk_string", IsTenant: true}, tk.Base))
	iid, _ := invoices.AddColumn("id", types.Of(types.Int64))
	_, _ = invoices.AddColumn("plan_id", types.Of(types.Int64))
	_ = invoices.SetPrimaryKey("_pkey", []catalog.ColumnID{iid})
	invoices.TenantColumn, invoices.TenantType = tnCol, ids.TenantTypeID(tk.ID)

	return multiTable{
		byName: map[string]*catalog.Table{
			"plans":      plans,
			"secrets":    secrets,
			"shared_ref": sharedRef,
			"invoices":   invoices,
		},
		byID: map[catalog.ObjectID]*catalog.Table{
			plans.ID:     plans,
			secrets.ID:   secrets,
			sharedRef.ID: sharedRef,
			invoices.ID:  invoices,
		},
	}
}

type multiTable struct {
	byName map[string]*catalog.Table
	byID   map[catalog.ObjectID]*catalog.Table
}

func (m multiTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns == catalog.PublicID {
		if tbl, ok := m.byName[name]; ok {
			return catalog.NameTarget{Kind: catalog.KindTable, ID: tbl.ID}, true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (m multiTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if tbl, ok := m.byID[id]; ok {
		return tbl, true, nil
	}
	return nil, false, nil
}

// The trailing scope clause gives the scope of the table: SHARED,
// TENANT KEY (<column>), or neither.
func TestBindCreateTableScope(t *testing.T) {
	cat := tables{}
	for _, c := range []struct {
		sql  string
		want catalog.TableScope
	}{
		{"CREATE TABLE flags (id INT64, enabled BOOL, PRIMARY KEY (id)) SHARED", catalog.ScopeShared},
		{"CREATE TABLE ledger (id INT64, PRIMARY KEY (id))", catalog.ScopeGlobal},
		{"CREATE TABLE orders (tn tk_uuid, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)", catalog.ScopeTenant},
	} {
		st, err := bindIn(t, c.sql, cat, cat)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		def := st.(*CreateTable).Def
		if got := def.Scope(); got != c.want {
			t.Errorf("%s: the scope %d, want %d", c.sql, got, c.want)
		}
		if c.want == catalog.ScopeTenant && def.TenantType != ids.TenantTypeID(testTenantTypes["tk_uuid"].ID) {
			t.Errorf("%s: the tenant type %d, want %d", c.sql, def.TenantType, testTenantTypes["tk_uuid"].ID)
		}
	}
}

func TestBindSharedTableTenantedAccessRules(t *testing.T) {
	cat := sharedCatalog(t)
	tn, err := tenant.Parse(typestest.TenantTypeID, "acme", "the tenant ID")
	if err != nil {
		t.Fatalf("tenant.Parse: %v", err)
	}

	bindReq := func(sql string, query, paginated bool) error {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("Parse(%q): %v", sql, perr)
		}
		_, err := Bind(p, Catalog{Uses: cat, Reads: cat, Snapshot: cat}, Request{
			Scope:     ScopeOf(tn),
			Query:     query,
			Paginated: paginated,
		})
		return err
	}

	// Tenanted reads of SHARED tables (Query, Tx, paginated, subqueries, DML reading SHARED) succeed.
	for _, tc := range []struct {
		sql       string
		query     bool
		paginated bool
	}{
		{"SELECT id, name FROM plans WHERE id = 1", true, false},
		{"SELECT id, name FROM plans ORDER BY id", true, true},
		{"SELECT id, name FROM plans WHERE id = 1", false, false},
		{"SELECT id, name FROM plans ORDER BY id", false, true},
		{"SELECT id FROM invoices WHERE plan_id IN (SELECT id FROM plans)", false, false},
		{"SELECT id, (SELECT name FROM plans WHERE id = invoices.plan_id) FROM invoices", true, false},
		{"INSERT INTO invoices (id, plan_id) SELECT 1, id FROM plans WHERE id = 1", false, false},
		{"UPDATE invoices SET plan_id = (SELECT id FROM plans WHERE id = 2) WHERE id = 1", false, false},
		{"DELETE FROM invoices WHERE plan_id IN (SELECT id FROM plans WHERE name = 'old')", false, false},
		{"EXPLAIN SELECT id, name FROM plans", false, false},
	} {
		if err := bindReq(tc.sql, tc.query, tc.paginated); err != nil {
			t.Errorf("tenanted bind %q (query=%v, paginated=%v) = %v, want nil", tc.sql, tc.query, tc.paginated, err)
		}
	}

	// Tenanted writes / TRUNCATE on SHARED tables fail with INVALID_REQUEST.
	for _, sql := range []string{
		"INSERT INTO plans (id, name) VALUES (1, 'pro')",
		"UPDATE plans SET name = 'pro' WHERE id = 1",
		"DELETE FROM plans WHERE id = 1",
		"TRUNCATE TABLE plans",
		"EXPLAIN INSERT INTO plans (id, name) VALUES (1, 'pro')",
		"EXPLAIN UPDATE plans SET name = 'pro' WHERE id = 1",
		"EXPLAIN DELETE FROM plans WHERE id = 1",
		"EXPLAIN TRUNCATE TABLE plans",
	} {
		if err := bindReq(sql, false, false); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("tenanted write %q = %v, want INVALID_REQUEST", sql, err)
		}
	}

	// Tenanted reads, writes, and LINK path hops into non-SHARED non-tenant tables fail with INVALID_REQUEST.
	for _, tc := range []struct {
		sql   string
		query bool
	}{
		{"SELECT id, val FROM secrets", true},
		{"SELECT id, val FROM secrets", false},
		{"INSERT INTO secrets (id, val) VALUES (1, 'x')", false},
		{"UPDATE secrets SET val = 'y' WHERE id = 1", false},
		{"DELETE FROM secrets WHERE id = 1", false},
		{"TRUNCATE TABLE secrets", false},
		{"SELECT r.sec.val FROM shared_ref AS r", true},
		{"SELECT r.sec.val FROM shared_ref AS r", false},
		{"SELECT r.sec.id FROM shared_ref AS r", true},
		{"SELECT r.sec.(id, val) FROM shared_ref AS r", true},
	} {
		if err := bindReq(tc.sql, tc.query, false); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("tenanted non-SHARED %q (query=%v) = %v, want INVALID_REQUEST", tc.sql, tc.query, err)
		}
	}
}

// ON ROW ERROR SKIP binds on an INSERT whose input rows have positions:
// VALUES, and a standalone SELECT from unnest of a parameter. On another
// INSERT ... SELECT, it fails with INVALID_REQUEST. A literal of a row of
// VALUES without a value of its type fails the row with ON ROW ERROR SKIP,
// and the statement without it.
func TestOnRowErrorSkipNeedsInputRowsWithPositions(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"INSERT INTO t (id) VALUES (1) ON ROW ERROR SKIP", reasons.Error{}},
		{"INSERT INTO t (id, name) VALUES (1, 'a'), (2, 'b') ON ROW ERROR SKIP RETURNING id", reasons.Error{}},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) ON ROW ERROR SKIP", reasons.Error{}},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) ON CONFLICT (id) DO UPDATE SET name = 'x' ON ROW ERROR SKIP", reasons.Error{}},
		{"INSERT INTO t (id, name) VALUES (1, CAST('9999999999999999999999' AS STRING)), (99999999999999999999, 'b') ON ROW ERROR SKIP", reasons.Error{}},
		{"INSERT INTO t (id) VALUES (99999999999999999999)", reasons.ValueOutOfRange},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) WHERE u.id > 0 ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) ORDER BY u.id ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) LIMIT 1 ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT DISTINCT u.id FROM unnest($rows) AS u(id INT64) ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT max(u.id) FROM unnest($rows) AS u(id INT64) ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) GROUP BY u.id ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($a) AS u(id INT64) UNION ALL SELECT v.id FROM unnest($b) AS v(id INT64) ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) WITH w AS (SELECT 1 AS id) SELECT u.id FROM unnest($rows) AS u(id INT64) ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"INSERT INTO t (id) SELECT id + 100 FROM t ON ROW ERROR SKIP", reasons.InvalidRequest},
	} {
		s, err := bindIn(t, tc.sql, c, c)
		if reasonOf(err) != tc.want {
			t.Errorf("bind %q = %v, want %v", tc.sql, err, tc.want)
			continue
		}
		if err == nil && strings.Contains(tc.sql, "SKIP") && !s.(*Insert).OnRowErrorSkip {
			t.Errorf("bind %q: OnRowErrorSkip is false", tc.sql)
		}
	}
}

// Each input row of an INSERT ... VALUES and of an INSERT ... SELECT from a
// standalone unnest has a position. An error of a row names it by rowIndex
// with two or more rows of VALUES, and with the unnest. An INSERT ... SELECT
// from a table has no position of an input row.
func TestTheInputRowsOfAnInsertHavePositions(t *testing.T) {
	var n int
	c := oneTable{t: items(t), reads: &n}
	for _, tc := range []struct {
		sql                         string
		rowIndexed, errorRowIndexed bool
	}{
		{"INSERT INTO t (id) VALUES (1)", true, false},
		{"INSERT INTO t (id) VALUES (1), (2)", true, true},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64)", true, true},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) WHERE u.id > 0", false, false},
		{"INSERT INTO t (id) SELECT id + 100 FROM t", false, false},
		{"INSERT INTO t (id) SELECT u.id FROM unnest($rows) AS u(id INT64) ORDER BY u.id", false, false},
		{"INSERT INTO t (id) SELECT max(u.id) FROM unnest($rows) AS u(id INT64)", false, false},
	} {
		s, err := bindIn(t, tc.sql, c, c)
		if err != nil {
			t.Errorf("bind %q: %v", tc.sql, err)
			continue
		}
		if ins := s.(*Insert); ins.RowIndexed != tc.rowIndexed || ins.ErrorRowIndexed != tc.errorRowIndexed {
			t.Errorf("%q: row-indexed %v, error row-indexed %v, want %v and %v", tc.sql, ins.RowIndexed, ins.ErrorRowIndexed, tc.rowIndexed, tc.errorRowIndexed)
		}
	}
}
