package bind

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func bindTTLSQL(t *testing.T, sql string, cat catalog.Reader) (Bound, error) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return Bind(parsed, Catalog{Uses: cat, Reads: cat, Snapshot: cat}, Request{})
}

func bindTTLAlterSQL(t *testing.T, sql string, cat, snapshot catalog.Reader) (Bound, error) {
	t.Helper()
	parsed, err := syntax.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	return Bind(parsed, Catalog{Uses: cat, Reads: cat, Snapshot: snapshot}, Request{})
}

type ttlSchema struct {
	t    *testing.T
	tabs tables
	next catalog.ObjectID
}

func newTTLSchema(t *testing.T, ddl ...string) *ttlSchema {
	t.Helper()
	s := &ttlSchema{t: t, tabs: tables{}, next: 100}
	for _, sql := range ddl {
		s.create(sql)
	}
	return s
}

func (s *ttlSchema) create(sql string) *catalog.Table {
	s.t.Helper()
	b, err := bindTTLSQL(s.t, sql, s.tabs)
	if err != nil {
		s.t.Fatalf("create %q: %v", sql, err)
	}
	c := b.Statement.(*CreateTable)
	c.Def.SetID(s.next)
	s.next++
	for _, lnk := range c.Def.Links {
		if lnk.TargetTable != c.Def.ID {
			target := s.byID(lnk.TargetTable)
			target.AddIncomingTableLink(catalog.IncomingTableLink{
				ChildKind:    catalog.KindTable,
				Table:        c.Def.ID,
				Link:         lnk.ID,
				TableName:    c.Full,
				LinkName:     lnk.Name,
				Enforced:     lnk.Enforced,
				TargetUnique: lnk.TargetUnique,
			})
		}
	}
	s.tabs[c.Name] = c.Def
	return c.Def
}

func (s *ttlSchema) byID(id catalog.ObjectID) *catalog.Table {
	for _, tbl := range s.tabs {
		if tbl.ID == id {
			return tbl
		}
	}
	s.t.Fatalf("table %d not found", id)
	return nil
}

func (s *ttlSchema) alter(sql string) (*AlterTable, error) {
	s.t.Helper()
	b, err := bindTTLAlterSQL(s.t, sql, s.tabs, s.tabs)
	if err != nil {
		return nil, err
	}
	return b.Statement.(*AlterTable), nil
}

func (s *ttlSchema) apply(sql string) *AlterTable {
	s.t.Helper()
	a, err := s.alter(sql)
	if err != nil {
		s.t.Fatalf("apply %q: %v", sql, err)
	}
	for _, p := range a.Peers {
		_, short := catalog.SplitName(p.Name)
		s.tabs[short] = p.Def
	}
	_, short := catalog.SplitName(a.Full)
	s.tabs[short] = a.Def
	return a
}

// Public Bind accepts all valid row and column TTL DDL forms.
func TestPublicTTLDDLBinds(t *testing.T) {
	s := newTTLSchema(t, "CREATE TABLE base (id INT64, at TIMESTAMP, memo Nullable(STRING), PRIMARY KEY (id))")
	for _, sql := range []string{
		"CREATE TABLE t1 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at))",
		"CREATE TABLE t2 (id INT64, at TIMESTAMP, memo Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id))",
		"ALTER TABLE base SET TTL (at)",
		"ALTER TABLE base DROP TTL",
		"ALTER TABLE base ALTER COLUMN memo SET TTL (at) SET NULL",
		"ALTER TABLE base ALTER COLUMN memo DROP TTL",
		"ALTER TABLE base ADD COLUMN note Nullable(STRING) TTL (at) SET NULL",
	} {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		if _, err := Bind(parsed, Catalog{Uses: s.tabs, Reads: s.tabs, Snapshot: s.tabs}, Request{}); err != nil {
			t.Errorf("Bind(%q) = %v, want nil", sql, err)
		}
	}
}

func TestTTLBindLinksAllThreeKindsAndSelectPrivileges(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	tsType := types.NominalOf(types.NominalTarget{ID: 77, Schema: "public", Name: "exp_ts"}, types.Of(types.Timestamp))
	pc.add(catalog.PublicID, "exp_ts", &catalog.NominalType{ID: 77, Base: types.Of(types.Timestamp)})

	// SHARED plan table with nullable interval and timestamp.
	plans := catalog.NewTable(40)
	pcid, _ := plans.AddColumn("code", types.Of(types.String))
	_, _ = plans.AddColumn("history_for", types.Of(types.Interval))
	_, _ = plans.AddColumn("exp_at", tsType)
	plans.Shared = true
	_ = plans.SetPrimaryKey("_pkey", []catalog.ColumnID{pcid})
	pc.add(catalog.PublicID, "plans", plans)

	// workspaces: tenant table with default LINK to SHARED plans.
	ws := catalog.NewTable(41)
	wsID, _ := ws.AddColumn("id", types.Of(types.Int64))
	wsPlan, _ := ws.AddColumn("plan_code", types.Of(types.String))
	_, _ = ws.AddColumn("custom_for", types.Of(types.Interval))
	_, _ = ws.AddColumn("override", types.Of(types.Bool))
	_ = ws.SetPrimaryKey("_pkey", []catalog.ColumnID{wsID})
	wsPlanLnk, _ := ws.AddLink(catalog.NewLink(vn(t, "link", "plan"), []catalog.ColumnID{wsPlan}, plans.ID, pub, vn(t, "table", "plans"), false, 0))
	pc.add(catalog.PublicID, "workspaces", ws)

	// enf_parent: target of ENFORCED link (no row TTL).
	ep := catalog.NewTable(42)
	epID, _ := ep.AddColumn("id", types.Of(types.Int64))
	_, _ = ep.AddColumn("exp_at", types.Of(types.Timestamp))
	_ = ep.SetPrimaryKey("_pkey", []catalog.ColumnID{epID})
	pc.add(catalog.PublicID, "enf_parent", ep)

	// 2-hop expression: default LINK -> SHARED table + ENFORCED link + nominal TIMESTAMP.
	sql := `CREATE TABLE public.usage (
		id INT64,
		ws_id INT64,
		ep_id INT64,
		received_at TIMESTAMP,
		raw_body Nullable(STRING) TTL (received_at + INTERVAL '1 day') SET NULL,
		tags Array(STRING) TTL (ep.exp_at) SET ARRAY[],
		PRIMARY KEY (id),
		LINK workspace (ws_id) TO public.workspaces,
		INDEX (ep_id),
		LINK ep (ep_id) TO public.enf_parent ENFORCED,
		TTL (received_at + CASE WHEN workspace.override THEN workspace.custom_for ELSE workspace.plan.history_for END)
	)`
	b, err := bindTTLSQL(t, sql, pc)
	if err != nil {
		t.Fatalf("bind 2-hop TTL: %v", err)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "workspaces"))) {
		t.Errorf("missing SELECT on public.workspaces: %+v", b.Privileges)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "plans"))) {
		t.Errorf("missing SELECT on public.plans: %+v", b.Privileges)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "enf_parent"))) {
		t.Errorf("missing SELECT on public.enf_parent: %+v", b.Privileges)
	}
	tbl := b.Statement.(*CreateTable).Def
	tbl.SetID(50)
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	rowSpec, ok := tbl.RowTTL.Get()
	if !ok {
		t.Fatal("missing RowTTL")
	}
	// Verify intermediate hop has TargetColumn = None and leaf hop has Some(history_for).
	var sawMid, sawLeaf bool
	for _, r := range rowSpec.LinkedRefs {
		if r.OwnerTable == ws.ID && r.Link == wsPlanLnk && r.TargetTable == plans.ID {
			if cid, has := r.TargetColumn.Get(); has && cid == 2 {
				sawLeaf = true
			}
		}
		if r.OwnerTable == 50 && r.TargetTable == ws.ID && !r.TargetColumn.IsSome() {
			sawMid = true
		}
	}
	if !sawMid || !sawLeaf {
		t.Fatalf("unexpected 2-hop LinkedRefs: %+v", rowSpec.LinkedRefs)
	}

	// Cross-schema link target records SELECT even when the TTL expression fails TYPE_MISMATCH.
	b, err = bindTTLSQL(t, "CREATE TABLE public.bad_ts (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id), TTL (p.label))", pc)
	wantError(t, "p.label TYPE_MISMATCH", err, reasons.TypeMismatch, nil)
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(oth, vn(t, "table", "parent"))) {
		t.Errorf("missing SELECT on other.parent after TYPE_MISMATCH: %+v", b.Privileges)
	}

	// ALTER TABLE SET TTL also records SELECT on every traversed link target via the bound TTL expression.
	pc.add(catalog.PublicID, "usage", tbl)
	b, err = bindTTLAlterSQL(t, "ALTER TABLE public.usage SET TTL (received_at + workspace.plan.history_for)", pc, pc)
	if err != nil {
		t.Fatalf("ALTER TABLE SET TTL 2-hop: %v", err)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "workspaces"))) {
		t.Errorf("ALTER TABLE SET TTL missing SELECT on public.workspaces: %+v", b.Privileges)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "plans"))) {
		t.Errorf("ALTER TABLE SET TTL missing SELECT on public.plans: %+v", b.Privileges)
	}

	// ALTER COLUMN SET TTL and ADD COLUMN ... TTL also record SELECT on every traversed link target.
	b, err = bindTTLAlterSQL(t, "ALTER TABLE public.usage ALTER COLUMN raw_body SET TTL (received_at + workspace.plan.history_for) SET NULL", pc, pc)
	if err != nil {
		t.Fatalf("ALTER COLUMN SET TTL 2-hop: %v", err)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "workspaces"))) {
		t.Errorf("ALTER COLUMN SET TTL missing SELECT on public.workspaces: %+v", b.Privileges)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "plans"))) {
		t.Errorf("ALTER COLUMN SET TTL missing SELECT on public.plans: %+v", b.Privileges)
	}

	b, err = bindTTLAlterSQL(t, "ALTER TABLE public.usage ADD COLUMN extra Nullable(STRING) TTL (received_at + workspace.plan.history_for) SET NULL", pc, pc)
	if err != nil {
		t.Fatalf("ADD COLUMN TTL 2-hop: %v", err)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "workspaces"))) {
		t.Errorf("ADD COLUMN TTL missing SELECT on public.workspaces: %+v", b.Privileges)
	}
	if !hasPriv(b, authz.PrivSelect, authz.TableTarget(pub, vn(t, "table", "plans"))) {
		t.Errorf("ADD COLUMN TTL missing SELECT on public.plans: %+v", b.Privileges)
	}
}

func TestTTLBindRejectsInvalidExpressions(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE parent (id INT64, at TIMESTAMP, gen TIMESTAMP AS (at) STORED, label STRING, PRIMARY KEY (id))",
	)
	for _, tc := range []struct {
		name string
		sql  string
		want reasons.Error
	}{
		{"generated local column", "CREATE TABLE t (id INT64, at TIMESTAMP, g TIMESTAMP AS (at) STORED, PRIMARY KEY (id), TTL (g))", reasons.InvalidRequest},
		{"generated linked column", "CREATE TABLE t (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.gen))", reasons.InvalidRequest},
		{"NOW", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL (NOW()))", reasons.InvalidRequest},
		{"uuidv7", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL (uuidv7()))", reasons.InvalidRequest},
		{"uuidv4", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL (uuidv4()))", reasons.InvalidRequest},
		{"subquery", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL ((SELECT max(at) FROM parent)))", reasons.InvalidRequest},
		{"parameter", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL ($p))", reasons.InvalidRequest},
		{"projection", "CREATE TABLE t (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.(at)))", reasons.InvalidRequest},
		{"two row TTLs", "CREATE TABLE t (id INT64, a TIMESTAMP, b TIMESTAMP, PRIMARY KEY (id), TTL (a), TTL (b))", reasons.InvalidRequest},
		{"INT64 type", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL (id))", reasons.TypeMismatch},
		{"STRING type", "CREATE TABLE t (id INT64, s STRING, PRIMARY KEY (id), TTL (s))", reasons.TypeMismatch},
		{"DATE type", "CREATE TABLE t (id INT64, d DATE, PRIMARY KEY (id), TTL (d))", reasons.TypeMismatch},
		{"INTERVAL type", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL (INTERVAL '1 day'))", reasons.TypeMismatch},
		{"linked STRING type", "CREATE TABLE t (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.label))", reasons.TypeMismatch},
		{"bare string literal", "CREATE TABLE t (id INT64, PRIMARY KEY (id), TTL ('2026-01-01T00:00:00Z'))", reasons.TypeMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bindTTLSQL(t, tc.sql, s.tabs)
			wantError(t, tc.sql, err, tc.want, nil)
		})
	}
}

func TestTTLBindValidatesNominalAndNullableTimestamps(t *testing.T) {
	cat := tables{}
	for _, sql := range []string{
		"CREATE TABLE t1 (id INT64, at Nullable(TIMESTAMP), PRIMARY KEY (id), TTL (at))",
		"CREATE TABLE t2 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (TIMESTAMP '2026-01-01T00:00:00Z' + INTERVAL '1 day'))",
		"CREATE TABLE t3 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (NULL))",
	} {
		if _, err := bindTTLSQL(t, sql, cat); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	// Nominal over TIMESTAMP and Nullable thereof.
	pc, _ := newPrivCatalog(t)
	tsType := types.NominalOf(types.NominalTarget{ID: 88, Schema: "public", Name: "my_ts"}, types.Of(types.Timestamp))
	pc.add(catalog.PublicID, "my_ts", &catalog.NominalType{ID: 88, Base: types.Of(types.Timestamp)})
	ntbl := catalog.NewTable(89)
	nid, _ := ntbl.AddColumn("id", types.Of(types.Int64))
	_, _ = ntbl.AddColumn("exp", tsType)
	ntblNull, err := types.NullableOf(tsType)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = ntbl.AddColumn("exp_opt", ntblNull)
	_ = ntbl.SetPrimaryKey("_pkey", []catalog.ColumnID{nid})
	pc.add(catalog.PublicID, "ntbl", ntbl)

	for _, sql := range []string{
		"ALTER TABLE public.ntbl SET TTL (exp)",
		"ALTER TABLE public.ntbl SET TTL (exp_opt)",
	} {
		if _, err := bindTTLAlterSQL(t, sql, pc, pc); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

func TestTTLBindColumnReplacementRules(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE parent (id INT64, PRIMARY KEY (id))",
	)
	for _, tc := range []struct {
		name string
		sql  string
		want reasons.Error
	}{
		{"valid string", "CREATE TABLE t (id INT64, at TIMESTAMP, m STRING TTL (at) SET '', PRIMARY KEY (id))", reasons.Error{}},
		{"valid nullable null", "CREATE TABLE t (id INT64, at TIMESTAMP, m Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id))", reasons.Error{}},
		{"valid array empty", "CREATE TABLE t (id INT64, at TIMESTAMP, tags Array(STRING) TTL (at) SET ARRAY[], PRIMARY KEY (id))", reasons.Error{}},
		{"valid negative int", "CREATE TABLE t (id INT64, at TIMESTAMP, n INT64 TTL (at) SET -1, PRIMARY KEY (id))", reasons.Error{}},
		{"valid interval", "CREATE TABLE t (id INT64, at TIMESTAMP, iv INTERVAL TTL (at) SET 1h30m, PRIMARY KEY (id))", reasons.Error{}},
		{"valid negative interval", "CREATE TABLE t (id INT64, at TIMESTAMP, iv INTERVAL TTL (at) SET -1h30m, PRIMARY KEY (id))", reasons.Error{}},
		{"valid negative size", "CREATE TABLE t (id INT64, at TIMESTAMP, n INT64 TTL (at) SET -64KiB, PRIMARY KEY (id))", reasons.Error{}},
		{"valid default link non-null col", "CREATE TABLE t (id INT64, at TIMESTAMP, pid INT64 TTL (at) SET 0, PRIMARY KEY (id), LINK p (pid) TO parent)", reasons.Error{}},
		{"valid nullable enforced link SET NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, pid Nullable(INT64) TTL (at) SET NULL, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO parent ENFORCED)", reasons.Error{}},
		{"valid unique SET NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, u Nullable(INT64) TTL (at) SET NULL, PRIMARY KEY (id), UNIQUE (u))", reasons.Error{}},
		{"valid unique CAST NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, u Nullable(INT64) TTL (at) SET CAST(NULL AS Nullable(INT64)), PRIMARY KEY (id), UNIQUE (u))", reasons.Error{}},
		{"valid check allows NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, n Nullable(INT64) TTL (at) SET NULL, PRIMARY KEY (id), CHECK (n > 0))", reasons.Error{}},
		{"valid multi-col check skipped", "CREATE TABLE t (id INT64, at TIMESTAMP, a INT64 TTL (at) SET 0, b INT64, PRIMARY KEY (id), CHECK (a > b))", reasons.Error{}},

		{"set column ref", "CREATE TABLE t (id INT64, at TIMESTAMP, m STRING TTL (at) SET m, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set link ref", "CREATE TABLE t (id INT64, at TIMESTAMP, pid INT64, m INT64 TTL (at) SET p.id, PRIMARY KEY (id), LINK p (pid) TO parent)", reasons.InvalidRequest},
		{"set NOW", "CREATE TABLE t (id INT64, at TIMESTAMP, m TIMESTAMP TTL (at) SET NOW(), PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set uuidv7", "CREATE TABLE t (id INT64, at TIMESTAMP, m UUID TTL (at) SET uuidv7(), PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set subquery", "CREATE TABLE t (id INT64, at TIMESTAMP, m INT64 TTL (at) SET (SELECT max(id) FROM parent), PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set operator", "CREATE TABLE t (id INT64, at TIMESTAMP, m INT64 TTL (at) SET 1 + 2, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set double negated interval", "CREATE TABLE t (id INT64, at TIMESTAMP, iv INTERVAL TTL (at) SET - -1h30m, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set param", "CREATE TABLE t (id INT64, at TIMESTAMP, m INT64 TTL (at) SET $p, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"set type mismatch", "CREATE TABLE t (id INT64, at TIMESTAMP, m INT64 TTL (at) SET 'x', PRIMARY KEY (id))", reasons.TypeMismatch},
		{"set NULL non-nullable", "CREATE TABLE t (id INT64, at TIMESTAMP, m STRING TTL (at) SET NULL, PRIMARY KEY (id))", reasons.TypeMismatch},
		{"forbid PK", "CREATE TABLE t (id INT64 TTL (at) SET 0, at TIMESTAMP, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"forbid TENANT KEY", "CREATE TABLE t (tn tk_string TTL (at) SET 'a', id INT64, at TIMESTAMP, PRIMARY KEY (id)) TENANT KEY (tn)", reasons.InvalidRequest},
		{"forbid AUTO_INCREMENT", "CREATE TABLE t (id INT64, at TIMESTAMP, n INT64 AUTO_INCREMENT TTL (at) SET 0, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"forbid generated", "CREATE TABLE t (id INT64, at TIMESTAMP, g INT64 AS (id) STORED TTL (at) SET 0, PRIMARY KEY (id))", reasons.InvalidRequest},
		{"forbid non-null enforced link SET 0", "CREATE TABLE t (id INT64, at TIMESTAMP, pid INT64 TTL (at) SET 0, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO parent ENFORCED)", reasons.InvalidRequest},
		{"forbid non-null enforced link SET NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, pid INT64 TTL (at) SET NULL, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO parent ENFORCED)", reasons.InvalidRequest},
		{"forbid nullable enforced link non-NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, pid Nullable(INT64) TTL (at) SET 0, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO parent ENFORCED)", reasons.InvalidRequest},
		{"forbid unique non-NULL", "CREATE TABLE t (id INT64, at TIMESTAMP, u Nullable(INT64) TTL (at) SET 0, PRIMARY KEY (id), UNIQUE (u))", reasons.InvalidRequest},
		{"forbid single-col check violated", "CREATE TABLE t (id INT64, at TIMESTAMP, n INT64 TTL (at) SET 0, PRIMARY KEY (id), CHECK (n > 0))", reasons.InvalidRequest},
		{"forbid IS NOT NULL check violated", "CREATE TABLE t (id INT64, at TIMESTAMP, n Nullable(INT64) TTL (at) SET NULL, PRIMARY KEY (id), CHECK (n IS NOT NULL))", reasons.InvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bindTTLSQL(t, tc.sql, s.tabs)
			if tc.want == (reasons.Error{}) {
				if err != nil {
					t.Fatalf("%s: unexpected error: %v", tc.sql, err)
				}
				return
			}
			wantError(t, tc.sql, err, tc.want, nil)
		})
	}
}

func TestRowTTLVersusEnforcedLinks(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE parent (id INT64, at TIMESTAMP, note STRING, PRIMARY KEY (id))",
		"CREATE TABLE child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO parent ENFORCED)",
	)
	// SET TTL on target of ENFORCED link fails with DEPENDENTS_EXIST (objectType=LINK).
	_, err := s.alter("ALTER TABLE parent SET TTL (at)")
	wantError(t, "SET TTL on enforced link target", err, reasons.DependentsExist, map[string]string{
		"objectType": "LINK",
		"objectName": "public.child.p",
	})
	// Column TTL on target of ENFORCED link succeeds.
	if _, err := s.alter("ALTER TABLE parent ALTER COLUMN note SET TTL (at) SET ''"); err != nil {
		t.Fatalf("column TTL on enforced link target: %v", err)
	}
	// Self-link ENFORCED + row TTL in CREATE TABLE fails with INVALID_REQUEST.
	_, err = bindTTLSQL(t, "CREATE TABLE self_enf (id INT64, pid Nullable(INT64), at TIMESTAMP, PRIMARY KEY (id), INDEX (pid), LINK self (pid) TO self_enf ENFORCED, TTL (at))", s.tabs)
	wantError(t, "CREATE TABLE self ENFORCED + row TTL", err, reasons.InvalidRequest, nil)

	// ENFORCED link to a table with row TTL fails with INVALID_REQUEST (CREATE TABLE, ALTER, START JOB).
	s2 := newTTLSchema(t,
		"CREATE TABLE exp_parent (id INT64, at TIMESTAMP, note STRING, PRIMARY KEY (id), TTL (at))",
		"CREATE TABLE col_parent (id INT64, at TIMESTAMP, note STRING TTL (at) SET '', PRIMARY KEY (id))",
		"CREATE TABLE existing_child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid))",
	)
	_, err = bindTTLSQL(t, "CREATE TABLE bad_child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO exp_parent ENFORCED)", s2.tabs)
	wantError(t, "CREATE TABLE ENFORCED to row-TTL table", err, reasons.InvalidRequest, nil)
	_, err = s2.alter("START JOB ALTER TABLE existing_child ADD LINK p (pid) TO exp_parent ENFORCED")
	wantError(t, "START JOB ADD LINK ENFORCED to row-TTL table", err, reasons.InvalidRequest, nil)
	// Non-enforced link to row-TTL table succeeds.
	if _, err := bindTTLSQL(t, "CREATE TABLE ok_child (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO exp_parent)", s2.tabs); err != nil {
		t.Fatalf("default LINK to row-TTL table: %v", err)
	}
	// ENFORCED link to column-TTL-only table succeeds.
	if _, err := bindTTLSQL(t, "CREATE TABLE ok_enf (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO col_parent ENFORCED)", s2.tabs); err != nil {
		t.Fatalf("ENFORCED LINK to column-TTL table: %v", err)
	}
}

func TestTTLDependenciesAndDropFirst(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE grand (id INT64, exp TIMESTAMP, meta Struct(at TIMESTAMP, keep INT64), PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, PRIMARY KEY (id), LINK gp (gid) TO grand)",
		"CREATE TABLE child (id INT64, pid INT64, ref_at TIMESTAMP, memo Nullable(STRING) TTL (ref_at) SET NULL, opt_n Nullable(INT64) TTL (ref_at) SET 1, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.gp.meta.at))",
	)
	wantChild := map[string]string{"objectType": "TABLE", "objectName": "public.child"}

	_, err := s.alter("ALTER TABLE child DROP LINK p")
	wantError(t, "DROP LINK p", err, reasons.DependentsExist, wantChild)
	_, err = s.alter("ALTER TABLE parent DROP LINK gp")
	wantError(t, "DROP LINK gp", err, reasons.DependentsExist, wantChild)
	_, err = s.alter("ALTER TABLE grand DROP COLUMN exp")
	if err != nil {
		t.Fatalf("DROP unused grand.exp: %v", err)
	}
	_, err = s.alter("ALTER TABLE grand DROP COLUMN meta")
	wantError(t, "DROP COLUMN grand.meta", err, reasons.DependentsExist, wantChild)
	_, err = s.alter("ALTER TABLE grand ALTER COLUMN meta DROP FIELD at")
	wantError(t, "DROP FIELD grand.meta.at", err, reasons.DependentsExist, wantChild)
	_, err = s.alter("ALTER TABLE child DROP COLUMN ref_at")
	wantError(t, "DROP COLUMN child.ref_at", err, reasons.DependentsExist, wantChild)
	_, err = bindTTLAlterSQL(t, "ALTER TABLE child ALTER COLUMN memo SET DATA TYPE STRING", s.tabs, tables{})
	wantError(t, "SET NOT NULL on SET NULL TTL col", err, reasons.DependentsExist, wantChild)
	_, err = bindTTLAlterSQL(t, "ALTER TABLE child ADD UNIQUE (opt_n)", s.tabs, tables{})
	wantError(t, "ADD UNIQUE on non-NULL TTL col", err, reasons.DependentsExist, wantChild)

	// ADD UNIQUE on a SET NULL column TTL succeeds (in same-tx creation context).
	sNew := newTTLSchema(t,
		"CREATE TABLE fresh (id INT64, at TIMESTAMP, memo Nullable(STRING) TTL (at) SET NULL, PRIMARY KEY (id))",
	)
	if _, err := bindTTLAlterSQL(t, "ALTER TABLE fresh ADD UNIQUE (memo)", sNew.tabs, tables{}); err != nil {
		t.Fatalf("ADD UNIQUE on SET NULL TTL col: %v", err)
	}
	// SET NOT NULL on a SET NULL column TTL in same-tx creation context fails with DEPENDENTS_EXIST.
	_, err = bindTTLAlterSQL(t, "ALTER TABLE fresh ALTER COLUMN memo SET DATA TYPE STRING", sNew.tabs, tables{})
	wantError(t, "same-tx SET NOT NULL on SET NULL TTL col", err, reasons.DependentsExist, map[string]string{
		"objectType": "TABLE",
		"objectName": "public.fresh",
	})
	// START JOB SET NOT NULL on existing table with SET NULL TTL col fails with DEPENDENTS_EXIST.
	_, err = s.alter("START JOB ALTER TABLE child ALTER COLUMN memo SET DATA TYPE STRING")
	wantError(t, "START JOB SET NOT NULL on SET NULL TTL col", err, reasons.DependentsExist, wantChild)
	// START JOB ADD UNIQUE on non-NULL TTL col fails with DEPENDENTS_EXIST.
	_, err = s.alter("START JOB ALTER TABLE child ADD UNIQUE (opt_n)")
	wantError(t, "START JOB ADD UNIQUE on non-NULL TTL col", err, reasons.DependentsExist, wantChild)

	// DROP COLUMN c drops c's own column TTL cleanly.
	a := s.apply("ALTER TABLE child DROP COLUMN opt_n")
	if _, found := a.Def.ColumnIndexByName("opt_n"); found {
		t.Fatalf("opt_n still present after DROP COLUMN")
	}
	// Dropping row TTL and column TTL first allows DROP LINK / DROP COLUMN.
	s.apply("ALTER TABLE child DROP TTL")
	s.apply("ALTER TABLE child ALTER COLUMN memo DROP TTL")
	s.apply("ALTER TABLE child DROP LINK p")
	s.apply("ALTER TABLE child DROP COLUMN ref_at")
}

func TestTTLRenameColumnAndRenameField(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE grand (id INT64, exp TIMESTAMP, meta Struct(at TIMESTAMP, keep INT64), PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, PRIMARY KEY (id), LINK gp (gid) TO grand)",
		"CREATE TABLE child (id INT64, pid INT64, local_at TIMESTAMP, local_meta Struct(ts TIMESTAMP), note Nullable(STRING) TTL (local_meta.ts) SET NULL, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.gp.meta.at))",
	)
	// Rename target column referenced through 2-hop link.
	a := s.apply("ALTER TABLE grand RENAME COLUMN meta TO info")
	child := s.tabs["child"]
	rowSpec, ok := child.RowTTL.Get()
	if !ok || rowSpec.Expr.SQL != "p.gp.info.at" {
		t.Fatalf("after RENAME COLUMN meta->info, child RowTTL = (%+v, %t), want %q", rowSpec, ok, "p.gp.info.at")
	}
	if !slices.ContainsFunc(a.Peers, func(p catalog.TableDefinition) bool { return p.Name == "public.child" }) {
		t.Fatalf("expected public.child in Peers after target RENAME COLUMN")
	}
	// Rename target struct field referenced through 2-hop link.
	s.apply("ALTER TABLE grand ALTER COLUMN info RENAME FIELD at TO deadline")
	child = s.tabs["child"]
	rowSpec, ok = child.RowTTL.Get()
	if !ok || rowSpec.Expr.SQL != "p.gp.info.deadline" {
		t.Fatalf("after RENAME FIELD at->deadline, child RowTTL = (%+v, %t), want %q", rowSpec, ok, "p.gp.info.deadline")
	}
	// Rename local column and local struct field used by column TTL.
	s.apply("ALTER TABLE child RENAME COLUMN local_meta TO lm")
	s.apply("ALTER TABLE child ALTER COLUMN lm RENAME FIELD ts TO due")
	child = s.tabs["child"]
	noteCol := columnNamed(t, child, "note")
	noteSpec, ok := noteCol.TTL.Get()
	if !ok || noteSpec.Expr.SQL != "lm.due" {
		t.Fatalf("after local RENAME COLUMN/FIELD, note TTL = (%+v, %t), want %q", noteSpec, ok, "lm.due")
	}
}

// A table with a column TTL and no row TTL depends on the targets of a two-hop
// path in the same way as a table with a row TTL.
func TestColumnOnlyTTLAcrossTwoHops(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE grand (id INT64, meta Struct(at TIMESTAMP, keep INT64), PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, PRIMARY KEY (id), LINK gp (gid) TO grand)",
		"CREATE TABLE child (id INT64, pid INT64, memo Nullable(STRING) TTL (p.gp.meta.at) SET NULL, PRIMARY KEY (id), LINK p (pid) TO parent)",
	)
	wantChild := map[string]string{"objectType": "TABLE", "objectName": "public.child"}
	for _, sql := range []string{
		"ALTER TABLE child DROP LINK p",
		"ALTER TABLE parent DROP LINK gp",
		"ALTER TABLE grand DROP COLUMN meta",
		"ALTER TABLE grand ALTER COLUMN meta DROP FIELD at",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := s.alter(sql)
			wantError(t, sql, err, reasons.DependentsExist, wantChild)
		})
	}
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"ALTER TABLE grand RENAME COLUMN meta TO info", "p.gp.info.at"},
		{"ALTER TABLE grand ALTER COLUMN info RENAME FIELD at TO deadline", "p.gp.info.deadline"},
	} {
		s.apply(tc.sql)
		spec, ok := columnNamed(t, s.tabs["child"], "memo").TTL.Get()
		if !ok || spec.Expr.SQL != tc.want {
			t.Fatalf("after %q, memo TTL = (%+v, %t), want %q", tc.sql, spec, ok, tc.want)
		}
	}
}

func TestTTLAfterAddEnforcedLink(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE parent (id INT64, PRIMARY KEY (id))",
		"CREATE TABLE nn (id INT64, at TIMESTAMP, pid INT64 TTL (at) SET 0, PRIMARY KEY (id), INDEX (pid))",
		"CREATE TABLE opt_bad (id INT64, at TIMESTAMP, pid Nullable(INT64) TTL (at) SET 0, PRIMARY KEY (id), INDEX (pid))",
		"CREATE TABLE opt_ok (id INT64, at TIMESTAMP, pid Nullable(INT64) TTL (at) SET NULL, PRIMARY KEY (id), INDEX (pid))",
	)
	for _, tc := range []struct {
		name     string
		sql      string
		snapshot catalog.Reader
		wantObj  string
	}{
		{"sametx non-null", "ALTER TABLE nn ADD LINK p (pid) TO parent ENFORCED", tables{}, "public.nn"},
		{"job non-null", "START JOB ALTER TABLE nn ADD LINK p (pid) TO parent ENFORCED", s.tabs, "public.nn"},
		{"sametx nullable SET 0", "ALTER TABLE opt_bad ADD LINK p (pid) TO parent ENFORCED", tables{}, "public.opt_bad"},
		{"job nullable SET 0", "START JOB ALTER TABLE opt_bad ADD LINK p (pid) TO parent ENFORCED", s.tabs, "public.opt_bad"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bindTTLAlterSQL(t, tc.sql, s.tabs, tc.snapshot)
			wantError(t, tc.sql, err, reasons.DependentsExist, map[string]string{
				"objectType": "TABLE",
				"objectName": tc.wantObj,
			})
		})
	}
	for _, tc := range []struct {
		name     string
		sql      string
		snapshot catalog.Reader
	}{
		{"sametx nullable SET NULL", "ALTER TABLE opt_ok ADD LINK p (pid) TO parent ENFORCED", tables{}},
		{"job nullable SET NULL", "START JOB ALTER TABLE opt_ok ADD LINK p (pid) TO parent ENFORCED", s.tabs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := bindTTLAlterSQL(t, tc.sql, s.tabs, tc.snapshot); err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.sql, err)
			}
		})
	}
}

func TestTTLAfterAddCheck(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE nums (id INT64, at TIMESTAMP, n INT64 TTL (at) SET 0, b INT64, PRIMARY KEY (id))",
	)
	for _, tc := range []struct {
		name     string
		sql      string
		snapshot catalog.Reader
	}{
		{"sametx ADD CHECK violation", "ALTER TABLE nums ADD CONSTRAINT pos CHECK (n > 0)", tables{}},
		{"job ADD CHECK violation", "START JOB ALTER TABLE nums ADD CONSTRAINT pos CHECK (n > 0)", s.tabs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bindTTLAlterSQL(t, tc.sql, s.tabs, tc.snapshot)
			wantError(t, tc.sql, err, reasons.DependentsExist, map[string]string{
				"objectType": "TABLE",
				"objectName": "public.nums",
			})
		})
	}
	for _, tc := range []struct {
		name     string
		sql      string
		snapshot catalog.Reader
	}{
		{"sametx ADD CHECK satisfied", "ALTER TABLE nums ADD CONSTRAINT nonneg CHECK (n >= 0)", tables{}},
		{"job ADD CHECK satisfied", "START JOB ALTER TABLE nums ADD CONSTRAINT nonneg CHECK (n >= 0)", s.tabs},
		{"sametx ADD CHECK multi-column", "ALTER TABLE nums ADD CONSTRAINT cmp CHECK (n > b)", tables{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := bindTTLAlterSQL(t, tc.sql, s.tabs, tc.snapshot); err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.sql, err)
			}
		})
	}
}

type failingDescriptorReader struct {
	base   catalog.Reader
	failID catalog.ObjectID
	err    error
}

func (r failingDescriptorReader) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	return r.base.Name(ns, name)
}

func (r failingDescriptorReader) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == r.failID {
		return nil, false, r.err
	}
	return r.base.Descriptor(id)
}

func TestTTLRenameFieldPropagatesCatalogErrors(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE grand (id INT64, meta Struct(at TIMESTAMP), PRIMARY KEY (id))",
		"CREATE TABLE parent (id INT64, gid INT64, PRIMARY KEY (id), LINK gp (gid) TO grand)",
		"CREATE TABLE child (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO parent, TTL (p.gp.meta.at))",
	)
	boom := errors.New("catalog read failed")
	grand := s.tabs["grand"]
	parent := s.tabs["parent"]
	metaCol := columnNamed(t, grand, "meta")
	oldGrand := grand.Clone()
	newGrand := grand.Clone()
	a := &alteration{
		full:   "public.grand",
		kind:   catalog.KindTable,
		old:    tableDef{oldGrand},
		def:    tableDef{newGrand},
		object: newGrand,
	}

	failUses := failingDescriptorReader{base: s.tabs, failID: parent.ID, err: boom}
	b := newBinder(bindConfig{catalog: Catalog{Uses: failUses, Reads: s.tabs, Snapshot: s.tabs}}, nil, 0).ddl()
	if err := renameFieldInTTLs(b, a, metaCol, []string{"at"}, "deadline"); !errors.Is(err, boom) {
		t.Fatalf("renameFieldInTTLs err = %v, want %v", err, boom)
	}

	// Missing link target maps to INTERNAL.
	bMissing := newBinder(bindConfig{catalog: Catalog{Uses: tables{}, Reads: s.tabs, Snapshot: s.tabs}}, nil, 0).ddl()
	err := renameFieldInTTLs(bMissing, a, metaCol, []string{"at"}, "deadline")
	wantError(t, "renameFieldInTTLs missing link target", err, reasons.Internal, nil)
}

func TestTTLConstantMessageMatchesCastRule(t *testing.T) {
	cat := tables{}
	_, err := bindTTLSQL(t, "CREATE TABLE t (id INT64, at TIMESTAMP, n INT64 TTL (at) SET 1 + 2, PRIMARY KEY (id))", cat)
	wantError(t, "TTL SET operator", err, reasons.InvalidRequest, nil)
	if strings.Contains(err.Error(), "to a scalar type") {
		t.Fatalf("TTL SET error unexpectedly restricts CAST to scalar types: %v", err)
	}

	expr, perr := syntax.ParseExpression("CAST(NULL AS Nullable(INT64))")
	if perr != nil {
		t.Fatal(perr)
	}
	_, _, err = Constant(expr)
	wantError(t, "Constant non-scalar CAST", err, reasons.InvalidRequest, nil)
	if !strings.Contains(err.Error(), "scalar type") {
		t.Fatalf("Constant error missing scalar type restriction: %v", err)
	}
}

func TestConstantUnitLiterals(t *testing.T) {
	for _, tc := range []struct {
		expr string
		kind types.Kind
		want int64
	}{
		{"1h30m", types.Interval, 90 * 60 * 1_000_000},
		{"-1h30m", types.Interval, -90 * 60 * 1_000_000},
		{"-64KiB", types.Int64, -65536},
	} {
		expr, perr := syntax.ParseExpression(tc.expr)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.expr, perr)
		}
		v, typ, err := Constant(expr)
		if err != nil {
			t.Fatalf("Constant(%q): %v", tc.expr, err)
		}
		if typ.Kind() != tc.kind {
			t.Fatalf("Constant(%q) type = %s, want %s", tc.expr, typ, types.Of(tc.kind))
		}
		var got int64
		if tc.kind == types.Interval {
			got = v.AsInterval().Micros()
		} else {
			got = v.AsInt64()
		}
		if got != tc.want {
			t.Fatalf("Constant(%q) = %d, want %d", tc.expr, got, tc.want)
		}
	}
	for _, bad := range []string{"- -1h30m", "NOT 1h30m"} {
		expr, perr := syntax.ParseExpression(bad)
		if perr != nil {
			t.Fatalf("parse %q: %v", bad, perr)
		}
		_, _, err := Constant(expr)
		wantError(t, "Constant "+bad, err, reasons.InvalidRequest, nil)
	}
}

func TestTTLRenameTableQualifiedLinkHop(t *testing.T) {
	s := newTTLSchema(t,
		"CREATE TABLE parent (id INT64, meta Struct(at TIMESTAMP), PRIMARY KEY (id))",
		"CREATE TABLE child (id INT64, sid Nullable(INT64), pid INT64, PRIMARY KEY (id), LINK self (sid) TO child, LINK up (pid) TO parent, TTL (child.self.up.meta.at))",
		"CREATE TABLE qchild (id INT64, sid Nullable(INT64), pid INT64, PRIMARY KEY (id), LINK self (sid) TO qchild, LINK up (pid) TO parent, TTL (public.qchild.self.up.meta.at))",
	)
	a := s.apply("ALTER TABLE child RENAME TO child2")
	if spec, ok := a.Def.RowTTL.Get(); !ok || spec.Expr.SQL != "child2.self.up.meta.at" {
		t.Fatalf("after RENAME TABLE child->child2, RowTTL = (%+v, %t), want %q", spec, ok, "child2.self.up.meta.at")
	}
	qa := s.apply("ALTER TABLE qchild RENAME TO qchild2")
	if spec, ok := qa.Def.RowTTL.Get(); !ok || spec.Expr.SQL != "public.qchild2.self.up.meta.at" {
		t.Fatalf("after RENAME TABLE qchild->qchild2, RowTTL = (%+v, %t), want %q", spec, ok, "public.qchild2.self.up.meta.at")
	}
}

func TestTableSetTTLPrivilegesValidationAndRename(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	oth := vn(t, "schema", "other")
	parentName := vn(t, "table", "parent")
	parentTarget, found, err := pc.Name(pc.namespaces["other"], "parent")
	if err != nil || !found {
		t.Fatalf("lookup other.parent: found=%t err=%v", found, err)
	}
	parentDesc, found, err := pc.Descriptor(parentTarget.ID)
	if err != nil || !found {
		t.Fatalf("descriptor other.parent: found=%t err=%v", found, err)
	}
	if _, err := parentDesc.(*catalog.Table).AddColumn("exp", types.Of(types.Timestamp)); err != nil {
		t.Fatalf("add exp column to other.parent: %v", err)
	}

	// CREATE TABLE ... SET ttl = <LINK expr> requires SELECT on the link target and sets RowTTL identically to TTL (...).
	bSet, err := bindTTLSQL(t, "CREATE TABLE public.s_set (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO other.parent) SET ttl = p.exp", pc)
	bLeg, errLeg := bindTTLSQL(t, "CREATE TABLE public.s_set (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO other.parent, TTL (p.exp))", pc)
	if err != nil || errLeg != nil {
		t.Fatalf("CREATE SET ttl err = %v, TTL (...) err = %v", err, errLeg)
	}
	setTTL, setOK := bSet.Statement.(*CreateTable).Def.RowTTL.Get()
	legTTL, legOK := bLeg.Statement.(*CreateTable).Def.RowTTL.Get()
	if !setOK || !legOK || setTTL.Expr != legTTL.Expr || !slices.Equal(setTTL.ReferencedColumnIDs, legTTL.ReferencedColumnIDs) || !slices.Equal(setTTL.LinkedRefs, legTTL.LinkedRefs) {
		t.Fatalf("CREATE TABLE SET ttl RowTTL = (%+v, %t), want identical to TTL (...) (%+v, %t)", setTTL, setOK, legTTL, legOK)
	}
	if !hasPriv(bSet, authz.PrivSelect, authz.TableTarget(oth, parentName)) {
		t.Fatalf("CREATE TABLE SET ttl missing SELECT on other.parent: %+v", bSet.Privileges)
	}
	if !slices.Equal(bSet.Privileges, bLeg.Privileges) {
		t.Fatalf("CREATE TABLE SET ttl privileges = %+v, want identical to TTL (...): %+v", bSet.Privileges, bLeg.Privileges)
	}

	// Verify the recorded SELECT requirement on other.parent fails when missing and succeeds when granted.
	role, err := authz.ParseRoleName("ttl_creator")
	if err != nil {
		t.Fatal(err)
	}
	loadSnap := func(withParentSelect bool) catalog.AuthSnapshot {
		kv := map[string][]byte{}
		put := func(k, v []byte, err error) {
			if err != nil {
				t.Fatal(err)
			}
			kv[string(k)] = v
		}
		rk, rerr := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: role, RoleID: opt.Some(ids.ObjectID(1))})
		put(catalog.RoleKey(role), rk, rerr)
		grants := []catalog.GrantRecord{
			{Role: role, Privilege: authz.PrivCreate, Target: catalog.SchemaGrantTarget(vn(t, "schema", "public"))},
			{Role: role, Privilege: authz.PrivAlter, Target: catalog.SchemaGrantTarget(oth)},
		}
		if withParentSelect {
			grants = append(grants, catalog.GrantRecord{Role: role, Privilege: authz.PrivSelect, Target: catalog.TableGrantTarget(oth, parentName)})
		}
		for _, g := range grants {
			gk, gerr := catalog.GrantKey(g)
			if gerr != nil {
				t.Fatal(gerr)
			}
			gv, verr := catalog.EncodeGrantRecord(g)
			put(gk, gv, verr)
		}
		scan := func(lower, upper []byte, fn func(k, v []byte) error) error {
			for _, k := range slices.Sorted(maps.Keys(kv)) {
				if k >= string(lower) && (upper == nil || k < string(upper)) {
					if err := fn([]byte(k), kv[k]); err != nil {
						return err
					}
				}
			}
			return nil
		}
		snap, serr := catalog.LoadAuthSnapshot(scan)
		if serr != nil {
			t.Fatal(serr)
		}
		return snap
	}
	snapMissing := loadSnap(false)
	snapGranted := loadSnap(true)
	for _, req := range bSet.Privileges {
		if req.Privilege == authz.PrivSelect && req.Target == authz.TableTarget(oth, parentName) {
			if snapMissing.HasPrivilege([]authz.RoleName{role}, req) {
				t.Fatalf("expected SELECT on other.parent to be denied without grant: %+v", req)
			}
		}
		if !snapGranted.HasPrivilege([]authz.RoleName{role}, req) {
			t.Fatalf("expected privilege to be granted with SELECT on other.parent: %+v", req)
		}
	}

	// Unquoted uppercase and mixed-case SET TTL / SET Ttl lower identically to SET ttl on CREATE TABLE.
	for _, kw := range []string{"TTL", "Ttl"} {
		bCase, err := bindTTLSQL(t, "CREATE TABLE public.s_case (id INT64, pid INT64, PRIMARY KEY (id), LINK p (pid) TO other.parent) SET "+kw+" = p.exp", pc)
		if err != nil {
			t.Fatalf("CREATE TABLE SET %s = p.exp: %v", kw, err)
		}
		caseTTL, caseOK := bCase.Statement.(*CreateTable).Def.RowTTL.Get()
		if !caseOK || caseTTL.Expr != legTTL.Expr || !slices.Equal(caseTTL.ReferencedColumnIDs, legTTL.ReferencedColumnIDs) || !slices.Equal(caseTTL.LinkedRefs, legTTL.LinkedRefs) {
			t.Fatalf("CREATE TABLE SET %s RowTTL = (%+v, %t), want (%+v, true)", kw, caseTTL, caseOK, legTTL)
		}
		if !hasPriv(bCase, authz.PrivSelect, authz.TableTarget(oth, parentName)) {
			t.Fatalf("CREATE TABLE SET %s missing SELECT on other.parent: %+v", kw, bCase.Privileges)
		}
		_, err = bindTTLSQL(t, "CREATE TABLE public.bad_type (id INT64, PRIMARY KEY (id)) SET "+kw+" = 123", pc)
		wantError(t, "CREATE TABLE SET "+kw+" = 123", err, reasons.TypeMismatch, nil)
		_, err = bindTTLSQL(t, "CREATE TABLE public.dup_case (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET "+kw+" = at", pc)
		wantError(t, "CREATE TABLE TTL (at) SET "+kw+" = at", err, reasons.InvalidRequest, nil)
	}

	// Cross-schema link target records SELECT even when SET ttl fails TYPE_MISMATCH.
	bMismatch, err := bindTTLSQL(t, "CREATE TABLE public.bad_set (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = p.label", pc)
	wantError(t, "SET ttl p.label TYPE_MISMATCH", err, reasons.TypeMismatch, nil)
	if !hasPriv(bMismatch, authz.PrivSelect, authz.TableTarget(oth, parentName)) {
		t.Errorf("CREATE TABLE SET ttl missing SELECT on other.parent after TYPE_MISMATCH: %+v", bMismatch.Privileges)
	}

	// CREATE TABLE SET ttl = NULL leaves RowTTL unset, while legacy TTL (NULL) binds a RowTTL spec with SQL "NULL".
	s := newTTLSchema(t,
		"CREATE TABLE base (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = NULL",
		"CREATE TABLE legacy_null (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (NULL))",
		"CREATE TABLE child_parent (id INT64, at TIMESTAMP, PRIMARY KEY (id))",
		"CREATE TABLE child (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO child_parent ENFORCED)",
	)
	if s.tabs["base"].RowTTL.IsSome() {
		t.Fatalf("CREATE TABLE SET ttl = NULL set RowTTL = %+v, want None", s.tabs["base"].RowTTL)
	}
	if spec, ok := s.tabs["legacy_null"].RowTTL.Get(); !ok || spec.Expr.SQL != "NULL" {
		t.Fatalf("CREATE TABLE TTL (NULL) RowTTL = (%+v, %t), want Some(Expr.SQL=%q)", spec, ok, "NULL")
	}

	// ALTER TABLE SET ttl / TTL / Ttl sets RowTTL, RENAME COLUMN rewrites it, and SET ttl / TTL / Ttl = NULL clears it.
	a := s.apply("ALTER TABLE base SET ttl = at + 1d")
	if spec, ok := a.Def.RowTTL.Get(); !ok || spec.Expr.SQL != "at + 1d" {
		t.Fatalf("ALTER TABLE SET ttl = %+v, want at + 1d", spec)
	}
	s.apply("ALTER TABLE base RENAME COLUMN at TO expires_at")
	if spec, ok := s.tabs["base"].RowTTL.Get(); !ok || spec.Expr.SQL != "expires_at + 1d" {
		t.Fatalf("after RENAME COLUMN, RowTTL = (%+v, %t), want expires_at + 1d", spec, ok)
	}
	s.apply("ALTER TABLE base SET ttl = NULL")
	if s.tabs["base"].RowTTL.IsSome() {
		t.Fatalf("ALTER TABLE SET ttl = NULL kept RowTTL = %+v", s.tabs["base"].RowTTL)
	}
	for _, kw := range []string{"TTL", "Ttl"} {
		aCase := s.apply("ALTER TABLE base SET " + kw + " = expires_at")
		if spec, ok := aCase.Def.RowTTL.Get(); !ok || spec.Expr.SQL != "expires_at" {
			t.Fatalf("ALTER TABLE SET %s = expires_at gave RowTTL = (%+v, %t), want expires_at", kw, spec, ok)
		}
		s.apply("ALTER TABLE base SET " + kw + " = NULL")
		if s.tabs["base"].RowTTL.IsSome() {
			t.Fatalf("ALTER TABLE SET %s = NULL kept RowTTL = %+v", kw, s.tabs["base"].RowTTL)
		}
	}

	// ALTER TABLE SET ttl = <LINK expr> records SELECT privilege identically to SET TTL (...).
	parentTbl := s.tabs["child_parent"]
	pc.add(catalog.PublicID, "child_parent", parentTbl)
	linkedTbl := catalog.NewTable(199)
	lid, _ := linkedTbl.AddColumn("id", types.Of(types.Int64))
	lpid, _ := linkedTbl.AddColumn("pid", types.Of(types.Int64))
	_ = linkedTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{lid})
	_, _ = linkedTbl.AddLink(catalog.NewLink(vn(t, "link", "p"), []catalog.ColumnID{lpid}, parentTbl.ID, vn(t, "schema", "public"), vn(t, "table", "child_parent"), false, 0))
	pc.add(catalog.PublicID, "linked_set", linkedTbl)
	bAltSet, err := bindTTLAlterSQL(t, "ALTER TABLE public.linked_set SET ttl = p.at", pc, pc)
	if err != nil {
		t.Fatalf("ALTER TABLE SET ttl = p.at: %v", err)
	}
	if !hasPriv(bAltSet, authz.PrivSelect, authz.TableTarget(vn(t, "schema", "public"), vn(t, "table", "child_parent"))) {
		t.Fatalf("ALTER TABLE SET ttl missing SELECT on public.child_parent: %+v", bAltSet.Privileges)
	}

	// ENFORCED link target rejects ALTER TABLE SET ttl with DEPENDENTS_EXIST.
	_, err = s.alter("ALTER TABLE child_parent SET ttl = at")
	wantError(t, "ALTER TABLE SET ttl on enforced link target", err, reasons.DependentsExist, map[string]string{
		"objectType": "LINK",
		"objectName": "public.child.p",
	})

	// START JOB, combined TTL (...) + SET ttl, duplicate keys, quoted case, and unknown keys fail with INVALID_REQUEST.
	for _, sql := range []string{
		"CREATE TABLE dup1 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET ttl = at",
		"CREATE TABLE dup2 (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at)) SET ttl = NULL",
		"CREATE TABLE dup3 (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at, ttl = at",
		`CREATE TABLE case_bad (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET "TTL" = at`,
		"CREATE TABLE unk1 (id INT64, PRIMARY KEY (id)) SET foo = 1",
		"ALTER TABLE base SET ttl = expires_at, ttl = expires_at",
		`ALTER TABLE base SET "TTL" = expires_at`,
		"ALTER TABLE base SET foo = 1",
		"START JOB ALTER TABLE base SET ttl = expires_at",
		"START JOB ALTER TABLE base SET TTL = expires_at",
		"START JOB ALTER TABLE base SET Ttl = expires_at",
		"START JOB ALTER TABLE base SET ttl = NULL",
		"START JOB ALTER TABLE base SET TTL = NULL",
		"START JOB ALTER TABLE base SET foo = 1",
	} {
		_, err := bindTTLAlterSQL(t, sql, s.tabs, s.tabs)
		wantError(t, sql, err, reasons.InvalidRequest, nil)
	}
}
