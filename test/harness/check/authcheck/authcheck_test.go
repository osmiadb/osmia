package authcheck

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type stubModelView struct {
	checkcore.ModelView
	tables map[string]catalog.Table
}

func (s stubModelView) LatestTable(name string) (catalog.Table, bool) {
	t, ok := s.tables[name]
	return t, ok
}

func parseStmt(t *testing.T, sql string) syntax.Statement {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return p.Statement
}

func linkModel(t *testing.T) (stubModelView, authz.PrivilegeTarget, authz.PrivilegeTarget) {
	t.Helper()
	schemaName, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	parentName, err := types.ParseName("table", "parent")
	if err != nil {
		t.Fatal(err)
	}
	grandName, err := types.ParseName("table", "grand")
	if err != nil {
		t.Fatal(err)
	}
	linkP, err := types.ParseName("link", "p")
	if err != nil {
		t.Fatal(err)
	}
	linkG, err := types.ParseName("link", "g")
	if err != nil {
		t.Fatal(err)
	}
	grand := catalog.NewTable(3)
	_, _ = grand.AddColumn("id", types.Of(types.Int64))
	parent := catalog.NewTable(2)
	pgid, _ := parent.AddColumn("gid", types.Of(types.Int64))
	_, _ = parent.AddColumn("tags", types.Of(types.String))
	if _, err := parent.AddLink(catalog.NewLink(linkG, []catalog.ColumnID{pgid}, 3, schemaName, grandName, true, 0)); err != nil {
		t.Fatal(err)
	}
	child := catalog.NewTable(1)
	colID, _ := child.AddColumn("pid", types.Of(types.Int64))
	if _, err := child.AddLink(catalog.NewLink(linkP, []catalog.ColumnID{colID}, 2, schemaName, parentName, true, 0)); err != nil {
		t.Fatal(err)
	}
	mv := stubModelView{tables: map[string]catalog.Table{
		"public.child":  *child,
		"public.parent": *parent,
		"public.grand":  *grand,
	}}
	return mv, authz.TableTarget(schemaName, parentName), authz.TableTarget(schemaName, grandName)
}

func TestCheckCatchesSysviewIgnoresScope(t *testing.T) {
	sql := "CROSS TENANT SELECT fence_id FROM system.tenant_fences"
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      1,
			Outcome: history.OK,
			Request: &history.Request{
				TokenName: opt.Some("reader"),
				RoleNames: []string{"read_all"},
				Body:      history.QueryRequest{Step: history.Step{SQL: sql}},
			},
		}},
		Statements: [][]syntax.Statement{{parseStmt(t, sql)}},
	}
	var findings checkcore.Findings
	Check(h, nil, &findings)
	vs := findings.Violations()
	if len(vs) != 1 || vs[0].Invariant != "TN-3" || !strings.Contains(vs[0].Message, "system.tenant_fences") {
		t.Fatalf("got violations %+v, want 1 TN-3 violation for system.tenant_fences", vs)
	}

	// monitor role is allowed on Mode 3 system views.
	h.Ops[0].Request.RoleNames = []string{"monitor"}
	var okFindings checkcore.Findings
	Check(h, nil, &okFindings)
	if got := okFindings.Violations(); len(got) != 0 {
		t.Fatalf("monitor got unexpected violations %+v", got)
	}

	// Unauthenticated requests produce no findings.
	h.Ops[0].Request.TokenName = opt.None[string]()
	h.Ops[0].Request.RoleNames = nil
	var unauthFindings checkcore.Findings
	Check(h, nil, &unauthFindings)
	if got := unauthFindings.Violations(); len(got) != 0 {
		t.Fatalf("unauthenticated got unexpected violations %+v", got)
	}
}

func TestCheckCatchesOrderByAndCategory4ReadAllOnly(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"order_by_subquery", "SELECT 1 ORDER BY (SELECT count(*) FROM system.roles)", "system.roles"},
		{"order_switch_subquery", "SELECT 1 ORDER BY SWITCH $s WHEN 'a' THEN (SELECT count(*) FROM system.roles) END", "system.roles"},
		{"unnest_subquery", "SELECT u FROM unnest((SELECT id FROM system.roles)) AS u", "system.roles"},
		{"category4_jobs_mode2", "SELECT * FROM system.jobs", "system.jobs"},
		{"category4_auto_increments_mode2", "SELECT * FROM system.auto_increments", "system.auto_increments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      10,
					Outcome: history.OK,
					Request: &history.Request{
						TokenName: opt.Some("reader"),
						RoleNames: []string{"read_all"},
						Body:      history.QueryRequest{Step: history.Step{SQL: tc.sql}},
					},
				}},
				Statements: [][]syntax.Statement{{parseStmt(t, tc.sql)}},
			}
			var findings checkcore.Findings
			Check(h, nil, &findings)
			vs := findings.Violations()
			if len(vs) != 1 || vs[0].Invariant != "TN-3" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("%s: got violations %+v, want 1 TN-3 violation mentioning %s", tc.name, vs, tc.want)
			}
		})
	}
}

func TestCheckWithGrantsCatchesAuthSkipsLinkSelect(t *testing.T) {
	mv, parentTarget, grandTarget := linkModel(t)
	// OsmiaDB's syntax.From holds a single TableRef plus optional unnest (no JOIN or SubqueryTable AST nodes).
	for _, tc := range []struct {
		name   string
		sql    string
		denied authz.PrivilegeTarget
		want   string
	}{
		{"select_link", "SELECT c.p.id FROM child AS c", parentTarget, "public.parent"},
		{"project_link", "SELECT c.p.(g.id) FROM child AS c", grandTarget, "public.grand"},
		{"nested_project_link", "SELECT c.p.(g.(id)) FROM child AS c", grandTarget, "public.grand"},
		{"unqualified_project_link", "SELECT p.(gid) FROM child", parentTarget, "public.parent"},
		{"schema_table_link", "SELECT public.child.p.gid FROM public.child", parentTarget, "public.parent"},
		{"correlated_scalar_subquery_link", "SELECT (SELECT c.p.gid) FROM child AS c", parentTarget, "public.parent"},
		{"correlated_exists_subquery_link", "SELECT 1 FROM child AS c WHERE EXISTS (SELECT 1 FROM grand AS q WHERE q.id = c.p.gid)", parentTarget, "public.parent"},
		{"update_where_link", "UPDATE child SET pid = 1 WHERE child.p.gid = 2", parentTarget, "public.parent"},
		{"delete_where_link", "DELETE FROM child WHERE child.p.gid = 2", parentTarget, "public.parent"},
		{"insert_on_conflict_link", "INSERT INTO child (pid) VALUES (1) ON CONFLICT (pid) DO UPDATE SET pid = 2 WHERE child.p.gid = 3", parentTarget, "public.parent"},
		{"unnest_arg_link", "SELECT u FROM child AS c, unnest(c.p.tags) AS u", parentTarget, "public.parent"},
		{"inner_link_shadows_outer_alias", "SELECT 1 FROM grand AS p WHERE EXISTS (SELECT 1 FROM child AS c WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"qualified_outer_ref_through_known_cte", "WITH q AS (SELECT STRUCT(1 AS gid) AS p) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE c.p.gid = 1)", parentTarget, "public.parent"},
		{"qualified_outer_ref_through_star_cte", "WITH q AS (SELECT * FROM grand) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE c.p.gid = 1)", parentTarget, "public.parent"},
		{"unqualified_outer_ref_absent_from_cte_cols", "WITH q AS (SELECT 1 AS other_col) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"two_item_from_unnest_alias", "SELECT p.gid FROM public.child, unnest(ARRAY[1]) AS u", parentTarget, "public.parent"},
		{"two_item_from_unnest_unaliased", "SELECT p.gid FROM public.child, unnest(ARRAY[1])", parentTarget, "public.parent"},
		{"two_item_from_unnest_uppercase", "SELECT p.gid FROM public.child, UNNEST(ARRAY[1])", parentTarget, "public.parent"},
		{"uppercase_unnest_does_not_shadow_uppercase_alias", `SELECT 1 FROM public.child AS "UNNEST" WHERE EXISTS (SELECT 1 FROM UNNEST(ARRAY[1]) WHERE "UNNEST".p.gid = 1)`, parentTarget, "public.parent"},
		{"subquery_unnest_col_list", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[1]) AS u(x) WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"subquery_unnest_no_col_list", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[1]) AS u WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"subquery_system_view", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM system.roles WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"cte_unaliased_literal", "WITH q AS (SELECT 1) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"cte_unaliased_call", "WITH q AS (SELECT count(*) FROM grand) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"cte_unaliased_binary_fold", "WITH q AS (SELECT id + 1 FROM grand) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)", parentTarget, "public.parent"},
		{"cte_unaliased_field_fold", "WITH q AS (SELECT (u).x FROM unnest(ARRAY[STRUCT(1 AS x)]) AS u) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)", parentTarget, "public.parent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      2,
					Outcome: history.OK,
					Request: &history.Request{
						TokenName: opt.Some("app"),
						RoleNames: []string{"app_role"},
						Body:      history.QueryRequest{Step: history.Step{SQL: tc.sql}},
					},
				}},
				Statements: [][]syntax.Statement{{parseStmt(t, tc.sql)}},
			}
			allows := func(_ []authz.RoleName, req authz.RequiredPrivilege) bool {
				return req.Privilege != authz.PrivSelect || req.Target != tc.denied
			}
			var findings checkcore.Findings
			CheckWithGrants(h, mv, &findings, allows)
			vs := findings.Violations()
			if len(vs) != 1 || vs[0].Invariant != "TN-3" || !strings.Contains(vs[0].Message, tc.want) {
				t.Fatalf("%s: got violations %+v, want 1 TN-3 violation for %s", tc.name, vs, tc.want)
			}
		})
	}
}

func TestCheckWithGrantsRespectsOpaqueAndCTEShadowing(t *testing.T) {
	mv, parentTarget, _ := linkModel(t)
	allows := func(_ []authz.RoleName, req authz.RequiredPrivilege) bool {
		return req.Privilege != authz.PrivSelect || req.Target != parentTarget
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"opaque_cte_shadows_outer_alias", "WITH q AS (SELECT id AS p FROM grand) SELECT 1 FROM child AS c WHERE EXISTS (SELECT 1 FROM q AS c WHERE c.p = 1)"},
		{"cte_name_shadows_catalog_table", "WITH child AS (SELECT id AS p FROM grand) SELECT child.p FROM child"},
		{"bare_cte_struct_col_no_from", "WITH q AS (SELECT STRUCT(1 AS gid) AS p) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)"},
		{"bare_cte_struct_col_with_from", "WITH q AS (SELECT STRUCT(1 AS gid) AS p FROM grand) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)"},
		{"bare_cte_star_unknown_cols", "WITH q AS (SELECT * FROM grand) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)"},
		{"bare_unnest_col_list", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[STRUCT(1 AS gid)]) AS u(p) WHERE p.gid = 1)"},
		{"sysview_alias_shadows_outer", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM system.roles AS c WHERE c.p = 1)"},
		{"unnest_alias_shadows_outer", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[1]) AS c(x) WHERE c.p = 1)"},
		{"unnest_alias_column_shadows_outer_link", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM unnest(ARRAY[STRUCT(1 AS gid)]) AS p WHERE (p).gid = 1)"},
		{"cte_field_fold_default_column_shadows_outer_link", "WITH q AS (SELECT (u).p FROM unnest(ARRAY[STRUCT(STRUCT(1 AS gid) AS p)]) AS u) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.gid = 1)"},
		{"unnest_uppercase_normalized_qualifier", "SELECT 1 FROM public.child AS unnest WHERE EXISTS (SELECT 1 FROM UNNEST(ARRAY[1]) WHERE unnest.p = 1)"},
		{"unknown_table_alias_shadows_outer", "SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM no_such_table AS c WHERE c.p = 1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      3,
					Outcome: history.OK,
					Request: &history.Request{
						TokenName: opt.Some("app"),
						RoleNames: []string{"app_role"},
						Body:      history.QueryRequest{Step: history.Step{SQL: tc.sql}},
					},
				}},
				Statements: [][]syntax.Statement{{parseStmt(t, tc.sql)}},
			}
			var findings checkcore.Findings
			CheckWithGrants(h, mv, &findings, allows)
			if vs := findings.Violations(); len(vs) != 0 {
				t.Fatalf("%s: got violations %+v, want 0", tc.name, vs)
			}
		})
	}
}

func TestCheckWithGrantsCTEFoldDefaultColumnShadowsOuterLink(t *testing.T) {
	mv, parentTarget, _ := linkModel(t)
	schemaName, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	grandName, err := types.ParseName("table", "grand")
	if err != nil {
		t.Fatal(err)
	}
	linkP, err := types.ParseName("link", "p")
	if err != nil {
		t.Fatal(err)
	}
	holder := catalog.NewTable(4)
	hgid, _ := holder.AddColumn("gid", types.Of(types.Int64))
	if _, err := holder.AddLink(catalog.NewLink(linkP, []catalog.ColumnID{hgid}, 3, schemaName, grandName, true, 0)); err != nil {
		t.Fatal(err)
	}
	mv.tables["public.holder"] = *holder

	sql := "WITH q AS (SELECT h.p.(id) FROM public.holder AS h) SELECT 1 FROM public.child AS c WHERE EXISTS (SELECT 1 FROM q WHERE p.id = 1)"
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      4,
			Outcome: history.OK,
			Request: &history.Request{
				TokenName: opt.Some("app"),
				RoleNames: []string{"app_role"},
				Body:      history.QueryRequest{Step: history.Step{SQL: sql}},
			},
		}},
		Statements: [][]syntax.Statement{{parseStmt(t, sql)}},
	}
	allows := func(_ []authz.RoleName, req authz.RequiredPrivilege) bool {
		return req.Privilege != authz.PrivSelect || req.Target != parentTarget
	}
	var findings checkcore.Findings
	CheckWithGrants(h, mv, &findings, allows)
	if vs := findings.Violations(); len(vs) != 0 {
		t.Fatalf("got violations %+v, want 0", vs)
	}
}

func TestCheckReportsUnexpectedAuthRefusals(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tok   opt.Val[string]
		roles []string
		code  string
		want  bool
	}{
		{"no_auth_unauthenticated", opt.None[string](), nil, "unauthenticated", true},
		{"no_auth_permission_denied", opt.None[string](), nil, "permission_denied", true},
		{"admin_permission_denied", opt.Some("admin"), []string{"admin"}, "permission_denied", true},
		{"admin_unauthenticated", opt.Some("admin"), []string{"admin"}, "unauthenticated", true},
		{"reader_permission_denied", opt.Some("reader"), []string{"reader"}, "permission_denied", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      7,
					Outcome: history.Fail,
					Code:    tc.code,
					Request: &history.Request{
						TokenName: tc.tok,
						RoleNames: tc.roles,
						Body:      history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
					},
				}},
			}
			var findings checkcore.Findings
			Check(h, nil, &findings)
			vs := findings.Violations()
			if tc.want && (len(vs) != 1 || vs[0].Invariant != "AU-1" || !strings.Contains(vs[0].Message, tc.code)) {
				t.Fatalf("Check(%s) = %+v, want 1 AU-1 violation containing %q", tc.name, vs, tc.code)
			}
			if !tc.want && len(vs) != 0 {
				t.Fatalf("Check(%s) = %+v, want no violations", tc.name, vs)
			}
		})
	}
}
