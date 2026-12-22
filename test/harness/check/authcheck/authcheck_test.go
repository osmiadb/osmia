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

func TestCheckWithGrantsCatchesAuthSkipsLinkSelect(t *testing.T) {
	parentName, _ := types.ParseName("table", "parent")
	schemaName, _ := types.ParseName("schema", "public")
	linkName, _ := types.ParseName("link", "p")
	child := catalog.NewTable(1)
	colID, _ := child.AddColumn("pid", types.Of(types.Int64))
	if _, err := child.AddLink(catalog.NewLink(linkName, []catalog.ColumnID{colID}, 2, schemaName, parentName, true, 0)); err != nil {
		t.Fatal(err)
	}
	parent := catalog.NewTable(2)
	_, _ = parent.AddColumn("id", types.Of(types.Int64))
	mv := stubModelView{tables: map[string]catalog.Table{
		"public.child":  *child,
		"public.parent": *parent,
	}}
	sql := "SELECT c.p.id FROM child AS c"
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      2,
			Outcome: history.OK,
			Request: &history.Request{
				TokenName: opt.Some("app"),
				RoleNames: []string{"app_role"},
				Body:      history.QueryRequest{Step: history.Step{SQL: sql}},
			},
		}},
		Statements: [][]syntax.Statement{{parseStmt(t, sql)}},
	}
	var findings checkcore.Findings
	parentTarget := authz.TableTarget(schemaName, parentName)
	allows := func(_ []authz.RoleName, req authz.RequiredPrivilege) bool {
		return req.Privilege != authz.PrivSelect || req.Target != parentTarget
	}
	CheckWithGrants(h, mv, &findings, allows)
	vs := findings.Violations()
	if len(vs) != 1 || vs[0].Invariant != "TN-3" || !strings.Contains(vs[0].Message, "public.parent") {
		t.Fatalf("got violations %+v, want 1 TN-3 violation for public.parent", vs)
	}
}
