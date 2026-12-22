package authcheck

import (
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// GrantFunc reports whether the caller's roles hold req.
type GrantFunc func(roles []authz.RoleName, req authz.RequiredPrivilege) bool

// Check verifies TN-3 system-view scope invariants on authenticated operations
// in h. Operations without TokenName are skipped so unauthenticated runs
// produce no findings.
func Check(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings) {
	CheckWithGrants(h, m, findings, nil)
}

// CheckWithGrants verifies TN-3 system-view scope invariants and, when allows
// is non-nil, verifies SELECT on every table reached through a LINK traversal.
func CheckWithGrants(h *checkcore.HistoryIndex, m checkcore.ModelView, findings *checkcore.Findings, allows GrantFunc) {
	if h == nil || findings == nil {
		return
	}
	for i, op := range h.Ops {
		if op.Outcome != history.OK || op.Request == nil || !op.Request.TokenName.IsSome() {
			continue
		}
		if i >= len(h.Statements) {
			continue
		}
		roles := parseRoles(op.Request.RoleNames)
		hasAdmin := slices.Contains(roles, authz.RoleAdmin())
		hasMonitor := slices.Contains(roles, authz.RoleMonitor())
		hasReadAll := slices.Contains(roles, authz.RoleReadAll())
		readAllOnly := hasReadAll && !hasAdmin && !hasMonitor && len(roles) == 1
		hasTenant := op.Request.Tenant.IsSome()
		for _, st := range h.Statements[i] {
			checkStmt(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, st, m, findings, allows)
		}
	}
}

func parseRoles(names []string) []authz.RoleName {
	out := make([]authz.RoleName, 0, len(names))
	for _, n := range names {
		if r, err := authz.ParseRoleName(n); err == nil {
			out = append(out, r)
		}
	}
	return out
}

func checkStmt(
	op history.Op,
	roles []authz.RoleName,
	hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant bool,
	st syntax.Statement,
	m checkcore.ModelView,
	findings *checkcore.Findings,
	allows GrantFunc,
) {
	switch s := st.(type) {
	case *syntax.Query:
		checkQuery(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, s, s.CrossTenant, m, findings, allows)
	case *syntax.Explain:
		checkStmt(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, s.Statement, m, findings, allows)
	case *syntax.Insert:
		if s.Query != nil {
			checkQuery(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, s.Query, s.Query.CrossTenant, m, findings, allows)
		}
	default:
		syntax.Walk(st, func(n syntax.Node) syntax.WalkAction {
			if q, ok := n.(*syntax.Query); ok {
				checkQuery(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, q, q.CrossTenant, m, findings, allows)
				return syntax.WalkSkip
			}
			return syntax.WalkContinue
		})
	}
}

func checkQuery(
	op history.Op,
	roles []authz.RoleName,
	hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant bool,
	q *syntax.Query,
	cross bool,
	m checkcore.ModelView,
	findings *checkcore.Findings,
	allows GrantFunc,
) {
	for _, cte := range q.With {
		if cte != nil && cte.Query != nil {
			checkQuery(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, cte.Query, cross || cte.Query.CrossTenant, m, findings, allows)
		}
	}
	for _, sel := range q.Selects {
		if sel == nil {
			continue
		}
		checkSelect(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, sel, cross, m, findings, allows)
	}
}

func checkSelect(
	op history.Op,
	roles []authz.RoleName,
	hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant bool,
	sel *syntax.Select,
	cross bool,
	m checkcore.ModelView,
	findings *checkcore.Findings,
	allows GrantFunc,
) {
	var origin *catalog.Table
	var originAlias string
	if sel.From != nil {
		if tn, ok := sel.From.First.(*syntax.TableName); ok && tn.Name != nil {
			if tn.Name.Schema != nil && tn.Name.Schema.Name == catalog.SystemName {
				checkSystemView(op, hasAdmin, hasMonitor, readAllOnly, hasTenant, cross, tn.Name.Name.Name, findings)
			} else if allows != nil && m != nil && !hasAdmin && !hasReadAll {
				schema := catalog.PublicName
				if tn.Name.Schema != nil {
					schema = tn.Name.Schema.Name
				}
				if def, found := m.LatestTable(schema + "." + tn.Name.Name.Name); found {
					d := def
					origin = &d
					originAlias = tn.Name.Name.Name
					if tn.Alias != nil {
						originAlias = tn.Alias.Name
					}
				}
			}
		}
	}
	checkSub := func(n syntax.Node) syntax.WalkAction {
		if sub, ok := n.(*syntax.Query); ok {
			checkQuery(op, roles, hasAdmin, hasMonitor, hasReadAll, readAllOnly, hasTenant, sub, cross || sub.CrossTenant, m, findings, allows)
			return syntax.WalkSkip
		}
		if origin != nil {
			if ref, ok := n.(*syntax.ColumnRef); ok {
				checkLinkPath(op, roles, origin, originAlias, ref.Parts, m, findings, allows)
			}
		}
		return syntax.WalkContinue
	}
	for _, item := range sel.Items {
		if item != nil && item.Expr != nil {
			syntax.Walk(item.Expr, checkSub)
		}
	}
	if sel.Where != nil {
		syntax.Walk(sel.Where, checkSub)
	}
	if sel.Having != nil {
		syntax.Walk(sel.Having, checkSub)
	}
	for _, g := range sel.GroupBy {
		syntax.Walk(g, checkSub)
	}
}

func checkSystemView(
	op history.Op,
	hasAdmin, hasMonitor, readAllOnly, hasTenant, cross bool,
	name string,
	findings *checkcore.Findings,
) {
	v, ok := systemviews.Lookup(name)
	if !ok {
		return
	}
	spec := catalog.SystemViewSpecOf(v)
	mode := catalog.ModeNoTenant
	if hasTenant {
		mode = catalog.ModeTenant
	}
	if cross {
		mode = catalog.ModeCrossTenant
	}
	if !spec.Allows(mode) {
		findings.AddViolation("TN-3", "operation %d read system.%s in forbidden mode %d", op.ID, name, mode)
		return
	}
	if mode == catalog.ModeCrossTenant && !hasMonitor && !hasAdmin {
		findings.AddViolation("TN-3", "operation %d read CROSS TENANT system.%s without monitor or admin role", op.ID, name)
		return
	}
	if mode == catalog.ModeNoTenant && (spec.Category == authz.Category1B || spec.Category == authz.Category2) && readAllOnly {
		findings.AddViolation("TN-3", "operation %d read system.%s with read_all alone", op.ID, name)
	}
}

func checkLinkPath(
	op history.Op,
	roles []authz.RoleName,
	origin *catalog.Table,
	alias string,
	parts []*syntax.Ident,
	m checkcore.ModelView,
	findings *checkcore.Findings,
	allows GrantFunc,
) {
	if len(parts) < 2 {
		return
	}
	idx := 0
	if parts[0].Name == alias {
		idx = 1
	}
	cur := origin
	for idx < len(parts) {
		lnk, ok := cur.LinkByName(parts[idx].Name)
		if !ok {
			return
		}
		targetSchema := lnk.TargetSchema
		if targetSchema == "" {
			targetSchema = catalog.PublicName
		}
		sn, err1 := types.ParseName("schema", targetSchema)
		on, err2 := types.ParseName("table", lnk.TargetName)
		if err1 == nil && err2 == nil {
			req := authz.RequiredPrivilege{
				Privilege: authz.PrivSelect,
				Target:    authz.TableTarget(sn, on),
			}
			if !allows(roles, req) {
				findings.AddViolation("TN-3", "operation %d traversed LINK %s to %s.%s without SELECT privilege", op.ID, lnk.Name, targetSchema, lnk.TargetName)
				return
			}
		}
		next, found := m.LatestTable(targetSchema + "." + lnk.TargetName)
		if !found {
			return
		}
		cur = &next
		idx++
	}
}
