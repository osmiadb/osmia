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

type callerInfo struct {
	roles       []authz.RoleName
	hasAdmin    bool
	hasMonitor  bool
	hasReadAll  bool
	readAllOnly bool
	hasTenant   bool
}

type tableOrigin struct {
	def      catalog.Table
	schema   string
	table    string
	alias    string
	hasAlias bool
	outer    *tableOrigin
}

type checkEnv struct {
	op       history.Op
	caller   callerInfo
	cross    bool
	m        checkcore.ModelView
	findings *checkcore.Findings
	allows   GrantFunc
}

func (e checkEnv) withCross(cross bool) checkEnv {
	e.cross = e.cross || cross
	return e
}

func newCaller(req *history.Request) callerInfo {
	roles := parseRoles(req.RoleNames)
	hasAdmin := slices.Contains(roles, authz.RoleAdmin())
	hasMonitor := slices.Contains(roles, authz.RoleMonitor())
	hasReadAll := slices.Contains(roles, authz.RoleReadAll())
	return callerInfo{
		roles:       roles,
		hasAdmin:    hasAdmin,
		hasMonitor:  hasMonitor,
		hasReadAll:  hasReadAll,
		readAllOnly: hasReadAll && !hasAdmin && !hasMonitor && len(roles) == 1,
		hasTenant:   req.Tenant.IsSome(),
	}
}

// Check verifies TN-3 system-view scope invariants on authenticated operations
// in h. It passes allows=nil because checkcore.ModelView carries no grant
// state; callers with grant state invoke CheckWithGrants.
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
		env := checkEnv{
			op:       op,
			caller:   newCaller(op.Request),
			m:        m,
			findings: findings,
			allows:   allows,
		}
		for _, st := range h.Statements[i] {
			checkStmt(env, st)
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

func (e checkEnv) resolveOrigin(name *syntax.ObjectName, alias *syntax.Ident, outer *tableOrigin) *tableOrigin {
	if name == nil || e.allows == nil || e.m == nil || e.caller.hasAdmin || e.caller.hasReadAll {
		return outer
	}
	schema := catalog.PublicName
	if name.Schema != nil {
		schema = name.Schema.Name
	}
	table := name.Name.Name
	def, found := e.m.LatestTable(schema + "." + table)
	if !found {
		return outer
	}
	al := table
	hasAlias := alias != nil
	if hasAlias {
		al = alias.Name
	}
	return &tableOrigin{
		def:      def,
		schema:   schema,
		table:    table,
		alias:    al,
		hasAlias: hasAlias,
		outer:    outer,
	}
}

func checkStmt(env checkEnv, st syntax.Statement) {
	switch s := st.(type) {
	case *syntax.Query:
		checkQuery(env.withCross(s.CrossTenant), s, nil)
	case *syntax.Explain:
		checkStmt(env, s.Statement)
	case *syntax.StartJob:
		checkStmt(env.withCross(s.CrossTenant), s.Statement)
	case *syntax.Update:
		origin := env.resolveOrigin(s.Table, s.Alias, nil)
		for _, a := range s.Set {
			checkExpr(env, a.Value, origin)
		}
		checkExpr(env, s.Where, origin)
		checkOrder(env, s.OrderBy, s.OrderSwitch, origin)
		checkExpr(env, s.Limit, origin)
		checkSelectItems(env, s.Returning, origin)
	case *syntax.Delete:
		var origin *tableOrigin
		if s.DeadLetters == nil {
			origin = env.resolveOrigin(s.Table, s.Alias, nil)
		}
		checkExpr(env, s.Where, origin)
		checkOrder(env, s.OrderBy, s.OrderSwitch, origin)
		checkExpr(env, s.Limit, origin)
		checkSelectItems(env, s.Returning, origin)
	case *syntax.Insert:
		for _, row := range s.Values {
			for _, expr := range row {
				checkExpr(env, expr, nil)
			}
		}
		if s.Query != nil {
			checkQuery(env.withCross(s.Query.CrossTenant), s.Query, nil)
		}
		var origin *tableOrigin
		if s.DeadLetters == nil {
			origin = env.resolveOrigin(s.Table, nil, nil)
		}
		if s.OnConflict != nil {
			for _, a := range s.OnConflict.Set {
				checkExpr(env, a.Value, origin)
			}
			checkExpr(env, s.OnConflict.Where, origin)
		}
		checkSelectItems(env, s.Returning, origin)
	default:
		syntax.Walk(st, func(n syntax.Node) syntax.WalkAction {
			if q, ok := n.(*syntax.Query); ok {
				checkQuery(env.withCross(q.CrossTenant), q, nil)
				return syntax.WalkSkip
			}
			return syntax.WalkContinue
		})
	}
}

func checkQuery(env checkEnv, q *syntax.Query, outer *tableOrigin) {
	for _, cte := range q.With {
		if cte != nil && cte.Query != nil {
			checkQuery(env.withCross(cte.Query.CrossTenant), cte.Query, outer)
		}
	}
	var orderOrigin *tableOrigin
	for i, sel := range q.Selects {
		if sel == nil {
			continue
		}
		orig := checkSelect(env, sel, outer)
		if i == 0 && len(q.Selects) == 1 {
			orderOrigin = orig
		}
	}
	if orderOrigin == nil {
		orderOrigin = outer
	}
	checkOrder(env, q.OrderBy, q.OrderSwitch, orderOrigin)
	checkExpr(env, q.Limit, orderOrigin)
}

func checkSelect(env checkEnv, sel *syntax.Select, outer *tableOrigin) *tableOrigin {
	origin := outer
	if sel.From != nil {
		if tn, ok := sel.From.First.(*syntax.TableName); ok && tn.Name != nil {
			if tn.Name.Schema != nil && tn.Name.Schema.Name == catalog.SystemName {
				checkSystemView(env, tn.Name.Name.Name)
			} else {
				origin = env.resolveOrigin(tn.Name, tn.Alias, outer)
			}
		} else if tf, ok := sel.From.First.(*syntax.TableFunc); ok {
			for _, arg := range tf.Args {
				checkExpr(env, arg, outer)
			}
		}
		if sel.From.Unnest != nil {
			for _, arg := range sel.From.Unnest.Args {
				checkExpr(env, arg, origin)
			}
		}
	}
	checkSelectItems(env, sel.Items, origin)
	checkExpr(env, sel.Where, origin)
	checkExpr(env, sel.Having, origin)
	for _, g := range sel.GroupBy {
		checkExpr(env, g, origin)
	}
	if sel.Fill != nil {
		checkExpr(env, sel.Fill.From, origin)
		checkExpr(env, sel.Fill.To, origin)
		checkExpr(env, sel.Fill.Step, origin)
		checkExpr(env, sel.Fill.TimeZone, origin)
	}
	return origin
}

func checkSelectItems(env checkEnv, items []*syntax.SelectItem, origin *tableOrigin) {
	for _, item := range items {
		if item != nil {
			checkExpr(env, item.Expr, origin)
		}
	}
}

func checkOrder(env checkEnv, items []*syntax.OrderItem, sw *syntax.OrderSwitch, origin *tableOrigin) {
	for _, item := range items {
		if item != nil {
			checkExpr(env, item.Expr, origin)
		}
	}
	if sw == nil {
		return
	}
	checkExpr(env, sw.Param, origin)
	checkExpr(env, sw.Default, origin)
	for _, br := range sw.Branches {
		if br == nil {
			continue
		}
		checkExpr(env, br.Label, origin)
		for _, item := range br.OrderBy {
			if item != nil {
				checkExpr(env, item.Expr, origin)
			}
		}
	}
}

func checkExpr(env checkEnv, expr syntax.Expr, origin *tableOrigin) {
	if expr == nil {
		return
	}
	syntax.Walk(expr, func(n syntax.Node) syntax.WalkAction {
		switch x := n.(type) {
		case *syntax.Query:
			checkQuery(env.withCross(x.CrossTenant), x, origin)
			return syntax.WalkSkip
		case *syntax.Fold:
			if origin != nil {
				if ref, ok := x.First.(*syntax.ColumnRef); ok {
					allowSingle := len(x.Steps) > 0 && (x.Steps[0].Op == syntax.OpProject || x.Steps[0].Op == syntax.OpField)
					cur := checkLinkPath(env, origin, ref.Parts, allowSingle)
					for _, st := range x.Steps {
						switch st.Op {
						case syntax.OpField:
							if cur != nil && st.Name != nil {
								cur = stepLinkTarget(env, cur, st.Name.Name)
							}
						case syntax.OpProject:
							if cur != nil {
								checkProjectItems(env, cur, st.Project)
							}
							cur = nil
						case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
							syntax.OpEq, syntax.OpNe, syntax.OpLt, syntax.OpLe, syntax.OpGt, syntax.OpGe,
							syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex:
							checkExpr(env, st.Y, origin)
							cur = nil
						}
					}
					return syntax.WalkSkip
				}
			}
		case *syntax.ColumnRef:
			if origin != nil {
				checkLinkPath(env, origin, x.Parts, false)
			}
		}
		return syntax.WalkContinue
	})
}

func checkSystemView(env checkEnv, name string) {
	v, ok := systemviews.Lookup(name)
	if !ok {
		return
	}
	spec := catalog.SystemViewSpecOf(v)
	mode := catalog.ModeNoTenant
	if env.caller.hasTenant {
		mode = catalog.ModeTenant
	}
	if env.cross {
		mode = catalog.ModeCrossTenant
	}
	if !spec.Allows(mode) {
		env.findings.AddViolation("TN-3", "operation %d read system.%s in forbidden mode %d", env.op.ID, name, mode)
		return
	}
	if mode == catalog.ModeCrossTenant && !env.caller.hasMonitor && !env.caller.hasAdmin {
		env.findings.AddViolation("TN-3", "operation %d read CROSS TENANT system.%s without monitor or admin role", env.op.ID, name)
		return
	}
	if mode == catalog.ModeNoTenant && env.caller.readAllOnly &&
		(spec.Category == authz.Category1B || spec.Category == authz.Category2 || spec.Category == authz.Category4) {
		env.findings.AddViolation("TN-3", "operation %d read system.%s with read_all alone", env.op.ID, name)
	}
}

func stepLinkTarget(env checkEnv, cur *catalog.Table, name string) *catalog.Table {
	lnk, ok := cur.LinkByName(name)
	if !ok {
		return nil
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
		if !env.allows(env.caller.roles, req) {
			env.findings.AddViolation("TN-3", "operation %d traversed LINK %s to %s.%s without SELECT privilege", env.op.ID, lnk.Name, targetSchema, lnk.TargetName)
			return nil
		}
	}
	next, found := env.m.LatestTable(targetSchema + "." + lnk.TargetName)
	if !found {
		return nil
	}
	return &next
}

func checkLinkPath(env checkEnv, origin *tableOrigin, parts []*syntax.Ident, allowSingle bool) *catalog.Table {
	if origin == nil || len(parts) == 0 {
		return nil
	}
	if len(parts) < 2 && !allowSingle {
		return nil
	}
	var (
		start *catalog.Table
		idx   int
	)
	for o := origin; o != nil; o = o.outer {
		if !o.hasAlias && len(parts) >= 2 && parts[0].Name == o.schema && parts[1].Name == o.table {
			start, idx = &o.def, 2
			break
		}
		if parts[0].Name == o.alias {
			start, idx = &o.def, 1
			break
		}
	}
	if start == nil {
		for o := origin; o != nil; o = o.outer {
			if _, ok := o.def.LinkByName(parts[0].Name); ok {
				start, idx = &o.def, 0
				break
			}
			if _, ok := o.def.ColumnIndexByName(parts[0].Name); ok {
				return nil
			}
		}
	}
	if start == nil {
		return nil
	}
	cur := start
	for idx < len(parts) {
		next := stepLinkTarget(env, cur, parts[idx].Name)
		if next == nil {
			return nil
		}
		cur = next
		idx++
	}
	return cur
}

func checkProjectItems(env checkEnv, cur *catalog.Table, items []*syntax.ProjectItem) {
	for _, it := range items {
		if it == nil {
			continue
		}
		next := cur
		for _, part := range it.Parts {
			if next == nil {
				break
			}
			next = stepLinkTarget(env, next, part.Name)
		}
		if next != nil && len(it.Items) > 0 {
			checkProjectItems(env, next, it.Items)
		}
	}
}
