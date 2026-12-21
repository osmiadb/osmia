package sharedcheck

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// StaticRefusal returns why the server refuses req with INVALID_REQUEST before
// its statements run, or "" when no rule refuses it, and the violated invariant.
func StaticRefusal(req *history.Request, stmts []syntax.Statement, scopes map[string]TableScope) (why, inv string) {
	for j, s := range stmts {
		if ex, ok := s.(*syntax.Explain); ok {
			s = ex.Statement
		}
		switch st := s.(type) {
		case *syntax.Update:
			if st.OrderSwitch != nil {
				return fmt.Sprintf("statement %d uses ORDER BY SWITCH in an UPDATE", j), "TX-3"
			}
		case *syntax.Delete:
			if st.OrderSwitch != nil {
				return fmt.Sprintf("statement %d uses ORDER BY SWITCH in a DELETE", j), "TX-3"
			}
		}
		q, _ := s.(*syntax.Query)
		tn, hasTn := req.Tenant.Get()
		cross := q != nil && q.CrossTenant
		if cross && hasTn {
			return fmt.Sprintf("statement %d of a request with the tenant %s is CROSS TENANT, which only a Query without a tenant sends", j, tn), "TN-1"
		}
		if cross && req.Method() != history.MethodQuery {
			return fmt.Sprintf("statement %d is CROSS TENANT, which only a Query without a tenant sends", j), "TX-3"
		}
		write, rows := WrittenTable(s)
		if !rows {
			continue
		}
		var names []string
		if write != "" {
			names = append(names, write)
		}
		StmtReadTables(s, func(name string) {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		})
		for _, name := range names {
			sc, known := scopes[name]
			if !known {
				continue
			}
			switch {
			case cross && sc.global():
				return fmt.Sprintf("statement %d is CROSS TENANT, and reads the GLOBAL table %s", j, name), "TX-3"
			case cross:
			case hasTn && sc.global():
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the GLOBAL table %s", j, tn, name), "TN-1"
			case hasTn && sc.TenantType != "" && sc.TenantType != workload.RefTypeName(tn):
				return fmt.Sprintf("statement %d of a request with the tenant %s reads or writes the table %s of the tenant type %s", j, tn, name, sc.TenantType), "TN-1"
			case hasTn && sc.Shared && name == write:
				return fmt.Sprintf("statement %d of a request with the tenant %s writes the SHARED table %s", j, tn, name), "TX-3"
			case !hasTn && sc.TenantType != "":
				return fmt.Sprintf("statement %d of a request without a tenant and without CROSS TENANT reads or writes the table %s with TENANT KEY", j, name), "TX-3"
			}
		}
		if col := assignedKeyColumn(s, scopes); col != "" {
			return fmt.Sprintf("statement %d assigns the column %s of the primary key of the table %s", j, col, write), "TX-3"
		}
		if cross {
			if why := uncorrelatedTenantSubquery(q, scopes); why != "" {
				return fmt.Sprintf("statement %d is CROSS TENANT, and %s", j, why), "TX-3"
			}
		}
	}
	return "", ""
}

func assignedKeyColumn(s syntax.Statement, scopes map[string]TableScope) string {
	var table string
	var set []*syntax.Assignment
	switch st := s.(type) {
	case *syntax.Update:
		table, set = st.Table.Name.Name, st.Set
	case *syntax.Insert:
		if st.Table == nil || st.OnConflict == nil {
			return ""
		}
		table, set = st.Table.Name.Name, st.OnConflict.Set
	default:
		return ""
	}
	sc, known := scopes[table]
	if !known {
		return ""
	}
	for _, a := range set {
		if strings.Contains(","+sc.PK, ","+a.Column.Name+",") {
			return a.Column.Name
		}
	}
	return ""
}

// WrittenTable returns the table whose rows s writes, or "" for a query or a
// write of no table. rows reports whether s reads or writes table rows.
func WrittenTable(s syntax.Statement) (name string, rows bool) {
	switch st := s.(type) {
	case *syntax.Query:
		return "", true
	case *syntax.Insert:
		if st.Table != nil {
			return st.Table.Name.Name, true
		}
		return "", true
	case *syntax.Update:
		return st.Table.Name.Name, true
	case *syntax.Delete:
		if st.Table != nil {
			return st.Table.Name.Name, true
		}
		return "", true
	case *syntax.TruncateTable:
		return st.Table.Name.Name, true
	}
	return "", false
}

func uncorrelatedTenantSubquery(q *syntax.Query, scopes map[string]TableScope) string {
	var why string
	for _, sel := range q.Selects {
		if sel.From == nil {
			continue
		}
		_, outer, err := checkcore.FromName(sel.From.First)
		if err != nil {
			continue
		}
		exprs := []syntax.Expr{sel.Where}
		for _, it := range sel.Items {
			exprs = append(exprs, it.Expr)
		}
		for _, e := range exprs {
			_ = checkcore.ExprQueries(e, func(sub *syntax.Query) error {
				if why == "" {
					why = subqueryBreaksCross(sub, outer, scopes)
				}
				return nil
			})
		}
	}
	return why
}

func subqueryBreaksCross(sub *syntax.Query, outer string, scopes map[string]TableScope) string {
	for _, sel := range sub.Selects {
		if sel.From == nil {
			continue
		}
		name, inner, err := checkcore.FromName(sel.From.First)
		if err != nil || inner == outer {
			continue
		}
		sc, known := scopes[name]
		if !known || sc.TenantType == "" {
			continue
		}
		correlated := false
		visit := func(x syntax.Expr) error {
			if ref, ok := x.(*syntax.ColumnRef); ok && len(ref.Parts) >= 2 && ref.Parts[0].Name == outer {
				correlated = true
			}
			return nil
		}
		_ = sqlmodel.WalkExpr(sel.Where, visit)
		for _, it := range sel.Items {
			_ = sqlmodel.WalkExpr(it.Expr, visit)
		}
		if !correlated {
			continue
		}
		var terms []syntax.Expr
		if ch, ok := sel.Where.(*syntax.Chain); ok && ch.Op == syntax.OpAnd {
			terms = ch.Terms
		} else if sel.Where != nil {
			terms = []syntax.Expr{sel.Where}
		}
		if !slices.ContainsFunc(terms, func(t syntax.Expr) bool { return equatesTenantKey(t, inner, sc.TenantKey, outer) }) {
			return fmt.Sprintf("its correlated subquery on the table %s with TENANT KEY does not equate its TENANT KEY column with a column of %s", name, outer)
		}
	}
	return ""
}

func equatesTenantKey(t syntax.Expr, inner, key, outer string) bool {
	b, ok := t.(*syntax.Binary)
	if !ok || b.Op != syntax.OpEq {
		return false
	}
	isKey := func(e syntax.Expr) bool {
		ref, ok := e.(*syntax.ColumnRef)
		return ok && len(ref.Parts) == 2 && ref.Parts[0].Name == inner && ref.Parts[1].Name == key
	}
	isOuter := func(e syntax.Expr) bool {
		ref, ok := e.(*syntax.ColumnRef)
		return ok && len(ref.Parts) == 2 && ref.Parts[0].Name == outer
	}
	return isKey(b.L) && isOuter(b.R) || isOuter(b.L) && isKey(b.R)
}
