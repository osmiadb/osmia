package tablecheck

import (
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The scenes of the load of the rules of the tables.
const (
	SceneUniqueContention                = "unique_value_inserts_overlap"
	SceneIndexedUpdates                  = "indexed_column_updates_overlap"
	SceneGeneratedUpdates                = "generated_and_check_updates_overlap"
	SceneTenantNumbers                   = "auto_increment_in_tenants_overlap"
	SceneParentDeleteChildInsert         = "parent_delete_and_child_insert_overlap"
	SceneParentDeleteChildInsertNoTenant = "parent_delete_and_child_insert_overlap_without_tenant"
	SceneManagerAndReports               = checkcore.SceneManagerAndReports
	ScenePathsWithoutTenant              = "paths_and_children_without_tenant"
	SceneEqualNumbers                    = checkcore.SceneEqualNumbers
	SceneSetAutoIncrementRaised          = "set_auto_increment_raised"
	SceneSetAutoIncrementKept            = "set_auto_increment_kept"
	SceneNumberAfterRaise                = "number_after_set_auto_increment"
	SceneAutoIncrementsTenant            = "auto_increments_read_of_a_tenant"
	SceneAutoIncrementsReadOnly          = "auto_increments_read_in_read_only_batch"
	SceneAutoIncrementsGlobal            = "auto_increments_read_without_tenant"
	SceneAutoIncrementsCross             = "auto_increments_read_cross_tenant"
)

// RuleSceneNames are the names of the scenes of the load of the rules of the
// tables.
var RuleSceneNames = []string{
	SceneUniqueContention, SceneIndexedUpdates, SceneGeneratedUpdates, SceneTenantNumbers,
	SceneParentDeleteChildInsert, SceneParentDeleteChildInsertNoTenant, SceneManagerAndReports,
	ScenePathsWithoutTenant, SceneEqualNumbers,
	SceneSetAutoIncrementRaised, SceneSetAutoIncrementKept, SceneNumberAfterRaise,
	SceneAutoIncrementsTenant, SceneAutoIncrementsReadOnly, SceneAutoIncrementsGlobal, SceneAutoIncrementsCross,
}

type ruleTarget struct {
	table, tenant, key string
	every              bool
}

func (a ruleTarget) same(b ruleTarget) bool {
	return a.table == b.table && a.key == b.key && (a.every || b.every || a.tenant == b.tenant)
}

type ruleBatch struct {
	op                 history.Op
	end                int
	uniques            []string
	indexed, generated bool
	numbered           []string
	deletes, children  []ruleTarget
}

// CountRuleScenes counts the scenes of the load of the rules of the tables
// that ops shows, reusing parsed statements when provided.
func CountRuleScenes(ops []history.Op, parsed [][]syntax.Statement, events int) checkcore.Scenes {
	s := checkcore.Scenes{}
	for _, name := range []string{SceneUniqueContention, SceneIndexedUpdates, SceneGeneratedUpdates, SceneTenantNumbers, SceneParentDeleteChildInsert, SceneParentDeleteChildInsertNoTenant, ScenePathsWithoutTenant} {
		s[name] = 0
	}
	var batches []ruleBatch
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		var stmts []syntax.Statement
		if i < len(parsed) {
			stmts = parsed[i]
		}
		if op.Request.Method() == history.MethodQuery && !op.Request.Tenant.IsSome() && op.Outcome == history.OK && len(op.Request.Steps()) == 1 &&
			op.Response != nil && len(op.Response.Results) == 1 && len(op.Response.Results[0].Rows) > 0 {
			var stmt syntax.Statement
			if len(stmts) == 1 {
				stmt = stmts[0]
			} else if p, err := syntax.Parse(op.Request.Steps()[0].SQL); err == nil {
				stmt = p.Statement
			}
			if isCrossTenantPathsAndChildren(stmt) {
				s[ScenePathsWithoutTenant]++
			}
		}
		if op.Request.Method() == history.MethodQuery {
			continue
		}
		b := ruleBatch{op: op, end: op.Ended}
		if b.end < 0 {
			b.end = events
		}
		tn, _ := op.Request.Tenant.Get()
		for j, step := range op.Request.Steps() {
			var stmt syntax.Statement
			if j < len(stmts) {
				stmt = stmts[j]
			}
			b.read(tn, step, stmt)
		}
		if op.Outcome != history.OK {
			b.numbered = nil
		}
		batches = append(batches, b)
	}
	for i, a := range batches {
		var unique, indexed, generated, numbered, child, plainChild bool
		for j, b := range batches {
			if i == j || a.op.Worker == b.op.Worker || a.op.Request.Life != b.op.Request.Life || a.op.Invoked > b.end || b.op.Invoked > a.end {
				continue
			}
			for _, u := range a.uniques {
				unique = unique || slices.Contains(b.uniques, u)
			}
			indexed = indexed || a.indexed && b.indexed
			generated = generated || a.generated && b.generated
			for _, tn := range a.numbered {
				numbered = numbered || slices.ContainsFunc(b.numbered, func(o string) bool { return o != tn })
			}
			for _, d := range a.deletes {
				for _, c := range b.children {
					if d.same(c) && d.table == workload.NpTable {
						plainChild = true
					} else if d.same(c) {
						child = true
					}
				}
			}
		}
		sceneFlags := map[string]bool{
			SceneUniqueContention: unique, SceneIndexedUpdates: indexed, SceneGeneratedUpdates: generated, SceneTenantNumbers: numbered,
			SceneParentDeleteChildInsert: child, SceneParentDeleteChildInsertNoTenant: plainChild,
		}
		for _, name := range slices.Sorted(maps.Keys(sceneFlags)) {
			if sceneFlags[name] {
				s[name]++
			}
		}
	}
	return s
}

func isCrossTenantPathsAndChildren(stmt syntax.Statement) bool {
	q, ok := stmt.(*syntax.Query)
	if !ok || !q.CrossTenant || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return false
	}
	sel := q.Selects[0]
	tbl, ok := sel.From.First.(*syntax.TableName)
	if !ok || tbl.Name.Schema != nil || tbl.Name.Name.Name != workload.EmTable || len(sel.Items) != 5 {
		return false
	}
	_, isArray := sel.Items[4].Expr.(*syntax.ArrayQuery)
	return isArray && sel.Items[4].Alias != nil && sel.Items[4].Alias.Name == "rs"
}

func (b *ruleBatch) read(tn string, step history.Step, stmt syntax.Statement) {
	if stmt == nil {
		p, perr := syntax.Parse(step.SQL)
		if perr != nil || p.Params != len(step.Params) {
			return
		}
		stmt = p.Statement
	}
	param := func(e syntax.Expr) (history.Value, bool) {
		x, ok := e.(*syntax.Param)
		if !ok {
			return history.Value{}, false
		}
		v, ok := sqlmodel.ParamOf(step.Params, x)
		return v, ok && !v.IsNull()
	}
	switch s := stmt.(type) {
	case *syntax.Insert:
		if s.Table == nil {
			return
		}
		name := s.Table.Name.Name
		col := func(tuple []syntax.Expr, c string) (history.Value, bool) {
			k := slices.IndexFunc(s.Columns, func(n *syntax.Ident) bool { return n.Name == c })
			if k < 0 || k >= len(tuple) {
				return history.Value{}, false
			}
			return param(tuple[k])
		}
		for _, tuple := range s.Values {
			rowTenant := tn
			if g, ok := col(tuple, "g"); ok && tn == "" && g.String != nil {
				rowTenant = *g.String
			}
			switch name {
			case workload.NpTable:
				if u, ok := col(tuple, "u"); ok {
					b.uniques = append(b.uniques, history.RowText([]history.Value{u}))
				}
			case workload.ApTable:
				b.numbered = append(b.numbered, rowTenant)
			case workload.NcTable, workload.AcTable:
				if p, ok := col(tuple, "p"); ok {
					parent := map[string]string{workload.NcTable: workload.NpTable, workload.AcTable: workload.ApTable}[name]
					b.children = append(b.children, ruleTarget{table: parent, tenant: rowTenant, key: history.RowText([]history.Value{p})})
				}
			}
		}
	case *syntax.Update:
		for _, a := range s.Set {
			b.indexed = b.indexed || s.Table.Name.Name == workload.NpTable && a.Column.Name == "c"
			b.generated = b.generated || s.Table.Name.Name == workload.ApTable && a.Column.Name == "n"
		}
	case *syntax.Delete:
		if s.Table == nil {
			return
		}
		name := s.Table.Name.Name
		w, ok := s.Where.(*syntax.Binary)
		if (name != workload.NpTable && name != workload.ApTable) || !ok || w.Op != syntax.OpEq {
			return
		}
		if key, ok := param(w.R); ok {
			b.deletes = append(b.deletes, ruleTarget{table: name, tenant: tn, key: history.RowText([]history.Value{key}), every: tn == "" && name == workload.ApTable})
		}
	}
}
