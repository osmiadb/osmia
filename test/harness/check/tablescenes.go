package check

import (
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scenes of the load of the rules of the tables. The harness counts
// most of them from the history, and the others from the committed entries
// while CheckTransactions checks them.
const (
	// SceneUniqueContention is a batch that inserts a value of the unique
	// column of npTable, and that overlaps a batch of another worker that
	// inserts the same value.
	SceneUniqueContention = "unique_value_inserts_overlap"
	// SceneIndexedUpdates is a batch that updates the indexed column of
	// npTable, and that overlaps a batch of another worker that updates it.
	SceneIndexedUpdates = "indexed_column_updates_overlap"
	// SceneGeneratedUpdates is a batch that updates the column of apTable
	// that its generated column and its CHECK constraints read, and that
	// overlaps a batch of another worker that updates it.
	SceneGeneratedUpdates = "generated_and_check_updates_overlap"
	// SceneTenantNumbers is a batch that succeeded and inserted rows into
	// apTable, whose key is AUTO_INCREMENT, in a tenant, and that overlaps a
	// batch of another worker that succeeded and inserted such rows in
	// another tenant.
	SceneTenantNumbers = "auto_increment_in_tenants_overlap"
	// SceneParentDeleteChildInsert is a batch that deletes a row of apTable
	// and that overlaps a batch of another worker that inserts a row of
	// acTable that names it, in the same tenant.
	SceneParentDeleteChildInsert = "parent_delete_and_child_insert_overlap"
	// SceneParentDeleteChildInsertNoTenant is the same scene with the
	// tables without a tenant column: npTable and ncTable.
	SceneParentDeleteChildInsertNoTenant = "parent_delete_and_child_insert_overlap_without_tenant"
	// SceneManagerAndReports is a committed DELETE that deletes a row of
	// emTable and a row whose link names it.
	SceneManagerAndReports = "manager_and_reports_in_one_delete"
	// ScenePathsWithoutTenant is a Query without a tenant ID that follows
	// links with paths and reads the children of its rows with
	// ARRAY(<query>), and that returned rows.
	ScenePathsWithoutTenant = "paths_and_children_without_tenant"
	// SceneEqualNumbers is a committed entry with a row of apTable whose
	// key, which the counter of its tenant gave, is the key of a row of
	// another tenant.
	SceneEqualNumbers = "equal_auto_increment_keys_in_two_tenants"
	// SceneSetAutoIncrementRaised is a committed SET AUTO_INCREMENT of the
	// counter of apTable to a value above 0, and SceneSetAutoIncrementKept
	// one whose counter was already at that value or above it, which it
	// kept. SceneNumberAfterRaise is a number that a batch took from such a
	// counter after its SET AUTO_INCREMENT.
	SceneSetAutoIncrementRaised = "set_auto_increment_raised"
	SceneSetAutoIncrementKept   = "set_auto_increment_kept"
	SceneNumberAfterRaise       = "number_after_set_auto_increment"
	// The reads of system.auto_increments (AutoIncrementsSQL) that
	// succeeded: with a tenant in a Query and in a read_only batch, each
	// with a row of a counter; without a tenant, with no row; and with CROSS
	// TENANT, with a row of a counter.
	SceneAutoIncrementsTenant   = "auto_increments_read_of_a_tenant"
	SceneAutoIncrementsReadOnly = "auto_increments_read_in_read_only_batch"
	SceneAutoIncrementsGlobal   = "auto_increments_read_without_tenant"
	SceneAutoIncrementsCross    = "auto_increments_read_cross_tenant"
)

// RuleSceneNames are the names of the scenes of the load of the rules of the
// tables. A run of many faults on servers reaches each of them: a single
// run reaches only some of them.
var RuleSceneNames = []string{
	SceneUniqueContention, SceneIndexedUpdates, SceneGeneratedUpdates, SceneTenantNumbers,
	SceneParentDeleteChildInsert, SceneParentDeleteChildInsertNoTenant, SceneManagerAndReports,
	ScenePathsWithoutTenant, SceneEqualNumbers,
	SceneSetAutoIncrementRaised, SceneSetAutoIncrementKept, SceneNumberAfterRaise,
	SceneAutoIncrementsTenant, SceneAutoIncrementsReadOnly, SceneAutoIncrementsGlobal, SceneAutoIncrementsCross,
}

// ruleTarget names a row of a table of the rules by the text of its key in
// a tenant, or in every tenant for a batch without a tenant ID that writes
// a table with a tenant column ("" in tenant and every).
type ruleTarget struct {
	table, tenant, key string
	every              bool
}

// same reports whether a and b can name one row.
func (a ruleTarget) same(b ruleTarget) bool {
	return a.table == b.table && a.key == b.key && (a.every || b.every || a.tenant == b.tenant)
}

// ruleBatch is what a batch of the load does on the tables of the rules.
type ruleBatch struct {
	op  history.Op
	end int
	// uniques are the texts of the values of the unique column of npTable
	// that it inserts.
	uniques []string
	// indexed and generated say that it updates the indexed column of
	// npTable, and the column of apTable that its generated column reads.
	indexed, generated bool
	// numbered are the tenants of the rows of apTable that it inserts.
	numbered []string
	// deletes are the parents that it deletes, and children the parents
	// that the children that it inserts name.
	deletes, children []ruleTarget
}

// CountRuleScenes counts the scenes of the load of the rules of the tables
// that the history of ops, with events events, shows. An operation that has
// no end overlaps each later operation of its life.
func CountRuleScenes(ops []history.Op, events int) Scenes {
	return countRuleScenes(ops, nil, events)
}

// CountRuleScenes counts the scenes of the load of the rules of the tables
// on the history that c checked, reusing its parsed statements.
func (c *TxChecker) CountRuleScenes(events int) Scenes {
	return countRuleScenes(c.ops, c.statements, events)
}

func countRuleScenes(ops []history.Op, parsed [][]syntax.Statement, events int) Scenes {
	s := Scenes{}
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
		for name, ok := range map[string]bool{
			SceneUniqueContention: unique, SceneIndexedUpdates: indexed, SceneGeneratedUpdates: generated, SceneTenantNumbers: numbered,
			SceneParentDeleteChildInsert: child, SceneParentDeleteChildInsertNoTenant: plainChild,
		} {
			if ok {
				s[name]++
			}
		}
	}
	return s
}

// isCrossTenantPathsAndChildren reports whether stmt is a CROSS TENANT query
// with the projection and FROM target of workload.PathsAndChildren.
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

// read notes what the statement step of a batch with the tenant ID tn does
// on the tables of the rules, reusing stmt when already parsed.
func (b *ruleBatch) read(tn string, step history.Step, stmt syntax.Statement) {
	if stmt == nil {
		p, perr := syntax.Parse(step.SQL)
		if perr != nil || p.Params != len(step.Params) {
			return
		}
		stmt = p.Statement
	}
	// param returns the value of e when it is a parameter that is not
	// NULL.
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
