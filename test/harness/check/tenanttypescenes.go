package check

import (
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scenes of the load of the tenant types (test/harness/typeload.go). The checks of
// the transactions count them from the history and the committed entries,
// and a run on a server counts SceneRefKVMatched from its data directory.
const (
	// SceneSameIDTenantTypes is a tenant ID that committed writes of
	// tenants of two or more tenant types have.
	SceneSameIDTenantTypes = "same_tenant_id_in_tenant_types"
	// ScenePurgeSameIDTenant is a committed PURGE TENANT of a tenant whose
	// ID a tenant of another tenant type, with committed writes, has.
	ScenePurgeSameIDTenant = "purge_of_tenant_id_of_other_types"
	// SceneStaticRefused is a request that a rule of the modes or of the
	// primary key refuses (staticRefusal), which failed with
	// INVALID_REQUEST.
	SceneStaticRefused = "static_rule_refused"
	// SceneStaticRefusedUnknown is a request that a rule of staticRefusal
	// refuses, whose outcome is unknown: its client cut its connection, or
	// the server ended, or did not answer.
	SceneStaticRefusedUnknown = "static_rule_refused_outcome_unknown"
	// SceneCrossCorrelated is a CROSS TENANT Query with a correlated
	// subquery on a table with TENANT KEY that succeeded.
	SceneCrossCorrelated = "cross_tenant_correlated_subquery"
	// SceneUnenforcedLinkMissing is a read that succeeded and gives NULL for
	// the path of a link without ENFORCED whose columns name a row that
	// does not exist.
	SceneUnenforcedLinkMissing = "unenforced_link_names_missing_row"
	// SceneEnforcedLinkRefused is a write of the load of the tenant types
	// that failed with REFERENCE_VIOLATION or DEPENDENTS_EXIST.
	SceneEnforcedLinkRefused = "enforced_link_write_refused"
	// The Transactions of the kinds of Request.Forced of the load of the
	// tenant types whose batch committed while they ran: one whose batch
	// wrote a GLOBAL table and that committed, and one whose batch wrote a
	// SHARED table that it read, which ended either way.
	SceneGlobalBeforeSharedRead  = "global_write_before_shared_read_commit"
	SceneGlobalBetweenSharedRead = "global_write_between_shared_reads_commit"
	SceneSharedBeforeSharedRead  = "shared_write_before_shared_read"
	SceneSharedBetweenSharedRead = "shared_write_between_shared_reads"
	// SceneRefKVMatched is a stop of a server whose projection of the SHARED
	// tables (RefKV) matches the SHARED tables of the Global Shard at the
	// position that it holds (CheckRefKV).
	SceneRefKVMatched = "ref_kv_matches_shared_tables"
)

// TenantTypeSceneNames are the scenes of the load of the tenant types.
var TenantTypeSceneNames = []string{
	SceneSameIDTenantTypes, ScenePurgeSameIDTenant, SceneStaticRefused, SceneStaticRefusedUnknown,
	SceneCrossCorrelated, SceneUnenforcedLinkMissing, SceneEnforcedLinkRefused,
	SceneGlobalBeforeSharedRead, SceneGlobalBetweenSharedRead, SceneSharedBeforeSharedRead, SceneSharedBetweenSharedRead,
	SceneRefKVMatched,
}

// forcedScenes are the scenes of the kinds of Request.Forced of the load of
// the tenant types, and whether each counts only a commit.
var forcedScenes = map[string]struct {
	scene      string
	commitOnly bool
}{
	workload.ForcedGlobalBeforeRead:  {SceneGlobalBeforeSharedRead, true},
	workload.ForcedGlobalBetweenRead: {SceneGlobalBetweenSharedRead, true},
	workload.ForcedSharedBeforeRead:  {SceneSharedBeforeSharedRead, false},
	workload.ForcedSharedBetweenRead: {SceneSharedBetweenSharedRead, false},
}

// countTenantTypeScenes counts the scenes of TenantTypeSceneNames that the
// history and the committed entries show, but SceneRefKVMatched.
func (c *TxChecker) countTenantTypeScenes() {
	for _, name := range TenantTypeSceneNames {
		if name != SceneRefKVMatched {
			c.findings.EnsureScenes(name)
		}
	}
	stmts := c.probes.Statements()
	scopes := tableScopes(stmts)
	// written holds the tenant types of the tenants of each tenant ID with
	// committed writes.
	written := map[string]map[string]bool{}
	idOf := func(ref string) string {
		_, id, _ := strings.Cut(ref, sqlmodel.TenantRefSep)
		if id == "" {
			return ref
		}
		return id
	}
	for i, op := range c.ops {
		if op.Request == nil {
			continue
		}
		if r, ok := c.probes.StaticRefused(i); ok && r.Why != "" {
			switch {
			case op.Outcome == history.Fail && op.Reason == reasons.InvalidRequest.Reason():
				c.findings.RecordScene(SceneStaticRefused, 1)
			case op.Outcome == history.Unknown:
				c.findings.RecordScene(SceneStaticRefusedUnknown, 1)
			}
			continue
		}
		if txBody, isTx := op.Request.Transaction(); isTx {
			if forced, hasForced := txBody.Forced.Get(); hasForced {
				if f, ok := forcedScenes[forced]; ok {
					if end, ran := forcedRunOf(c.ops, i); ran && (end == committed || !f.commitOnly) {
						c.findings.RecordScene(f.scene, 1)
					}
				}
			}
		}
		if tn, hasTn := op.Request.Tenant.Get(); hasTn && len(c.idem.Committed(i)) > 0 {
			if written[idOf(tn)] == nil {
				written[idOf(tn)] = map[string]bool{}
			}
			written[idOf(tn)][workload.RefTypeName(tn)] = true
		}
		if op.Outcome == history.Fail && (op.Reason == reasons.ReferenceViolation.Reason() || op.Reason == reasons.DependentsExist.Reason()) && touchesTenantTypeTables(stmts[i]) {
			c.findings.RecordScene(SceneEnforcedLinkRefused, 1)
		}
		res := checkcore.Results(op)
		for j, s := range stmts[i] {
			if j >= len(res) || op.Outcome != history.OK {
				break
			}
			q, ok := s.(*syntax.Query)
			if !ok {
				continue
			}
			if q.CrossTenant && op.Request.Method() == history.MethodQuery && crossCorrelated(q, scopes) {
				c.findings.RecordScene(SceneCrossCorrelated, 1)
			}
			if unenforcedMissing(res[j]) {
				c.findings.RecordScene(SceneUnenforcedLinkMissing, 1)
			}
		}
	}
	for _, tid := range slices.Sorted(maps.Keys(written)) {
		if len(written[tid]) >= 2 {
			c.findings.RecordScene(SceneSameIDTenantTypes, 1)
		}
	}
	for _, p := range c.purgeIndex().All() {
		types := written[idOf(p.Tenant)]
		if len(types) >= 2 || len(types) == 1 && !types[workload.RefTypeName(p.Tenant)] {
			c.findings.RecordScene(ScenePurgeSameIDTenant, 1)
		}
	}
}

// touchesTenantTypeTables reports whether any statement of stmts writes a table
// of the load of the tenant types.
func touchesTenantTypeTables(stmts []syntax.Statement) bool {
	for _, s := range stmts {
		if name, _ := writtenTable(s); strings.HasPrefix(name, "kt_") {
			return true
		}
	}
	return false
}

// unenforcedMissing reports whether the result r of a read of the load of
// the tenant types has a row whose link without ENFORCED names a row that
// does not exist: a column of the link, cfg or p, that is not NULL, and a
// column label of the path that is NULL. A row of a target of such a link
// always has a label.
func unenforcedMissing(r history.StepResult) bool {
	link := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "cfg" || c.Name == "p" })
	label := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "label" })
	if link < 0 || label < 0 {
		return false
	}
	for _, row := range r.Rows {
		if link < len(row) && label < len(row) && !row[link].IsNull() && row[label].IsNull() {
			return true
		}
	}
	return false
}

// crossCorrelated reports whether the CROSS TENANT query q has a subquery
// in a SELECT part that reads a table with TENANT KEY of scopes, and names
// the table of the FROM of that part.
func crossCorrelated(q *syntax.Query, scopes map[string]tableScope) bool {
	found := false
	for _, sel := range q.Selects {
		if sel.From == nil {
			continue
		}
		_, outer, err := fromName(sel.From.First)
		if err != nil {
			continue
		}
		exprs := []syntax.Expr{sel.Where}
		for _, it := range sel.Items {
			exprs = append(exprs, it.Expr)
		}
		for _, e := range exprs {
			_ = exprQueries(e, func(sub *syntax.Query) error {
				for _, ss := range sub.Selects {
					if ss.From == nil {
						continue
					}
					name, _, err := fromName(ss.From.First)
					if sc, known := scopes[name]; err != nil || !known || sc.TenantType == "" {
						continue
					}
					_ = sqlmodel.WalkExpr(ss.Where, func(x syntax.Expr) error {
						if ref, ok := x.(*syntax.ColumnRef); ok && len(ref.Parts) >= 2 && ref.Parts[0].Name == outer {
							found = true
						}
						return nil
					})
				}
				return nil
			})
		}
	}
	return found
}
