package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// validateDMLJob checks the DML job rules on a bound UPDATE or DELETE
// statement: for CROSS TENANT jobs, the target must be a TENANT KEY table and
// every subquery, WITH, or LINK table must be SHARED or share the target's
// tenant type; subqueries, WITH queries, and LINK paths must not read the
// target table; and tables with ON DELETE EMIT INTO hooks are rejected with
// UNIMPLEMENTED after privileges have been collected on out.
func validateDMLJob(st Statement, cross bool, out *stmtOutput) error {
	var target Table
	var kind dberr.ConstMsg
	switch s := st.(type) {
	case *Update:
		target, kind = s.Table, "UPDATE"
	case *Delete:
		target, kind = s.Table, "DELETE"
	default:
		return nil
	}
	if target.Def == nil {
		return nil
	}
	if cross && !target.Def.HasTenant() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT %s requires a TENANT KEY target table, but %s has no TENANT KEY", dberr.Const(kind), target.NameIdent))
	}
	targetID := target.Def.ID
	for _, sq := range out.subqueries {
		if queryReadsTable(sq.Query, targetID) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB %s cannot read the target table %s in a subquery or WITH", dberr.Const(kind), target.NameIdent))
		}
		if cross {
			if err := checkCrossDMLQueryTables(sq.Query, target.Def.TenantTypeID(), kind); err != nil {
				return err
			}
		}
	}
	for _, p := range out.paths {
		if p.Target.Def == nil {
			continue
		}
		if p.Target.Def.ID == targetID {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB %s cannot read the target table %s through a LINK path", dberr.Const(kind), target.NameIdent))
		}
		if cross && !p.Target.Def.Shared && (!p.Target.Def.HasTenant() || p.Target.Def.TenantTypeID() != target.Def.TenantTypeID()) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT %s cannot read table %s through a LINK path; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(kind), p.Target.NameIdent))
		}
	}
	if len(target.Def.OnDeleteEmits) > 0 {
		return notBuilt(dberr.Sprintf("this server does not run START JOB %s on a table with ON DELETE EMIT INTO hooks", dberr.Const(kind)))
	}
	return nil
}

func checkCrossDMLQueryTables(q *Query, targetTypeID ids.TenantTypeID, kind dberr.ConstMsg) error {
	if q == nil {
		return nil
	}
	for _, part := range q.selectParts() {
		if part == nil {
			continue
		}
		for _, item := range part.From {
			switch src := item.Source.(type) {
			case *Table:
				if src.Def == nil || src.Def.Shared {
					continue
				}
				if !src.Def.HasTenant() || src.Def.TenantTypeID() != targetTypeID {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT %s cannot read table %s in a subquery or WITH; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(kind), src.NameIdent))
				}
			case *WithRef:
				if src.Query != nil {
					if err := checkCrossDMLQueryTables(src.Query.Query, targetTypeID, kind); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func queryReadsTable(q *Query, targetID catalog.ObjectID) bool {
	if q == nil {
		return false
	}
	for _, part := range q.selectParts() {
		if part == nil {
			continue
		}
		for _, item := range part.From {
			switch src := item.Source.(type) {
			case *Table:
				if src.Def != nil && src.Def.ID == targetID {
					return true
				}
			case *WithRef:
				if src.Query != nil && queryReadsTable(src.Query.Query, targetID) {
					return true
				}
			}
		}
	}
	return false
}

// CheckDMLJobOptionalAssignments fails with INVALID_REQUEST when an UPDATE
// job's registration omits every assignment of SET.
func CheckDMLJobOptionalAssignments(optional []opt.Val[OptionalID], pv *ParamValues) error {
	if len(optional) == 0 || pv == nil {
		return nil
	}
	kept := slices.ContainsFunc(optional, func(o opt.Val[OptionalID]) bool {
		id, isOpt := o.Get()
		return !isOpt || !pv.Omitted.Omitted(id)
	})
	if !kept {
		return dberr.New(reasons.InvalidRequest, "START JOB UPDATE cannot omit every OPTIONAL assignment of SET; send at least one assignment parameter")
	}
	return nil
}

// CheckDMLJobSyntaxStmt reports whether j is a single-partition UPDATE or
// DELETE DML job (not CROSS TENANT, not ALTER TABLE, not INSERT).
func CheckDMLJobSyntaxStmt(j *syntax.StartJob) bool {
	if j == nil || j.CrossTenant {
		return false
	}
	switch s := j.Statement.(type) {
	case *syntax.Update:
		return s.Table != nil
	case *syntax.Delete:
		return s.Table != nil && s.DeadLetters == nil
	default:
		return false
	}
}

// CheckCrossTenantDMLJobSyntaxStmt reports whether j is a CROSS TENANT UPDATE
// or DELETE DML job (not INSERT, not ALTER TABLE, not dead_letters).
func CheckCrossTenantDMLJobSyntaxStmt(j *syntax.StartJob) bool {
	if j == nil || !j.CrossTenant {
		return false
	}
	switch s := j.Statement.(type) {
	case *syntax.Update:
		return s.Table != nil
	case *syntax.Delete:
		return s.Table != nil && s.DeadLetters == nil
	default:
		return false
	}
}
