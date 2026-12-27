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

// validateDMLJob checks the DML job rules on a bound UPDATE, DELETE, or
// INSERT ... SELECT statement: for CROSS TENANT jobs, the target (and source,
// for INSERT ... SELECT) must be a TENANT KEY table of one tenant type and
// every subquery, WITH, or LINK table must be SHARED or share that tenant type;
// INSERT ... SELECT requires partition correspondence between source and
// destination, forbids reading the destination anywhere, and for CROSS TENANT
// requires omitting the destination tenant column or assigning it directly
// from the source tenant column; subqueries, WITH queries, and LINK paths must
// not read the target/destination table; and destination tables with ON DELETE
// EMIT INTO hooks are rejected with UNIMPLEMENTED after privileges have been
// collected on out.
func validateDMLJob(st Statement, cross bool, out *stmtOutput) error {
	var target Table
	var kind dberr.ConstMsg
	var ins *Insert
	switch s := st.(type) {
	case *Update:
		target, kind = s.Table, "UPDATE"
	case *Delete:
		target, kind = s.Table, "DELETE"
	case *Insert:
		target, kind, ins = s.Table, "INSERT", s
	default:
		return nil
	}
	if target.Def == nil {
		return nil
	}
	if ins != nil {
		if err := validateInsertJob(ins, cross); err != nil {
			return err
		}
	} else if cross && !target.Def.HasTenant() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT %s requires a TENANT KEY target table, but %s has no TENANT KEY", dberr.Const(kind), target.NameIdent))
	}
	jobPrefix := dberr.ConstMsg("START JOB")
	if cross {
		jobPrefix = "START JOB CROSS TENANT"
	}
	targetID := target.Def.ID
	checkTenantTables := cross || (ins != nil && target.Def.HasTenant())
	for _, sq := range out.subqueries {
		if queryReadsTable(sq.Query, targetID) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB %s cannot read the target table %s in a subquery or WITH", dberr.Const(kind), target.NameIdent))
		}
		if checkTenantTables {
			if err := checkCrossDMLQueryTables(sq.Query, target.Def.TenantTypeID(), kind, jobPrefix); err != nil {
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
		if checkTenantTables && !p.Target.Def.Shared && (!p.Target.Def.HasTenant() || p.Target.Def.TenantTypeID() != target.Def.TenantTypeID()) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot read table %s through a LINK path; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(jobPrefix), dberr.Const(kind), p.Target.NameIdent))
		}
	}
	if len(target.Def.OnDeleteEmits) > 0 {
		return notBuilt(dberr.Sprintf("this server does not run START JOB %s on a table with ON DELETE EMIT INTO hooks", dberr.Const(kind)))
	}
	return nil
}

func validateInsertJob(ins *Insert, cross bool) error {
	dst := ins.Table
	if cross && !dst.Def.HasTenant() {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT INSERT requires a TENANT KEY destination table, but %s has no TENANT KEY", dst.NameIdent))
	}
	if ins.Query == nil {
		return dberr.New(reasons.InvalidRequest, "START JOB takes INSERT ... SELECT, and no INSERT ... VALUES; send the INSERT with ExecuteTx")
	}
	if ins.Query.Grouped() {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use top-level GROUP BY, HAVING, or aggregate functions")
	}
	if len(ins.Query.From) == 0 {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT requires a table as the first item of FROM")
	}
	src, isTable := ins.Query.From[0].Source.(*Table)
	if !isTable || src.Def == nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT requires a table as the first item of FROM")
	}
	if len(ins.Query.From) > 2 {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT allows only a table and an optional unnest in FROM")
	}
	if len(ins.Query.From) == 2 {
		if _, isUnnest := ins.Query.From[1].Source.(*Unnest); !isUnnest {
			return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT allows only unnest as the second item of FROM")
		}
	}
	if src.Def.ID == dst.Def.ID {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB INSERT ... SELECT cannot read the destination table %s", dst.NameIdent))
	}
	switch {
	case dst.Def.HasTenant():
		if !src.Def.HasTenant() || src.Def.TenantTypeID() != dst.Def.TenantTypeID() {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB INSERT ... SELECT cannot copy from %s into %s; both tables must declare the same TENANT KEY type", src.NameIdent, dst.NameIdent))
		}
		if cross {
			dstPos, _ := dst.Def.ColumnIndex(dst.Def.TenantColumn)
			srcPos, _ := src.Def.ColumnIndex(src.Def.TenantColumn)
			if idx := slices.Index(ins.Targets, int(dstPos)); idx >= 0 {
				if idx >= len(ins.Query.Items) {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT INSERT must omit the destination TENANT KEY column %s or assign it directly from the source TENANT KEY column", dberr.IdentOf(dst.Def.Columns[dstPos])))
				}
				slot, ok := ins.Query.Items[idx].LocalSlot()
				if !ok || slot != int(srcPos) {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT INSERT must omit the destination TENANT KEY column %s or assign it directly from the source TENANT KEY column %s", dberr.IdentOf(dst.Def.Columns[dstPos]), dberr.IdentOf(src.Def.Columns[srcPos])))
				}
			}
		}
	default:
		if src.Def.HasTenant() {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB INSERT ... SELECT cannot copy from TENANT KEY table %s into non-tenant table %s", src.NameIdent, dst.NameIdent))
		}
	}
	return nil
}

func checkInsertJobQuerySyntax(q *syntax.Query) error {
	if q == nil {
		return dberr.New(reasons.InvalidRequest, "START JOB takes INSERT ... SELECT, and no INSERT ... VALUES; send the INSERT with ExecuteTx")
	}
	if len(q.Unions) > 0 || len(q.Selects) != 1 || q.Selects[0] == nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use UNION")
	}
	if len(q.OrderBy) > 0 || q.OrderSwitch != nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use ORDER BY")
	}
	if q.Limit != nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use LIMIT")
	}
	sel := q.Selects[0]
	if sel.Distinct {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use DISTINCT")
	}
	if len(sel.GroupBy) > 0 || sel.Having != nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use GROUP BY or HAVING")
	}
	if slices.ContainsFunc(sel.Items, func(item *syntax.SelectItem) bool {
		return item.Expr != nil && callsAggregate(item.Expr)
	}) {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use top-level aggregate functions")
	}
	if sel.From == nil {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT requires a table as the first item of FROM")
	}
	if hasStandaloneUnnest(q) {
		return dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot read a standalone unnest in FROM; read a table in FROM, optionally with a second unnest after a comma")
	}
	return nil
}

func checkCrossDMLQueryTables(q *Query, targetTypeID ids.TenantTypeID, kind, jobPrefix dberr.ConstMsg) error {
	if q == nil {
		return nil
	}
	rejectNonTable := func(what dberr.ConstMsg, name dberr.Ident) error {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot read %s %s in a subquery or WITH; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(jobPrefix), dberr.Const(kind), dberr.Const(what), name))
	}
	for _, part := range q.selectParts() {
		if part == nil {
			continue
		}
		for _, item := range part.From {
			err := MatchSource(item.Source, SourceHandlers[error]{
				Table: func(src *Table) error {
					if src.Def == nil || src.Def.Shared {
						return nil
					}
					if !src.Def.HasTenant() || src.Def.TenantTypeID() != targetTypeID {
						return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot read table %s in a subquery or WITH; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(jobPrefix), dberr.Const(kind), src.NameIdent))
					}
					return nil
				},
				Stream: func(src *Stream) error {
					return rejectNonTable("stream or queue", src.ObjectIdent)
				},
				ScheduledEvents: func(src *ScheduledEvents) error {
					return rejectNonTable("scheduled_events", src.Stream.ObjectIdent)
				},
				DeadLetters: func(src *DeadLetters) error {
					return rejectNonTable("dead_letters", src.NameIdent)
				},
				UnsettledEvents: func(src *UnsettledEvents) error {
					return rejectNonTable("unsettled_events", src.NameIdent)
				},
				CompletedEvents: func(src *CompletedEvents) error {
					return rejectNonTable("completed_events", src.NameIdent)
				},
				SystemView: func(*SystemView) error {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s %s cannot read a system view in a subquery or WITH; only SHARED tables and TENANT KEY tables of the target tenant type are allowed", dberr.Const(jobPrefix), dberr.Const(kind)))
				},
				Unnest: func(*Unnest) error {
					return nil
				},
				WithRef: func(src *WithRef) error {
					if src.Query == nil {
						return nil
					}
					return checkCrossDMLQueryTables(src.Query.Query, targetTypeID, kind, jobPrefix)
				},
			})
			if err != nil {
				return err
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

// CheckDMLJobSyntaxStmt reports whether j is a single-partition UPDATE,
// DELETE, or INSERT DML job (not CROSS TENANT, not ALTER TABLE, not
// dead_letters).
func CheckDMLJobSyntaxStmt(j *syntax.StartJob) bool {
	if j == nil || j.CrossTenant {
		return false
	}
	switch s := j.Statement.(type) {
	case *syntax.Update:
		return s.Table != nil
	case *syntax.Delete:
		return s.Table != nil && s.DeadLetters == nil
	case *syntax.Insert:
		return s.Table != nil && s.DeadLetters == nil
	default:
		return false
	}
}

// CheckCrossTenantDMLJobSyntaxStmt reports whether j is a CROSS TENANT UPDATE,
// DELETE, or INSERT DML job (not ALTER TABLE, not dead_letters).
func CheckCrossTenantDMLJobSyntaxStmt(j *syntax.StartJob) bool {
	if j == nil || !j.CrossTenant {
		return false
	}
	switch s := j.Statement.(type) {
	case *syntax.Update:
		return s.Table != nil
	case *syntax.Delete:
		return s.Table != nil && s.DeadLetters == nil
	case *syntax.Insert:
		return s.Table != nil && s.DeadLetters == nil
	default:
		return false
	}
}
