package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// Explain is EXPLAIN <statement>: the statement, bound as it binds alone.
// The statement does not run: EXPLAIN shows how it reads the tables.
type Explain struct {
	Statement Statement
}

func (*Explain) bound()                                                          {}
func (s *Explain) accept(v statementVisitors)                                    { v.dml.explain(s) }
func (*Explain) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

// bindExplain binds EXPLAIN <statement>. The statement binds as it binds
// alone, with the same parameters, so EXPLAIN fails where the statement
// fails to bind. EXPLAIN of a statement of a class that EXPLAIN does not
// take fails with INVALID_REQUEST: the form of the request breaks the rule
// of EXPLAIN, whatever the names and the values. EXPLAIN is a query itself,
// and takes no EXPLAIN: an EXPLAIN reads no table, so an EXPLAIN of it would
// show nothing. EXPLAIN of START JOB takes the job of a DML statement, and no
// job of ALTER TABLE. A statement that Query does not send binds as in a
// request that may write, as it binds alone, even when the EXPLAIN is sent
// with Query or in a read-only transaction.
func (b stmtBinder) bindExplain(e *syntax.Explain) (Statement, error) {
	kind := e.Statement.Kind()
	if kind == statements.Explain {
		return nil, dberr.New(reasons.InvalidRequest, "EXPLAIN takes no EXPLAIN")
	}
	if !kind.Class().Explain() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("EXPLAIN takes no %s, which is a statement of the class %s", dberr.IdentOf(kind), dberr.IdentOf(kind.Class())))
	}
	if j, ok := e.Statement.(*syntax.StartJob); ok && j.Statement.Kind() == statements.AlterTable {
		return nil, dberr.New(reasons.InvalidRequest, "EXPLAIN takes no START JOB ALTER TABLE: the job of a DDL statement reads no rows that EXPLAIN shows")
	}
	if !kind.Class().Sends(statements.RpcQuery) {
		b.s.cfg.query, b.s.cfg.readOnly = false, false
	}
	s, err := b.statement(e.Statement)
	if err != nil {
		return nil, err
	}
	return &Explain{Statement: s}, nil
}

// bindStartJob binds START JOB <statement>. START JOB ALTER TABLE binds to a
// *DDLJobPlan, and single-partition and CROSS TENANT UPDATE/DELETE bind to
// *Update or *Delete for execution. Other statements that bind (including
// INSERT ... SELECT and tables with ON DELETE EMIT INTO hooks) fail with
// UNIMPLEMENTED. An UPDATE or a DELETE of a job takes no ORDER BY, LIMIT, or
// RETURNING: the job applies the statement to each row once, a chunk at a
// time, so it has no order of all the rows to cut, and no result to return.
func (b stmtBinder) bindStartJob(s *syntax.StartJob) (Statement, error) {
	if err := jobRows(s.Statement); err != nil {
		return nil, err
	}
	if s.CrossTenant {
		if !CheckCrossTenantDMLJobSyntaxStmt(s) {
			if err := b.recordStartJobCrossTenant(s.Statement); err != nil {
				return nil, err
			}
			return nil, notBuilt(dberr.Sprintf("this server does not build START JOB CROSS TENANT"))
		}
		b.s.ec.cross = true
	}
	b.s.ec.job = true
	st, err := b.statement(s.Statement)
	if err != nil {
		return nil, err
	}
	params, err := b.s.out.paramTable()
	if err != nil {
		return nil, err
	}
	if _, err := b.s.out.optionalItems(params); err != nil {
		return nil, err
	}
	if plan, ok := st.(*DDLJobPlan); ok {
		return plan, nil
	}
	if err := validateDMLJob(st, s.CrossTenant, b.s.out); err != nil {
		return nil, err
	}
	switch st.(type) {
	case *Update, *Delete:
		return st, nil
	}
	return nil, notBuilt(dberr.Sprintf("this server does not run the job of START JOB %s", dberr.IdentOf(s.Statement.Kind())))
}

// jobRows fails with INVALID_REQUEST when the statement s of START JOB is an
// UPDATE or a DELETE with ORDER BY, LIMIT, or RETURNING.
func jobRows(s syntax.Statement) error {
	var kind dberr.Msg
	var order, limit, returning bool
	switch s := s.(type) {
	case *syntax.Update:
		kind, order, limit, returning = dberr.Sprintf("UPDATE"), s.OrderBy != nil || s.OrderSwitch != nil, s.Limit != nil, s.Returning != nil
	case *syntax.Delete:
		kind, order, limit, returning = dberr.Sprintf("DELETE"), s.OrderBy != nil || s.OrderSwitch != nil, s.Limit != nil, s.Returning != nil
	default:
		return nil
	}
	var clause dberr.Msg
	switch {
	case order:
		clause = dberr.Sprintf("ORDER BY")
	case limit:
		clause = dberr.Sprintf("LIMIT")
	case returning:
		clause = dberr.Sprintf("RETURNING")
	default:
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB %s cannot use %s; the job writes the rows a chunk at a time, so send the statement with ExecuteTx", kind, clause))
}
