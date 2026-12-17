package bind

import (
	"fmt"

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

func (*Explain) bound() {}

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
func (b *binder) bindExplain(e *syntax.Explain) (Statement, error) {
	kind := e.Statement.Kind()
	if kind == statements.Explain {
		return nil, dberr.New(reasons.InvalidRequest, "EXPLAIN takes no EXPLAIN")
	}
	if !kind.Class().Explain() {
		//msgcheck:allow the names of the kind and of its class are constants of the list of the statements, such as CREATE TABLE and DDL
		return nil, dberr.New(reasons.InvalidRequest, "EXPLAIN takes no "+kind.Name()+", which is a statement of the class "+kind.Class().Title())
	}
	if j, ok := e.Statement.(*syntax.StartJob); ok && j.Statement.Kind() == statements.AlterTable {
		return nil, dberr.New(reasons.InvalidRequest, "EXPLAIN takes no START JOB ALTER TABLE: the job of a DDL statement reads no rows that EXPLAIN shows")
	}
	prevQuery, prevReadOnly := b.query, b.readOnly
	if !kind.Class().Sends(statements.RpcQuery) {
		b.query, b.readOnly = false, false
	}
	s, err := b.statement(e.Statement)
	b.query, b.readOnly = prevQuery, prevReadOnly
	if err != nil {
		return nil, err
	}
	return &Explain{Statement: s}, nil
}

// bindStartJob binds START JOB <statement>. The statement binds as it binds
// alone, with the rules of a statement of a job, and fails where it fails to
// bind. This server runs no job, so a statement that binds fails with
// UNIMPLEMENTED, and so does START JOB CROSS TENANT, which reads the tables
// across the tenants as no statement of this server does. An UPDATE or a
// DELETE of a job takes no ORDER BY, LIMIT, or RETURNING: the job applies
// the statement to each row once, a chunk at a time, so it has no order of
// all the rows to cut, and no result to return.
func (b *binder) bindStartJob(s *syntax.StartJob) (Statement, error) {
	if err := jobRows(s.Statement); err != nil {
		return nil, err
	}
	if s.CrossTenant {
		return nil, notBuilt("this server does not build START JOB CROSS TENANT")
	}
	b.job = true
	defer func() { b.job = false }()
	if _, err := b.statement(s.Statement); err != nil {
		return nil, err
	}
	params, err := b.paramTable()
	if err != nil {
		return nil, err
	}
	if _, err := b.optionalItems(params); err != nil {
		return nil, err
	}
	return nil, notBuilt("this server does not run the job of START JOB " + s.Statement.Kind().Name())
}

// jobRows fails with INVALID_REQUEST when the statement s of START JOB is an
// UPDATE or a DELETE with ORDER BY, LIMIT, or RETURNING.
func jobRows(s syntax.Statement) error {
	var kind string
	var order, limit, returning bool
	switch s := s.(type) {
	case *syntax.Update:
		kind, order, limit, returning = "UPDATE", s.OrderBy != nil || s.OrderSwitch != nil, s.Limit != nil, s.Returning != nil
	case *syntax.Delete:
		kind, order, limit, returning = "DELETE", s.OrderBy != nil || s.OrderSwitch != nil, s.Limit != nil, s.Returning != nil
	default:
		return nil
	}
	var clause string
	switch {
	case order:
		clause = "ORDER BY"
	case limit:
		clause = "LIMIT"
	case returning:
		clause = "RETURNING"
	default:
		return nil
	}
	//msgcheck:allow the values are keywords of SQL, which the switches above choose
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("START JOB %s cannot use %s; the job writes the rows a chunk at a time, so send the statement with ExecuteTx", kind, clause))
}
