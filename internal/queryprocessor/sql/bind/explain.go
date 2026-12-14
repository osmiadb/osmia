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
// across the tenants as no statement of this server does.
func (b *binder) bindStartJob(s *syntax.StartJob) (Statement, error) {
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
