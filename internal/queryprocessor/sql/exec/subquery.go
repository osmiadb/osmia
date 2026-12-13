package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Run runs the subquery q of the statement for the row row of the query
// level that holds q, whose Env is env: it calls fn with each row of the
// result of q and its size, until fn returns false. The run has its own Env,
// in which row is the first of the outer frames.
//
// A run counts the rows that its nodes hold in the working memory of the
// statement until it ends, and then releases them: a subquery runs once for
// each evaluation of its expression, and the rows of one run are not held
// in the next. A run of a subquery that Holds counts each row that it gives
// too, by the size of its values, account.ValuesMemorySize: the expression keeps
// the values of the row until the run ends, and not the rows of the tables
// that they come from.
func (r *run) Run(q *bind.Subquery, row []types.Value, env *bind.Env, fn func(row []types.Value, size int) (bool, error)) error {
	s := r.enter(q.Index)
	defer s.exit()
	s.frame = bind.Frame{Row: row, Outer: env.Outer}
	s.env = *env
	s.env.Outer, s.env.Queries = &s.frame, &s.run
	out := fn
	if q.Holds {
		s.fn, out = fn, s.hold
	}
	return s.run.rows(r.subqueries[q.Index], &s.env, nil, out)
}

// subRun is the run of one subquery of a statement. The statement makes it
// at the first run of the subquery, and each later run resets it: the run
// with its account, the Env of the run, and the frame of the row for which
// it runs.
type subRun struct {
	run   run
	env   bind.Env
	frame bind.Frame
	// fn receives the rows of a run of a subquery that Holds, and hold is
	// the emit that holds each row before it passes the row to fn.
	fn   func(row []types.Value, size int) (bool, error)
	hold emit
	// busy is true while the subquery runs. A run of the same subquery
	// inside it, such as a run of the query of a WITH that a join reads
	// twice, takes a run of its own.
	busy bool
}

// enter starts a run of the subquery with the Index i of the statement of
// r, and returns it. Its account is a scope of the account of the
// statement.
func (r *run) enter(i int) *subRun {
	s := r.runs[i]
	if s == nil || s.busy {
		s = &subRun{run: run{statement: r.statement, acct: r.acct.Scope()}}
		s.hold = s.holdRow
		if r.runs[i] == nil {
			r.runs[i] = s
		}
	}
	s.busy = true
	return s
}

// exit ends the run s: the statement holds the rows of s no more, and s
// keeps no row of the run.
func (s *subRun) exit() {
	s.run.acct.Release()
	s.frame, s.fn = bind.Frame{}, nil
	s.busy = false
}

// holdRow holds the row in the account of s, by account.ValuesMemorySize,
// and passes it to the fn of s.
func (s *subRun) holdRow(row []types.Value, size int) (bool, error) {
	if err := s.run.acct.Hold(account.ValuesMemorySize(row)); err != nil {
		return false, err
	}
	return s.fn(row, size)
}

// Keep returns what build gives for the subquery q, and keeps it for the
// statement: the first call for q in the statement calls build, and each
// later call, from any run of the statement, returns what it returned. The
// rows that build holds count in the working memory of the statement in a
// scope of their own, which a build that fails releases, and which the
// statement holds until it ends.
func (r *run) Keep(q *bind.Subquery, build func(hold func(size int) error) (any, error)) (any, error) {
	if v, ok := r.kept[q.Index]; ok {
		return v, nil
	}
	acct := r.acct.Scope()
	v, err := build(acct.Hold)
	if err != nil {
		acct.Release()
		return nil, err
	}
	r.kept[q.Index] = v
	return v, nil
}
