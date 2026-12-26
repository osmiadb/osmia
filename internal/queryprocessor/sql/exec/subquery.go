package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// subqueryRunner owns the subquery nodes, cache, and reusable child subRuns
// for one query level.
//
// # Invariants
//
//   - Each subRun index holds at most one idle cached subRun; recursive calls
//     while busy allocate a fresh child subRun scoped to acct.Scope().
//   - Run copies the caller Env with CopyForChild and returns remaining
//     smallWork via env.Absorb before exit, including on error.
//   - exit releases the child scope and clears env/frame/fn before returning.
//
//exhaustruct:enforce
type subqueryRunner struct {
	acct       *account.Statement
	subqueries []plan.Node
	subs       *bind.SubqueryCache
	runs       []*subRun
	newSubRun  func(scope *account.Statement) *subRun
}

// queryRunner composes subqueryRunner, pathFollower, and semiPlanner to
// satisfy bind.QueryRunner for expression evaluation.
//
//exhaustruct:enforce
type queryRunner struct {
	*subqueryRunner
	*pathFollower
	*semiPlanner
}

var _ bind.QueryRunner = (*queryRunner)(nil)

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
func (sr *subqueryRunner) Run(q bind.SubqueryRef, row []types.Value, env *bind.Env, fn func(row []types.Value, size int) (bool, error)) (err error) {
	s := sr.enter(q.Index)
	s.frame = bind.Frame{Row: row, Outer: env.Outer}
	s.env = env.CopyForChild()
	s.env.Outer, s.env.Queries = &s.frame, s.queries
	defer func() {
		if aerr := env.Absorb(&s.env); err == nil {
			err = aerr
		}
		s.exit()
	}()
	out := fn
	if q.Holds {
		s.fn, out = fn, s.hold
	}
	return s.run.rows(sr.subqueries[q.Index], &s.env, nil, out)
}

// subRun is the run of one subquery of a statement. The statement makes it
// at the first run of the subquery, and each later run resets it: the run
// with its account, the Env of the run, and the frame of the row for which
// it runs.
//
//exhaustruct:enforce
type subRun struct {
	run     *run
	queries *queryRunner
	env     bind.Env
	frame   bind.Frame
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
// sr, and returns it. Its account is a scope of the account of sr.
func (sr *subqueryRunner) enter(i int) *subRun {
	s := sr.runs[i]
	if s == nil || s.busy {
		s = sr.newSubRun(sr.acct.Scope())
		if sr.runs[i] == nil {
			sr.runs[i] = s
		}
	}
	s.busy = true
	return s
}

// exit ends the run s: the statement holds the rows of s no more, and s
// keeps no row of the run.
func (s *subRun) exit() {
	s.run.acct.Release()
	s.env, s.frame, s.fn = bind.Env{}, bind.Frame{}, nil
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

// SubqueryCache returns what the statement of sr keeps of its subqueries,
// which every run of the statement shares.
func (sr *subqueryRunner) SubqueryCache() *bind.SubqueryCache { return sr.subs }
