package exec

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// withScan runs the WithScan n: it runs the query of WITH again, and passes
// each row of its result with the size that the query gives the row.
//
// The query reads the rows of the levels that enclose the level that has
// the WITH, and not the row of that level. Its run counts the rows that its
// nodes hold in the working memory of the statement until it ends, and
// then releases them, as the run of a subquery does.
func (r *run) withScan(n *plan.WithScan, env *bind.Env, _ []types.Value, out emit) (err error) {
	s := r.sub.enter(n.Query)
	s.env = env.CopyForChild()
	if n.Up > 0 {
		for range n.Up - 1 {
			s.env.Outer = s.env.Outer.Outer
		}
	} else {
		// The frame of the level that has the WITH: the query binds as a
		// subquery of that level.
		s.frame = bind.Frame{Outer: env.Outer}
		s.env.Outer = &s.frame
	}
	s.env.Queries = s.queries
	defer func() {
		if aerr := env.Absorb(&s.env); err == nil {
			err = aerr
		}
		s.exit()
	}()
	return s.run.rows(r.sub.subqueries[n.Query], &s.env, nil, out)
}
