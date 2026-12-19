package plan

import "github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"

// SetAutoIncrement is the plan of a SET AUTO_INCREMENT. It reads the ranges
// of the scans of the subqueries of its expression, and no key of the
// counter: the commit raises the counter on the state at the commit.
type SetAutoIncrement struct {
	Subplans
	Table bind.Table
	Pos   int
	Value bind.EvalExpr
}

func (*SetAutoIncrement) planned() {}
