package plan

import (
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// Settle is the plan of an ACK, a NAK, or a TERM. It reads the ranges of the
// scans of the subqueries of its expressions, and no key of the delivery
// that it settles.
type Settle struct {
	Subplans
	Action  statements.Kind
	Target  bind.EventTarget
	Receipt bind.EvalExpr
	Delay   opt.Val[bind.EvalExpr]
	Reason  opt.Val[bind.EvalExpr]
}

func (*Settle) planned() {}
