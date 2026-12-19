package plan

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

// SeekConsumer is the plan of a SEEK CONSUMER. It reads the ranges of the
// scans of the subqueries of its expression, and no key of the Consumer: the
// SEEK takes effect on the state at the commit.
type SeekConsumer struct {
	Subplans
	Consumer  *catalog.Consumer
	Schema    string
	Object    string
	NameIdent dberr.Ident
	To        syntax.SeekTo
	Value     opt.Val[bind.EvalExpr]
}

func (*SeekConsumer) planned() {}
