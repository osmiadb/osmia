package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Settle is an ACK, a NAK, or a TERM, which settles at the commit the
// delivery that the receipt names. The statement names no Consumer: the
// receipt names it when the statement runs.
type Settle struct {
	Nested
	// Action is statements.Ack, statements.Nak, or statements.Term.
	Action statements.Kind
	// Receipt is the expression of the receipt, of the type STRING.
	Receipt *Expr
	// Delay is the expression of the DELAY of a NAK, of the type INTERVAL,
	// and Reason the expression of the REASON of a NAK or a TERM, of the
	// type STRING. Each is nil when the statement does not have it.
	Delay  *Expr
	Reason *Expr
}

func (*Settle) bound() {}

// bindSettle binds ACK, NAK, and TERM. The receipt and REASON take STRING,
// and DELAY takes INTERVAL. Each also takes NULL, which the statement
// checks when it runs.
func (b *binder) bindSettle(s *syntax.Settle) (Statement, error) {
	out := &Settle{Action: s.Action}
	parts := []struct {
		name string
		expr syntax.Expr
		kind types.Kind
		into **Expr
	}{
		{"a receipt", s.Receipt, types.String, &out.Receipt},
		{"a DELAY", s.Delay, types.Interval, &out.Delay},
		{"a REASON", s.Reason, types.String, &out.Reason},
	}
	for _, p := range parts {
		if p.expr == nil {
			continue
		}
		x, err := b.compileForParam(p.expr, &scope{}, types.Of(p.kind))
		if err != nil {
			return nil, err
		}
		if !isNull(x.typ) && x.typ.Kind() != p.kind {
			return nil, mismatch(p.expr.Pos(), fmt.Sprintf("%s takes %s of the type %s, and the expression has the type %s", s.Action.Name(), p.name, types.Of(p.kind), x.typ))
		}
		*p.into = x
	}
	return out, nil
}
