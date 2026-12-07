package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// Settle is ACK <receipt>, NAK <receipt> [DELAY <delay>] [REASON <reason>],
// or TERM <receipt> [REASON <reason>]: the settlement of a delivery by its
// receipt.
type Settle struct {
	At int
	// Action is statements.Ack, statements.Nak, or statements.Term.
	Action  statements.Kind
	Receipt Expr
	// Delay is nil when the statement has no DELAY, which only a NAK has.
	// Reason is nil when the statement has no REASON, which an ACK does not
	// have.
	Delay  Expr
	Reason Expr
}

// Pos returns the offset of ACK, NAK, or TERM.
func (n *Settle) Pos() int { return n.At }

// Kind returns the action of the statement.
func (n *Settle) Kind() statements.Kind { return n.Action }

// settle parses ACK <expression>, NAK <expression> [DELAY <expression>]
// [REASON <expression>], or TERM <expression> [REASON <expression>], whose
// kind is action.
func (p *parser) settle(action statements.Kind) *Settle {
	s := &Settle{At: p.advance().pos, Action: action, Receipt: p.expr()}
	if action == statements.Nak && p.acceptKeyword("DELAY") {
		s.Delay = p.expr()
	}
	if action != statements.Ack && p.acceptKeyword("REASON") {
		s.Reason = p.expr()
	}
	return s
}
