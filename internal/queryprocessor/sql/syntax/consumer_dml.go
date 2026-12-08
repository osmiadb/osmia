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

// RedriveConsumer is REDRIVE CONSUMER <consumer> [WHERE <condition>] [LIMIT
// <n>]: the move of the events of the DLQ of the Consumer back to its queue.
type RedriveConsumer struct {
	At       int
	Consumer *ObjectName
	// Where is nil when the statement has no WHERE, and Limit when it has no
	// LIMIT.
	Where Expr
	Limit Expr
}

// Pos returns the offset of REDRIVE.
func (n *RedriveConsumer) Pos() int { return n.At }

// Kind returns statements.RedriveConsumer.
func (*RedriveConsumer) Kind() statements.Kind { return statements.RedriveConsumer }

// redriveConsumer parses REDRIVE CONSUMER <consumer> [WHERE <expression>]
// [LIMIT <expression>].
func (p *parser) redriveConsumer() *RedriveConsumer {
	r := &RedriveConsumer{At: p.advance().pos}
	p.advance()
	r.Consumer = p.objectName("the name of a consumer")
	if p.acceptKeyword("WHERE") {
		r.Where = p.expr()
	}
	if p.acceptKeyword("LIMIT") {
		r.Limit = p.expr()
	}
	return r
}
