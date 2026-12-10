package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// Settle is ACK [ON <target>] <receipt>, NAK [ON <target>] <receipt>
// [DELAY <delay>] [REASON <reason>], or TERM [ON <target>] <receipt>
// [REASON <reason>]: the settlement of a delivery by its receipt.
type Settle struct {
	At int
	// Action is statements.Ack, statements.Nak, or statements.Term.
	Action statements.Kind
	// Consumer is nil when the statement omits ON <target>.
	Consumer *ObjectName
	Receipt  Expr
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

// settle parses ACK [ON <target>] <expression>, NAK [ON <target>]
// <expression> [DELAY <expression>] [REASON <expression>], or TERM [ON
// <target>] <expression> [REASON <expression>], whose kind is action.
func (p *parser) settle(action statements.Kind) *Settle {
	s := &Settle{At: p.advance().pos, Action: action}
	if p.acceptKeyword("ON") {
		s.Consumer = p.objectName("the name of a consumer")
	}
	s.Receipt = p.expr()
	if action == statements.Nak && p.acceptKeyword("DELAY") {
		s.Delay = p.expr()
	}
	if action != statements.Ack && p.acceptKeyword("REASON") {
		s.Reason = p.expr()
	}
	return s
}

// RedriveConsumer is REDRIVE FROM dead_letters(<target>) [AS <alias>] [WHERE
// <condition>] [LIMIT <n>] [RETURNING <item>, ...] (or the legacy REDRIVE
// CONSUMER <consumer> [WHERE <condition>] [LIMIT <n>]): the move of the events
// of a DLQ back to waiting delivery.
type RedriveConsumer struct {
	At       int
	Consumer *ObjectName
	// DeadLetters is non-nil for REDRIVE FROM dead_letters(<target>).
	DeadLetters Expr
	Alias       *Ident
	// Where is nil when the statement has no WHERE, and Limit when it has no
	// LIMIT.
	Where     Expr
	Limit     Expr
	Returning []*SelectItem
}

// Pos returns the offset of REDRIVE.
func (n *RedriveConsumer) Pos() int { return n.At }

// Kind returns statements.RedriveConsumer.
func (*RedriveConsumer) Kind() statements.Kind { return statements.RedriveConsumer }

// redriveConsumer parses REDRIVE FROM dead_letters(<target>) [AS <alias>]
// [WHERE <expression>] [LIMIT <expression>] [RETURNING <item>, ...] or the
// legacy REDRIVE CONSUMER <consumer> [WHERE <expression>] [LIMIT <expression>].
func (p *parser) redriveConsumer() *RedriveConsumer {
	r := &RedriveConsumer{At: p.advance().pos}
	if p.acceptKeyword("FROM") {
		if !isWord(p.peek(), "DEAD_LETTERS") || p.peekAt(1).kind != tLParen {
			p.unexpected("dead_letters(...)")
		}
		p.markFold(p.peek().pos)
		p.advance()
		p.advance()
		p.enter()
		r.DeadLetters = p.expr()
		p.leave()
		p.expect(tRParen)
		r.Alias = p.alias()
		if p.acceptKeyword("WHERE") {
			r.Where = p.topCondition()
		}
		if p.acceptKeyword("LIMIT") {
			r.Limit = p.expr()
		}
		r.Returning = p.returning()
		return r
	}
	p.advance()
	r.Consumer = p.objectName("the name of a consumer")
	if p.acceptKeyword("WHERE") {
		r.Where = p.topCondition()
	}
	if p.acceptKeyword("LIMIT") {
		r.Limit = p.expr()
	}
	return r
}

// SeekConsumer is SEEK CONSUMER <consumer> TO { EARLIEST | LATEST |
// TIMESTAMP <time> | SEQ <seq> }: the move of the place from which the
// Consumer takes the events of the tenant of the transaction.
type SeekConsumer struct {
	At       int
	Consumer *ObjectName
	To       SeekTo
	// Value is the expression of TIMESTAMP or SEQ, and nil for EARLIEST and
	// LATEST.
	Value Expr
}

// SeekTo is the place of a SEEK CONSUMER.
type SeekTo uint8

// The places of a SEEK CONSUMER.
const (
	SeekEarliest SeekTo = iota + 1
	SeekLatest
	SeekTimestamp
	SeekSeq
)

// Pos returns the offset of SEEK.
func (n *SeekConsumer) Pos() int { return n.At }

// Kind returns statements.SeekConsumer.
func (*SeekConsumer) Kind() statements.Kind { return statements.SeekConsumer }

// seekConsumer parses SEEK CONSUMER <consumer> TO { EARLIEST | LATEST |
// TIMESTAMP <expression> | SEQ <expression> }. In TIMESTAMP '<string>', the
// word is the start of the expression: a TIMESTAMP literal.
func (p *parser) seekConsumer() *SeekConsumer {
	s := &SeekConsumer{At: p.advance().pos}
	p.advance()
	s.Consumer = p.objectName("the name of a consumer")
	p.expectKeyword("TO")
	switch t := p.peek(); {
	case p.acceptKeyword("EARLIEST"):
		s.To = SeekEarliest
	case p.acceptKeyword("LATEST"):
		s.To = SeekLatest
	case isWord(t, "TIMESTAMP") && p.peekAt(1).kind == tString:
		s.To, s.Value = SeekTimestamp, p.expr()
	case p.acceptKeyword("TIMESTAMP"):
		s.To, s.Value = SeekTimestamp, p.expr()
	case p.acceptKeyword("SEQ"):
		s.To, s.Value = SeekSeq, p.expr()
	default:
		p.unexpected("EARLIEST, LATEST, TIMESTAMP, or SEQ")
	}
	return s
}
