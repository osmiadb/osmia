package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// Settle is ACK ON <target> <receipt>, NAK ON <target> <receipt> [DELAY
// <delay>] [REASON <reason>], DEFER ON <target> <receipt> DELAY <delay>
// [REASON <reason>], or TERM ON <target> <receipt> [REASON <reason>]: the
// settlement of a delivery of the Consumer or the Queue target by its
// receipt.
type Settle struct {
	At int
	// Action is statements.Ack, statements.Nak, statements.Defer, or
	// statements.Term.
	Action statements.Kind
	Target *ObjectName
	// Receipt is the expression of the receipt.
	Receipt Expr
	// Delay is nil when the statement has no DELAY, which only a NAK and a
	// DEFER have, and which a DEFER always has. Reason is nil when the
	// statement has no REASON, which an ACK does not have.
	Delay  Expr
	Reason Expr
}

// Pos returns the offset of ACK, NAK, DEFER, or TERM.
func (n *Settle) Pos() int { return n.At }

// Kind returns the action of the statement.
func (n *Settle) Kind() statements.Kind { return n.Action }

type settleDelayMode uint8

const (
	settleDelayNone settleDelayMode = iota
	settleDelayOptional
	settleDelayRequired
)

var settleDelayModes = statements.NewTable(statements.Cases[settleDelayMode]{
	Nak:                    settleDelayOptional,
	Defer:                  settleDelayRequired,
	Select:                 settleDelayNone,
	Explain:                settleDelayNone,
	Insert:                 settleDelayNone,
	Update:                 settleDelayNone,
	Delete:                 settleDelayNone,
	TruncateTable:          settleDelayNone,
	SetAutoIncrement:       settleDelayNone,
	Emit:                   settleDelayNone,
	Cancel:                 settleDelayNone,
	Ack:                    settleDelayNone,
	Term:                   settleDelayNone,
	InsertIntoDeadLetters:  settleDelayNone,
	RedriveFromDeadLetters: settleDelayNone,
	DeleteFromDeadLetters:  settleDelayNone,
	SeekConsumer:           settleDelayNone,
	TruncateStream:         settleDelayNone,
	TruncateQueue:          settleDelayNone,
	TriggerSchedule:        settleDelayNone,
	PurgeTenant:            settleDelayNone,
	FenceTenant:            settleDelayNone,
	UnfenceTenant:          settleDelayNone,
	CreateSchema:           settleDelayNone,
	DropSchema:             settleDelayNone,
	CreateType:             settleDelayNone,
	DropType:               settleDelayNone,
	CreateTable:            settleDelayNone,
	AlterTable:             settleDelayNone,
	DropTable:              settleDelayNone,
	CreateStream:           settleDelayNone,
	AlterStream:            settleDelayNone,
	DropStream:             settleDelayNone,
	CreateQueue:            settleDelayNone,
	AlterQueue:             settleDelayNone,
	DropQueue:              settleDelayNone,
	CreateConsumer:         settleDelayNone,
	AlterConsumer:          settleDelayNone,
	DropConsumer:           settleDelayNone,
	CreateSchedule:         settleDelayNone,
	AlterSchedule:          settleDelayNone,
	DropSchedule:           settleDelayNone,
	CreateRole:             settleDelayNone,
	DropRole:               settleDelayNone,
	Grant:                  settleDelayNone,
	Revoke:                 settleDelayNone,
	CreateToken:            settleDelayNone,
	AlterToken:             settleDelayNone,
	DropToken:              settleDelayNone,
	CreateTokenIssuer:      settleDelayNone,
	AlterTokenIssuer:       settleDelayNone,
	DropTokenIssuer:        settleDelayNone,
	StartJob:               settleDelayNone,
	PauseJob:               settleDelayNone,
	ResumeJob:              settleDelayNone,
	KillJob:                settleDelayNone,
	PauseConsumer:          settleDelayNone,
	ResumeConsumer:         settleDelayNone,
	PauseQueue:             settleDelayNone,
	ResumeQueue:            settleDelayNone,
	PauseSchedule:          settleDelayNone,
	ResumeSchedule:         settleDelayNone,
	PauseOutbox:            settleDelayNone,
	ResumeOutbox:           settleDelayNone,
	PauseBackground:        settleDelayNone,
	ResumeBackground:       settleDelayNone,
	DropOutbox:             settleDelayNone,
	KillQuery:              settleDelayNone,
	KillWatch:              settleDelayNone,
	AlterCluster:           settleDelayNone,
	Begin:                  settleDelayNone,
	Commit:                 settleDelayNone,
	Rollback:               settleDelayNone,
	ExtendOn:               settleDelayNone,
})

// settle parses ACK ON <target> <expression>, NAK ON <target> <expression>
// [DELAY <expression>] [REASON <expression>], DEFER ON <target>
// <expression> DELAY <expression> [REASON <expression>], or TERM ON
// <target> <expression> [REASON <expression>], whose kind is action.
func (p *parser) settle(action statements.Kind) *Settle {
	s := &Settle{At: p.advance().pos, Action: action}
	p.expectKeyword("ON")
	s.Target = p.objectName("the name of a consumer or a queue")
	s.Receipt = p.expr()
	switch settleDelayModes.Get(action) {
	case settleDelayNone:
	case settleDelayOptional:
		if p.acceptKeyword("DELAY") {
			s.Delay = p.expr()
		}
	case settleDelayRequired:
		p.expectKeyword("DELAY")
		s.Delay = p.expr()
	}
	if action != statements.Ack && p.acceptKeyword("REASON") {
		s.Reason = p.expr()
	}
	return s
}

// ExtendOn is EXTEND ON <target> { DELIVERY | SCHEDULED } <receipt>: the
// extension of one lease, which a client sends with the Extend RPC and no
// RPC of SQL takes. The receipt is a string literal.
type ExtendOn struct {
	At     int
	Target *ObjectName
	// Scheduled is true for SCHEDULED, the visible_at of a scheduled event
	// of a Stream or a Queue, and false for DELIVERY, the deadline of a
	// delivery of a Consumer or a Queue.
	Scheduled bool
	Receipt   string
}

// Pos returns the offset of EXTEND.
func (n *ExtendOn) Pos() int { return n.At }

// Kind returns statements.ExtendOn.
func (*ExtendOn) Kind() statements.Kind { return statements.ExtendOn }

// extendOn parses EXTEND ON <target> { DELIVERY | SCHEDULED }
// <string_literal>.
func (p *parser) extendOn() *ExtendOn {
	x := &ExtendOn{At: p.advance().pos}
	p.expectKeyword("ON")
	x.Target = p.objectName("the name of a consumer, a queue, or a stream")
	switch {
	case p.acceptKeyword("DELIVERY"):
	case p.acceptKeyword("SCHEDULED"):
		x.Scheduled = true
	default:
		p.unexpected("DELIVERY or SCHEDULED")
	}
	x.Receipt = p.expect(tString).text
	return x
}

// Redrive is REDRIVE FROM dead_letters(<target>) [AS <alias>] [WHERE
// <condition>] [LIMIT <n>] [RETURNING <item>, ...]: the move of the events
// of the DLQ of a Consumer or a Queue back to waiting delivery.
type Redrive struct {
	At int
	// DeadLetters is the argument of dead_letters(), and Alias the name that
	// AS gives, or nil.
	DeadLetters Expr
	Alias       *Ident
	// Where is nil when the statement has no WHERE, Limit when it has no
	// LIMIT, and Returning when it has no RETURNING.
	Where     Expr
	Limit     Expr
	Returning []*SelectItem
}

// Pos returns the offset of REDRIVE.
func (n *Redrive) Pos() int { return n.At }

// Kind returns statements.RedriveFromDeadLetters.
func (*Redrive) Kind() statements.Kind { return statements.RedriveFromDeadLetters }

// redrive parses REDRIVE FROM dead_letters(<target>) [AS <alias>] [WHERE
// <expression>] [LIMIT <expression>] [RETURNING <item>, ...].
func (p *parser) redrive() *Redrive {
	r := &Redrive{At: p.advance().pos}
	p.expectKeyword("FROM")
	if !p.startsDeadLetters(0) {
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

func (*Settle) syntaxNode()       {}
func (*ExtendOn) syntaxNode()     {}
func (*Redrive) syntaxNode()      {}
func (*SeekConsumer) syntaxNode() {}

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
